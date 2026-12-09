//! Common test utilities.

use std::sync::Arc;
use tokio::net::TcpListener;

use azurite_rs::{BlobServer, BlobServerBuilder, Config, MemoryExtentStore, MemoryMetadataStore};

/// Test server wrapper.
pub struct TestServer {
    pub base_url: String,
    pub account: String,
    pub key: String,
}

impl TestServer {
    /// Creates and starts a test server on a random port. It accepts
    /// unauthenticated requests, which most tests send.
    pub async fn start() -> Self {
        Self::start_with(true).await
    }

    /// Creates and starts a test server that rejects unauthenticated requests
    /// to private containers, as Azure Storage does.
    #[allow(dead_code)]
    pub async fn start_strict() -> Self {
        Self::start_with(false).await
    }

    async fn start_with(allow_anonymous: bool) -> Self {
        // Find an available port
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        drop(listener);

        let config = Config {
            host: "127.0.0.1".to_string(),
            blob_port: port,
            allow_anonymous,
            ..Config::default()
        };

        let account = config.accounts[0].name.clone();
        let key = config.accounts[0].key.clone();
        let base_url = format!("http://127.0.0.1:{}", port);

        let server = BlobServer::new(config);

        // Start server in background
        tokio::spawn(async move {
            server.run().await.unwrap();
        });

        // Wait for server to be ready
        tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;

        Self {
            base_url,
            account,
            key,
        }
    }

    /// Returns the URL for a container.
    pub fn container_url(&self, container: &str) -> String {
        format!("{}/{}/{}", self.base_url, self.account, container)
    }

    /// Returns the URL for a blob.
    pub fn blob_url(&self, container: &str, blob: &str) -> String {
        format!("{}/{}/{}/{}", self.base_url, self.account, container, blob)
    }
}

/// Creates authorization header value for SharedKey.
pub fn create_auth_header(
    method: &str,
    account: &str,
    key: &str,
    path: &str,
    content_length: Option<u64>,
    content_type: Option<&str>,
    date: &str,
    extra_headers: &[(&str, &str)],
) -> String {
    use base64::{engine::general_purpose::STANDARD as BASE64, Engine};
    use hmac::{Hmac, Mac};
    use sha2::Sha256;

    type HmacSha256 = Hmac<Sha256>;

    // Build canonicalized headers
    let mut ms_headers: Vec<_> = extra_headers
        .iter()
        .filter(|(k, _)| k.starts_with("x-ms-"))
        .map(|(k, v)| (k.to_lowercase(), *v))
        .collect();
    ms_headers.push(("x-ms-date".to_string(), date));
    ms_headers.push(("x-ms-version".to_string(), "2021-10-04"));
    ms_headers.sort_by(|a, b| a.0.cmp(&b.0));

    let canonicalized_headers: String = ms_headers
        .iter()
        .map(|(k, v)| format!("{}:{}", k, v))
        .collect::<Vec<_>>()
        .join("\n");

    // Build canonicalized resource
    let canonicalized_resource = format!("/{}{}", account, path);

    // Build string to sign
    let content_length_str = content_length
        .filter(|&l| l > 0)
        .map(|l| l.to_string())
        .unwrap_or_default();

    let string_to_sign = format!(
        "{}\n\n\n{}\n\n{}\n\n\n\n\n\n\n{}\n{}",
        method,
        content_length_str,
        content_type.unwrap_or(""),
        canonicalized_headers,
        canonicalized_resource
    );

    // Compute signature
    let key_bytes = BASE64.decode(key).unwrap();
    let mut mac = HmacSha256::new_from_slice(&key_bytes).unwrap();
    mac.update(string_to_sign.as_bytes());
    let signature = BASE64.encode(mac.finalize().into_bytes());

    format!("SharedKey {}:{}", account, signature)
}

/// The HTTP client of signed requests, one per test process: building a
/// client loads the system's root certificates, which takes longer than a
/// request to the test server. It keeps no idle connections, because each
/// test has its own runtime and a connection ends with the runtime that
/// opened it.
#[allow(dead_code)]
fn http_client() -> &'static reqwest::Client {
    static CLIENT: std::sync::OnceLock<reqwest::Client> = std::sync::OnceLock::new();
    CLIENT.get_or_init(|| reqwest::Client::builder().pool_max_idle_per_host(0).build().unwrap())
}

/// Sends a request signed with the account's SharedKey. `path` is the URL path
/// (`/{account}/{container}[/{blob}]`), `query` the query pairs (values are
/// percent-encoded on the wire), `headers` any extra request headers.
#[allow(dead_code)]
pub async fn signed_request(
    server: &TestServer,
    method: &str,
    path: &str,
    query: &[(&str, &str)],
    headers: &[(&str, &str)],
    body: Vec<u8>,
) -> reqwest::Response {
    signed_request_with_key(server, &server.key, method, path, query, headers, body).await
}

/// As [`signed_request`], signed with `key` instead of the account's key.
#[allow(dead_code)]
pub async fn signed_request_with_key(
    server: &TestServer,
    key: &str,
    method: &str,
    path: &str,
    query: &[(&str, &str)],
    headers: &[(&str, &str)],
    body: Vec<u8>,
) -> reqwest::Response {
    use base64::{engine::general_purpose::STANDARD as BASE64, Engine};
    use hmac::{Hmac, Mac};
    use percent_encoding::{utf8_percent_encode, NON_ALPHANUMERIC};
    use sha2::Sha256;

    let date = chrono::Utc::now().format("%a, %d %b %Y %H:%M:%S GMT").to_string();
    let header = |name: &str| {
        headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.to_string())
            .unwrap_or_default()
    };
    let content_length = if body.is_empty() { String::new() } else { body.len().to_string() };

    let mut ms: Vec<(String, String)> = headers
        .iter()
        .filter(|(k, _)| k.to_ascii_lowercase().starts_with("x-ms-"))
        .map(|(k, v)| (k.to_ascii_lowercase(), v.to_string()))
        .collect();
    ms.push(("x-ms-date".into(), date.clone()));
    ms.push(("x-ms-version".into(), "2021-10-04".into()));
    ms.sort();

    let mut q: Vec<(String, String)> = query.iter().map(|(k, v)| (k.to_ascii_lowercase(), v.to_string())).collect();
    q.sort();
    let mut resource = format!("/{}{}", server.account, path);
    for (k, v) in &q {
        resource.push_str(&format!("\n{}:{}", k, v));
    }

    let string_to_sign = format!(
        "{}\n{}\n{}\n{}\n{}\n{}\n\n{}\n{}\n{}\n{}\n{}\n{}{}",
        method,
        header("content-encoding"),
        header("content-language"),
        content_length,
        header("content-md5"),
        header("content-type"),
        header("if-modified-since"),
        header("if-match"),
        header("if-none-match"),
        header("if-unmodified-since"),
        header("range"),
        ms.iter().map(|(k, v)| format!("{}:{}\n", k, v)).collect::<String>(),
        resource
    );
    let mut mac = Hmac::<Sha256>::new_from_slice(&BASE64.decode(key).unwrap()).unwrap();
    mac.update(string_to_sign.as_bytes());
    let signature = BASE64.encode(mac.finalize().into_bytes());

    let qs = query
        .iter()
        .map(|(k, v)| format!("{}={}", k, utf8_percent_encode(v, NON_ALPHANUMERIC)))
        .collect::<Vec<_>>()
        .join("&");
    let url = if qs.is_empty() {
        format!("{}{}", server.base_url, path)
    } else {
        format!("{}{}?{}", server.base_url, path, qs)
    };
    let mut req = http_client()
        .request(reqwest::Method::from_bytes(method.as_bytes()).unwrap(), url)
        .header("x-ms-date", date)
        .header("x-ms-version", "2021-10-04")
        .header("Authorization", format!("SharedKey {}:{}", server.account, signature));
    for (k, v) in headers {
        req = req.header(*k, *v);
    }
    req.body(body).send().await.unwrap()
}
