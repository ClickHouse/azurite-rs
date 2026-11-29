//! Authentication tests: requests without valid credentials are rejected.

mod common;

use common::{signed_request, TestServer};

fn error_code(r: &reqwest::Response) -> String {
    r.headers().get("x-ms-error-code").map(|v| v.to_str().unwrap().to_string()).unwrap_or_default()
}

async fn setup(server: &TestServer, container: &str, public_access: Option<&str>) {
    let mut headers = vec![];
    if let Some(level) = public_access {
        headers.push(("x-ms-blob-public-access", level));
    }
    let r = signed_request(server, "PUT", &format!("/{}/{}", server.account, container), &[("restype", "container")], &headers, vec![]).await;
    assert_eq!(r.status(), 201);
    let r = signed_request(server, "PUT", &format!("/{}/{}/a.bin", server.account, container), &[], &[("x-ms-blob-type", "BlockBlob")], b"data".to_vec()).await;
    assert_eq!(r.status(), 201);
}

async fn anonymous(server: &TestServer, method: &str, path_and_query: &str, body: Vec<u8>) -> reqwest::Response {
    reqwest::Client::new()
        .request(reqwest::Method::from_bytes(method.as_bytes()).unwrap(), format!("{}{}", server.base_url, path_and_query))
        .header("x-ms-version", "2021-10-04")
        .header("x-ms-blob-type", "BlockBlob")
        .body(body)
        .send()
        .await
        .unwrap()
}

#[tokio::test]
async fn anonymous_requests_to_a_private_container_are_403() {
    let server = TestServer::start_strict().await;
    setup(&server, "private", None).await;
    let a = &server.account;
    for (method, target) in [
        ("GET", format!("/{}/private/a.bin", a)),
        ("HEAD", format!("/{}/private/a.bin", a)),
        ("PUT", format!("/{}/private/b.bin", a)),
        ("DELETE", format!("/{}/private/a.bin", a)),
        ("GET", format!("/{}/private?restype=container&comp=list", a)),
        ("GET", format!("/{}?comp=list", a)),
    ] {
        let r = anonymous(&server, method, &target, vec![]).await;
        assert_eq!(r.status(), 403, "{} {}", method, target);
        assert_eq!(error_code(&r), "AuthorizationFailure", "{} {}", method, target);
    }
}

#[tokio::test]
async fn a_sas_missing_its_expiry_or_signature_is_403() {
    let server = TestServer::start_strict().await;
    setup(&server, "sas", None).await;
    let a = &server.account;
    for sas in [
        "sv=2021-08-06&sr=c&sp=r&sig=bm90LWEtc2ln",
        "sv=2021-08-06&sr=c&sp=r&se=2099-01-01T00%3A00%3A00Z",
        "sv=2021-08-06&ss=b&srt=sco&sp=r&sig=bm90LWEtc2ln",
    ] {
        let r = anonymous(&server, "GET", &format!("/{}/sas/a.bin?{}", a, sas), vec![]).await;
        assert_eq!(r.status(), 403, "{}", sas);
        assert_eq!(error_code(&r), "AuthorizationFailure", "{}", sas);
        let r = anonymous(&server, "PUT", &format!("/{}/sas/b.bin?{}", a, sas), b"x".to_vec()).await;
        assert_eq!(r.status(), 403, "{}", sas);
    }
}

#[tokio::test]
async fn anonymous_reads_follow_the_container_public_access_level() {
    let server = TestServer::start_strict().await;
    setup(&server, "pubblob", Some("blob")).await;
    setup(&server, "pubcontainer", Some("container")).await;
    let a = &server.account;
    assert_eq!(anonymous(&server, "GET", &format!("/{}/pubblob/a.bin", a), vec![]).await.status(), 200);
    assert_eq!(anonymous(&server, "GET", &format!("/{}/pubblob?restype=container&comp=list", a), vec![]).await.status(), 403);
    assert_eq!(anonymous(&server, "GET", &format!("/{}/pubcontainer/a.bin", a), vec![]).await.status(), 200);
    assert_eq!(anonymous(&server, "GET", &format!("/{}/pubcontainer?restype=container&comp=list", a), vec![]).await.status(), 200);
    assert_eq!(anonymous(&server, "PUT", &format!("/{}/pubcontainer/b.bin", a), b"x".to_vec()).await.status(), 403);
}

#[tokio::test]
async fn a_wrong_shared_key_signature_is_403_authentication_failed() {
    use base64::{engine::general_purpose::STANDARD as BASE64, Engine};
    let server = TestServer::start_strict().await;
    setup(&server, "wrongkey", None).await;
    let wrong = BASE64.encode(b"not the account key, but long enough");
    let r = common::signed_request_with_key(&server, &wrong, "GET", &format!("/{}/wrongkey/a.bin", server.account), &[], &[], vec![]).await;
    assert_eq!(r.status(), 403);
    assert_eq!(error_code(&r), "AuthenticationFailed");
}
