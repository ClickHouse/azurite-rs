//! Conditional write tests: If-Match / If-None-Match on Put Blob, Put Block
//! List and Copy Blob. Azure Storage answers `If-None-Match: *` on an
//! existing blob with 409 BlobAlreadyExists, and every other unmet write
//! condition with 412 ConditionNotMet.

mod common;

use common::{signed_request, TestServer};

async fn create_container(server: &TestServer, name: &str) {
    let r = signed_request(server, "PUT", &format!("/{}/{}", server.account, name), &[("restype", "container")], &[], vec![]).await;
    assert_eq!(r.status(), 201);
}

async fn put(server: &TestServer, container: &str, blob: &str, headers: &[(&str, &str)], body: &[u8]) -> reqwest::Response {
    let mut h = vec![("x-ms-blob-type", "BlockBlob")];
    h.extend_from_slice(headers);
    signed_request(server, "PUT", &format!("/{}/{}/{}", server.account, container, blob), &[], &h, body.to_vec()).await
}

async fn get_body(server: &TestServer, container: &str, blob: &str) -> Vec<u8> {
    let r = signed_request(server, "GET", &format!("/{}/{}/{}", server.account, container, blob), &[], &[], vec![]).await;
    assert_eq!(r.status(), 200);
    r.bytes().await.unwrap().to_vec()
}

fn error_code(r: &reqwest::Response) -> String {
    r.headers().get("x-ms-error-code").map(|v| v.to_str().unwrap().to_string()).unwrap_or_default()
}

#[tokio::test]
async fn put_blob_if_none_match_star_on_an_existing_blob_is_409() {
    let server = TestServer::start().await;
    create_container(&server, "cond1").await;
    assert_eq!(put(&server, "cond1", "a", &[("If-None-Match", "*")], b"first").await.status(), 201);

    let r = put(&server, "cond1", "a", &[("If-None-Match", "*")], b"second").await;
    assert_eq!(r.status(), 409);
    assert_eq!(error_code(&r), "BlobAlreadyExists");
    assert_eq!(get_body(&server, "cond1", "a").await, b"first");
}

#[tokio::test]
async fn put_blob_if_match_checks_the_current_etag() {
    let server = TestServer::start().await;
    create_container(&server, "cond2").await;

    // If-Match on a blob that does not exist.
    let r = put(&server, "cond2", "a", &[("If-Match", "\"0x1\"")], b"x").await;
    assert_eq!(r.status(), 412);
    assert_eq!(error_code(&r), "ConditionNotMet");

    let created = put(&server, "cond2", "a", &[], b"first").await;
    let etag = created.headers().get("etag").unwrap().to_str().unwrap().to_string();

    let r = put(&server, "cond2", "a", &[("If-Match", "\"0xWRONG\"")], b"second").await;
    assert_eq!(r.status(), 412);
    assert_eq!(error_code(&r), "ConditionNotMet");
    assert_eq!(get_body(&server, "cond2", "a").await, b"first");

    let r = put(&server, "cond2", "a", &[("If-Match", etag.as_str())], b"third").await;
    assert_eq!(r.status(), 201);
    assert_eq!(get_body(&server, "cond2", "a").await, b"third");

    // If-None-Match naming the current ETag.
    let current = put(&server, "cond2", "a", &[], b"fourth").await;
    let etag = current.headers().get("etag").unwrap().to_str().unwrap().to_string();
    let r = put(&server, "cond2", "a", &[("If-None-Match", etag.as_str())], b"fifth").await;
    assert_eq!(r.status(), 412);
    assert_eq!(error_code(&r), "ConditionNotMet");
}

#[tokio::test]
async fn put_block_list_if_none_match_star_on_an_existing_blob_is_409_and_keeps_the_blocks_staged() {
    use base64::{engine::general_purpose::STANDARD as BASE64, Engine};
    let server = TestServer::start().await;
    create_container(&server, "cond3").await;
    assert_eq!(put(&server, "cond3", "a", &[], b"existing").await.status(), 201);

    let path = format!("/{}/cond3/a", server.account);
    let id = BASE64.encode(format!("{:032x}", 1));
    let r = signed_request(&server, "PUT", &path, &[("comp", "block"), ("blockid", &id)], &[], b"staged".to_vec()).await;
    assert_eq!(r.status(), 201);
    let list = format!("<?xml version=\"1.0\" encoding=\"utf-8\"?><BlockList><Latest>{}</Latest></BlockList>", id);

    let r = signed_request(&server, "PUT", &path, &[("comp", "blocklist")], &[("If-None-Match", "*")], list.clone().into_bytes()).await;
    assert_eq!(r.status(), 409);
    assert_eq!(error_code(&r), "BlobAlreadyExists");
    assert_eq!(get_body(&server, "cond3", "a").await, b"existing");

    // The block is still staged: an unconditional commit succeeds.
    let r = signed_request(&server, "PUT", &path, &[("comp", "blocklist")], &[], list.into_bytes()).await;
    assert_eq!(r.status(), 201);
    assert_eq!(get_body(&server, "cond3", "a").await, b"staged");
}

#[tokio::test]
async fn concurrent_put_if_absent_creates_the_blob_exactly_once() {
    let server = std::sync::Arc::new(TestServer::start().await);
    create_container(&server, "cond4").await;

    let mut tasks = Vec::new();
    for i in 0..32 {
        let server = server.clone();
        tasks.push(tokio::spawn(async move {
            let body = format!("writer-{}", i);
            let r = put(&server, "cond4", "commit.json", &[("If-None-Match", "*")], body.as_bytes()).await;
            (r.status().as_u16(), body)
        }));
    }
    let mut created = Vec::new();
    let mut conflicts = 0;
    for t in tasks {
        let (status, body) = t.await.unwrap();
        match status {
            201 => created.push(body),
            409 => conflicts += 1,
            s => panic!("unexpected status {}", s),
        }
    }
    assert_eq!(created.len(), 1, "exactly one writer creates the blob");
    assert_eq!(conflicts, 31);
    assert_eq!(get_body(&server, "cond4", "commit.json").await, created[0].as_bytes());
}

async fn copy(server: &TestServer, container: &str, source: &str, dest: &str, headers: &[(&str, &str)]) -> reqwest::Response {
    let source_url = format!("{}/{}/{}/{}", server.base_url, server.account, container, source);
    let mut h = vec![("x-ms-copy-source", source_url.as_str())];
    h.extend_from_slice(headers);
    signed_request(server, "PUT", &format!("/{}/{}/{}", server.account, container, dest), &[], &h, vec![]).await
}

#[tokio::test]
async fn copy_blob_if_none_match_star_on_an_existing_destination_is_409() {
    let server = TestServer::start().await;
    create_container(&server, "cond5").await;
    assert_eq!(put(&server, "cond5", "src", &[], b"source").await.status(), 201);
    assert_eq!(put(&server, "cond5", "dst", &[], b"destination").await.status(), 201);

    let r = copy(&server, "cond5", "src", "dst", &[("If-None-Match", "*")]).await;
    assert_eq!(r.status(), 409);
    assert_eq!(error_code(&r), "BlobAlreadyExists");
    assert_eq!(get_body(&server, "cond5", "dst").await, b"destination");

    let r = copy(&server, "cond5", "src", "new", &[("If-None-Match", "*")]).await;
    assert_eq!(r.status(), 202);
    assert_eq!(get_body(&server, "cond5", "new").await, b"source");

    let r = copy(&server, "cond5", "src", "dst", &[("If-Match", "\"0xWRONG\"")]).await;
    assert_eq!(r.status(), 412);
    assert_eq!(error_code(&r), "ConditionNotMet");
}

#[tokio::test]
async fn concurrent_copy_if_absent_creates_the_destination_exactly_once() {
    let server = std::sync::Arc::new(TestServer::start().await);
    create_container(&server, "cond6").await;
    assert_eq!(put(&server, "cond6", "src", &[], b"source").await.status(), 201);

    let mut tasks = Vec::new();
    for _ in 0..32 {
        let server = server.clone();
        tasks.push(tokio::spawn(async move {
            copy(&server, "cond6", "src", "dst", &[("If-None-Match", "*")]).await.status().as_u16()
        }));
    }
    let mut statuses = Vec::new();
    for t in tasks {
        statuses.push(t.await.unwrap());
    }
    assert_eq!(statuses.iter().filter(|s| **s == 202).count(), 1, "{:?}", statuses);
    assert_eq!(statuses.iter().filter(|s| **s == 409).count(), 31, "{:?}", statuses);
}

#[tokio::test]
async fn copy_blob_decodes_a_percent_encoded_source_name() {
    let server = TestServer::start().await;
    create_container(&server, "cond7").await;
    let name = "dir/a b+c%d.bin";
    let encoded = "dir/a%20b%2Bc%25d.bin";
    let r = signed_request(&server, "PUT", &format!("/{}/cond7/{}", server.account, encoded), &[], &[("x-ms-blob-type", "BlockBlob")], b"named".to_vec()).await;
    assert_eq!(r.status(), 201);
    let listed = signed_request(&server, "GET", &format!("/{}/cond7", server.account), &[("restype", "container"), ("comp", "list")], &[], vec![]).await;
    assert!(listed.text().await.unwrap().contains(&format!("<Name>{}</Name>", name)), "the blob is stored under its decoded name");

    let r = copy(&server, "cond7", encoded, "copied.bin", &[]).await;
    assert_eq!(r.status(), 202);
    assert_eq!(get_body(&server, "cond7", "copied.bin").await, b"named");
}

#[tokio::test]
async fn write_condition_combinations_azure_refuses_are_400() {
    let server = TestServer::start().await;
    create_container(&server, "cond8").await;
    let created = put(&server, "cond8", "a", &[], b"first").await;
    let etag = created.headers().get("etag").unwrap().to_str().unwrap().to_string();
    let date = "Mon, 01 Jan 2024 00:00:00 GMT";

    // A matching If-Match with a non-matching If-None-Match: refused, not written.
    let r = put(&server, "cond8", "a", &[("If-Match", etag.as_str()), ("If-None-Match", "\"0xOTHER\"")], b"x").await;
    assert_eq!(r.status(), 400);
    assert_eq!(error_code(&r), "MultipleConditionHeadersNotSupported");
    // More than one ETag in one header.
    let two = format!("{}, \"0xOTHER\"", etag);
    let r = put(&server, "cond8", "a", &[("If-Match", two.as_str())], b"x").await;
    assert_eq!(r.status(), 400);
    // Copy Blob follows the same rule.
    let source = format!("{}/{}/cond8/a", server.base_url, server.account);
    let r = signed_request(&server, "PUT", &format!("/{}/cond8/b", server.account), &[], &[("x-ms-copy-source", source.as_str()), ("If-Match", etag.as_str()), ("If-Modified-Since", date)], vec![]).await;
    assert_eq!(r.status(), 400);
    assert_eq!(get_body(&server, "cond8", "a").await, b"first");

    // The permitted pairs: only the ETag header is evaluated.
    let r = put(&server, "cond8", "a", &[("If-Match", etag.as_str()), ("If-Unmodified-Since", date)], b"second").await;
    assert_eq!(r.status(), 201, "If-Match decides; the old If-Unmodified-Since is not evaluated");
    let r = put(&server, "cond8", "a", &[("If-None-Match", "\"0xOTHER\""), ("If-Modified-Since", "Fri, 01 Jan 2100 00:00:00 GMT")], b"third").await;
    assert_eq!(r.status(), 201, "If-None-Match decides; the future If-Modified-Since is not evaluated");
    assert_eq!(get_body(&server, "cond8", "a").await, b"third");
}

#[tokio::test]
async fn a_repeated_conditional_header_is_400() {
    let server = TestServer::start().await;
    create_container(&server, "cond9").await;
    let created = put(&server, "cond9", "a", &[], b"first").await;
    let etag = created.headers().get("etag").unwrap().to_str().unwrap().to_string();
    // Two If-Match fields: the first matches, the second does not.
    let r = put(&server, "cond9", "a", &[("If-Match", etag.as_str()), ("If-Match", "\"0xOTHER\"")], b"second").await;
    assert_eq!(r.status(), 400);
    let r = put(&server, "cond9", "a", &[("If-None-Match", "\"0xOTHER\""), ("If-None-Match", etag.as_str())], b"third").await;
    assert_eq!(r.status(), 400);
    assert_eq!(get_body(&server, "cond9", "a").await, b"first");
}
