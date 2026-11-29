//! Range read tests: satisfiable ranges give 206, unsatisfiable ones 416.

mod common;

use common::{signed_request, TestServer};

async fn setup(server: &TestServer, container: &str) {
    let r = signed_request(server, "PUT", &format!("/{}/{}", server.account, container), &[("restype", "container")], &[], vec![]).await;
    assert_eq!(r.status(), 201);
    for (name, body) in [("a.bin", &b"0123456789abcdefghij"[..]), ("empty.bin", &b""[..])] {
        let r = signed_request(server, "PUT", &format!("/{}/{}/{}", server.account, container, name), &[], &[("x-ms-blob-type", "BlockBlob")], body.to_vec()).await;
        assert_eq!(r.status(), 201);
    }
}

async fn get_range(server: &TestServer, container: &str, blob: &str, header: &str, range: &str) -> reqwest::Response {
    signed_request(server, "GET", &format!("/{}/{}/{}", server.account, container, blob), &[], &[(header, range)], vec![]).await
}

fn header(r: &reqwest::Response, name: &str) -> Option<String> {
    r.headers().get(name).map(|v| v.to_str().unwrap().to_string())
}

#[tokio::test]
async fn satisfiable_ranges_return_206_with_content_range() {
    let server = TestServer::start().await;
    setup(&server, "range1").await;
    for (h, range, expect_range, expect_body) in [
        ("x-ms-range", "bytes=2-5", "bytes 2-5/20", &b"2345"[..]),
        ("Range", "bytes=15-24", "bytes 15-19/20", &b"fghij"[..]),
        ("Range", "bytes=19-19", "bytes 19-19/20", &b"j"[..]),
    ] {
        let r = get_range(&server, "range1", "a.bin", h, range).await;
        assert_eq!(r.status(), 206, "{}", range);
        assert_eq!(header(&r, "content-range").as_deref(), Some(expect_range), "{}", range);
        assert_eq!(r.bytes().await.unwrap().as_ref(), expect_body, "{}", range);
    }
}

#[tokio::test]
async fn a_range_starting_at_or_past_the_end_is_416_stating_the_length() {
    let server = TestServer::start().await;
    setup(&server, "range2").await;
    for range in ["bytes=20-20", "bytes=20-29", "bytes=100-104"] {
        let r = get_range(&server, "range2", "a.bin", "x-ms-range", range).await;
        assert_eq!(r.status(), 416, "{}", range);
        assert_eq!(header(&r, "x-ms-error-code").as_deref(), Some("InvalidRange"), "{}", range);
        assert_eq!(header(&r, "content-range").as_deref(), Some("bytes */20"), "{}", range);
    }
}

#[tokio::test]
async fn any_range_on_an_empty_blob_is_416_stating_length_zero() {
    let server = TestServer::start().await;
    setup(&server, "range3").await;
    for range in ["bytes=0-1048575", "bytes=0-"] {
        let r = get_range(&server, "range3", "empty.bin", "Range", range).await;
        assert_eq!(r.status(), 416, "{}", range);
        assert_eq!(header(&r, "content-range").as_deref(), Some("bytes */0"), "{}", range);
    }
    // Without a range the empty blob reads as 200 with no body.
    let r = signed_request(&server, "GET", &format!("/{}/range3/empty.bin", server.account), &[], &[], vec![]).await;
    assert_eq!(r.status(), 200);
    assert!(r.bytes().await.unwrap().is_empty());
}
