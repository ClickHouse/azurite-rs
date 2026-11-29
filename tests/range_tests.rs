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

#[tokio::test]
async fn x_ms_range_takes_precedence_over_range() {
    let server = TestServer::start().await;
    setup(&server, "range4").await;
    let path = format!("/{}/range4/a.bin", server.account);
    // A satisfiable Range with an unsatisfiable x-ms-range: x-ms-range wins.
    let r = signed_request(&server, "GET", &path, &[], &[("Range", "bytes=0-3"), ("x-ms-range", "bytes=50-60")], vec![]).await;
    assert_eq!(r.status(), 416);
    assert_eq!(header(&r, "content-range").as_deref(), Some("bytes */20"));
    // And a satisfiable x-ms-range with a different Range: x-ms-range's bytes.
    let r = signed_request(&server, "GET", &path, &[], &[("Range", "bytes=0-3"), ("x-ms-range", "bytes=10-12")], vec![]).await;
    assert_eq!(r.status(), 206);
    assert_eq!(header(&r, "content-range").as_deref(), Some("bytes 10-12/20"));
    assert_eq!(r.bytes().await.unwrap().as_ref(), b"abc");
}

#[tokio::test]
async fn reversed_ranges_are_ignored_and_never_crash_the_server() {
    let server = TestServer::start().await;
    setup(&server, "range5").await;
    let path = format!("/{}/range5/a.bin", server.account);
    // A reversed range is ignored, whichever header carries it: the whole blob.
    for headers in [
        vec![("Range", "bytes=0-3"), ("x-ms-range", "bytes=5-2")],
        vec![("x-ms-range", "bytes=5-2")],
        vec![("Range", "bytes=5-2")],
    ] {
        let r = signed_request(&server, "GET", &path, &[], &headers, vec![]).await;
        assert_eq!(r.status(), 200, "{:?}", headers);
        assert_eq!(r.bytes().await.unwrap().as_ref(), b"0123456789abcdefghij", "{:?}", headers);
    }

    // Page writes and clears with a reversed or overflowing range are refused.
    let page = format!("/{}/range5/p.bin", server.account);
    let r = signed_request(&server, "PUT", &page, &[], &[("x-ms-blob-type", "PageBlob"), ("x-ms-blob-content-length", "1024")], vec![]).await;
    assert_eq!(r.status(), 201);
    for (action, range, body) in [
        ("update", "bytes=512-511", vec![0u8; 512]),
        ("update", "bytes=0-18446744073709551615", vec![0u8; 512]),
        ("clear", "bytes=512-511", vec![]),
        ("clear", "bytes=0-18446744073709551615", vec![]),
    ] {
        let r = signed_request(&server, "PUT", &page, &[("comp", "page")], &[("x-ms-page-write", action), ("x-ms-range", range)], body).await;
        assert!(r.status().is_client_error(), "{} {}: {}", action, range, r.status());
    }
    // The server is still serving.
    let r = signed_request(&server, "GET", &path, &[], &[], vec![]).await;
    assert_eq!(r.status(), 200);
}

#[tokio::test]
async fn reading_a_sparse_page_blob_of_any_declared_length_never_crashes_the_server() {
    let server = TestServer::start().await;
    setup(&server, "range6").await;
    // 2^63 bytes declared, no page written: nothing is stored.
    let page = format!("/{}/range6/huge.bin", server.account);
    let r = signed_request(&server, "PUT", &page, &[], &[("x-ms-blob-type", "PageBlob"), ("x-ms-blob-content-length", "9223372036854775808")], vec![]).await;
    assert_eq!(r.status(), 201);
    for headers in [vec![], vec![("x-ms-range", "bytes=5-2")], vec![("x-ms-range", "bytes=0-")], vec![("Range", "bytes=0-1023")]] {
        let r = signed_request(&server, "GET", &page, &[], &headers, vec![]).await;
        assert!(r.status().is_success(), "{:?}: {}", headers, r.status());
    }
    let r = signed_request(&server, "GET", &format!("/{}/range6/a.bin", server.account), &[], &[], vec![]).await;
    assert_eq!(r.status(), 200, "the server is still serving");
}
