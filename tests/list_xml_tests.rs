//! List Blobs / List Containers XML shape.

mod common;

use common::{signed_request, TestServer};

async fn list(server: &TestServer, container: &str, query: &[(&str, &str)]) -> String {
    let mut q = vec![("restype", "container"), ("comp", "list")];
    q.extend_from_slice(query);
    let r = signed_request(server, "GET", &format!("/{}/{}", server.account, container), &q, &[], vec![]).await;
    assert_eq!(r.status(), 200);
    r.text().await.unwrap()
}

#[tokio::test]
async fn list_blobs_xml_matches_azure_storage() {
    let server = TestServer::start().await;
    let r = signed_request(&server, "PUT", &format!("/{}/listxml", server.account), &[("restype", "container")], &[], vec![]).await;
    assert_eq!(r.status(), 201);
    let mut etags = Vec::new();
    for name in ["a.bin", "b.bin", "c.bin"] {
        let r = signed_request(&server, "PUT", &format!("/{}/listxml/{}", server.account, name), &[], &[("x-ms-blob-type", "BlockBlob")], b"x".to_vec()).await;
        etags.push(r.headers().get("etag").unwrap().to_str().unwrap().to_string());
    }

    let xml = list(&server, "listxml", &[]).await;
    // The ETag element carries the ETag header's value without its quotes.
    let bare = etags[0].trim_matches('"');
    assert!(etags[0].starts_with('"'), "the ETag header is quoted: {}", etags[0]);
    assert!(xml.contains(&format!("<Etag>{}</Etag>", bare)), "{}", xml);
    // The last page carries an empty NextMarker.
    assert!(xml.contains("<NextMarker/>"), "{}", xml);
    // The service endpoint is the one the client addressed.
    let host = server.base_url.trim_start_matches("http://");
    assert!(xml.contains(&format!("ServiceEndpoint=\"http://{}/{}/\"", host, server.account)), "{}", xml);

    // A page that is not the last names the next marker.
    let xml = list(&server, "listxml", &[("maxresults", "2")]).await;
    assert!(xml.contains("<NextMarker>") && !xml.contains("<NextMarker/>"), "{}", xml);

    // List Containers: ServiceEndpoint and NextMarker likewise.
    let r = signed_request(&server, "GET", &format!("/{}", server.account), &[("comp", "list")], &[], vec![]).await;
    let xml = r.text().await.unwrap();
    assert!(xml.contains(&format!("ServiceEndpoint=\"http://{}/{}/\"", host, server.account)), "{}", xml);
    assert!(xml.contains("<NextMarker/>"), "{}", xml);
}
