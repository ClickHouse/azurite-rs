//! Concurrency tests: data a write publishes stays readable while the blocks
//! or the source blob it came from are replaced concurrently.

mod common;

use base64::{engine::general_purpose::STANDARD as BASE64, Engine};
use common::{signed_request, TestServer};
use std::sync::Arc;

async fn create_container(server: &TestServer, name: &str) {
    let r = signed_request(server, "PUT", &format!("/{}/{}", server.account, name), &[("restype", "container")], &[], vec![]).await;
    assert_eq!(r.status(), 201);
}

async fn put(server: &TestServer, path: &str, body: Vec<u8>) -> reqwest::Response {
    signed_request(server, "PUT", path, &[], &[("x-ms-blob-type", "BlockBlob")], body).await
}

/// Reads a blob; panics unless it is readable in full and is one of `versions`.
async fn assert_readable(server: &TestServer, path: &str, versions: &[Vec<u8>], what: &str) {
    let r = signed_request(server, "GET", path, &[], &[], vec![]).await;
    assert_eq!(r.status(), 200, "{}: the published blob is readable", what);
    let body = r.bytes().await.unwrap().to_vec();
    assert!(versions.iter().any(|v| *v == body), "{}: the published blob holds one whole version ({} bytes)", what, body.len());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_conditional_commit_publishes_data_that_stays_readable_while_its_blocks_are_restaged() {
    let server = Arc::new(TestServer::start().await);
    create_container(&server, "race1").await;
    let id = BASE64.encode(format!("{:032x}", 1));
    let versions: Vec<Vec<u8>> = (0..4u8).map(|v| vec![v; 64 * 1024]).collect();
    for round in 0..200 {
        let path = format!("/{}/race1/blob-{}", server.account, round);
        let created = put(&server, &path, b"base".to_vec()).await;
        let etag = created.headers().get("etag").unwrap().to_str().unwrap().to_string();
        let r = signed_request(&server, "PUT", &path, &[("comp", "block"), ("blockid", &id)], &[], versions[0].clone()).await;
        assert_eq!(r.status(), 201);

        // Re-stage the same block ID (each replacement releases the previous
        // data) while committing it under If-Match.
        let mut restagers = Vec::new();
        for v in 1..4usize {
            let (server, path, id, body) = (server.clone(), path.clone(), id.clone(), versions[v].clone());
            restagers.push(tokio::spawn(async move {
                signed_request(&server, "PUT", &path, &[("comp", "block"), ("blockid", &id)], &[], body).await.status().as_u16()
            }));
        }
        let list = format!("<?xml version=\"1.0\" encoding=\"utf-8\"?><BlockList><Latest>{}</Latest></BlockList>", id);
        let commit = signed_request(&server, "PUT", &path, &[("comp", "blocklist")], &[("If-Match", etag.as_str())], list.into_bytes()).await;
        for t in restagers {
            t.await.unwrap();
        }
        if commit.status() == 201 {
            assert_readable(&server, &path, &versions, &format!("round {}", round)).await;
        }
    }
}

