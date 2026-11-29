//! Concurrency tests: data a write publishes stays readable while the blocks
//! or the source blob it came from are replaced concurrently.

mod common;

use base64::{engine::general_purpose::STANDARD as BASE64, Engine};
use async_trait::async_trait;
use azurite_rs::models::ExtentChunk;
use azurite_rs::{BlobServerBuilder, Config, ExtentStore, MemoryExtentStore, StorageResult};
use bytes::Bytes;
use common::{signed_request, TestServer};
use std::sync::{Arc, Mutex};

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

type Hook = Box<dyn FnOnce() -> futures::future::BoxFuture<'static, ()> + Send>;

/// An extent store that runs a hook, once, at the start of the first
/// `add_ref`: the moment a copy has read its source and is about to take
/// references on the source's data.
struct HookedExtents {
    inner: MemoryExtentStore,
    before_add_ref: Mutex<Option<Hook>>,
}

#[async_trait]
impl ExtentStore for HookedExtents {
    async fn write(&self, data: Bytes) -> StorageResult<ExtentChunk> {
        self.inner.write(data).await
    }
    async fn read(&self, chunk: &ExtentChunk) -> StorageResult<Bytes> {
        self.inner.read(chunk).await
    }
    async fn read_range(&self, chunk: &ExtentChunk, offset: u64, count: u64) -> StorageResult<Bytes> {
        self.inner.read_range(chunk, offset, count).await
    }
    async fn delete(&self, extent_id: &str) -> StorageResult<()> {
        self.inner.delete(extent_id).await
    }
    async fn add_ref(&self, extent_id: &str) -> StorageResult<()> {
        let hook = self.before_add_ref.lock().unwrap().take();
        if let Some(hook) = hook {
            hook().await;
        }
        self.inner.add_ref(extent_id).await
    }
    async fn total_size(&self) -> u64 {
        self.inner.total_size().await
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_copy_whose_source_is_overwritten_after_it_is_read_publishes_readable_data() {
    let port = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
    let extents = Arc::new(HookedExtents { inner: MemoryExtentStore::new(), before_add_ref: Mutex::new(None) });
    let config = Config { host: "127.0.0.1".to_string(), blob_port: port, ..Config::default() };
    let server = BlobServerBuilder::new().config(config).extents(extents.clone() as Arc<dyn ExtentStore>).build();
    tokio::spawn(async move { server.run().await.unwrap() });
    tokio::time::sleep(std::time::Duration::from_millis(150)).await;
    let s = Arc::new(TestServer {
        base_url: format!("http://127.0.0.1:{}", port),
        account: azurite_rs::DEFAULT_ACCOUNT.to_string(),
        key: azurite_rs::DEFAULT_ACCOUNT_KEY.to_string(),
    });
    create_container(&s, "race3").await;
    let source = format!("/{}/race3/source", s.account);
    assert_eq!(put(&s, &source, vec![1u8; 4096]).await.status(), 201);

    // Overwrite the source - releasing the data the copy has just read - at
    // the moment the copy is about to take its references.
    let (hs, hsource) = (s.clone(), source.clone());
    *extents.before_add_ref.lock().unwrap() = Some(Box::new(move || {
        Box::pin(async move {
            assert_eq!(put(&hs, &hsource, vec![2u8; 4096]).await.status(), 201);
        })
    }));
    let dest = format!("/{}/race3/dest", s.account);
    let source_url = format!("{}{}", s.base_url, source);
    let copy = signed_request(&s, "PUT", &dest, &[], &[("x-ms-copy-source", source_url.as_str()), ("If-None-Match", "*")], vec![]).await;
    assert_eq!(copy.status(), 202);
    assert!(extents.before_add_ref.lock().unwrap().is_none(), "the source was overwritten during the copy");
    assert_readable(&s, &dest, &[vec![1u8; 4096], vec![2u8; 4096]], "the copy").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_copy_takes_its_source_references_before_evaluating_the_destination_condition() {
    let port = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
    let extents = Arc::new(HookedExtents { inner: MemoryExtentStore::new(), before_add_ref: Mutex::new(None) });
    let config = Config { host: "127.0.0.1".to_string(), blob_port: port, ..Config::default() };
    let server = BlobServerBuilder::new().config(config).extents(extents.clone() as Arc<dyn ExtentStore>).build();
    tokio::spawn(async move { server.run().await.unwrap() });
    tokio::time::sleep(std::time::Duration::from_millis(150)).await;
    let s = TestServer {
        base_url: format!("http://127.0.0.1:{}", port),
        account: azurite_rs::DEFAULT_ACCOUNT.to_string(),
        key: azurite_rs::DEFAULT_ACCOUNT_KEY.to_string(),
    };
    create_container(&s, "order").await;
    let source = format!("/{}/order/source", s.account);
    let dest = format!("/{}/order/dest", s.account);
    assert_eq!(put(&s, &source, vec![1u8; 4096]).await.status(), 201);
    assert_eq!(put(&s, &dest, vec![2u8; 4096]).await.status(), 201);
    let before = extents.total_size().await;

    // The hook records that the copy took a source reference.
    let taken = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let t = taken.clone();
    *extents.before_add_ref.lock().unwrap() = Some(Box::new(move || {
        Box::pin(async move { t.store(true, std::sync::atomic::Ordering::SeqCst) })
    }));
    let source_url = format!("{}{}", s.base_url, source);
    let copy = signed_request(&s, "PUT", &dest, &[], &[("x-ms-copy-source", source_url.as_str()), ("If-None-Match", "*")], vec![]).await;
    assert_eq!(copy.status(), 412);
    assert!(taken.load(std::sync::atomic::Ordering::SeqCst), "the source references are taken before the destination condition is evaluated");
    // The failed copy released what it took; both blobs are intact.
    assert_eq!(extents.total_size().await, before);
    assert_readable(&s, &source, &[vec![1u8; 4096]], "the source").await;
    assert_readable(&s, &dest, &[vec![2u8; 4096]], "the destination").await;
}
