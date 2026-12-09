//! Memory release: after a container's blobs and staged blocks are deleted,
//! the server process's resident memory returns close to where it started.
//! Runs the real binary so the global allocator it ships with is measured.

#![cfg(target_os = "linux")]

mod common;

use common::{signed_request, TestServer};
use std::process::{Child, Command, Stdio};

const MIB: usize = 1024 * 1024;

struct Server {
    child: Child,
    handle: TestServer,
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

async fn spawn_server() -> Server {
    let port = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
    let child = Command::new(env!("CARGO_BIN_EXE_azurite-rs"))
        .args(["--blob-port", &port.to_string(), "--in-memory", "--silent"])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let handle = TestServer {
        base_url: format!("http://127.0.0.1:{}", port),
        account: azurite_rs::DEFAULT_ACCOUNT.to_string(),
        key: azurite_rs::DEFAULT_ACCOUNT_KEY.to_string(),
    };
    for _ in 0..100 {
        if std::net::TcpStream::connect(("127.0.0.1", port)).is_ok() {
            return Server { child, handle };
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    panic!("the server did not start");
}

/// Resident set size of a process, in bytes.
fn rss(pid: u32) -> usize {
    let status = std::fs::read_to_string(format!("/proc/{}/status", pid)).unwrap();
    let kb: usize = status
        .lines()
        .find(|l| l.starts_with("VmRSS:"))
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|v| v.parse().ok())
        .unwrap();
    kb * 1024
}

#[tokio::test]
async fn deleting_a_container_returns_its_memory() {
    use base64::{engine::general_purpose::STANDARD as BASE64, Engine};
    let server = spawn_server().await;
    let s = &server.handle;
    let pid = server.child.id();
    let container = format!("/{}/memory", s.account);
    let r = signed_request(s, "PUT", &container, &[("restype", "container")], &[], vec![]).await;
    assert_eq!(r.status(), 201);
    let baseline = rss(pid);

    // From 32 concurrent writers, as a busy client does: thousands of blobs
    // of mixed sizes (1 KiB to 256 KiB), committed blocks, and blocks that
    // are staged but never committed.
    let server_handle = std::sync::Arc::new(TestServer { base_url: s.base_url.clone(), account: s.account.clone(), key: s.key.clone() });
    let mut tasks = Vec::new();
    for w in 0..32usize {
        let s = server_handle.clone();
        let container = container.clone();
        tasks.push(tokio::spawn(async move {
            for i in 0..120usize {
                let len = 1024 + ((w * 7919 + i * 104729) % (256 * 1024));
                let r = signed_request(&s, "PUT", &format!("{}/blob-{}-{}", container, w, i), &[], &[("x-ms-blob-type", "BlockBlob")], vec![w as u8; len]).await;
                assert_eq!(r.status(), 201);
            }
            let ids: Vec<String> = (0..8).map(|i| BASE64.encode(format!("{:016x}{:016x}", w, i))).collect();
            for (blob, commit) in [("committed", true), ("uncommitted", false)] {
                for id in &ids {
                    let r = signed_request(&s, "PUT", &format!("{}/{}-{}", container, blob, w), &[("comp", "block"), ("blockid", id)], &[], vec![1u8; 256 * 1024]).await;
                    assert_eq!(r.status(), 201);
                }
                if commit {
                    let list: String = ids.iter().map(|id| format!("<Latest>{}</Latest>", id)).collect();
                    let xml = format!("<?xml version=\"1.0\" encoding=\"utf-8\"?><BlockList>{}</BlockList>", list);
                    let r = signed_request(&s, "PUT", &format!("{}/{}-{}", container, blob, w), &[("comp", "blocklist")], &[], xml.into_bytes()).await;
                    assert_eq!(r.status(), 201);
                }
            }
        }));
    }
    for t in tasks {
        t.await.unwrap();
    }
    let filled = rss(pid);
    assert!(filled >= baseline + 200 * MIB, "the data is resident: baseline {} filled {}", baseline / MIB, filled / MIB);

    eprintln!("baseline {} MiB, filled {} MiB", baseline / MIB, filled / MIB);
    let r = signed_request(s, "DELETE", &container, &[("restype", "container")], &[], vec![]).await;
    assert_eq!(r.status(), 202);

    // At least nine tenths of the memory the data took is returned. What
    // stays is the allocator's own: per-thread caches and partly used runs in
    // each arena, which grow with the number of cores and with the
    // allocator's page size, not with the data. (The system allocator keeps
    // most of the data's memory resident.)
    let allowed = baseline + ((filled - baseline) / 10).max(32 * MIB);

    // Allow the allocator a moment to return freed pages.
    let mut after = rss(pid);
    for _ in 0..50 {
        if after <= allowed {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        after = rss(pid);
    }
    eprintln!("after delete {} MiB", after / MIB);
    assert!(
        after <= allowed,
        "RSS after delete: baseline {} MiB, filled {} MiB, after delete {} MiB",
        baseline / MIB,
        filled / MIB,
        after / MIB
    );
}
