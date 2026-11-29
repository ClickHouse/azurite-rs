//! Service SAS permission tests: each operation accepts the permissions
//! Azure Storage accepts for it.

mod common;

use base64::{engine::general_purpose::STANDARD as BASE64, Engine};
use common::{signed_request, TestServer};
use hmac::{Hmac, Mac};
use percent_encoding::{utf8_percent_encode, NON_ALPHANUMERIC};
use sha2::Sha256;

const VERSION: &str = "2021-08-06";

/// A container SAS (`sr=c`) with `permissions`, signed with the account key.
fn container_sas(server: &TestServer, container: &str, permissions: &str) -> String {
    let now = chrono::Utc::now();
    let st = (now - chrono::Duration::minutes(5)).format("%Y-%m-%dT%H:%M:%SZ").to_string();
    let se = (now + chrono::Duration::hours(1)).format("%Y-%m-%dT%H:%M:%SZ").to_string();
    let resource = format!("/blob/{}/{}", server.account, container);
    let to_sign = format!("{permissions}\n{st}\n{se}\n{resource}\n\n\nhttp,https\n{VERSION}\nc\n\n\n\n\n\n\n");
    let mut mac = Hmac::<Sha256>::new_from_slice(&BASE64.decode(&server.key).unwrap()).unwrap();
    mac.update(to_sign.as_bytes());
    let sig = BASE64.encode(mac.finalize().into_bytes());
    let enc = |s: &str| utf8_percent_encode(s, NON_ALPHANUMERIC).to_string();
    format!("sv={VERSION}&sr=c&sp={permissions}&st={}&se={}&spr=http,https&sig={}", enc(&st), enc(&se), enc(&sig))
}

async fn with_sas(server: &TestServer, method: &str, path: &str, query: &str, sas: &str, headers: &[(&str, &str)], body: &[u8]) -> u16 {
    let sep = if query.is_empty() { String::new() } else { format!("{}&", query) };
    let mut req = reqwest::Client::new()
        .request(reqwest::Method::from_bytes(method.as_bytes()).unwrap(), format!("{}{}?{}{}", server.base_url, path, sep, sas))
        .header("x-ms-version", VERSION);
    for (k, v) in headers {
        req = req.header(*k, *v);
    }
    req.body(body.to_vec()).send().await.unwrap().status().as_u16()
}

#[tokio::test]
async fn sas_permissions_follow_the_per_operation_table() {
    let server = TestServer::start_strict().await;
    let r = signed_request(&server, "PUT", &format!("/{}/perm", server.account), &[("restype", "container")], &[], vec![]).await;
    assert_eq!(r.status(), 201);
    let blob = |name: &str| format!("/{}/perm/{}", server.account, name);
    let block_id = utf8_percent_encode(&BASE64.encode(format!("{:032x}", 1)), NON_ALPHANUMERIC).to_string();
    let put_block = format!("comp=block&blockid={}", block_id);
    let list = format!("<?xml version=\"1.0\" encoding=\"utf-8\"?><BlockList><Latest>{}</Latest></BlockList>", BASE64.encode(format!("{:032x}", 1)));
    let bb = [("x-ms-blob-type", "BlockBlob")];

    // Put Block and Put Block List need write; add is not enough.
    let rcwdl = container_sas(&server, "perm", "rcwdl");
    assert_eq!(with_sas(&server, "PUT", &blob("blocks"), &put_block, &rcwdl, &[], b"block").await, 201);
    assert_eq!(with_sas(&server, "PUT", &blob("blocks"), "comp=blocklist", &rcwdl, &[], list.as_bytes()).await, 201);
    let a = container_sas(&server, "perm", "a");
    assert_eq!(with_sas(&server, "PUT", &blob("blocks2"), &put_block, &a, &[], b"block").await, 403);

    // Put Blob accepts create or write.
    let c = container_sas(&server, "perm", "c");
    assert_eq!(with_sas(&server, "PUT", &blob("by-create"), "", &c, &bb, b"x").await, 201);
    let w = container_sas(&server, "perm", "w");
    assert_eq!(with_sas(&server, "PUT", &blob("by-write"), "", &w, &bb, b"x").await, 201);
    let r = container_sas(&server, "perm", "r");
    assert_eq!(with_sas(&server, "PUT", &blob("by-read"), "", &r, &bb, b"x").await, 403);

    // List Blobs needs list; read is not enough.
    let container = format!("/{}/perm", server.account);
    assert_eq!(with_sas(&server, "GET", &container, "restype=container&comp=list", &r, &[], b"").await, 403);
    let l = container_sas(&server, "perm", "l");
    assert_eq!(with_sas(&server, "GET", &container, "restype=container&comp=list", &l, &[], b"").await, 200);
    assert_eq!(with_sas(&server, "GET", &blob("by-write"), "", &r, &[], b"").await, 200);
}
