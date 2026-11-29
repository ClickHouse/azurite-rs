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

#[tokio::test]
async fn create_permission_alone_never_overwrites_an_existing_blob() {
    let server = TestServer::start_strict().await;
    let r = signed_request(&server, "PUT", &format!("/{}/createonly", server.account), &[("restype", "container")], &[], vec![]).await;
    assert_eq!(r.status(), 201);
    let blob = |name: &str| format!("/{}/createonly/{}", server.account, name);
    let bb = [("x-ms-blob-type", "BlockBlob")];
    let c = container_sas(&server, "createonly", "c");
    let w = container_sas(&server, "createonly", "w");

    // Put Blob: create is enough for a new blob, not for an existing one.
    assert_eq!(with_sas(&server, "PUT", &blob("a"), "", &c, &bb, b"first").await, 201);
    assert_eq!(with_sas(&server, "PUT", &blob("a"), "", &c, &bb, b"second").await, 403);
    assert_eq!(with_sas(&server, "PUT", &blob("a"), "", &w, &bb, b"third").await, 201);

    // Copy Blob: likewise for the destination (the source read is
    // authorized by the account key here: the source URL is signed below).
    let source_sas = container_sas(&server, "createonly", "r");
    let source = format!("{}{}?{}", server.base_url, blob("a"), source_sas);
    let copy = [("x-ms-copy-source", source.as_str())];
    assert_eq!(with_sas(&server, "PUT", &blob("b"), "", &c, &copy, b"").await, 202);
    assert_eq!(with_sas(&server, "PUT", &blob("b"), "", &c, &copy, b"").await, 403);
    assert_eq!(with_sas(&server, "PUT", &blob("b"), "", &w, &copy, b"").await, 202);
}

#[tokio::test]
async fn a_copy_under_a_sas_must_be_allowed_to_read_its_source() {
    let server = TestServer::start_strict().await;
    for (name, public) in [("private", None), ("public", Some("blob")), ("dest", None)] {
        let mut h = vec![];
        if let Some(level) = public {
            h.push(("x-ms-blob-public-access", level));
        }
        let r = signed_request(&server, "PUT", &format!("/{}/{}", server.account, name), &[("restype", "container")], &h, vec![]).await;
        assert_eq!(r.status(), 201);
        if name != "dest" {
            let r = signed_request(&server, "PUT", &format!("/{}/{}/src", server.account, name), &[], &[("x-ms-blob-type", "BlockBlob")], b"secret".to_vec()).await;
            assert_eq!(r.status(), 201);
        }
    }
    let dest_sas = container_sas(&server, "dest", "cw");
    let dest = |n: &str| format!("/{}/dest/{}", server.account, n);
    let src = |c: &str| format!("{}/{}/{}/src", server.base_url, server.account, c);

    // A private source with no authorization of its own: refused.
    let private = src("private");
    assert_eq!(with_sas(&server, "PUT", &dest("one"), "", &dest_sas, &[("x-ms-copy-source", private.as_str())], b"").await, 403);
    // The same source with a SAS granting read on it: copied.
    let signed = format!("{}?{}", private, container_sas(&server, "private", "r"));
    assert_eq!(with_sas(&server, "PUT", &dest("two"), "", &dest_sas, &[("x-ms-copy-source", signed.as_str())], b"").await, 202);
    // A SAS on the source that does not grant read: refused.
    let no_read = format!("{}?{}", private, container_sas(&server, "private", "w"));
    assert_eq!(with_sas(&server, "PUT", &dest("three"), "", &dest_sas, &[("x-ms-copy-source", no_read.as_str())], b"").await, 403);
    // A source in a container with public read access: copied.
    let public = src("public");
    assert_eq!(with_sas(&server, "PUT", &dest("four"), "", &dest_sas, &[("x-ms-copy-source", public.as_str())], b"").await, 202);
    // Under the account key, the account's own private source is readable.
    let r = signed_request(&server, "PUT", &dest("five"), &[], &[("x-ms-copy-source", private.as_str())], vec![]).await;
    assert_eq!(r.status(), 202);
}

async fn copy_setup(server: &TestServer) {
    for name in ["srcc", "dstc"] {
        let r = signed_request(server, "PUT", &format!("/{}/{}", server.account, name), &[("restype", "container")], &[], vec![]).await;
        assert_eq!(r.status(), 201);
    }
    for name in ["src", "dir/a%20b.bin"] {
        let r = signed_request(server, "PUT", &format!("/{}/srcc/{}", server.account, name), &[], &[("x-ms-blob-type", "BlockBlob")], b"secret".to_vec()).await;
        assert_eq!(r.status(), 201);
    }
}

#[tokio::test]
async fn a_copy_source_sas_must_grant_read_whatever_its_url_selects() {
    let server = TestServer::start_strict().await;
    copy_setup(&server).await;
    let dest_sas = container_sas(&server, "dstc", "cw");
    let dest = format!("/{}/dstc/out", server.account);
    // A list-only SAS on a source URL that also selects a container listing.
    let src = format!("{}/{}/srcc/src?restype=container&comp=list&{}", server.base_url, server.account, container_sas(&server, "srcc", "l"));
    assert_eq!(with_sas(&server, "PUT", &dest, "", &dest_sas, &[("x-ms-copy-source", src.as_str())], b"").await, 403);
    // A read SAS on the same URL shape: copied.
    let src = format!("{}/{}/srcc/src?restype=container&comp=list&{}", server.base_url, server.account, container_sas(&server, "srcc", "r"));
    assert_eq!(with_sas(&server, "PUT", &dest, "", &dest_sas, &[("x-ms-copy-source", src.as_str())], b"").await, 202);
}

#[tokio::test]
async fn a_sas_copy_reads_a_source_whose_name_is_percent_encoded() {
    let server = TestServer::start_strict().await;
    copy_setup(&server).await;
    let dest_sas = container_sas(&server, "dstc", "cw");
    let src = format!("{}/{}/srcc/dir/a%20b.bin?{}", server.base_url, server.account, container_sas(&server, "srcc", "r"));
    let dest = format!("/{}/dstc/spaced", server.account);
    assert_eq!(with_sas(&server, "PUT", &dest, "", &dest_sas, &[("x-ms-copy-source", src.as_str())], b"").await, 202);
    let r = signed_request(&server, "GET", &dest, &[], &[], vec![]).await;
    assert_eq!(r.bytes().await.unwrap().as_ref(), b"secret");
}

#[tokio::test]
async fn the_recorded_copy_source_carries_no_sas() {
    let server = TestServer::start_strict().await;
    copy_setup(&server).await;
    let sas = container_sas(&server, "srcc", "r");
    let src = format!("{}/{}/srcc/src?{}", server.base_url, server.account, sas);
    let dest = format!("/{}/dstc/recorded", server.account);
    let r = signed_request(&server, "PUT", &dest, &[], &[("x-ms-copy-source", src.as_str())], vec![]).await;
    assert_eq!(r.status(), 202);
    let r = signed_request(&server, "HEAD", &dest, &[], &[], vec![]).await;
    let recorded = r.headers().get("x-ms-copy-source").unwrap().to_str().unwrap().to_string();
    assert_eq!(recorded, format!("{}/{}/srcc/src", server.base_url, server.account), "the SAS is stripped");
    assert!(!recorded.contains("sig="));
}

#[tokio::test]
async fn the_recorded_copy_source_carries_no_sas_even_with_encoded_parameter_names() {
    let server = TestServer::start_strict().await;
    copy_setup(&server).await;
    // `%73ig` is `sig`, `%73v` is `sv`, as the SAS check decodes them.
    let src = format!("{}/{}/srcc/src?%73v=2021-08-06&%73ig=SECRETSIGNATURE&snapshot=x", server.base_url, server.account);
    let dest = format!("/{}/dstc/encoded-keys", server.account);
    let r = signed_request(&server, "PUT", &dest, &[], &[("x-ms-copy-source", src.as_str())], vec![]).await;
    assert_eq!(r.status(), 202);
    let r = signed_request(&server, "HEAD", &dest, &[], &[], vec![]).await;
    let recorded = r.headers().get("x-ms-copy-source").unwrap().to_str().unwrap().to_string();
    assert!(!recorded.contains("SECRETSIGNATURE") && !recorded.contains("%73"), "{}", recorded);
    assert!(recorded.ends_with("?snapshot=x"), "other parameters are kept: {}", recorded);
}

#[tokio::test]
async fn a_sas_copy_reads_a_relative_source_path_with_or_without_its_leading_slash() {
    let server = TestServer::start_strict().await;
    copy_setup(&server).await;
    let dest_sas = container_sas(&server, "dstc", "cw");
    let sas = container_sas(&server, "srcc", "r");
    for (i, src) in [
        format!("/{}/srcc/dir/a%20b.bin?{}", server.account, sas),
        format!("{}/srcc/dir/a%20b.bin?{}", server.account, sas),
    ]
    .iter()
    .enumerate()
    {
        let dest = format!("/{}/dstc/relative-{}", server.account, i);
        assert_eq!(with_sas(&server, "PUT", &dest, "", &dest_sas, &[("x-ms-copy-source", src.as_str())], b"").await, 202, "{}", src);
    }
}
