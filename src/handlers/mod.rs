//! Request handlers for Azure Blob Storage API.

mod append_blob;
mod batch;
mod blob;
mod block_blob;
mod container;
mod page_blob;
mod service;

pub use append_blob::*;
pub use batch::*;
pub use blob::*;
pub use block_blob::*;
pub use container::*;
pub use page_blob::*;
pub use service::*;

use axum::body::Body;
use axum::http::{HeaderMap, HeaderValue, Response, StatusCode};
use chrono::Utc;
use std::collections::HashSet;
use std::sync::Arc;
use uuid::Uuid;

use crate::context::format_http_date;
use crate::error::StorageResult;
use crate::models::{BlobModel, ExtentChunk};
use crate::storage::{ExtentStore, MetadataStore, WriteConditions};

/// Creates common response headers for Azure Blob Storage API responses.
pub fn common_headers() -> HeaderMap {
    let mut headers = HeaderMap::new();
    headers.insert("x-ms-request-id", HeaderValue::from_str(&Uuid::new_v4().to_string()).unwrap());
    headers.insert("x-ms-version", HeaderValue::from_static("2021-10-04"));
    headers.insert("Date", HeaderValue::from_str(&format_http_date(&Utc::now())).unwrap());
    headers.insert("server", HeaderValue::from_static("Azurite-Blob/3.31.0"));
    headers
}

/// Adds ETag and Last-Modified headers.
pub fn add_blob_headers(headers: &mut HeaderMap, etag: &str, last_modified: &chrono::DateTime<Utc>) {
    headers.insert("ETag", HeaderValue::from_str(etag).unwrap());
    headers.insert("Last-Modified", HeaderValue::from_str(&format_http_date(last_modified)).unwrap());
}

/// Builds a response with the given status, headers, and body.
pub fn build_response(status: StatusCode, headers: HeaderMap, body: Body) -> Response<Body> {
    let mut response = Response::builder()
        .status(status)
        .body(body)
        .unwrap();
    *response.headers_mut() = headers;
    response
}

/// Saves `blob` (creating or replacing) and decrements refcounts for any
/// extents that the previous blob referenced but the new blob does not.
/// This is the central place to prevent extent leaks on overwrite.
pub async fn put_blob_release_extents(
    metadata: &Arc<dyn MetadataStore>,
    extents: &Arc<dyn ExtentStore>,
    blob: BlobModel,
) -> StorageResult<()> {
    put_blob_release_extents_if(metadata, extents, blob, &WriteConditions::default()).await
}

/// Takes a reference on each extent of `chunks`, one per occurrence, so the
/// data stays alive while the caller publishes it even if its current owner
/// (a staged block, a source blob) is replaced and released concurrently.
/// When any extent is already gone, releases the references taken and
/// returns `None`.
pub async fn acquire_extent_refs(extents: &Arc<dyn ExtentStore>, chunks: &[ExtentChunk]) -> Option<()> {
    for (i, chunk) in chunks.iter().enumerate() {
        if extents.add_ref(&chunk.id).await.is_err() {
            release_extent_refs(extents, &chunks[..i]).await;
            return None;
        }
    }
    Some(())
}

/// Releases one reference per occurrence of each extent of `chunks`.
pub async fn release_extent_refs(extents: &Arc<dyn ExtentStore>, chunks: &[ExtentChunk]) {
    for chunk in chunks {
        let _ = extents.delete(&chunk.id).await;
    }
}

/// Stores `blob`, whose extents the caller holds its own references to (see
/// `acquire_extent_refs`), if `conditions` hold for the blob it replaces
/// (checked atomically with the insert). On success the replaced blob's
/// references are all released; on failure the caller's references to
/// `blob`'s extents are released and nothing is stored.
pub async fn publish_blob_with_own_refs(
    metadata: &Arc<dyn MetadataStore>,
    extents: &Arc<dyn ExtentStore>,
    blob: BlobModel,
    conditions: &WriteConditions,
) -> StorageResult<()> {
    let chunks = blob.extent_chunks.clone();
    match metadata.put_blob_if(blob, conditions).await {
        Ok(old) => {
            if let Some(old) = old {
                release_extent_refs(extents, &old.extent_chunks).await;
            }
            Ok(())
        }
        Err(e) => {
            release_extent_refs(extents, &chunks).await;
            Err(e)
        }
    }
}

/// Like `put_blob_release_extents`, but only when `conditions` hold for the
/// blob being replaced (checked atomically with the insert). On failure
/// nothing is stored and no extent is released; the caller still owns the
/// extents of `blob`.
pub async fn put_blob_release_extents_if(
    metadata: &Arc<dyn MetadataStore>,
    extents: &Arc<dyn ExtentStore>,
    blob: BlobModel,
    conditions: &WriteConditions,
) -> StorageResult<()> {
    let new_extent_ids: HashSet<String> = blob
        .extent_chunks
        .iter()
        .map(|c| c.id.clone())
        .collect();
    let old = metadata.put_blob_if(blob, conditions).await?;
    if let Some(old) = old {
        for chunk in &old.extent_chunks {
            if !new_extent_ids.contains(&chunk.id) {
                let _ = extents.delete(&chunk.id).await;
            }
        }
    }
    Ok(())
}
