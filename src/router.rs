//! Request routing for Azure Blob Storage API.

use axum::{
    body::Body,
    extract::{DefaultBodyLimit, Path, Query, State},
    http::{header, HeaderMap, Method, Response, StatusCode, Uri},
    response::IntoResponse,
    routing::{delete, get, head, post, put},
    Router,
};
use bytes::Bytes;
use std::collections::HashMap;
use std::sync::Arc;

use crate::auth::authenticate;
use crate::config::Config;
use crate::context::RequestContext;
use crate::error::{ErrorCode, StorageError, StorageResult};
use crate::handlers;
use crate::models::PublicAccessLevel;
use crate::storage::{ExtentStore, MetadataStore};

/// Converts an error response for HEAD requests by removing the body.
/// HEAD responses must not have a body, so we keep headers but set empty body.
fn error_response_for_method(error: StorageError, method: &Method, request_id: &str) -> Response<Body> {
    let response = error.with_request_id(request_id).into_response();

    if method == Method::HEAD {
        // For HEAD requests, remove the body but keep headers
        let (mut parts, _) = response.into_parts();
        // Remove content-length header since there's no body
        parts.headers.remove(header::CONTENT_LENGTH);
        // Remove content-type header to prevent Azure SDK from trying to parse empty XML body
        // Azure SDK tries to parse XML if Content-Type contains "xml", which fails on empty body
        parts.headers.remove(header::CONTENT_TYPE);
        Response::from_parts(parts, Body::empty())
    } else {
        response
    }
}

/// Application state shared between handlers.
#[derive(Clone)]
pub struct AppState {
    pub config: Arc<Config>,
    pub metadata: Arc<dyn MetadataStore>,
    pub extents: Arc<dyn ExtentStore>,
}

/// Creates the main router for the blob service.
pub fn create_router(state: AppState) -> Router {
    Router::new()
        // Service-level routes (no container/blob)
        .route("/", get(service_handler).put(service_handler).post(service_handler).head(service_handler))
        .route("/:account", get(service_handler).put(service_handler).post(service_handler).head(service_handler))
        .route("/:account/", get(service_handler).put(service_handler).post(service_handler).head(service_handler))
        // Container-level routes
        .route("/:account/:container", get(container_handler).put(container_handler).delete(container_handler).head(container_handler).post(container_handler))
        // Blob-level routes (with catch-all for blob path)
        .route("/:account/:container/*blob", get(blob_handler).put(blob_handler).delete(blob_handler).head(blob_handler).post(blob_handler))
        // Disable the default 2 MiB body size limit; blob uploads can be up to 5000 MiB.
        .layer(DefaultBodyLimit::disable())
        .with_state(state)
}

/// Whether an unauthenticated request may proceed: only reads of a container
/// whose public access level allows them (`blob`: blob reads; `container`:
/// blob reads and listing).
async fn anonymous_read_allowed(ctx: &RequestContext, state: &AppState) -> bool {
    if ctx.method != Method::GET && ctx.method != Method::HEAD {
        return false;
    }
    let Some(container) = ctx.container.as_ref() else {
        return false;
    };
    let Ok(model) = state.metadata.get_container(&ctx.account, container).await else {
        return false;
    };
    match model.properties.public_access {
        PublicAccessLevel::Container => ctx.is_blob_request() || ctx.comp() == Some("list") || ctx.comp().is_none(),
        PublicAccessLevel::Blob => ctx.is_blob_request() && ctx.comp().is_none(),
        PublicAccessLevel::None => false,
    }
}

/// Handles a request, logging method, path, status, and duration to stderr.
async fn handle_request(
    state: &AppState,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    params: HashMap<String, String>,
    query: HashMap<String, String>,
    body: Bytes,
) -> Response<Body> {
    use std::sync::atomic::{AtomicU64, Ordering};
    static REQ_ID: AtomicU64 = AtomicU64::new(0);
    let req_id = REQ_ID.fetch_add(1, Ordering::Relaxed);
    let t0 = std::time::Instant::now();
    let path = uri.path().to_string();
    tracing::info!("[{}] > {} {}", req_id, method, path);

    let mut ctx = match RequestContext::new(method.clone(), uri, headers, params, query) {
        Ok(ctx) => ctx,
        Err(e) => {
            let resp = error_response_for_method(e, &method, "");
            log_request(req_id, &method, &path, resp.status().as_u16(), t0);
            return resp;
        }
    };

    let auth = match authenticate(&ctx, &state.config) {
        Ok(auth) => auth,
        Err(e) => {
            let resp = error_response_for_method(e, &method, &ctx.request_id);
            log_request(req_id, &method, &path, resp.status().as_u16(), t0);
            return resp;
        }
    };
    ctx.auth = auth.auth.clone();
    if auth.is_anonymous && !state.config.allow_anonymous && !anonymous_read_allowed(&ctx, state).await {
        let e = StorageError::new(ErrorCode::AuthorizationFailure);
        let resp = error_response_for_method(e, &method, &ctx.request_id);
        log_request(req_id, &method, &path, resp.status().as_u16(), t0);
        return resp;
    }

    let result = if ctx.is_service_request() {
        route_service_request(&ctx, state, body).await
    } else if ctx.is_blob_request() {
        route_blob_request(&ctx, state, body).await
    } else {
        route_container_request(&ctx, state, body).await
    };

    let resp = match result {
        Ok(response) => response,
        Err(e) => error_response_for_method(e, &method, &ctx.request_id),
    };
    log_request(req_id, &method, &path, resp.status().as_u16(), t0);
    resp
}

/// Log request completion.
#[inline]
fn log_request(req_id: u64, method: &Method, path: &str, status: u16, t0: std::time::Instant) {
    let elapsed = t0.elapsed();
    tracing::info!(
        "[{}] < {} {} {} {:.1}ms",
        req_id, method, path, status, elapsed.as_secs_f64() * 1000.0
    );
}

/// Handler for service-level operations.
async fn service_handler(
    State(state): State<AppState>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    Path(params): Path<HashMap<String, String>>,
    Query(query): Query<HashMap<String, String>>,
    body: Bytes,
) -> Response<Body> {
    handle_request(&state, method, uri, headers, params, query, body).await
}

/// Handler for container-level operations.
async fn container_handler(
    State(state): State<AppState>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    Path(params): Path<HashMap<String, String>>,
    Query(query): Query<HashMap<String, String>>,
    body: Bytes,
) -> Response<Body> {
    handle_request(&state, method, uri, headers, params, query, body).await
}

/// Handler for blob-level operations.
async fn blob_handler(
    State(state): State<AppState>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    Path(params): Path<HashMap<String, String>>,
    Query(query): Query<HashMap<String, String>>,
    body: Bytes,
) -> Response<Body> {
    handle_request(&state, method, uri, headers, params, query, body).await
}

/// Routes service-level requests.
async fn route_service_request(
    ctx: &RequestContext,
    state: &AppState,
    body: Bytes,
) -> StorageResult<Response<Body>> {
    let restype = ctx.restype();
    let comp = ctx.comp();

    match (ctx.method.as_str(), restype, comp) {
        // List containers
        ("GET", None, Some("list")) => {
            handlers::list_containers(ctx, state.metadata.clone()).await
        }
        // Get service properties
        ("GET", Some("service"), Some("properties")) => {
            handlers::get_service_properties(ctx, state.metadata.clone()).await
        }
        // Set service properties
        ("PUT", Some("service"), Some("properties")) => {
            handlers::set_service_properties(ctx, state.metadata.clone(), body).await
        }
        // Get service stats
        ("GET", Some("service"), Some("stats")) => {
            handlers::get_service_stats(ctx).await
        }
        // Get account info
        ("GET" | "HEAD", Some("account"), Some("properties")) => {
            handlers::get_account_info(ctx).await
        }
        // Get user delegation key
        ("POST", Some("service"), Some("userdelegationkey")) => {
            handlers::get_user_delegation_key(ctx, body).await
        }
        // Filter blobs (service level)
        ("GET", None, Some("blobs")) => {
            handlers::filter_blobs_service(ctx, state.metadata.clone()).await
        }
        // Submit batch
        ("POST", None, Some("batch")) => {
            handlers::submit_batch(ctx, state.metadata.clone(), state.extents.clone(), body).await
        }
        _ => Err(StorageError::new(ErrorCode::UnsupportedHttpVerb)),
    }
}

/// Routes container-level requests.
async fn route_container_request(
    ctx: &RequestContext,
    state: &AppState,
    body: Bytes,
) -> StorageResult<Response<Body>> {
    let restype = ctx.restype();
    let comp = ctx.comp();

    match (ctx.method.as_str(), restype, comp) {
        // Create container
        ("PUT", Some("container"), None) => {
            handlers::create_container(ctx, state.metadata.clone()).await
        }
        // Delete container
        ("DELETE", Some("container"), None) => {
            handlers::delete_container(ctx, state.metadata.clone(), state.extents.clone()).await
        }
        // Get container properties
        ("GET" | "HEAD", Some("container"), None) => {
            handlers::get_container_properties(ctx, state.metadata.clone()).await
        }
        // Set container metadata
        ("PUT", Some("container"), Some("metadata")) => {
            handlers::set_container_metadata(ctx, state.metadata.clone()).await
        }
        // Get container ACL
        ("GET", Some("container"), Some("acl")) => {
            handlers::get_container_acl(ctx, state.metadata.clone()).await
        }
        // Set container ACL
        ("PUT", Some("container"), Some("acl")) => {
            handlers::set_container_acl(ctx, state.metadata.clone(), body).await
        }
        // List blobs
        ("GET", Some("container"), Some("list")) => {
            handlers::list_blobs(ctx, state.metadata.clone()).await
        }
        // Container lease
        ("PUT", Some("container"), Some("lease")) => {
            handlers::container_lease(ctx, state.metadata.clone()).await
        }
        // Restore container
        ("PUT", Some("container"), Some("undelete")) => {
            handlers::restore_container(ctx, state.metadata.clone()).await
        }
        // Filter blobs (container level)
        ("GET", Some("container"), Some("blobs")) => {
            // Similar to list blobs but with tag filtering
            handlers::list_blobs(ctx, state.metadata.clone()).await
        }
        // Submit batch (container level)
        ("POST", Some("container"), Some("batch")) => {
            handlers::submit_batch(ctx, state.metadata.clone(), state.extents.clone(), body).await
        }
        _ => Err(StorageError::new(ErrorCode::UnsupportedHttpVerb)),
    }
}

/// Routes blob-level requests.
async fn route_blob_request(
    ctx: &RequestContext,
    state: &AppState,
    body: Bytes,
) -> StorageResult<Response<Body>> {
    let comp = ctx.comp();
    let blob_type = ctx.blob_type();

    match (ctx.method.as_str(), comp) {
        // Download blob
        ("GET", None) => {
            handlers::download_blob(ctx, state.metadata.clone(), state.extents.clone()).await
        }
        // Get blob properties
        ("HEAD", None) => {
            handlers::get_blob_properties(ctx, state.metadata.clone()).await
        }
        // Delete blob
        ("DELETE", None) => {
            handlers::delete_blob(ctx, state.metadata.clone(), state.extents.clone()).await
        }
        // Upload blob or copy
        ("PUT", None) => {
            if ctx.copy_source().is_some() {
                handlers::copy_blob(ctx, &state.config, state.metadata.clone(), state.extents.clone()).await
            } else {
                match blob_type {
                    Some("PageBlob") => {
                        handlers::create_page_blob(ctx, state.metadata.clone(), state.extents.clone()).await
                    }
                    Some("AppendBlob") => {
                        handlers::create_append_blob(ctx, state.metadata.clone(), state.extents.clone()).await
                    }
                    _ => {
                        handlers::upload_block_blob(ctx, state.metadata.clone(), state.extents.clone(), body).await
                    }
                }
            }
        }
        // Stage block
        ("PUT", Some("block")) => {
            if ctx.query_param("fromURL").is_some() {
                handlers::stage_block_from_url(ctx, state.metadata.clone(), state.extents.clone()).await
            } else {
                handlers::stage_block(ctx, state.metadata.clone(), state.extents.clone(), body).await
            }
        }
        // Commit block list
        ("PUT", Some("blocklist")) => {
            handlers::commit_block_list(ctx, state.metadata.clone(), state.extents.clone(), body).await
        }
        // Get block list
        ("GET", Some("blocklist")) => {
            handlers::get_block_list(ctx, state.metadata.clone()).await
        }
        // Page operations
        ("PUT", Some("page")) => {
            let page_write = ctx.header("x-ms-page-write").unwrap_or("update");
            if page_write == "clear" {
                handlers::clear_pages(ctx, state.metadata.clone()).await
            } else {
                handlers::upload_pages(ctx, state.metadata.clone(), state.extents.clone(), body).await
            }
        }
        // Get page ranges
        ("GET", Some("pagelist")) => {
            if ctx.query_param("prevsnapshot").is_some() {
                handlers::get_page_ranges_diff(ctx, state.metadata.clone()).await
            } else {
                handlers::get_page_ranges(ctx, state.metadata.clone()).await
            }
        }
        // Append block
        ("PUT", Some("appendblock")) => {
            if ctx.query_param("fromUrl").is_some() || ctx.query_param("fromURL").is_some() {
                handlers::append_block_from_url(ctx, state.metadata.clone(), state.extents.clone()).await
            } else {
                handlers::append_block(ctx, state.metadata.clone(), state.extents.clone(), body).await
            }
        }
        // Seal append blob
        ("PUT", Some("seal")) => {
            handlers::seal_append_blob(ctx, state.metadata.clone()).await
        }
        // Set blob properties
        ("PUT", Some("properties")) => {
            // Check if this is a page blob resize or sequence number update
            if ctx.header("x-ms-blob-content-length").is_some() {
                handlers::resize_page_blob(ctx, state.metadata.clone()).await
            } else if ctx.header("x-ms-sequence-number-action").is_some() {
                handlers::update_sequence_number(ctx, state.metadata.clone()).await
            } else {
                handlers::set_blob_properties(ctx, state.metadata.clone()).await
            }
        }
        // Set blob metadata
        ("PUT", Some("metadata")) => {
            handlers::set_blob_metadata(ctx, state.metadata.clone()).await
        }
        // Blob lease
        ("PUT", Some("lease")) => {
            handlers::blob_lease(ctx, state.metadata.clone()).await
        }
        // Create snapshot
        ("PUT", Some("snapshot")) => {
            handlers::create_snapshot(ctx, state.metadata.clone(), state.extents.clone()).await
        }
        // Abort copy
        ("PUT", Some("copy")) => {
            handlers::abort_copy(ctx, state.metadata.clone()).await
        }
        // Set tier
        ("PUT", Some("tier")) => {
            handlers::set_blob_tier(ctx, state.metadata.clone()).await
        }
        // Get tags
        ("GET", Some("tags")) => {
            handlers::get_blob_tags(ctx, state.metadata.clone()).await
        }
        // Set tags
        ("PUT", Some("tags")) => {
            handlers::set_blob_tags(ctx, state.metadata.clone(), body).await
        }
        // Undelete blob
        ("PUT", Some("undelete")) => {
            handlers::undelete_blob(ctx, state.metadata.clone()).await
        }
        // Incremental copy (page blob)
        ("PUT", Some("incrementalcopy")) => {
            handlers::copy_incremental(ctx, state.metadata.clone()).await
        }
        // Query blob
        ("POST", Some("query")) => {
            // Simplified - return the blob content as-is
            handlers::download_blob(ctx, state.metadata.clone(), state.extents.clone()).await
        }
        _ => Err(StorageError::new(ErrorCode::UnsupportedHttpVerb)),
    }
}
