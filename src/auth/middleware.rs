//! Authentication middleware for Azure Blob Storage API.

use std::sync::Arc;

use crate::config::Config;
use crate::context::RequestContext;
use crate::error::{ErrorCode, StorageError, StorageResult};

use super::{
    account_sas::{get_required_permission, get_resource_type, AccountSasParameters},
    blob_sas::{get_blob_required_permission, BlobSasParameters},
    shared_key::validate_shared_key,
};

/// Authentication result containing the authenticated account.
#[derive(Debug, Clone)]
pub struct AuthResult {
    pub account: String,
    pub is_anonymous: bool,
    /// How the request was authorized.
    pub auth: crate::context::RequestAuth,
}

/// Authenticates a request using available authentication methods.
pub fn authenticate(ctx: &RequestContext, config: &Config) -> StorageResult<AuthResult> {
    // Log all incoming requests for debugging
    tracing::debug!(
        "AUTH REQUEST: method={} account={} container={:?} blob={:?}",
        ctx.method,
        ctx.account,
        ctx.container,
        ctx.blob
    );
    tracing::debug!("AUTH QUERY PARAMS: {:?}", ctx.query_params);

    // Check for Authorization header (SharedKey)
    if ctx.header("authorization").is_some() {
        tracing::debug!("AUTH: Using SharedKey authentication");
        validate_shared_key(ctx, config)?;
        return Ok(AuthResult {
            account: ctx.account.clone(),
            is_anonymous: false,
            auth: crate::context::RequestAuth::SharedKey,
        });
    }

    // Check for Account SAS token
    if let Some(account_sas) = AccountSasParameters::from_query(&ctx.query_params) {
        tracing::debug!("AUTH: Found Account SAS token");
        let resource_type = get_resource_type(ctx);
        let required_permission = get_required_permission(ctx);
        account_sas.validate(ctx, config, resource_type, required_permission)?;
        return Ok(AuthResult {
            account: ctx.account.clone(),
            is_anonymous: false,
            auth: crate::context::RequestAuth::Sas { permissions: account_sas.signed_permissions.clone() },
        });
    }

    // Check for Blob SAS token
    if let Some(blob_sas) = BlobSasParameters::from_query(&ctx.query_params) {
        tracing::debug!(
            "AUTH: Found Blob SAS token - sr={} sp={} se={} sig={}",
            blob_sas.signed_resource,
            blob_sas.signed_permissions,
            blob_sas.signed_expiry,
            &blob_sas.signature[..20.min(blob_sas.signature.len())]
        );
        let required_permission = get_blob_required_permission(ctx);
        tracing::debug!("AUTH: Required permission: {}", required_permission);
        blob_sas.validate(ctx, config, required_permission)?;
        return Ok(AuthResult {
            account: ctx.account.clone(),
            is_anonymous: false,
            auth: crate::context::RequestAuth::Sas { permissions: blob_sas.signed_permissions.clone() },
        });
    }

    // A SAS that lacks a required field (e.g. `se` or `sig`) is not a valid
    // SAS; it is rejected rather than treated as an anonymous request.
    if ["sig", "sv", "se", "sp", "sr", "ss"].iter().any(|k| ctx.query_params.contains_key(*k)) {
        return Err(StorageError::new(ErrorCode::AuthorizationFailure));
    }

    tracing::debug!("AUTH: No SAS token found in query params, checking anonymous access");

    // Check if account exists (for anonymous access)
    if config.get_account_key(&ctx.account).is_some() {
        // Allow anonymous access (public containers will be checked at handler level)
        return Ok(AuthResult {
            account: ctx.account.clone(),
            is_anonymous: true,
            auth: crate::context::RequestAuth::None,
        });
    }

    // No valid authentication
    Err(StorageError::new(ErrorCode::AuthenticationFailed))
}

/// Checks if a request requires authentication.
pub fn requires_auth(ctx: &RequestContext) -> bool {
    // Most operations require authentication
    // Public containers allow anonymous read access, but that's checked separately
    true
}
