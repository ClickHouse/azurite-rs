//! Write preconditions on a destination blob.

use chrono::{DateTime, Utc};

use crate::context::RequestContext;
use crate::error::{ErrorCode, StorageError, StorageResult};
use crate::models::BlobModel;

/// The conditional headers of a write request (Put Blob, Put Block List,
/// Copy Blob), evaluated against the destination blob.
#[derive(Debug, Clone, Default)]
pub struct WriteConditions {
    pub if_match: Option<String>,
    pub if_none_match: Option<String>,
    pub if_modified_since: Option<DateTime<Utc>>,
    pub if_unmodified_since: Option<DateTime<Utc>>,
}

/// An ETag without surrounding quotes or a weak prefix.
fn bare_etag(etag: &str) -> &str {
    let etag = etag.trim();
    let etag = etag.strip_prefix("W/").unwrap_or(etag);
    etag.trim_matches('"')
}

impl WriteConditions {
    /// Reads the conditional headers of a request.
    pub fn from_request(ctx: &RequestContext) -> Self {
        Self {
            if_match: ctx.if_match().map(str::to_string),
            if_none_match: ctx.if_none_match().map(str::to_string),
            if_modified_since: ctx.if_modified_since(),
            if_unmodified_since: ctx.if_unmodified_since(),
        }
    }

    /// Whether the request carries no condition.
    pub fn is_empty(&self) -> bool {
        self.if_match.is_none()
            && self.if_none_match.is_none()
            && self.if_modified_since.is_none()
            && self.if_unmodified_since.is_none()
    }

    /// Checks the conditions against the blob currently stored at the
    /// destination (`None` when there is none).
    ///
    /// `If-None-Match: *` on an existing blob fails with 409 BlobAlreadyExists;
    /// every other unmet condition fails with 412 ConditionNotMet.
    pub fn check(&self, existing: Option<&BlobModel>) -> StorageResult<()> {
        let Some(blob) = existing else {
            if self.if_match.is_some() {
                return Err(StorageError::new(ErrorCode::ConditionNotMet));
            }
            return Ok(());
        };
        let etag = bare_etag(&blob.properties.etag);
        if let Some(m) = &self.if_match {
            if m.trim() != "*" && bare_etag(m) != etag {
                return Err(StorageError::new(ErrorCode::ConditionNotMet));
            }
        }
        if let Some(m) = &self.if_none_match {
            if m.trim() == "*" {
                return Err(StorageError::new(ErrorCode::BlobAlreadyExists));
            }
            if bare_etag(m) == etag {
                return Err(StorageError::new(ErrorCode::ConditionNotMet));
            }
        }
        if let Some(since) = self.if_modified_since {
            if blob.properties.last_modified <= since {
                return Err(StorageError::new(ErrorCode::ConditionNotMet));
            }
        }
        if let Some(since) = self.if_unmodified_since {
            if blob.properties.last_modified > since {
                return Err(StorageError::new(ErrorCode::ConditionNotMet));
            }
        }
        Ok(())
    }
}
