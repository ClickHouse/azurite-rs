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
    /// The request may only create the blob, not overwrite it (a SAS
    /// without the write permission): an existing blob fails with 403
    /// AuthorizationPermissionMismatch.
    pub create_only: bool,
}

/// An ETag without surrounding quotes or a weak prefix.
fn bare_etag(etag: &str) -> &str {
    let etag = etag.trim();
    let etag = etag.strip_prefix("W/").unwrap_or(etag);
    etag.trim_matches('"')
}

impl WriteConditions {
    /// Reads the conditional headers of a write request, refusing the
    /// combinations Azure Storage refuses for writes with 400: more than one
    /// conditional header, except `If-None-Match` with `If-Modified-Since`
    /// and `If-Match` with `If-Unmodified-Since`; and more than one ETag in
    /// `If-Match` or `If-None-Match`.
    pub fn from_request(ctx: &RequestContext) -> StorageResult<Self> {
        let conditions = Self {
            if_match: ctx.if_match().map(str::to_string),
            if_none_match: ctx.if_none_match().map(str::to_string),
            if_modified_since: ctx.if_modified_since(),
            if_unmodified_since: ctx.if_unmodified_since(),
            create_only: !ctx.auth.may_overwrite(),
        };
        // Each conditional header may appear once: a repeated field carries a
        // second value that would otherwise go unchecked.
        for name in ["if-match", "if-none-match", "if-modified-since", "if-unmodified-since"] {
            if ctx.headers.get_all(name).iter().count() > 1 {
                return Err(StorageError::with_message(
                    ErrorCode::InvalidHeaderValue,
                    "A conditional header may appear only once.",
                ));
            }
        }
        let present = [
            conditions.if_match.is_some(),
            conditions.if_none_match.is_some(),
            conditions.if_modified_since.is_some(),
            conditions.if_unmodified_since.is_some(),
        ];
        let allowed_pair = matches!(present, [false, true, true, false] | [true, false, false, true]);
        if present.iter().filter(|p| **p).count() > 1 && !allowed_pair {
            return Err(StorageError::new(ErrorCode::MultipleConditionHeadersNotSupported));
        }
        for etag in [&conditions.if_match, &conditions.if_none_match].into_iter().flatten() {
            if etag.contains(',') {
                return Err(StorageError::with_message(
                    ErrorCode::InvalidHeaderValue,
                    "A conditional header may carry only one ETag.",
                ));
            }
        }
        Ok(conditions)
    }

    /// Whether the request carries no condition.
    pub fn is_empty(&self) -> bool {
        !self.create_only
            && self.if_match.is_none()
            && self.if_none_match.is_none()
            && self.if_modified_since.is_none()
            && self.if_unmodified_since.is_none()
    }

    /// Checks the conditions against the blob currently stored at the
    /// destination (`None` when there is none). `If-None-Match: *` on an
    /// existing blob fails with 409 BlobAlreadyExists; every other unmet
    /// condition fails with 412 ConditionNotMet, as Azure Storage answers
    /// writes. In the two permitted pairs only the ETag header is evaluated.
    pub fn check(&self, existing: Option<&BlobModel>) -> StorageResult<()> {
        let not_met = || Err(StorageError::new(ErrorCode::ConditionNotMet));
        let Some(blob) = existing else {
            if self.if_match.is_some() {
                return not_met();
            }
            return Ok(());
        };
        if self.create_only {
            return Err(StorageError::new(ErrorCode::AuthorizationPermissionMismatch));
        }
        let etag = bare_etag(&blob.properties.etag);
        if let Some(m) = &self.if_match {
            if m.trim() != "*" && bare_etag(m) != etag {
                return not_met();
            }
        } else if let Some(since) = self.if_unmodified_since {
            if blob.properties.last_modified > since {
                return not_met();
            }
        }
        if let Some(m) = &self.if_none_match {
            // "Create only if absent" has its own answer: the service
            // reports that the blob exists, not that a condition failed.
            if m.trim() == "*" {
                return Err(StorageError::new(ErrorCode::BlobAlreadyExists));
            }
            if bare_etag(m) == etag {
                return not_met();
            }
        } else if let Some(since) = self.if_modified_since {
            if blob.properties.last_modified <= since {
                return not_met();
            }
        }
        Ok(())
    }
}
