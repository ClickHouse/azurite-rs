//! Garbage collection of uncommitted blocks.

use chrono::Utc;
use std::sync::Arc;
use std::time::Duration;
use tokio::time;
use tracing::{info, warn};

use super::{ExtentStore, MetadataStore};

/// Drops the staged blocks of every blob with no Put Block for `ttl`, as Azure
/// does a week after the last Put Block on a blob that is never committed.
pub struct GarbageCollector {
    metadata: Arc<dyn MetadataStore>,
    extents: Arc<dyn ExtentStore>,
    interval: Duration,
    ttl: Duration,
}

impl GarbageCollector {
    pub fn new(
        metadata: Arc<dyn MetadataStore>,
        extents: Arc<dyn ExtentStore>,
        interval: Duration,
        ttl: Duration,
    ) -> Self {
        Self {
            metadata,
            extents,
            interval,
            ttl,
        }
    }

    /// Starts the garbage collection loop.
    pub async fn run(&self) {
        let mut interval = time::interval(self.interval);

        loop {
            interval.tick().await;
            if let Err(e) = self.collect().await {
                warn!("Garbage collection failed: {}", e);
            }
        }
    }

    /// Performs a single garbage collection pass.
    pub async fn collect(&self) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let Some(cutoff) = chrono::Duration::from_std(self.ttl)
            .ok()
            .and_then(|ttl| Utc::now().checked_sub_signed(ttl))
        else {
            return Ok(());
        };
        let blocks = self.metadata.take_idle_staged_blocks(cutoff).await?;
        if blocks.is_empty() {
            return Ok(());
        }

        let bytes: u64 = blocks.iter().map(|block| block.size).sum();
        for block in &blocks {
            let _ = self.extents.delete(&block.extent_chunk.id).await;
        }
        info!(
            "Dropped {} uncommitted blocks ({} bytes) idle for {:?}",
            blocks.len(),
            bytes,
            self.ttl
        );
        Ok(())
    }
}
