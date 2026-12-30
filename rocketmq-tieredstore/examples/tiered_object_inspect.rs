// Copyright 2023 The RocketMQ Rust Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Inspect a queue with read-only bucket permissions. The input JSON is the Broker's
//! S3 configuration object. Supply local offsets as a half-open interval.
//!
//! cargo run -p rocketmq-tieredstore --features tiered-s3 --example tiered_object_inspect -- \
//!     s3.json ClusterA broker-a 17 2 0 1000

use std::ops::Range;
use std::time::Duration;

use rocketmq_runtime::RuntimeOwner;
use rocketmq_tieredstore::object_store::backend::RequestContext;
use rocketmq_tieredstore::object_store::metadata::{ObjectMetadataStore, Publication, TieredRemoteMetadataStore};
use rocketmq_tieredstore::object_store::s3_config::S3StorageConfig;
use rocketmq_tieredstore::object_store::QueueId;
use serde_json::{json, Value};
use tokio::time::Instant;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let [file, cluster, broker, topic_id, queue_id, local_min, local_end] = args.as_slice() else {
        return Err("usage: tiered_object_inspect S3_JSON CLUSTER BROKER TOPIC_ID QUEUE_ID LOCAL_MIN LOCAL_END".into());
    };
    let local = local_min.parse::<u64>()?..local_end.parse::<u64>()?;
    if local.start > local.end {
        return Err("LOCAL_END must be at least LOCAL_MIN".into());
    }
    let queue = QueueId::new(cluster, broker, topic_id.parse()?, queue_id.parse()?)?;
    let bytes = std::fs::read(file).map_err(|_| "cannot read S3 configuration")?;
    let config: S3StorageConfig = serde_json::from_slice(&bytes).map_err(|_| "invalid S3 configuration")?;
    let owner = RuntimeOwner::new()?;
    let result = owner.block_on(async {
        // Deliberately skip the Broker's write probe. CURRENT and the referenced
        // checkpoint are the only inputs. A failed verification is a hard error.
        let store = ObjectMetadataStore::new(config.build()?)?;
        let ctx = RequestContext::new(Instant::now() + Duration::from_secs(30), 1, 0);
        let publication = store.load(&ctx, queue).await?;
        Result::Ok(summary(publication.as_ref(), local))
    });
    let shutdown = owner.shutdown_runtime_blocking();
    let report = result?;
    if !shutdown?.is_healthy() {
        return Err("inspection runtime did not shut down cleanly".into());
    }
    serde_json::to_writer_pretty(std::io::stdout().lock(), &report)?;
    println!();
    Ok(())
}

fn summary(publication: Option<&Publication>, local: Range<u64>) -> Value {
    let visible = publication.map(|p| p.checkpoint().visible_queue_offset);
    let end = visible.unwrap_or(local.start);
    let checkpoint = publication.map(|p| {
        let c = p.checkpoint();
        json!({
            "sha256": p.digest(),
            "createdAtMs": c.created_at_ms,
            "writerEpoch": c.writer_epoch,
            "sourceEpoch": c.source_epoch,
            "policyEpoch": c.policy_epoch,
            "profile": c.profile,
            "coverage": c.coverage,
            "remoteMin": c.min_queue_offset,
            "remoteEndExclusive": c.visible_queue_offset,
            "indexEndExclusive": c.index_visible_queue_offset,
            "sourceCommitLogOffset": c.source_commit_log_offset,
        })
    });
    let history = publication.and_then(|p| {
        let c = p.checkpoint();
        let target = c.coverage?;
        let requested = target.requested.max(target.retention_floor.unwrap_or(0));
        let start = requested.max(local.start);
        let end = c.min_queue_offset.min(local.end);
        Some(json!({
            "pendingLocalMessages": end.saturating_sub(start),
            "expiredGapMessages": c.min_queue_offset.min(local.start).saturating_sub(requested),
            "coversTarget": c.min_queue_offset <= requested && c.visible_queue_offset >= target.barrier,
        }))
    });
    json!({
        "checkpoint": checkpoint,
        "backfill": history,
        "localMin": local.start,
        "localEndExclusive": local.end,
        "lagMessages": local.end.saturating_sub(end),
        "pendingLocalMessages": local.end.saturating_sub(end.max(local.start)),
        "gapBeforeLocalMessages": local.start.saturating_sub(end),
        "remoteAhead": end > local.end,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_unpublished_queue_never_claims_expired_local_offsets() {
        let report = summary(None, 40..60);
        assert!(report["checkpoint"].is_null());
        assert_eq!(report["lagMessages"], 20);
        assert_eq!(report["pendingLocalMessages"], 20);
    }
}
