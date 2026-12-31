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

//! Drive cleanup from the existing cancellable mirror task. No independent
//! timers, detached tasks or background runtimes are required.

use super::*;

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
pub struct CleanupConfig {
    /// Interval for inventory and retention checks. Tombstones resume sooner.
    pub interval_ms: u64,
    /// None disables time-based expiration.
    pub retention_ms: Option<u64>,
    /// Permit deleting a retired topic incarnation, independently of TTL.
    pub delete_retired: bool,
    pub orphan: GcConfig,
}

impl Default for CleanupConfig {
    fn default() -> Self {
        Self {
            interval_ms: 3_600_000,
            retention_ms: None,
            delete_retired: false,
            orphan: GcConfig::default(),
        }
    }
}

impl CleanupConfig {
    pub fn valid(&self) -> bool {
        self.interval_ms > 0
            && self.retention_ms != Some(0)
            && self.orphan.max_objects > 0
            && self.orphan.max_bytes > 0
            && Duration::from_millis(self.orphan.grace_ms) >= MAX_READER_LIFETIME
    }
}

#[derive(Default)]
pub struct CleanupSchedule {
    worker: CleanupWorker,
    last: Option<Instant>,
    retired: bool,
    report: Option<GcReport>,
}

impl CleanupSchedule {
    pub fn report(&self) -> Option<&GcReport> {
        self.report.as_ref()
    }

    /// Run on the queue's owner task between batches. Reopen the uploader
    /// from its session if this changes the published checkpoint. A persisted
    /// deletion is resumed even across a configuration change.
    ///
    /// # Errors
    /// Propagates ownership loss, invalid configuration or incomplete scans.
    pub async fn tick<B: CloudObjectBackend>(
        &mut self,
        ctx: &RequestContext,
        owner: &mut WriterSession<B>,
        now_ms: u64,
        config: &CleanupConfig,
        retired: bool,
    ) -> Result<CleanupProgress, MetadataError> {
        if !config.valid() {
            return Err(MetadataError::Invalid(FormatError::InvalidRange));
        }
        let cp = owner.publication().checkpoint();
        if let Some(deletion) = owner.publication().deletion() {
            if !self.worker.ready(cp.queue, cp.writer_epoch, deletion) {
                return Ok(CleanupProgress::WaitingForReaders);
            }
            return self.worker.resume(ctx, owner).await;
        }
        let now = Instant::now();
        let last = self.last.get_or_insert(now);
        let delete_topic = retired && config.delete_retired;
        // Continue a long expired prefix as soon as its last step is finished.
        if !self.worker.more_expired
            && self.retired == delete_topic
            && last.elapsed() < Duration::from_millis(config.interval_ms)
        {
            return Ok(CleanupProgress::Idle);
        }
        self.retired = delete_topic;
        *last = now;
        let ctx = request(ctx);
        if delete_topic || config.retention_ms.is_some() {
            owner.refresh(&ctx).await?;
            let time = config
                .retention_ms
                .filter(|_| !delete_topic)
                .map(|age| now_ms.saturating_sub(age));
            let state = self.worker.retire(&ctx, owner, u64::MAX, time).await?;
            if state != CleanupProgress::Idle {
                if delete_topic {
                    self.retired = false;
                }
                return Ok(state);
            }
        }
        let report = self.worker.sweep(&ctx, owner, &config.orphan, &[]).await?;
        let outcome = if report.scheduled {
            if owner.publication().deletion().is_some() {
                CleanupProgress::More
            } else {
                CleanupProgress::Finished
            }
        } else {
            CleanupProgress::Idle
        };
        self.report = Some(report);
        Ok(outcome)
    }
}
