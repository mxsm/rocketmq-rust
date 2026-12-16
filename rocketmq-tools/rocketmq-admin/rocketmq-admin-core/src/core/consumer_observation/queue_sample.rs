// Copyright 2026 The RocketMQ Rust Authors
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

//! One observation of a single business Topic. No routing endpoint, message
//! body, credential or remote diagnostic is retained by these contracts.

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use super::{AdminError, AdminResult, MAX_CONSUMER_PROGRESS_ROWS};

/// Maximum extra point reads for verifying synthetic zeros, per sample.
pub const MAX_QUEUE_VERIFICATIONS: usize = 128;

/// A validated logical selection. The trusted endpoint policy is supplied
/// separately by the read adapter.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueueSampleRequest {
    cluster: String,
    consumer_group: String,
    topic: String,
    max_rows: usize,
}

impl QueueSampleRequest {
    /// A single cluster or group name accepted by the queue sampler.
    pub fn valid_identifier(name: &str) -> bool {
        (1..=127).contains(&name.len()) && name.bytes().all(|b| b.is_ascii_alphanumeric() || b"._-%".contains(&b))
    }

    /// Sampling requires the business topic, never a retry or dead-letter route.
    pub fn valid_business_topic(topic: &str) -> bool {
        Self::valid_identifier(topic) && !topic.starts_with("%RETRY%") && !topic.starts_with("%DLQ%")
    }

    /// # Errors
    /// Rejects invalid identifiers, internal retry/dead-letter topics and
    /// retention limits outside 1..=10,000.
    pub fn try_new(cluster: &str, consumer_group: &str, topic: &str, max_rows: usize) -> AdminResult<Self> {
        if !Self::valid_identifier(cluster)
            || !Self::valid_identifier(consumer_group)
            || !Self::valid_business_topic(topic)
            || !(1..=MAX_CONSUMER_PROGRESS_ROWS).contains(&max_rows)
        {
            return Err(AdminError::invalid_argument("sample", "invalid queue sample selection"));
        }
        Ok(Self {
            cluster: cluster.into(),
            consumer_group: consumer_group.into(),
            topic: topic.into(),
            max_rows,
        })
    }

    pub fn cluster(&self) -> &str {
        &self.cluster
    }
    pub fn consumer_group(&self) -> &str {
        &self.consumer_group
    }
    pub fn topic(&self) -> &str {
        &self.topic
    }
    pub fn max_rows(&self) -> usize {
        self.max_rows
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommitEvidence {
    Recorded(u64),
    /// Only an explicit QueryNotFound with setZeroIfNotFound=false.
    Uncommitted,
    Unknown,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueueEvidence {
    pub broker_name: String,
    pub queue_id: i32,
    pub broker_offset: Option<u64>,
    pub commit: CommitEvidence,
    /// Ordinary 208 can copy the commit into pullOffset. Such evidence
    /// cannot establish even a zero in-flight count.
    pub inflight: Option<u64>,
}

impl QueueEvidence {
    /// Uncommitted, inconsistent and unverified positions have no measured lag.
    pub fn lag(&self) -> Option<u64> {
        let CommitEvidence::Recorded(offset) = self.commit else {
            return None;
        };
        self.broker_offset?.checked_sub(offset)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum SampleStage {
    Identity,
    RetryRoute,
    TopicRoute,
    Statistics,
    Commit,
    Maximum,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SampleFailureKind {
    Mismatch,
    MissingRoute,
    OutsideRetryRoute,
    StaticTopic,
    Malformed,
    GroupMissing,
    Uncommitted,
    Denied,
    Timeout,
    Unavailable,
    Unsupported,
    InvalidOffset,
    OffsetChanged,
    RowLimit,
    VerificationLimit,
    Cancelled,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SampleFailure {
    pub stage: SampleStage,
    pub broker_name: Option<String>,
    pub queue_id: Option<i32>,
    pub kind: SampleFailureKind,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SampleReads {
    pub attempted: usize,
    /// Successful decoded RPCs, including empty replies. A 22 response is
    /// evidence of absence, not a successful RPC.
    pub succeeded: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StatsSource {
    OutsideRetryRoute,
    NotChecked,
    Failed,
    /// Elapsed time from the sample start to the 208 reply.
    Observed {
        elapsed: Duration,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BrokerQueueCoverage {
    /// Expected queue IDs are exactly 0..expected, independently of retry routing.
    pub expected: u32,
    /// Unique, in-scope rows before the output retention cap.
    pub observed: usize,
    pub source: StatsSource,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SampleState {
    Complete,
    Partial,
    Empty,
    Failed,
    Cancelled,
}

/// Process-local, keyed identity for equality checks between two samples.
/// Not a persistent identifier or an authorization proof.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct QueueRouteId(pub(crate) u64);

impl QueueRouteId {
    /// Instantiates a local equality marker for an offline, validated fingerprint.
    /// Never mix it with a live sample. Compare full fingerprints before diffing.
    pub fn from_snapshot(fingerprint: &str) -> Self {
        use std::hash::{BuildHasher, RandomState};
        use std::sync::OnceLock;
        static HASH: OnceLock<RandomState> = OnceLock::new();
        Self(HASH.get_or_init(RandomState::new).hash_one(fingerprint))
    }
}

#[derive(Debug, Clone)]
pub struct QueueSample {
    pub selection: QueueSampleRequest,
    pub state: SampleState,
    pub route: Option<QueueRouteId>,
    pub observed_at_millis: u64,
    pub started_at: Instant,
    pub elapsed: Duration,
    /// Last minus first accepted 208 reply, unknown without a reply.
    pub source_skew: Option<Duration>,
    pub reads: BTreeMap<SampleStage, SampleReads>,
    pub brokers: BTreeMap<String, BrokerQueueCoverage>,
    pub queues: Vec<QueueEvidence>,
    pub truncated: bool,
    /// All failures, independently of the first 16 retained details.
    pub failure_count: usize,
    pub failures: Vec<SampleFailure>,
}

impl QueueSample {
    /// All business brokers, including those outside the retry route.
    pub fn expected_sources(&self) -> Option<usize> {
        (!self.brokers.is_empty()).then_some(self.brokers.len())
    }

    /// Accepted responses (even empty), excluding successful but out-of-scope RPCs.
    pub fn observed_sources(&self) -> usize {
        self.brokers
            .values()
            .filter(|b| matches!(b.source, StatsSource::Observed { .. }))
            .count()
    }

    /// Unknown until the independent business route is verified.
    pub fn expected_queues(&self) -> Option<u64> {
        self.expected_sources()
            .map(|_| self.brokers.values().map(|b| u64::from(b.expected)).sum())
    }

    pub fn observed_queues(&self) -> usize {
        self.brokers.values().map(|b| b.observed).sum()
    }

    /// Count rows before retention separately from rows with usable offsets.
    pub fn missing_queues(&self) -> Option<u64> {
        self.expected_queues()?.checked_sub(self.observed_queues() as u64)
    }

    pub fn reads_at(&self, stage: SampleStage) -> SampleReads {
        self.reads.get(&stage).copied().unwrap_or_default()
    }

    pub fn total_reads(&self) -> SampleReads {
        self.reads.values().fold(SampleReads::default(), |mut total, stage| {
            total.attempted += stage.attempted;
            total.succeeded += stage.succeeded;
            total
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_one_logical_selection_before_dispatch() {
        for topic in ["", " ", "%RETRY%group", "%DLQ%group", "topic:10911", "line\nbreak"] {
            assert!(QueueSampleRequest::try_new("east", "group", topic, 1).is_err());
        }
        for rows in [0, 10_001] {
            assert!(QueueSampleRequest::try_new("east", "group", "orders", rows).is_err());
        }
        assert!(QueueSampleRequest::try_new("east", "group", "orders", 10_000).is_ok());
    }
}
