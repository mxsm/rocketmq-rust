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

//! Admissible queue observations and deterministic comparison material.
//! Raw endpoints and Broker generations never leave this module.

use rocketmq_model::message::MessageQueue;
use rocketmq_protocol::protocol::header::query_consumer_offset_response_header::OffsetPlanObservation;
use serde::{Serialize, Serializer};
use sha2::{Digest, Sha256};

use super::{Observation, OffsetResetPreviewRequest, PlanError, QueueSampleRequest, Result, Target};

pub(super) fn digest(value: &impl Serialize) -> Result<String> {
    let bytes = serde_json::to_vec(value).map_err(|_| PlanError::Malformed)?;
    use std::fmt::Write;
    let mut hex = String::with_capacity(64);
    for byte in Sha256::digest(bytes) {
        write!(hex, "{byte:02x}").map_err(|_| PlanError::Malformed)?;
    }
    Ok(hex)
}

#[derive(Clone, Copy, Debug, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Blocker {
    MissingProof,
    UnsupportedConditional,
    PendingReset,
    Uncommitted,
    InvalidOffset,
    OutsideRetention,
    MissingBounds,
    UnverifiedMinimum,
}

impl Blocker {
    /// Stable name shared by queue evidence and diagnostic failure stages.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::MissingProof => "missing_proof",
            Self::UnsupportedConditional => "unsupported_conditional",
            Self::PendingReset => "pending_reset",
            Self::Uncommitted => "uncommitted",
            Self::InvalidOffset => "invalid_offset",
            Self::OutsideRetention => "outside_retention",
            Self::MissingBounds => "missing_bounds",
            Self::UnverifiedMinimum => "unverified_minimum",
        }
    }
}

pub(super) struct Baseline {
    observed: Option<i64>,
    source: &'static str,
    pub(super) master: Option<String>,
    pub(super) instance: Option<String>,
    conditional: Option<&'static str>,
    pending: Option<bool>,
    minimum: Option<i64>,
    maximum: Option<i64>,
    minimum_timestamp: Option<i64>,
}

impl Baseline {
    pub(super) fn verify(
        cluster: &str,
        group: &str,
        target: &Target<'_>,
        observation: OffsetPlanObservation,
    ) -> Result<Self> {
        let mut state = Self {
            observed: observation.offset,
            source: "unverified",
            master: None,
            instance: None,
            conditional: None,
            pending: None,
            minimum: None,
            maximum: None,
            minimum_timestamp: None,
        };
        let Some(proof) = observation.proof else {
            return Ok(state);
        };
        if proof.version != "v1" || proof.source != "offset_table" {
            return Ok(state);
        }
        if proof.cluster != cluster
            || proof.broker != target.queue.broker_name().as_str()
            || proof.broker_id != 0
            || !matches!(proof.role.as_str(), "ASYNC_MASTER" | "SYNC_MASTER")
            || proof.instance.len() != 32
            || proof.instance.bytes().all(|b| b == b'0')
            || !proof
                .instance
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            || proof.topic != target.queue.topic_str()
            || proof.group != group
            || proof.queue_id != target.queue.queue_id()
            || proof.read_queues != target.count
        {
            return Err(PlanError::MasterMismatch);
        }
        state.master = Some(digest(&(
            "offset-master/v1",
            &proof.cluster,
            &proof.broker,
            proof.broker_id,
            &proof.role,
            target.endpoint,
            &proof.instance,
        ))?);
        state.instance = Some(proof.instance);
        state.pending = Some(proof.pending);
        state.source = "offset_table";
        state.conditional = (proof.conditional.as_deref() == Some("338-v1")).then_some("338-v1");
        state.minimum = proof.minimum;
        state.maximum = proof.maximum;
        state.minimum_timestamp = proof.minimum_timestamp;
        Ok(state)
    }

    fn blocker(&self, raw: i64, observation: Observation) -> Option<Blocker> {
        if self.master.is_none() {
            return Some(Blocker::MissingProof);
        }
        if self.conditional.is_none() {
            return Some(Blocker::UnsupportedConditional);
        }
        if self.pending != Some(false) && matches!(observation, Observation::Rewind(_)) {
            return Some(Blocker::PendingReset);
        }
        let Some(offset) = self.observed else {
            return Some(Blocker::Uncommitted);
        };
        if raw < 0 || offset < 0 {
            return Some(Blocker::InvalidOffset);
        }
        let (Some(min), Some(max)) = (self.minimum, self.maximum) else {
            return Some(Blocker::MissingBounds);
        };
        if min < 0 || max < min || !(min..=max).contains(&raw) || !(min..=max).contains(&offset) {
            return Some(Blocker::OutsideRetention);
        }
        None
    }

    fn require_stable(&self, after: &Self) -> Result<()> {
        if self.master != after.master
            || self.observed != after.observed
            || self.pending != after.pending
            || self.conditional != after.conditional
            || matches!((self.maximum, after.maximum), (Some(a), Some(b)) if b < a)
        {
            return Err(PlanError::Changed);
        }
        Ok(())
    }

    // A temporary reset can mask a later commit. When both views exist,
    // require an exact match, even if the table alone suggests a no-op.
    pub(super) fn pending_commit(&self) -> Option<i64> {
        self.observed
            .filter(|offset| self.pending == Some(true) && self.blocker(*offset, Observation::Position).is_none())
    }

    pub(super) fn position(self, after: Self, queue: MessageQueue, visible: Option<i64>) -> Result<QueuePreview> {
        self.require_stable(&after)?;
        if self.pending_commit() != visible {
            return Err(PlanError::Changed);
        }
        let prior = self.blocker(self.observed.unwrap_or(-1), Observation::Position);
        Ok(after.table_position(queue, prior))
    }

    // Query 14's explicit offset_table proof identifies the committed
    // value even while a temporary reset is pending. Only a positional
    // observation may use this value. A timestamp rewind remains blocked.
    pub(super) fn table_position(self, queue: MessageQueue, prior: Option<Blocker>) -> QueuePreview {
        let raw = self.observed.unwrap_or(-1);
        let blocker = prior.or_else(|| self.blocker(raw, Observation::Position));
        self.row(queue, raw, blocker, None)
    }

    pub(super) fn finish(self, after: Self, queue: MessageQueue, raw: i64, requested_ms: i64) -> Result<QueuePreview> {
        self.require_stable(&after)?;
        let observation = Observation::Rewind(requested_ms);
        let mut blocker = self
            .blocker(raw, observation)
            .or_else(|| after.blocker(raw, observation));
        // A lower-bound search can fall back to the retained minimum on
        // missing timestamp data. Verify the same first message boundary on
        // both sides of the search before proposing a rewind to it.
        let mut minimum_timestamp_millis = None;
        if blocker.is_none()
            && self.observed.is_some_and(|current| raw < current)
            && (self.minimum == Some(raw) || after.minimum == Some(raw))
        {
            minimum_timestamp_millis = self.minimum_timestamp.filter(|time| {
                self.minimum == after.minimum && Some(*time) == after.minimum_timestamp && *time >= requested_ms
            });
            if minimum_timestamp_millis.is_none() {
                blocker = Some(Blocker::UnverifiedMinimum);
            }
        }
        Ok(after.row(queue, raw, blocker, minimum_timestamp_millis))
    }

    fn row(
        self,
        queue: MessageQueue,
        raw: i64,
        blocker: Option<Blocker>,
        minimum_timestamp_millis: Option<i64>,
    ) -> QueuePreview {
        let current = self
            .observed
            .filter(|v| *v >= 0 && self.master.is_some() && (self.pending == Some(false) || blocker.is_none()));
        let effective = current.filter(|_| blocker.is_none()).map(|offset| raw.min(offset));
        let delta = effective.zip(current).map(|(planned, original)| planned - original);
        QueuePreview {
            broker: queue.broker_name().to_string(),
            queue_id: queue.queue_id(),
            master_fingerprint: self.master,
            observed: self.observed,
            current,
            source: self.source,
            conditional: self.conditional,
            pending_reset: self.pending,
            minimum: self.minimum,
            maximum: self.maximum,
            minimum_timestamp_millis,
            raw_candidate: raw,
            effective,
            delta,
            forward_blocked: current.is_some_and(|offset| raw > offset),
            action: match delta {
                Some(0) => "skip",
                Some(_) => "rewind",
                None => "blocked",
            },
            blocker,
        }
    }
}

fn decimal<S: Serializer>(n: &i64, serializer: S) -> std::result::Result<S::Ok, S::Error> {
    serializer.collect_str(n)
}
fn optional<S: Serializer>(n: &Option<i64>, serializer: S) -> std::result::Result<S::Ok, S::Error> {
    n.map(|value| value.to_string()).serialize(serializer)
}

/// Only a proven, stable table entry can populate current. A legacy
/// response can populate observed but cannot produce an effective offset.
#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct QueuePreview {
    pub broker: String,
    pub queue_id: i32,
    pub master_fingerprint: Option<String>,
    pub conditional: Option<&'static str>,
    pub source: &'static str,
    pub pending_reset: Option<bool>,
    #[serde(serialize_with = "optional")]
    pub observed: Option<i64>,
    #[serde(serialize_with = "optional")]
    pub current: Option<i64>,
    #[serde(serialize_with = "optional")]
    pub minimum: Option<i64>,
    #[serde(serialize_with = "optional")]
    pub maximum: Option<i64>,
    /// Verified first retained message time, only for a rewind to the minimum.
    #[serde(serialize_with = "optional", skip_serializing_if = "Option::is_none")]
    pub minimum_timestamp_millis: Option<i64>,
    #[serde(serialize_with = "decimal")]
    pub raw_candidate: i64,
    #[serde(serialize_with = "optional")]
    pub effective: Option<i64>,
    #[serde(serialize_with = "optional")]
    pub delta: Option<i64>,
    pub forward_blocked: bool,
    pub action: &'static str,
    pub blocker: Option<Blocker>,
}

/// Exact table positions without a timestamp lookup or mutation handles.
/// For eligible rows the candidate is the observed offset. The caller
/// verifies each proposed restore target against the reported bounds.
pub struct OffsetPositions {
    pub(super) scope: QueueSampleRequest,
    pub(super) route: String,
    pub(super) rows: Vec<QueuePreview>,
}

impl OffsetPositions {
    pub fn rows(&self) -> &[QueuePreview] {
        &self.rows
    }

    pub fn route_fingerprint(&self) -> &str {
        &self.route
    }

    pub fn eligible(&self) -> bool {
        !self.rows.is_empty() && self.rows.iter().all(|r| r.blocker.is_none())
    }

    /// Compare committed positions, identity and pending state after
    /// independently checking retention of the proposed targets.
    ///
    /// # Errors
    /// Incomplete observations and serialization failures have no digest.
    pub fn comparison_digest(&self) -> Result<String> {
        if !self.eligible() {
            return Err(PlanError::Invalid);
        }
        let targets: Vec<_> = self
            .rows
            .iter()
            .map(|r| {
                (
                    &r.broker,
                    r.queue_id,
                    &r.master_fingerprint,
                    r.conditional,
                    r.source,
                    r.current,
                    r.pending_reset,
                )
            })
            .collect();
        digest(&(
            "offset-positions/v1",
            self.scope.cluster(),
            self.scope.consumer_group(),
            self.scope.topic(),
            &self.route,
            targets,
        ))
    }
}

/// An immutable observation with no session, authorizations or mutation handles.
pub struct OffsetPreview {
    pub(super) intent: OffsetResetPreviewRequest,
    pub(super) route: String,
    pub(super) rows: Vec<QueuePreview>,
}

impl OffsetPreview {
    pub fn route_fingerprint(&self) -> &str {
        &self.route
    }

    pub fn rows(&self) -> &[QueuePreview] {
        &self.rows
    }
    pub fn eligible(&self) -> bool {
        !self.rows.is_empty() && self.rows.iter().all(|r| r.blocker.is_none())
    }

    /// Recompute after validating retention on a fresh read. Ordinary growth
    /// of the queue high-water mark alone is not a change of rewind intent.
    ///
    /// # Errors
    /// Incomplete plans and serialization failures have no comparison ID.
    pub fn comparison_digest(&self) -> Result<String> {
        if !self.eligible() {
            return Err(PlanError::Invalid);
        }
        let targets: Vec<_> = self
            .rows
            .iter()
            .map(|r| {
                (
                    &r.broker,
                    r.queue_id,
                    &r.master_fingerprint,
                    r.conditional,
                    r.source,
                    r.current,
                    r.raw_candidate,
                    r.effective,
                    r.delta,
                )
            })
            .collect();
        digest(&("offset-comparison/v1", &self.intent, &self.route, targets))
    }

    /// Create a five-minute, comparison-only review. Display times must be
    /// the original and normalized renderings of the already parsed instant.
    ///
    /// # Errors
    /// Rejects blocked previews, invalid metadata and unrepresentable expiry.
    pub fn review(&self, context: &str, requested: &str, utc: &str, issued_ms: i64) -> Result<Review> {
        let safe = |text: &str| {
            !text.is_empty()
                && text.len() <= 128
                && text
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"-+._:%".contains(&b))
        };
        if !safe(context) || !safe(requested) || !safe(utc) || issued_ms < 0 {
            return Err(PlanError::Invalid);
        }
        let expires = issued_ms.checked_add(300_000).ok_or(PlanError::Invalid)?;
        let payload = Payload {
            schema: "rocketmq.offset-review/v1",
            operation: "plan.offset",
            context,
            expected_cluster: &self.intent.cluster,
            topic: &self.intent.topic,
            group: &self.intent.consumer_group,
            rewind_to: requested,
            utc,
            timestamp_millis: self.intent.timestamp,
            policy: "rewind_only",
            route_fingerprint: &self.route,
            comparison_digest: self.comparison_digest()?,
            issued_at_millis: issued_ms,
            expires_at_millis: expires,
            queues: &self.rows,
        };
        let digest = digest(&payload)?;
        let id = digest[..12].to_owned();
        let mut bytes = serde_json::to_vec(&Document {
            payload,
            review_id: &id,
            digest: &digest,
        })
        .map_err(|_| PlanError::Malformed)?;
        bytes.push(b'\n');
        Ok(Review {
            bytes,
            id,
            digest,
            expires,
        })
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Payload<'a> {
    schema: &'static str,
    operation: &'static str,
    context: &'a str,
    expected_cluster: &'a str,
    topic: &'a str,
    group: &'a str,
    rewind_to: &'a str,
    utc: &'a str,
    #[serde(serialize_with = "decimal")]
    timestamp_millis: i64,
    policy: &'static str,
    route_fingerprint: &'a str,
    comparison_digest: String,
    #[serde(serialize_with = "decimal")]
    issued_at_millis: i64,
    #[serde(serialize_with = "decimal")]
    expires_at_millis: i64,
    queues: &'a [QueuePreview],
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Document<'a> {
    #[serde(flatten)]
    payload: Payload<'a>,
    review_id: &'a str,
    digest: &'a str,
}

/// The digest detects differences. It neither authenticates this file nor
/// authorizes making changes. Never use the short ID as a precondition.
pub struct Review {
    pub bytes: Vec<u8>,
    pub id: String,
    pub digest: String,
    pub expires: i64,
}
