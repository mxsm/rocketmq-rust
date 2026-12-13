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

//! Explicit allowlist for handoff. No client, transport or message type
//! implements this format. Only the decoder can reconstruct process-local data.

use std::fmt;
use std::time::Duration;

use rocketmq_admin_core::core::consumer_observation::*;
use rocketmq_admin_core::read_client_adapter::{SnapshotField, SnapshotMapping};
use serde::de::{Error, SeqAccess, Visitor};
use serde::{Deserialize, Deserializer, Serialize, Serializer};

pub(super) const SCHEMA: &str = "rocketmq.admin.snapshot/v1";
pub(super) const RULES: &str = "queue-lag/v1";
pub(super) const KIND: &str = "lag";

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub(super) struct Window {
    pub schema: String,
    pub kind: String,
    pub rules: String,
    pub mapping_id: String,
    #[serde(deserialize_with = "object")]
    pub scope: Scope,
    pub window_id: String,
    #[serde(deserialize_with = "pair")]
    pub samples: [Sample; 2],
}

#[derive(Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(super) struct Scope {
    pub cluster: String,
    pub group: String,
    pub topic: String,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub(super) struct Sample {
    pub observed_at_ms: Number,
    pub start_ns: Number,
    pub elapsed_ns: Number,
    #[serde(deserialize_with = "required")]
    pub source_skew_ns: Option<Number>,
    #[serde(deserialize_with = "required")]
    pub route_id: Option<String>,
    #[serde(deserialize_with = "object")]
    pub reads: Reads,
    pub brokers: List<Broker, MAX_CONSUMER_OBSERVATION_TARGETS>,
    pub queues: List<Queue, MAX_CONSUMER_PROGRESS_ROWS>,
    pub truncated: bool,
    pub failure_count: usize,
    pub failures: List<Failure, 16>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub(super) struct Broker {
    pub broker: String,
    pub expected: u32,
    pub observed: usize,
    #[serde(deserialize_with = "source")]
    pub source: Source,
    #[serde(deserialize_with = "required")]
    pub elapsed_ns: Option<Number>,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Source {
    Observed,
    OutsideRetryRoute,
    NotChecked,
    Failed,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub(super) struct Queue {
    pub broker: String,
    pub queue_id: i32,
    #[serde(deserialize_with = "required")]
    pub broker_offset: Option<Number>,
    pub commit: String,
    #[serde(deserialize_with = "required")]
    pub inflight: Option<Number>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub(super) struct Failure {
    #[serde(serialize_with = "Stage::serialize", deserialize_with = "stage")]
    pub stage: SampleStage,
    #[serde(deserialize_with = "required")]
    pub broker: Option<String>,
    #[serde(deserialize_with = "required")]
    pub queue_id: Option<i32>,
    #[serde(serialize_with = "Reason::serialize", deserialize_with = "reason")]
    pub kind: SampleFailureKind,
}

#[derive(Serialize, Deserialize)]
#[serde(remote = "SampleStage", rename_all = "snake_case")]
enum Stage {
    Identity,
    RetryRoute,
    TopicRoute,
    Statistics,
    Commit,
    Maximum,
}

#[derive(Serialize, Deserialize)]
#[serde(remote = "SampleFailureKind", rename_all = "snake_case")]
enum Reason {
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

#[derive(Serialize, Deserialize)]
#[serde(remote = "SampleReads", deny_unknown_fields)]
struct Count {
    attempted: usize,
    succeeded: usize,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub(super) struct Reads {
    #[serde(serialize_with = "Count::serialize", deserialize_with = "count")]
    pub identity: SampleReads,
    #[serde(serialize_with = "Count::serialize", deserialize_with = "count")]
    pub retry_route: SampleReads,
    #[serde(serialize_with = "Count::serialize", deserialize_with = "count")]
    pub topic_route: SampleReads,
    #[serde(serialize_with = "Count::serialize", deserialize_with = "count")]
    pub statistics: SampleReads,
    #[serde(serialize_with = "Count::serialize", deserialize_with = "count")]
    pub commit: SampleReads,
    #[serde(serialize_with = "Count::serialize", deserialize_with = "count")]
    pub maximum: SampleReads,
}

// serde_json also accepts positional arrays for structs and singleton
// objects for unit variants. Require the named JSON fields on disk.
#[derive(Deserialize)]
#[serde(transparent, bound(deserialize = "T: Deserialize<'de>"))]
struct Object<T>(#[serde(deserialize_with = "object")] T);

fn object<'de, D: Deserializer<'de>, T: Deserialize<'de>>(d: D) -> Result<T, D::Error> {
    struct Named<T>(std::marker::PhantomData<T>);
    impl<'de, T: Deserialize<'de>> Visitor<'de> for Named<T> {
        type Value = T;
        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("named fields")
        }
        fn visit_map<M: serde::de::MapAccess<'de>>(self, map: M) -> Result<T, M::Error> {
            T::deserialize(serde::de::value::MapAccessDeserializer::new(map))
        }
    }
    d.deserialize_map(Named(std::marker::PhantomData))
}

pub(super) fn decode(text: &str) -> Option<Window> {
    serde_json::from_str::<Object<Window>>(text).ok().map(|w| w.0)
}

fn pair<'de, D: Deserializer<'de>>(d: D) -> Result<[Sample; 2], D::Error> {
    <[Object<Sample>; 2]>::deserialize(d).map(|samples| samples.map(|v| v.0))
}

fn count<'de, D: Deserializer<'de>>(d: D) -> Result<SampleReads, D::Error> {
    #[derive(Deserialize)]
    #[serde(transparent)]
    struct Read(#[serde(with = "Count")] SampleReads);
    object::<_, Read>(d).map(|v| v.0)
}

fn stage<'de, D: Deserializer<'de>>(d: D) -> Result<SampleStage, D::Error> {
    Stage::deserialize(serde::de::value::StringDeserializer::new(String::deserialize(d)?))
}
fn reason<'de, D: Deserializer<'de>>(d: D) -> Result<SampleFailureKind, D::Error> {
    Reason::deserialize(serde::de::value::StringDeserializer::new(String::deserialize(d)?))
}
fn source<'de, D: Deserializer<'de>>(d: D) -> Result<Source, D::Error> {
    Source::deserialize(serde::de::value::StringDeserializer::new(String::deserialize(d)?))
}

// Nullable fields are required. An omitted measurement is not a recorded unknown.
fn required<'de, D: Deserializer<'de>, T: Deserialize<'de>>(d: D) -> Result<T, D::Error> {
    T::deserialize(d)
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) struct Number(pub u64);

impl Number {
    pub(super) fn parse(text: &str) -> Option<Self> {
        let n: u64 = text.parse().ok()?;
        (n.to_string() == text).then_some(Self(n))
    }

    pub(super) fn nanos(d: Duration) -> Self {
        Self(d.as_nanos() as u64)
    }
}

impl Serialize for Number {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(&self.0)
    }
}

impl<'de> Deserialize<'de> for Number {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        Self::parse(&String::deserialize(d)?).ok_or_else(|| D::Error::custom("invalid decimal"))
    }
}

#[derive(Serialize)]
#[serde(transparent)]
pub(super) struct List<T, const MAX: usize>(pub Vec<T>);

impl<'de, T: Deserialize<'de>, const MAX: usize> Deserialize<'de> for List<T, MAX> {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct Limited<T, const N: usize>(std::marker::PhantomData<T>);
        impl<'de, T: Deserialize<'de>, const N: usize> Visitor<'de> for Limited<T, N> {
            type Value = List<T, N>;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                write!(f, "at most {N} records")
            }
            fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
                let mut rows = Vec::new();
                while let Some(Object(row)) = seq.next_element()? {
                    if rows.len() == N {
                        return Err(A::Error::custom("record limit"));
                    }
                    rows.push(row);
                }
                Ok(List(rows))
            }
        }
        d.deserialize_seq(Limited(std::marker::PhantomData))
    }
}

impl Window {
    pub(super) fn redact(
        map: &SnapshotMapping,
        first: &QueueSample,
        latest: &QueueSample,
        routes: [Option<String>; 2],
    ) -> Self {
        let selection = &first.selection;
        let [a, b] = routes;
        Self {
            schema: SCHEMA.into(),
            kind: KIND.into(),
            rules: RULES.into(),
            mapping_id: map.mapping_id(),
            window_id: format!("window-{}", uuid::Uuid::new_v4().simple()),
            scope: Scope {
                cluster: map.pseudonym(SnapshotField::Cluster, selection.cluster()),
                group: map.pseudonym(SnapshotField::Group, selection.consumer_group()),
                topic: map.pseudonym(SnapshotField::Topic, selection.topic()),
            },
            samples: [
                Sample::redact(map, first, a, Duration::ZERO),
                Sample::redact(
                    map,
                    latest,
                    b,
                    latest.started_at.saturating_duration_since(first.started_at),
                ),
            ],
        }
    }
}

impl Sample {
    fn redact(map: &SnapshotMapping, sample: &QueueSample, route_id: Option<String>, start: Duration) -> Self {
        let broker = |name: &str| map.pseudonym(SnapshotField::Broker, name);
        let brokers: Vec<_> = sample
            .brokers
            .iter()
            .map(|(name, coverage)| {
                let (source, elapsed_ns) = match coverage.source {
                    StatsSource::Observed { elapsed } => (Source::Observed, Some(Number::nanos(elapsed))),
                    StatsSource::NotChecked => (Source::NotChecked, None),
                    StatsSource::Failed => (Source::Failed, None),
                    StatsSource::OutsideRetryRoute => (Source::OutsideRetryRoute, None),
                };
                Broker {
                    broker: broker(name),
                    expected: coverage.expected,
                    observed: coverage.observed,
                    source,
                    elapsed_ns,
                }
            })
            .collect();
        // The sampler retains the broker's sorted rows contiguously. Reuse
        // the same masked label rather than hashing it for every queue.
        let labels: std::collections::BTreeMap<_, _> =
            sample.brokers.keys().zip(brokers.iter().map(|b| &b.broker)).collect();
        let queues = List(
            sample
                .queues
                .iter()
                .map(|row| Queue {
                    broker: labels
                        .get(&row.broker_name)
                        .map(|s| (*s).clone())
                        .unwrap_or_else(|| broker(&row.broker_name)),
                    queue_id: row.queue_id,
                    broker_offset: row.broker_offset.map(Number),
                    commit: match row.commit {
                        CommitEvidence::Recorded(n) => n.to_string(),
                        CommitEvidence::Uncommitted => "uncommitted".into(),
                        CommitEvidence::Unknown => "unknown".into(),
                    },
                    inflight: row.inflight.map(Number),
                })
                .collect(),
        );
        let failures = List(
            sample
                .failures
                .iter()
                .map(|item| Failure {
                    stage: item.stage,
                    broker: item.broker_name.as_deref().map(broker),
                    queue_id: item.queue_id,
                    kind: item.kind,
                })
                .collect(),
        );
        Self {
            route_id,
            observed_at_ms: Number(sample.observed_at_millis),
            start_ns: Number::nanos(start),
            elapsed_ns: Number::nanos(sample.elapsed),
            source_skew_ns: sample.source_skew.map(Number::nanos),
            reads: Reads {
                identity: sample.reads_at(SampleStage::Identity),
                retry_route: sample.reads_at(SampleStage::RetryRoute),
                topic_route: sample.reads_at(SampleStage::TopicRoute),
                statistics: sample.reads_at(SampleStage::Statistics),
                commit: sample.reads_at(SampleStage::Commit),
                maximum: sample.reads_at(SampleStage::Maximum),
            },
            brokers: List(brokers),
            queues,
            failures,
            truncated: sample.truncated,
            failure_count: sample.failure_count,
        }
    }
}
