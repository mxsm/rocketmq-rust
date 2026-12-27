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

//! Executable ordering contract. Keep this model outside the write path until
//! generation metadata, atomic outcomes and versioned receipts are available.

use std::cmp::Ordering;

use chrono::DateTime;
use rocketmq_sre_contracts::ClusterId;
use rocketmq_sre_contracts::EvidenceId;
use rocketmq_sre_contracts::IncidentId;
use rocketmq_sre_contracts::TenantId;

use super::*;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Mode {
    EventTime,
    StrictSequence,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct Generation {
    id: u64,
    mode: Mode,
}

#[derive(Clone, Debug, Eq, PartialEq)]
enum Target {
    Consumer { group: String, topic: String },
    Resource(ResourceKind, String),
}

#[derive(Clone, Debug, Eq, PartialEq)]
enum SourceId {
    Upstream(String),
    // The legacy fallback includes starts_at and can collapse different groups.
    // The validated target is a separate field of the stream key.
    Fallback { alert_name: String },
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct Stream {
    tenant: TenantId,
    cluster: ClusterId,
    source: AlertSource,
    id: SourceId,
    target: Target,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct Cycle {
    stream: Stream,
    generation: Generation,
    start: DateTime<Utc>,
}

// A derived ID has equality semantics only. Never derive Ord on this type.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Identifier {
    Derived(u64),
    Explicit(i64),
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct Key {
    cycle: Cycle,
    id: Identifier,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct Observation {
    key: Key,
    status: AlertStatus,
    occurred_at: DateTime<Utc>,
    ends_at: Option<DateTime<Utc>>,
    severity: AlertSeverity,
    symptom: SymptomFamily,
    summary: String,
    labels: BTreeMap<String, String>,
    evidence: Vec<EvidenceId>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Review {
    MissingContext,
    InvalidTarget,
    IncompatibleStream,
    InvalidSequence,
    AmbiguousAlias,
    ConflictingContent,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Outcome {
    Linked(IncidentId),
    Unmatched,
    Historical,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Decision {
    Replay(Outcome),
    HistoryOnly,
    Advance,
    Unmatched,
}

fn segment(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 255
        && value
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'_' | b'-' | b'.' | b'%' | b'@'))
}

impl Target {
    fn consumer(group: &str, topic: &str) -> Result<Self, Review> {
        if !segment(group) || !segment(topic) {
            return Err(Review::InvalidTarget);
        }
        Ok(Self::Consumer {
            group: group.into(),
            topic: topic.into(),
        })
    }
}

// Resolve aliases only inside an already authorized source scope. Absence or
// multiple distinct bindings is not evidence for creating a new incident.
fn unique_alias(candidates: &[Stream]) -> Result<&Stream, Review> {
    let (first, rest) = candidates.split_first().ok_or(Review::MissingContext)?;
    if rest.iter().all(|other| other == first) {
        Ok(first)
    } else {
        Err(Review::AmbiguousAlias)
    }
}

#[derive(Default)]
struct SourceFacts<'a> {
    start: Option<DateTime<Utc>>,
    end: Option<DateTime<Utc>>,
    sequence: Option<&'a str>,
}

impl Observation {
    fn alertmanager(
        event: &AlertEvent,
        webhook: &AlertmanagerWebhook,
        alert: &AlertmanagerAlert,
        generation: Option<Generation>,
    ) -> Result<Self, Review> {
        let label = |name: &str| {
            alert
                .labels
                .get(name)
                .or_else(|| webhook.common_labels.get(name))
                .map(String::as_str)
        };
        let id = if alert.fingerprint.trim().is_empty() {
            SourceId::Fallback {
                alert_name: label("alertname").ok_or(Review::MissingContext)?.to_owned(),
            }
        } else {
            SourceId::Upstream(event.source_event_id.clone())
        };
        let target = if matches!(event.symptom_family.as_str(), "consumer_lag" | "consumerlag")
            || event.affected_resource.kind == ResourceKind::ConsumerGroup
        {
            if !matches!(
                event.affected_resource.kind,
                ResourceKind::ConsumerGroup | ResourceKind::Topic
            ) {
                return Err(Review::InvalidTarget);
            }
            let group = label("consumer_group").ok_or(Review::InvalidTarget)?;
            let topic = label("topic").ok_or(Review::InvalidTarget)?;
            let pair = Target::consumer(group, topic)?;
            for key in [label("resource_key"), label("rocketmq_resource_key")]
                .into_iter()
                .flatten()
            {
                if key != format!("{group}/{topic}") {
                    return Err(Review::InvalidTarget);
                }
            }
            pair
        } else {
            Target::Resource(event.affected_resource.kind, event.affected_resource.key.clone())
        };
        if event.status == AlertStatus::Resolved && alert.ends_at.is_none() {
            return Err(Review::MissingContext);
        }
        Self::new(
            event,
            id,
            target,
            generation,
            SourceFacts {
                start: Some(alert.starts_at),
                end: alert.ends_at,
                sequence: label("rocketmq_sequence"),
            },
        )
    }

    // Input is the authenticated event plus source facts retained BEFORE the
    // legacy sequence fallback and label allowlist discard their provenance.
    fn new(
        event: &AlertEvent,
        stream_id: SourceId,
        target: Target,
        generation: Option<Generation>,
        facts: SourceFacts<'_>,
    ) -> Result<Self, Review> {
        let generation = generation.ok_or(Review::MissingContext)?;
        let start = facts
            .start
            .filter(|time| *time <= event.occurred_at)
            .ok_or(Review::MissingContext)?;
        let stream = Stream {
            tenant: event.tenant_id,
            cluster: event.cluster_id,
            source: event.source,
            id: stream_id,
            target,
        };
        let cycle = Cycle {
            stream,
            generation,
            start,
        };
        let id = match generation.mode {
            Mode::StrictSequence => {
                let raw = facts.sequence.ok_or(Review::InvalidSequence)?;
                let number = raw
                    .parse::<u64>()
                    .ok()
                    .and_then(|n| i64::try_from(n).ok())
                    .ok_or(Review::InvalidSequence)?;
                Identifier::Explicit(number)
            }
            Mode::EventTime => Identifier::Derived(occurrence_sequence(event.status, start, facts.end)),
        };
        Ok(Self {
            key: Key { cycle, id },
            status: event.status,
            occurred_at: event.occurred_at,
            ends_at: facts.end,
            severity: event.severity,
            symptom: event.symptom_family.clone(),
            summary: event.summary.clone(),
            labels: event.labels.clone(),
            evidence: event.evidence_ids.clone(),
        })
    }

    fn compare(&self, current: &Self) -> Result<Ordering, Review> {
        let new = &self.key.cycle;
        let old = &current.key.cycle;
        if new.stream != old.stream || new.generation != old.generation {
            return Err(Review::IncompatibleStream);
        }
        if new.start != old.start {
            return Ok(new.start.cmp(&old.start));
        }
        match (self.key.id, current.key.id) {
            (Identifier::Explicit(a), Identifier::Explicit(b)) => Ok(a.cmp(&b)),
            (Identifier::Derived(_), Identifier::Derived(_)) => Ok(self
                .occurred_at
                .cmp(&current.occurred_at)
                .then_with(|| status_priority(self.status).cmp(&status_priority(current.status)))),
            _ => Err(Review::InvalidSequence),
        }
    }

    // 'seen' is the outcome for the incoming key, which need not be the head.
    // A replay after closure must not be reinterpreted as a recurrence.
    fn decide(
        &self,
        current: Option<&Self>,
        seen: Option<(&Self, Outcome)>,
        matched: Option<IncidentId>,
    ) -> Result<Decision, Review> {
        if let Some((prior, outcome)) = seen {
            return if self == prior {
                Ok(Decision::Replay(outcome))
            } else {
                Err(Review::ConflictingContent)
            };
        }
        if let Some(head) = current {
            match self.compare(head)? {
                Ordering::Less => return Ok(Decision::HistoryOnly),
                // A firing refresh can extend its expiry without advancing source time.
                Ordering::Equal if self.key != head.key => return Ok(Decision::HistoryOnly),
                // An equal key with no durable outcome cannot be safely replayed.
                Ordering::Equal => {
                    return Err(if self == head {
                        Review::MissingContext
                    } else {
                        Review::ConflictingContent
                    });
                }
                Ordering::Greater => {}
            }
        }
        if self.status == AlertStatus::Resolved && matched.is_none() {
            return Ok(Decision::Unmatched);
        }
        Ok(Decision::Advance)
    }
}

const fn status_priority(status: AlertStatus) -> u8 {
    match status {
        AlertStatus::Firing => 0,
        AlertStatus::Resolved => 1,
    }
}

mod tests;
