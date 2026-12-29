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

//! Source ordering shared by offline comparisons and the promoted writer.

use std::cmp::Ordering;

use chrono::DateTime;
use rocketmq_sre_contracts::ClusterId;
use rocketmq_sre_contracts::EvidenceId;
use rocketmq_sre_contracts::IncidentId;
use rocketmq_sre_contracts::TenantId;

use super::*;

pub(super) mod atomic;
mod ledger;
pub(super) mod shadow;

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
    // Legacy topic-only IDs may have collapsed different groups.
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
    #[cfg(test)]
    AmbiguousAlias,
    ConflictingContent,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Outcome {
    Linked(IncidentId),
    Unmatched,
    Historical,
    Unverified,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Decision {
    Replay(Outcome),
    HistoryOnly,
    Advance,
    Unmatched,
}

// Resolve aliases only inside an already authorized source scope. Absence or
// multiple distinct bindings is not evidence for creating a new incident.
#[cfg(test)]
fn unique_alias(candidates: &[Stream]) -> Result<&Stream, Review> {
    let (first, rest) = candidates.split_first().ok_or(Review::MissingContext)?;
    if rest.iter().all(|other| other == first) {
        Ok(first)
    } else {
        Err(Review::AmbiguousAlias)
    }
}

// A persisted head needs only these fields for ordering. Never copy
// webhook labels or evidence into the comparison tables.
struct Position<'a> {
    key: &'a Key,
    occurred_at: DateTime<Utc>,
    status: AlertStatus,
}

#[derive(Default)]
struct SourceFacts<'a> {
    start: Option<DateTime<Utc>>,
    end: Option<DateTime<Utc>>,
    sequence: Option<&'a str>,
}

impl Observation {
    fn target(event: &AlertEvent) -> Result<Target, Review> {
        Ok(if event.affected_resource.kind == ResourceKind::ConsumerGroup {
            let pair = rocketmq_sre_contracts::ConsumerLagTarget::parse(&event.affected_resource.key)
                .ok_or(Review::InvalidTarget)?;
            Target::Consumer {
                group: pair.group().to_owned(),
                topic: pair.topic().to_owned(),
            }
        } else {
            Target::Resource(event.affected_resource.kind, event.affected_resource.key.clone())
        })
    }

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
        let target = Self::target(event)?;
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

    fn compare(&self, current: &Position<'_>) -> Result<Ordering, Review> {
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

    #[cfg(test)]
    fn decide(
        &self,
        current: Option<&Self>,
        seen: Option<(&Self, Outcome)>,
        matched: Option<IncidentId>,
    ) -> Result<Decision, Review> {
        let position = current.map(|head| Position {
            key: &head.key,
            occurred_at: head.occurred_at,
            status: head.status,
        });
        self.decide_position(
            position.as_ref(),
            seen.map(|(prior, outcome)| (self == prior, outcome)),
            matched,
        )
    }

    // 'seen' refers to the incoming key, which need not be the head.
    fn decide_position(
        &self,
        current: Option<&Position<'_>>,
        seen: Option<(bool, Outcome)>,
        matched: Option<IncidentId>,
    ) -> Result<Decision, Review> {
        if let Some((same_content, outcome)) = seen {
            return if same_content {
                Ok(Decision::Replay(outcome))
            } else {
                Err(Review::ConflictingContent)
            };
        }
        if let Some(head) = current {
            match self.compare(head)? {
                Ordering::Less => return Ok(Decision::HistoryOnly),
                // A firing refresh can extend its expiry without advancing source time.
                Ordering::Equal if &self.key != head.key => return Ok(Decision::HistoryOnly),
                // An equal key with no durable outcome cannot be safely replayed.
                Ordering::Equal => return Err(Review::MissingContext),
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

#[cfg(test)]
mod tests;
