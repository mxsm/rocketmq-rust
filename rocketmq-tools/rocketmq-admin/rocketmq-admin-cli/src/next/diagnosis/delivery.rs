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

//! Resolve a message once, then observe delivery on the same pinned masters.
//! A retry or dead-letter record identifies its group but not the original Topic.

#[cfg(test)]
mod tests;

use rocketmq_admin_core::core::diagnosis::delivery::evidence_id::{
    CONSUMER_CONNECTIONS, CONSUMER_GROUP, CONSUMER_LAG, MESSAGE_METADATA, TOPIC_ROUTE, TOPIC_STATS,
};
use rocketmq_admin_core::core::diagnosis::delivery::{
    Evidence, Message, MessagePosition, MessageRead, QueueOffsets, stored_age_ms,
};
use rocketmq_admin_core::core::diagnosis::health::Gap;
use rocketmq_admin_core::core::diagnosis::{
    BrokerCoverage, ConsumerLagSummary, EvidenceGap, EvidenceSource, GapReason, MissingTarget,
};
use rocketmq_admin_core::core::message::MessageMetadata;
use rocketmq_model::topic::{DLQ_GROUP_TOPIC_PREFIX, RETRY_GROUP_TOPIC_PREFIX};

use super::coverage::Observation;
use super::{Error, Reads, Scope, group, lag, topics};
use crate::next::address::Message as Selector;
use crate::next::verbs::get::message::lookup;

pub(in crate::next) struct Collected {
    pub topic: Option<String>,
    pub evidence: Evidence,
}

pub(in crate::next) async fn collect(
    reads: &mut dyn Reads,
    scope: &mut Scope,
    selector: &Selector,
    group: &str,
) -> Result<Collected, Error> {
    // Preflight the metadata lookup, route and four per-master reads
    // (configuration, connections, offsets and Topic stats). Each helper
    // charges its own reads, so a confirmed absence can save a later call.
    let metadata_calls = match selector {
        Selector::Id(_) => 1,
        Selector::Position { .. } => 2,
    };
    scope.ensure(metadata_calls + 1 + 4 * scope.masters.len())?;
    // lookup validates all pins, including the owner encoded in a physical ID.
    let (owner, metadata) = match lookup(reads, scope, selector).await? {
        Ok(located) => (Some(located.broker), Ok(located.metadata)),
        Err(reason) => (None, Err(reason)),
    };
    let (topic, message) = project_message(selector, metadata, scope.now_millis);
    let mut evidence = Evidence {
        message,
        ..Evidence::default()
    };
    if let Some(topic) = topic.as_deref() {
        (evidence.route, evidence.gaps.route) = split(TOPIC_ROUTE, topics::route(reads, scope, topic).await?);
    }

    let observed = group::observe(reads, scope, group).await?;
    (evidence.group, evidence.gaps.group) = split(CONSUMER_GROUP, observed.state);
    evidence.gaps.connections = observed
        .connections
        .and_then(|coverage| gap(CONSUMER_CONNECTIONS, coverage, None));

    if let Some(topic) = topic.as_deref()
        && !absent(&evidence.gaps.route, MissingTarget::Topic)
    {
        if !absent(&evidence.gaps.group, MissingTarget::ConsumerGroup) {
            let parts = lag::read(reads, scope, group, topic).await?;
            (evidence.lag, evidence.gaps.lag) =
                progress(scope, group, topic, parts, owner.as_deref(), &mut evidence.message);
        }
        let (mut activity, coverage) = topics::stats(reads, scope, topic.to_owned()).await?;
        // A route establishes existence even if no queue has ever held a message.
        if let Some(stats) = &mut activity {
            stats.exists |= evidence.route.is_some();
        }
        evidence.activity = activity;
        evidence.gaps.activity = gap(TOPIC_STATS, coverage, None);
    }
    Ok(Collected { topic, evidence })
}

fn project_message(
    selector: &Selector,
    metadata: Result<MessageMetadata, GapReason>,
    now: i64,
) -> (Option<String>, MessageRead) {
    // A logical selector still identifies the Topic if its entry has expired.
    let topic = match selector {
        Selector::Position { queue, .. } => Some(queue.topic.as_str()),
        Selector::Id(_) => metadata.as_ref().ok().map(|record| record.topic.as_str()),
    }
    .filter(|name| !name.starts_with(RETRY_GROUP_TOPIC_PREFIX) && !name.starts_with(DLQ_GROUP_TOPIC_PREFIX))
    .map(str::to_owned);
    let message = match metadata {
        Err(GapReason::ObjectMissing(None)) => MessageRead::NotFound,
        Err(reason) => MessageRead::Failed(Gap {
            source: MESSAGE_METADATA,
            reason,
            coverage: BrokerCoverage::default(),
        }),
        Ok(record) => MessageRead::Found(Message {
            position: (topic.as_ref() == Some(&record.topic)).then_some(MessagePosition::Undetermined),
            topic: record.topic,
            queue_id: record.queue_id,
            queue_offset: record.queue_offset,
            stored_age_ms: stored_age_ms(Some(record.store_timestamp), now),
            reconsume_times: record.reconsume_times,
        }),
    };
    (topic, message)
}

fn progress(
    scope: &Scope,
    group: &str,
    topic: &str,
    parts: Observation<lag::Parts>,
    owner: Option<&str>,
    message: &mut MessageRead,
) -> (Option<ConsumerLagSummary>, Option<Gap>) {
    let result = parts.result.and_then(|rows| {
        // Queue numbers repeat across Brokers. Compare every candidate before
        // the lag summary retains only the ten queues with the largest lag.
        // A successful but empty response from the verified owner is
        // insufficient. A namesake queue elsewhere cannot stand in for it.
        let owner_covers = |record: &Message| {
            owner.and_then(|name| rows.get(name)).is_some_and(|part| {
                part.rows
                    .iter()
                    .any(|row| row.queue_id == record.queue_id && row.broker_offset > record.queue_offset)
            })
        };
        let position = match &*message {
            MessageRead::Found(record)
                if record.topic == topic && parts.coverage.is_complete() && owner_covers(record) =>
            {
                let offsets = rows.values().flat_map(|part| &part.rows).map(|row| QueueOffsets {
                    queue_id: row.queue_id,
                    broker_offset: row.broker_offset,
                    consumer_offset: row.consumer_offset,
                });
                Some(MessagePosition::of(record.queue_id, record.queue_offset, offsets))
            }
            _ => None,
        };
        // Only publish the position after the shared projection has verified
        // the source of each queue and checked the totals for overflow.
        let (summary, _) = lag::summarize(scope, group, topic, rows).ok_or(EvidenceGap {
            source: EvidenceSource::ConsumerLag,
            reason: GapReason::Unreachable,
        })?;
        if let (MessageRead::Found(record), Some(position)) = (message, position) {
            record.position = Some(position);
        }
        Ok(summary)
    });
    split(
        CONSUMER_LAG,
        Observation {
            result,
            coverage: parts.coverage,
        },
    )
}

fn absent(gap: &Option<Gap>, target: MissingTarget) -> bool {
    gap.as_ref()
        .is_some_and(|gap| gap.reason == GapReason::ObjectMissing(Some(target)))
}

fn split<T>(source: &'static str, observed: Observation<T>) -> (Option<T>, Option<Gap>) {
    let failure = observed.result.as_ref().err().map(|error| error.reason);
    (observed.result.ok(), gap(source, observed.coverage, failure))
}

fn gap(source: &'static str, coverage: BrokerCoverage, failure: Option<GapReason>) -> Option<Gap> {
    if failure.is_none() && coverage.is_complete() {
        return None;
    }
    let reason = failure
        .or_else(|| coverage.unanswered().values().next().copied())
        .unwrap_or(GapReason::Unreachable);
    Some(Gap {
        source,
        reason,
        coverage,
    })
}
