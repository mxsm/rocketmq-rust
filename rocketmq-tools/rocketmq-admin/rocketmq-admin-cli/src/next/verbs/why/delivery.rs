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

//! Message delivery reports name a logical queue position. A physical
//! identifier can contain an endpoint and must never reach a follow-up.

#[cfg(test)]
mod tests;

use std::collections::BTreeSet;
use std::fmt;

use rocketmq_admin_core::core::diagnosis::delivery::evidence_id::{
    CONSUMER_CONNECTIONS, CONSUMER_GROUP, CONSUMER_LAG, MESSAGE_METADATA, TOPIC_ROUTE, TOPIC_STATS,
};
use rocketmq_admin_core::core::diagnosis::delivery::{self, Advice, Evidence, MessageRead, Target};
use rocketmq_admin_core::core::diagnosis::{EvidenceSource, GapReason, Thresholds};
use serde::Serialize;

use super::{Error, Message, Next, Reads, Report, Request, Scope, Subject, health, printable};
use crate::next::diagnosis::delivery::collect;
use crate::next::reads::Source;

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Location {
    topic: String,
    queue_id: i32,
    offset: i64,
}

impl fmt::Display for Location {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}  Queue {}  Offset {}",
            printable(&self.topic),
            self.queue_id,
            self.offset
        )
    }
}

pub(super) async fn run(
    reads: &mut dyn Reads,
    scope: &mut Scope,
    selector: &Message,
    group: &str,
    request: &Request<'_>,
) -> Result<Report, Error> {
    let observed = collect(reads, scope, selector, group).await?;
    let target = Target {
        topic: observed.topic.as_deref(),
        consumer_group: group,
    };
    Ok(report(&target, &observed.evidence, scope.source, request))
}

fn report(target: &Target<'_>, evidence: &Evidence, source: Source, request: &Request<'_>) -> Report {
    let message = match &evidence.message {
        MessageRead::Found(row) => Some(Location {
            topic: row.topic.clone(),
            queue_id: row.queue_id,
            offset: row.queue_offset,
        }),
        MessageRead::NotRequested | MessageRead::NotFound | MessageRead::Failed(_) => None,
    };
    let subject = Subject::Message {
        group: target.consumer_group.to_owned(),
        message,
    };
    let gaps = &evidence.gaps;
    let mut incomplete: Vec<_> = [&gaps.route, &gaps.group, &gaps.connections, &gaps.lag, &gaps.activity]
        .into_iter()
        .flatten()
        .filter(|gap| !matches!(gap.reason, GapReason::ObjectMissing(Some(_))))
        .cloned()
        .collect();
    if let MessageRead::Failed(gap) = &evidence.message {
        incomplete.push(gap.clone());
    }
    health::report(
        subject,
        delivery::assess(target, evidence, &Thresholds::DEFAULT),
        incomplete,
        None,
        |missing, advice| follow(target, source, missing, advice),
        request,
    )
}

fn follow(target: &Target<'_>, source: Source, missing: &BTreeSet<&'static str>, advice: Option<&Advice>) -> Next {
    let group = target.consumer_group;
    let read = |evidence| Next::for_source(group, target.topic, evidence);
    // A recording includes pinned master names in its header. Individual
    // message captures need not have a separate group or topic capture.
    if source == Source::Recording {
        return read(EvidenceSource::BrokerSummary);
    }
    // A missing group explains why its offsets are unavailable. Do not
    // send the user straight back to a queue read for the absent group.
    if !matches!(advice, Some(Advice::TopicNotFound | Advice::GroupNotFound)) {
        for (id, evidence) in [
            (MESSAGE_METADATA, EvidenceSource::BrokerSummary),
            (TOPIC_ROUTE, EvidenceSource::TopicRoute),
            (CONSUMER_GROUP, EvidenceSource::ConsumerGroup),
            (CONSUMER_CONNECTIONS, EvidenceSource::ConsumerConnections),
            (CONSUMER_LAG, EvidenceSource::ConsumerLag),
            (TOPIC_STATS, EvidenceSource::TopicRoute),
        ] {
            if missing.contains(id) {
                return read(evidence);
            }
        }
    }
    match advice {
        Some(Advice::TopicNotFound) => Next {
            args: vec!["ls".into(), "topics".into()],
            reason: "Check which topics are registered.",
        },
        Some(Advice::GroupNotFound) => Next {
            args: vec!["ls".into(), "groups".into()],
            reason: "Check which groups are configured.",
        },
        Some(Advice::MessageNotFound) => read(EvidenceSource::BrokerSummary),
        Some(
            Advice::WritePermissionMissing
            | Advice::ReadPermissionMissing
            | Advice::TopicHasNoMessages
            | Advice::MessageOnOtherTopic,
        ) => read(EvidenceSource::TopicRoute),
        Some(Advice::ConsumptionDisabled) => read(EvidenceSource::ConsumerGroup),
        Some(Advice::MessageDeadLettered) => read(EvidenceSource::DeadLetterTopicStats),
        Some(Advice::MessageWaitingForRetry) => read(EvidenceSource::RetryTopicStats),
        Some(Advice::NoOnlineConsumer | Advice::GroupWithoutProgress | Advice::MessageDelivered) => {
            read(EvidenceSource::ConsumerConnections)
        }
        Some(Advice::MessagePositionUndetermined | Advice::ConsumerBacklog | Advice::MessageWaiting) | None => {
            Next::queues(group)
        }
    }
}
