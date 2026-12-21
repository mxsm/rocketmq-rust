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

//! Message-specific checks. A successful lookup can settle which Topic
//! holds the message even when the Consumer Group offsets are unavailable.

use rocketmq_model::topic::{DLQ_GROUP_TOPIC_PREFIX, RETRY_GROUP_TOPIC_PREFIX};

use super::{assessment, excluded, holds, unknown, Decision};
use crate::core::diagnosis::delivery::evidence_id::{CONSUMER_LAG, MESSAGE_METADATA, TOPIC_ROUTE};
use crate::core::diagnosis::delivery::{Advice, Evidence, Message, MessagePosition, MessageRead, Target};
use crate::core::diagnosis::health::{Assessment, Gap, Outcome};
use crate::core::diagnosis::{duration_text, Condition, GapReason, RuleValue, Severity, Thresholds};

pub(super) fn assess(target: &Target<'_>, evidence: &Evidence, thresholds: &Thresholds) -> [Assessment<Advice>; 7] {
    let [missing, dead, retry, other, waiting, delivered, uncertain] = match &evidence.message {
        MessageRead::NotRequested => std::array::from_fn(|_| Outcome::NotApplicable),
        MessageRead::Failed(gap) => {
            let failed = || Outcome::Unknown(vec![gap.clone()]);
            let on_topic = || {
                if target.topic.is_some() {
                    failed()
                } else {
                    Outcome::NotApplicable
                }
            };
            [
                failed(),
                failed(),
                failed(),
                on_topic(),
                on_topic(),
                on_topic(),
                on_topic(),
            ]
        }
        MessageRead::NotFound => [
            holds(
                Advice::MessageNotFound,
                Severity::Medium,
                "message",
                &[MESSAGE_METADATA],
                "The message was not found",
                "No Broker of the cluster holds a message with the given identifier.".to_owned(),
            ),
            Outcome::NotApplicable,
            Outcome::NotApplicable,
            Outcome::NotApplicable,
            Outcome::NotApplicable,
            Outcome::NotApplicable,
            Outcome::NotApplicable,
        ],
        MessageRead::Found(message) => {
            let dead = message.topic.strip_prefix(DLQ_GROUP_TOPIC_PREFIX) == Some(target.consumer_group);
            let retry = message.topic.strip_prefix(RETRY_GROUP_TOPIC_PREFIX) == Some(target.consumer_group);
            let same_topic = target.topic == Some(message.topic.as_str());
            let [waiting, delivered, uncertain] = if same_topic {
                position(message, &evidence.gaps.lag, thresholds)
            } else {
                std::array::from_fn(|_| Outcome::NotApplicable)
            };
            [
                ruled_out("message_found", true),
                if dead {
                    dead_lettered(message)
                } else {
                    ruled_out("on_dead_letter_topic", false)
                },
                if retry {
                    waiting_for_retry(message)
                } else {
                    ruled_out("on_retry_topic", false)
                },
                match target.topic {
                    None if dead || retry => Outcome::NotApplicable,
                    // Another group's system record cannot identify this
                    // group's business Topic or exclude a Topic mismatch.
                    None => unknown(&evidence.gaps.route, TOPIC_ROUTE, GapReason::NotSupported),
                    Some(_) if same_topic || dead || retry => ruled_out("on_related_topic", true),
                    Some(topic) => other_topic(message, topic),
                },
                waiting,
                delivered,
                uncertain,
            ]
        }
    };
    [
        assessment("message_not_found", missing),
        assessment("message_dead_lettered", dead),
        assessment("message_waiting_for_retry", retry),
        assessment("message_on_other_topic", other),
        assessment("message_waiting", waiting),
        assessment("message_delivered", delivered),
        assessment("message_position_undetermined", uncertain),
    ]
}

fn ruled_out(metric: &'static str, actual: bool) -> Decision {
    excluded(
        metric,
        RuleValue::Flag(actual),
        Condition::Equal,
        RuleValue::Flag(!actual),
    )
}

fn failed_attempts(message: &Message) -> String {
    match message.reconsume_times {
        ..=0 => String::new(),
        1 => " The Broker counts 1 failed consumption attempt for it.".to_owned(),
        attempts => format!(" The Broker counts {attempts} failed consumption attempts for it."),
    }
}

fn dead_lettered(message: &Message) -> Decision {
    let dead_letter_topic = &message.topic;
    holds(
        Advice::MessageDeadLettered,
        Severity::High,
        "message",
        &[MESSAGE_METADATA],
        "The group gave up on the message",
        format!(
            "The message is on {dead_letter_topic}, the dead-letter topic of the group: its consumption failed until \
             the retries were exhausted, and it is not delivered again.{}",
            failed_attempts(message)
        ),
    )
}

fn waiting_for_retry(message: &Message) -> Decision {
    let retry_topic = &message.topic;
    holds(
        Advice::MessageWaitingForRetry,
        Severity::Medium,
        "message",
        &[MESSAGE_METADATA],
        "The message is retried after a failed consumption",
        format!(
            "The message is on {retry_topic}, the retry topic of the group: a consumer of the group failed to \
             consume it or did not answer in time.{}",
            failed_attempts(message)
        ),
    )
}

fn other_topic(message: &Message, topic: &str) -> Decision {
    holds(
        Advice::MessageOnOtherTopic,
        Severity::Low,
        "message",
        &[MESSAGE_METADATA],
        "The message belongs to another topic",
        format!(
            "The message is stored on topic {}, not on topic {}.",
            message.topic, topic
        ),
    )
}

/// Incomplete offsets never settle the message position. An explicit
/// undetermined observation is itself a finding, even with a lag gap.
fn position(message: &Message, lag_gap: &Option<Gap>, thresholds: &Thresholds) -> [Decision; 3] {
    let missing = || unknown(lag_gap, CONSUMER_LAG, GapReason::NotSupported);
    match message.position {
        Some(MessagePosition::Undetermined) => [missing(), missing(), undetermined(message)],
        None => [missing(), missing(), missing()],
        Some(_) if lag_gap.is_some() => [missing(), missing(), missing()],
        Some(MessagePosition::Waiting) => [
            waiting(message, thresholds),
            ruled_out("consumer_offset_past_message", false),
            ruled_out("position_known", true),
        ],
        Some(MessagePosition::Consumed) => [
            ruled_out("consumer_offset_past_message", true),
            delivered(message),
            ruled_out("position_known", true),
        ],
    }
}

fn waiting(message: &Message, thresholds: &Thresholds) -> Decision {
    let overdue = message
        .stored_age_ms
        .is_some_and(|age| age >= thresholds.consume_delay_ms);
    let stored = message
        .stored_age_ms
        .map(|age| format!(" It was stored {} ago.", duration_text(age)))
        .unwrap_or_default();
    holds(
        Advice::MessageWaiting,
        if overdue { Severity::Medium } else { Severity::Low },
        "message",
        &[MESSAGE_METADATA, CONSUMER_LAG],
        "The group has not consumed the message yet",
        format!(
            "The message is at offset {} of queue {}, and the offset of the group on that queue has not passed \
             it.{stored}",
            message.queue_offset, message.queue_id
        ),
    )
}

fn delivered(message: &Message) -> Decision {
    holds(
        Advice::MessageDelivered,
        Severity::Healthy,
        "message",
        &[MESSAGE_METADATA, CONSUMER_LAG],
        "The group consumed past the message",
        format!(
            "The message is at offset {} of queue {}, and the offset of the group on that queue is past it: the \
             message was delivered to a consumer of the group, or the subscription of the group filtered it out.",
            message.queue_offset, message.queue_id
        ),
    )
}

fn undetermined(message: &Message) -> Decision {
    holds(
        Advice::MessagePositionUndetermined,
        Severity::Unknown,
        "message",
        &[MESSAGE_METADATA, CONSUMER_LAG],
        "Where the message stands could not be determined",
        format!(
            "The message is at offset {offset} of queue {queue}, and the offsets of the group do not settle whether \
             it passed that offset: they were not read from every Broker, no queue {queue} of the group reaches the \
             offset, or Brokers that host a queue {queue} disagree.",
            offset = message.queue_offset,
            queue = message.queue_id
        ),
    )
}
