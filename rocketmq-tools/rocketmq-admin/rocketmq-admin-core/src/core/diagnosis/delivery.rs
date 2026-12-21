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

//! Delivery from a business Topic to a Consumer Group, optionally focused
//! on one message. Callers resolve identifiers and collect the observations.
//! The evaluator needs neither a message identifier nor a body.

use serde::{Deserialize, Serialize};

use super::health::Gap;
use super::{elapsed_millis, ConsumerGroupState, ConsumerLagSummary, TopicActivity, TopicRouteSummary};

mod rules;
#[cfg(test)]
mod tests;

pub use rules::assess;

/// Stable report version shared by the callers of these rules.
pub const MESSAGE_DELIVERY_RULES_VERSION: &str = "rocketmq-mcp.rules.message-delivery.v1";

/// Logical evidence names used by findings and gaps.
pub mod evidence_id {
    pub use super::super::evidence_id::{CONSUMER_CONNECTIONS, CONSUMER_GROUP, CONSUMER_LAG, TOPIC_ROUTE};
    pub const TOPIC_STATS: &str = "topic_stats";
    pub const MESSAGE_METADATA: &str = "message_metadata";
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Target<'a> {
    /// A retry or dead-letter Topic alone does not identify the business Topic.
    pub topic: Option<&'a str>,
    pub consumer_group: &'a str,
}

/// A gap can accompany observed data. Only an explicit missing-target gap
/// without data from the corresponding lookup establishes absence.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Gaps {
    pub route: Option<Gap>,
    pub group: Option<Gap>,
    /// Connection coverage is independent of configuration coverage.
    pub connections: Option<Gap>,
    pub lag: Option<Gap>,
    pub activity: Option<Gap>,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct Evidence {
    pub route: Option<TopicRouteSummary>,
    pub group: Option<ConsumerGroupState>,
    pub lag: Option<ConsumerLagSummary>,
    pub activity: Option<TopicActivity>,
    pub message: MessageRead,
    pub gaps: Gaps,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum MessageRead {
    #[default]
    NotRequested,
    /// The lookup completed and established that the message is absent.
    NotFound,
    Failed(Gap),
    Found(Message),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Message {
    pub topic: String,
    pub queue_id: i32,
    pub queue_offset: i64,
    pub stored_age_ms: Option<u64>,
    pub reconsume_times: i32,
    /// Use `None` outside the diagnosed Topic and `Some(Undetermined)`
    /// when the group offsets on that Topic are incomplete.
    pub position: Option<MessagePosition>,
}

/// Offsets observed on one Broker for this Topic and Consumer Group.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct QueueOffsets {
    pub queue_id: i32,
    pub broker_offset: i64,
    pub consumer_offset: i64,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum MessagePosition {
    Consumed,
    Waiting,
    Undetermined,
}

impl MessagePosition {
    /// Compare with every queue before truncating a lag summary. A queue
    /// number can occur on several Brokers. Only queues that could hold
    /// the message count, and they must all agree. Incomplete coverage
    /// requires callers to use [`Self::Undetermined`] directly.
    pub fn of(queue_id: i32, queue_offset: i64, queues: impl IntoIterator<Item = QueueOffsets>) -> Self {
        let mut position = None;
        for queue in queues {
            if queue.queue_id != queue_id || queue_offset >= queue.broker_offset {
                continue;
            }
            let observed = if queue_offset < queue.consumer_offset {
                Self::Consumed
            } else {
                Self::Waiting
            };
            if position.is_some_and(|previous| previous != observed) {
                return Self::Undetermined;
            }
            position = Some(observed);
        }
        position.unwrap_or(Self::Undetermined)
    }
}

/// A nonpositive store time is unknown. A Broker clock ahead of the
/// observation clock gives an age of zero.
pub fn stored_age_ms(stored_millis: Option<i64>, now_millis: i64) -> Option<u64> {
    stored_millis
        .filter(|stored| *stored > 0)
        .map(|stored| elapsed_millis(stored, now_millis))
}

/// Each caller renders the matching action in its own vocabulary.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Advice {
    TopicNotFound,
    GroupNotFound,
    WritePermissionMissing,
    ReadPermissionMissing,
    NoOnlineConsumer,
    ConsumptionDisabled,
    GroupWithoutProgress,
    ConsumerBacklog,
    TopicHasNoMessages,
    MessageNotFound,
    MessageDeadLettered,
    MessageWaitingForRetry,
    MessageOnOtherTopic,
    MessageWaiting,
    MessageDelivered,
    MessagePositionUndetermined,
}
