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

//! Render shared delivery advice using the MCP Tool names.

use rocketmq_admin_core::core::diagnosis::delivery::Advice;

use crate::model::diagnosis::Recommendation;
use crate::tools::executor::NotFoundEntity;

fn recommend(action: &str, priority: &str, rationale: &str, risk: &str, verification: &str) -> Recommendation {
    Recommendation {
        action: action.to_string(),
        priority: priority.to_string(),
        rationale: rationale.to_string(),
        risk: risk.to_string(),
        verification: verification.to_string(),
    }
}

fn absent(entity: NotFoundEntity) -> Recommendation {
    recommend(
        entity.suggestion(),
        "high",
        &format!("The {} was not found, so nothing can be delivered.", entity.label()),
        "None. Listing names is read-only.",
        "Run the diagnosis again with the confirmed name.",
    )
}

impl From<Advice> for Recommendation {
    fn from(advice: Advice) -> Self {
        match advice {
            Advice::TopicNotFound => absent(NotFoundEntity::Topic),
            Advice::GroupNotFound => absent(NotFoundEntity::ConsumerGroup),
            Advice::WritePermissionMissing => recommend(
                "Restore the write permission where it was not removed on purpose. Plan a Topic permission change with \
                 a dry run of rocketmq_upsert_topic on the control MCP server; a Broker permission is part of the Broker \
                 configuration.",
                "high",
                "A producer cannot send to a queue that denies writes, so fewer or no messages reach the topic.",
                "Write permission is removed on purpose while a Broker is drained.",
                "rocketmq_get_topic_route reports a writable permission on every Broker.",
            ),
            Advice::ReadPermissionMissing => recommend(
                "Restore the read permission where it was not removed on purpose. Plan a Topic permission change with a \
                 dry run of rocketmq_upsert_topic on the control MCP server; a Broker permission is part of the Broker \
                 configuration.",
                "high",
                "Consumers cannot fetch from a queue that denies reads, so its messages wait.",
                "Read permission is sometimes removed on purpose while a Broker is taken out of service.",
                "rocketmq_get_topic_route reports a readable permission on every Broker.",
            ),
            Advice::NoOnlineConsumer => recommend(
                "Start the consumers of the group, or find out why they cannot connect.",
                "high",
                "Nothing consumes for this group, so no message of the topic is delivered to it.",
                "Consumers that start on a large backlog fetch at full speed; watch Broker latency.",
                "rocketmq_list_consumer_connections lists the consumers.",
            ),
            Advice::ConsumptionDisabled => recommend(
                "Find out why consumption was disabled. To enable it again, plan the change with a dry run of \
                 rocketmq_upsert_consumer_group on the control MCP server.",
                "high",
                "A Broker refuses to serve a group whose consumption is disabled.",
                "Consumption may have been disabled on purpose, for example to stop a faulty consumer.",
                "rocketmq_get_consumer_group_details reports consume_enable=true.",
            ),
            Advice::GroupWithoutProgress => recommend(
                "Check the subscription of the consumers: the topic name, and that they run the code that subscribes \
                 to it.",
                "high",
                "A group that never consumed a topic receives nothing from it until a consumer subscribes.",
                "A new group starts at the newest or the oldest message, depending on how its consumers are set up.",
                "rocketmq_get_consumer_lag lists queues for the group and the topic.",
            ),
            Advice::ConsumerBacklog => recommend(
                "Run rocketmq_diagnose_consumer_lag for this topic and group; it explains the backlog.",
                "medium",
                "A message waits behind the backlog before it is delivered.",
                "None. The diagnosis is read-only.",
                "The lag diagnosis reports a backlog within the threshold.",
            ),
            Advice::TopicHasNoMessages => recommend(
                "Check that the producers send to this topic name and that their sends succeed.",
                "low",
                "There is nothing to deliver until a message is stored.",
                "None. Checking is read-only.",
                "rocketmq_get_topic_stats reports a message count above zero.",
            ),
            Advice::MessageNotFound => recommend(
                "Verify the message identifier and the cluster. A message is removed once its retention time passed.",
                "medium",
                "A message that is not stored cannot be delivered.",
                "None. Checking is read-only.",
                "rocketmq_get_message_metadata finds the message.",
            ),
            Advice::MessageDeadLettered => recommend(
                "Find the consumption error for this message in the consumer logs, and fix its cause before the message \
                 is sent again.",
                "high",
                "A dead-lettered message stays on the dead-letter topic until someone handles it.",
                "A message that is sent again before its cause is fixed is dead-lettered again.",
                "rocketmq_diagnose_consumer_group reports no growing dead-letter topic.",
            ),
            Advice::MessageWaitingForRetry => recommend(
                "Find the consumption error for this message in the consumer logs.",
                "medium",
                "A message is retried with growing delays and dead-lettered once the retries are exhausted.",
                "None. Reading logs is read-only.",
                "rocketmq_diagnose_consumer_group reports no growing retry topic.",
            ),
            Advice::MessageOnOtherTopic => recommend(
                "Run the diagnosis again with the topic the message is stored on.",
                "low",
                "The offsets of the group on this topic say nothing about a message of another topic. A delayed \
                 message stays on a system topic until it is due.",
                "None. The diagnosis is read-only.",
                "The diagnosis of that topic states where the message stands.",
            ),
            Advice::MessageWaiting => recommend(
                "Run rocketmq_diagnose_consumer_lag for this topic and group to see why the group has not reached the \
                 message.",
                "medium",
                "The message is delivered once the group reaches its offset.",
                "None. The diagnosis is read-only.",
                "The next diagnosis reports that the group consumed past the message.",
            ),
            Advice::MessageDelivered => recommend(
                "If the application did not process the message, check the tag or SQL filter of its subscription and \
                 look for the message in the consumer logs.",
                "low",
                "The cluster did its part; what happened to the message next is in the consumer.",
                "None. Checking is read-only.",
                "The consumer logs show the message, or the filter explains why it was skipped.",
            ),
            Advice::MessagePositionUndetermined => recommend(
                "Run the diagnosis again. If the position stays undetermined, compare the offset of the message with \
                 the offsets rocketmq_get_consumer_lag lists for the queue on each Broker.",
                "low",
                "A message names its queue by number, and every Broker that hosts the topic has a queue with that number.",
                "None. Both are read-only.",
                "The diagnosis reports that the group consumed past the message, or that the message waits.",
            ),
        }
    }
}
