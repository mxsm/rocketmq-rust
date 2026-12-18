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

//! Render the shared advice in the vocabulary of the MCP report.

use rocketmq_admin_core::core::diagnosis::Advice;

use crate::model::diagnosis::Recommendation;

impl From<Advice> for Recommendation {
    fn from(advice: Advice) -> Self {
        match advice {
            Advice::StartConsumers => Recommendation {
                action: "Start the consumers of the group, or find out why they cannot connect.".to_string(),
                priority: "high".to_string(),
                rationale: "Nothing consumes for this group, so every message that is produced adds to the backlog."
                    .to_string(),
                risk: "Consumers that start on a large backlog fetch at full speed; watch Broker latency.".to_string(),
                verification: "rocketmq_list_consumer_connections lists the consumers and total_lag declines."
                    .to_string(),
            },
            Advice::EnableConsumption { .. } => Recommendation {
                action: "Find out why consumption was disabled. To enable it again, plan the change with a dry run of \
                     rocketmq_upsert_consumer_group on the control MCP server."
                    .to_string(),
                priority: "high".to_string(),
                rationale: "A Broker refuses to serve a group whose consumption is disabled.".to_string(),
                risk: "Consumption may have been disabled on purpose, for example to stop a faulty consumer."
                    .to_string(),
                verification: "rocketmq_get_consumer_group_details reports consume_enable=true and total_lag declines."
                    .to_string(),
            },
            Advice::RestoreReadPermission { .. } => Recommendation {
                action:
                    "Restore the read permission where it was not removed on purpose. Plan a Topic permission change \
                     with a dry run of rocketmq_upsert_topic on the control MCP server; a Broker permission is part \
                     of the Broker configuration."
                        .to_string(),
                priority: "high".to_string(),
                rationale: "Consumers cannot fetch from a queue that denies reads, so its messages wait.".to_string(),
                risk: "Read permission is sometimes removed on purpose while a Broker is taken out of service."
                    .to_string(),
                verification: "rocketmq_get_topic_route reports a readable permission on every Broker and total_lag \
                           declines."
                    .to_string(),
            },
            Advice::CheckBrokerConnections { .. } => Recommendation {
                action:
                    "Check that the consumers can reach those Brokers and that their route to the Topic includes them."
                        .to_string(),
                priority: "high".to_string(),
                rationale: "A consumer fetches only from Brokers it is connected to.".to_string(),
                risk: "A network or address problem between consumers and one Broker often affects producers too."
                    .to_string(),
                verification:
                    "rocketmq_list_consumer_connections lists consumers on those Brokers and their lag declines."
                        .to_string(),
            },
            Advice::ScaleConsumers { total_lag } => Recommendation {
                action: "Scale or speed up the consumer group before changing offsets.".to_string(),
                priority: "high".to_string(),
                rationale: format!("total_lag={} is above the configured threshold.", total_lag),
                risk: "Scaling consumers can increase broker fetch pressure; watch broker latency.".to_string(),
                verification: "Confirm consume_tps rises and total_lag declines after scaling.".to_string(),
            },
            Advice::CompareBroker { broker } => Recommendation {
                action: format!(
                    "Compare Broker {} with the others: rocketmq_describe_broker and rocketmq_get_broker_diagnostics \
                 show its load and store health.",
                    broker
                ),
                priority: "medium".to_string(),
                rationale:
                    "Lag that follows one Broker points at that Broker or at the path to it, not at the consumers."
                        .to_string(),
                risk: "Moving traffic away from a Broker shifts its load to the others.".to_string(),
                verification: "Confirm the lag of that Broker converges with the others.".to_string(),
            },
            Advice::InspectQueues { max_queue_lag } => Recommendation {
                action: "Inspect queues with the highest lag and their broker placement.".to_string(),
                priority: "medium".to_string(),
                rationale: format!(
                    "max_queue_lag={} may identify a localized queue or broker issue.",
                    max_queue_lag
                ),
                risk: "Queue-level findings require route evidence before rebalancing decisions.".to_string(),
                verification: "Confirm max_queue_lag converges after the placement review.".to_string(),
            },
            Advice::CompareOffsets => Recommendation {
                action: "Check whether the group still makes progress: read rocketmq_get_consumer_progress twice and \
                     compare the consumer offsets."
                    .to_string(),
                priority: "medium".to_string(),
                rationale:
                    "A group that is this far behind is either stuck or consumes more slowly than messages arrive."
                        .to_string(),
                risk: "Skipping the backlog to catch up loses the messages that are waiting.".to_string(),
                verification: "Confirm the consume delay of the next diagnosis is shorter.".to_string(),
            },
            Advice::CheckAcknowledgements => Recommendation {
                action:
                    "Check how long the consumers take to process a message and whether their acknowledgements fail."
                        .to_string(),
                priority: "medium".to_string(),
                rationale:
                    "A message that is fetched but not acknowledged becomes visible again and is delivered once \
                        more, so the backlog does not shrink."
                        .to_string(),
                risk: "Redelivered messages are processed more than once.".to_string(),
                verification: "Confirm inflight_total falls below the threshold.".to_string(),
            },
            Advice::InspectRetries => Recommendation {
                action: "Find the consumption errors in the consumer logs and fix what makes messages fail."
                    .to_string(),
                priority: "medium".to_string(),
                rationale:
                    "A message that fails is consumed again later, which takes consumer capacity from new messages."
                        .to_string(),
                risk: "Messages that keep failing are dead-lettered once their retries are exhausted.".to_string(),
                verification: "Confirm the retry Topic stops receiving messages.".to_string(),
            },
            Advice::InspectDeadLetters => Recommendation {
                action: "Find out why those messages fail every time; the consumer logs name the error.".to_string(),
                priority: "high".to_string(),
                rationale: "A dead-lettered message is no longer delivered to the group.".to_string(),
                risk: "Dead-lettered messages stay unprocessed until someone handles them.".to_string(),
                verification: "Confirm the dead-letter Topic stops receiving messages.".to_string(),
            },
        }
    }
}
