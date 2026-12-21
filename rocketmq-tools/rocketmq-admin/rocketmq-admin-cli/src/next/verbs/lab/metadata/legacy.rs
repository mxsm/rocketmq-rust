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

//! A Broker without conditional reads can still expose the read-only full
//! tables (21 and 201). Never query an individual group on such a Broker:
//! the legacy operation may auto-create it. Restrict the tables to one pin
//! and discard them as soon as the requested projections have been taken.

use std::collections::BTreeMap;

use rocketmq_admin_core::core::config_state::ConfigStateQueryAdmin;
use rocketmq_admin_core::core::consumer::GroupConfigSummary;
use rocketmq_admin_core::core::supervised_mutation::{
    SubscriptionGroupReplacement, TopicMessageType, TopicReplacement,
};
use rocketmq_admin_core::core::topic::{TopicConfigSummary, TopicQueryAdmin};

use super::{Error, Inspection, Object, State};

#[derive(Default)]
pub(super) struct Tables {
    topics: Option<BTreeMap<String, TopicConfigSummary>>,
    groups: Option<BTreeMap<String, GroupConfigSummary>>,
}

const INCOMPLETE: &str = "Could not verify the selected Broker's configuration table.";

impl Tables {
    pub(super) async fn read(
        &mut self,
        input: &mut Inspection<'_>,
        broker: &str,
        endpoint: &str,
        object: &Object,
    ) -> Result<State, Error> {
        let pins = BTreeMap::from([(broker.to_owned(), endpoint.to_owned())]);
        match object {
            Object::Topic(name) => {
                if self.topics.is_none() {
                    input.scope.charge(1)?;
                    let mut result = input
                        .reader
                        .get_all_topic_config(&pins)
                        .await
                        .map_err(|_| Error::Unavailable(INCOMPLETE))?;
                    if result.partial || result.data.len() != 1 {
                        return Err(Error::Unavailable(INCOMPLETE));
                    }
                    self.topics = Some(result.data.remove(broker).ok_or(Error::InventoryChanged)?);
                }
                let row = self
                    .topics
                    .as_ref()
                    .and_then(|table| table.get(name))
                    .ok_or(Error::Missing("Topic not found on the selected Broker."))?;
                topic(row)
            }
            Object::Group(name) => {
                if self.groups.is_none() {
                    input.scope.charge(1)?;
                    let mut result = input
                        .reader
                        .get_all_subscription_group(&pins)
                        .await
                        .map_err(|_| Error::Unavailable(INCOMPLETE))?;
                    if result.partial || result.data.len() != 1 {
                        return Err(Error::Unavailable(INCOMPLETE));
                    }
                    self.groups = Some(result.data.remove(broker).ok_or(Error::InventoryChanged)?);
                }
                let row = self
                    .groups
                    .as_ref()
                    .and_then(|table| table.get(name))
                    .ok_or(Error::Missing("Group not found on the selected Broker."))?;
                group(row)
            }
            Object::Broker | Object::RequestMode { .. } => Err(Error::Usage(
                "The selected Broker does not support the conditional reads required for this rehearsal.",
            )),
        }
    }
}

fn topic(row: &TopicConfigSummary) -> Result<State, Error> {
    if !(1..=128).contains(&row.read_queue_nums)
        || !(1..=128).contains(&row.write_queue_nums)
        || !(2..=7).contains(&row.perm)
    {
        return Err(Error::Usage("The Topic settings are outside the supported range."));
    }
    let message_type = match row.message_type.as_str() {
        "NORMAL" => TopicMessageType::Normal,
        "FIFO" => TopicMessageType::Fifo,
        "DELAY" => TopicMessageType::Delay,
        "TRANSACTION" => TopicMessageType::Transaction,
        "UNSPECIFIED" => TopicMessageType::Unspecified,
        _ => return Err(Error::Usage("Unsupported Topic type for a lab.")),
    };
    Ok(State::Topic {
        version: 0,
        config: TopicReplacement {
            read_queue_nums: row.read_queue_nums,
            write_queue_nums: row.write_queue_nums,
            perm: row.perm,
            order: row.order,
            message_type,
        },
    })
}

fn group(row: &GroupConfigSummary) -> Result<State, Error> {
    if row.retry_queue_nums < 0 || row.retry_max_times < -1 || row.consume_timeout_minutes < 1 {
        return Err(Error::Usage("The group settings are outside the supported range."));
    }
    Ok(State::Group {
        version: 0,
        config: SubscriptionGroupReplacement {
            consume_enable: row.consume_enabled,
            consume_from_min_enable: row.consume_from_min_enable,
            consume_broadcast_enable: row.consume_broadcast_enable,
            consume_message_orderly: row.consume_message_orderly,
            retry_queue_nums: row.retry_queue_nums,
            retry_max_times: row.retry_max_times,
            broker_id: row.broker_id,
            which_broker_when_consume_slowly: row.which_broker_when_consume_slowly,
            notify_consumer_ids_changed_enable: row.notify_consumer_ids_changed_enable,
            group_sys_flag: row.group_sys_flag,
            consume_timeout_minute: row.consume_timeout_minutes,
        },
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn table_fallback_copies_only_representable_fields() {
        let mut row = TopicConfigSummary {
            read_queue_nums: 2,
            write_queue_nums: 4,
            perm: 6,
            order: true,
            message_type: "FIFO".to_owned(),
        };
        let State::Topic { config, .. } = topic(&row).unwrap() else {
            unreachable!()
        };
        assert!(config.order);
        assert_eq!(config.message_type, TopicMessageType::Fifo);
        row.message_type = "MIXED".to_owned();
        assert!(topic(&row).is_err());
        let row = GroupConfigSummary {
            retry_max_times: -1,
            consume_timeout_minutes: 10,
            topics: Some(["private-topic".to_owned()].into()),
            ..GroupConfigSummary::default()
        };
        let State::Group { config, .. } = group(&row).unwrap() else {
            unreachable!()
        };
        assert_eq!(config.retry_max_times, -1);
        assert!(!serde_json::to_string(&config).unwrap().contains("private-topic"));
    }
}
