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

//! Configuration columns from complete per-master tables. Only the projected
//! fields cross the adapter boundary, never arbitrary attributes or expressions.

use std::collections::{BTreeMap, HashMap};

use cheetah_string::CheetahString;
use rocketmq_client_rust::DefaultMQAdminExt;
use rocketmq_model::topic::TopicConfig;
use rocketmq_protocol::protocol::subscription::subscription_group_config::SubscriptionGroupConfig;

use super::{pinned, source_failure_from_error};
use crate::core::consumer::{GroupConfigSummary, GroupConfigTables};
use crate::core::query::{AdminQueryFailureCode, AdminQueryResult, AdminQuerySource, AdminSourceFailure};
use crate::core::topic::{TopicConfigSummary, TopicConfigTables};
use crate::core::AdminResult;
use crate::IntoCanonicalError;

pub(super) async fn topics(
    client: &DefaultMQAdminExt,
    masters: &BTreeMap<String, String>,
) -> AdminResult<AdminQueryResult<TopicConfigTables>> {
    pinned::collect(client, masters, |client, name, endpoint| async move {
        let table = client.topic_config_table_at(&endpoint).await.map_err(|error| {
            source_failure_from_error(AdminQuerySource::TopicConfig, &name, &error.into_canonical_error())
        })?;
        Ok(table
            .into_iter()
            .map(|(topic, config)| (topic.to_string(), topic_summary(&config)))
            .collect())
    })
    .await
}

fn topic_summary(config: &TopicConfig) -> TopicConfigSummary {
    TopicConfigSummary {
        read_queue_nums: config.read_queue_nums,
        write_queue_nums: config.write_queue_nums,
        perm: config.perm,
        message_type: config.get_topic_message_type().to_string(),
        order: config.order,
    }
}

pub(super) async fn groups(
    client: &DefaultMQAdminExt,
    masters: &BTreeMap<String, String>,
) -> AdminResult<AdminQueryResult<GroupConfigTables>> {
    pinned::collect(client, masters, |client, name, endpoint| async move {
        let table = client.subscription_group_table_at(&endpoint).await.map_err(|error| {
            source_failure_from_error(
                AdminQuerySource::ConsumerGroupConfig,
                &name,
                &error.into_canonical_error(),
            )
        })?;
        group_table(&name, table)
    })
    .await
}

fn group_table(
    broker: &str,
    table: HashMap<CheetahString, SubscriptionGroupConfig>,
) -> Result<BTreeMap<String, GroupConfigSummary>, AdminSourceFailure> {
    // The caller uses this table to prove absence. Discard the entire source
    // if a map key and the configuration it names disagree.
    table
        .into_iter()
        .map(|(group, config)| {
            if group.is_empty() || &group != config.group_name() {
                return Err(AdminSourceFailure::new(
                    AdminQuerySource::ConsumerGroupConfig,
                    AdminQueryFailureCode::InvalidResponse,
                    false,
                    broker,
                ));
            }
            Ok((group.to_string(), group_summary(&config)))
        })
        .collect()
}

fn group_summary(config: &SubscriptionGroupConfig) -> GroupConfigSummary {
    GroupConfigSummary {
        retry_max_times: config.retry_max_times(),
        retry_queue_nums: config.retry_queue_nums(),
        consume_timeout_minutes: config.consume_timeout_minute(),
        consume_enabled: config.consume_enable(),
        consume_from_min_enable: config.consume_from_min_enable(),
        consume_broadcast_enable: config.consume_broadcast_enable(),
        consume_message_orderly: config.consume_message_orderly(),
        broker_id: config.broker_id(),
        which_broker_when_consume_slowly: config.which_broker_when_consume_slowly(),
        notify_consumer_ids_changed_enable: config.notify_consumer_ids_changed_enable(),
        group_sys_flag: config.group_sys_flag(),
        topics: config.subscription_data_set().map(|subscriptions| {
            subscriptions
                .iter()
                .map(|subscription| subscription.topic().to_owned())
                .collect()
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rocketmq_protocol::protocol::subscription::simple_subscription_data::SimpleSubscriptionData;

    #[test]
    fn the_complete_table_supplies_group_settings_without_a_single_group_read() {
        let mut config = SubscriptionGroupConfig::new("group-a".into());
        config.set_retry_max_times(-1);
        config.set_retry_queue_nums(2);
        config.set_consume_timeout_minute(22);
        config.set_consume_enable(false);
        config.set_consume_from_min_enable(false);
        config.set_consume_broadcast_enable(false);
        config.set_consume_message_orderly(true);
        config.set_broker_id(3);
        config.set_which_broker_when_consume_slowly(4);
        config.set_notify_consumer_ids_changed_enable(false);
        config.set_group_sys_flag(5);
        let table = group_table("broker-a", [("group-a".into(), config)].into()).unwrap();
        assert_eq!(
            table["group-a"],
            GroupConfigSummary {
                retry_max_times: -1,
                retry_queue_nums: 2,
                consume_timeout_minutes: 22,
                consume_enabled: false,
                consume_from_min_enable: false,
                consume_broadcast_enable: false,
                consume_message_orderly: true,
                broker_id: 3,
                which_broker_when_consume_slowly: 4,
                notify_consumer_ids_changed_enable: false,
                group_sys_flag: 5,
                topics: None,
            }
        );
    }

    #[test]
    fn a_mismatched_group_invalidates_only_its_broker_table() {
        let table = [
            ("group-a".into(), SubscriptionGroupConfig::new("group-a".into())),
            ("group-b".into(), SubscriptionGroupConfig::new("group-c".into())),
        ];
        let failure = group_table("broker-b", table.into()).unwrap_err();
        assert_eq!(failure.code(), AdminQueryFailureCode::InvalidResponse);
        assert_eq!(failure.source(), AdminQuerySource::ConsumerGroupConfig);
        assert_eq!(failure.logical_target(), "broker-b");
        assert!(group_table("broker-a", HashMap::new()).unwrap().is_empty());
    }

    #[test]
    fn a_missing_subscription_list_remains_distinct_from_a_confirmed_empty_set() {
        let mut config = SubscriptionGroupConfig::new("group-a".into());
        assert_eq!(group_summary(&config).topics, None);
        config.set_subscription_data_set(Some(Default::default()));
        assert_eq!(group_summary(&config).topics, Some(Default::default()));
        config.set_subscription_data_set(Some(
            [
                SimpleSubscriptionData::new("Orders".into(), "TAG".into(), "private-tag".into(), 1),
                SimpleSubscriptionData::new("Orders".into(), "SQL92".into(), "private-expression".into(), 2),
            ]
            .into(),
        ));
        let summary = group_summary(&config);
        assert_eq!(summary.topics, Some(["Orders".to_owned()].into()));
        assert!(!serde_json::to_string(&summary).unwrap().contains("private"));
    }

    #[test]
    fn topic_table_preserves_both_queue_counts_and_only_the_message_type_attribute() {
        let mut config = TopicConfig::with_perm("Orders", 2, 3, 6);
        config.attributes.insert("message.type".into(), "FIFO".into());
        config.attributes.insert("extra".into(), "private".into());
        let summary = topic_summary(&config);
        assert_eq!(summary.read_queue_nums, 2);
        assert_eq!(summary.write_queue_nums, 3);
        assert_eq!(summary.perm, 6);
        assert_eq!(summary.message_type, "FIFO");
        assert!(!serde_json::to_string(&summary).unwrap().contains("private"));
    }
}
