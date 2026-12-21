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

//! Adapt the MCP source rows and observation clock to the shared lag evidence.

use rocketmq_admin_core::core::consumer_observation as admin;
#[cfg(test)]
pub(crate) use rocketmq_admin_core::core::diagnosis::LISTED_BROKER_LIMIT;
pub(crate) use rocketmq_admin_core::core::diagnosis::{
    duration_text, elapsed_millis, ConsumerGroupState, TopicActivity, TopicConfigSummary,
};
use rocketmq_admin_core::core::topic_observation as topic;

use crate::model::contract::millis_from_observed_at;
use crate::model::contract::observed_at;
use crate::tools::config_tools::GetTopicConfigOutput;
use crate::tools::config_tools::TopicConfigDifferenceField;
use crate::tools::consumer_tools as tool;
use crate::tools::topic_tools::TopicStatsQueueRow;

/// Prefix of the Topic that holds the messages a Consumer Group failed to consume.
pub(crate) const RETRY_TOPIC_PREFIX: &str = "%RETRY%";

/// Prefix of the Topic that holds the messages a Consumer Group gave up on.
pub(crate) const DEAD_LETTER_TOPIC_PREFIX: &str = "%DLQ%";

pub(crate) trait ConsumerGroupStateExt {
    fn from_details(details: tool::GetConsumerGroupDetailsOutput, sources_complete: bool) -> Self;
}

impl ConsumerGroupStateExt for ConsumerGroupState {
    fn from_details(details: tool::GetConsumerGroupDetailsOutput, sources_complete: bool) -> Self {
        let observation = admin::QueryConsumerGroupDetailsResult {
            consumer_group: details.consumer_group,
            total_connection_count: details.total_connection_count,
            brokers: details.brokers.into_iter().map(group_broker).collect(),
        };
        Self::from_observation(details.cluster, details.generated_at, observation, sources_complete)
    }
}

fn group_broker(row: tool::ConsumerGroupDetailsBrokerRow) -> admin::ConsumerGroupDetailsBrokerRow {
    admin::ConsumerGroupDetailsBrokerRow {
        broker_name: row.broker_name,
        config_state: match row.config_state {
            tool::ConsumerGroupConfigPresence::Present => admin::ConsumerGroupConfigState::Present,
            tool::ConsumerGroupConfigPresence::Absent => admin::ConsumerGroupConfigState::Absent,
        },
        config_version: row.config_version,
        consume_enable: row.consume_enable,
        consume_from_min_enable: row.consume_from_min_enable,
        consume_broadcast_enable: row.consume_broadcast_enable,
        consume_message_orderly: row.consume_message_orderly,
        retry_queue_nums: row.retry_queue_nums,
        retry_max_times: row.retry_max_times,
        notify_consumer_ids_changed_enable: row.notify_consumer_ids_changed_enable,
        consume_timeout_minutes: row.consume_timeout_minutes,
        connection_state: row.connection_state.map(|state| match state {
            tool::ConsumerConnectionState::Online => admin::ConsumerConnectionState::Online,
            tool::ConsumerConnectionState::Offline => admin::ConsumerConnectionState::Offline,
        }),
        connection_count: row.connection_count,
        consume_type: row.consume_type.map(|kind| match kind {
            tool::ConsumerConsumeType::Pull => admin::ConsumerConsumeType::Pull,
            tool::ConsumerConsumeType::Push => admin::ConsumerConsumeType::Push,
            tool::ConsumerConsumeType::Pop => admin::ConsumerConsumeType::Pop,
            tool::ConsumerConsumeType::Unknown => admin::ConsumerConsumeType::Unknown,
        }),
        message_model: row.message_model.map(|model| match model {
            tool::ConsumerMessageModel::Broadcasting => admin::ConsumerMessageModel::Broadcasting,
            tool::ConsumerMessageModel::Clustering => admin::ConsumerMessageModel::Clustering,
            tool::ConsumerMessageModel::Unknown => admin::ConsumerMessageModel::Unknown,
        }),
        consume_from_where: row.consume_from_where.map(|value| match value {
            tool::ConsumerConsumeFromWhere::LastOffset => admin::ConsumerConsumeFromWhere::LastOffset,
            tool::ConsumerConsumeFromWhere::LastOffsetAndMinFirst => {
                admin::ConsumerConsumeFromWhere::LastOffsetAndMinFirst
            }
            tool::ConsumerConsumeFromWhere::MinOffset => admin::ConsumerConsumeFromWhere::MinOffset,
            tool::ConsumerConsumeFromWhere::MaxOffset => admin::ConsumerConsumeFromWhere::MaxOffset,
            tool::ConsumerConsumeFromWhere::FirstOffset => admin::ConsumerConsumeFromWhere::FirstOffset,
            tool::ConsumerConsumeFromWhere::Timestamp => admin::ConsumerConsumeFromWhere::Timestamp,
            tool::ConsumerConsumeFromWhere::Unknown => admin::ConsumerConsumeFromWhere::Unknown,
        }),
    }
}

pub(crate) trait TopicConfigSummaryExt {
    fn from_config(config: GetTopicConfigOutput) -> Self;
}

impl TopicConfigSummaryExt for TopicConfigSummary {
    fn from_config(config: GetTopicConfigOutput) -> Self {
        let observation = topic::QueryTopicConfigResult {
            topic: config.topic,
            brokers: config
                .brokers
                .into_iter()
                .map(|row| topic::TopicConfigObservationRow {
                    broker_name: row.broker_name,
                    version: row.version,
                    read_queue_nums: row.read_queue_nums,
                    write_queue_nums: row.write_queue_nums,
                    perm: row.perm,
                    order: row.order,
                    message_type: row.message_type,
                })
                .collect(),
            inconsistent_fields: config
                .inconsistent_fields
                .into_iter()
                .map(|field| match field {
                    TopicConfigDifferenceField::ReadQueueNums => topic::TopicConfigDifferenceField::ReadQueueNums,
                    TopicConfigDifferenceField::WriteQueueNums => topic::TopicConfigDifferenceField::WriteQueueNums,
                    TopicConfigDifferenceField::Perm => topic::TopicConfigDifferenceField::Perm,
                    TopicConfigDifferenceField::Order => topic::TopicConfigDifferenceField::Order,
                    TopicConfigDifferenceField::MessageType => topic::TopicConfigDifferenceField::MessageType,
                })
                .collect(),
        };
        Self::from_observation(config.cluster, config.generated_at, observation)
    }
}

pub(crate) trait TopicActivityExt {
    fn absent(cluster: &str, topic: String) -> Self;
    fn from_stats(
        cluster: &str,
        topic: String,
        queue_count: usize,
        message_count: u64,
        queues: &[TopicStatsQueueRow],
        now_millis: i64,
    ) -> Self;
}

impl TopicActivityExt for TopicActivity {
    /// The summary of a Topic that a completed lookup did not find.
    fn absent(cluster: &str, topic: String) -> Self {
        Self {
            cluster: cluster.to_string(),
            topic,
            exists: false,
            queue_count: 0,
            message_count: 0,
            last_message_at: None,
            last_message_age_ms: None,
            generated_at: observed_at(),
        }
    }

    /// Summarizes the statistics of an existing Topic. `queues` are the rows the source returned;
    /// the counts cover every queue, including rows beyond the source's row limit.
    fn from_stats(
        cluster: &str,
        topic: String,
        queue_count: usize,
        message_count: u64,
        queues: &[TopicStatsQueueRow],
        now_millis: i64,
    ) -> Self {
        // A queue that never held a message reports the Unix epoch, which is not a store time.
        let newest = queues
            .iter()
            .filter_map(|queue| {
                let stored_at = queue.last_update_at.as_deref()?;
                let millis = millis_from_observed_at(stored_at).filter(|millis| *millis > 0)?;
                Some((millis, stored_at))
            })
            .max_by_key(|(millis, _)| *millis);
        Self {
            cluster: cluster.to_string(),
            topic,
            exists: true,
            queue_count,
            message_count,
            last_message_at: newest.map(|(_, stored_at)| stored_at.to_string()),
            last_message_age_ms: newest.map(|(millis, _)| elapsed_millis(millis, now_millis)),
            generated_at: observed_at(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tools::config_tools::TopicConfigObservationRow;
    use crate::tools::consumer_tools::{
        ConsumerConnectionState, ConsumerConsumeType, ConsumerGroupConfigPresence, ConsumerGroupDetailsBrokerRow,
        GetConsumerGroupDetailsOutput,
    };

    fn group_row(broker_name: &str, state: Option<ConsumerConnectionState>) -> ConsumerGroupDetailsBrokerRow {
        ConsumerGroupDetailsBrokerRow {
            broker_name: broker_name.to_string(),
            config_state: ConsumerGroupConfigPresence::Present,
            config_version: Some(1),
            consume_enable: Some(true),
            consume_from_min_enable: Some(true),
            consume_broadcast_enable: Some(false),
            consume_message_orderly: Some(false),
            retry_queue_nums: Some(1),
            retry_max_times: Some(16),
            notify_consumer_ids_changed_enable: Some(true),
            consume_timeout_minutes: Some(15),
            connection_count: u64::from(state == Some(ConsumerConnectionState::Online)),
            consume_type: (state == Some(ConsumerConnectionState::Online)).then_some(ConsumerConsumeType::Push),
            message_model: None,
            consume_from_where: None,
            connection_state: state,
        }
    }

    fn details(rows: Vec<ConsumerGroupDetailsBrokerRow>) -> GetConsumerGroupDetailsOutput {
        GetConsumerGroupDetailsOutput {
            cluster: "local-dev".to_string(),
            consumer_group: "order-service".to_string(),
            total_connection_count: rows.iter().map(|row| row.connection_count).sum(),
            brokers: rows,
            generated_at: "2026-10-10T00:00:00.000Z".to_string(),
        }
    }

    #[test]
    fn group_state_counts_only_brokers_that_hold_the_configuration() {
        let mut absent = group_row("broker-c", None);
        absent.config_state = ConsumerGroupConfigPresence::Absent;
        let mut disabled = group_row("broker-b", Some(ConsumerConnectionState::Offline));
        disabled.consume_enable = Some(false);
        let state = ConsumerGroupState::from_details(
            details(vec![
                group_row("broker-a", Some(ConsumerConnectionState::Online)),
                disabled,
                absent,
            ]),
            true,
        );

        assert_eq!(state.configured_broker_count, 2);
        assert_eq!(state.online_broker_count, 1);
        assert_eq!(state.online_consumer_count, 1);
        assert_eq!(state.offline_brokers, ["broker-b"]);
        assert_eq!(state.consume_disabled_brokers, ["broker-b"]);
        assert!(state.connections_complete);
        assert!(!state.no_consumer_online());
        assert!(state.is_offline_on("broker-b"));
        assert!(!state.is_offline_on("broker-a"));
        assert!(!state.consumption_disabled_everywhere());
        assert_eq!(state.consume_types, [admin::ConsumerConsumeType::Push]);
    }

    #[test]
    fn group_state_does_not_claim_offline_without_a_complete_connection_view() {
        let offline = || group_row("broker-a", Some(ConsumerConnectionState::Offline));

        assert!(ConsumerGroupState::from_details(details(vec![offline()]), true).no_consumer_online());
        // A Broker that did not answer has no row, and one whose connection lookup failed has no state.
        assert!(!ConsumerGroupState::from_details(details(vec![offline()]), false).no_consumer_online());
        assert!(
            !ConsumerGroupState::from_details(details(vec![offline(), group_row("broker-b", None)]), true)
                .no_consumer_online()
        );
        assert!(!ConsumerGroupState::from_details(details(Vec::new()), true).no_consumer_online());
    }

    #[test]
    fn group_state_lists_a_bounded_number_of_brokers_and_counts_all_of_them() {
        let state = ConsumerGroupState::from_details(
            details(
                (0..25)
                    .map(|index| {
                        let mut row = group_row(&format!("broker-{index:02}"), Some(ConsumerConnectionState::Offline));
                        row.consume_enable = Some(false);
                        row
                    })
                    .collect(),
            ),
            true,
        );

        assert_eq!(state.consume_disabled_brokers.len(), LISTED_BROKER_LIMIT);
        assert_eq!(state.disabled_brokers().len(), 25);
        assert!(state.disabled_brokers().contains("broker-24"));
        assert!(state.consumption_disabled_everywhere());
        assert_eq!(state.offline_broker_count, 25);
        assert_eq!(state.offline_brokers.len(), LISTED_BROKER_LIMIT);
        assert_eq!(state.offline_brokers[0], "broker-00");
        assert!(state.is_offline_on("broker-24"), "the rules see Brokers the list omits");
    }

    #[test]
    fn topic_config_summary_separates_readable_from_read_denied_brokers() {
        let row = |broker_name: &str, perm: u32| TopicConfigObservationRow {
            broker_name: broker_name.to_string(),
            version: 1,
            read_queue_nums: 4,
            write_queue_nums: 4,
            perm,
            order: false,
            message_type: "NORMAL".to_string(),
        };
        let summary = TopicConfigSummary::from_config(GetTopicConfigOutput {
            cluster: "local-dev".to_string(),
            topic: "orders".to_string(),
            brokers: vec![row("broker-a", 6), row("broker-b", 2), row("broker-c", 4)],
            inconsistent_fields: vec![TopicConfigDifferenceField::Perm],
            generated_at: "2026-10-10T00:00:00.000Z".to_string(),
        });

        assert_eq!(summary.broker_count, 3);
        assert_eq!(summary.read_denied_brokers, ["broker-b"]);
        assert!(summary.denies_read_on("broker-b"));
        assert!(summary.allows_read_on("broker-a"));
        assert!(summary.allows_read_on("broker-c"), "a read-only Topic is readable");
        assert!(!summary.allows_read_on("broker-z") && !summary.denies_read_on("broker-z"));
    }

    #[test]
    fn system_topic_activity_reports_when_the_topic_last_grew() {
        let queue = |queue_id: i32, last_update_at: Option<&str>| TopicStatsQueueRow {
            broker_name: "broker-a".to_string(),
            queue_id,
            min_offset: 0,
            max_offset: 3,
            message_count: 3,
            last_update_at: last_update_at.map(str::to_string),
        };
        let now = millis_from_observed_at("2026-10-10T00:10:00.000Z").unwrap();
        let activity = TopicActivity::from_stats(
            "local-dev",
            "%RETRY%order-service".to_string(),
            3,
            9,
            &[
                queue(0, Some("2026-10-10T00:01:00.000Z")),
                queue(1, Some("2026-10-10T00:08:00.000Z")),
                queue(2, Some("1970-01-01T00:00:00.000Z")),
            ],
            now,
        );

        assert!(activity.exists);
        assert_eq!(activity.message_count, 9);
        assert_eq!(activity.last_message_at.as_deref(), Some("2026-10-10T00:08:00.000Z"));
        assert_eq!(activity.last_message_age_ms, Some(120_000));
        assert!(activity.grew_within(120_000));
        assert!(!activity.grew_within(119_999));

        let absent = TopicActivity::absent("local-dev", "%DLQ%order-service".to_string());
        assert!(!absent.exists);
        assert!(!absent.grew_within(u64::MAX));
    }
}
