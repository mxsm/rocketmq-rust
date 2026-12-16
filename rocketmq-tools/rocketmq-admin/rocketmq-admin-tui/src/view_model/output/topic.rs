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

use rocketmq_admin_core::client_adapter::services::topic::{
    AllocatedMqQueryResult, TopicClusterList, TopicListItem, TopicListResult, TopicRouteData, TopicStatsTable,
};

use super::assert_text;
use crate::commands::CommandOutput;

#[test]
fn topic_list_keeps_the_same_rows_for_counts_and_display() {
    let output = CommandOutput::TopicList(TopicListResult {
        topics: vec![TopicListItem {
            topic: "Orders".into(),
            cluster: Some("East".into()),
            consumer_group: None,
        }],
    });
    let CommandOutput::TopicList(list) = &output else {
        panic!("expected topic rows");
    };
    assert_eq!(list.topics.len(), 1);
    assert_eq!(list.topics.iter().filter(|row| row.consumer_group.is_some()).count(), 0);

    assert_text(
        output,
        r#"TopicListResult {
    topics: [
        TopicListItem {
            topic: "Orders",
            cluster: Some(
                "East",
            ),
            consumer_group: None,
        },
    ],
}"#,
    );
}

#[test]
fn topic_route_distinguishes_a_missing_route_from_an_empty_route() {
    assert_text(CommandOutput::TopicRoute(None), "None");
    let route = Some(TopicRouteData::default());
    let previous = format!("{route:#?}");
    assert_text(CommandOutput::TopicRoute(route), &previous);
}

#[test]
fn topic_cluster_and_status_preserve_their_text_views() {
    let clusters = TopicClusterList {
        clusters: ["East".into()].into_iter().collect(),
    };
    let previous = format!("{clusters:#?}");
    assert_text(CommandOutput::TopicClusters(clusters), &previous);

    let mut stats = TopicStatsTable::new();
    stats.set_topic_put_tps(1.5);
    assert_text(
        CommandOutput::TopicStatus(stats),
        "TopicStatsTable {\n    topic_put_tps: 1.5,\n    offset_table: {},\n}",
    );
}

#[test]
fn allocation_keeps_queue_counts_without_parsing_the_display() {
    let allocation = AllocatedMqQueryResult {
        topic: "Orders".into(),
        requested_ips: vec!["127.0.0.1".into()],
        route_found: true,
        total_queues: 8,
        broker_names: vec!["broker-a".into()],
    };
    let previous = format!("{allocation:#?}");
    let output = CommandOutput::AllocatedMq(allocation);
    let CommandOutput::AllocatedMq(result) = &output else {
        panic!("expected allocation");
    };
    assert_eq!(
        (result.route_found, result.total_queues, result.broker_names.len()),
        (true, 8, 1)
    );
    assert_text(output, &previous);
}
