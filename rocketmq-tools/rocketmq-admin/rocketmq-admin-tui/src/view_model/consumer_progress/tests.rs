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

use rocketmq_admin_core::client_adapter::services::consumer::ConsumerProgressResult;
use rocketmq_admin_core::client_adapter::services::consumer::ConsumerProgressRow;
use rocketmq_admin_core::client_adapter::services::consumer::GroupConsumeInfo;
use rocketmq_protocol::protocol::heartbeat::consume_type::ConsumeType;
use rocketmq_protocol::protocol::heartbeat::message_model::MessageModel;

use super::*;
use crate::result_view::ResultTone;
use crate::state::AppState;
use crate::state::CommandExecutionState;
use crate::view_model::CommandResultViewModel;

fn table(group: Option<&str>, result: &ConsumerProgressResult) -> TableViewModel {
    let model = CommandResultViewModel::consumer_progress("Progress", group.map(str::to_owned), result);
    let CommandResultViewModel::Table(table) = model else {
        panic!("expected progress table");
    };
    table
}

fn group(show_client_ip: bool) -> ConsumerProgressResult {
    let first = ConsumerProgressRow {
        topic: "订单".into(),
        broker_name: "broker-a".into(),
        queue_id: 4,
        broker_offset: i64::MAX,
        consumer_offset: i64::MIN,
        client_ip: Some("192.0.2.1".into()),
        diff: -5,
        inflight: i64::MIN,
        last_timestamp: i64::MAX,
    };
    let second = ConsumerProgressRow {
        topic: "Refund".into(),
        diff: i64::MAX,
        client_ip: None,
        ..first.clone()
    };
    ConsumerProgressResult::Group(ConsumerGroupProgressResult {
        rows: vec![first, second],
        consume_tps: 0.0,
        diff_total: 0,
        inflight_total: 0,
        show_client_ip,
    })
}

#[test]
fn signed_queue_values_and_details_survive_the_optional_ip_column() {
    for show_ip in [true, false] {
        let table = table(Some("Orders"), &group(show_ip));
        let mut headers = vec![
            "Topic",
            "Broker",
            "Queue ID",
            "Broker Offset",
            "Consumer Offset",
            "Diff",
            "Inflight",
            "Last Timestamp",
        ];
        let mut first = vec![
            "订单",
            "broker-a",
            "4",
            "9223372036854775807",
            "-9223372036854775808",
            "-5",
            "-9223372036854775808",
            "9223372036854775807",
        ];
        if show_ip {
            headers.insert(5, "Client IP");
            first.insert(5, "192.0.2.1");
            assert_eq!(table.rows[1][5], "");
        }
        assert_eq!(table.headers, headers);
        assert_eq!(table.rows[0], first);
        let Some(crate::view_model::TableMetrics::Queues(metrics)) = table.metrics else {
            panic!("expected queue metrics");
        };
        assert_eq!(metrics.rows.len(), 2);
        let row = &metrics.rows[0];
        assert_eq!(row.topic, "订单");
        assert_eq!(row.client_ip.as_deref(), show_ip.then_some("192.0.2.1"));
        assert_eq!(
            (row.broker_offset, row.consumer_offset),
            (Some(i64::MAX), Some(i64::MIN))
        );
        assert_eq!(
            (row.diff, row.inflight, row.last_timestamp),
            (Some(-5), Some(i64::MIN), i64::MAX)
        );
        let other = &metrics.rows[1];
        assert_eq!(other.topic, "Refund");
        assert_eq!(other.diff, Some(i64::MAX));
        assert_eq!(other.client_ip, None);
        assert_eq!(table.rows[1][5 + usize::from(show_ip)], i64::MAX.to_string());
    }
}

#[test]
fn summary_and_unidentified_groups_keep_only_the_original_table() {
    let groups = ConsumerProgressResult::All(vec![GroupConsumeInfo {
        group: "Orders".into(),
        version: 5,
        count: 2,
        consume_type: ConsumeType::ConsumePassively,
        message_model: MessageModel::Clustering,
        consume_tps: 7.5,
        diff_total: -1,
    }]);
    let summary = table(None, &groups);
    assert_eq!(
        summary.headers,
        [
            "Group",
            "Version",
            "Count",
            "Consume Type",
            "Message Model",
            "Consume TPS",
            "Diff Total"
        ]
    );
    assert_eq!(
        summary.rows[0],
        ["Orders", "5", "2", "ConsumePassively", "Clustering", "7.5", "-1"]
    );
    assert!(summary.metrics.is_none());
    for missing in [None, Some("  ")] {
        let raw = table(missing, &group(false));
        assert_eq!(raw.rows.len(), 2);
        assert!(raw.metrics.is_none());
    }
}

#[test]
fn empty_progress_preserves_the_headers_without_inventing_queues() {
    let mut result = group(false);
    let ConsumerProgressResult::Group(data) = &mut result else {
        panic!("expected group data");
    };
    data.rows.clear();
    let table = table(Some("Orders"), &result);
    assert_eq!(table.headers.len(), 8);
    assert!(table.rows.is_empty());
    assert!(matches!(table.metrics, Some(crate::view_model::TableMetrics::Queues(data)) if data.rows.is_empty()));
}

#[test]
fn inconsistent_queue_rows_fall_back_to_the_complete_original_grid() {
    let mut state = AppState::new(None);
    state.execution = CommandExecutionState::Running {
        execution_id: 2,
        command_id: "consumer.progress".into(),
    };
    for indices in [&[0][..], &[0, 1, 2], &[1, 0], &[0, 0]] {
        let mut table = table(Some("Orders"), &group(false));
        let Some(crate::view_model::TableMetrics::Queues(data)) = &mut table.metrics else {
            panic!("expected queue metrics");
        };
        let rows = &mut data.rows;
        rows.resize(indices.len(), rows[0].clone());
        for (row, index) in rows.iter_mut().zip(indices) {
            row.row_index = *index;
        }
        state.set_result(CommandResultViewModel::Table(table), ResultTone::Normal);
        let grid = state.result().unwrap().grid().unwrap();
        assert!(grid.chart.is_none(), "{indices:?}");
        assert_eq!(grid.row_count(), 2);
        assert_eq!(grid.cell(0, 0), "订单");
        assert_eq!(grid.cell(1, 0), "Refund");
    }
}

#[test]
fn only_the_running_consumer_progress_execution_can_attach_metrics() {
    let mut state = AppState::new(None);
    for execution in [
        CommandExecutionState::Idle,
        CommandExecutionState::Running {
            execution_id: 1,
            command_id: "cluster.list".into(),
        },
        CommandExecutionState::Succeeded {
            execution_id: 2,
            command_id: "consumer.progress".into(),
        },
    ] {
        state.execution = execution;
        let result = CommandResultViewModel::Table(table(Some("Orders"), &group(false)));
        state.set_result(result, ResultTone::Normal);
        let grid = state.result().unwrap().grid().unwrap();
        assert!(grid.chart.is_none());
        assert_eq!(grid.row_count(), 2);
    }
}
