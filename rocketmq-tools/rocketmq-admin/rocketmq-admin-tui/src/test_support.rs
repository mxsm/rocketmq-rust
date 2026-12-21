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

//! Shared terminal assertions and deterministic admin responses for UI tests.

use ratatui::buffer::Buffer;
use rocketmq_admin_core::client_adapter::services::cluster::ClusterBaseInfoRow;
use rocketmq_admin_core::client_adapter::services::cluster::ClusterListMode;
use rocketmq_admin_core::client_adapter::services::cluster::ClusterListQueryResult;
use rocketmq_admin_core::client_adapter::services::cluster::ClusterMoreStatsRow;
use rocketmq_admin_core::client_adapter::services::consumer::ConsumerGroupProgressResult;
use rocketmq_admin_core::client_adapter::services::consumer::ConsumerProgressResult;
use rocketmq_admin_core::client_adapter::services::consumer::ConsumerProgressRow;
use rocketmq_admin_core::client_adapter::services::consumer::GroupConsumeInfo;
use rocketmq_admin_core::client_adapter::services::consumer::MonitoringEvent;
use rocketmq_admin_core::client_adapter::services::consumer::MonitoringResult;

use crate::view_model::CommandResultViewModel;

fn symbols(buffer: &Buffer, y: u16) -> Vec<&str> {
    (0..buffer.area.width).map(|x| buffer[(x, y)].symbol()).collect()
}

pub(crate) fn screen(buffer: &Buffer) -> String {
    (0..buffer.area.height)
        .map(|y| symbols(buffer, y).concat())
        .collect::<Vec<_>>()
        .join("\n")
}

/// Returns the cell at which `needle` starts.
pub(crate) fn find(buffer: &Buffer, needle: &str) -> Option<(u16, u16)> {
    (0..buffer.area.height).find_map(|y| {
        let row = symbols(buffer, y);
        (0..row.len())
            .find(|x| row[*x..].concat().starts_with(needle))
            .map(|x| (x as u16, y))
    })
}

/// Queue IDs repeat on every broker. Only broker-b's queue 4 has a large gap.
pub(crate) fn consumer_progress() -> ConsumerProgressResult {
    let mut rows = Vec::new();
    for broker in ["broker-a", "broker-b", "broker-c"] {
        for queue_id in 0..16 {
            let peak = broker == "broker-b" && queue_id == 4;
            let diff = if peak { 864 } else { i64::from(queue_id) };
            rows.push(ConsumerProgressRow {
                topic: "OrderCreated".into(),
                broker_name: broker.into(),
                queue_id,
                broker_offset: 121_000 + diff,
                consumer_offset: 121_000,
                client_ip: None,
                diff,
                inflight: if peak { 16 } else { 0 },
                last_timestamp: 1_700_000_000_000,
            });
        }
    }
    ConsumerProgressResult::Group(ConsumerGroupProgressResult {
        diff_total: rows.iter().map(|row| row.diff).sum(),
        inflight_total: rows.iter().map(|row| row.inflight).sum(),
        rows,
        consume_tps: 12.5,
        show_client_ip: false,
    })
}

pub(crate) fn cluster_list() -> ClusterListQueryResult {
    let base_rows = [
        ("broker-a", 0, "192.0.2.10:10911", "8240.00", "7920.00"),
        (
            "broker-b",
            0,
            "192.0.2.20:10911",
            "14860.00(0,0ms)",
            "13120.00(0,0ms|0,0ms)",
        ),
        ("broker-b", 1, "192.0.2.21:10911", "0.00", "1920.00"),
    ]
    .into_iter()
    .map(|(name, broker_id, address, input, output)| ClusterBaseInfoRow {
        cluster_name: "DefaultCluster".into(),
        broker_name: name.into(),
        broker_id,
        broker_addr: address.into(),
        version: "5.0.0".into(),
        in_tps: input.into(),
        out_tps: output.into(),
        timer_progress: String::new(),
        page_cache_lock_time_millis: String::new(),
        hour: String::new(),
        space: String::new(),
        broker_active: true,
    })
    .collect();
    ClusterListQueryResult {
        mode: ClusterListMode::Base,
        base_rows,
        more_stats_rows: Vec::new(),
    }
}

pub(crate) fn monitoring_options() -> crate::monitoring::MonitorOptions {
    crate::monitoring::MonitorOptions {
        rounds: 2,
        interval_millis: 5000,
        max_events: 128,
        lag: true,
        running_info: true,
    }
}

pub(crate) fn monitoring() -> MonitoringResult {
    let mut events = Vec::new();
    for (round, total) in [(1, 1344), (2, 1248)] {
        events.push(MonitoringEvent::BeginRound {
            round,
            timestamp_millis: 1_700_000_000_000 + u64::from(round) * 5_000,
        });
        events.push(MonitoringEvent::UndoneMsgs {
            round,
            consumer_group: "order-service".into(),
            topic: "OrderCreated".into(),
            undone_msgs_total: total,
            undone_msgs_single_mq: 144,
            undone_msgs_delay_time_millis: None,
        });
        events.push(MonitoringEvent::EndRound {
            round,
            elapsed_millis: 12,
            groups_scanned: round as usize,
            events_emitted: 2,
        });
    }
    MonitoringResult {
        events,
        rounds_completed: 2,
        groups_scanned: 2,
        error_count: 0,
        truncated: false,
    }
}

/// Each replay identifies a raw row by a unique, visible cell as well as its
/// original index. A trend selection and a monitoring event have separate cursors.
pub(crate) struct PulseCase {
    pub(crate) command: &'static str,
    pub(crate) result: CommandResultViewModel,
    pub(crate) chart: Option<&'static str>,
    pub(crate) row: usize,
    pub(crate) cell: &'static str,
}

pub(crate) fn pulse_cases() -> [PulseCase; 6] {
    let mut queues = consumer_progress();
    let ConsumerProgressResult::Group(group) = &mut queues else {
        panic!("expected per-queue progress")
    };
    for row in &mut group.rows {
        row.topic = "订单OrderCreated".repeat(12).into();
    }
    group.rows[1].diff = i64::MIN;
    group.diff_total = group.rows.iter().map(|row| row.diff).sum();
    let summary = ConsumerProgressResult::All(
        [("Audit", -1), ("Orders", i64::MAX)]
            .into_iter()
            .map(|(group, diff_total)| GroupConsumeInfo {
                group: group.into(),
                version: 5,
                count: 2,
                consume_type: Default::default(),
                message_model: Default::default(),
                consume_tps: 7.5,
                diff_total,
            })
            .collect(),
    );
    let mut brokers = cluster_list();
    brokers.base_rows[0].in_tps.clear();
    let daily = ClusterListQueryResult {
        mode: ClusterListMode::MoreStats,
        base_rows: Vec::new(),
        more_stats_rows: ["broker-a", "broker-b"]
            .into_iter()
            .map(|name| ClusterMoreStatsRow {
                cluster_name: "Orders".into(),
                broker_name: name.into(),
                in_total_yesterday: 1,
                out_total_yesterday: 0,
                in_total_today: 3,
                out_total_today: 4,
            })
            .collect(),
    };
    let monitor = |rounds| {
        let mut sample = monitoring();
        sample.rounds_completed = rounds;
        sample.groups_scanned = rounds as usize;
        sample.events.truncate(rounds as usize * 3);
        let options = crate::monitoring::MonitorOptions {
            rounds,
            ..monitoring_options()
        };
        PulseCase {
            command: crate::monitoring::COMMAND,
            result: CommandResultViewModel::consumer_monitoring("Start Monitoring", &sample, options),
            chart: Some("Lag history"),
            row: sample.events.len() - 2,
            cell: if rounds == 1 { "total=1344" } else { "total=1248" },
        }
    };
    [
        PulseCase {
            command: "consumer.progress",
            result: CommandResultViewModel::consumer_progress("Consumer Progress", Some("Orders".into()), &queues),
            chart: Some("Queue lag"),
            row: 20,
            cell: "121864",
        },
        PulseCase {
            command: "consumer.progress",
            result: CommandResultViewModel::consumer_progress("Consumer Progress", None, &summary),
            chart: None,
            row: 1,
            cell: "Orders",
        },
        PulseCase {
            command: "cluster.list",
            result: CommandResultViewModel::cluster_list("Cluster List", &brokers),
            chart: Some("Broker map"),
            row: 2,
            cell: "192.0.2.21:10911",
        },
        PulseCase {
            command: "cluster.list",
            result: CommandResultViewModel::cluster_list("Cluster List", &daily),
            chart: None,
            row: 1,
            cell: "broker-b",
        },
        monitor(1),
        monitor(2),
    ]
}

/// One in-scope agent proposal for every Dangerous catalog command. `$B`
/// stands for a master pinned by the test context, `$C` for its cluster.
#[cfg(feature = "agent-control")]
pub(crate) const DANGEROUS_PROPOSALS: &[(&str, &[(&str, &str)])] = &[
    ("topic.delete", &[("topic", "Orders"), ("cluster_name", "$C")]),
    ("namesrv.kv.delete", &[("namespace", "Staging"), ("key", "order")]),
    ("namesrv.write_perm.wipe", &[("broker_name", "$B")]),
    ("auth.user.delete", &[("username", "worker"), ("cluster_name", "$C")]),
    ("auth.acl.delete", &[("subject", "User:worker"), ("cluster_name", "$C")]),
    ("broker.clean_expired_cq", &[("cluster_name", "$C")]),
    ("broker.delete_expired_commit_log", &[("cluster_name", "$C")]),
    ("broker.clean_unused_topic", &[("broker_name", "$B")]),
    ("broker.reset_master_flush_offset", &[("offset", "0")]),
    (
        "broker.cold_data_flow_ctr_remove",
        &[("consumer_group", "workers"), ("cluster_name", "$C")],
    ),
    (
        "broker.switch_timer_engine",
        &[("engine_type", "R"), ("cluster_name", "$C")],
    ),
    (
        "controller.elect_master",
        &[("cluster_name", "$C"), ("broker_name", "$B"), ("broker_id", "0")],
    ),
    (
        "controller.metadata.clean",
        &[("broker_name", "$B"), ("cluster_name", "$C")],
    ),
    (
        "consumer.delete_subscription_group",
        &[("group_name", "workers"), ("cluster_name", "$C")],
    ),
    (
        "offset.skip_accumulated",
        &[("group", "workers"), ("topic", "Orders"), ("cluster", "$C")],
    ),
    (
        "offset.reset_by_time",
        &[("group", "workers"), ("topic", "Orders"), ("timestamp", "0")],
    ),
    (
        "offset.reset_by_time_old",
        &[
            ("group", "workers"),
            ("topic", "Orders"),
            ("timestamp", "0"),
            ("cluster", "$C"),
        ],
    ),
    ("static_topic.remap", &[("topic", "Orders"), ("cluster_names", "$C")]),
];

/// Build the public parameters of one [`DANGEROUS_PROPOSALS`] row.
#[cfg(feature = "agent-control")]
pub(crate) fn dangerous_params(
    command: rocketmq_tui_protocol::ProposalCommand,
    fields: &[(&str, &str)],
    broker: &str,
    cluster: &str,
) -> rocketmq_tui_protocol::ProposalParams {
    rocketmq_tui_protocol::ProposalParams::from_fields(
        command,
        fields
            .iter()
            .map(|&(key, value)| (key.to_owned(), value.replace("$B", broker).replace("$C", cluster))),
    )
    .unwrap()
}
