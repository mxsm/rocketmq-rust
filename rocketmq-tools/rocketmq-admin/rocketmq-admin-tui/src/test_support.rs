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
use rocketmq_admin_core::client_adapter::services::consumer::ConsumerGroupProgressResult;
use rocketmq_admin_core::client_adapter::services::consumer::ConsumerProgressResult;
use rocketmq_admin_core::client_adapter::services::consumer::ConsumerProgressRow;
use rocketmq_admin_core::client_adapter::services::consumer::MonitoringEvent;
use rocketmq_admin_core::client_adapter::services::consumer::MonitoringResult;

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
