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

//! Cluster List keeps the eight original cells alongside the values for the broker map.

use rocketmq_admin_core::client_adapter::services::cluster::ClusterBaseInfoRow;
#[cfg(feature = "agent-control")]
use rocketmq_admin_core::client_adapter::services::cluster::ClusterListSnapshot;
use rocketmq_admin_core::client_adapter::services::cluster::ClusterStatsRead;

use super::TableMetrics;
use super::TableViewModel;

/// The private constructor rejects NaN, so equality is reflexive.
#[derive(Debug, Clone, Copy, PartialEq, PartialOrd)]
pub(crate) struct Rate(f64);

impl Eq for Rate {}

impl Rate {
    fn parse(raw: &str) -> Option<Self> {
        let value = raw.split('(').next()?.trim().parse::<f64>().ok()?;
        (value.is_finite() && value >= 0.0).then_some(Self(value.abs()))
    }

    pub(crate) fn value(self) -> f64 {
        self.0
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct BrokerMetric {
    pub(crate) row_index: usize,
    pub(crate) cluster: String,
    pub(crate) broker: String,
    pub(crate) broker_id: u64,
    pub(crate) input: Option<Rate>,
    pub(crate) output: Option<Rate>,
}

impl TableViewModel {
    pub(super) fn cluster_base(title: String, data: &[ClusterBaseInfoRow]) -> Self {
        // Operator results have no separate read status. Keep all their source cells.
        Self::cluster_rows(
            title,
            data.iter().map(|row| (row, ClusterStatsRead::Available)),
            str::to_owned,
        )
    }

    #[cfg(feature = "agent-control")]
    pub(crate) fn cluster_snapshot(title: String, snapshot: &ClusterListSnapshot) -> Self {
        Self::cluster_rows(title, snapshot.base_rows(), rocketmq_tui_protocol::display_name)
    }

    fn cluster_rows<'a>(
        title: String,
        data: impl ExactSizeIterator<Item = (&'a ClusterBaseInfoRow, ClusterStatsRead)>,
        display: fn(&str) -> String,
    ) -> Self {
        let headers = [
            "Cluster",
            "Broker",
            "Broker ID",
            "Address",
            "Version",
            "In TPS",
            "Out TPS",
            "Active",
        ];
        let mut rows = Vec::with_capacity(data.len());
        let mut metrics = Vec::with_capacity(data.len());
        for (row_index, (row, read)) in data.enumerate() {
            // A failed read says nothing about activity or a measured zero rate.
            let (version, input, output, active) = match read {
                ClusterStatsRead::Available => (
                    row.version.as_str(),
                    row.in_tps.as_str(),
                    row.out_tps.as_str(),
                    row.broker_active.to_string(),
                ),
                ClusterStatsRead::Missing => ("—", "—", "—", "—".to_owned()),
            };
            rows.push(vec![
                display(&row.cluster_name),
                display(&row.broker_name),
                row.broker_id.to_string(),
                row.broker_addr.to_string(),
                display(version),
                display(input),
                display(output),
                active,
            ]);
            metrics.push(BrokerMetric {
                row_index,
                cluster: display(&row.cluster_name),
                broker: display(&row.broker_name),
                broker_id: row.broker_id,
                input: Rate::parse(input),
                output: Rate::parse(output),
            });
        }
        Self {
            title,
            headers: headers.into_iter().map(str::to_owned).collect(),
            rows,
            metrics: Some(TableMetrics::Brokers(metrics)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::result_view::ResultTone;
    use crate::result_view::ResultView;
    use crate::test_support;
    use crate::view_model::CommandResultViewModel;

    #[test]
    fn only_a_finite_nonnegative_tps_prefix_is_a_measurement() {
        for (raw, expected) in [
            (" 14860.00 (0,0ms)", 14860.0),
            ("13120.00(0,0ms|0,0ms)", 13120.0),
            ("0.00(,ms)", 0.0),
            ("1.25", 1.25),
            ("1.5e-120", 1.5e-120),
            ("1.7976931348623157e308", f64::MAX),
        ] {
            assert_eq!(Rate::parse(raw).map(Rate::value), Some(expected));
        }
        for raw in [
            "",
            "  ",
            "(0,0ms)",
            "NaN",
            "inf",
            "-inf",
            "1e999",
            "-0.01(0,ms)",
            "12 TPS",
            "n/a",
        ] {
            assert_eq!(Rate::parse(raw), None, "{raw}");
        }
    }

    #[test]
    fn mismatched_broker_metrics_or_command_only_show_the_original_grid() {
        let template = TableViewModel::cluster_base("Cluster".into(), &test_support::cluster_list().base_rows);
        for case in 0..4 {
            let mut table = template.clone();
            let Some(TableMetrics::Brokers(rows)) = table.metrics.as_mut() else {
                panic!("expected base rows");
            };
            let mut command = "cluster.list";
            match case {
                0 => rows[1].row_index = 0,
                1 => rows.truncate(1),
                2 => table.headers.truncate(5),
                _ => command = "consumer.progress",
            }
            let result = ResultView::new(
                CommandResultViewModel::Table(table),
                ResultTone::Normal,
                Some((command, 4)),
            );
            assert!(result.chart().is_none());
            assert_eq!(result.grid().unwrap().cell(1, 3), "192.0.2.20:10911");
        }
    }

    #[test]
    fn retained_bytes_include_spare_instance_and_name_capacity() {
        let mut table = TableViewModel::cluster_base("Cluster".into(), &test_support::cluster_list().base_rows);
        let Some(TableMetrics::Brokers(rows)) = &mut table.metrics else {
            panic!("expected base rows");
        };
        rows.reserve(12);
        rows[1].broker.reserve(23);
        rows[2].cluster.reserve(31);
        let expected = rows.capacity() * size_of::<BrokerMetric>()
            + rows
                .iter()
                .map(|row| row.broker.capacity() + row.cluster.capacity())
                .sum::<usize>();
        let metrics = table.metrics.take().unwrap();
        let plain = CommandResultViewModel::Table(table.clone()).retained_bytes();
        table.metrics = Some(metrics);
        assert_eq!(CommandResultViewModel::Table(table).retained_bytes() - plain, expected);
    }
}
