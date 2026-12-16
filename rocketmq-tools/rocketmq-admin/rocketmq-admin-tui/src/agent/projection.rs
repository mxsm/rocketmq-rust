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

//! Keep the operator's local detail and the agent's counts on one typed snapshot.

use std::collections::HashSet;

use rocketmq_admin_core::client_adapter::services::cluster::{ClusterListMode, ClusterListSnapshot, ClusterStatsRead};
use rocketmq_error::Result as CanonicalResult;
use rocketmq_tui_protocol::ClusterSummary;

use crate::errors::invariant_violated;
use crate::view_model::{CommandResultViewModel, TableViewModel};

pub(crate) fn cluster_list(
    title: &str,
    snapshot: &ClusterListSnapshot,
) -> CanonicalResult<(CommandResultViewModel, ClusterSummary)> {
    match snapshot.result().mode {
        ClusterListMode::Base => {}
        ClusterListMode::MoreStats => return Err(invariant_violated("expected base cluster rows")),
    }
    let rows = snapshot.base_rows();
    let instances = rows.len();
    let mut brokers = HashSet::new();
    let mut missing_stats = 0;
    for (row, read) in rows {
        brokers.insert((&row.cluster_name, &row.broker_name));
        if read == ClusterStatsRead::Missing {
            missing_stats += 1;
        }
    }
    let count = |value: usize| u32::try_from(value).map_err(|_| invariant_violated("cluster count overflow"));
    let summary = ClusterSummary {
        brokers: count(brokers.len())?,
        instances: count(instances)?,
        missing_stats: count(missing_stats)?,
    };
    let view = CommandResultViewModel::Table(TableViewModel::cluster_snapshot(title.to_owned(), snapshot));
    Ok((view, summary))
}

#[cfg(test)]
pub(crate) fn sample_cluster_list() -> (CommandResultViewModel, ClusterSummary) {
    let mut rows = crate::test_support::cluster_list().base_rows;
    for row in &mut rows {
        row.cluster_name = "East".into();
    }
    // One successful read has no version and reports an inactive Broker.
    rows[0].version.clear();
    rows[0].broker_active = false;
    rows[2].broker_name = "broker-c".into();
    rows[2].broker_id = 0;
    rows[2].version.clear();
    let reads = [
        ClusterStatsRead::Available,
        ClusterStatsRead::Available,
        ClusterStatsRead::Missing,
    ];
    let snapshot = ClusterListSnapshot::from_base_rows(rows.into_iter().zip(reads));
    cluster_list("Cluster List", &snapshot).unwrap()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::result_view::{ChartData, ResultTone, ResultView};

    #[test]
    fn base_snapshot_feeds_the_map_and_table_but_only_counts_leave_the_window() {
        let (view, summary) = sample_cluster_list();
        assert_eq!(
            serde_json::to_value(summary).unwrap(),
            serde_json::json!({"brokers": 3, "instances": 3, "missing_stats": 1})
        );
        let result = ResultView::new(view, ResultTone::Normal, Some(("cluster.list", 7)));
        let grid = result.grid().unwrap();
        let chart = result.chart().unwrap();
        assert_eq!(chart.execution_id, 7);
        let ChartData::Brokers(map) = &chart.data else {
            panic!("expected a Broker map")
        };
        let (cluster, _) = map.cluster(0);
        assert_eq!(cluster.brokers.len(), summary.brokers as usize);
        assert_eq!(cluster.instances, summary.instances as usize);
        for row in &map.rows {
            assert_eq!(row.broker, grid.cell(row.row_index, 1));
        }
        assert_eq!(grid.cell(0, 4), "");
        assert_eq!(grid.cell(0, 7), "false");
        assert_eq!(map.rows[0].input.unwrap().value(), 8240.0);
        assert_eq!(grid.cell(2, 1), "broker-c");
        for column in 4..=7 {
            assert_eq!(grid.cell(2, column), "—");
        }
        assert!(map.rows[2].input.is_none() && map.rows[2].output.is_none());
    }

    #[test]
    fn replicas_count_as_instances_and_zero_rate_is_a_sample() {
        let rows = crate::test_support::cluster_list().base_rows;
        let snapshot =
            ClusterListSnapshot::from_base_rows(rows.into_iter().map(|row| (row, ClusterStatsRead::Available)));
        let (view, summary) = cluster_list("Cluster List", &snapshot).unwrap();
        assert_eq!(
            summary,
            ClusterSummary {
                brokers: 2,
                instances: 3,
                missing_stats: 0
            }
        );
        assert_eq!(
            view,
            CommandResultViewModel::cluster_list("Cluster List", snapshot.result())
        );
    }
}
