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

//! Complete Consumer backlog evidence for Dashboard aggregation.

use super::{promote_to_admin_error, workspace::discover_groups};
use crate::{
    client_adapter::lifecycle::AdminSession,
    core::{
        consumer::is_protected_consumer_group,
        dashboard_metrics::{DashboardConsumerBacklog, DashboardConsumerGroupBacklog, DashboardConsumerSummary},
    },
};
use rocketmq_protocol::common::wire_constants::MASTER_ID;

pub(crate) async fn dashboard_consumer_backlog(
    session: &AdminSession,
) -> crate::core::AdminResult<DashboardConsumerBacklog> {
    session.ensure_open()?;
    let cluster = rocketmq_client_rust::MQAdminReadExt::examine_broker_cluster_info(&session.inner)
        .await
        .map_err(|source| promote_to_admin_error("examine_broker_cluster_info", source))?;
    let discovery = discover_groups(&session.inner, &cluster).await;
    // Missing master addresses are absent from the discovery helper's query list.
    let missing_masters = cluster
        .broker_addr_table
        .as_ref()
        .into_iter()
        .flat_map(|table| table.values())
        .filter(|broker| !broker.broker_addrs().contains_key(&MASTER_ID))
        .count();
    let failed_discoveries =
        discovery.failures.len() + missing_masters + usize::from(cluster.broker_addr_table.is_none());
    let mut groups = Vec::with_capacity(discovery.groups.len());
    for (group, meta) in &discovery.groups {
        let mut lag = GroupLag::default();
        for address in &meta.broker_addresses {
            let observation = rocketmq_client_rust::MQAdminReadExt::examine_consume_stats_with_evidence(
                &session.inner,
                group.as_str().into(),
                None,
                Some(address.as_str().into()),
                None,
            )
            .await;
            lag.observe(match &observation {
                Ok(observation) => {
                    observed_target_backlog(observation).ok_or_else(|| observation.failures.len().max(1))
                }
                Err(_) => Err(1),
            });
        }
        groups.push(lag.finish(group));
    }
    Ok(add_up(groups, failed_discoveries))
}

/// Adds up the Brokers of one group.
#[derive(Default)]
struct GroupLag {
    targets: usize,
    failed_targets: usize,
    /// `None` after an overflow.
    total: Option<i64>,
}

impl GroupLag {
    /// Takes the lag on one Broker, or the number of its failed observations.
    fn observe(&mut self, target: Result<i64, usize>) {
        let first = self.targets == 0;
        self.targets += 1;
        match target {
            Ok(value) if first => self.total = Some(value),
            Ok(value) => self.total = self.total.and_then(|total| total.checked_add(value)),
            Err(failures) => {
                self.failed_targets += failures;
                self.total = None;
            }
        }
    }

    fn finish(self, group: &str) -> DashboardConsumerGroupBacklog {
        DashboardConsumerGroupBacklog {
            group: group.to_owned(),
            backlog: self.total,
            // A group without a Broker has no observation at all.
            failed_targets: self.failed_targets + usize::from(self.targets == 0),
            system: is_protected_consumer_group(group),
        }
    }
}

fn add_up(groups: Vec<DashboardConsumerGroupBacklog>, failed_discoveries: usize) -> DashboardConsumerBacklog {
    let discovery_complete = failed_discoveries == 0;
    let complete_backlog = groups
        .iter()
        .try_fold(0_i64, |total, group| total.checked_add(group.backlog?))
        .filter(|_| discovery_complete);
    DashboardConsumerBacklog {
        summary: DashboardConsumerSummary {
            group_count: discovery_complete.then_some(groups.len()),
            complete_backlog,
            failed_targets: failed_discoveries + groups.iter().map(|group| group.failed_targets).sum::<usize>(),
        },
        groups,
        discovery_complete,
    }
}

fn observed_target_backlog(observation: &rocketmq_client_rust::ConsumeStatsReadResult) -> Option<i64> {
    if observation.attempted_brokers != 1 || observation.successful_brokers != 1 || !observation.failures.is_empty() {
        return None;
    }
    observation
        .stats
        .get_offset_table()
        .values()
        .try_fold(0_i64, |total, offset| {
            offset
                .get_broker_offset()
                .checked_sub(offset.get_consumer_offset())
                .and_then(|lag| total.checked_add(lag))
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn group(name: &str, targets: &[Result<i64, usize>]) -> DashboardConsumerGroupBacklog {
        let mut lag = GroupLag::default();
        for target in targets {
            lag.observe(*target);
        }
        lag.finish(name)
    }

    fn largest(backlog: &DashboardConsumerBacklog) -> Vec<(&str, i64)> {
        backlog
            .largest(5)
            .into_iter()
            .map(|group| (group.group.as_str(), group.backlog.unwrap()))
            .collect()
    }

    #[test]
    fn dashboard_ranking_is_stable_and_keeps_negative_lag_in_the_total() {
        let backlog = add_up(
            vec![
                group("a-negative", &[Ok(-4)]),
                group("b-tie", &[Ok(3), Ok(4)]),
                group("c-tie", &[Ok(7)]),
                group("d-zero", &[Ok(0)]),
                group("e-one", &[Ok(1)]),
                group("f-two", &[Ok(5), Ok(-3)]),
                group("g-three", &[Ok(3)]),
                group("h-large", &[Ok(90)]),
            ],
            0,
        );
        assert_eq!(backlog.summary.complete_backlog, Some(106));
        assert_eq!(backlog.summary.group_count, Some(8));
        assert_eq!(
            largest(&backlog),
            [
                ("h-large", 90),
                ("b-tie", 7),
                ("c-tie", 7),
                ("g-three", 3),
                ("f-two", 2)
            ]
        );
        assert_eq!(backlog.unknown_groups(), 0);
    }

    #[test]
    fn dashboard_ranking_leaves_out_groups_without_a_complete_lag() {
        let backlog = add_up(
            vec![
                group("failed", &[Ok(500), Err(2)]),
                group("known", &[Ok(5)]),
                // A failure on the first Broker must not be hidden by the second one.
                group("late", &[Err(1), Ok(500)]),
                group("overflow", &[Ok(i64::MAX), Ok(1), Ok(-1)]),
                group("without-broker", &[]),
            ],
            0,
        );
        assert_eq!(largest(&backlog), [("known", 5)]);
        assert_eq!(backlog.unknown_groups(), 4);
        assert_eq!(backlog.summary.complete_backlog, None);
        assert_eq!(backlog.summary.group_count, Some(5));
        assert_eq!(backlog.summary.failed_targets, 4);

        let partial = add_up(vec![group("known", &[Ok(5)])], 1);
        assert!(!partial.discovery_complete);
        assert_eq!(partial.summary.group_count, None);
        assert_eq!(partial.summary.complete_backlog, None);
        assert_eq!(partial.summary.failed_targets, 1);
        assert_eq!(largest(&partial), [("known", 5)], "a known lag stays readable");
        assert!(group("CID_RMQ_SYS_TRANS", &[Ok(1)]).system);
        assert_eq!(add_up(Vec::new(), 0).summary.complete_backlog, Some(0));
    }

    #[test]
    fn dashboard_backlog_requires_complete_targets_and_preserves_zero_and_negative_lag() {
        use rocketmq_client_rust::ConsumeStatsReadResult;
        use rocketmq_model::message::MessageQueue;
        use rocketmq_protocol::protocol::admin::{consume_stats::ConsumeStats, offset_wrapper::OffsetWrapper};
        let mut stats = ConsumeStats::new();
        let mut offset = OffsetWrapper::new();
        offset.set_broker_offset(5);
        offset.set_consumer_offset(5);
        stats
            .get_offset_table_mut()
            .insert(MessageQueue::from_parts("orders", "broker", 0), offset.clone());
        let mut evidence = ConsumeStatsReadResult {
            stats,
            attempted_brokers: 1,
            successful_brokers: 1,
            failures: Vec::new(),
        };
        assert_eq!(observed_target_backlog(&evidence), Some(0));
        offset.set_consumer_offset(7);
        evidence
            .stats
            .get_offset_table_mut()
            .insert(MessageQueue::from_parts("orders", "broker", 0), offset);
        assert_eq!(observed_target_backlog(&evidence), Some(-2));
        evidence.attempted_brokers = 2;
        assert_eq!(observed_target_backlog(&evidence), None);
        evidence.attempted_brokers = 0;
        evidence.successful_brokers = 0;
        assert_eq!(observed_target_backlog(&evidence), None);
    }
}
