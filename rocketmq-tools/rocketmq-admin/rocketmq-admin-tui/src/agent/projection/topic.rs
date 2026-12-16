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

//! Show the verified cluster's rows locally. Only counts leave the window.
use rocketmq_admin_core::client_adapter::services::topic::ScopedTopicRoute;
use rocketmq_error::Result;
use rocketmq_tui_protocol::{TopicClusterSummary, TopicRouteSummary};

use crate::errors::invariant_violated;
use crate::view_model::{CommandResultViewModel, TableViewModel};

fn check_route(route: &ScopedTopicRoute) -> Result<()> {
    if route.brokers.is_empty() || route.cluster.is_empty() || route.topic.is_empty() {
        return Err(invariant_violated("missing verified topic route"));
    }
    Ok(())
}

pub(crate) fn topic_route(title: &str, route: ScopedTopicRoute) -> Result<(CommandResultViewModel, TopicRouteSummary)> {
    check_route(&route)?;
    // The checked broker count and u32 per-broker counts bound each sum to u64.
    let brokers = u32::try_from(route.brokers.len()).map_err(|_| invariant_violated("topic broker count overflow"))?;
    let mut summary = TopicRouteSummary {
        brokers,
        read_queues: 0,
        write_queues: 0,
    };
    let mut rows = Vec::with_capacity(route.brokers.len());
    for broker in route.brokers {
        summary.read_queues += u64::from(broker.read_queues);
        summary.write_queues += u64::from(broker.write_queues);
        rows.push(vec![
            route.topic.clone(),
            broker.name,
            broker.read_queues.to_string(),
            broker.write_queues.to_string(),
            broker.permissions.to_string(),
        ]);
    }
    let table = TableViewModel {
        title: title.into(),
        headers: vec![
            "Topic".into(),
            "Broker".into(),
            "Read queues".into(),
            "Write queues".into(),
            "Perm".into(),
        ],
        rows,
        metrics: None,
    };
    Ok((CommandResultViewModel::Table(table), summary))
}

pub(crate) fn topic_cluster(
    title: &str,
    route: ScopedTopicRoute,
) -> Result<(CommandResultViewModel, TopicClusterSummary)> {
    check_route(&route)?;
    // A successful lookup proves membership in exactly the paired cluster,
    // even if other clusters also registered this topic on the NameServer.
    let table = TableViewModel {
        title: title.into(),
        headers: vec!["Topic".into(), "Cluster".into()],
        rows: vec![vec![route.topic, route.cluster]],
        metrics: None,
    };
    Ok((
        CommandResultViewModel::Table(table),
        TopicClusterSummary { clusters: 1 },
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use rocketmq_admin_core::client_adapter::services::topic::ScopedTopicBroker;
    use rocketmq_tui_protocol::QuerySummary;
    use serde_json::json;

    fn route() -> ScopedTopicRoute {
        ScopedTopicRoute {
            cluster: "local-private".into(),
            topic: "PrivateOrders".into(),
            brokers: vec![
                ScopedTopicBroker {
                    name: "private-a".into(),
                    read_queues: 4,
                    write_queues: 2,
                    permissions: 6,
                },
                ScopedTopicBroker {
                    name: "private-b".into(),
                    read_queues: 8,
                    write_queues: 0,
                    permissions: 4,
                },
            ],
        }
    }

    #[test]
    fn only_route_counts_cross_the_boundary_and_mixed_permissions_are_not_lost_locally() {
        let (view, summary) = topic_route("Route", route()).unwrap();
        let CommandResultViewModel::Table(table) = view else {
            panic!("expected route table")
        };
        assert_eq!(table.title, "Route");
        assert_eq!(table.rows[0], ["PrivateOrders", "private-a", "4", "2", "6"]);
        assert_eq!(table.rows[1], ["PrivateOrders", "private-b", "8", "0", "4"]);
        assert_eq!(
            serde_json::to_value(QuerySummary::TopicRoute(summary)).unwrap(),
            json!({"brokers":2, "read_queues":12, "write_queues":2})
        );
    }

    #[test]
    fn cluster_membership_is_counted_once_without_disclosing_names_or_broker_counts() {
        let (view, summary) = topic_cluster("Clusters", route()).unwrap();
        let CommandResultViewModel::Table(table) = view else {
            panic!("expected cluster table")
        };
        assert_eq!(table.rows.len(), 1);
        assert_eq!(table.rows[0], ["PrivateOrders", "local-private"]);
        assert_eq!(
            serde_json::to_value(QuerySummary::TopicCluster(summary)).unwrap(),
            json!({"clusters":1})
        );
    }

    #[test]
    fn missing_evidence_cannot_claim_membership_or_an_empty_route() {
        let mut empty = route();
        empty.brokers.clear();
        assert!(topic_cluster("Clusters", empty).is_err());
        let mut empty = route();
        empty.brokers.clear();
        assert!(topic_route("Route", empty).is_err());
    }
}
