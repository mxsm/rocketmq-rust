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

use super::*;
use rocketmq_protocol::protocol::route::route_data_view::QueueData;
use std::collections::{HashMap, HashSet};

fn request() -> DoctorRequest {
    DoctorRequest::try_new(
        "ns:9876".into(),
        "east".into(),
        "orders".into(),
        BTreeMap::from([("a".into(), "alpha:10911".into()), ("b".into(), "beta:10911".into())]),
    )
    .unwrap()
}

struct Source {
    cluster: Check<ClusterInfo>,
    route: Check<Option<TopicRouteData>>,
    runtime_results: BTreeMap<String, Check<KVTable>>,
    calls: Vec<String>,
}

impl Default for Source {
    fn default() -> Self {
        let a = BrokerData::new(
            "east".into(),
            "a".into(),
            HashMap::from([(0, "alpha:10911".into()), (1, "replica:10911".into())]),
            None,
        );
        let b = BrokerData::new(
            "east".into(),
            "b".into(),
            HashMap::from([(0, "beta:10911".into())]),
            None,
        );
        Self {
            cluster: Ok(ClusterInfo::new(
                Some(HashMap::from([("a".into(), a.clone()), ("b".into(), b.clone())])),
                Some(HashMap::from([(
                    "east".into(),
                    HashSet::from(["a".into(), "b".into()]),
                )])),
            )),
            route: Ok(Some(TopicRouteData {
                broker_datas: vec![a, b],
                queue_datas: vec![
                    QueueData::new("a".into(), 4, 4, 6, 0),
                    QueueData::new("b".into(), 4, 4, 6, 0),
                ],
                ..Default::default()
            })),
            runtime_results: BTreeMap::new(),
            calls: Vec::new(),
        }
    }
}

impl PassiveReads for Source {
    async fn discovery(&mut self) -> Check<ClusterInfo> {
        self.calls.push("discovery".into());
        self.cluster.clone()
    }

    async fn route(&mut self, topic: &str) -> Check<Option<TopicRouteData>> {
        self.calls.push(topic.to_owned());
        self.route.clone()
    }

    async fn runtime(&mut self, address: &str) -> Check<KVTable> {
        self.calls.push(address.to_owned());
        self.runtime_results.remove(address).unwrap_or_else(|| {
            Ok(KVTable {
                table: HashMap::from([("bootTimestamp".into(), "1".into())]),
            })
        })
    }
}

fn replace(info: &mut ClusterInfo, name: &str, addresses: &[(u64, &str)]) {
    let table = info.broker_addr_table.as_mut().unwrap();
    let addresses = addresses.iter().map(|&(id, address)| (id, address.into())).collect();
    table.get_mut(name).unwrap().set_broker_addrs(addresses);
}

impl Source {
    async fn run(&mut self) -> DoctorReport {
        check(self, &request(), Instant::now() + DEADLINE, std::future::pending())
            .await
            .continue_value()
            .unwrap()
    }
}

#[tokio::test]
async fn reads_only_approved_masters_once_and_reports_partial_coverage() {
    for failure in [
        None,
        Some(DoctorStatus::Denied),
        Some(DoctorStatus::Timeout),
        Some(DoctorStatus::Unavailable),
    ] {
        let mut source = Source::default();
        if let Some(status) = failure {
            source.runtime_results.insert("alpha:10911".into(), Err(status));
        }
        let report = source.run().await;
        assert_eq!(report.complete(), failure.is_none());
        assert_eq!(source.calls, ["discovery", "orders", "alpha:10911", "beta:10911"]);
        assert_eq!(report.masters["a"], failure.unwrap_or(DoctorStatus::Passed));
        assert_eq!(report.masters["b"], DoctorStatus::Passed);
        assert_eq!((report.attempted, report.request_limit), (4, 4));
        assert_eq!(report.succeeded, if failure.is_none() { 4 } else { 3 });
    }
}

#[tokio::test]
async fn empty_metadata_counts_a_reply_but_cannot_establish_coverage() {
    let mut source = Source::default();
    source
        .runtime_results
        .insert("beta:10911".into(), Ok(KVTable::default()));
    let report = source.run().await;
    assert_eq!(report.succeeded, 4);
    assert_eq!(report.masters["a"], DoctorStatus::Passed);
    assert_eq!(report.masters["b"], DoctorStatus::InvalidEvidence);
    assert!(!report.complete());
}

#[tokio::test]
async fn runtime_role_must_confirm_a_master_when_supplied() {
    for (role, expected) in [
        ("ASYNC_MASTER", DoctorStatus::Passed),
        ("SYNC_MASTER", DoctorStatus::Passed),
        ("SLAVE", DoctorStatus::MasterMissing),
        ("", DoctorStatus::InvalidEvidence),
        ("MASTER", DoctorStatus::InvalidEvidence),
        ("ASYNC_MASTER ", DoctorStatus::InvalidEvidence),
    ] {
        let mut source = Source::default();
        source.runtime_results.insert(
            "alpha:10911".into(),
            Ok(KVTable {
                table: HashMap::from([("brokerRole".into(), role.into())]),
            }),
        );
        let report = source.run().await;
        assert_eq!(report.succeeded, 4);
        assert_eq!(report.masters["a"], expected);
        assert_eq!(report.masters["b"], DoctorStatus::Passed);
        assert_eq!(report.complete(), expected == DoctorStatus::Passed);
    }
}

#[tokio::test]
async fn foreign_cluster_cannot_share_a_pinned_master_endpoint() {
    for (id, endpoint, overlap) in [
        (0, "unrelated:10911", false),
        (0, "ALPHA:10911", true),
        (1, "Beta:10911", true),
    ] {
        let mut source = Source::default();
        let info = source.cluster.as_mut().unwrap();
        info.cluster_addr_table
            .as_mut()
            .unwrap()
            .insert("west".into(), HashSet::from(["c".into()]));
        let mut addresses = HashMap::from([(0, "unrelated:10911".into())]);
        addresses.insert(id, endpoint.into());
        info.broker_addr_table
            .as_mut()
            .unwrap()
            .insert("c".into(), BrokerData::new("west".into(), "c".into(), addresses, None));
        let report = source.run().await;
        if overlap {
            assert_eq!(report.identity, DoctorStatus::Duplicate);
            assert_eq!(report.route, DoctorStatus::NotChecked);
            assert_eq!(source.calls, ["discovery"]);
            assert_eq!((report.attempted, report.succeeded), (1, 1));
        } else {
            assert!(report.complete());
            assert_eq!(source.calls, ["discovery", "orders", "alpha:10911", "beta:10911"]);
        }
    }
}

#[tokio::test]
async fn identity_mismatch_missing_master_or_reused_endpoint_prevents_followup_reads() {
    for failure in [
        DoctorStatus::ClusterMismatch,
        DoctorStatus::MasterMissing,
        DoctorStatus::Duplicate,
        DoctorStatus::UnexpectedMaster,
    ] {
        let mut source = Source::default();
        let info = source.cluster.as_mut().unwrap();
        let table = info.broker_addr_table.as_mut().unwrap();
        match failure {
            DoctorStatus::ClusterMismatch => {
                let clusters = info.cluster_addr_table.as_mut().unwrap();
                let members = clusters.remove("east").unwrap();
                clusters.insert("west".into(), members);
            }
            DoctorStatus::MasterMissing => {
                table.get_mut("a").unwrap().broker_addrs_mut().remove(&0);
            }
            DoctorStatus::Duplicate => {
                table
                    .get_mut("a")
                    .unwrap()
                    .broker_addrs_mut()
                    .insert(0, "BETA:10911".into());
            }
            DoctorStatus::UnexpectedMaster => {
                table
                    .get_mut("b")
                    .unwrap()
                    .broker_addrs_mut()
                    .insert(0, "unknown:10911".into());
            }
            _ => unreachable!(),
        }
        let report = source.run().await;
        assert_eq!(report.identity, failure);
        assert_eq!(report.route, DoctorStatus::NotChecked);
        assert_eq!(source.calls, ["discovery"]);
        assert_eq!(report.succeeded, 1);
        if failure == DoctorStatus::MasterMissing {
            assert_eq!(report.masters["a"], DoctorStatus::MasterMissing);
        }
        assert!(!report.complete());
    }
}

#[test]
fn a_missing_master_is_named_and_every_other_pin_is_still_verified() {
    let observe = |change: fn(&mut ClusterInfo)| {
        let mut info = Source::default().cluster.unwrap();
        change(&mut info);
        let mut results = DoctorReport::new(&request()).masters;
        registered_masters(&request(), &info, &mut results)
    };
    assert_eq!(observe(|_| {}), Ok(BTreeSet::new()));
    // The replica stays registered, or the whole Broker has expired.
    assert_eq!(
        observe(|info| replace(info, "a", &[(1, "replica:10911")])),
        Ok(BTreeSet::from(["a".into()]))
    );
    assert_eq!(
        observe(|info| {
            info.broker_addr_table.as_mut().unwrap().remove("a");
            let clusters = info.cluster_addr_table.as_mut().unwrap();
            clusters.get_mut("east").unwrap().remove("a");
        }),
        Ok(BTreeSet::from(["a".into()]))
    );
    // A restarted master can come back as a replica on its own pinned address.
    assert_eq!(
        observe(|info| replace(info, "a", &[(1, "alpha:10911")])),
        Ok(BTreeSet::from(["a".into()]))
    );
    assert_eq!(
        observe(|info| {
            replace(info, "a", &[(1, "replica:10911")]);
            replace(info, "b", &[(0, "unknown:10911")]);
        }),
        Err(DoctorStatus::UnexpectedMaster)
    );
    assert_eq!(
        observe(|info| replace(info, "a", &[(1, "beta:10911")])),
        Err(DoctorStatus::Duplicate)
    );
}

#[tokio::test]
async fn route_must_confirm_queue_owners_names_and_zero_id_addresses() {
    for index in 0..8 {
        let mut source = Source::default();
        let route = source.route.as_mut().unwrap().as_mut().unwrap();
        match index {
            0 => {
                route.broker_datas.pop();
            }
            1 => {
                route.queue_datas.pop();
            }
            2 => route.queue_datas.push(route.queue_datas[0].clone()),
            3 => route.broker_datas.push(route.broker_datas[0].clone()),
            4 => route.broker_datas[0].set_cluster("west".into()),
            5 => {
                route.broker_datas[0].broker_addrs_mut().remove(&0);
            }
            6 => {
                route.broker_datas[1]
                    .broker_addrs_mut()
                    .insert(0, "redirect:10911".into());
            }
            _ => source.route = Ok(None),
        }
        let report = source.run().await;
        let expected = match index {
            2 | 3 => DoctorStatus::Duplicate,
            7 => DoctorStatus::RouteMissing,
            _ => DoctorStatus::RouteMismatch,
        };
        assert_eq!(report.route, expected);
        assert_eq!(report.succeeded, if index == 7 { 1 } else { 2 });
        assert_eq!(source.calls, ["discovery", "orders"]);
        assert!(!report.complete());
    }
}

#[tokio::test]
async fn expired_deadlines_and_exhausted_budgets_never_poll_the_next_request() {
    let mut source = Source::default();
    let mut expired = check(&mut source, &request(), Instant::now(), std::future::pending())
        .await
        .continue_value()
        .unwrap();
    assert_eq!(expired.identity, DoctorStatus::DeadlineSkipped);
    assert_eq!(expired.attempted, 0);
    expired.request_limit = 0;
    assert!(matches!(
        expired.read(Instant::now() + DEADLINE, source.discovery()).await,
        Err(DoctorStatus::BudgetExhausted)
    ));
    assert!(source.calls.is_empty());
}

#[test]
fn denial_and_timeout_use_closed_status_signals() {
    assert_eq!(
        failure(ClientError::broker_operation_failed("read", 16, "private")),
        DoctorStatus::Denied
    );
    assert_eq!(
        failure(ClientError::from(MQClientException::new_with_code(16, "private"))),
        DoctorStatus::Denied
    );
    assert_eq!(
        failure(ClientError::from_error(rocketmq_error::Error::new(
            &rocketmq_error::AUTH_PERMISSION_DENIED
        ))),
        DoctorStatus::Denied
    );
    assert_eq!(failure(ClientError::timeout("read", 1)), DoctorStatus::Timeout);
    assert_eq!(
        failure(ClientError::illegal_argument("16 NoPermission")),
        DoctorStatus::Unavailable
    );
}

#[test]
fn context_requires_bounded_unique_names_and_endpoints() {
    for count in [0, 1, 64, 65] {
        let masters = (0..count)
            .map(|n| (format!("broker-{n}"), format!("host-{n}:10911")))
            .collect();
        let result = DoctorRequest::try_new("ns:9876".into(), "east".into(), "orders".into(), masters);
        assert_eq!(result.is_ok(), (1..=64).contains(&count));
    }
    let duplicates = BTreeMap::from([("a".into(), "broker:10911".into()), ("b".into(), "BROKER:10911".into())]);
    assert!(DoctorRequest::try_new("ns:9876".into(), "east".into(), "orders".into(), duplicates).is_err());
}

#[tokio::test]
async fn cancellation_before_dispatch_leaves_every_check_unstarted() {
    let mut source = Source::default();
    let report = check(
        &mut source,
        &request(),
        Instant::now() + DEADLINE,
        std::future::ready(()),
    )
    .await
    .break_value()
    .unwrap();
    assert_eq!(report.identity, DoctorStatus::NotChecked);
    assert_eq!(report.route, DoctorStatus::NotChecked);
    assert!(report
        .masters
        .values()
        .all(|status| *status == DoctorStatus::NotChecked));
    assert_eq!((report.attempted, report.succeeded), (0, 0));
    assert!(source.calls.is_empty());
}
