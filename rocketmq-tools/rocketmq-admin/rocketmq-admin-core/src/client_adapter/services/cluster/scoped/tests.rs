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

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, HashMap, HashSet};

use cheetah_string::CheetahString;
use rocketmq_client_rust::{ClientError, ClientResult};
use rocketmq_protocol::protocol::body::kv_table::KVTable;
use rocketmq_protocol::protocol::route::route_data_view::BrokerData;

use super::*;
use crate::client_adapter::services::cluster::{ClusterListMode, ClusterListReads, ClusterStatsRead};
use crate::client_adapter::services::AdminErrorView;

fn scope() -> DoctorRequest {
    DoctorRequest::try_new(
        "ns:9876".into(),
        "east".into(),
        "orders".into(),
        BTreeMap::from([("a".into(), "alpha:10911".into()), ("b".into(), "beta:10911".into())]),
    )
    .unwrap()
}

struct Source {
    info: ClusterInfo,
    discoveries: Cell<usize>,
    reads: RefCell<Vec<String>>,
    missing_sample: ClientError,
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
        let c = BrokerData::new(
            "west".into(),
            "c".into(),
            HashMap::from([(0, "gamma:10911".into())]),
            None,
        );
        Self {
            info: ClusterInfo::new(
                Some(HashMap::from([("a".into(), a), ("b".into(), b), ("c".into(), c)])),
                Some(HashMap::from([
                    ("east".into(), HashSet::from(["a".into(), "b".into()])),
                    ("west".into(), HashSet::from(["c".into()])),
                ])),
            ),
            discoveries: Cell::new(0),
            reads: RefCell::new(Vec::new()),
            missing_sample: ClientError::from_error(Error::new(&rocketmq_error::TRANSPORT_CONNECTION_FAILED)),
        }
    }
}

impl ClusterListReads for Source {
    async fn discovery(&self) -> CanonicalResult<ClusterInfo> {
        self.discoveries.set(self.discoveries.get() + 1);
        Ok(self.info.clone())
    }

    async fn runtime_stats(&self, address: CheetahString) -> ClientResult<KVTable> {
        self.reads.borrow_mut().push(address.to_string());
        if address.as_str() == "beta:10911" {
            return Err(self.missing_sample.clone());
        }
        let mut table = HashMap::from([
            ("msgPutTotalYesterdayMorning".into(), "1".into()),
            ("msgPutTotalTodayMorning".into(), "3".into()),
            ("msgPutTotalTodayNow".into(), "6".into()),
        ]);
        // A successful reply without version information is still a sample.
        if address.as_str() != "replica:10911" {
            table.insert("brokerVersionDesc".into(), "test".into());
        }
        Ok(KVTable { table })
    }
}

impl Source {
    fn broker(&mut self, name: &str) -> &mut BrokerData {
        self.info.broker_addr_table.as_mut().unwrap().get_mut(name).unwrap()
    }

    async fn run(&self, request: ClusterListQueryRequest) -> CanonicalResult<ClusterListSnapshot> {
        let scope = scope();
        let target = scoped_target(&request, &scope)?;
        ClusterService::query_cluster_list_with_admin(self, request.mode(), target).await
    }

    async fn assert_rejected(&self, request: ClusterListQueryRequest, expected_discovery: usize) {
        let error = self.run(request).await.unwrap_err();
        assert!(ClusterService::is_out_of_scope(&error));
        let view = AdminErrorView::from_error(&error);
        assert_eq!(view.code, "auth.permission.denied");
        assert_eq!(view.context.as_deref(), Some("operation=OUT_OF_SCOPE"));
        assert_eq!(self.discoveries.get(), expected_discovery);
        assert!(self.reads.borrow().is_empty());
    }
}

#[test]
fn scoped_cluster_list_only_recognizes_the_local_scope_marker() {
    assert!(ClusterService::is_out_of_scope(&out_of_scope()));
    for other in [
        Error::new(&rocketmq_error::AUTH_PERMISSION_DENIED),
        Error::new(&rocketmq_error::AUTH_PERMISSION_DENIED)
            .with_context(ErrorContext::new().with_text(fields::OPERATION, "cluster.list")),
        Error::new(&rocketmq_error::CORE_ARGUMENT_INVALID)
            .with_context(ErrorContext::new().with_text(fields::OPERATION, OUT_OF_SCOPE)),
        ClientError::from(rocketmq_client_rust::MQClientException::new_with_code(16, OUT_OF_SCOPE)).into_error(),
    ] {
        assert!(!ClusterService::is_out_of_scope(&other));
    }
}

#[cfg(feature = "tls")]
#[tokio::test]
async fn scoped_cluster_list_fails_closed_on_transport_errors_but_keeps_broker_replies() {
    use crate::client_adapter::services::with_verified_tls;
    for more in [false, true] {
        let request = ClusterListQueryRequest::new(more, None);
        let source = Source {
            missing_sample: ClientError::from_error(
                Error::caused_by(
                    &rocketmq_error::TRANSPORT_CONNECTION_FAILED,
                    std::io::Error::other("private cause"),
                )
                .with_context(ErrorContext::new().with_text(fields::PHASE, "private-address")),
            ),
            ..Source::default()
        };
        let failure = with_verified_tls(source.run(request.clone())).await.unwrap_err();
        assert_eq!(failure.code(), rocketmq_error::TRANSPORT_CONNECTION_FAILED.code());
        assert_eq!(failure.diagnostic_view().unwrap().fields().count(), 0);
        assert!(std::error::Error::source(&failure).is_none());
        assert!(!ClusterService::is_out_of_scope(&failure));

        for missing_sample in [
            ClientError::from(rocketmq_client_rust::MQClientException::new_with_code(
                16,
                "private remark",
            )),
            ClientError::from_error(Error::new(&rocketmq_error::CORE_SERIALIZATION_FAILED)),
        ] {
            let source = Source {
                missing_sample,
                ..Source::default()
            };
            let snapshot = with_verified_tls(source.run(request.clone())).await.unwrap();
            let result = snapshot.result();
            assert_eq!(result.base_rows.len() + result.more_stats_rows.len(), 3);
            if !more {
                let missing: Vec<_> = snapshot
                    .base_rows()
                    .filter(|(_, read)| *read == ClusterStatsRead::Missing)
                    .map(|(row, _)| row.broker_name.as_str())
                    .collect();
                assert_eq!(missing, ["b"]);
            }
        }
    }
}

#[tokio::test]
async fn scoped_cluster_list_uses_one_snapshot_and_only_selected_instances_in_both_modes() {
    for more in [false, true] {
        let source = Source::default();
        let request = ClusterListQueryRequest::new(more, more.then(|| "east".into()))
            .with_optional_namesrv_addr(Some("NS:9876".into()));
        let snapshot = source.run(request).await.unwrap();
        let result = snapshot.result();
        assert_eq!(source.discoveries.get(), 1);
        let mut reads = source.reads.into_inner();
        reads.sort();
        assert_eq!(reads, ["alpha:10911", "beta:10911", "replica:10911"]);
        if more {
            assert_eq!(result.mode, ClusterListMode::MoreStats);
            assert!(result.base_rows.is_empty());
            assert_eq!(snapshot.base_rows().len(), 0);
            assert_eq!(result.more_stats_rows.len(), 3);
            for row in &result.more_stats_rows {
                assert_eq!(row.cluster_name, "east");
                assert_eq!(row.in_total_today, if row.broker_name == "a" { 3 } else { 0 });
            }
        } else {
            assert_eq!(result.mode, ClusterListMode::Base);
            assert!(result.more_stats_rows.is_empty());
            assert_eq!(result.base_rows.len(), 3);
            assert_eq!(snapshot.base_rows().len(), result.base_rows.len());
            for (row, read) in snapshot.base_rows() {
                assert_eq!(row.cluster_name, "east");
                let expected = match row.broker_addr.as_str() {
                    "alpha:10911" => ("test", ClusterStatsRead::Available),
                    "replica:10911" => ("", ClusterStatsRead::Available),
                    "beta:10911" => ("", ClusterStatsRead::Missing),
                    _ => panic!("unexpected broker outside the selected scope"),
                };
                assert_eq!((row.version.as_str(), read), expected);
            }
        }
    }
}

#[tokio::test]
async fn unscoped_cluster_list_can_still_query_all_clusters() {
    let source = Source::default();
    let snapshot = ClusterService::query_cluster_list_with_admin(
        &source,
        ClusterListMode::Base,
        ClusterListTarget::Requested(None),
    )
    .await
    .unwrap();
    assert_eq!(source.discoveries.get(), 1);
    assert_eq!(source.reads.borrow().len(), 4);
    assert!(snapshot.result().base_rows.iter().any(|row| row.cluster_name == "west"));
}

#[tokio::test]
async fn scoped_cluster_list_rejects_explicit_target_changes_before_discovery() {
    for request in [
        ClusterListQueryRequest::new(false, Some("west".into())),
        ClusterListQueryRequest::new(true, Some("East".into())),
        ClusterListQueryRequest::new(false, None).with_optional_namesrv_addr(Some("other:9876".into())),
    ] {
        Source::default().assert_rejected(request, 0).await;
    }
}

#[tokio::test]
async fn scoped_cluster_list_checks_every_endpoint_before_reading_any_stats() {
    for (name, id, address) in [
        ("b", 0, "drifted:10911"),
        ("b", 1, "not-an-endpoint"),
        ("b", 1, "NS:9876"),
        ("b", 1, "Replica:10911"),
        ("c", 0, "REPLICA:10911"),
        ("c", 1, "Alpha:10911"),
        ("c", 1, "replica:010911"),
    ] {
        let mut source = Source::default();
        source.broker(name).broker_addrs_mut().insert(id, address.into());
        source
            .assert_rejected(ClusterListQueryRequest::new(true, None), 1)
            .await;
    }
}

#[tokio::test]
async fn scoped_cluster_list_rejects_shared_dual_stack_endpoints() {
    let mut source = Source::default();
    source
        .broker("a")
        .broker_addrs_mut()
        .insert(1, "[::ffff:192.0.2.10]:10911".into());
    source
        .broker("c")
        .broker_addrs_mut()
        .insert(0, "192.0.2.10:10911".into());
    source
        .assert_rejected(ClusterListQueryRequest::new(false, None), 1)
        .await;
}

#[tokio::test]
async fn scoped_cluster_list_bounds_replica_reads_per_logical_broker() {
    let mut source = Source::default();
    let addresses = source.broker("b").broker_addrs_mut();
    for id in 1..=MAX_EXACT_BROKER_INSTANCES {
        addresses.insert(id as u64, format!("replica-{id}:10911").into());
    }
    source
        .assert_rejected(ClusterListQueryRequest::new(false, None), 1)
        .await;
}

#[tokio::test]
async fn scoped_cluster_list_rejects_missing_or_ambiguous_membership() {
    let request = ClusterListQueryRequest::new(false, None);
    let mut source = Source::default();
    source.broker("b").broker_addrs_mut().remove(&0);
    source.assert_rejected(request.clone(), 1).await;

    let mut source = Source::default();
    source.broker("b").set_cluster("west".into());
    source.assert_rejected(request.clone(), 1).await;

    let mut source = Source::default();
    source.broker("c").set_broker_name("a".into());
    source.assert_rejected(request.clone(), 1).await;

    let mut source = Source::default();
    source
        .info
        .cluster_addr_table
        .as_mut()
        .unwrap()
        .get_mut("west")
        .unwrap()
        .insert("b".into());
    source.assert_rejected(request, 1).await;
}
