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

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::future::ready;

use rocketmq_client_rust::ClientError;
use rocketmq_protocol::protocol::route::route_data_view::QueueData;

use super::*;
use crate::client_adapter::services::broker::{
    BrokerConfigUpdateRequest, BrokerService, CleanExpiredConsumeQueueReport, CleanExpiredConsumeQueueRequest,
};
use crate::client_adapter::services::export_data::{ExportPopRecordRequest, ExportPopRecordResult, ExportService};

const MASTER: &str = "broker-a:10911";
const REPLICA: &str = "replica-a:10911";

#[derive(Debug, Eq, PartialEq)]
enum Call {
    Cluster,
    Route,
    Config(String),
    Cleanup(Option<String>),
    Export(String),
}

struct Recorder {
    calls: RefCell<Vec<Call>>,
    cluster: ClientResult<ClusterInfo>,
    route: ClientResult<Option<TopicRouteData>>,
    configs: HashMap<CheetahString, HashMap<CheetahString, CheetahString>>,
}

impl Recorder {
    fn new() -> Self {
        let broker = BrokerData::new(
            "East".into(),
            "A".into(),
            HashMap::from([(0, MASTER.into()), (1, REPLICA.into())]),
            None,
        );
        let config = HashMap::from([
            ("brokerName".into(), "A".into()),
            ("testKey".into(), "old-marker".into()),
        ]);
        Self {
            calls: RefCell::default(),
            cluster: Ok(ClusterInfo::new(
                Some(HashMap::from([("A".into(), broker.clone())])),
                Some(HashMap::from([("East".into(), HashSet::from(["A".into()]))])),
            )),
            route: Ok(Some(TopicRouteData {
                broker_datas: vec![broker],
                queue_datas: vec![QueueData::new("A".into(), 2, 2, 6, 0)],
                ..Default::default()
            })),
            configs: HashMap::from([(MASTER.into(), config.clone()), (REPLICA.into(), config)]),
        }
    }

    async fn clean(&self, args: &CleanExpiredConsumeQueueRequest) -> Result<CleanExpiredConsumeQueueReport> {
        BrokerService::clean_expired_consume_queue_with_admin(self, args, |addr| {
            self.calls
                .borrow_mut()
                .push(Call::Cleanup(addr.map(|addr| addr.to_string())));
            ready(Ok(true))
        })
        .await
    }

    async fn pop(&self, args: &ExportPopRecordRequest) -> Result<ExportPopRecordResult> {
        ExportService::export_pop_records_with_admin(self, args, |addr, _| {
            self.calls.borrow_mut().push(Call::Export(addr.to_string()));
            ready(Ok(()))
        })
        .await
    }
}

impl BrokerReads for Recorder {
    async fn cluster_info(&self) -> ClientResult<ClusterInfo> {
        self.calls.borrow_mut().push(Call::Cluster);
        self.cluster.clone()
    }

    async fn topic_route(&self, topic: CheetahString) -> ClientResult<Option<TopicRouteData>> {
        assert_eq!(topic.as_str(), "Orders");
        self.calls.borrow_mut().push(Call::Route);
        self.route.clone()
    }

    async fn broker_config(&self, addr: CheetahString) -> ClientResult<HashMap<CheetahString, CheetahString>> {
        self.calls.borrow_mut().push(Call::Config(addr.to_string()));
        self.configs.get(&addr).cloned().ok_or_else(ClientError::not_started)
    }
}

fn cluster_update() -> BrokerConfigUpdateRequest {
    BrokerConfigUpdateRequest::try_new(
        None,
        Some("East".into()),
        BTreeMap::from([("testKey".into(), "new-marker".into())]),
    )
    .unwrap()
}

#[tokio::test]
async fn config_preview_requires_a_snapshot_from_each_broker_and_preserves_plan_values() {
    let mut recorder = Recorder::new();
    let request = cluster_update();
    let reads = [Call::Cluster, Call::Config(MASTER.into()), Call::Config(REPLICA.into())];
    let plan = BrokerService::build_broker_config_update_plan_with_admin(&recorder, &request, ConfigPlanMode::Preview)
        .await
        .unwrap();
    assert_eq!(recorder.calls.take(), reads);
    assert_eq!(plan.changed_broker_count(), 2);
    assert_eq!(plan.plans[0].rollback_properties()["testKey"].as_str(), "old-marker");
    assert_eq!(plan.plans[0].update_properties()["testKey"].as_str(), "new-marker");

    recorder.configs.get_mut(REPLICA).unwrap().clear();
    let empty =
        BrokerService::build_broker_config_update_plan_with_admin(&recorder, &request, ConfigPlanMode::Preview).await;
    assert_eq!(
        empty.unwrap_err().descriptor(),
        &rocketmq_error::BROKER_LOOKUP_NOT_FOUND
    );
    assert_eq!(recorder.calls.take(), reads);

    recorder.configs.remove(REPLICA);
    let failed =
        BrokerService::build_broker_config_update_plan_with_admin(&recorder, &request, ConfigPlanMode::Preview).await;
    assert_eq!(
        failed.unwrap_err().descriptor(),
        &rocketmq_error::BROKER_OPERATION_FAILED
    );
    assert_eq!(recorder.calls.take(), reads);
}

#[tokio::test]
async fn single_broker_preview_reads_only_its_config_and_accepts_no_changes() {
    let recorder = Recorder::new();
    let request = BrokerConfigUpdateRequest::try_new(
        Some(MASTER.into()),
        None,
        BTreeMap::from([("testKey".into(), "old-marker".into())]),
    )
    .unwrap();
    let plan = BrokerService::build_broker_config_update_plan_with_admin(&recorder, &request, ConfigPlanMode::Preview)
        .await
        .unwrap();
    assert_eq!(recorder.calls.take(), [Call::Config(MASTER.into())]);
    assert_eq!(plan.plans.len(), 1);
    assert_eq!(plan.changed_broker_count(), 0);
}

#[tokio::test]
async fn remote_previews_reject_failed_empty_and_partial_cluster_discovery() {
    let mut recorder = Recorder::new();
    let mut partial = recorder.cluster.clone().unwrap();
    partial
        .cluster_addr_table
        .as_mut()
        .unwrap()
        .get_mut("East")
        .unwrap()
        .insert("missing".into());
    let mut missing_addr = recorder.cluster.clone().unwrap();
    let mut duplicate = missing_addr.clone();
    duplicate
        .broker_addr_table
        .as_mut()
        .unwrap()
        .get_mut("A")
        .unwrap()
        .broker_addrs_mut()
        .insert(1, MASTER.into());
    missing_addr
        .broker_addr_table
        .as_mut()
        .unwrap()
        .get_mut("A")
        .unwrap()
        .broker_addrs_mut()
        .clear();
    let update = cluster_update();
    let export = ExportPopRecordRequest::try_new(Some("East".into()), None, true).unwrap();
    for cluster in [
        Err(ClientError::not_started()),
        Ok(ClusterInfo::default()),
        Ok(partial),
        Ok(missing_addr),
        Ok(duplicate),
    ] {
        recorder.cluster = cluster;
        assert!(
            BrokerService::build_broker_config_update_plan_with_admin(&recorder, &update, ConfigPlanMode::Preview)
                .await
                .is_err()
        );
        assert_eq!(recorder.calls.take(), [Call::Cluster]);
        assert!(recorder.pop(&export).await.is_err());
        assert_eq!(recorder.calls.take(), [Call::Cluster]);
        for scope in [None, Some("East".into())] {
            let clean = CleanExpiredConsumeQueueRequest::try_new(None, scope, None, true).unwrap();
            assert!(recorder.clean(&clean).await.is_err());
            assert_eq!(recorder.calls.take(), [Call::Cluster]);
        }
    }
}

#[tokio::test]
async fn cleanup_preview_resolves_scope_without_calling_cleanup() {
    let recorder = Recorder::new();
    for (broker, cluster, topic, expected, count) in [
        (Some(MASTER), None, None, vec![], 1),
        (Some(MASTER), None, Some("Orders"), vec![Call::Route], 1),
        (None, None, None, vec![Call::Cluster], 2),
        (None, Some("East"), None, vec![Call::Cluster], 2),
        (None, None, Some("Orders"), vec![Call::Route], 2),
        (None, Some("East"), Some("Orders"), vec![Call::Cluster, Call::Route], 2),
    ] {
        let request = CleanExpiredConsumeQueueRequest::try_new(
            broker.map(String::from),
            cluster.map(String::from),
            topic.map(String::from),
            true,
        )
        .unwrap();
        let report = recorder.clean(&request).await.unwrap();
        assert_eq!(recorder.calls.take(), expected);
        assert_eq!(report.scanned_brokers, count);
        assert_eq!(report.cleanup_invocations, 0);
    }
    let live = CleanExpiredConsumeQueueRequest::try_new(Some(MASTER.into()), None, None, false).unwrap();
    assert_eq!(recorder.clean(&live).await.unwrap().cleanup_invocations, 1);
    assert_eq!(recorder.calls.take(), [Call::Cleanup(Some(MASTER.into()))]);
}

#[tokio::test]
async fn cleanup_preview_rejects_unavailable_routes_missing_owners_and_empty_intersections() {
    let mut recorder = Recorder::new();
    let request =
        CleanExpiredConsumeQueueRequest::try_new(None, Some("East".into()), Some("Orders".into()), true).unwrap();
    let complete = recorder.route.clone().unwrap().unwrap();
    let mut incomplete = complete.clone();
    incomplete
        .queue_datas
        .push(QueueData::new("missing".into(), 1, 1, 6, 0));
    let mut duplicate_owner = complete.clone();
    duplicate_owner.queue_datas.push(QueueData::new("A".into(), 1, 1, 6, 0));
    let mut no_queues = complete.clone();
    no_queues.queue_datas.clear();
    let mut extra_broker = complete;
    extra_broker.broker_datas.push(BrokerData::new(
        "East".into(),
        "B".into(),
        HashMap::from([(0, "b:10911".into())]),
        None,
    ));
    let other = TopicRouteData {
        queue_datas: vec![QueueData::new("B".into(), 1, 1, 6, 0)],
        broker_datas: vec![BrokerData::new(
            "West".into(),
            "B".into(),
            HashMap::from([(0, "b:10911".into())]),
            None,
        )],
        ..Default::default()
    };
    validate_route("Orders", &other).unwrap();
    assert!(validate_route("Orders", &TopicRouteData::default()).is_err());
    for route in [
        Err(ClientError::not_started()),
        Ok(None),
        Ok(Some(TopicRouteData::default())),
        Ok(Some(incomplete)),
        Ok(Some(duplicate_owner)),
        Ok(Some(no_queues)),
        Ok(Some(extra_broker)),
        Ok(Some(other)),
    ] {
        recorder.route = route;
        assert!(recorder.clean(&request).await.is_err());
        assert_eq!(recorder.calls.take(), [Call::Cluster, Call::Route]);
    }
}

#[tokio::test]
async fn pop_preview_reads_only_target_metadata_and_never_exports() {
    let mut recorder = Recorder::new();
    let cluster = ExportPopRecordRequest::try_new(Some("East".into()), None, true).unwrap();
    let result = recorder.pop(&cluster).await.unwrap();
    assert_eq!(recorder.calls.take(), [Call::Cluster]);
    assert_eq!(result.targets.len(), 2);
    assert!(result
        .targets
        .iter()
        .all(|t| t.dry_run && !t.exported && t.error.is_none()));

    let single = ExportPopRecordRequest::try_new(None, Some(MASTER.into()), true).unwrap();
    assert_eq!(recorder.pop(&single).await.unwrap().targets[0].broker_name, "A");
    assert_eq!(recorder.calls.take(), [Call::Config(MASTER.into())]);
    recorder.configs.get_mut(MASTER).unwrap().remove("brokerName");
    assert!(recorder.pop(&single).await.is_err());
    assert_eq!(recorder.calls.take(), [Call::Config(MASTER.into())]);
    recorder.configs.remove(MASTER);
    assert!(recorder.pop(&single).await.is_err());
    assert_eq!(recorder.calls.take(), [Call::Config(MASTER.into())]);

    let live = ExportPopRecordRequest::try_new(None, Some(MASTER.into()), false).unwrap();
    assert!(recorder.pop(&live).await.unwrap().targets[0].exported);
    assert_eq!(
        recorder.calls.take(),
        [Call::Config(MASTER.into()), Call::Export(MASTER.into())]
    );
}

#[test]
fn topic_preview_never_treats_a_failed_read_or_different_topic_as_missing() {
    use rocketmq_model::common::config::TopicConfig;

    let name = CheetahString::from("Orders");
    let different = TopicConfig {
        topic_name: Some("Other".into()),
        ..Default::default()
    };
    assert!(matches!(current_topic(Ok(different), &name), CurrentConfig::Unknown));
    assert!(matches!(
        current_topic(Err(ClientError::not_started()), &name),
        CurrentConfig::Unknown
    ));
}

#[test]
fn update_preview_names_brokers_without_a_master_and_shared_state_rejects_them() {
    let mut info = Recorder::new().cluster.unwrap();
    assert_eq!(preview_cluster_masters(&info, "East").unwrap(), [MASTER]);
    let replica_only = BrokerData::new(
        "East".into(),
        "B".into(),
        HashMap::from([(1, "replica-b:10911".into())]),
        None,
    );
    info.cluster_addr_table
        .as_mut()
        .unwrap()
        .get_mut("East")
        .unwrap()
        .insert("B".into());
    info.broker_addr_table
        .as_mut()
        .unwrap()
        .insert("B".into(), replica_only);
    let masters = registered_cluster_masters(&info, "East").unwrap();
    assert_eq!(masters.addresses, [MASTER]);
    assert_eq!(masters.without_master, ["B"]);
    assert!(preview_cluster_masters(&info, "East").is_err());
    assert!(preview_cluster_masters(&info, "West").is_err());

    let table = info.broker_addr_table.as_mut().unwrap();
    table
        .get_mut("B")
        .unwrap()
        .broker_addrs_mut()
        .insert(0, "BROKER-A:10911".into());
    assert!(registered_cluster_masters(&info, "East").is_err());
    assert!(preview_cluster_masters(&info, "East").is_err());
    let brokers = info.broker_addr_table.as_mut().unwrap();
    for broker in brokers.values_mut() {
        broker.broker_addrs_mut().remove(&0);
        broker.broker_addrs_mut().entry(1).or_insert("replica-a:10911".into());
    }
    assert!(registered_cluster_masters(&info, "East").is_err());
}

#[tokio::test]
async fn update_preview_keeps_each_failed_read_in_write_target_order() {
    let addresses = [CheetahString::from(MASTER), CheetahString::from("broker-b:10911")];
    let brokers = read_brokers(&addresses, |addr| async move {
        if addr == MASTER {
            CurrentConfig::Unknown
        } else {
            CurrentConfig::Present(12)
        }
    })
    .await;
    assert_eq!(brokers.len(), 2);
    assert_eq!(brokers[0].broker_addr, addresses[0]);
    assert!(matches!(brokers[0].current, CurrentConfig::Unknown));
    assert_eq!(brokers[1].broker_addr, addresses[1]);
    assert!(matches!(brokers[1].current, CurrentConfig::Present(12)));
}
