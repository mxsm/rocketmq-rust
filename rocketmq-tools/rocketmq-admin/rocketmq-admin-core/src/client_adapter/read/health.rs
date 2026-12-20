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

//! Discover once, then read only the exact instances authorized by the caller.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use cheetah_string::CheetahString;
use rocketmq_client_rust::MQAdminReadExt;
use rocketmq_protocol::protocol::body::broker_body::cluster_info::ClusterInfo;
use rocketmq_protocol::protocol::body::kv_table::KVTable;
use rocketmq_protocol::protocol::route::route_data_view::BrokerData;

use super::{project_allowlisted_config, promote_to_admin_error, ReadAdminSession};
use crate::core::broker::{
    canonical_remoting_endpoint, is_logical_broker_name, project_broker_diagnostics, runtime_bool, HealthBroker,
    HealthInstance, HealthRuntime, MAX_EXACT_BROKER_INSTANCES,
};
use crate::core::consumer_observation::QueueSampleRequest;
use crate::core::diagnosis::broker::{Config, Diagnostics};
use crate::core::infrastructure_observation::{BrokerHaObservation, QueryHaStatusRequest};
use crate::core::{AdminError, AdminResult};
use crate::infrastructure_observation::query_topology_ha_status;

impl ReadAdminSession {
    /// Discover all advertised clusters and physical registrations in a single NameServer read.
    ///
    /// # Errors
    /// Rejects unavailable discovery, conflicting identities, invalid endpoints and oversized groups.
    pub async fn cluster_health_inventory(&mut self) -> AdminResult<BTreeMap<String, Vec<HealthBroker>>> {
        self.ensure_open()?;
        let info = self
            .inner
            .examine_broker_cluster_info()
            .await
            .map_err(|source| promote_to_admin_error("examine_broker_cluster_info", source))?;
        project_inventory(info)
    }

    fn check_health_transport(&self) -> AdminResult<()> {
        self.ensure_open()?;
        if self.inner.client_config().is_vip_channel_enabled() {
            return Err(AdminError::invalid_argument(
                "vip_channel_enabled",
                "pinned reads require exact Broker targets",
            ));
        }
        Ok(())
    }
}

pub(super) async fn inventory(session: &mut ReadAdminSession, cluster: &str) -> AdminResult<Vec<HealthBroker>> {
    if !QueueSampleRequest::valid_identifier(cluster) {
        return Err(AdminError::invalid_argument("cluster", "invalid cluster name"));
    }
    session
        .cluster_health_inventory()
        .await?
        .remove(cluster)
        .ok_or_else(|| AdminError::cluster_not_found(cluster))
}

fn project_inventory(info: ClusterInfo) -> AdminResult<BTreeMap<String, Vec<HealthBroker>>> {
    let invalid = || AdminError::operation_failed("examine_broker_cluster_info", "invalid Broker inventory");
    let mut brokers = info.broker_addr_table.ok_or_else(invalid)?;
    let mut endpoints = BTreeSet::new();
    let mut result = BTreeMap::new();
    for (cluster, names) in info.cluster_addr_table.ok_or_else(invalid)? {
        if !QueueSampleRequest::valid_identifier(&cluster) {
            return Err(invalid());
        }
        let mut rows = Vec::with_capacity(names.len());
        for name in names {
            // Removing the row enforces unique membership across clusters.
            let data = brokers.remove(&name).ok_or_else(invalid)?;
            if data.cluster() != cluster
                || data.broker_name() != &name
                || !is_logical_broker_name(name.as_str())
                || !(1..=MAX_EXACT_BROKER_INSTANCES).contains(&data.broker_addrs().len())
            {
                return Err(invalid());
            }
            let mut broker_addrs = BTreeMap::new();
            for (&id, addr) in data.broker_addrs() {
                let endpoint = canonical_remoting_endpoint(addr).ok_or_else(invalid)?;
                if id > i64::MAX as u64 || !endpoints.insert(endpoint.clone()) {
                    return Err(invalid());
                }
                broker_addrs.insert(id, endpoint);
            }
            rows.push(HealthBroker {
                broker_name: name.to_string(),
                broker_addrs,
            });
        }
        rows.sort_by(|a, b| a.broker_name.cmp(&b.broker_name));
        result.insert(cluster.to_string(), rows);
    }
    if !brokers.is_empty() {
        return Err(invalid());
    }
    Ok(result)
}

fn pinned_endpoint(instance: &HealthInstance) -> AdminResult<CheetahString> {
    if !is_logical_broker_name(&instance.broker_name)
        || instance.broker_id > i64::MAX as u64
        || canonical_remoting_endpoint(&instance.broker_addr).as_deref() != Some(instance.broker_addr.as_str())
    {
        return Err(AdminError::invalid_argument("instance", "invalid Broker pin"));
    }
    Ok(instance.broker_addr.as_str().into())
}

pub(super) async fn runtime(session: &mut ReadAdminSession, instance: &HealthInstance) -> AdminResult<HealthRuntime> {
    session.check_health_transport()?;
    let table = session
        .inner
        .fetch_broker_runtime_stats(pinned_endpoint(instance)?)
        .await
        .map_err(|source| promote_to_admin_error("fetch_broker_runtime_stats", source))?;
    Ok(project_runtime(instance, &table))
}

fn project_runtime(instance: &HealthInstance, table: &KVTable) -> HealthRuntime {
    let row = project_broker_diagnostics(instance.broker_name.clone(), instance.broker_id, table);
    HealthRuntime {
        broker_active: runtime_bool(table, "brokerActive"),
        // Match MCP's version dimension. Comparing a numeric protocol code
        // to a version description could falsely report a rolling upgrade.
        version: table
            .table
            .get("brokerVersionDesc")
            .and_then(super::pinned::project_version),
        diagnostics: Diagnostics {
            broker_id: row.broker_id,
            readiness: row.readiness,
            store_health: row.store_health,
            failed_phase_count: row.recovery.and_then(|r| r.failed_phase_count),
            index_rebuild_failed: row
                .background_index_rebuild
                .and_then(|rebuild| match rebuild.state.as_str() {
                    "failed" => Some(true),
                    "idle" | "running" | "paused" | "completed" | "retrying" | "shutdown" => Some(false),
                    _ => None,
                }),
        },
    }
}

pub(super) async fn config(session: &mut ReadAdminSession, instance: &HealthInstance) -> AdminResult<Config> {
    session.check_health_transport()?;
    let config = session
        .inner
        .get_broker_config_allowlisted(pinned_endpoint(instance)?)
        .await
        .map(project_allowlisted_config)
        .map_err(|source| promote_to_admin_error("get_broker_config_allowlisted", source))?;
    Ok(Config {
        broker_id: instance.broker_id,
        send_message_thread_pool_nums: config.send_message_thread_pool_nums,
        pull_message_thread_pool_nums: config.pull_message_thread_pool_nums,
        flush_delay_offset_interval_ms: config.flush_delay_offset_interval_ms,
        max_client_event_count: config.max_client_event_count,
    })
}

pub(super) async fn ha(
    session: &mut ReadAdminSession,
    cluster: &str,
    broker: &HealthBroker,
) -> AdminResult<BrokerHaObservation> {
    session.check_health_transport()?;
    let request = QueryHaStatusRequest::try_new(cluster, [broker.broker_name.clone()], false, [])?;
    if request.cluster != cluster
        || request.broker_names.first() != Some(&broker.broker_name)
        || !broker.broker_addrs.contains_key(&0)
        || broker.broker_addrs.len() > MAX_EXACT_BROKER_INSTANCES
    {
        return Err(AdminError::invalid_argument("broker", "invalid HA inventory"));
    }
    // The shared HA resolver validates all addresses and identities before
    // dispatch. Only its ID-zero target is contacted, never a replica.
    let addrs = broker
        .broker_addrs
        .iter()
        .map(|(&id, addr)| (id, addr.as_str().into()))
        .collect();
    let name = CheetahString::from(broker.broker_name.as_str());
    let data = BrokerData::new(cluster.into(), name.clone(), addrs, None);
    let captured = ClusterInfo::new(
        Some(HashMap::from([(name.clone(), data)])),
        Some(HashMap::from([(cluster.into(), HashSet::from([name]))])),
    );
    query_topology_ha_status(&session.inner, &[], &request, &captured)
        .await?
        .data
        .brokers
        .pop()
        .ok_or_else(|| AdminError::operation_failed("query_health_ha", "missing master HA observation"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn discovery() -> ClusterInfo {
        let broker = |name: &str, id, addr: &str| {
            let data = BrokerData::new("east".into(), name.into(), HashMap::from([(id, addr.into())]), None);
            (CheetahString::from(name), data)
        };
        ClusterInfo::new(
            Some(HashMap::from([broker("b", 0, "b:10911"), broker("a", 2, "A:10911")])),
            Some(HashMap::from([
                ("east".into(), HashSet::from(["b".into(), "a".into()])),
                ("empty".into(), HashSet::new()),
            ])),
        )
    }

    #[test]
    fn discovery_preserves_empty_clusters_and_missing_masters() {
        let rows = project_inventory(discovery()).unwrap();
        assert!(rows["empty"].is_empty());
        assert!(!rows.contains_key("unknown"));
        assert_eq!(rows["east"][0].broker_name, "a");
        assert_eq!(rows["east"][0].broker_addrs, BTreeMap::from([(2, "a:10911".into())]));
        assert_eq!(rows["east"][1].broker_name, "b");
    }

    #[test]
    fn discovery_does_not_apply_the_ha_batch_limit_to_cluster_membership() {
        let mut info = discovery();
        let members = info.cluster_addr_table.as_mut().unwrap().get_mut("east").unwrap();
        let registrations = info.broker_addr_table.as_mut().unwrap();
        for i in 0..65 {
            let name = CheetahString::from(format!("extra-{i}"));
            let addresses = HashMap::from([(0, CheetahString::from(format!("extra-{i}:10911")))]);
            members.insert(name.clone());
            registrations.insert(name.clone(), BrokerData::new("east".into(), name, addresses, None));
        }
        assert_eq!(project_inventory(info).unwrap()["east"].len(), 67);
    }

    #[test]
    fn malformed_or_ambiguous_registrations_reject_the_inventory() {
        for (id, addr) in [(0, "B:10911"), (0, "tcp://a:10911"), (u64::MAX, "a:10911")] {
            let mut info = discovery();
            let a = info.broker_addr_table.as_mut().unwrap().get_mut("a").unwrap();
            a.set_broker_addrs(HashMap::from([(id, addr.into())]));
            assert!(project_inventory(info).is_err());
        }
        let mut info = discovery();
        info.cluster_addr_table.as_mut().unwrap().remove("east");
        assert!(project_inventory(info).is_err());
        let mut info = discovery();
        info.cluster_addr_table
            .as_mut()
            .unwrap()
            .get_mut("empty")
            .unwrap()
            .insert("a".into());
        assert!(project_inventory(info).is_err());
    }

    #[test]
    fn health_compares_only_safe_version_descriptions() {
        let instance = HealthInstance {
            broker_name: "a".into(),
            broker_id: 0,
            broker_addr: "a:10911".into(),
        };
        let mut table = KVTable::default();
        table.table.insert("brokerVersion".into(), "512".into());
        assert_eq!(project_runtime(&instance, &table).version, None);
        table.table.insert("brokerVersionDesc".into(), "v5\nprivate".into());
        assert_eq!(project_runtime(&instance, &table).version, None);
        let version = rocketmq_model::version::CURRENT_VERSION.name();
        table.table.insert("brokerVersionDesc".into(), version.into());
        assert_eq!(project_runtime(&instance, &table).version.as_deref(), Some(version));
    }

    #[test]
    fn one_runtime_table_yields_only_typed_rule_inputs() {
        let instance = HealthInstance {
            broker_name: "a".into(),
            broker_id: 2,
            broker_addr: "a:10911".into(),
        };
        let mut table = KVTable::default();
        assert_eq!(project_runtime(&instance, &table).broker_active, None);
        table.table.insert("brokerActive".into(), "invalid".into());
        assert_eq!(project_runtime(&instance, &table).broker_active, None);
        table.table.insert("brokerActive".into(), "true".into());
        let unsupported = project_runtime(&instance, &table);
        assert_eq!(unsupported.broker_active, Some(true));
        assert!(unsupported.diagnostics.failed_phase_count.is_none());
        for (key, value) in [
            ("sreDiagnosticsSchemaVersion", "rocketmq.broker-diagnostics.v1"),
            ("recoveryReportAvailable", "true"),
            ("recoveryFailedPhaseCount", "3"),
            ("backgroundIndexRebuildEffectiveEnable", "true"),
            ("backgroundIndexRebuildGrayMode", "disabled"),
            ("backgroundIndexRebuildCurrentSafeOffset", "0"),
            ("backgroundIndexRebuildTargetOffset", "0"),
            ("backgroundIndexRebuildBacklogBytes", "0"),
            ("backgroundIndexRebuildRebuiltBytes", "0"),
            ("backgroundIndexRebuildRebuiltMessages", "0"),
            ("backgroundIndexRebuildFailureCount", "0"),
            ("backgroundIndexRebuildBytesPerSecond", "0"),
            ("unknownField", "private-value"),
        ] {
            table.table.insert(key.into(), value.into());
        }
        for (state, expected) in [("failed", Some(true)), ("retrying", Some(false)), ("future", None)] {
            table.table.insert("backgroundIndexRebuildState".into(), state.into());
            let row = project_runtime(&instance, &table);
            assert_eq!(row.broker_active, Some(true));
            assert_eq!(row.diagnostics.broker_id, 2);
            assert_eq!(row.diagnostics.failed_phase_count, Some(3));
            assert_eq!(row.diagnostics.index_rebuild_failed, expected);
            let recorded = serde_json::to_string(&row).unwrap();
            assert!(!recorded.contains("private-value"));
            assert!(!recorded.contains("a:10911"));
        }
    }
}
