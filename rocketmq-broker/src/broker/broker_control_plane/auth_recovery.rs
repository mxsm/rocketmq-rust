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

//! Cold election admission for Controller-mode authenticated replication.
//!
//! The Controller retains the last ISR and master epoch even when it clears
//! the master id. A local record is usable only in that exact group and term,
//! after reloading the two Topic versions and the durable user/ACL snapshot.
//! It never restores a lease, a publication revision or any replica ACK.

use std::collections::HashSet;
use std::io::Read;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::Weak;

use cheetah_string::CheetahString;
use rocketmq_auth::AuthReplicaChannel;
use rocketmq_auth::AuthRuntime;
use rocketmq_model::common::broker::broker_identity::BrokerIdentity;
use rocketmq_protocol::protocol::body::broker_replicas_info::ReplicasInfo;
use rocketmq_protocol::protocol::DataVersion;
use rocketmq_runtime::BlockingExecutor;
use rocketmq_runtime::ChildServiceContext;
use rocketmq_runtime::LocalMetadataFileSystem;
use rocketmq_runtime::MetadataFileSystem;
use rocketmq_store::BrokerReplicationStore;
use serde::Deserialize;
use serde::Serialize;
use tokio::sync::Mutex;

use super::BrokerControllerRuntime;
use super::BrokerControllerState;
use crate::topic::manager::topic_config_manager::TopicConfigManager;
use crate::topic::manager::topic_queue_mapping_manager::TopicQueueMappingManager;

#[derive(Default)]
pub(super) struct RecoveryConfig {
    auth: OnceLock<AuthRecovery>,
    topics: OnceLock<TopicRecovery>,
}

struct AuthRecovery {
    runtime: Weak<AuthRuntime>,
    channel: AuthReplicaChannel,
    cluster: CheetahString,
    group: CheetahString,
    io: BlockingExecutor,
    serialize: Arc<Mutex<()>>,
}

struct TopicRecovery {
    topics: Weak<TopicConfigManager>,
    mapping: Weak<TopicQueueMappingManager>,
}

impl TopicRecovery {
    fn versions(&self) -> Option<(DataVersion, DataVersion)> {
        Some((
            self.topics.upgrade()?.data_version(),
            self.mapping.upgrade()?.data_version(),
        ))
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Evidence {
    cluster: CheetahString,
    group: CheetahString,
    broker: u64,
    address: CheetahString,
    master: u64,
    master_address: CheetahString,
    epoch: i32,
    versions: (DataVersion, DataVersion),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Candidate {
    FirstElection,
    Recovered { epoch: i32, was_master: bool },
}

impl Candidate {
    pub(super) fn heartbeat_epoch(self) -> Option<i32> {
        match self {
            Self::FirstElection => None,
            Self::Recovered { epoch, .. } => Some(epoch),
        }
    }

    fn permits(self, assigned_epoch: i32) -> bool {
        match self {
            Self::FirstElection => assigned_epoch == 1,
            Self::Recovered { epoch, was_master } => {
                (was_master && assigned_epoch == epoch) || epoch.checked_add(1) == Some(assigned_epoch)
            }
        }
    }
}

impl Evidence {
    fn candidate(&self, info: &ReplicasInfo) -> Option<Candidate> {
        let group = self.group.as_str();
        let (master, address) = (info.get_master_broker_id(), info.get_master_address());
        let retained = master == self.master && address == self.master_address.as_str();
        let cleared = master == 0 && address.is_empty();
        if self.broker == 0
            || self.master == 0
            || self.address.is_empty()
            || self.master_address.is_empty()
            || self.epoch <= 0
            || info.get_master_epoch() != self.epoch
            || info.get_sync_state_set_epoch() <= 0
            || !(retained || cleared)
            || !info.is_exist_in_sync(group, self.broker, self.address.as_str())
            || !info.is_exist_in_sync(group, self.master, self.master_address.as_str())
        {
            return None;
        }
        // The local "alive" bit already includes store readiness. Requiring it
        // here would prevent the first survivor of an outage from recovering.
        // While a different primary is ready, a restart must instead pull its
        // latest publication, even if the local record has the same epoch.
        if retained
            && self.master != self.broker
            && info
                .get_in_sync_replicas()
                .iter()
                .any(|member| member.get_broker_id() == self.master && member.get_alive())
        {
            return None;
        }
        let mut ids = HashSet::new();
        let mut addresses = HashSet::new();
        for member in info
            .get_in_sync_replicas()
            .iter()
            .chain(info.get_not_in_sync_replicas())
        {
            if member.get_broker_name().as_str() != group
                || !ids.insert(member.get_broker_id())
                || !addresses.insert(member.get_broker_address())
            {
                return None;
            }
        }
        Some(Candidate::Recovered {
            epoch: self.epoch,
            was_master: self.broker == self.master,
        })
    }
}

fn record_path(configured: &str) -> Option<PathBuf> {
    let configured = configured.trim();
    if configured.is_empty() {
        return None;
    }
    // Match the local user and ACL providers' directory selection.
    let mut root = PathBuf::from(configured);
    if root.extension().is_some() {
        root.set_extension("");
    }
    Some(root.join("auth-recovery.v1"))
}

impl AuthRecovery {
    async fn read(&self) -> Option<Option<Vec<u8>>> {
        let path = record_path(self.runtime.upgrade()?.config().auth_config_path.as_str())?;
        let guard = self.serialize.clone().lock_owned().await;
        self.io
            .spawn_io("broker.auth.read-recovery", move || {
                let _guard = guard;
                let file = match std::fs::File::open(path) {
                    Ok(file) => file,
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
                    Err(error) => return Err(error),
                };
                let mut bytes = Vec::new();
                // More than the largest sealed record. The channel validates exact bounds.
                file.take(16 * 1024).read_to_end(&mut bytes)?;
                Ok(Some(bytes))
            })
            .await
            .ok()?
            .ok()
    }

    async fn write(&self, record: Vec<u8>) -> Option<()> {
        let path = record_path(self.runtime.upgrade()?.config().auth_config_path.as_str())?;
        let guard = self.serialize.clone().lock_owned().await;
        self.io
            .spawn_io("broker.auth.persist-recovery", move || {
                // A cancelled caller must not let a later revision race the outstanding rename.
                let _guard = guard;
                LocalMetadataFileSystem.persist_atomic(&path, &record)
            })
            .await
            .ok()?
            .ok()
    }
}

impl BrokerControllerState {
    pub(crate) fn configure_auth_recovery(
        &self,
        context: &ChildServiceContext,
        runtime: &Arc<AuthRuntime>,
        channel: &AuthReplicaChannel,
        identity: &BrokerIdentity,
    ) {
        self.auth_recovery.auth.get_or_init(|| AuthRecovery {
            runtime: Arc::downgrade(runtime),
            channel: channel.clone(),
            cluster: identity.broker_cluster_name.clone(),
            group: identity.broker_name.clone(),
            io: context.metadata_io().clone(),
            serialize: Arc::default(),
        });
    }

    pub(crate) fn configure_auth_topic_recovery(
        &self,
        topics: &Arc<TopicConfigManager>,
        mapping: &Arc<TopicQueueMappingManager>,
    ) {
        self.auth_recovery.topics.get_or_init(|| TopicRecovery {
            topics: Arc::downgrade(topics),
            mapping: Arc::downgrade(mapping),
        });
    }

    /// Called under the operation gate after all four metadata files are
    /// confirmed, before publishing a revision or acknowledging installation.
    pub(crate) async fn persist_auth_evidence(
        &self,
        master: u64,
        epoch: i32,
        snapshot: &[u8],
        versions: &(DataVersion, DataVersion),
    ) -> Option<()> {
        let auth = self.auth_recovery.auth.get()?;
        let topics = self.auth_recovery.topics.get()?;
        let manager = self.auth_assignment()?;
        if manager.master_broker_id() != Some(master)
            || manager.master_epoch() != epoch
            || epoch <= 0
            || &topics.versions()? != versions
        {
            return None;
        }
        let evidence = Evidence {
            cluster: auth.cluster.clone(),
            group: auth.group.clone(),
            broker: manager.broker_controller_id(),
            address: manager.broker_address().clone(),
            master,
            master_address: manager.master_address()?.clone(),
            epoch,
            versions: versions.clone(),
        };
        let record = auth
            .channel
            .seal_local_recovery(&serde_json::to_vec(&evidence).ok()?, snapshot)
            .ok()?;
        auth.write(record).await?;
        (topics.versions()? == evidence.versions).then_some(())
    }

    pub(super) fn needs_auth_recovery(&self) -> bool {
        self.auth_recovery.auth.get().is_some() && self.metadata.lock().awaiting_auth_snapshot()
    }

    pub(super) fn auth_candidate(&self) -> Option<Candidate> {
        self.metadata.lock().auth_sync.as_ref()?.recovery
    }

    pub(super) fn permits_initial_master(&self, master: Option<u64>, epoch: Option<i32>) -> bool {
        if self.auth_recovery.auth.get().is_none() {
            return true;
        }
        let metadata = self.metadata.lock();
        let Some(manager) = &metadata.replicas else {
            return false;
        };
        if !metadata.awaiting_auth_snapshot() || master != Some(manager.broker_controller_id()) {
            return true;
        }
        metadata
            .auth_sync
            .as_ref()
            .and_then(|sync| sync.recovery)
            .zip(epoch)
            .is_some_and(|(candidate, epoch)| candidate.permits(epoch))
    }

    async fn verify_record(&self, info: &ReplicasInfo, broker: u64, address: &CheetahString) -> Option<Candidate> {
        let auth = self.auth_recovery.auth.get()?;
        let Some(record) = auth.read().await? else {
            // Only a genuinely new Controller group can elect its first master
            // without a previous publication. A lost Controller is not a fresh group.
            return (info.get_master_epoch() == 0
                && info.get_master_broker_id() == 0
                && info.get_master_address().is_empty()
                && info.get_in_sync_replicas().is_empty()
                && info.is_exist_in_not_sync(auth.group.as_str(), broker, address.as_str()))
            .then_some(Candidate::FirstElection);
        };
        let runtime = auth.runtime.upgrade()?;
        let registry = runtime.provider_registry();
        let snapshot = registry.capture_durable_replica_snapshot(runtime.config()).await.ok()?;
        let evidence: Evidence =
            serde_json::from_slice(&auth.channel.open_local_recovery(&record, &snapshot).ok()?).ok()?;
        if evidence.cluster != auth.cluster
            || evidence.group != auth.group
            || evidence.broker != broker
            || &evidence.address != address
            || evidence.versions != self.auth_recovery.topics.get()?.versions()?
        {
            return None;
        }
        evidence.candidate(info)
    }
}

impl<MS: BrokerReplicationStore> BrokerControllerRuntime<MS> {
    pub(super) async fn prepare_auth_election(&self, leader: &CheetahString) -> Option<Candidate> {
        if !self.controller.needs_auth_recovery() {
            return None;
        }
        let auth = self.controller.auth_recovery.auth.get()?;
        let table = self
            .broker_outer_api
            .auth_replica_membership(leader, auth.group.as_str())
            .await?;
        let info = table.get_replicas_info_table().get(auth.group.as_str())?;
        let _operation = self.controller.lock_operation().await;
        let manager = self.controller.replicas_snapshot()?;
        if !self.controller.needs_auth_recovery()
            || manager.controller_leader_address()? != leader
            || (manager.master_broker_id().is_some() && manager.master_epoch() != info.get_master_epoch())
        {
            return None;
        }
        let candidate = self
            .controller
            .verify_record(info, manager.broker_controller_id(), manager.broker_address())
            .await;
        let mut metadata = self.controller.metadata.lock();
        metadata.auth_sync.as_mut()?.recovery = candidate;
        candidate
    }
}

#[cfg(test)]
mod tests {
    use rocketmq_auth::AuthConfig;
    use rocketmq_auth::AuthRuntimeBuilder;
    use rocketmq_protocol::protocol::body::broker_replicas_info::ReplicaIdentity;
    use rocketmq_store::MessageStoreConfig;

    use super::*;
    use crate::config::broker_config::BrokerConfig;
    use crate::controller::replicas_manager::ReplicasManager;

    fn retained_isr() -> ReplicasInfo {
        ReplicasInfo::new(
            0,
            "",
            7,
            12,
            vec![
                ReplicaIdentity::new("group", 1, "primary"),
                ReplicaIdentity::new("group", 2, "replica"),
            ],
            vec![],
        )
    }

    fn evidence() -> Evidence {
        Evidence {
            cluster: "cluster".into(),
            group: "group".into(),
            broker: 2,
            address: "replica".into(),
            master: 1,
            master_address: "primary".into(),
            epoch: 7,
            versions: Default::default(),
        }
    }

    #[test]
    fn cold_election_keeps_the_last_isr_when_the_previous_master_is_offline() {
        let mut evidence = evidence();
        let mut info = retained_isr();
        let replica = evidence.candidate(&info).unwrap();
        assert_eq!(replica.heartbeat_epoch(), Some(7));
        assert!(!replica.permits(7));
        assert!(replica.permits(8));
        assert!(!replica.permits(9));
        info.set_master_broker_id(1);
        info.set_master_address("primary");
        assert_eq!(evidence.candidate(&info), Some(replica));
        let mut members = info.get_in_sync_replicas().clone();
        members[0].set_alive(true);
        info.set_in_sync_replicas(members);
        assert!(evidence.candidate(&info).is_none());

        evidence.broker = 1;
        evidence.address = "primary".into();
        let incumbent = evidence.candidate(&info).unwrap();
        assert!(incumbent.permits(7));
        assert!(incumbent.permits(8));
        assert!(!incumbent.permits(9));
        info.set_master_epoch(9);
        assert!(evidence.candidate(&info).is_none());
    }

    #[test]
    fn cold_election_rejects_removed_reassigned_or_ambiguous_members() {
        let evidence = evidence();
        let mut info = retained_isr();
        info.set_master_broker_id(2);
        info.set_master_address("replica");
        assert!(evidence.candidate(&info).is_none());

        let mut info = retained_isr();
        info.set_not_in_sync_replicas(vec![ReplicaIdentity::new("group", 2, "elsewhere")]);
        assert!(evidence.candidate(&info).is_none());
        info.set_in_sync_replicas(vec![ReplicaIdentity::new("group", 1, "primary")]);
        assert!(evidence.candidate(&info).is_none());
        info.set_not_in_sync_replicas(vec![]);
        info.set_in_sync_replicas(vec![
            ReplicaIdentity::new("group", 1, "primary"),
            ReplicaIdentity::new("group", 2, "elsewhere"),
        ]);
        assert!(evidence.candidate(&info).is_none());
    }

    #[tokio::test]
    async fn cold_election_rechecks_durable_metadata_without_granting_authority() {
        let dir = tempfile::tempdir().unwrap();
        let mut broker = BrokerConfig::default();
        broker.broker_identity.broker_cluster_name = "cluster".into();
        broker.broker_identity.broker_name = "group".into();
        broker.broker_identity.broker_id = 2;
        let store = MessageStoreConfig {
            store_path_root_dir: dir.path().to_string_lossy().into_owned().into(),
            ..Default::default()
        };
        let config = AuthConfig {
            auth_config_path: dir.path().join("auth.json").to_string_lossy().into_owned().into(),
            ..Default::default()
        };
        let context = crate::test_service_context("broker.auth-recovery");
        let topics = Arc::new(TopicConfigManager::new(&broker, &store, false, None));
        let mappings = Arc::new(TopicQueueMappingManager::new(Arc::new(broker.clone())));
        let setup = |runtime: &Arc<AuthRuntime>| {
            let state = BrokerControllerState::default();
            state.enable_auth_sync();
            state.install(ReplicasManager::new(&broker, &store, "replica".into()));
            state.configure_auth_topic_recovery(&topics, &mappings);
            state.configure_auth_recovery(
                &context,
                runtime,
                &AuthReplicaChannel::new(&[3; 32]).unwrap(),
                &broker.broker_identity,
            );
            state
        };
        let runtime = Arc::new(
            AuthRuntimeBuilder::new(config.clone(), context.component("initial"))
                .build()
                .await
                .unwrap(),
        );
        let state = setup(&runtime);
        let info = retained_isr();
        let address = CheetahString::from_static_str("replica");
        assert_eq!(state.verify_record(&info, 2, &address).await, None);
        assert!(!state.permits_initial_master(Some(2), Some(7)));
        let first = ReplicasInfo::new(0, "", 0, 0, vec![], vec![ReplicaIdentity::new("group", 2, "replica")]);
        assert_eq!(
            state.verify_record(&first, 2, &address).await,
            Some(Candidate::FirstElection)
        );
        state
            .with_replicas_mut(|manager| {
                manager.change_broker_role(
                    Some("controller".into()),
                    Some(1),
                    Some("primary".into()),
                    Some(7),
                    Some(12),
                    Some(&[1, 2].into_iter().collect()),
                )
            })
            .unwrap()
            .unwrap();
        let snapshot = runtime
            .provider_registry()
            .capture_durable_replica_snapshot(&config)
            .await
            .unwrap();
        let versions = state.auth_recovery.topics.get().unwrap().versions().unwrap();
        let mut stale = versions.clone();
        stale.1.next_version_with_timestamp(1, 2);
        assert!(state.persist_auth_evidence(1, 7, &snapshot, &stale).await.is_none());
        assert!(state.persist_auth_evidence(1, 6, &snapshot, &versions).await.is_none());
        let path = record_path(config.auth_config_path.as_str()).unwrap();
        std::fs::create_dir_all(&path).unwrap();
        assert!(state.persist_auth_evidence(1, 7, &snapshot, &versions).await.is_none());
        std::fs::remove_dir(&path).unwrap();
        state.persist_auth_evidence(1, 7, &snapshot, &versions).await.unwrap();
        runtime.shutdown().await.unwrap();

        let runtime = Arc::new(
            AuthRuntimeBuilder::new(config, context.component("restart"))
                .build()
                .await
                .unwrap(),
        );
        let state = setup(&runtime);
        let candidate = state.verify_record(&info, 2, &address).await.unwrap();
        assert_eq!(state.verify_record(&first, 2, &address).await, None);
        assert_eq!(state.verify_record(&info, 1, &address).await, None);
        state.metadata.lock().auth_sync.as_mut().unwrap().recovery = Some(candidate);
        assert!(state.permits_initial_master(Some(2), Some(8)));
        assert!(!state.permits_initial_master(Some(2), Some(7)));
        assert!(!state.auth_replica_ready());
        assert!(!state.auth_write_authorized(8));
        assert!(!state.heartbeat_with_auth_ready().unwrap().1);

        let previous = mappings.data_version();
        *mappings.data_version.lock() = DataVersion::with_values(1, 2, 3);
        assert_eq!(state.verify_record(&info, 2, &address).await, None);
        *mappings.data_version.lock() = previous;
        std::fs::write(path, b"partial").unwrap();
        assert_eq!(state.verify_record(&info, 2, &address).await, None);
        runtime.shutdown().await.unwrap();
    }
}
