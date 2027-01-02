// Copyright 2023 The RocketMQ Rust Authors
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

use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::sync::Weak;
use std::time::Duration;

#[cfg(test)]
use std::future::Future;
#[cfg(test)]
use std::pin::Pin;

use cheetah_string::CheetahString;

use parking_lot::lock_api::MappedRwLockWriteGuard;
use parking_lot::Mutex;
use parking_lot::RawRwLock;
use parking_lot::RwLock;
use rocketmq_model::common::mix_all::MASTER_ID;
use rocketmq_protocol::protocol::body::broker_body::broker_member_group::BrokerMemberGroup;
use rocketmq_runtime::BlockingExecutor;
use rocketmq_runtime::MetadataIoActor;
use rocketmq_store::BrokerReplicationStore;
use rocketmq_store::EpochLog;
use rocketmq_store::EpochStart;
#[cfg(test)]
use rocketmq_store::StoreError;
use tokio::sync::watch;
use tokio::sync::Mutex as TokioMutex;
use tracing::warn;

use crate::broker::broker_pre_online_capability::BrokerOnlineRoleState;
use crate::broker::broker_pre_online_capability::BrokerRegistrationCapability;
use crate::broker::broker_pre_online_capability::BrokerSpecialServiceCapability;
use crate::broker::broker_runtime_config_state::BrokerRuntimeConfigState;
use crate::controller::replicas_manager::BrokerReplicaRole;
use crate::controller::replicas_manager::ReplicasManager;
use crate::failover::escape_bridge_capability::EscapeBridgePolicyState;
use crate::failover::escape_bridge_capability::EscapeBridgeStoreCapability;
use crate::failover::escape_bridge_capability::MasterLog;
use crate::out_api::broker_outer_api::BrokerOuterAPI;
use crate::processor::pop_message_processor::capability::PopPolicyState;
use crate::processor::pull_message_processor::capability::PullMessagePolicyState;
use crate::processor::send_message_processor::capability::SendMessagePolicyState;
use crate::slave::slave_synchronize::SlaveMasterAddress;
use crate::topic::manager::topic_config_manager::TopicConfigManager;

mod auth_lease;
mod auth_recovery;
mod auth_sync;
mod bootstrap;
pub(crate) mod sync_state_set;

#[cfg(test)]
pub(crate) type ControllerStoreRoleAction =
    Arc<dyn Fn() -> Pin<Box<dyn Future<Output = Result<bool, StoreError>> + Send>> + Send + Sync>;

/// How often a replica asks a new master for its log, and how long it waits in between. The
/// master answers without its new term until its own promotion is done, which waits up to
/// 30 seconds for what it replicated to be dispatched.
const MASTER_LOG_ATTEMPTS: u32 = 400;
const MASTER_LOG_RETRY_DELAY: Duration = Duration::from_millis(100);
const MASTER_LOG_TIMEOUT_MILLIS: u64 = 3_000;
/// Failed requests a replica puts up with: a master that does not answer at all is not busy.
const MASTER_LOG_FAILURES: u32 = 5;

/// Keep admission decisions and the Controller view they refer to under the same short lock.
#[derive(Default)]
struct ControllerMetadata {
    replicas: Option<ReplicasManager>,
    auth_sync: Option<auth_sync::AuthSync>,
    auth_lease: Option<auth_lease::AuthWriteLease>,
}

/// Shared controller state with a separate asynchronous operation gate.
///
/// The parking-lot mutex protects only short, synchronous ReplicasManager
/// decisions. Network, Store and lifecycle awaits must use `operation_gate`
/// for serialization and release the state guard before awaiting.
#[derive(Clone, Default)]
pub(crate) struct BrokerControllerState {
    metadata: Arc<Mutex<ControllerMetadata>>,
    auth_changes: watch::Sender<u64>,
    auth_recovery: Arc<auth_recovery::RecoveryConfig>,
    // Serialize a metadata writer with Controller admission, never with the polls it waits for.
    auth_write_gate: Arc<TokioMutex<()>>,
    operation_gate: Arc<TokioMutex<()>>,
}

impl BrokerControllerState {
    pub(crate) fn install(&self, replicas_manager: ReplicasManager) {
        let mut metadata = self.metadata.lock();
        metadata.replicas = Some(replicas_manager);
        metadata.auth_lease = None;
        if let Some(auth_sync) = metadata.auth_sync.as_mut() {
            *auth_sync = Default::default();
            drop(metadata);
            self.notify_auth_change();
        }
    }

    pub(crate) fn is_initialized(&self) -> bool {
        self.metadata.lock().replicas.is_some()
    }

    pub(crate) fn replicas_snapshot(&self) -> Option<ReplicasManager> {
        self.metadata.lock().replicas.clone()
    }

    pub(crate) fn with_replicas_mut<T>(&self, operation: impl FnOnce(&mut ReplicasManager) -> T) -> Option<T> {
        let mut metadata = self.metadata.lock();
        let ControllerMetadata {
            replicas,
            auth_sync,
            auth_lease,
        } = &mut *metadata;
        let manager = replicas.as_mut()?;
        let authority = manager.write_authority();
        let broker_id = manager.broker_controller_id();
        let set_epoch = manager.sync_state_set_epoch();
        let result = operation(manager);
        let authority_changed = authority != manager.write_authority() || broker_id != manager.broker_controller_id();
        if authority_changed {
            *auth_lease = None;
        }
        if let Some(sync) = auth_sync {
            if authority_changed {
                *sync = Default::default();
            } else if set_epoch != manager.sync_state_set_epoch() {
                sync.membership_changed(manager);
            } else {
                return Some(result);
            }
            drop(metadata);
            self.notify_auth_change();
        }
        Some(result)
    }

    pub(crate) async fn lock_operation(&self) -> tokio::sync::MutexGuard<'_, ()> {
        self.operation_gate.lock().await
    }
}

/// Shared broker-member table used by background membership sync and Admin
/// lock/unlock requests.
#[derive(Clone)]
pub(crate) struct BrokerMembershipState {
    current: Arc<RwLock<BrokerMemberGroup>>,
    operation_gate: Arc<TokioMutex<()>>,
}

impl BrokerMembershipState {
    pub(crate) fn new(initial: BrokerMemberGroup) -> Self {
        Self {
            current: Arc::new(RwLock::new(initial)),
            operation_gate: Arc::new(TokioMutex::new(())),
        }
    }

    pub(crate) fn snapshot(&self) -> BrokerMemberGroup {
        self.current.read().clone()
    }

    pub(crate) fn write(&self) -> MappedRwLockWriteGuard<'_, RawRwLock, BrokerMemberGroup> {
        parking_lot::RwLockWriteGuard::map(self.current.write(), |current| current)
    }

    pub(crate) fn publish(&self, broker_member_group: BrokerMemberGroup) {
        *self.current.write() = broker_member_group;
    }

    async fn lock_operation(&self) -> tokio::sync::MutexGuard<'_, ()> {
        self.operation_gate.lock().await
    }
}

/// Explicit controller and membership control-plane capability.
///
/// This owner contains only the state and services needed for role transitions;
/// it never retains `BrokerRuntimeState`.
pub(crate) struct BrokerControllerRuntime<MS: BrokerReplicationStore> {
    controller: BrokerControllerState,
    membership: BrokerMembershipState,
    config: BrokerRuntimeConfigState,
    role_state: Arc<BrokerOnlineRoleState>,
    store: EscapeBridgeStoreCapability<MS>,
    special_services: BrokerSpecialServiceCapability<MS>,
    registration: BrokerRegistrationCapability,
    broker_addr: CheetahString,
    slave_master_addr: Arc<SlaveMasterAddress>,
    broker_outer_api: BrokerOuterAPI,
    shutdown: Arc<std::sync::atomic::AtomicBool>,
    topic_config_manager: Weak<TopicConfigManager>,
    send_policy: SendMessagePolicyState,
    pull_policy: PullMessagePolicyState,
    pop_policy: PopPolicyState,
    escape_policy: EscapeBridgePolicyState,
    metadata_io: Option<MetadataIoActor>,
    blocking: BlockingExecutor,
    #[cfg(test)]
    store_role_action: Arc<Mutex<Option<ControllerStoreRoleAction>>>,
}

impl<MS: BrokerReplicationStore> BrokerControllerRuntime<MS> {
    #[allow(
        clippy::too_many_arguments,
        reason = "the composition root lists the complete controller boundary"
    )]
    pub(crate) fn new(
        controller: BrokerControllerState,
        membership: BrokerMembershipState,
        config: BrokerRuntimeConfigState,
        role_state: Arc<BrokerOnlineRoleState>,
        store: EscapeBridgeStoreCapability<MS>,
        special_services: BrokerSpecialServiceCapability<MS>,
        registration: BrokerRegistrationCapability,
        broker_addr: CheetahString,
        slave_master_addr: Arc<SlaveMasterAddress>,
        broker_outer_api: BrokerOuterAPI,
        shutdown: Arc<std::sync::atomic::AtomicBool>,
        topic_config_manager: &Arc<TopicConfigManager>,
        send_policy: SendMessagePolicyState,
        pull_policy: PullMessagePolicyState,
        pop_policy: PopPolicyState,
        escape_policy: EscapeBridgePolicyState,
        metadata_io: Option<MetadataIoActor>,
        blocking: BlockingExecutor,
    ) -> Self {
        Self {
            controller,
            membership,
            config,
            role_state,
            store,
            special_services,
            registration,
            broker_addr,
            slave_master_addr,
            broker_outer_api,
            shutdown,
            topic_config_manager: Arc::downgrade(topic_config_manager),
            send_policy,
            pull_policy,
            pop_policy,
            escape_policy,
            metadata_io,
            blocking,
            #[cfg(test)]
            store_role_action: Arc::new(Mutex::new(None)),
        }
    }

    #[cfg(test)]
    pub(crate) fn set_store_role_action_for_test(&self, action: ControllerStoreRoleAction) {
        *self.store_role_action.lock() = Some(action);
    }

    #[cfg(test)]
    pub(crate) async fn await_runtime_config_permit_for_test(&self) {
        drop(self.config.lock_mutation().await);
    }

    pub(crate) fn controller_initialized(&self) -> bool {
        self.controller.is_initialized()
    }

    pub(crate) fn replicas_snapshot(&self) -> Option<ReplicasManager> {
        self.controller.replicas_snapshot()
    }

    pub(crate) async fn change_special_service_status(&self, should_start: bool) {
        let _ = self.special_services.change_status(should_start).await;
    }

    pub(crate) fn update_slave_master_addr(&self, address: Option<&CheetahString>) {
        self.slave_master_addr.store(address);
    }

    pub(crate) fn min_broker_id(&self) -> u64 {
        self.role_state.min_broker_id()
    }

    #[allow(
        clippy::too_many_arguments,
        reason = "preserves the controller notification protocol"
    )]
    /// What the master of `master_epoch` reports of its CommitLog, once it took that term up.
    ///
    /// With auth sync the master can temporarily refuse this RPC until its first lease.
    /// Only the legacy path may proceed from its own end without the master's history.
    async fn fetch_master_log(
        &self,
        master_address: &CheetahString,
        master_epoch: i32,
        require_exact_epoch: bool,
    ) -> Option<MasterLog> {
        let mut failures = 0;
        for _ in 0..MASTER_LOG_ATTEMPTS {
            if self.shutdown.load(Ordering::Acquire) {
                return None;
            }
            match self
                .broker_outer_api
                .get_broker_epoch_cache(master_address, MASTER_LOG_TIMEOUT_MILLIS)
                .await
            {
                Ok(cache) => {
                    let epochs = EpochLog::new(
                        cache
                            .get_epoch_list()
                            .iter()
                            .map(|entry| EpochStart {
                                epoch: entry.get_epoch(),
                                start_offset: entry.get_start_offset(),
                            })
                            .collect(),
                    );
                    if epochs
                        .last_epoch()
                        .is_some_and(|epoch| epoch == master_epoch || (!require_exact_epoch && epoch > master_epoch))
                    {
                        return Some(MasterLog {
                            epochs,
                            end_offset: i64::try_from(cache.get_max_offset()).unwrap_or(i64::MAX),
                        });
                    }
                }
                Err(_) => {
                    failures += 1;
                    if failures >= MASTER_LOG_FAILURES {
                        break;
                    }
                }
            }
            tokio::time::sleep(MASTER_LOG_RETRY_DELAY).await;
        }
        if require_exact_epoch {
            warn!(
                master_epoch,
                "Deferring replica admission until the master epoch log is available"
            );
        } else {
            warn!(%master_address, master_epoch, "joining a master without its log; a replica ahead of it stays ahead");
        }
        None
    }

    pub(crate) async fn apply_controller_role_change(
        &self,
        controller_leader_address: Option<CheetahString>,
        new_master_broker_id: Option<u64>,
        new_master_address: Option<CheetahString>,
        new_master_epoch: Option<i32>,
        sync_state_set_epoch: Option<i32>,
        sync_state_set: std::collections::HashSet<i64>,
    ) -> crate::broker_error::BrokerResult<bool> {
        let _operation_guard = self.controller.lock_operation().await;
        // Notifications, registration and elections all reach this boundary. A
        // retained master id alone is not proof that its local files survived.
        if !self
            .controller
            .permits_initial_master(new_master_broker_id, new_master_epoch)
        {
            return Ok(false);
        }
        let (mut role_change_report, controller_broker_id) = self
            .controller
            .with_replicas_mut(|replicas_manager| {
                replicas_manager
                    .change_broker_role(
                        controller_leader_address,
                        new_master_broker_id,
                        new_master_address,
                        new_master_epoch,
                        sync_state_set_epoch,
                        Some(&sync_state_set),
                    )
                    .map(|role_change_report| (role_change_report, replicas_manager.broker_controller_id()))
            })
            .ok_or_else(|| {
                crate::broker_error::invalid_argument(
                    "controller mode role change received before replicas manager initialization",
                )
            })??;

        // Controller metadata can arrive before Store initialization. The legacy
        // root path treated that window as a no-op and still advanced control-plane
        // state, so keep the extracted boundary compatible. Sync state sets hold
        // Controller-assigned broker ids, so the Store must know this broker by that
        // id even when promotion reports `MASTER_ID` as its role id.
        let _ = self
            .store
            .sync_controller_sync_state_set(controller_broker_id as i64, &role_change_report.sync_state_set);
        let auth_sync = self
            .controller
            .begin_auth_role(&mut role_change_report, new_master_epoch);
        let Some(role) = role_change_report.role else {
            return Ok(true);
        };

        // Revoke old authority before waiting for config serialization. Store
        // remains fail-closed until the role transition finishes and a
        // quorum-committed heartbeat installs a lease for the new authority.
        self.controller.fence_controller_writes(&self.store);
        self.escape_policy.fence_controller_role();
        let previous_store_role = self.config.store_snapshot().broker_role;
        let target_store_role = role_change_report.target_broker_role().unwrap_or(previous_store_role);
        // Demotion publishes the non-master policy before waiting on Store.
        // Promotion keeps the old non-master policy until Store accepts the
        // role, while the write fence prevents premature master writes.
        let generation = if role == BrokerReplicaRole::Slave {
            Some(
                self.commit_controller_role_generation(role_change_report.local_broker_id, target_store_role)
                    .await?,
            )
        } else {
            None
        };

        // After the fence: this waits for the new master to finish its own promotion.
        let master_log = match role_change_report.slave_master_address() {
            Some(master_address) => {
                let log = self
                    .fetch_master_log(master_address, role_change_report.master_epoch, auth_sync)
                    .await;
                if auth_sync && log.is_none() {
                    // A partial epoch history can prevent the previous master rejoining
                    // after a later failover. Retry on the next Controller refresh.
                    return Ok(false);
                }
                log
            }
            None => None,
        };

        #[cfg(test)]
        let store_role_action = self.store_role_action.lock().clone();
        #[cfg(test)]
        let role_applied = match store_role_action {
            Some(action) => action().await,
            None => {
                self.store
                    .apply_controller_role(
                        previous_store_role,
                        role,
                        role_change_report.local_broker_id,
                        role_change_report.slave_master_address(),
                        role_change_report.master_epoch,
                        master_log.as_ref(),
                    )
                    .await
            }
        }
        .map_err(|error| crate::broker_error::internal("apply controller role to message store", error))?;
        #[cfg(not(test))]
        let role_applied = self
            .store
            .apply_controller_role(
                previous_store_role,
                role,
                role_change_report.local_broker_id,
                role_change_report.slave_master_address(),
                role_change_report.master_epoch,
                master_log.as_ref(),
            )
            .await
            .map_err(|error| crate::broker_error::internal("apply controller role to message store", error))?;
        if !role_applied {
            return Ok(false);
        }

        let generation = match generation {
            Some(generation) => generation,
            None => {
                self.commit_controller_role_generation(role_change_report.local_broker_id, target_store_role)
                    .await?
            }
        };

        self.role_state.set_local_broker_id(role_change_report.local_broker_id);
        self.send_policy.update_broker_config(generation.broker());
        self.send_policy.update_message_store_config(generation.store());
        self.pull_policy.update_broker_config(generation.broker());
        self.pull_policy.update_store_config(generation.store());
        self.pop_policy.update_broker_config(generation.broker());
        self.pop_policy.update_store_config(generation.store());
        self.escape_policy.update_broker_config(generation.broker());
        self.escape_policy.update_message_store_config(generation.store());
        if let Some(topic_config_manager) = self.topic_config_manager.upgrade() {
            topic_config_manager.update_message_store_policy(generation.store());
        }

        match role {
            BrokerReplicaRole::Master => {
                self.special_services
                    .change_status(role_change_report.should_start_special_service)
                    .await?;
                self.slave_master_addr.store(None);
            }
            BrokerReplicaRole::Slave => {
                self.special_services
                    .change_status(role_change_report.should_start_special_service)
                    .await?;
                if let Some(master_address) = role_change_report.slave_master_address() {
                    self.slave_master_addr.store(Some(master_address));
                    if role_change_report.should_sync_master_online() {
                        self.on_master_online(Some(master_address.clone()), None).await;
                    }
                }
            }
        }

        self.escape_policy
            .update_controller_role(role, role_change_report.master_epoch);
        self.role_state.set_isolated(false);
        if role == BrokerReplicaRole::Master {
            self.controller.bind_auth_master(
                role_change_report.master_epoch,
                &self.store,
                &self.role_state,
                &self.shutdown,
            );
        }
        self.controller.finish_auth_role();
        if role_change_report.should_register_to_namesrv && self.registration.register().await.is_err() {
            tracing::warn!("failed to register broker after controller role transition");
        }
        Ok(true)
    }

    async fn commit_controller_role_generation(
        &self,
        local_broker_id: u64,
        target_store_role: rocketmq_model::common::broker::broker_role::BrokerRole,
    ) -> crate::broker_error::BrokerResult<Arc<crate::broker::broker_runtime_config_state::BrokerRuntimeConfigGeneration>>
    {
        let config_mutation = self.config.lock_mutation().await;
        let role_update = self
            .config
            .prepare_role_update(&config_mutation, local_broker_id, target_store_role)
            .map_err(crate::runtime_to_rocketmq_error)?;
        self.config
            .commit_under_mutation(&config_mutation, role_update)
            .map_err(crate::runtime_to_rocketmq_error)
    }

    pub(crate) async fn update_min_broker(&self, min_broker_id: u64, min_broker_addr: Option<CheetahString>) {
        let config = self.config.broker_snapshot();
        if !config.enable_slave_acting_master || config.broker_identity.broker_id == MASTER_ID {
            return;
        }
        let _operation_guard = self.membership.lock_operation().await;
        let current_min = self.role_state.min_broker_id();
        if current_min == min_broker_id {
            return;
        }
        let offline_broker_addr = if min_broker_id > current_min {
            self.role_state.min_broker_addr().await
        } else {
            None
        };
        self.on_min_broker_change(min_broker_id, min_broker_addr, offline_broker_addr, None)
            .await;
    }

    pub(crate) async fn on_min_broker_change(
        &self,
        min_broker_id: u64,
        min_broker_addr: Option<CheetahString>,
        offline_broker_addr: Option<CheetahString>,
        master_ha_addr: Option<CheetahString>,
    ) {
        let _ = self
            .role_state
            .replace_min_broker(min_broker_id, min_broker_addr.clone())
            .await;
        tracing::info!("minimum broker changed");
        let _ = self
            .special_services
            .change_status(self.role_state.local_broker_id() == min_broker_id)
            .await;
        if offline_broker_addr.is_some() && offline_broker_addr.as_ref() == self.slave_master_addr.load().as_deref() {
            self.slave_master_addr.store(None);
            let _ = self.store.update_ha_master_address("").await;
        }
        if min_broker_id == MASTER_ID && min_broker_addr.is_some() {
            self.on_master_online(min_broker_addr, master_ha_addr).await;
        }
    }

    async fn on_master_online(&self, master_addr: Option<CheetahString>, master_ha_addr: Option<CheetahString>) {
        let need_sync_master_flush_offset = self.store.master_flushed_offset().unwrap_or_default() == 0
            && self.config.store_snapshot().all_ack_in_sync_state_set;
        if master_ha_addr.is_none() || need_sync_master_flush_offset {
            match self
                .broker_outer_api
                .retrieve_broker_ha_info(master_addr.as_ref())
                .await
            {
                Ok(info) => {
                    if need_sync_master_flush_offset {
                        let _ = self.store.set_master_flushed_offset(info.master_flush_offset);
                    }
                    if master_ha_addr.is_none() {
                        if let Some(master_ha_address) = info.master_ha_address {
                            let _ = self.store.update_ha_master_address(master_ha_address.as_str()).await;
                        }
                        if let Some(master_address) = info.master_address {
                            let _ = self.store.update_logical_master_address(&master_address);
                        }
                    }
                }
                Err(_) => tracing::error!("failed to retrieve broker HA info"),
            }
        }
        if let Some(master_ha_addr) = master_ha_addr {
            let _ = self.store.update_ha_master_address(master_ha_addr.as_str()).await;
        }
        let _ = self.store.wakeup_ha_client();
    }
}

#[cfg(test)]
mod tests {
    use crate::config::broker_config::BrokerConfig;
    use cheetah_string::CheetahString;
    use rocketmq_protocol::protocol::body::broker_body::broker_member_group::BrokerMemberGroup;
    use rocketmq_store::MessageStoreConfig;

    use super::BrokerControllerState;
    use super::BrokerMembershipState;
    use crate::controller::replicas_manager::ReplicasManager;

    #[test]
    fn controller_state_owns_the_installed_replicas_manager() {
        let state = BrokerControllerState::default();
        assert!(!state.is_initialized());

        state.install(ReplicasManager::new(
            &BrokerConfig::default(),
            &MessageStoreConfig::default(),
            CheetahString::from_static_str("127.0.0.1:10911"),
        ));

        assert!(state.is_initialized());
        assert_eq!(
            state
                .replicas_snapshot()
                .expect("installed replicas manager should be available")
                .broker_address(),
            "127.0.0.1:10911"
        );
    }

    #[test]
    fn membership_clones_share_published_snapshots() {
        let state = BrokerMembershipState::new(BrokerMemberGroup::new("cluster".into(), "broker".into()));
        let observer = state.clone();
        let mut next = BrokerMemberGroup::new("cluster".into(), "broker".into());
        next.broker_addrs.insert(1, "127.0.0.1:10911".into());

        state.publish(next);

        assert_eq!(
            observer.snapshot().broker_addrs.get(&1).map(CheetahString::as_str),
            Some("127.0.0.1:10911")
        );
    }
}
