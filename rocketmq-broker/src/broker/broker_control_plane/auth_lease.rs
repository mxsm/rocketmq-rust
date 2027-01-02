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

use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Instant;

use rocketmq_model::common::mix_all::MASTER_ID;
use rocketmq_protocol::protocol::body::controller_write_lease::ControllerWriteLeaseGrant;
use rocketmq_store::BrokerReadStore;
use rocketmq_store::BrokerReplicationStore;
use rocketmq_store::PutMessagePreflight;
use rocketmq_store_api::WriteAuthority;

use super::BrokerControllerState;
use super::ControllerMetadata;
use crate::broker::broker_pre_online_capability::BrokerOnlineRoleState;
use crate::controller::write_lease::validate_grant;
use crate::failover::escape_bridge_capability::EscapeBridgeStoreCapability;

/// Created after Store completes promotion. A heartbeat must still install a lease before
/// the master can serve auth writes. The preflight observes live Store fences and shutdown
/// without retaining the Store owner.
pub(super) struct AuthWriteLease {
    authority: WriteAuthority,
    deadline: Option<Instant>,
    preflight: PutMessagePreflight,
    role: Arc<BrokerOnlineRoleState>,
    shutdown: Arc<AtomicBool>,
}

impl ControllerMetadata {
    fn local_write_authority(&self) -> Option<WriteAuthority> {
        let manager = self.replicas.as_ref()?;
        let authority = manager.write_authority()?;
        let local = manager.broker_controller_id();
        (manager.master_broker_id() == Some(local) && u64::try_from(authority.broker_id()).ok() == Some(local))
            .then_some(authority)
    }

    pub(super) fn auth_write_authorized(&self, master_epoch: i32) -> bool {
        let Some(lease) = &self.auth_lease else {
            return false;
        };
        lease.authority.master_epoch().get() == master_epoch
            && self.local_write_authority() == Some(lease.authority)
            && !lease.shutdown.load(Ordering::Acquire)
            && !lease.role.is_isolated()
            && lease.role.local_broker_id() == MASTER_ID
            && lease.preflight.is_writeable()
            && lease.deadline.is_some_and(|deadline| Instant::now() < deadline)
    }
}

impl BrokerControllerState {
    /// Recheck at each authorization boundary. Election heartbeats must be able to
    /// request the first lease before this predicate becomes true.
    pub(crate) fn auth_write_authorized(&self, master_epoch: i32) -> bool {
        self.metadata.lock().auth_write_authorized(master_epoch)
    }

    pub(super) fn bind_auth_master<MS: BrokerReplicationStore>(
        &self,
        master_epoch: i32,
        store: &EscapeBridgeStoreCapability<MS>,
        role: &Arc<BrokerOnlineRoleState>,
        shutdown: &Arc<AtomicBool>,
    ) {
        let Ok(preflight) = store.with_store(BrokerReadStore::put_message_preflight) else {
            return;
        };
        let mut metadata = self.metadata.lock();
        let Some(authority) = metadata.local_write_authority() else {
            return;
        };
        if authority.master_epoch().get() == master_epoch {
            metadata.auth_lease = Some(AuthWriteLease {
                authority,
                deadline: None,
                preflight,
                role: Arc::clone(role),
                shutdown: Arc::clone(shutdown),
            });
        }
    }

    /// Install and fence are synchronous Store state updates. Serialize them with the
    /// auth deadline so a racing failed heartbeat cannot leave one side writable.
    pub(super) fn install_write_lease<MS: BrokerReplicationStore>(
        &self,
        store: &EscapeBridgeStoreCapability<MS>,
        grant: ControllerWriteLeaseGrant,
        sent_at: Instant,
    ) -> bool {
        let mut metadata = self.metadata.lock();
        let Some(authority) = metadata.local_write_authority() else {
            return false;
        };
        // A failed promotion leaves the Controller view ahead of the Store. Never turn it
        // into a writable master by accepting a later heartbeat for that incomplete role.
        if metadata.auth_sync.is_some() && metadata.auth_lease.is_none() {
            return false;
        }
        let now = Instant::now();
        let Some((token, valid_for)) = validate_grant(grant, authority, now.saturating_duration_since(sent_at)) else {
            return false;
        };
        // Never extend the Controller budget by the time spent installing the grant in Store.
        let Some(deadline) = now.checked_add(valid_for) else {
            return false;
        };
        // A long pause can exhaust the previous grant before a failed heartbeat fences it.
        // Ordinary renewals preserve in-flight acknowledgements only across continuous authority.
        let interrupted = metadata.auth_lease.as_ref().is_some_and(|lease| {
            lease.deadline.is_some() && !metadata.auth_write_authorized(authority.master_epoch().get())
        });
        if !store.install_controller_write_lease(token, valid_for).unwrap_or(false) {
            return false;
        }
        if let Some(lease) = metadata
            .auth_lease
            .as_mut()
            .filter(|lease| lease.authority == authority)
        {
            lease.deadline = Some(deadline);
        }
        if interrupted {
            if let Some(sync) = &mut metadata.auth_sync {
                sync.revoke_acks();
            }
            drop(metadata);
            self.notify_auth_change();
        }
        true
    }

    pub(super) fn fence_controller_writes<MS: BrokerReplicationStore>(&self, store: &EscapeBridgeStoreCapability<MS>) {
        let mut metadata = self.metadata.lock();
        let _ = store.fence_controller_writes();
        if metadata
            .auth_lease
            .as_mut()
            .and_then(|lease| lease.deadline.take())
            .is_some()
        {
            if let Some(sync) = &mut metadata.auth_sync {
                sync.revoke_acks();
            }
            drop(metadata);
            self.notify_auth_change();
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use rocketmq_store::LocalFileMessageStore;
    use rocketmq_store::MessageStore;
    use rocketmq_store::MessageStoreConfig;
    use rocketmq_store::MicroBatchPolicy;
    use rocketmq_store::StoreRuntimeConfig;

    use super::*;
    use crate::config::broker_config::BrokerConfig;
    use crate::controller::replicas_manager::ReplicasManager;

    struct TestStore {
        capability: EscapeBridgeStoreCapability<MessageStore>,
        role: Arc<BrokerOnlineRoleState>,
        shutdown: Arc<AtomicBool>,
        _owner: Arc<MessageStore>,
        _root: tempfile::TempDir,
    }

    impl TestStore {
        fn new() -> Self {
            let root = tempfile::tempdir().unwrap();
            let store = LocalFileMessageStore::new(
                Arc::new(MessageStoreConfig {
                    store_path_root_dir: root.path().to_string_lossy().into_owned().into(),
                    timer_wheel_enable: false,
                    enable_controller_mode: true,
                    ..Default::default()
                }),
                MicroBatchPolicy::disabled(1).unwrap(),
                Arc::new(StoreRuntimeConfig {
                    enable_controller_mode: true,
                    ..Default::default()
                }),
                Default::default(),
                None,
                false,
                crate::test_service_context("auth-write-lease"),
            )
            .unwrap()
            .unwrap();
            let owner = Arc::new(MessageStore::local_file(store));
            let capability = EscapeBridgeStoreCapability::default();
            capability.bind_owned(&owner);
            Self {
                capability,
                role: Arc::new(BrokerOnlineRoleState::new(MASTER_ID)),
                shutdown: Arc::new(AtomicBool::new(false)),
                _owner: owner,
                _root: root,
            }
        }

        fn bind(&self, state: &BrokerControllerState) {
            let epoch = state.replicas_snapshot().unwrap().master_epoch();
            state.bind_auth_master(epoch, &self.capability, &self.role, &self.shutdown);
        }

        fn renew(&self, state: &BrokerControllerState, generation: u64) -> bool {
            state.install_write_lease(&self.capability, grant(state, generation), Instant::now())
        }
    }

    impl BrokerControllerState {
        pub(crate) fn authorize_auth_writes_for_test(&self) {
            let store = TestStore::new();
            store.bind(self);
            assert!(store.renew(self, 1));
        }
    }

    fn grant(state: &BrokerControllerState, generation: u64) -> ControllerWriteLeaseGrant {
        let authority = state.replicas_snapshot().unwrap().write_authority().unwrap();
        ControllerWriteLeaseGrant {
            broker_id: authority.broker_id(),
            master_epoch: authority.master_epoch().get(),
            generation,
            lease_duration_millis: 60_000,
            safety_margin_millis: 2_000,
        }
    }

    fn assign(state: &BrokerControllerState, master: u64, epoch: i32) {
        state
            .with_replicas_mut(|manager| {
                manager.change_broker_role(
                    Some("controller".into()),
                    Some(master),
                    Some("remote".into()),
                    Some(epoch),
                    Some(epoch),
                    Some(&[1, 2].into_iter().collect()),
                )
            })
            .unwrap()
            .unwrap();
    }

    fn master_state() -> BrokerControllerState {
        let state = BrokerControllerState::default();
        let root = tempfile::tempdir().unwrap();
        let mut broker = BrokerConfig::default();
        broker.broker_identity.broker_id = 1;
        let config = MessageStoreConfig {
            store_path_root_dir: root.path().to_string_lossy().into_owned().into(),
            ..Default::default()
        };
        state.enable_auth_sync();
        state.install(ReplicasManager::new(&broker, &config, "local".into()));
        assign(&state, 1, 1);
        state
    }

    #[test]
    fn auth_lease_requires_a_completed_promotion_and_a_store_accepted_grant() {
        let state = master_state();
        let store = TestStore::new();
        assert!(state.heartbeat_with_auth_ready().unwrap().1);
        assert!(!state.auth_replica_ready());
        assert!(!state.publish_auth_revision(1, 42));
        assert!(!state.auth_write_authorized(1));
        // The Controller view can already show the new master while Store promotion failed.
        assert!(!store.renew(&state, 1));
        assert!(!store.capability.is_local_writeable());
        assert!(!state.auth_write_authorized(1));
        store.bind(&state);
        let authority = state.replicas_snapshot().unwrap().write_authority().unwrap();
        let prior = rocketmq_store_api::WriteLeaseToken::try_new(authority, 1).unwrap();
        assert!(store
            .capability
            .install_controller_write_lease(prior, Duration::from_secs(60))
            .unwrap());
        assert!(!store.renew(&state, 1));
        assert!(!state.auth_write_authorized(1));
        let expired = Instant::now() - Duration::from_secs(59);
        assert!(!state.install_write_lease(&store.capability, grant(&state, 2), expired));
        assert!(store.renew(&state, 2));
        assert!(state.auth_write_authorized(1));
        assert!(!state.auth_write_authorized(2));
        assert!(store.renew(&state, 3));
        assert!(state.auth_write_authorized(1));
        state.metadata.lock().auth_lease.as_mut().unwrap().deadline = Some(Instant::now());
        assert!(store.capability.is_local_writeable());
        assert!(!state.auth_write_authorized(1));
    }

    #[test]
    fn auth_lease_observes_live_store_and_broker_fences() {
        let state = master_state();
        let store = TestStore::new();
        store.bind(&state);
        assert!(store.renew(&state, 1));
        assert!(state.auth_write_authorized(1));
        store.role.set_isolated(true);
        assert!(!state.auth_write_authorized(1));
        store.role.set_isolated(false);
        store.role.set_local_broker_id(1);
        assert!(!state.auth_write_authorized(1));
        store.role.set_local_broker_id(MASTER_ID);
        assert!(state.auth_write_authorized(1));
        store.capability.fence_controller_writes().unwrap();
        assert!(!state.auth_write_authorized(1));
        assert!(store.renew(&state, 2));
        let changes = state.subscribe_auth_acknowledgements();
        state.fence_controller_writes(&store.capability);
        assert!(changes.has_changed().unwrap());
        assert!(!store.capability.is_local_writeable());
        assert!(!state.auth_write_authorized(1));
        assert!(!store.renew(&state, 2));
        assert!(store.renew(&state, 3));
        assert!(state.auth_write_authorized(1));
        store.shutdown.store(true, Ordering::Release);
        assert!(!state.auth_write_authorized(1));
    }

    #[test]
    fn auth_lease_cannot_follow_a_new_authority_or_reinstalled_manager() {
        let state = master_state();
        state.authorize_auth_writes_for_test();
        assert!(state.auth_write_authorized(1));
        assign(&state, 1, 2);
        assert!(!state.auth_write_authorized(1));
        assert!(!state.auth_write_authorized(2));
        state.authorize_auth_writes_for_test();
        assert!(state.auth_write_authorized(2));
        state.install(state.replicas_snapshot().unwrap());
        assert!(!state.auth_write_authorized(2));
        state.authorize_auth_writes_for_test();
        assign(&state, 2, 3);
        let store = TestStore::new();
        store.bind(&state);
        assert!(!store.renew(&state, 1));
        assert!(!state.auth_write_authorized(3));
    }

    #[test]
    fn auth_lease_only_carries_acks_across_continuous_renewal() {
        let state = master_state();
        let store = TestStore::new();
        store.bind(&state);
        assert!(store.renew(&state, 1));
        let target = state
            .replicas_snapshot()
            .unwrap()
            .sync_state_set_report_target()
            .unwrap();
        assert!(state.publish_auth_revision(1, 42));
        assert!(state.auth_replica_ready());
        state.record_auth_ack(1, 1, 2, 42);
        assert_eq!(state.auth_acknowledged(&target, 42, 1), Some(true));
        assert!(store.renew(&state, 2));
        assert_eq!(state.auth_acknowledged(&target, 42, 1), Some(true));
        state.metadata.lock().auth_lease.as_mut().unwrap().deadline = Some(Instant::now());
        assert_eq!(state.auth_acknowledged(&target, 42, 1), None);
        assert!(!state.auth_replica_ready());
        assert!(state.heartbeat_with_auth_ready().unwrap().1);
        assert!(store.renew(&state, 3));
        assert_eq!(state.auth_acknowledged(&target, 42, 1), Some(false));
        assert!(state.publish_auth_revision(1, 42));
        state.record_auth_ack(1, 1, 2, 42);
        assert_eq!(state.auth_acknowledged(&target, 42, 1), Some(true));
        state.fence_controller_writes(&store.capability);
        assert!(store.renew(&state, 4));
        assert_eq!(state.auth_acknowledged(&target, 42, 1), Some(false));
    }
}
