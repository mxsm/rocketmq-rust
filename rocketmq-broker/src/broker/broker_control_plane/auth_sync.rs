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

//! Controller admission for authenticated metadata replication. The Controller still sees its
//! existing store-ready bit and sync-state-set protocol. The broker gates both on local evidence.

use std::collections::HashMap;
use std::collections::HashSet;
use std::time::Duration;

use tokio::time::Instant;

use tokio::sync::watch;

use super::BrokerControllerState;
use super::ControllerMetadata;
use crate::controller::replicas_manager::BrokerReplicaRole;
use crate::controller::replicas_manager::BrokerRoleChangeReport;
use crate::controller::replicas_manager::ControllerHeartbeatState;
use crate::controller::replicas_manager::ReplicasManager;
use crate::controller::replicas_manager::SyncStateSetReportTarget;

// Twelve missed polls close the data plane without blocking a promotion.
const MAX_SNAPSHOT_AGE: Duration = Duration::from_secs(3);

fn fresh(at: Instant) -> bool {
    at.elapsed() < MAX_SNAPSHOT_AGE
}

/// Reset on every change of Controller write authority, including a new term for the same master.
#[derive(Default)]
pub(super) struct AuthSync {
    pub(super) recovery: Option<super::auth_recovery::Candidate>,
    // The Controller view advances before the Store can fetch the new master's
    // epoch history. The next same-term notification must finish a deferred join.
    pending_role: Option<BrokerReplicaRole>,
    installed: bool,
    last_in_sync: Option<Instant>,
    revision: Option<u64>,
    acknowledged: HashMap<i64, Instant>,
}

impl AuthSync {
    pub(super) fn revoke_acks(&mut self) {
        self.acknowledged.clear();
    }

    pub(super) fn membership_changed(&mut self, manager: &ReplicasManager) {
        self.revoke_acks();
        if i64::try_from(manager.broker_controller_id()).is_ok_and(|id| !manager.sync_state_set().contains(&id)) {
            self.last_in_sync = None;
        }
    }

    fn acknowledged(&self, id: &i64) -> bool {
        self.acknowledged.get(id).copied().is_some_and(fresh)
    }
}

impl ControllerMetadata {
    pub(super) fn awaiting_auth_snapshot(&self) -> bool {
        let (Some(sync), Some(manager)) = (&self.auth_sync, &self.replicas) else {
            return false;
        };
        // Registration can name a recently lost master whose epoch log is no
        // longer reachable. Such a deferred join must still be able to retry
        // cold election admission after its Controller heartbeat expires.
        !sync.installed && manager.master_broker_id() != Some(manager.broker_controller_id())
    }

    fn auth_ready(&self) -> bool {
        let Some(sync) = &self.auth_sync else {
            return true;
        };
        if sync.pending_role.is_some() {
            return false;
        }
        // Only the isolated bootstrap heartbeat may use a revalidated election
        // record. It never supplies a lease, an installation or a live ACK.
        self.replicas.as_ref().is_some_and(|manager| {
            manager
                .master_broker_id()
                .is_some_and(|master| master == manager.broker_controller_id() || sync.installed)
        })
    }

    fn local_master(&self, epoch: i32) -> Option<&ReplicasManager> {
        self.replicas.as_ref().filter(|manager| {
            manager.master_epoch() == epoch && manager.master_broker_id() == Some(manager.broker_controller_id())
        })
    }
}

impl BrokerControllerState {
    pub(crate) fn enable_auth_sync(&self) {
        self.metadata.lock().auth_sync.get_or_insert_with(AuthSync::default);
    }

    /// Retain the Store transition across a failed fetch or application. Only a
    /// notification for the current authority can resume it, never an older one.
    pub(super) fn begin_auth_role(&self, report: &mut BrokerRoleChangeReport, requested_epoch: Option<i32>) -> bool {
        let mut metadata = self.metadata.lock();
        let Some(sync) = &mut metadata.auth_sync else {
            return false;
        };
        if requested_epoch == Some(report.master_epoch) {
            if let Some(role) = report.role {
                sync.pending_role = Some(role);
            } else if let Some(role) = sync.pending_role {
                report.role = Some(role);
                report.should_register_to_namesrv = true;
            }
        }
        true
    }

    pub(super) fn finish_auth_role(&self) {
        if let Some(sync) = &mut self.metadata.lock().auth_sync {
            sync.pending_role = None;
        }
    }

    pub(crate) fn auth_assignment(&self) -> Option<ReplicasManager> {
        let metadata = self.metadata.lock();
        if metadata.auth_sync.as_ref()?.pending_role.is_some() {
            return None;
        }
        metadata.replicas.clone()
    }

    pub(crate) async fn lock_auth_writer(&self) -> Option<tokio::sync::MutexGuard<'_, ()>> {
        let enabled = self.metadata.lock().auth_sync.is_some();
        if enabled {
            Some(self.auth_write_gate.lock().await)
        } else {
            None
        }
    }

    /// Mark an authenticated installation, or revoke it on an application failure. A transport
    /// timeout alone must leave a previously synchronized replica eligible to replace a lost master.
    pub(crate) fn mark_auth_replica_ready(&self, master_epoch: i32, ready: bool, in_sync_since: Option<Instant>) {
        let mut metadata = self.metadata.lock();
        let ControllerMetadata {
            replicas, auth_sync, ..
        } = &mut *metadata;
        let (Some(manager), Some(sync)) = (replicas, auth_sync) else {
            return;
        };
        if manager.master_epoch() == master_epoch
            && manager
                .master_broker_id()
                .is_some_and(|id| id != manager.broker_controller_id())
        {
            sync.installed = ready;
            sync.last_in_sync = if ready { in_sync_since } else { None };
        }
    }

    pub(crate) fn auth_replica_ready(&self) -> bool {
        let metadata = self.metadata.lock();
        let Some(sync) = &metadata.auth_sync else { return true };
        let Some(manager) = &metadata.replicas else {
            return false;
        };
        if sync.pending_role.is_some() {
            return false;
        }
        if metadata.local_master(manager.master_epoch()).is_some() {
            sync.revision.is_some() && metadata.auth_write_authorized(manager.master_epoch())
        } else {
            sync.installed && sync.last_in_sync.is_some_and(fresh)
        }
    }

    /// Capture readiness and authority together so a role transition cannot mix two terms.
    pub(super) fn heartbeat_with_auth_ready(&self) -> Option<(ControllerHeartbeatState, bool)> {
        let metadata = self.metadata.lock();
        Some((
            metadata.replicas.as_ref()?.controller_heartbeat_state(),
            metadata.auth_ready(),
        ))
    }

    pub(crate) fn invalidate_auth_revision(&self) {
        let mut metadata = self.metadata.lock();
        if let Some(sync) = &mut metadata.auth_sync {
            sync.revision = None;
            sync.revoke_acks();
        }
        drop(metadata);
        self.notify_auth_change();
    }

    /// Revisions are opaque. A different revision invalidates all evidence for the previous one.
    pub(crate) fn publish_auth_revision(&self, master_epoch: i32, revision: u64) -> bool {
        let mut metadata = self.metadata.lock();
        if !metadata.auth_write_authorized(master_epoch) {
            return false;
        }
        let Some(sync) = &mut metadata.auth_sync else {
            return false;
        };
        if sync.revision.replace(revision) != Some(revision) {
            sync.acknowledged.clear();
            drop(metadata);
            self.notify_auth_change();
        }
        true
    }

    /// Call only for an authenticated acknowledgement of a completed installation. A replica
    /// outside the ISR may prove readiness to join, but cannot yet satisfy a writer's wait.
    pub(crate) fn record_auth_ack(&self, master_epoch: i32, set_epoch: i32, replica_id: u64, revision: u64) {
        let Ok(id) = i64::try_from(replica_id) else {
            return;
        };
        let mut metadata = self.metadata.lock();
        let Some(master) = metadata.local_master(master_epoch) else {
            return;
        };
        if !metadata.auth_write_authorized(master_epoch)
            || master.sync_state_set_epoch() != set_epoch
            || master.broker_controller_id() == replica_id
            || replica_id == 0
        {
            return;
        }
        let pending_admission = !master.sync_state_set().contains(&id);
        let Some(sync) = &mut metadata.auth_sync else {
            return;
        };
        // The first acknowledgement can arrive before the Controller gets a ready heartbeat.
        // Prompt a retry until the replica joins. The reporter rate-limits rejected proposals.
        if sync.revision == Some(revision) {
            let first = !sync.acknowledged(&id);
            sync.acknowledged.insert(id, Instant::now());
            if first || pending_admission {
                drop(metadata);
                self.notify_auth_change();
            }
        }
    }

    /// None means that the original authority or publication has been superseded.
    pub(crate) fn auth_acknowledged(
        &self,
        target: &SyncStateSetReportTarget,
        revision: u64,
        minimum: usize,
    ) -> Option<bool> {
        let metadata = self.metadata.lock();
        let master = metadata.local_master(target.master_epoch)?;
        let sync = metadata.auth_sync.as_ref()?;
        if !metadata.auth_write_authorized(target.master_epoch)
            || master.sync_state_set_epoch() != target.sync_state_set_epoch
            || master.sync_state_set() != &target.sync_state_set
            || master.master_broker_id()? != u64::try_from(target.master_broker_id).ok()?
            || sync.revision != Some(revision)
        {
            return None;
        }
        Some(
            target.sync_state_set.contains(&target.master_broker_id)
                && target.sync_state_set.len() >= minimum
                && target
                    .sync_state_set
                    .iter()
                    .all(|id| *id == target.master_broker_id || sync.acknowledged(id)),
        )
    }

    /// Subscribe before checking the predicate. A notification means to recheck the current
    /// revision and ISR, including when a pending acknowledgement just became eligible.
    pub(crate) fn subscribe_auth_acknowledgements(&self) -> watch::Receiver<u64> {
        self.auth_changes.subscribe()
    }

    pub(super) fn notify_auth_change(&self) {
        self.auth_changes.send_modify(|value| *value = value.wrapping_add(1));
    }

    /// An outstanding metadata change must not remove existing members. Log replication still
    /// decides whether those members remain eligible and may independently drop them.
    pub(super) fn filter_auth_admission(&self, target: &SyncStateSetReportTarget, proposal: &mut HashSet<i64>) {
        let metadata = self.metadata.lock();
        let Some(sync) = &metadata.auth_sync else {
            return;
        };
        let current = metadata.auth_write_authorized(target.master_epoch)
            && metadata.local_master(target.master_epoch).is_some_and(|master| {
                master.sync_state_set_epoch() == target.sync_state_set_epoch
                    && master.sync_state_set() == &target.sync_state_set
            })
            && sync.revision.is_some();
        proposal.retain(|id| target.sync_state_set.contains(id) || (current && sync.acknowledged(id)));
    }
}

#[cfg(test)]
mod tests {
    use rocketmq_store::MessageStoreConfig;

    use super::*;
    use crate::config::broker_config::BrokerConfig;

    fn manager() -> ReplicasManager {
        let dir = tempfile::tempdir().unwrap();
        let mut config = BrokerConfig::default();
        config.broker_identity.broker_id = 1;
        let store = MessageStoreConfig {
            store_path_broker_identity: Some(
                dir.path()
                    .join("brokerIdentity.json")
                    .to_string_lossy()
                    .into_owned()
                    .into(),
            ),
            ..Default::default()
        };
        ReplicasManager::new(&config, &store, "local".into())
    }

    fn assign(state: &BrokerControllerState, master: u64, term: i32, set_epoch: i32, members: &[i64]) {
        state
            .with_replicas_mut(|manager| {
                manager.change_broker_role(
                    Some("controller".into()),
                    Some(master),
                    Some("master".into()),
                    Some(term),
                    Some(set_epoch),
                    Some(&members.iter().copied().collect()),
                )
            })
            .unwrap()
            .unwrap();
    }

    fn admitted(state: &BrokerControllerState, proposal: &[i64]) -> HashSet<i64> {
        let target = state
            .replicas_snapshot()
            .unwrap()
            .sync_state_set_report_target()
            .unwrap();
        let mut proposal = proposal.iter().copied().collect();
        state.filter_auth_admission(&target, &mut proposal);
        proposal
    }

    #[test]
    fn missing_master_history_defers_auth_and_retries_only_the_current_role() {
        let state = BrokerControllerState::default();
        state.install(manager());
        state.enable_auth_sync();
        let refresh = |epoch| {
            state
                .with_replicas_mut(|manager| {
                    manager.change_broker_role(
                        Some("controller".into()),
                        Some(2),
                        Some("master".into()),
                        Some(epoch),
                        Some(2),
                        Some(&HashSet::from([2])),
                    )
                })
                .unwrap()
                .unwrap()
        };
        let mut first = refresh(2);
        assert!(state.begin_auth_role(&mut first, Some(2)));
        assert_eq!(first.role, Some(BrokerReplicaRole::Slave));
        // The fetch failed. Controller membership alone is insufficient for admission.
        assert!(state.auth_assignment().is_none());
        assert!(!state.heartbeat_with_auth_ready().unwrap().1);
        let mut stale = refresh(1);
        state.begin_auth_role(&mut stale, Some(1));
        assert!(stale.role.is_none());
        let mut retry = refresh(2);
        assert!(retry.role.is_none());
        state.begin_auth_role(&mut retry, Some(2));
        assert_eq!(retry.role, Some(BrokerReplicaRole::Slave));
        assert!(retry.should_register_to_namesrv);
        state.finish_auth_role();
        assert!(state.auth_assignment().is_some());
        let mut settled = refresh(2);
        state.begin_auth_role(&mut settled, Some(2));
        assert!(settled.role.is_none());
        assert!(!state.auth_replica_ready());
    }

    #[test]
    fn disabled_auth_sync_preserves_heartbeat_and_log_admission() {
        let state = BrokerControllerState::default();
        state.install(manager());
        assign(&state, 2, 1, 1, &[2]);
        assert!(state.heartbeat_with_auth_ready().unwrap().1);
        assign(&state, 1, 2, 2, &[1]);
        assert_eq!(admitted(&state, &[2, 3]), HashSet::from([2, 3]));
    }

    #[test]
    fn follower_installation_is_scoped_to_one_master_term_and_one_startup() {
        let state = BrokerControllerState::default();
        let observer = state.clone();
        state.enable_auth_sync();
        state.install(manager());
        assert!(!observer.auth_replica_ready());
        assign(&state, 1, 1, 1, &[1]);
        assert!(observer.heartbeat_with_auth_ready().unwrap().1);

        assign(&state, 2, 2, 2, &[2]);
        state.mark_auth_replica_ready(1, true, Some(Instant::now()));
        assert!(!observer.heartbeat_with_auth_ready().unwrap().1);
        state.mark_auth_replica_ready(2, true, Some(Instant::now()));
        assign(&state, 2, 2, 3, &[1, 2]);
        state.mark_auth_replica_ready(1, false, Some(Instant::now()));
        assert!(observer.auth_replica_ready());

        assign(&state, 2, 3, 4, &[2]);
        assert!(!observer.auth_replica_ready());
        state.mark_auth_replica_ready(3, true, Some(Instant::now()));
        assert!(observer.auth_replica_ready());
        state.mark_auth_replica_ready(3, false, Some(Instant::now()));
        assert!(!observer.auth_replica_ready());
        state.mark_auth_replica_ready(3, true, Some(Instant::now()));
        state.install(manager());
        assign(&state, 2, 3, 4, &[2]);
        assert!(!observer.auth_replica_ready());
    }

    #[test]
    fn only_current_revision_acks_from_distinct_isr_followers_count() {
        let state = BrokerControllerState::default();
        state.install(manager());
        state.enable_auth_sync();
        assign(&state, 1, 2, 2, &[1, 2, 3]);
        state.authorize_auth_writes_for_test();
        let target = state
            .replicas_snapshot()
            .unwrap()
            .sync_state_set_report_target()
            .unwrap();
        let confirmed = || state.auth_acknowledged(&target, 10, 2);
        state.record_auth_ack(2, 2, 2, 10);
        assert!(state.publish_auth_revision(2, 10));
        state.record_auth_ack(1, 2, 2, 10);
        state.record_auth_ack(2, 2, 1, 10);
        state.record_auth_ack(2, 2, 2, 7);
        state.record_auth_ack(2, 2, u64::MAX, 10);
        state.record_auth_ack(2, 2, 4, 10);
        state.record_auth_ack(2, 1, 3, 10);
        assert_eq!(confirmed(), Some(false));
        state.record_auth_ack(2, 2, 2, 10);
        state.record_auth_ack(2, 2, 2, 10);
        state.publish_auth_revision(2, 10);
        assert_eq!(confirmed(), Some(false));
        state.record_auth_ack(2, 2, 3, 10);
        assert_eq!(confirmed(), Some(true));
        assert_eq!(state.auth_acknowledged(&target, 10, 4), Some(false));
        state.publish_auth_revision(2, 7);
        assert_eq!(confirmed(), None);
        assert_eq!(state.auth_acknowledged(&target, 7, 2), Some(false));
        state.record_auth_ack(2, 2, 2, 7);
        assign(&state, 1, 2, 3, &[1, 2, 4]);
        assert_eq!(state.auth_acknowledged(&target, 7, 2), None);
        assign(&state, 1, 3, 4, &[1, 2]);
        assert!(!state.publish_auth_revision(3, 7));
        assign(&state, 2, 4, 5, &[1, 2]);
        assert!(!state.publish_auth_revision(4, 7));
    }

    #[test]
    fn expiry_and_removal_close_service_without_blocking_election_or_rejoin() {
        let state = BrokerControllerState::default();
        state.install(manager());
        state.enable_auth_sync();
        assign(&state, 2, 1, 1, &[1, 2]);
        state.mark_auth_replica_ready(1, true, Some(Instant::now() - MAX_SNAPSHOT_AGE));
        assert!(!state.auth_replica_ready());
        assert!(state.heartbeat_with_auth_ready().unwrap().1);
        state.mark_auth_replica_ready(1, true, Some(Instant::now()));
        assert!(state.auth_replica_ready());
        assign(&state, 2, 1, 2, &[2]);
        assert!(!state.auth_replica_ready());
        state.mark_auth_replica_ready(1, true, None);
        assert!(!state.auth_replica_ready());
        state.mark_auth_replica_ready(1, false, None);
        assert!(!state.heartbeat_with_auth_ready().unwrap().1);
    }

    #[test]
    fn fresh_isr_members_require_ack_and_waiters_wake_when_admission_commits() {
        let state = BrokerControllerState::default();
        state.install(manager());
        state.enable_auth_sync();
        assign(&state, 1, 1, 1, &[1, 2]);
        assert_eq!(admitted(&state, &[2, 3]), HashSet::from([2]));
        state.authorize_auth_writes_for_test();
        state.publish_auth_revision(1, 5);
        let mut events = state.subscribe_auth_acknowledgements();
        state.record_auth_ack(1, 1, 3, 4);
        assert!(!events.has_changed().unwrap());
        state.record_auth_ack(1, 1, 3, 5);
        assert!(events.has_changed().unwrap());
        events.mark_unchanged();
        state.record_auth_ack(1, 1, 3, 5);
        assert!(events.has_changed().unwrap());
        events.mark_unchanged();
        assert_eq!(admitted(&state, &[2, 3]), HashSet::from([2, 3]));
        state
            .with_replicas_mut(|manager| manager.apply_reported_sync_state_set(1, HashSet::from([1, 2, 3]), 2))
            .unwrap()
            .unwrap();
        assert!(events.has_changed().unwrap());
        let target = state
            .replicas_snapshot()
            .unwrap()
            .sync_state_set_report_target()
            .unwrap();
        state.record_auth_ack(1, 1, 3, 5);
        state.record_auth_ack(1, 2, 2, 5);
        assert_eq!(state.auth_acknowledged(&target, 5, 2), Some(false));
        state.record_auth_ack(1, 2, 3, 5);
        assert_eq!(state.auth_acknowledged(&target, 5, 2), Some(true));
        assign(&state, 1, 1, 3, &[1, 2]);
        assert_eq!(admitted(&state, &[2, 3]), HashSet::from([2]));
        state.record_auth_ack(1, 3, 3, 5);
        state.invalidate_auth_revision();
        assert!(admitted(&state, &[3]).is_empty());
    }
}
