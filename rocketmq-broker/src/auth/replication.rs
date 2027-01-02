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

//! Broker-owned users, ACLs, Topic configuration and queue mappings in Controller HA.
//! The Controller operation lock fences local changes. Wait for replica ACKs outside it.
//! Revisions and ACKs are volatile. Only verified disk state can support cold election.

mod forwarding;
mod membership;
mod topics;

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use cheetah_string::CheetahString;
use rocketmq_auth::AclClientRpcHook;
use rocketmq_auth::AuthReplicaChannel;
use rocketmq_auth::AuthRuntime;
use rocketmq_auth::RemotingAuthContext;
use rocketmq_model::common::broker::broker_role::BrokerRole;
use rocketmq_protocol::code::request_code::RequestCode;
use rocketmq_protocol::protocol::auth_write_scope::AuthWriteScope;
use rocketmq_protocol::protocol::body::topic_info_wrapper::topic_config_wrapper::TopicConfigAndMappingSerializeWrapper;
use rocketmq_protocol::protocol::remoting_command::RemotingCommand;
use rocketmq_runtime::common::time_utils::current_millis;
use rocketmq_runtime::ChildServiceContext;
use rocketmq_transport::api::RemotingRequest;
use rocketmq_transport::api::RequestOrigin;
use serde::Deserialize;
use serde::Serialize;
use tokio::sync::Mutex;
use tokio::time::Instant;

use forwarding::Forward;
use topics::SnapshotRequest;
use topics::TopicPublication;
use topics::TopicStamp;

use crate::broker::broker_control_plane::BrokerControllerState;
use crate::broker::broker_runtime_config_state::BrokerRuntimeConfigState;
use crate::broker_error;
use crate::broker_error::BrokerResult;
use crate::out_api::broker_outer_api::BrokerOuterAPI;
use crate::topic::manager::topic_replica_store::TopicReplicaStore;

const KEY_FILE: &str = "ROCKETMQ_AUTH_SYNC_KEY_FILE";
const ACK_TIMEOUT_MS: u64 = 2000;

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Pull {
    cluster: String,
    group: String,
    term: Term,
    replica: u64,
    time_ms: u64,
    installed: Option<u64>,
    set_epoch: i32,
    snapshot: SnapshotRequest,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    write: Option<Box<Forward>>,
}

#[derive(Clone, Copy)]
pub(crate) struct WriteFence {
    term: Term,
    revision: u64,
    // Allocated by the Broker. A multi-step repair can only advance to its own publication.
    next: Option<u64>,
    relay: Option<(i64, i32)>,
}

#[derive(Copy, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Term {
    master: u64,
    epoch: i32,
}

impl Pull {
    fn matches(&self, cluster: &str, group: &str, term: Term, now: u64) -> bool {
        self.cluster == cluster
            && self.group == group
            && self.term == term
            && self.replica != term.master
            && self.replica != 0
            && self.time_ms.abs_diff(now) <= 30_000
    }
}

struct Publication {
    term: Term,
    revision: u64,
    topic_revision: u64,
    snapshot: Vec<u8>,
}

impl WriteFence {
    // Each successful mutation replaces the publication. Relays from a prior
    // revision or a prior incarnation of the master cannot be replayed.
    fn valid_for(self, term: Term, published: Option<&Publication>) -> bool {
        self.term == term && published.is_some_and(|p| p.term == term && p.revision == self.revision)
    }
}

impl Publication {
    fn response(&self, installed: Option<u64>, set_epoch: i32, in_sync: bool) -> Vec<u8> {
        let mut result = self.revision.to_be_bytes().to_vec();
        result.extend_from_slice(&set_epoch.to_be_bytes());
        result.push(u8::from(in_sync));
        result.extend_from_slice(&self.topic_revision.to_be_bytes());
        if installed != Some(self.revision) {
            result.extend_from_slice(&self.snapshot);
        }
        result
    }
}

#[derive(Default)]
struct State {
    published: Option<Publication>,
    installed: Option<(Term, u64, i32)>,
    installed_topics: Option<TopicStamp>,
    topics: Option<TopicPublication>,
}

pub(crate) struct AuthSync {
    controller: BrokerControllerState,
    config: BrokerRuntimeConfigState,
    runtime: Arc<AuthRuntime>,
    inner: CheetahString,
    channel: AuthReplicaChannel,
    outer: BrokerOuterAPI,
    state: Mutex<State>,
    topics: TopicReplicaStore,
    pending: membership::Pending,
}

impl AuthSync {
    pub(crate) async fn load(
        context: &ChildServiceContext,
        controller: BrokerControllerState,
        config: BrokerRuntimeConfigState,
        outer: BrokerOuterAPI,
        runtime: Arc<AuthRuntime>,
        topics: TopicReplicaStore,
    ) -> Option<Arc<Self>> {
        let broker = config.broker_snapshot();
        if !(broker.enable_controller_mode && broker.authentication_enabled && broker.authorization_enabled) {
            return None;
        }
        let auth = runtime.config().clone();
        let (inner, channel) = context
            .metadata_io()
            .spawn_io("broker.auth.load-sync-key", move || {
                let hook = AclClientRpcHook::from_auth_config(&auth).ok()??;
                let path = std::env::var_os(KEY_FILE)?;
                let key = std::fs::read(path).ok()?;
                Some((hook.access_key().clone(), AuthReplicaChannel::new(&key).ok()?))
            })
            .await
            .ok()??;
        controller.enable_auth_sync();
        controller.configure_auth_recovery(context, &runtime, &channel, &broker.broker_identity);
        Some(Arc::new(Self {
            controller,
            config,
            runtime,
            inner,
            channel,
            outer,
            state: Mutex::default(),
            topics,
            pending: membership::Pending::default(),
        }))
    }

    fn assignment(&self) -> Option<(Term, u64, CheetahString)> {
        let manager = self.controller.auth_assignment()?;
        let term = Term {
            master: manager.master_broker_id()?,
            epoch: manager.master_epoch(),
        };
        let id = manager.broker_controller_id();
        let addr = manager.master_address()?;
        let master = id == term.master;
        if term.epoch <= 0
            || addr.is_empty()
            || master != (addr == manager.broker_address())
            || master == (self.config.store_snapshot().broker_role == BrokerRole::Slave)
        {
            return None;
        }
        Some((term, id, addr.clone()))
    }

    pub(crate) fn ready(&self) -> bool {
        self.controller.auth_replica_ready()
    }

    /// Only the incumbent master advertises a writable snapshot. This is advisory until
    /// the mutation gate compares the exact term and publication again.
    pub(crate) async fn repair_scope(&self) -> Option<AuthWriteScope> {
        let _guard = self.controller.lock_operation().await;
        let (term, id, _) = self.assignment()?;
        if term.master != id {
            return None;
        }
        let mut state = self.state.lock().await;
        let revision = self.publish(&mut state, term, None).await?.revision;
        let broker = self.config.broker_snapshot();
        Some(AuthWriteScope {
            cluster: broker.broker_identity.broker_cluster_name.to_string(),
            group: broker.broker_identity.broker_name.to_string(),
            master: term.master,
            epoch: term.epoch,
            revision,
        })
    }

    pub(crate) fn fence_repair(&self, scope: &mut AuthWriteScope) -> Option<WriteFence> {
        let broker = self.config.broker_snapshot();
        if scope.cluster != broker.broker_identity.broker_cluster_name.as_str()
            || scope.group != broker.broker_identity.broker_name.as_str()
        {
            return None;
        }
        let revision = scope.revision;
        scope.revision = rand::random();
        Some(WriteFence {
            term: Term {
                master: scope.master,
                epoch: scope.epoch,
            },
            revision,
            next: Some(scope.revision),
            relay: None,
        })
    }

    async fn publish<'a>(&self, state: &'a mut State, term: Term, next: Option<u64>) -> Option<&'a Publication> {
        if !self.controller.auth_write_authorized(term.epoch) {
            return None;
        }
        let topic_revision = self.publish_topics(state, term).await?;
        if state
            .published
            .as_ref()
            .is_none_or(|p| p.term != term || p.topic_revision != topic_revision)
        {
            state.installed = None;
            let snapshot = self
                .runtime
                .provider_registry()
                .capture_durable_replica_snapshot(self.runtime.config())
                .await
                .ok()?;
            self.controller
                .persist_auth_evidence(
                    term.master,
                    term.epoch,
                    &snapshot,
                    &state.topics.as_ref()?.stamp.versions,
                )
                .await?;
            let revision = next.unwrap_or_else(rand::random);
            state.published = Some(Publication {
                term,
                revision,
                topic_revision,
                snapshot,
            });
        }
        let published = state.published.as_ref()?;
        self.controller
            .publish_auth_revision(term.epoch, published.revision)
            .then_some(published)
    }

    // Require both a signed internal identity and the authenticated group envelope,
    // even if the general request whitelist includes this code.
    pub(crate) async fn serve(self: &Arc<Self>, request: &RemotingRequest) -> Option<Vec<u8>> {
        if !matches!(request.origin(), RequestOrigin::Network { .. }) {
            return None;
        }
        let ctx = RemotingAuthContext::from_request(request).ok()?;
        let mut command = request.command().clone();
        command.set_code_mut(RequestCode::AuthSyncMetadata.to_i32());
        let principal = self
            .runtime
            .authenticate_maintenance_principal(&command, ctx.channel_id())
            .await
            .ok()?;
        if principal != self.inner {
            return None;
        }
        let sealed = command.body()?;
        if let Some(original) = sealed.strip_prefix(membership::CONFIRM) {
            return self.confirm(original);
        }
        let pull: Pull = serde_json::from_slice(&self.channel.open_request(sealed).ok()?).ok()?;
        let (term, id, _) = self.assignment()?;
        let broker = self.config.broker_snapshot();
        let identity = &broker.broker_identity;
        if id != term.master
            || !self.controller.auth_write_authorized(term.epoch)
            || !pull.matches(
                &identity.broker_cluster_name,
                &identity.broker_name,
                term,
                current_millis(),
            )
        {
            return None;
        }
        let target = self.verify_replica(&pull, sealed).await?;
        let replica = i64::try_from(pull.replica).ok()?;
        let in_sync = target.sync_state_set.contains(&replica);
        let set_epoch = target.sync_state_set_epoch;
        let body = {
            let _operation = self.controller.lock_operation().await;
            if self.controller.replicas_snapshot()?.sync_state_set_report_target()? != target
                || !self.controller.auth_write_authorized(term.epoch)
                || target.master_epoch != term.epoch
            {
                return None;
            }
            if let SnapshotRequest::Topics(expected) = pull.snapshot {
                if pull.write.is_some() || pull.installed.is_some() {
                    return None;
                }
                let state = self.state.lock().await;
                state.topics.as_ref()?.response(term, expected)?
            } else if let Some(write) = pull.write {
                if !in_sync || pull.set_epoch != set_epoch {
                    return None;
                }
                let fence = WriteFence {
                    term,
                    revision: pull.installed?,
                    next: None,
                    relay: Some((replica, set_epoch)),
                };
                // The handler rechecks the term and revision inside the mutation lock.
                drop(_operation);
                let code = self.apply_forwarded(*write, fence, ctx.channel_id()?).await?;
                return self.channel.seal_response(sealed, &code.to_be_bytes()).ok();
            } else {
                let mut state = self.state.lock().await;
                let published = self.publish(&mut state, term, None).await?;
                if pull.set_epoch == set_epoch && pull.installed == Some(published.revision) {
                    self.controller
                        .record_auth_ack(term.epoch, set_epoch, pull.replica, published.revision);
                }
                published.response(pull.installed, set_epoch, in_sync)
            }
        };
        let response = self.channel.seal_response(sealed, &body).ok()?;
        self.controller.auth_write_authorized(term.epoch).then_some(response)
    }

    pub(crate) async fn poll(&self) {
        if self.pull().await == Some(false) {
            tracing::warn!("Broker auth snapshot installation failed, replica remains unavailable");
        }
    }

    async fn pull(&self) -> Option<bool> {
        let (term, replica, addr) = self.assignment()?;
        if replica == term.master {
            if !self.ready() && self.controller.auth_write_authorized(term.epoch) {
                // Initialize the first publication and recover interrupted durable writes
                // even if no follower is connected yet.
                self.repair_scope().await?;
            }
            return None;
        }
        let (previous, previous_topics) = {
            let state = self.state.lock().await;
            let versions = self.topics.versions().ok()?;
            let topics = state
                .installed_topics
                .as_ref()
                .filter(|stamp| stamp.matches(term, &versions));
            (
                state
                    .installed
                    .filter(|(source, _, _)| *source == term && topics.is_some()),
                topics.cloned(),
            )
        };
        let installed = previous.map(|(_, revision, _)| revision);
        let broker = self.config.broker_snapshot();
        let mut pull = Pull {
            cluster: broker.broker_identity.broker_cluster_name.to_string(),
            group: broker.broker_identity.broker_name.to_string(),
            term,
            replica,
            time_ms: current_millis(),
            installed,
            set_epoch: previous.map_or(0, |(_, _, epoch)| epoch),
            snapshot: SnapshotRequest::Metadata,
            write: None,
        };
        let started = Instant::now();
        let body = self.send_pull(&addr, &pull, 1200).await?;
        let (header, snapshot) = body.split_at_checked(21)?;
        let revision = u64::from_be_bytes(header[..8].try_into().ok()?);
        let set_epoch = i32::from_be_bytes(header[8..12].try_into().ok()?);
        let in_sync_since = match header[12] {
            0 => None,
            1 => Some(started),
            _ => return None,
        };
        let topic_revision = u64::from_be_bytes(header[13..21].try_into().ok()?);
        let topics = if previous_topics
            .as_ref()
            .is_some_and(|stamp| stamp.revision == topic_revision)
        {
            None
        } else {
            // Fetch without holding the controller operation lock. A concurrent
            // publication makes this request stale and the next poll retries it.
            pull.snapshot = SnapshotRequest::Topics(topic_revision);
            pull.installed = None;
            pull.time_ms = current_millis();
            let payload = self.send_pull(&addr, &pull, 1200).await?;
            Some(TopicConfigAndMappingSerializeWrapper::decode(&payload).ok()?)
        };
        let _operation = self.controller.lock_operation().await;
        if self.assignment()? != (term, replica, addr)
            || self.controller.replicas_snapshot()?.sync_state_set_epoch() > set_epoch
        {
            return None;
        }
        let mut state = self.state.lock().await;
        if topics.is_none() {
            let versions = self.topics.versions().ok()?;
            if !state
                .installed_topics
                .as_ref()
                .is_some_and(|stamp| stamp.matches(term, &versions) && stamp.revision == topic_revision)
            {
                return None;
            }
        }
        if installed == Some(revision) {
            if !snapshot.is_empty() || topics.is_some() || state.installed != previous {
                return None;
            }
            state.installed = Some((term, revision, set_epoch));
            self.controller.mark_auth_replica_ready(term.epoch, true, in_sync_since);
            return Some(true);
        }
        if snapshot.is_empty() {
            return None;
        }
        self.controller.mark_auth_replica_ready(term.epoch, false, None);
        *state = State::default();
        let stamp = if let Some(snapshot) = topics {
            let versions = (
                snapshot.topic_config_serialize_wrapper.data_version.clone(),
                snapshot.mapping_data_version.clone(),
            );
            if self.topics.install(snapshot).await.is_err() {
                return Some(false);
            }
            TopicStamp {
                term,
                revision: topic_revision,
                versions,
            }
        } else {
            previous_topics?
        };
        let registry = self.runtime.provider_registry();
        let config = self.runtime.config();
        if registry.install_replica_snapshot(config, snapshot).await.is_err()
            || !registry
                .capture_durable_replica_snapshot(config)
                .await
                .is_ok_and(|actual| actual == snapshot)
        {
            return Some(false);
        }
        if !stamp.matches(term, &self.topics.versions().ok()?) {
            return Some(false);
        }
        self.controller
            .persist_auth_evidence(term.master, term.epoch, snapshot, &stamp.versions)
            .await?;
        tracing::debug!(
            master_epoch = term.epoch,
            "Installed Broker authentication and Topic metadata"
        );
        state.installed_topics = Some(stamp);
        state.installed = Some((term, revision, set_epoch));
        self.controller.mark_auth_replica_ready(term.epoch, true, in_sync_since);
        Some(true)
    }

    pub(crate) async fn mutate(
        &self,
        forwarded: Option<WriteFence>,
        operation: impl Future<Output = BrokerResult<()>>,
    ) -> BrokerResult<()> {
        self.mutate_if(forwarded, operation, |_| true).await
    }

    pub(crate) async fn mutate_topic(
        &self,
        operation: impl Future<Output = BrokerResult<Option<RemotingCommand>>>,
    ) -> BrokerResult<Option<RemotingCommand>> {
        self.mutate_if(None, operation, |response| {
            response.as_ref().is_some_and(|command| command.code() == 0)
        })
        .await
    }

    async fn mutate_if<T>(
        &self,
        forwarded: Option<WriteFence>,
        operation: impl Future<Output = BrokerResult<T>>,
        succeeded: impl FnOnce(&T) -> bool,
    ) -> BrokerResult<T> {
        let _writer = self.controller.lock_auth_writer().await;
        let (target, revision, minimum, output) = {
            let _guard = self.controller.lock_operation().await;
            let (term, id, _) = self
                .assignment()
                .ok_or_else(|| broker_error::service_failed("auth_assignment"))?;
            let target = self
                .controller
                .replicas_snapshot()
                .and_then(|manager| manager.sync_state_set_report_target())
                .ok_or_else(|| broker_error::service_failed("auth_write_requires_master"))?;
            let mut state = self.state.lock().await;
            if forwarded.is_some_and(|fence| {
                !fence.valid_for(term, state.published.as_ref())
                    || fence.relay.is_some_and(|(id, epoch)| {
                        epoch != target.sync_state_set_epoch || !target.sync_state_set.contains(&id)
                    })
            }) {
                return Err(broker_error::service_failed("auth_write_outdated"));
            }
            if id != term.master || !self.controller.auth_write_authorized(term.epoch) {
                return Err(broker_error::service_failed("auth_write_requires_master"));
            }
            // Invalidate before mutation, including partial writes and cancellation.
            state.published = None;
            self.controller.invalidate_auth_revision();
            let result = operation.await;
            let publication = self.publish(&mut state, term, forwarded.and_then(|f| f.next)).await;
            let output = result?;
            if !succeeded(&output) {
                return Ok(output);
            }
            let revision = publication
                .ok_or_else(|| broker_error::timeout("auth_replication", ACK_TIMEOUT_MS))?
                .revision;
            (
                target,
                revision,
                self.config.store_snapshot().min_in_sync_replicas,
                output,
            )
        };
        let mut changes = self.controller.subscribe_auth_acknowledgements();
        let confirmed = async {
            loop {
                match self.controller.auth_acknowledged(&target, revision, minimum) {
                    Some(true) => return Ok(()),
                    Some(false) => changes
                        .changed()
                        .await
                        .map_err(|_| broker_error::service_failed("auth_replication"))?,
                    None => return Err(broker_error::timeout("auth_replication", ACK_TIMEOUT_MS)),
                }
            }
        };
        tokio::time::timeout(Duration::from_millis(ACK_TIMEOUT_MS), confirmed)
            .await
            .map_err(|_| broker_error::timeout("auth_replication", ACK_TIMEOUT_MS))??;
        Ok(output)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pull_is_scoped_to_current_master_group_and_time_window() {
        let term = Term { master: 1, epoch: 3 };
        let mut request = Pull {
            cluster: "c".into(),
            group: "g".into(),
            term,
            replica: 2,
            time_ms: 60_000,
            installed: None,
            set_epoch: 0,
            snapshot: SnapshotRequest::Metadata,
            write: None,
        };
        assert!(request.matches("c", "g", term, 60_001));
        assert!(!request.matches("c", "g", term, 90_001));
        assert!(!request.matches("c", "g", term, 29_999));
        assert!(!request.matches("other", "g", term, 60_000));
        assert!(!request.matches("c", "other", term, 60_000));
        assert!(!request.matches("c", "g", Term { master: 3, ..term }, 60_000));
        assert!(!request.matches("c", "g", Term { epoch: 4, ..term }, 60_000));
        request.replica = 1;
        assert!(!request.matches("c", "g", term, 60_000));
    }

    #[test]
    fn forwarded_writes_require_a_live_publication_in_the_same_term() {
        let term = Term { master: 3, epoch: 8 };
        let fence = WriteFence {
            term,
            revision: 17,
            next: None,
            relay: None,
        };
        let mut published = Publication {
            term,
            revision: 17,
            topic_revision: 1,
            snapshot: Vec::new(),
        };
        assert!(fence.valid_for(term, Some(&published)));
        assert!(!fence.valid_for(term, None));
        assert!(!fence.valid_for(Term { epoch: 9, ..term }, Some(&published)));
        published.revision = 18;
        assert!(!fence.valid_for(term, Some(&published)));
    }

    #[test]
    fn only_an_acknowledged_revision_can_skip_the_snapshot() {
        let publication = Publication {
            term: Term { master: 1, epoch: 2 },
            revision: 7,
            topic_revision: 6,
            snapshot: vec![1, 2, 3],
        };
        let header = publication.response(Some(7), 8, true);
        assert_eq!(header.len(), 21);
        assert_eq!(header[13..], 6_u64.to_be_bytes());
        assert_eq!(header[..8], 7_u64.to_be_bytes());
        assert_eq!(header[8..12], 8_i32.to_be_bytes());
        assert_eq!(header[12], 1);
        for installed in [None, Some(6), Some(8)] {
            let response = publication.response(installed, 8, false);
            assert_eq!(response[..8], 7_u64.to_be_bytes());
            assert_eq!(response[12], 0);
            assert_eq!(response[21..], [1, 2, 3]);
        }
    }
}
