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

//! Bind request admission and the cancellation boundary to the destination
//! actually used by the SDK, including requests made by producer workers.

use std::collections::BTreeMap;
use std::future::Future;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex, Weak};

use rocketmq_error::SharedError;
use rocketmq_protocol::code::request_code::RequestCode;
use rocketmq_protocol::code::response_code::ResponseCode;
use rocketmq_protocol::protocol::RemotingCommand;
use rocketmq_transport::api::RPCHook;

use super::scope::canonical;
use super::static_mapping::StaticMappings;
use super::{OperatorMode, OperatorScope, OperatorTarget, Step, TopicUpdateTracker};
use crate::client_adapter::services::errors::admin_validation_failed;
use crate::client_adapter::services::topic::report::{failed, rejection, ACKNOWLEDGED, NOT_SENT, UNCONFIRMED};
use crate::core::topic::{TopicUpdateOutcome, TopicUpdateStep};

tokio::task_local! {
    static OPERATOR: Arc<Dispatch>;
}

pub(in crate::client_adapter::services) fn static_mappings() -> Option<Arc<StaticMappings>> {
    OPERATOR.try_with(|dispatch| dispatch.mappings.clone()).ok().flatten()
}

pub(in crate::client_adapter) fn active() -> bool {
    OPERATOR.try_with(|_| ()).is_ok()
}

pub(in crate::client_adapter) fn guard_hook(inner: Option<Arc<dyn RPCHook>>) -> Option<Arc<dyn RPCHook>> {
    match OPERATOR.try_with(Arc::downgrade) {
        Ok(dispatch) => Some(Arc::new(Guard { dispatch, inner })),
        Err(_) => inner,
    }
}

#[derive(Default, Clone)]
struct Progress {
    pending: usize,
    applied: bool,
    error: Option<TopicUpdateStep>,
}

impl Progress {
    fn result(&self) -> TopicUpdateStep {
        if self.pending != 0 {
            UNCONFIRMED
        } else if let Some(error) = self.error {
            error
        } else if self.applied {
            ACKNOWLEDGED
        } else {
            NOT_SENT
        }
    }
}

pub(super) struct Dispatch {
    pub start: usize,
    command: String,
    mappings: Option<Arc<StaticMappings>>,
    targets: Vec<OperatorTarget>,
    mode: OperatorMode,
    endpoints: BTreeMap<SocketAddr, Option<usize>>,
    tracker: TopicUpdateTracker,
    progress: Mutex<Vec<Progress>>,
    local: Option<usize>,
}

impl Dispatch {
    pub(super) fn new(command: &str, scope: &OperatorScope, step: &Step, tracker: TopicUpdateTracker) -> Arc<Self> {
        let endpoints = scope
            .endpoints
            .iter()
            .filter_map(|(socket, target)| {
                let index = step.targets.iter().position(|t| t == target);
                // Only copy operations need a separate source master.
                let source = matches!(command, "auth.user.copy" | "auth.acl.copy")
                    && matches!(target, OperatorTarget::Master(_));
                if index.is_none() && !source && !matches!(target, OperatorTarget::NameServer) {
                    return None;
                }
                Some((*socket, index))
            })
            .collect();
        Arc::new(Self {
            start: step.start,
            command: command.to_owned(),
            mappings: matches!(command, "static_topic.update" | "static_topic.remap")
                .then(|| Arc::new(StaticMappings::new(scope, step))),
            targets: step.targets.clone(),
            mode: step.mode,
            endpoints,
            tracker,
            progress: Mutex::new(vec![Progress::default(); step.targets.len()]),
            local: step.targets.iter().position(|t| matches!(t, OperatorTarget::Local)),
        })
    }

    pub(super) async fn run<T>(
        self: &Arc<Self>,
        operation: impl Future<Output = rocketmq_error::Result<T>>,
    ) -> rocketmq_error::Result<T> {
        if self
            .local
            .is_some_and(|index| !self.tracker.begin_operator_write(self.start + index))
        {
            return Err(admin_validation_failed("execution", "operator cancelled"));
        }
        OPERATOR.scope(self.clone(), operation).await
    }

    pub(super) fn outcomes(&self, success: bool) -> Vec<TopicUpdateStep> {
        let progress = self.progress.lock().unwrap_or_else(|e| e.into_inner());
        let delivered = progress.iter().any(|p| p.applied);
        progress
            .iter()
            .enumerate()
            .map(|(i, row)| {
                if self.local == Some(i) {
                    return if success {
                        ACKNOWLEDGED
                    } else {
                        failed("Local operation failed")
                    };
                }
                if self.mode == OperatorMode::Preview && success {
                    return TopicUpdateStep {
                        outcome: TopicUpdateOutcome::Unchanged,
                        detail: "Dry run. No changes submitted.",
                    };
                }
                let status = row.result();
                if status == NOT_SENT && success && delivered && self.mode == OperatorMode::RoutedSend {
                    return TopicUpdateStep {
                        outcome: TopicUpdateOutcome::Unchanged,
                        detail: "Not selected by the producer",
                    };
                }
                if self.mode == OperatorMode::Observe && status == ACKNOWLEDGED {
                    return if success {
                        TopicUpdateStep {
                            outcome: TopicUpdateOutcome::Applied,
                            detail: "Read completed",
                        }
                    } else {
                        failed("Read failed")
                    };
                }
                status
            })
            .collect()
    }

    fn before(&self, remote: SocketAddr, code: RequestCode) -> bool {
        let Some(index) = self.endpoints.get(&canonical(remote)) else {
            return false;
        };
        if self.tracker.cancelled() {
            return false;
        }
        if matches!(code, RequestCode::HeartBeat | RequestCode::UnregisterClient) {
            return true;
        }
        if is_read(code) && self.mode != OperatorMode::Observe {
            return true;
        }
        let Some(&index) = index.as_ref() else {
            return is_read(code);
        };
        let Ok(mut rows) = self.progress.lock() else {
            return false;
        };
        // The SDK resolves targets once more when deleting. If membership
        // shrank, never remove the route after just a subset acknowledged.
        if code == RequestCode::DeleteTopicInNamesrv
            && rows
                .iter()
                .enumerate()
                .any(|(i, row)| i != index && row.result() != ACKNOWLEDGED)
        {
            return false;
        }
        // A single routed operation is one attempt across the whole
        // route. A producer may not silently fail over to another broker.
        if self.mode == OperatorMode::RoutedSend
            && self.command != "producer.check_message_send_rt"
            && rows.iter().any(|row| row.result() != NOT_SENT)
        {
            return false;
        }
        let row = &mut rows[index];
        if !is_read(code)
            && (!permitted_write(&self.command, &self.targets[index], code)
                || matches!(self.mode, OperatorMode::Observe | OperatorMode::Preview)
                || row.pending != 0
                || row.error.is_some()
                || (self.mode == OperatorMode::Single && row.applied))
        {
            return false;
        }
        if !self.tracker.begin_operator_write(self.start + index) {
            return false;
        }
        row.pending += 1;
        true
    }

    fn after(&self, remote: SocketAddr, code: RequestCode, response: ResponseCode) {
        if matches!(code, RequestCode::HeartBeat | RequestCode::UnregisterClient)
            || (is_read(code) && self.mode != OperatorMode::Observe)
        {
            return;
        }
        let Some(Some(index)) = self.endpoints.get(&canonical(remote)) else {
            return;
        };
        let Ok(mut rows) = self.progress.lock() else {
            return;
        };
        let row = &mut rows[*index];
        if row.pending == 0 {
            return;
        }
        row.pending -= 1;
        if response == ResponseCode::Success {
            row.applied = true;
        } else if !is_read(code) || response == ResponseCode::NoPermission {
            row.error = Some(rejection(response));
        } else {
            // Read commands can receive an empty pull or no-messages reply.
            // Leave the final interpretation to the typed manual service.
            row.applied = true;
        }
        self.tracker
            .operator_progress(self.start + index, row.result(), row.applied && row.error.is_some());
    }
}

struct Guard {
    // The SDK may retain a hook after client shutdown. It cannot keep a
    // finished (or dropped) command alive and authorize another request.
    dispatch: Weak<Dispatch>,
    inner: Option<Arc<dyn RPCHook>>,
}

impl RPCHook for Guard {
    fn do_before_request(&self, remote: SocketAddr, request: &mut RemotingCommand) -> Result<(), SharedError> {
        if let Some(signer) = &self.inner {
            signer.do_before_request(remote, request)?;
        }
        if !self
            .dispatch
            .upgrade()
            .is_some_and(|dispatch| dispatch.before(remote, RequestCode::from(request.code())))
        {
            return Err(Arc::new(admin_validation_failed(
                "execution",
                "destination outside reviewed scope",
            )));
        }
        Ok(())
    }

    fn do_after_response(
        &self,
        remote: SocketAddr,
        request: &RemotingCommand,
        response: &mut RemotingCommand,
    ) -> Result<(), SharedError> {
        if let Some(signer) = &self.inner {
            signer.do_after_response(remote, request, response)?;
        }
        if let Some(dispatch) = self.dispatch.upgrade() {
            if RequestCode::from(request.code()) == RequestCode::GetTopicConfig {
                if let Some(reads) = &dispatch.mappings {
                    reads.observe(response);
                }
            }
            dispatch.after(
                remote,
                RequestCode::from(request.code()),
                ResponseCode::from(response.code()),
            );
        }
        Ok(())
    }
}

// Unknown RPC codes are denied. A new manual service must explicitly bind
// its write to the user-visible command and to the correct peer role.
fn permitted_write(command: &str, target: &OperatorTarget, code: RequestCode) -> bool {
    use RequestCode::*;
    match target {
        OperatorTarget::Local => false,
        OperatorTarget::NameServer => matches!(
            (command, code),
            ("topic.delete", DeleteTopicInNamesrv)
                | ("topic.order_conf", PutKvConfig | DeleteKvConfig)
                | ("namesrv.config.update", UpdateNamesrvConfig)
                | ("namesrv.kv.update", PutKvConfig)
                | ("namesrv.kv.delete", DeleteKvConfig)
                | ("namesrv.write_perm.add", AddWritePermOfBroker)
                | ("namesrv.write_perm.wipe", WipeWritePermOfBroker)
        ),
        OperatorTarget::Controller(_) => matches!(
            (command, code),
            ("controller.elect_master", ControllerElectMaster)
                | ("controller.metadata.clean", CleanBrokerData)
                | ("controller.config.update", UpdateControllerConfig)
        ),
        OperatorTarget::Replica(_) => command == "broker.reset_master_flush_offset" && code == ResetMasterFlushOffset,
        OperatorTarget::Master(_) => matches!(
            (command, code),
            ("topic.delete", DeleteTopicInBrokerList | DeleteTopicInBroker)
                | ("topic.update_perm", UpdateAndCreateTopic)
                | ("static_topic.update" | "static_topic.remap", UpdateAndCreateStaticTopic)
                | ("auth.user.create" | "auth.user.copy", AuthCreateUser)
                | ("auth.user.update" | "auth.user.copy", AuthUpdateUser)
                | ("auth.user.delete", AuthDeleteUser)
                | ("auth.acl.create" | "auth.acl.copy", AuthCreateAcl)
                | ("auth.acl.update" | "auth.acl.copy", AuthUpdateAcl)
                | ("auth.acl.delete", AuthDeleteAcl)
                | ("broker.clean_expired_cq", CleanExpiredConsumequeue)
                | ("broker.clean_unused_topic", CleanUnusedTopic)
                | ("broker.delete_expired_commit_log", DeleteExpiredCommitlog)
                | (
                    "broker.commit_log_read_ahead",
                    SetCommitlogReadMode | UpdateBrokerConfig
                )
                | ("broker.switch_timer_engine", SwitchTimerEngine)
                | ("broker.cold_data_flow_ctr_update", UpdateColdDataFlowCtrConfig)
                | ("broker.cold_data_flow_ctr_remove", RemoveColdDataFlowCtrConfig)
                | (
                    "consumer.delete_subscription_group",
                    DeleteSubscriptionGroup | DeleteSubscriptionGroupList
                )
                | (
                    "consumer.update_subscription_group_list",
                    UpdateAndCreateSubscriptionGroupList | UpdateAndCreateSubscriptionGroup
                )
                | ("export.metadata_rocksdb_rpc", ExportRocksdbConfigToJson)
                | ("export.pop_record", PopRollback)
                | ("offset.clone_group", CloneGroupOffset)
                | (
                    "offset.reset_by_time_old" | "offset.skip_accumulated",
                    UpdateConsumerOffset | InvokeBrokerToResetOffset
                )
                | ("lite.trigger_dispatch", TriggerLiteDispatch)
                | ("message.direct_consume", ConsumeMessageDirectly)
                | (
                    "cluster.send_message_rt"
                        | "producer.send_message"
                        | "producer.check_message_send_rt"
                        | "producer.send_message_status",
                    SendMessage | SendMessageV2 | SendBatchMessage
                )
        ),
    }
}

fn is_read(code: RequestCode) -> bool {
    use RequestCode::*;
    matches!(
        code,
        GetBrokerClusterInfo
            | GetRouteinfoByTopic
            | GetBrokerMemberGroup
            | GetTopicsByCluster
            | GetKvConfig
            | GetBrokerConfig
            | GetBrokerRuntimeInfo
            | ViewBrokerStatsData
            | GetAllTopicConfig
            | GetSystemTopicListFromBroker
            | GetTopicConfigList
            | GetTopicConfig
            | GetAllSubscriptionGroupConfig
            | GetSubscriptionGroupConfig
            | GetTopicStatsInfo
            | GetAllConsumerOffset
            | GetConsumeStats
            | GetConsumerConnectionList
            | GetConsumerRunningInfo
            | GetConsumerListByGroup
            | QueryConsumerOffset
            | GetMinOffset
            | GetMaxOffset
            | SearchOffsetByTimestamp
            | QueryMessage
            | ViewMessageById
            | PullMessage
            | LitePullMessage
            | GetBrokerHaStatus
            | GetColdDataFlowCtrInfo
            | ControllerGetMetadataInfo
            | ControllerGetReplicaInfo
            | GetControllerConfig
            | AuthGetUser
            | AuthListUsers
            | AuthGetAcl
            | AuthListAcl
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    // Every write code the allowlist names, for any command.
    fn write_codes() -> Vec<RequestCode> {
        use RequestCode::*;
        vec![
            DeleteTopicInNamesrv,
            PutKvConfig,
            DeleteKvConfig,
            UpdateNamesrvConfig,
            AddWritePermOfBroker,
            WipeWritePermOfBroker,
            ControllerElectMaster,
            CleanBrokerData,
            UpdateControllerConfig,
            ResetMasterFlushOffset,
            DeleteTopicInBrokerList,
            DeleteTopicInBroker,
            UpdateAndCreateTopic,
            UpdateAndCreateStaticTopic,
            AuthCreateUser,
            AuthUpdateUser,
            AuthDeleteUser,
            AuthCreateAcl,
            AuthUpdateAcl,
            AuthDeleteAcl,
            CleanExpiredConsumequeue,
            CleanUnusedTopic,
            DeleteExpiredCommitlog,
            SetCommitlogReadMode,
            UpdateBrokerConfig,
            SwitchTimerEngine,
            UpdateColdDataFlowCtrConfig,
            RemoveColdDataFlowCtrConfig,
            DeleteSubscriptionGroup,
            DeleteSubscriptionGroupList,
            UpdateAndCreateSubscriptionGroupList,
            UpdateAndCreateSubscriptionGroup,
            ExportRocksdbConfigToJson,
            PopRollback,
            CloneGroupOffset,
            UpdateConsumerOffset,
            InvokeBrokerToResetOffset,
            TriggerLiteDispatch,
            ConsumeMessageDirectly,
            SendMessage,
            SendMessageV2,
            SendBatchMessage,
        ]
    }

    /// The peers a command may write to, each with its allowed codes.
    type Allowed = Vec<(OperatorTarget, Vec<RequestCode>)>;

    #[test]
    fn dangerous_commands_may_write_only_their_own_codes_to_their_own_peer() {
        use OperatorTarget::*;
        use RequestCode::*;
        let ns = || NameServer;
        let master = || Master("broker-a".into());
        let replica = || Replica("127.0.0.1:10912".into());
        let controller = || Controller(0);
        // (command, peer that may receive the write, allowed codes). Every other
        // peer and every other write code must be refused.
        let expected: Vec<(&str, Allowed)> = vec![
            (
                "topic.delete",
                vec![
                    (ns(), vec![DeleteTopicInNamesrv]),
                    (master(), vec![DeleteTopicInBrokerList, DeleteTopicInBroker]),
                ],
            ),
            ("namesrv.kv.delete", vec![(ns(), vec![DeleteKvConfig])]),
            ("namesrv.write_perm.wipe", vec![(ns(), vec![WipeWritePermOfBroker])]),
            ("auth.user.delete", vec![(master(), vec![AuthDeleteUser])]),
            ("auth.acl.delete", vec![(master(), vec![AuthDeleteAcl])]),
            (
                "broker.clean_expired_cq",
                vec![(master(), vec![CleanExpiredConsumequeue])],
            ),
            (
                "broker.delete_expired_commit_log",
                vec![(master(), vec![DeleteExpiredCommitlog])],
            ),
            ("broker.clean_unused_topic", vec![(master(), vec![CleanUnusedTopic])]),
            (
                "broker.reset_master_flush_offset",
                vec![(replica(), vec![ResetMasterFlushOffset])],
            ),
            (
                "broker.cold_data_flow_ctr_remove",
                vec![(master(), vec![RemoveColdDataFlowCtrConfig])],
            ),
            ("broker.switch_timer_engine", vec![(master(), vec![SwitchTimerEngine])]),
            (
                "controller.elect_master",
                vec![(controller(), vec![ControllerElectMaster])],
            ),
            ("controller.metadata.clean", vec![(controller(), vec![CleanBrokerData])]),
            (
                "consumer.delete_subscription_group",
                vec![(master(), vec![DeleteSubscriptionGroup, DeleteSubscriptionGroupList])],
            ),
            (
                "offset.skip_accumulated",
                vec![(master(), vec![UpdateConsumerOffset, InvokeBrokerToResetOffset])],
            ),
            // Runs through the supervised review path, never this dispatcher.
            ("offset.reset_by_time", vec![]),
            (
                "offset.reset_by_time_old",
                vec![(master(), vec![UpdateConsumerOffset, InvokeBrokerToResetOffset])],
            ),
            ("static_topic.remap", vec![(master(), vec![UpdateAndCreateStaticTopic])]),
        ];
        for (command, allowed) in expected {
            for (label, target) in [
                ("nameserver", ns()),
                ("master", master()),
                ("replica", replica()),
                ("controller", controller()),
                ("local", Local),
            ] {
                let codes = allowed
                    .iter()
                    .find(|(peer, _)| *peer == target)
                    .map(|(_, codes)| codes.as_slice())
                    .unwrap_or_default();
                for code in write_codes() {
                    assert_eq!(
                        permitted_write(command, &target, code),
                        codes.contains(&code),
                        "{command} {label} {code:?}"
                    );
                }
            }
        }
    }
}
