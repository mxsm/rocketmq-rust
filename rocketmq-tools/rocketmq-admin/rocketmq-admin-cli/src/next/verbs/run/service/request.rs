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

//! Build typed service inputs from the reviewed selection, never from
//! process defaults. Only closed acknowledgement evidence leaves this file.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use rocketmq_admin_core::client_adapter::services::broker::{
    BrokerOptionalTarget, BrokerService, CleanExpiredConsumeQueueRequest, ResetMasterFlushOffsetRequest,
    SwitchTimerEngineRequest,
};
use rocketmq_admin_core::client_adapter::services::cluster::{ClusterSendMessageRtRequest, ClusterService};
use rocketmq_admin_core::client_adapter::services::lite::{LiteService, TriggerLiteDispatchRequest};
use rocketmq_admin_core::client_adapter::services::message::{
    DirectConsumeMessageRequest, DirectConsumeMessageStatus, MessageService,
};
use rocketmq_admin_core::client_adapter::services::producer::{
    CheckMessageSendRtRequest, ProducerService, SendMessageRequest, SendMessageStatusRequest,
};
use rocketmq_admin_core::read_client_adapter::DoctorRequest;
use rocketmq_model::common::topic::TopicValidator;
use rocketmq_protocol::protocol::subscription::subscription_group_config::validate_subscription_group_name;

use super::{AdminCredentials, Call, ClientRuntime, Error, canonical_remoting_endpoint};

pub(super) enum Request {
    CleanCq(CleanExpiredConsumeQueueRequest),
    CleanTopics(BrokerOptionalTarget),
    CleanLog(BrokerOptionalTarget),
    Flush(ResetMasterFlushOffsetRequest),
    Switch(SwitchTimerEngineRequest),
    Lite(TriggerLiteDispatchRequest),
    Send(SendMessageRequest),
    Deliver(DirectConsumeMessageRequest),
    Broker(SendMessageStatusRequest),
    Topic(CheckMessageSendRtRequest),
    Cluster(ClusterSendMessageRtRequest),
}

const INVALID: Error = Error::Usage("Invalid arguments for the selected operation.");

fn identifier(value: &str) -> bool {
    !value.is_empty() && !value.chars().any(|c| c.is_whitespace() || c.is_control())
}

impl Call {
    pub(super) fn prepare(&self, pins: &DoctorRequest, names: &[String]) -> Result<Request, Error> {
        let selection = names.iter().map(String::as_str).collect::<BTreeSet<_>>();
        if selection.len() != names.len() || selection.iter().any(|name| pins.master_address(name).is_none()) {
            return Err(Error::InventoryChanged);
        }
        let name = names.first().ok_or(Error::InventoryChanged)?;
        let addr = pins.master_address(name).ok_or(Error::InventoryChanged)?;
        match self {
            Self::CheckCluster { .. } if !selection.iter().copied().eq(pins.masters()) => {
                return Err(Error::InventoryChanged);
            }
            Self::Send { queue: None, .. } | Self::CheckTopic { .. } | Self::CheckCluster { .. } => {}
            _ if names.len() != 1 => return Err(Error::Usage("Select exactly one Broker for this operation.")),
            _ => {}
        }
        self.check_fields(pins)?;
        self.build(pins, name, addr).map_err(|_| INVALID)
    }

    fn check_fields(&self, pins: &DoctorRequest) -> Result<(), Error> {
        let (_, _, route) = self.guard();
        if route.is_some_and(|topic| !TopicValidator::validate_topic(topic).valid()) {
            return Err(Error::Usage("Expected a valid Topic name."));
        }
        match self {
            Self::ResetFlushOffset {
                replica_id, endpoint, ..
            } => {
                if *replica_id == 0
                    || canonical_remoting_endpoint(endpoint).as_ref() != Some(endpoint)
                    || pins.master_name(endpoint).is_some()
                    || endpoint == pins.nameserver()
                {
                    return Err(Error::Usage("Select a registered replica with a nonzero ID."));
                }
            }
            Self::SwitchTimer { role } if !matches!(role.as_str(), "F" | "R") => {
                return Err(Error::Usage("Select timer engine F or R."));
            }
            Self::LiteDispatch { group, client_id, .. } | Self::Deliver { group, client_id, .. } => {
                if validate_subscription_group_name(group).is_err()
                    || (!client_id.is_empty() && !identifier(client_id))
                    || matches!(self, Self::Deliver { message_id, .. } if !identifier(message_id) || client_id.is_empty())
                {
                    return Err(INVALID);
                }
            }
            Self::Send {
                topic,
                body,
                keys,
                tags,
                queue,
            } => {
                if TopicValidator::is_not_allowed_send_topic(topic) || queue.is_some_and(|q| q < 0) {
                    return Err(INVALID);
                }
                // The legacy constructor normalizes all three strings. A
                // confirmed command must never send a different payload.
                if body.is_empty()
                    || body.len() > 4 * 1024 * 1024
                    || body.trim() != body
                    || [keys, tags]
                        .into_iter()
                        .flatten()
                        .any(|v| v.is_empty() || v.trim() != v || v.chars().any(char::is_control))
                {
                    return Err(Error::Usage(
                        "Use a nonempty body of at most 4 MiB and omit surrounding whitespace in the body, keys and tags.",
                    ));
                }
            }
            Self::CheckBroker { count, size }
            | Self::CheckTopic { count, size, .. }
            | Self::CheckCluster { count, size } => {
                if !(1..=1000).contains(count) || !(1..=1_048_576).contains(size) {
                    return Err(Error::Usage(
                        "Use a count of 1 to 1000 and a size of 1 to 1048576 bytes.",
                    ));
                }
                if matches!(self, Self::CheckTopic { topic, .. } if *count < 2 || TopicValidator::is_not_allowed_send_topic(topic))
                {
                    return Err(Error::Usage(
                        "A Topic send check requires a sendable Topic and at least two messages.",
                    ));
                }
            }
            Self::CleanCq { .. } | Self::CleanTopics | Self::CleanLog | Self::SwitchTimer { .. } => {}
        }
        Ok(())
    }

    fn build(&self, pins: &DoctorRequest, name: &str, addr: &str) -> rocketmq_error::Result<Request> {
        let ns = Some(pins.nameserver().to_owned());
        let master = Some(addr.to_owned());
        Ok(match self {
            Self::CleanCq { topic } => Request::CleanCq(
                CleanExpiredConsumeQueueRequest::try_new(master, None, topic.clone(), false)?
                    .with_optional_namesrv_addr(ns),
            ),
            Self::CleanTopics => {
                Request::CleanTopics(BrokerOptionalTarget::new(master, None)?.with_optional_namesrv_addr(ns))
            }
            Self::CleanLog => {
                Request::CleanLog(BrokerOptionalTarget::new(master, None)?.with_optional_namesrv_addr(ns))
            }
            Self::ResetFlushOffset { endpoint, offset, .. } => Request::Flush(
                ResetMasterFlushOffsetRequest::try_new(Some(endpoint.clone()), Some(*offset))?
                    .with_optional_namesrv_addr(ns),
            ),
            Self::SwitchTimer { role } => {
                Request::Switch(SwitchTimerEngineRequest::try_new(master, None, role)?.with_optional_namesrv_addr(ns))
            }
            Self::LiteDispatch {
                topic,
                group,
                client_id,
            } => Request::Lite(
                TriggerLiteDispatchRequest::try_new(topic, group, Some(client_id.clone()), Some(name.to_owned()))?
                    .with_optional_namesrv_addr(ns),
            ),
            Self::Send {
                topic,
                body,
                keys,
                tags,
                queue,
            } => Request::Send(
                SendMessageRequest::try_new(
                    topic,
                    body,
                    keys.clone(),
                    tags.clone(),
                    queue.map(|_| name.to_owned()),
                    *queue,
                    false,
                )?
                .with_optional_namesrv_addr(ns),
            ),
            Self::Deliver {
                topic,
                message_id,
                group,
                client_id,
            } => Request::Deliver(
                DirectConsumeMessageRequest::try_new(
                    topic,
                    message_id,
                    group,
                    client_id,
                    Some(pins.cluster().to_owned()),
                )?
                .with_optional_namesrv_addr(ns),
            ),
            Self::CheckBroker { count, size } => Request::Broker(
                SendMessageStatusRequest::try_new(name, *size as usize, *count)?
                    .with_selected_producer_namesrv(ns.as_deref()),
            ),
            Self::CheckTopic { topic, count, size } => Request::Topic(
                CheckMessageSendRtRequest::try_new(topic, (*count).into(), *size as usize)?
                    .with_selected_producer_namesrv(ns.as_deref()),
            ),
            Self::CheckCluster { count, size } => Request::Cluster(
                ClusterSendMessageRtRequest::try_new((*count).into(), (*size).into(), Some(pins.cluster().to_owned()))?
                    .with_optional_namesrv_addr(ns)
                    .bind_producer_to_discovery(),
            ),
        })
    }
}

/// A successful RPC can carry a negative service result, or a mixture of
/// successes and failures. Never infer service success from transport alone.
pub(super) enum Evidence {
    All(bool),
    Peers(BTreeMap<String, bool>),
}

impl Evidence {
    pub(super) fn confirms(&self, name: &str) -> bool {
        match self {
            Self::All(ok) => *ok,
            Self::Peers(peers) => peers.get(name) == Some(&true),
        }
    }
}

impl Request {
    pub(super) async fn invoke(
        self,
        credentials: Option<AdminCredentials>,
        client: Arc<ClientRuntime>,
    ) -> rocketmq_error::Result<Evidence> {
        let ok = match self {
            Self::CleanCq(req) => {
                let result =
                    BrokerService::clean_expired_consume_queue_by_request_with_credentials(req, credentials, client)
                        .await?;
                result.cleanup_successes == 1 && result.cleanup_invocations == 1 && result.failures.is_empty()
            }
            Self::CleanTopics(req) => {
                BrokerService::clean_unused_topic_by_request_with_credentials(req, credentials, client)
                    .await?
                    .success
            }
            Self::CleanLog(req) => {
                BrokerService::delete_expired_commit_log_by_request_with_credentials(req, credentials, client)
                    .await?
                    .success
            }
            Self::Flush(req) => {
                BrokerService::reset_master_flush_offset_by_request_with_credentials(req, credentials, client).await?;
                true
            }
            Self::Switch(req) => {
                let result =
                    BrokerService::switch_timer_engine_by_request_with_credentials(req, credentials, client).await?;
                result.broker_addrs.len() == 1 && result.failures.is_empty()
            }
            Self::Lite(req) => {
                let result =
                    LiteService::trigger_lite_dispatch_by_request_with_credentials(req, credentials, client).await?;
                matches!(result.entries.as_slice(), [row] if row.dispatched && Some(&row.broker_name) == result.broker_name.as_ref())
            }
            Self::Send(req) => {
                let queue = req.queue_id();
                let result = ProducerService::send_message_by_request_with_credentials(req, credentials, client)
                    .await?
                    .row;
                let success =
                    result.send_status == "SEND_OK" && queue.is_none_or(|q| result.queue_id.parse::<i32>() == Ok(q));
                return Ok(Evidence::Peers(BTreeMap::from([(result.broker_name, success)])));
            }
            Self::Deliver(req) => {
                let result =
                    MessageService::direct_consume_message_by_request_with_credentials(req, credentials, client)
                        .await?;
                matches!(result.status, DirectConsumeMessageStatus::Consumed(row) if row.consume_result.as_deref() == Some("CR_SUCCESS"))
            }
            Self::Broker(req) => {
                let count = req.count();
                let result =
                    ProducerService::send_message_status_by_request_with_credentials(req, credentials, client).await?;
                // The existing status service exposes SendResult's Display string.
                result.rows.len() == count as usize
                    && result
                        .rows
                        .iter()
                        .all(|r| r.send_result.starts_with("SendResult [sendStatus=SEND_OK,"))
            }
            Self::Topic(req) => {
                let count = req.amount();
                let result =
                    ProducerService::check_message_send_rt_by_request_with_credentials(req, credentials, client)
                        .await?;
                if result.rows.len() as u64 != count {
                    return Ok(Evidence::All(false));
                }
                let mut peers = BTreeMap::new();
                for row in result.rows {
                    if row.broker_name.is_empty() {
                        return Ok(Evidence::All(false));
                    }
                    *peers.entry(row.broker_name).or_insert(true) &= row.send_success;
                }
                return Ok(Evidence::Peers(peers));
            }
            Self::Cluster(req) => {
                let count = req.amount();
                let result =
                    ClusterService::send_message_rt_by_request_with_credentials(req, credentials, client).await?;
                if !result.missing_clusters.is_empty() {
                    return Ok(Evidence::All(false));
                }
                let peers = result
                    .rows
                    .into_iter()
                    .map(|r| (r.broker_name, r.success_count == count && r.fail_count == 0))
                    .collect();
                return Ok(Evidence::Peers(peers));
            }
        };
        Ok(Evidence::All(ok))
    }
}
