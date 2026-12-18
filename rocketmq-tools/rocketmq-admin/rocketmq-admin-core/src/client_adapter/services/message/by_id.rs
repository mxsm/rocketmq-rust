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

//! A physical ID names a Broker socket. Check the requested scope before
//! using it, and keep direct delivery separate from producing a new message.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Instant;

use cheetah_string::CheetahString;
use rocketmq_client_rust::{ClientError, ClientRuntime, ConsumerAdmin as _, DefaultMQAdminExt, TopicAdmin as _};
use rocketmq_error::Result as CanonicalResult;
use rocketmq_model::common::message::MessageConst;
use rocketmq_model::common::mix_all;
use rocketmq_model::lite;
use rocketmq_model::message::{MessageQueue, StoredMessage, SystemKey};
use rocketmq_protocol::common::message::message_decoder::decode_message_id;

use super::{
    admin_builder_with_credentials, trim_required_cheetah, DirectConsumeMessageRequest,
    DirectConsumeMessageResultDetail, MessageIdLookupStatus, MessageService, QueryMessageByIdRequest, DEFAULT_CLUSTER,
};
use crate::client_adapter::services::cluster::endpoint_key;
use crate::client_adapter::services::errors;
use crate::client_adapter::services::producer::ProducerService;
use crate::core::security::AdminCredentials;

/// The operator must explicitly choose one delivery method. A direct invocation
/// targets an online push consumer. A resend creates a new message.
pub enum MessageDelivery {
    Direct { consumer_group: String, client_id: String },
    Resend { unit_name: Option<String> },
}

pub(super) enum DirectConsumeError {
    RunningInfo(ClientError),
    Delivery(ClientError),
}

pub(super) struct ResendTarget {
    broker: CheetahString,
    master: SocketAddr,
}

impl QueryMessageByIdRequest {
    fn logical_queue(&self) -> Option<&str> {
        mix_all::is_lmq(Some(self.topic.as_str())).then_some(self.topic.as_str())
    }

    fn validate_lmq_parent(&self, queue: &str) -> CanonicalResult<()> {
        let parent = self.cluster.as_deref().filter(|name| !name.trim().is_empty());
        if parent.is_none()
            || mix_all::is_lmq(parent)
            || queue == mix_all::LMQ_PREFIX
            || queue.contains(mix_all::MULTI_DISPATCH_QUEUE_SPLITTER)
            || (lite::is_lite_topic_queue(queue) && lite::get_parent_topic(queue).as_deref() != parent)
        {
            return Err(errors::admin_validation_failed(
                "cluster",
                "an LMQ requires its physical parent topic",
            ));
        }
        Ok(())
    }

    // The LMQ index points at the original record on its parent topic. A
    // matching parent alone does not prove the record belongs to this queue.
    fn matches_topic(&self, message: &StoredMessage) -> bool {
        let Some(queue) = self.logical_queue() else {
            return message.topic() == &self.topic;
        };
        self.cluster.as_ref() == Some(message.topic())
            && message
                .property(SystemKey::InnerMultiDispatch)
                .is_some_and(|destinations| {
                    destinations
                        .split(mix_all::MULTI_DISPATCH_QUEUE_SPLITTER)
                        .any(|name| name == queue)
                })
            && message
                .property(MessageConst::PROPERTY_LITE_TOPIC)
                .is_none_or(|child| lite::to_lmq_name(message.topic().as_str(), child).as_deref() == Some(queue))
    }

    /// Limit physical IDs to Brokers advertised for this topic and cluster.
    ///
    /// # Errors
    /// An explicit cluster must be nonblank and needs a topic for route discovery.
    pub fn with_cluster(mut self, cluster: impl Into<String>) -> CanonicalResult<Self> {
        if self.topic.is_empty() {
            return Err(errors::admin_validation_failed(
                "topic",
                "cluster selection requires a topic",
            ));
        }
        self.cluster = Some(trim_required_cheetah("cluster", cluster)?);
        Ok(self)
    }

    /// Resolve all selected Brokers before processing the first ID. The client
    /// looks up physical IDs by socket, so passing a cluster name alone cannot
    /// constrain the destination.
    pub(super) async fn resolve_scope(
        &self,
        admin: &DefaultMQAdminExt,
        delivery: Option<&MessageDelivery>,
    ) -> CanonicalResult<Option<Vec<ResendTarget>>> {
        let logical = self.logical_queue();
        if let Some(queue) = logical {
            self.validate_lmq_parent(queue)?;
        }
        let Some(cluster) = &self.cluster else { return Ok(None) };
        let route_topic = if logical.is_some() { cluster } else { &self.topic };
        let route = admin
            .examine_topic_route_info(route_topic.clone())
            .await
            .map_err(|error| errors::mutation_error("examine_topic_route_info", error))?
            .ok_or_else(|| errors::broker_operation_failed("queryMessage", "missing topic route"))?;
        let invalid_route =
            || errors::broker_operation_failed("queryMessage", "source or destination outside the selected route");
        let mut owners = HashMap::new();
        let mut names = HashMap::new();
        for broker in &route.broker_datas {
            *names.entry(broker.broker_name()).or_insert(0) += 1;
            for addr in broker.broker_addrs().values() {
                if let Some(key) = endpoint_key(addr) {
                    owners
                        .entry(key)
                        .and_modify(|owner| *owner = None)
                        .or_insert(Some(broker));
                }
            }
        }
        let mut targets = matches!(delivery, Some(MessageDelivery::Resend { .. }))
            .then(|| Vec::with_capacity(self.message_ids.len()));
        for id in &self.message_ids {
            let decoded = decode_message_id(id).map_err(|e| errors::admin_validation_failed("msgId", e))?;
            let key = endpoint_key(&decoded.address.to_string()).ok_or_else(invalid_route)?;
            let broker = owners.get(&key).copied().flatten().ok_or_else(invalid_route)?;
            if logical.is_none() && broker.cluster() != cluster.as_str() {
                return Err(invalid_route());
            }
            if let Some(targets) = &mut targets {
                let primary = broker.broker_addrs().get(&0).ok_or_else(invalid_route)?;
                let key = endpoint_key(primary).ok_or_else(invalid_route)?;
                if names.get(broker.broker_name()) != Some(&1) || owners.get(&key).copied().flatten().is_none() {
                    return Err(invalid_route());
                }
                targets.push(ResendTarget {
                    broker: broker.broker_name().clone(),
                    master: primary.parse().map_err(|_| invalid_route())?,
                });
            }
        }
        Ok(targets)
    }

    /// VIEW_MESSAGE_BY_ID looks up a physical offset and does not enforce
    /// the topic in the header. Verify the record before displaying or sending it.
    async fn verified_message(&self, admin: &DefaultMQAdminExt, id: &CheetahString) -> CanonicalResult<StoredMessage> {
        let decoded = decode_message_id(id).map_err(|e| errors::admin_validation_failed("msgId", e))?;
        let message = admin
            .query_message(
                self.cluster
                    .clone()
                    .unwrap_or_else(|| CheetahString::from_static_str(DEFAULT_CLUSTER)),
                self.topic.clone(),
                id.clone(),
            )
            .await
            .map_err(|error| errors::mutation_error("queryMessage", error))?;
        if message.meta.commit_log_offset != decoded.offset || !self.matches_topic(&message) {
            return Err(errors::broker_operation_failed(
                "queryMessage",
                "source message identity mismatch",
            ));
        }
        Ok(message)
    }

    pub(super) async fn scoped_lookup(
        &self,
        admin: &DefaultMQAdminExt,
        id: &CheetahString,
    ) -> CanonicalResult<MessageIdLookupStatus> {
        let start = Instant::now();
        let message = self.verified_message(admin, id).await?;
        Ok(MessageIdLookupStatus::Found {
            broker_addr: SocketAddr::from(message.meta.store_host).to_string(),
            message: Box::new(message),
            query_time_ms: start.elapsed().as_millis() as u64,
        })
    }
}

impl MessageService {
    /// Preserve typed failures for writes. Other commands expose the two
    /// failure phases separately in their existing per-message reports.
    pub(super) async fn try_direct_consume(
        admin: &DefaultMQAdminExt,
        request: &DirectConsumeMessageRequest,
    ) -> Result<Option<DirectConsumeMessageResultDetail>, DirectConsumeError> {
        let info = admin
            .get_consumer_running_info(
                request.consumer_group.clone(),
                request.client_id.clone(),
                false,
                Some(false),
            )
            .await
            .map_err(DirectConsumeError::RunningInfo)?;
        if !info.is_push_type() {
            return Ok(None);
        }
        let result = admin
            .consume_message_directly_ext(
                request
                    .cluster
                    .clone()
                    .unwrap_or_else(|| CheetahString::from_static_str(DEFAULT_CLUSTER)),
                request.consumer_group.clone(),
                request.client_id.clone(),
                request.topic.clone(),
                request.msg_id.clone(),
            )
            .await
            .map_err(DirectConsumeError::Delivery)?;
        Ok(Some(DirectConsumeMessageResultDetail::from_result(&result)))
    }

    /// Deliver the selected messages in input order without displaying their bodies.
    ///
    /// # Errors
    /// Stops on the first failed lookup, scope mismatch or unacknowledged delivery.
    /// Earlier messages may have been delivered. A failure must not be retried blindly.
    pub async fn deliver_message_by_id_with_credentials(
        request: QueryMessageByIdRequest,
        delivery: MessageDelivery,
        credentials: Option<AdminCredentials>,
        client_runtime: Arc<ClientRuntime>,
    ) -> CanonicalResult<()> {
        if request.topic.is_empty() || request.message_ids.is_empty() {
            return Err(errors::admin_validation_failed(
                "topic",
                "delivery requires a topic and message IDs",
            ));
        }
        let mut admin =
            admin_builder_with_credentials(request.admin_builder(), credentials.clone(), client_runtime.clone())
                .build_and_start()
                .await?;
        let result = Self::deliver_with_admin(&admin, &request, delivery, credentials, client_runtime).await;
        admin.shutdown().await;
        result
    }

    async fn deliver_with_admin(
        admin: &DefaultMQAdminExt,
        request: &QueryMessageByIdRequest,
        delivery: MessageDelivery,
        credentials: Option<AdminCredentials>,
        client_runtime: Arc<ClientRuntime>,
    ) -> CanonicalResult<()> {
        let targets = request.resolve_scope(admin, Some(&delivery)).await?;
        for (index, id) in request.message_ids.iter().enumerate() {
            let message = request.verified_message(admin, id).await?;
            match &delivery {
                MessageDelivery::Direct {
                    consumer_group,
                    client_id,
                } => {
                    let direct = DirectConsumeMessageRequest::try_new(
                        request.topic.to_string(),
                        id.to_string(),
                        consumer_group.as_str(),
                        client_id.as_str(),
                        request.cluster.as_ref().map(ToString::to_string),
                    )?;
                    let detail = Self::try_direct_consume(admin, &direct)
                        .await
                        .map_err(|error| match error {
                            DirectConsumeError::RunningInfo(error) => {
                                errors::mutation_error("getConsumerRunningInfo", error)
                            }
                            DirectConsumeError::Delivery(error) => {
                                errors::mutation_error("consumeMessageDirectly", error)
                            }
                        })?
                        .ok_or_else(|| {
                            errors::broker_operation_failed("consumeMessageDirectly", "client is not a push consumer")
                        })?;
                    if detail.consume_result.as_deref() != Some("CR_SUCCESS") {
                        return Err(errors::broker_operation_failed(
                            "consumeMessageDirectly",
                            "delivery was not acknowledged",
                        ));
                    }
                }
                MessageDelivery::Resend { unit_name } => {
                    let target = targets.as_ref().map(|targets| {
                        let selected = &targets[index];
                        (
                            MessageQueue::from_parts(
                                message.topic().clone(),
                                selected.broker.clone(),
                                message.queue_id(),
                            ),
                            selected.master,
                        )
                    });
                    ProducerService::resend_stored_message_with_credentials(
                        &message,
                        request.logical_queue(),
                        unit_name.as_deref(),
                        request.namesrv_addr.as_deref(),
                        target,
                        credentials.clone(),
                        client_runtime.clone(),
                    )
                    .await?;
                }
            }
        }
        Ok(())
    }
}
