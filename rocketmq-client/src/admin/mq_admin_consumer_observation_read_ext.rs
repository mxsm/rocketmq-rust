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

//! Exact-Broker, read-only Consumer observation capability.

use crate::ClientError;
use cheetah_string::CheetahString;
use rocketmq_model::message::MessageQueue;
use rocketmq_protocol::code::response_code::ResponseCode;
use rocketmq_protocol::protocol::admin::consume_stats::ConsumeStats;
use rocketmq_protocol::protocol::admin::consume_stats_list::ConsumeStatsList;
use rocketmq_protocol::protocol::body::consumer_connection::ConsumerConnection;
use rocketmq_protocol::protocol::header::get_consume_stats_in_broker_header::GetConsumeStatsInBrokerHeader;
use rocketmq_protocol::protocol::header::get_consume_stats_request_header::GetConsumeStatsRequestHeader;
use rocketmq_protocol::protocol::header::query_consumer_offset_request_header::QueryConsumerOffsetRequestHeader;
use rocketmq_protocol::protocol::header::query_consumer_offset_response_header::{
    OffsetPlanObservation, OFFSET_PLAN_PROOF,
};
use rocketmq_transport::api::TransportContractViolation;

use super::default_mq_admin_ext::DefaultMQAdminExt;
use super::mq_admin_read_ext::MQAdminReadExt;
use super::mq_admin_read_ext::SubscriptionGroupConfigVersioned;

#[derive(Debug, Clone)]
pub enum ConsumerGroupConfigRead {
    Present(Box<SubscriptionGroupConfigVersioned>),
    Absent,
}

#[derive(Debug, Clone)]
pub enum ConsumerConnectionRead {
    Online(ConsumerConnection),
    Offline,
}

#[derive(Debug)]
pub enum ConsumerProgressRead {
    Observed(ConsumeStats),
    Absent,
}

#[allow(async_fn_in_trait)]
pub trait MQAdminConsumerObservationReadExt: Send {
    async fn consumer_group_config_at(
        &self,
        broker_addr: CheetahString,
        consumer_group: CheetahString,
    ) -> crate::ClientResult<ConsumerGroupConfigRead>;

    async fn consumer_connection_at(
        &self,
        broker_addr: CheetahString,
        consumer_group: CheetahString,
    ) -> crate::ClientResult<ConsumerConnectionRead>;

    async fn consumer_progress_at(
        &self,
        broker_addr: CheetahString,
        consumer_group: CheetahString,
    ) -> crate::ClientResult<ConsumerProgressRead>;
}

impl MQAdminConsumerObservationReadExt for DefaultMQAdminExt {
    async fn consumer_group_config_at(
        &self,
        broker_addr: CheetahString,
        consumer_group: CheetahString,
    ) -> crate::ClientResult<ConsumerGroupConfigRead> {
        match MQAdminReadExt::subscription_group_config_with_version(self, broker_addr, consumer_group).await {
            Ok(config) => Ok(ConsumerGroupConfigRead::Present(Box::new(config))),
            Err(error) if broker_response_is(&error, ResponseCode::SubscriptionGroupNotExist) => {
                Ok(ConsumerGroupConfigRead::Absent)
            }
            Err(error) => Err(error),
        }
    }

    async fn consumer_connection_at(
        &self,
        broker_addr: CheetahString,
        consumer_group: CheetahString,
    ) -> crate::ClientResult<ConsumerConnectionRead> {
        match MQAdminReadExt::observe_consumer_connection_at(self, consumer_group, broker_addr).await {
            Ok(connection) if connection.get_connection_set().is_empty() => Ok(ConsumerConnectionRead::Offline),
            Ok(connection) => Ok(ConsumerConnectionRead::Online(connection)),
            Err(error) if broker_response_is(&error, ResponseCode::ConsumerNotOnline) => {
                Ok(ConsumerConnectionRead::Offline)
            }
            Err(error) => Err(error),
        }
    }

    async fn consumer_progress_at(
        &self,
        broker_addr: CheetahString,
        consumer_group: CheetahString,
    ) -> crate::ClientResult<ConsumerProgressRead> {
        match MQAdminReadExt::examine_consume_stats(self, consumer_group, None, None, Some(broker_addr), None).await {
            Ok(stats) => Ok(ConsumerProgressRead::Observed(stats)),
            Err(error) if broker_response_is(&error, ResponseCode::SubscriptionGroupNotExist) => {
                Ok(ConsumerProgressRead::Absent)
            }
            Err(error) => Err(error),
        }
    }
}

// Additive methods leave the existing observation trait and its implementors unchanged.
impl DefaultMQAdminExt {
    /// Request 317 for all groups and topics on one exact Broker, without a route lookup.
    /// Only an unsupported request or an oversized frame returns `Ok(None)`. The caller
    /// can then decide whether its budget permits individual group reads.
    ///
    /// # Errors
    /// Rejects an empty endpoint, VIP redirection, or any other session, RPC or decoding failure.
    pub async fn fetch_consume_stats_in_broker_at(
        &self,
        endpoint: &str,
    ) -> crate::ClientResult<Option<ConsumeStatsList>> {
        if self.client_config().is_vip_channel_enabled() || endpoint.trim().is_empty() {
            return Err(ClientError::response_process_failed(
                "fetch_consume_stats_in_broker",
                "an exact target is required",
            ));
        }
        let result = self
            .inner()
            .mq_client_api()?
            .fetch_consume_stats_in_broker(
                &endpoint.into(),
                GetConsumeStatsInBrokerHeader { is_order: false },
                self.inner().remoting_timeout_millis()?,
            )
            .await;
        match result {
            Ok(stats) => Ok(Some(stats)),
            Err(error)
                if broker_response_is(&error, ResponseCode::RequestCodeNotSupported)
                    || matches!(
                        error.source_ref::<TransportContractViolation>(),
                        Some(TransportContractViolation::InboundFrameTooLarge { .. })
                    ) =>
            {
                Ok(None)
            }
            Err(error) => Err(error),
        }
    }

    /// Uncached 106 against one configured NameServer. The body is limited to 1 MiB.
    ///
    /// # Errors
    /// Fails on invalid input, unavailable session or transport failure.
    pub async fn cluster_observation_at(
        &self,
        endpoint: CheetahString,
    ) -> crate::ClientResult<super::NameserverReadReply> {
        self.inner()
            .mq_client_api()?
            .cluster_observation_at(endpoint, self.inner().remoting_timeout_millis()?)
            .await
    }

    /// Strict single-topic 208 on a pinned master, without route lookup or fallback.
    /// A response over 16 MiB or the remaining row budget returns `Ok(None)`.
    ///
    /// # Errors
    /// Fails on invalid input, VIP mode, a missing session, an RPC error or malformed data.
    pub async fn queue_stats_at(
        &self,
        endpoint: &str,
        group: &str,
        topic: &str,
        remaining: &mut usize,
    ) -> crate::ClientResult<Option<ConsumeStats>> {
        self.check_sample_target(endpoint, topic)?;
        if group.trim().is_empty() {
            return Err(ClientError::response_process_failed("queue_stats_at", "required group"));
        }
        let header = GetConsumeStatsRequestHeader {
            consumer_group: group.into(),
            topic: topic.into(),
            topic_list: None,
            topic_request_header: None,
        };
        let body = self
            .inner()
            .mq_client_api()?
            .consume_stats_body(&endpoint.into(), header, self.inner().remoting_timeout_millis()?)
            .await?;
        if body.len() > 16 * 1024 * 1024 {
            return Ok(None);
        }
        ConsumeStats::decode_strict_limited(&body, remaining).map_err(ClientError::from)
    }

    /// Query 14 without the automatic initial zero. Only code 22 means absent.
    ///
    /// # Errors
    /// Fails on invalid input, VIP mode, a missing session or any other failed RPC.
    pub async fn queue_commit_at(
        &self,
        endpoint: &str,
        group: &str,
        queue: &MessageQueue,
    ) -> crate::ClientResult<Option<i64>> {
        self.check_sample_target(endpoint, queue.topic_str())?;
        if group.trim().is_empty() || queue.queue_id() < 0 {
            return Err(ClientError::response_process_failed(
                "queue_commit_at",
                "invalid group or queue",
            ));
        }
        match self
            .inner()
            .mq_client_api()?
            .query_consumer_offset(
                endpoint,
                commit_header(group, queue),
                self.inner().remoting_timeout_millis()?,
            )
            .await
        {
            Ok(offset) => Ok(Some(offset)),
            Err(error) if broker_response_is(&error, ResponseCode::QueryNotFound) => Ok(None),
            Err(error) => Err(error),
        }
    }

    /// Read the optional conditional-table evidence alongside query 14.
    /// The caller must verify the returned scope, generation and capabilities.
    ///
    /// # Errors
    /// Rejects non-exact targeting, malformed evidence and failed RPCs other than 22.
    pub async fn offset_plan_probe_at(
        &self,
        endpoint: &str,
        group: &str,
        queue: &MessageQueue,
    ) -> crate::ClientResult<OffsetPlanObservation> {
        self.check_sample_target(endpoint, queue.topic_str())?;
        if group.trim().is_empty() || queue.queue_id() < 0 {
            return Err(ClientError::response_process_failed(
                "offset_plan_probe",
                "invalid group or queue",
            ));
        }
        let api = self.inner().mq_client_api()?;
        let response = api
            .offset_plan_reply(
                endpoint,
                commit_header(group, queue),
                self.inner().remoting_timeout_millis()?,
            )
            .await?;
        let invalid = || ClientError::response_process_failed("offset_plan_probe", "invalid evidence");
        let offset = match ResponseCode::from(response.code()) {
            ResponseCode::Success => Some(
                response
                    .ext_field("offset")
                    .and_then(|s| s.parse::<i64>().ok())
                    .ok_or_else(invalid)?,
            ),
            ResponseCode::QueryNotFound if response.ext_field("offset").is_none() => None,
            _ => {
                return Err(ClientError::broker_operation_failed(
                    "offset_plan_probe",
                    response.code(),
                    "read failed",
                ))
            }
        };
        let proof = match response.ext_field(OFFSET_PLAN_PROOF) {
            None => None,
            Some(value) if value.len() <= 4096 => Some(serde_json::from_str(value).map_err(|_| invalid())?),
            _ => return Err(invalid()),
        };
        Ok(OffsetPlanObservation { offset, proof })
    }

    /// Search one pinned queue (29, lower boundary), without retrying on a replica.
    ///
    /// # Errors
    /// Rejects invalid arguments, VIP mode, missing sessions and failed RPCs.
    pub async fn rewind_candidate_at(
        &self,
        endpoint: &str,
        queue: &MessageQueue,
        timestamp: i64,
    ) -> crate::ClientResult<i64> {
        use rocketmq_model::common::boundary_type::BoundaryType;
        self.check_sample_target(endpoint, queue.topic_str())?;
        if queue.queue_id() < 0 || timestamp < 0 {
            return Err(ClientError::response_process_failed(
                "rewind_candidate",
                "invalid queue or timestamp",
            ));
        }
        self.inner()
            .mq_client_api()?
            .search_offset_by_timestamp(
                endpoint,
                queue,
                timestamp,
                BoundaryType::Lower,
                self.inner().remoting_timeout_millis()?,
            )
            .await
    }

    /// Read the queue maximum (30) directly from the same master.
    ///
    /// # Errors
    /// Fails on invalid input, VIP mode, a missing session or an RPC failure.
    pub async fn queue_maximum_at(&self, endpoint: &str, queue: &MessageQueue) -> crate::ClientResult<i64> {
        self.check_sample_target(endpoint, queue.topic_str())?;
        if queue.queue_id() < 0 {
            return Err(ClientError::response_process_failed(
                "queue_maximum_at",
                "invalid queue",
            ));
        }
        self.inner()
            .mq_client_api()?
            .get_max_offset(endpoint, queue, self.inner().remoting_timeout_millis()?)
            .await
    }

    pub(super) fn check_sample_target(&self, endpoint: &str, topic: &str) -> crate::ClientResult<()> {
        if self.client_config().is_vip_channel_enabled() || endpoint.trim().is_empty() || topic.trim().is_empty() {
            return Err(ClientError::response_process_failed(
                "queue_sample",
                "an exact target is required",
            ));
        }
        Ok(())
    }
}

fn commit_header(group: &str, queue: &MessageQueue) -> QueryConsumerOffsetRequestHeader {
    let mut header = QueryConsumerOffsetRequestHeader::new(group, queue.topic().clone(), queue.queue_id());
    header.set_zero_if_not_found = Some(false);
    header
}

fn broker_response_is(error: &ClientError, expected: ResponseCode) -> bool {
    error.broker_response_code() == Some(expected.to_i32())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn queue_commit_wire_header_explicitly_disables_synthetic_zero() {
        use rocketmq_protocol::code::request_code::RequestCode;
        use rocketmq_protocol::protocol::{EncodedFrame, RemotingCommand};

        let queue = MessageQueue::from_parts("Orders", "broker-a", 7);
        let command =
            RemotingCommand::create_request_command(RequestCode::QueryConsumerOffset, commit_header("group", &queue));
        let mut wire = bytes::BytesMut::from(EncodedFrame::from_command(command).unwrap().into_bytes().as_ref());
        let decoded = RemotingCommand::decode_with_max_frame_bytes(&mut wire, 4096)
            .unwrap()
            .unwrap();
        assert_eq!(decoded.code(), 14);
        assert_eq!(decoded.ext_field("setZeroIfNotFound").unwrap(), "false");
        assert_eq!(decoded.ext_field("topic").unwrap(), "Orders");
        assert_eq!(decoded.ext_field("consumerGroup").unwrap(), "group");
        assert_eq!(decoded.ext_field("queueId").unwrap(), "7");
    }

    #[test]
    fn only_exact_broker_response_codes_are_closed_states() {
        let missing = ClientError::broker_operation_failed(
            "BROKER_OPERATION",
            ResponseCode::SubscriptionGroupNotExist.to_i32(),
            "must not be inspected",
        );
        let offline = ClientError::broker_operation_failed(
            "BROKER_OPERATION",
            ResponseCode::ConsumerNotOnline.to_i32(),
            "must not be inspected",
        );
        let unavailable = ClientError::broker_operation_failed(
            "BROKER_OPERATION",
            ResponseCode::SystemError.to_i32(),
            "consumer not online",
        );

        assert!(broker_response_is(&missing, ResponseCode::SubscriptionGroupNotExist));
        assert!(broker_response_is(&offline, ResponseCode::ConsumerNotOnline));
        assert!(!broker_response_is(&unavailable, ResponseCode::ConsumerNotOnline));
    }
}
