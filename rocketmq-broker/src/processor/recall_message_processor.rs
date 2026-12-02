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

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::Weak;

use crate::config::broker_config::BrokerConfig;
use bytes::Bytes;
use cheetah_string::CheetahString;
use rocketmq_error::PublicErrorView;
use rocketmq_error::PROTOCOL_REQUEST_UNSUPPORTED;
use rocketmq_model::common::constant::PermName;
use rocketmq_model::common::message::message_ext::MessageExt;
use rocketmq_model::common::message::message_ext_broker_inner::MessageExtBrokerInner;
use rocketmq_model::common::message::message_single::Message;
use rocketmq_model::common::message::MessageConst;
use rocketmq_model::common::message::MessageTrait;
use rocketmq_model::common::producer::recall_message_handle::RecallMessageHandle;
use rocketmq_protocol::code::request_code::RequestCode;
use rocketmq_protocol::code::response_code::ResponseCode;
use rocketmq_protocol::protocol::header::recall_message_request_header::RecallMessageRequestHeader;
use rocketmq_protocol::protocol::header::recall_message_response_header::RecallMessageResponseHeader;
use rocketmq_protocol::protocol::remoting_command::RemotingCommand;
use rocketmq_protocol::protocol::remoting_command_defaults::application_remoting_command_factory;
use rocketmq_protocol::protocol::remoting_command_defaults::RemotingCommandFactory;
use rocketmq_runtime::common::time_utils::current_millis;
use rocketmq_store::build_canonical_delete_key;
use rocketmq_store::BrokerStatsManager;
use rocketmq_store::BrokerWriteStore;
use rocketmq_store::MessageStoreConfig;
use rocketmq_store::PutMessageResult;
use rocketmq_store::PutMessageStatus;
use rocketmq_store_api::TimerAdmissionRoute;
use rocketmq_store_api::TimerEngineId;
use rocketmq_store_api::TimerRecallRegistration;
use rocketmq_store_api::TimerRecallRequest;
use rocketmq_store_api::TimerRecallStatus;
use rocketmq_transport::api::error_response;
use rocketmq_transport::api::RemotingErrorTarget;
use rocketmq_transport::api::RemotingRequest;
use rocketmq_transport::api::RequestProcessor;
use rocketmq_transport::api::ResponseAction;
use tracing::info;
use tracing::warn;

use crate::broker::broker_runtime_config_state::BrokerPermissionState;
use crate::failover::escape_bridge::EscapeBridge;
use crate::failover::escape_bridge::MessageStoreUnavailable;
use crate::topic::manager::topic_config_manager::TopicConfigManager;

const RECALL_MESSAGE_TAG: &str = "_RECALL_TAG_";

fn add_recall_response_region(response: &mut RemotingCommand, region_id: CheetahString) {
    response.add_ext_field(MessageConst::PROPERTY_MSG_REGION, region_id);
}

#[derive(Clone)]
pub(crate) struct RecallMessagePolicy {
    region_id: CheetahString,
    recall_message_enable: bool,
    start_accept_send_request_time_stamp: i64,
    broker_permission: BrokerPermissionState,
    allow_recall_when_broker_not_writeable: bool,
    broker_name: CheetahString,
    timer_route: TimerAdmissionRoute,
    timer_delete_key_with_topic: bool,
    timer_policy_fingerprint: u64,
    store_host: SocketAddr,
}

impl RecallMessagePolicy {
    pub(crate) fn from_configs(
        broker_config: &BrokerConfig,
        message_store_config: &MessageStoreConfig,
        store_host: SocketAddr,
        broker_permission: BrokerPermissionState,
    ) -> Self {
        Self {
            region_id: broker_config.region_id.clone(),
            recall_message_enable: broker_config.recall_message_enable,
            start_accept_send_request_time_stamp: broker_config.start_accept_send_request_time_stamp,
            broker_permission,
            allow_recall_when_broker_not_writeable: broker_config.allow_recall_when_broker_not_writeable,
            broker_name: broker_config.broker_name().clone(),
            timer_route: message_store_config.timer_admission_route(),
            timer_delete_key_with_topic: message_store_config.timer_delete_key_with_topic,
            timer_policy_fingerprint: message_store_config.timer_policy_fingerprint().unwrap_or_default(),
            store_host,
        }
    }
}

pub(crate) struct RecallMessageStoreCapability<MS: BrokerWriteStore> {
    escape_bridge: Weak<EscapeBridge<MS>>,
}

impl<MS: BrokerWriteStore> RecallMessageStoreCapability<MS> {
    pub(crate) fn new(escape_bridge: &Arc<EscapeBridge<MS>>) -> Self {
        Self {
            escape_bridge: Arc::downgrade(escape_bridge),
        }
    }

    async fn put_message(&self, message: MessageExtBrokerInner) -> Result<PutMessageResult, MessageStoreUnavailable> {
        self.escape_bridge
            .upgrade()
            .ok_or(MessageStoreUnavailable)?
            .put_message_to_local_store(message)
            .await
    }

    fn recall_extended_timer(
        &self,
        request: &TimerRecallRequest,
    ) -> Result<TimerRecallStatus, MessageStoreUnavailable> {
        self.escape_bridge
            .upgrade()
            .ok_or(MessageStoreUnavailable)?
            .recall_extended_timer(request)
    }

    fn register_native_timer_recall(
        &self,
        registration: &TimerRecallRegistration,
    ) -> Result<TimerRecallStatus, MessageStoreUnavailable> {
        self.escape_bridge
            .upgrade()
            .ok_or(MessageStoreUnavailable)?
            .register_native_timer_recall(registration)
    }

    fn withdraw_native_timer_recall(&self, registration: &TimerRecallRegistration) {
        let withdrawn = self
            .escape_bridge
            .upgrade()
            .ok_or(MessageStoreUnavailable)
            .and_then(|bridge| bridge.withdraw_native_timer_recall(registration));
        if withdrawn.is_err() {
            warn!("withdraw a native timer recall failed; the timer stays cancelled until restart");
        }
    }

    fn is_slave(&self) -> Result<bool, MessageStoreUnavailable> {
        Ok(self
            .escape_bridge
            .upgrade()
            .ok_or(MessageStoreUnavailable)?
            .is_message_store_slave())
    }
}

impl<MS: BrokerWriteStore> Clone for RecallMessageStoreCapability<MS> {
    fn clone(&self) -> Self {
        Self {
            escape_bridge: Weak::clone(&self.escape_bridge),
        }
    }
}

pub(crate) struct RecallMessageProcessorContext<MS: BrokerWriteStore> {
    command_factory: RemotingCommandFactory,
    policy: RecallMessagePolicy,
    topic_config_manager: Arc<TopicConfigManager>,
    message_store: RecallMessageStoreCapability<MS>,
    broker_stats_manager: Arc<BrokerStatsManager>,
}

impl<MS: BrokerWriteStore> RecallMessageProcessorContext<MS> {
    pub(crate) fn new(
        policy: RecallMessagePolicy,
        topic_config_manager: Arc<TopicConfigManager>,
        message_store: RecallMessageStoreCapability<MS>,
        broker_stats_manager: Arc<BrokerStatsManager>,
    ) -> Self {
        Self {
            command_factory: application_remoting_command_factory(),
            policy,
            topic_config_manager,
            message_store,
            broker_stats_manager,
        }
    }

    pub(crate) fn with_command_factory(mut self, command_factory: RemotingCommandFactory) -> Self {
        self.command_factory = command_factory;
        self
    }
}

impl<MS: BrokerWriteStore> Clone for RecallMessageProcessorContext<MS> {
    fn clone(&self) -> Self {
        Self {
            command_factory: self.command_factory,
            policy: self.policy.clone(),
            topic_config_manager: Arc::clone(&self.topic_config_manager),
            message_store: self.message_store.clone(),
            broker_stats_manager: Arc::clone(&self.broker_stats_manager),
        }
    }
}

pub struct RecallMessageProcessor<MS: BrokerWriteStore> {
    context: RecallMessageProcessorContext<MS>,
}

impl<MS: BrokerWriteStore> RecallMessageProcessor<MS> {
    pub(crate) fn new(context: RecallMessageProcessorContext<MS>) -> Self {
        Self { context }
    }
}

impl<MS: BrokerWriteStore> Clone for RecallMessageProcessor<MS> {
    fn clone(&self) -> Self {
        Self {
            context: self.context.clone(),
        }
    }
}

impl<MS> RequestProcessor for RecallMessageProcessor<MS>
where
    MS: BrokerWriteStore + 'static,
{
    async fn process(&mut self, request: &mut RemotingRequest) -> crate::broker_error::BrokerResult<ResponseAction> {
        self.process_shared(request).await
    }
}

impl<MS: BrokerWriteStore> RecallMessageProcessor<MS> {
    pub(crate) async fn process_shared(
        &self,
        request: &mut RemotingRequest,
    ) -> crate::broker_error::BrokerResult<ResponseAction> {
        let original_opaque = request.original_identity().original_opaque();
        let command_factory = self.context.command_factory;
        let remote_address = crate::processor::born_host::trusted_born_host(request.origin())?;
        let result = self.process_command(request.command_mut(), remote_address).await;
        crate::processor::response_assembly::immediate_outcome_from_command_result(
            &command_factory,
            result,
            original_opaque,
            "RecallMessageProcessor command dispatch completed without a response",
        )
    }
}

impl<MS> RecallMessageProcessor<MS>
where
    MS: BrokerWriteStore,
{
    /// processor business contract; it uses only trusted origin metadata to construct the message birth address.
    async fn process_command(
        &self,
        request: &mut RemotingCommand,
        remote_address: std::net::SocketAddr,
    ) -> crate::broker_error::BrokerResult<Option<RemotingCommand>> {
        let request_code = RequestCode::from(request.code());
        info!("RecallMessageProcessor received request code: {:?}", request_code);

        match request_code {
            RequestCode::RecallMessage => {
                let response = self.process_recall_message(remote_address, request).await?;
                Ok(Some(response))
            }
            _ => {
                warn!(
                    "RecallMessageProcessor received unexpected request code: {:?}",
                    request_code
                );
                let response = error_response(
                    PublicErrorView::descriptor_only(&PROTOCOL_REQUEST_UNSUPPORTED),
                    RemotingErrorTarget::Reply {
                        factory: &self.context.command_factory,
                        opaque: request.opaque(),
                    },
                );
                Ok(Some(response))
            }
        }
    }

    async fn process_recall_message(
        &self,
        remote_address: std::net::SocketAddr,
        request: &mut RemotingCommand,
    ) -> crate::broker_error::BrokerResult<RemotingCommand> {
        // The response header is required to carry the recalled message's ID, so only a recall
        // that succeeds gets one; a refusal with an empty ID could not be encoded at all.
        let mut response = self.context.command_factory.create_success_response_command();
        response.set_opaque_mut(request.opaque());

        let region_id = self.context.policy.region_id.clone();
        add_recall_response_region(&mut response, region_id);

        let request_header = request.decode_command_custom_header::<RecallMessageRequestHeader>()?;

        if !self.context.policy.recall_message_enable {
            return Ok(response
                .set_code(ResponseCode::NoPermission)
                .set_remark(CheetahString::from_static_str("recall failed, operation is forbidden")));
        }

        if !matches!(self.context.message_store.is_slave(), Ok(false)) {
            return Ok(response
                .set_code(ResponseCode::SlaveNotAvailable)
                .set_remark(CheetahString::from_static_str(
                    "recall failed, broker service not available",
                )));
        }

        let start_timestamp = self.context.policy.start_accept_send_request_time_stamp;
        if current_millis() < start_timestamp as u64 {
            return Ok(response.set_code(ResponseCode::ServiceNotAvailable).set_remark(
                CheetahString::from_static_str("recall failed, broker service not available"),
            ));
        }

        let broker_permission = self.context.policy.broker_permission.get();
        let allow_recall_when_not_writeable = self.context.policy.allow_recall_when_broker_not_writeable;

        if !PermName::is_writeable(broker_permission) && !allow_recall_when_not_writeable {
            return Ok(response.set_code(ResponseCode::ServiceNotAvailable).set_remark(
                CheetahString::from_static_str("recall failed, broker service not available"),
            ));
        }

        let _topic_config = self
            .context
            .topic_config_manager
            .select_topic_config(request_header.topic());

        if _topic_config.is_none() {
            return Ok(response
                .set_code(ResponseCode::TopicNotExist)
                .set_remark(CheetahString::from_string(format!(
                    "recall failed, the topic[{}] not exist",
                    request_header.topic()
                ))));
        }

        let handle = match RecallMessageHandle::decode_handle(request_header.recall_handle()) {
            Ok(handle) => handle,
            Err(e) => {
                return Ok(response
                    .set_code(ResponseCode::IllegalOperation)
                    .set_remark(CheetahString::from_string(format!("recall failed, {}", e))));
            }
        };

        let handle_topic = handle.topic();
        let handle_broker_name = handle.broker_name();
        let handle_timestamp_str = handle.timestamp_str();
        let handle_message_id = handle.message_id();

        if request_header.topic().as_str() != handle_topic {
            return Ok(response
                .set_code(ResponseCode::IllegalOperation)
                .set_remark(CheetahString::from_static_str("recall failed, topic not match")));
        }

        let broker_name = &self.context.policy.broker_name;
        if broker_name.as_str() != handle_broker_name {
            return Ok(response
                .set_code(ResponseCode::IllegalOperation)
                .set_remark(CheetahString::from_static_str(
                    "recall failed, broker service not available",
                )));
        }

        let timestamp = handle_timestamp_str.parse::<i64>().unwrap_or(-1);
        let current_time_millis = current_millis() as i64;
        let Some(time_left) = timestamp.checked_sub(current_time_millis) else {
            return Ok(response
                .set_code(ResponseCode::IllegalOperation)
                .set_remark(CheetahString::from_static_str("recall failed, timestamp invalid")));
        };
        let max_delay_ms = self.context.policy.timer_route.max_delay_sec.saturating_mul(1_000);

        if time_left <= 0 || time_left as u64 >= max_delay_ms {
            return Ok(response
                .set_code(ResponseCode::IllegalOperation)
                .set_remark(CheetahString::from_static_str("recall failed, timestamp invalid")));
        }

        if self.context.policy.timer_route.engine == TimerEngineId::ExtendedTimeline {
            let status = match self.context.message_store.recall_extended_timer(&TimerRecallRequest {
                topic: handle_topic.to_owned(),
                unique_key: handle_message_id.to_owned(),
            }) {
                Ok(status) => status,
                Err(MessageStoreUnavailable) => TimerRecallStatus::Retry,
            };
            match refused_recall(status) {
                None => {
                    response.set_command_custom_header_ref(RecallMessageResponseHeader::new(handle_message_id));
                    response.set_code_mut(ResponseCode::Success);
                }
                Some((code, remark)) => {
                    response.set_code_mut(code);
                    response.set_remark_mut(CheetahString::from_static_str(remark));
                }
            }
            return Ok(response);
        }

        let recall_key = build_canonical_delete_key(
            handle_topic,
            handle_message_id,
            self.context.policy.timer_delete_key_with_topic,
        );
        // The native engine registers the recall before its tombstone is written, so a delivery
        // batch taken in between still sees it, and says whether the timer can still be stopped.
        let native_registration =
            (self.context.policy.timer_route.engine == TimerEngineId::Native).then(|| TimerRecallRegistration {
                key: recall_key.to_string(),
                generation: 0,
                deliver_ms: timestamp,
            });
        if let Some(registration) = native_registration.as_ref() {
            let status = self
                .context
                .message_store
                .register_native_timer_recall(registration)
                .unwrap_or(TimerRecallStatus::Retry);
            if let Some((code, remark)) = refused_recall(status) {
                return Ok(response
                    .set_code(code)
                    .set_remark(CheetahString::from_static_str(remark)));
            }
        }

        let msg_inner = self.build_message(
            remote_address,
            &request_header,
            handle_topic,
            handle_timestamp_str,
            handle_message_id,
            recall_key,
        );

        let begin_time_millis = current_millis();
        let put_message_result = match self.context.message_store.put_message(msg_inner).await {
            Ok(put_message_result) => put_message_result,
            Err(MessageStoreUnavailable) => {
                if let Some(registration) = native_registration.as_ref() {
                    self.context.message_store.withdraw_native_timer_recall(registration);
                }
                return Ok(response
                    .set_code(ResponseCode::SystemError)
                    .set_remark(CheetahString::from_static_str("recall failed, execute error")));
            }
        };
        if let Some(registration) = native_registration.as_ref() {
            if !tombstone_written(&put_message_result) {
                self.context.message_store.withdraw_native_timer_recall(registration);
            }
        }

        self.handle_put_message_result(
            put_message_result,
            &mut response,
            begin_time_millis,
            CheetahString::from_slice(handle_topic),
            CheetahString::from_slice(handle_message_id),
        )?;

        Ok(response)
    }

    fn build_message(
        &self,
        born_host: std::net::SocketAddr,
        request_header: &RecallMessageRequestHeader,
        handle_topic: &str,
        handle_timestamp_str: &str,
        handle_message_id: &str,
        timer_del_uniqkey: CheetahString,
    ) -> MessageExtBrokerInner {
        let body = Bytes::from_static(b"0");

        let tags_code =
            rocketmq_model::common::hasher::string_hasher::JavaStringHasher::hash_str(RECALL_MESSAGE_TAG) as i64;

        let mut message = Message::default();
        message.set_topic(CheetahString::from_slice(handle_topic));
        message.set_tags(CheetahString::from_static_str(RECALL_MESSAGE_TAG));
        message.set_body(Some(body));

        message.put_property(
            CheetahString::from_static_str(MessageConst::PROPERTY_TIMER_DEL_UNIQKEY),
            timer_del_uniqkey,
        );
        message.put_property(
            CheetahString::from_static_str(MessageConst::PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX),
            CheetahString::from_slice(handle_message_id),
        );
        message.put_property(
            CheetahString::from_static_str(MessageConst::PROPERTY_TIMER_DELIVER_MS),
            CheetahString::from_slice(handle_timestamp_str),
        );
        message.put_property(
            CheetahString::from_static_str(MessageConst::PROPERTY_BORN_TIMESTAMP),
            CheetahString::from_string(current_millis().to_string()),
        );
        for (key, value) in [
            (
                MessageConst::TIMER_ENGINE_TYPE,
                MessageConst::TIMER_ENGINE_FILE_TIME_WHEEL.to_owned(),
            ),
            (
                MessageConst::PROPERTY_TIMER_FORMAT_VERSION,
                rocketmq_store_api::JAVA_COMPAT_TIMER_FORMAT_VERSION.to_string(),
            ),
            (
                MessageConst::PROPERTY_TIMER_POLICY_FINGERPRINT,
                self.context.policy.timer_policy_fingerprint.to_string(),
            ),
            (MessageConst::PROPERTY_TIMER_GENERATION, "0".to_owned()),
            (
                MessageConst::PROPERTY_TIMER_DELIVERY_TOKEN,
                format!("F:1:recall:{handle_message_id}:0"),
            ),
        ] {
            message.put_property(CheetahString::from_static_str(key), CheetahString::from_string(value));
        }

        if let Some(producer_group) = request_header.producer_group() {
            message.put_property(
                CheetahString::from_static_str(MessageConst::PROPERTY_PRODUCER_GROUP),
                producer_group.clone(),
            );
        }

        let store_host = self.context.policy.store_host;

        let message_ext = MessageExt {
            message,
            broker_name: CheetahString::default(),
            queue_id: 0,
            store_size: 0,
            queue_offset: 0,
            sys_flag: 0,
            born_timestamp: current_millis() as i64,
            born_host,
            store_timestamp: 0,
            store_host,
            msg_id: CheetahString::default(),
            commit_log_offset: 0,
            body_crc: 0,
            reconsume_times: 0,
            prepared_transaction_offset: 0,
        };

        MessageExtBrokerInner {
            message_ext_inner: message_ext,
            append_wait: Default::default(),
            tags_code,
            encoded_buff: None,
            encode_completed: false,
            version: Default::default(),
        }
    }

    fn handle_put_message_result(
        &self,
        put_message_result: PutMessageResult,
        response: &mut RemotingCommand,
        begin_time_millis: u64,
        topic: CheetahString,
        message_id: CheetahString,
    ) -> crate::broker_error::BrokerResult<()> {
        let append_result = match put_message_result.append_message_result() {
            Some(result) => result,
            None => {
                response.set_code_mut(ResponseCode::SystemError);
                response.set_remark_mut(CheetahString::from_static_str("recall failed, execute error"));
                return Ok(());
            }
        };

        match put_message_result.put_message_status() {
            PutMessageStatus::PutOk => {
                let msg_num = append_result.msg_num;
                let wrote_bytes = append_result.wrote_bytes;

                self.context.broker_stats_manager.inc_topic_put_nums(&topic, msg_num, 1);

                self.context
                    .broker_stats_manager
                    .inc_topic_put_size(&topic, wrote_bytes);

                self.context.broker_stats_manager.inc_broker_put_nums(&topic, msg_num);

                let latency = (current_millis() - begin_time_millis) as i32;
                self.context
                    .broker_stats_manager
                    .inc_topic_put_latency(&topic, 0, latency);

                response.set_command_custom_header_ref(RecallMessageResponseHeader::new(message_id.clone()));

                response.set_code_mut(ResponseCode::Success);
            }
            PutMessageStatus::FlushDiskTimeout
            | PutMessageStatus::FlushSlaveTimeout
            | PutMessageStatus::SlaveNotAvailable => {
                response.set_command_custom_header_ref(RecallMessageResponseHeader::new(message_id.clone()));

                response.set_code_mut(ResponseCode::Success);
            }
            _ => {
                response.set_code_mut(ResponseCode::SystemError);
                response.set_remark_mut(CheetahString::from_static_str("recall failed, execute error"));
            }
        }

        Ok(())
    }
}

/// The response to a typed recall the store refused, or `None` when it cancelled the timer.
fn refused_recall(status: TimerRecallStatus) -> Option<(ResponseCode, &'static str)> {
    match status {
        TimerRecallStatus::Cancelled | TimerRecallStatus::AlreadyCancelled => None,
        TimerRecallStatus::TooLate | TimerRecallStatus::NotFound => Some((
            ResponseCode::IllegalOperation,
            "recall failed, timer is too late or absent",
        )),
        TimerRecallStatus::Retry => Some((
            ResponseCode::ServiceNotAvailable,
            "recall failed, timer state is not ready",
        )),
        TimerRecallStatus::Quarantined | TimerRecallStatus::Unsupported => {
            Some((ResponseCode::SystemError, "recall failed, timer state unavailable"))
        }
    }
}

/// Whether the recall's tombstone reached the CommitLog, which the response reports as success.
fn tombstone_written(put_message_result: &PutMessageResult) -> bool {
    put_message_result.append_message_result().is_some()
        && matches!(
            put_message_result.put_message_status(),
            PutMessageStatus::PutOk
                | PutMessageStatus::FlushDiskTimeout
                | PutMessageStatus::FlushSlaveTimeout
                | PutMessageStatus::SlaveNotAvailable
        )
}

#[cfg(test)]
mod tests {
    use super::*;
    use rocketmq_protocol::code::response_code::ResponseCode;
    use rocketmq_protocol::protocol::remoting_command::RemotingCommand;
    use rocketmq_protocol::protocol::SerializeType;
    use rocketmq_runtime::RuntimeConfig;
    use rocketmq_runtime::RuntimeOwner;
    use rocketmq_security_api::AuthenticatedRequestContext;
    use rocketmq_security_api::AuthorizationDecision;
    use rocketmq_security_api::Principal;
    use rocketmq_security_api::RequestPolicy;
    use rocketmq_store::MessageStore;
    use rocketmq_store::MessageStoreConfig;
    use rocketmq_store::StoreRuntimeConfig;
    use rocketmq_transport::api::AdmissionController;
    use rocketmq_transport::api::AdmissionLimits;
    use rocketmq_transport::api::AuthorizedCommandDispatcher;
    use rocketmq_transport::api::EmbeddedDispatchResult;
    use rocketmq_transport::api::ResponseBodyKind;
    use rocketmq_transport::api::TransportSecurity;
    use rocketmq_transport::test_support::EmbeddedRequestHarness;

    struct AllowEmbeddedPolicy;

    impl RequestPolicy for AllowEmbeddedPolicy {
        fn evaluate_authenticated(&self, _context: AuthenticatedRequestContext<'_>) -> AuthorizationDecision {
            AuthorizationDecision::Allow
        }
    }

    fn test_processor() -> RecallMessageProcessor<MessageStore> {
        let broker_config = BrokerConfig::default();
        let message_store_config = MessageStoreConfig::default();
        let topic_config_manager = Arc::new(TopicConfigManager::new(
            &broker_config,
            &message_store_config,
            true,
            None,
        ));
        let stats_context = crate::test_service_context("recall-message-stats");
        let broker_stats_manager = Arc::new(BrokerStatsManager::new(
            Arc::new(StoreRuntimeConfig::default()),
            stats_context.task_group().clone(),
        ));
        let context = RecallMessageProcessorContext::new(
            RecallMessagePolicy::from_configs(
                &broker_config,
                &message_store_config,
                "127.0.0.1:10911".parse().expect("valid store host"),
                BrokerPermissionState::new(broker_config.broker_permission),
            ),
            topic_config_manager,
            RecallMessageStoreCapability {
                escape_bridge: Weak::new(),
            },
            broker_stats_manager,
        );
        RecallMessageProcessor::new(context)
    }

    #[test]
    fn a_refused_typed_recall_gets_the_response_of_its_status() {
        let code = |status| refused_recall(status).map(|(code, _)| code);
        assert_eq!(code(TimerRecallStatus::Cancelled), None);
        assert_eq!(code(TimerRecallStatus::AlreadyCancelled), None);
        assert_eq!(code(TimerRecallStatus::TooLate), Some(ResponseCode::IllegalOperation));
        assert_eq!(code(TimerRecallStatus::NotFound), Some(ResponseCode::IllegalOperation));
        assert_eq!(code(TimerRecallStatus::Retry), Some(ResponseCode::ServiceNotAvailable));
        assert_eq!(code(TimerRecallStatus::Quarantined), Some(ResponseCode::SystemError));
        assert_eq!(code(TimerRecallStatus::Unsupported), Some(ResponseCode::SystemError));
    }

    #[test]
    fn a_tombstone_is_written_only_when_the_commit_log_took_it() {
        let appended = |status| PutMessageResult::new(status, Some(Default::default()), false);
        assert!(tombstone_written(&appended(PutMessageStatus::PutOk)));
        assert!(tombstone_written(&appended(PutMessageStatus::FlushDiskTimeout)));
        assert!(tombstone_written(&appended(PutMessageStatus::SlaveNotAvailable)));
        assert!(!tombstone_written(&appended(PutMessageStatus::ServiceNotAvailable)));
        assert!(!tombstone_written(&PutMessageResult::new(
            PutMessageStatus::PutOk,
            None,
            false
        )));
    }

    #[test]
    fn recall_response_keeps_region_field() {
        for serialize_type in [SerializeType::JSON, SerializeType::ROCKETMQ] {
            let mut response = RemotingCommand::create_success_response_command_with_header(
                RecallMessageResponseHeader::new("msg-id"),
            )
            .set_serialize_type(serialize_type);
            add_recall_response_region(&mut response, CheetahString::from_static_str("region-c"));
            let mut encoded = bytes::BytesMut::new();

            response
                .try_fast_header_encode(&mut encoded)
                .expect("recall response should encode");
            let decoded = RemotingCommand::decode(&mut encoded)
                .expect("recall response should decode")
                .expect("recall response frame should be complete");

            assert_eq!(
                decoded
                    .ext_fields()
                    .and_then(|fields| fields.get(MessageConst::PROPERTY_MSG_REGION))
                    .map(CheetahString::as_str),
                Some("region-c")
            );
        }
    }

    #[tokio::test]
    async fn a_refused_recall_gets_a_response_that_encodes() {
        let processor = test_processor();
        let mut request = RemotingCommand::create_request_command(
            RequestCode::RecallMessage,
            RecallMessageRequestHeader::new("TopicA", "not-a-handle", None::<CheetahString>),
        );
        request.make_custom_header_to_net();
        // Without a message store the Broker cannot recall, and says so.
        let response = processor
            .process_recall_message("127.0.0.1:9876".parse().expect("valid address"), &mut request)
            .await
            .expect("a refused recall still gets a response");
        assert_ne!(response.code(), ResponseCode::Success as i32);
        for serialize_type in [SerializeType::JSON, SerializeType::ROCKETMQ] {
            let mut response = response.clone().set_serialize_type(serialize_type);
            let mut encoded = bytes::BytesMut::new();
            response
                .try_fast_header_encode(&mut encoded)
                .expect("a refused recall's response encodes");
        }
    }

    #[tokio::test]
    async fn recall_tombstone_keeps_java_marker_and_optional_producer_group_on_disk() {
        use crate::broker_runtime::BrokerRuntime;
        use rocketmq_store::BrokerReadStore;

        let runtime = BrokerRuntime::new_timer_commit_log_readback_test("recall-marker-properties").await;
        let admin = runtime.admin_runtime_for_test();
        let processor = test_processor();
        let timestamp = (current_millis() + 60_000).to_string();
        for (id, group) in [("recall-a", Some("recall-producer")), ("recall-b", None)] {
            let header = RecallMessageRequestHeader::new("RecallOrders", "unused", group);
            let delete_key = format!("RecallOrders+{id}");
            let marker = processor.build_message(
                "127.0.0.1:18080".parse().unwrap(),
                &header,
                "RecallOrders",
                &timestamp,
                id,
                delete_key.as_str().into(),
            );
            let append = admin.put_message(marker).await.unwrap();
            assert!(append.is_ok(), "{}", append.put_message_status());
            let offset = append.append_message_result().unwrap().wrote_offset;
            let stored = admin.message_store().unwrap().look_message_by_offset(offset).unwrap();
            for (key, expected) in [
                (MessageConst::PROPERTY_TAGS, Some("_RECALL_TAG_")),
                (MessageConst::PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX, Some(id)),
                (MessageConst::PROPERTY_TIMER_DEL_UNIQKEY, Some(delete_key.as_str())),
                (MessageConst::PROPERTY_TIMER_DELIVER_MS, Some(timestamp.as_str())),
                (MessageConst::PROPERTY_REAL_TOPIC, Some("RecallOrders")),
                (MessageConst::PROPERTY_PRODUCER_GROUP, group),
                (MessageConst::PROPERTY_WAIT_STORE_MSG_OK, None),
                (MessageConst::PROPERTY_TRACE_CONTEXT, None),
            ] {
                assert_eq!(stored.property(&key.into()).as_deref(), expected, "{key}");
            }
        }
        drop(admin);
        runtime.finish_commit_log_readback_test().await;
    }

    #[test]
    fn recall_policy_observes_live_permission_and_keeps_other_startup_values() {
        let broker_config = BrokerConfig {
            region_id: CheetahString::from_static_str("region-a"),
            recall_message_enable: false,
            start_accept_send_request_time_stamp: 42,
            broker_permission: 3,
            allow_recall_when_broker_not_writeable: true,
            ..Default::default()
        };
        let message_store_config = MessageStoreConfig {
            timer_max_delay_sec: 99,
            ..Default::default()
        };
        let store_host = "127.0.0.1:10911".parse().expect("valid store host");

        let broker_permission = BrokerPermissionState::new(broker_config.broker_permission);
        let policy = RecallMessagePolicy::from_configs(
            &broker_config,
            &message_store_config,
            store_host,
            broker_permission.clone(),
        );

        assert_eq!(policy.region_id, "region-a");
        assert!(!policy.recall_message_enable);
        assert_eq!(policy.start_accept_send_request_time_stamp, 42);
        assert_eq!(policy.broker_permission.get(), 3);
        assert!(policy.allow_recall_when_broker_not_writeable);
        assert_eq!(policy.broker_name, broker_config.broker_name().clone());
        assert_eq!(policy.timer_route.max_delay_sec, 99);
        assert_eq!(policy.store_host, store_host);
        broker_permission.update(4);
        assert_eq!(policy.broker_permission.get(), 4);
        broker_permission.update(3);
        assert_eq!(policy.broker_permission.get(), 3);
    }

    #[tokio::test]
    async fn recall_put_capability_fails_closed_after_provider_shutdown() {
        let capability = RecallMessageStoreCapability::<MessageStore> {
            escape_bridge: Weak::new(),
        };

        assert!(matches!(capability.is_slave(), Err(MessageStoreUnavailable)));
        assert!(matches!(
            capability.put_message(MessageExtBrokerInner::default()).await,
            Err(MessageStoreUnavailable)
        ));
    }

    #[tokio::test]
    async fn embedded_recall_fails_closed_before_business_processing() {
        let owner = RuntimeOwner::plan(RuntimeConfig::server_default("recall-message-test"))
            .expect("runtime configuration is valid")
            .build()
            .expect("RecallMessage test runtime");
        let context = owner.root_context().component("recall-message-test.request");
        let dispatcher = Arc::new(AuthorizedCommandDispatcher::new(
            test_processor(),
            Vec::new(),
            Arc::new(TransportSecurity::secure_enforced(
                Some(Arc::new(AllowEmbeddedPolicy)),
                None,
            )),
            Arc::new(AdmissionController::new(AdmissionLimits::default())),
        ));
        let harness = EmbeddedRequestHarness::new(
            dispatcher,
            context.task_group().clone(),
            Principal::new("recall-message-test"),
        );

        let outcome = harness
            .dispatch(None, RemotingCommand::create_remoting_command(-98_454).set_opaque(321))
            .await
            .expect("embedded RecallMessage rejection must produce a typed remoting response");
        let EmbeddedDispatchResult::Reply(plan) = outcome else {
            panic!("embedded RecallMessage request must fail closed with a reply plan");
        };
        assert_eq!(plan.response_code(), ResponseCode::InvalidParameter as i32);
        assert_eq!(plan.body_kind(), ResponseBodyKind::Empty);

        drop(harness);
        drop(context);
        assert!(owner.shutdown_tasks().await.is_healthy());
        assert!(owner.shutdown_background().is_healthy());
    }

    #[test]
    fn recall_processor_source_uses_only_explicit_capabilities() {
        let source = include_str!("recall_message_processor.rs");

        assert!(!source.contains(concat!("ArcMut<Broker", "RuntimeInner")));
        assert!(!source.contains(concat!("broker_runtime", "_inner")));
        assert!(source.contains("RecallMessageProcessorContext"));
        assert!(source.contains(concat!("Weak<Escape", "Bridge")));
    }
}
