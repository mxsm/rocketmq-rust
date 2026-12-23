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

use std::sync::Arc;
use std::sync::Weak;

use crate::config::broker_config::BrokerConfig;
use cheetah_string::CheetahString;
use rocketmq_error::PublicErrorView;
use rocketmq_error::PROTOCOL_REQUEST_UNSUPPORTED;
use rocketmq_model::common::message::MessageConst;
use rocketmq_model::common::sys_flag::message_sys_flag::MessageSysFlag;
use rocketmq_model::message::StoredMessage;
use rocketmq_protocol::code::request_code::RequestCode;
use rocketmq_protocol::code::response_code::ResponseCode;
use rocketmq_protocol::protocol::header::end_transaction_request_header::EndTransactionRequestHeader;
use rocketmq_protocol::protocol::remoting_command::RemotingCommand;
use rocketmq_protocol::protocol::remoting_command_defaults::application_remoting_command_factory;
use rocketmq_protocol::protocol::remoting_command_defaults::RemotingCommandFactory;
use rocketmq_runtime::common::time_utils::current_millis;
use rocketmq_store::append::{AppendError, AppendMessage};
use rocketmq_store::BrokerStatsManager;
use rocketmq_store::BrokerWriteStore;
use rocketmq_store::MessageStoreConfig;
use rocketmq_store::PutMessageResult;
use rocketmq_store::PutMessageStatus;
use rocketmq_transport::api::error_response;
use rocketmq_transport::api::RemotingErrorTarget;
use rocketmq_transport::api::RemotingRequest;
use rocketmq_transport::api::RequestProcessor;
use rocketmq_transport::api::ResponseAction;
use tracing::debug;
use tracing::warn;

use crate::failover::escape_bridge::EscapeBridge;
use crate::failover::escape_bridge::MessageStoreUnavailable;
use crate::metrics::broker_metrics_manager::BrokerMetricsManager;
use crate::transaction::operation_result::OperationResult;
use crate::transaction::queue::transactional_message_util::TransactionalMessageUtil;
use crate::transaction::transactional_message_service::TransactionalMessageService;

#[derive(Clone, Copy)]
pub(crate) struct EndTransactionPolicy {
    transaction_timeout: u64,
    max_message_size: i32,
    timer_congest_num_each_slot: usize,
    timer_max_delay_sec: u64,
    timer_wheel_enable: bool,
}

impl EndTransactionPolicy {
    pub(crate) fn from_configs(broker_config: &BrokerConfig, message_store_config: &MessageStoreConfig) -> Self {
        Self {
            transaction_timeout: broker_config.transaction_timeout,
            max_message_size: message_store_config.max_message_size,
            timer_congest_num_each_slot: message_store_config.timer_congest_num_each_slot,
            timer_max_delay_sec: message_store_config.timer_max_delay_sec,
            timer_wheel_enable: message_store_config.timer_wheel_enable,
        }
    }
}

pub(crate) struct EndTransactionStoreCapability<MS: BrokerWriteStore> {
    escape_bridge: Weak<EscapeBridge<MS>>,
}

impl<MS: BrokerWriteStore> EndTransactionStoreCapability<MS> {
    pub(crate) fn new(escape_bridge: &Arc<EscapeBridge<MS>>) -> Self {
        Self {
            escape_bridge: Arc::downgrade(escape_bridge),
        }
    }

    fn is_slave(&self) -> Result<bool, MessageStoreUnavailable> {
        Ok(self
            .escape_bridge
            .upgrade()
            .ok_or(MessageStoreUnavailable)?
            .is_message_store_slave())
    }

    async fn put_message(&self, message: AppendMessage) -> Result<PutMessageResult, MessageStoreUnavailable> {
        self.escape_bridge
            .upgrade()
            .ok_or(MessageStoreUnavailable)?
            .put_message_to_local_store(message)
            .await
    }
}

impl<MS: BrokerWriteStore> Clone for EndTransactionStoreCapability<MS> {
    fn clone(&self) -> Self {
        Self {
            escape_bridge: Weak::clone(&self.escape_bridge),
        }
    }
}

pub(crate) struct EndTransactionProcessorContext<MS: BrokerWriteStore> {
    command_factory: RemotingCommandFactory,
    policy: EndTransactionPolicy,
    message_store: EndTransactionStoreCapability<MS>,
    broker_stats_manager: Arc<BrokerStatsManager>,
    broker_metrics_manager: Option<Arc<BrokerMetricsManager>>,
}

impl<MS: BrokerWriteStore> EndTransactionProcessorContext<MS> {
    pub(crate) fn new(
        policy: EndTransactionPolicy,
        message_store: EndTransactionStoreCapability<MS>,
        broker_stats_manager: Arc<BrokerStatsManager>,
        broker_metrics_manager: Option<Arc<BrokerMetricsManager>>,
    ) -> Self {
        Self {
            command_factory: application_remoting_command_factory(),
            policy,
            message_store,
            broker_stats_manager,
            broker_metrics_manager,
        }
    }

    pub(crate) fn with_command_factory(mut self, command_factory: RemotingCommandFactory) -> Self {
        self.command_factory = command_factory;
        self
    }
}

impl<MS: BrokerWriteStore> Clone for EndTransactionProcessorContext<MS> {
    fn clone(&self) -> Self {
        Self {
            command_factory: self.command_factory,
            policy: self.policy,
            message_store: self.message_store.clone(),
            broker_stats_manager: Arc::clone(&self.broker_stats_manager),
            broker_metrics_manager: self.broker_metrics_manager.clone(),
        }
    }
}

pub struct EndTransactionProcessor<TM, MS: BrokerWriteStore> {
    transactional_message_service: Arc<TM>,
    context: EndTransactionProcessorContext<MS>,
}

impl<TM, MS: BrokerWriteStore> Clone for EndTransactionProcessor<TM, MS> {
    fn clone(&self) -> Self {
        Self {
            transactional_message_service: self.transactional_message_service.clone(),
            context: self.context.clone(),
        }
    }
}

impl<TM, MS> RequestProcessor for EndTransactionProcessor<TM, MS>
where
    TM: TransactionalMessageService + 'static,
    MS: BrokerWriteStore + 'static,
{
    async fn process(&mut self, request: &mut RemotingRequest) -> crate::broker_error::BrokerResult<ResponseAction> {
        self.process_shared(request).await
    }
}

impl<TM, MS> EndTransactionProcessor<TM, MS>
where
    TM: TransactionalMessageService,
    MS: BrokerWriteStore,
{
    pub(crate) async fn process_shared(
        &self,
        request: &mut RemotingRequest,
    ) -> crate::broker_error::BrokerResult<ResponseAction> {
        let opaque = request.original_identity().original_opaque();
        let command_factory = self.context.command_factory;
        let result = match self.process_command(request.command_mut()).await {
            Ok(Some(response)) => Ok(Some(response)),
            Ok(None) => Ok(Some(
                // Legacy callers use None for pending or unknown transaction states. must make
                // that branch explicit: one-way ingress still suppresses this response in the dispatcher,
                // while a malformed two-way caller receives a deterministic protocol error instead
                // of a false success or an indefinite timeout.
                command_factory
                    .create_response_command_with_code_remark(
                        ResponseCode::IllegalOperation,
                        "transaction state is pending or unsupported",
                    )
                    .set_opaque(opaque),
            )),
            Err(error) => Err(error),
        };
        crate::processor::response_assembly::immediate_outcome_from_command_result(
            &command_factory,
            result,
            opaque,
            "EndTransactionProcessor command dispatch completed without a response",
        )
    }
}

impl<TM, MS> EndTransactionProcessor<TM, MS>
where
    TM: TransactionalMessageService,
    MS: BrokerWriteStore,
{
    /// processor business contract; transaction completion does not need a transport handle.
    async fn process_command(
        &self,
        request: &mut RemotingCommand,
    ) -> crate::broker_error::BrokerResult<Option<RemotingCommand>> {
        let request_code = RequestCode::from(request.code());
        debug!("EndTransactionProcessor received request code: {:?}", request_code);
        match request_code {
            RequestCode::EndTransaction => self.process_command_inner(request).await,
            _ => {
                warn!(
                    "EndTransactionProcessor received unknown request code: {:?}",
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
}

impl<TM, MS: BrokerWriteStore> EndTransactionProcessor<TM, MS> {
    pub(crate) fn new(transactional_message_service: Arc<TM>, context: EndTransactionProcessorContext<MS>) -> Self {
        Self {
            transactional_message_service,
            context,
        }
    }
}

impl<TM, MS> EndTransactionProcessor<TM, MS>
where
    TM: TransactionalMessageService,
    MS: BrokerWriteStore,
{
    async fn process_command_inner(
        &self,
        request: &mut RemotingCommand,
    ) -> crate::broker_error::BrokerResult<Option<RemotingCommand>> {
        let request_header = request.decode_command_custom_header::<EndTransactionRequestHeader>()?;
        debug!("Transaction request: {:?}", request_header);

        match self.context.message_store.is_slave() {
            Ok(false) => {}
            Ok(true) => {
                warn!("Message store is slave mode, so end transaction is forbidden. ");
                return Ok(Some(
                    self.context
                        .command_factory
                        .create_response_command_with_code(ResponseCode::SlaveNotAvailable),
                ));
            }
            Err(_) => {
                warn!("Message store provider is unavailable, so end transaction is forbidden. ");
                return Ok(Some(message_store_unavailable_response(&self.context.command_factory)));
            }
        }
        if request_header.from_transaction_check {
            match request_header.commit_or_rollback {
                MessageSysFlag::TRANSACTION_NOT_TYPE => {
                    warn!(
                        "Check producer transaction state, but it's pending status. RequestHeader: {:?}, Remark: {:?}",
                        request_header,
                        request.remark()
                    );
                    return Ok(None);
                }
                MessageSysFlag::TRANSACTION_COMMIT_TYPE => {
                    warn!(
                        "Check producer transaction state, the producer commit the message. RequestHeader: {:?}, \
                         Remark: {:?}",
                        request_header,
                        request.remark()
                    );
                }
                MessageSysFlag::TRANSACTION_ROLLBACK_TYPE => {
                    warn!(
                        "Check producer transaction state, the producer rollback the message. RequestHeader: {:?}, \
                         Remark: {:?}",
                        request_header,
                        request.remark()
                    );
                }
                _ => return Ok(None),
            }
        } else {
            match request_header.commit_or_rollback {
                MessageSysFlag::TRANSACTION_NOT_TYPE => {
                    warn!(
                        "The producer end transaction in sending message, and it's pending status. RequestHeader: \
                         {:?}, Remark: {:?}",
                        request_header,
                        request.remark()
                    );
                    return Ok(None);
                }
                MessageSysFlag::TRANSACTION_COMMIT_TYPE => {
                    // Normal commit, no log needed
                }
                MessageSysFlag::TRANSACTION_ROLLBACK_TYPE => {
                    warn!(
                        "The producer end transaction in sending message, rollback the message. RequestHeader: {:?}, \
                         Remark: {:?}",
                        request_header,
                        request.remark()
                    );
                }
                _ => return Ok(None),
            }
        }

        let OperationResult {
            response_remark,
            response_code,
            ..
        } = if MessageSysFlag::TRANSACTION_COMMIT_TYPE == request_header.commit_or_rollback {
            let result = self.transactional_message_service.commit_message(&request_header).await;
            if result.response_code == ResponseCode::Success {
                let Some(prepared) = result.prepare_message.as_ref() else {
                    return Ok(Some(self.check_prepare_message(None, &request_header)));
                };
                if self.reject_commit_or_rollback(request_header.from_transaction_check, prepared) {
                    warn!(
                        "Message commit fail [producer end]. currentTimeMillis - bornTime > checkImmunityTime, \
                         msgId={},commitLogOffset={}, wait check",
                        request_header.msg_id, request_header.commit_log_offset
                    );
                    return Ok(Some(
                        self.context
                            .command_factory
                            .create_response_command_with_code(ResponseCode::IllegalOperation),
                    ));
                }
                let res = self.check_prepare_message(Some(prepared), &request_header);
                if ResponseCode::from(res.code()) == ResponseCode::Success {
                    // Validation passed, send final message
                    let mut msg_inner = match end_message_transaction(prepared) {
                        Ok(message) => message,
                        Err(error) => {
                            return Ok(Some(
                                self.context
                                    .command_factory
                                    .create_response_command_with_code(ResponseCode::MessageIllegal)
                                    .set_remark(error.to_string()),
                            ))
                        }
                    };
                    msg_inner.metadata_mut().sys_flag =
                        rocketmq_model::message::SysFlag::from_bits(MessageSysFlag::reset_transaction_value(
                            msg_inner.sys_flag().bits(),
                            request_header.commit_or_rollback,
                        ));
                    msg_inner.metadata_mut().prepared_transaction_offset = request_header.commit_log_offset;

                    // Save topic and born_timestamp before sending (msg_inner is moved)
                    let topic = msg_inner.topic().clone();
                    // born_timestamp is copied from the client request and may be in the future or
                    // negative, so elapsed-time math must not assume it stays below current_millis.
                    let born_timestamp = prepared.meta.born_timestamp as u64;

                    let send_result = self.send_final_message(msg_inner).await;
                    if ResponseCode::from(send_result.code()) == ResponseCode::Success {
                        let _ = self
                            .transactional_message_service
                            .delete_prepare_message(prepared)
                            .await;

                        // Record metrics for successful commit
                        if let Some(metrics) = self.context.broker_metrics_manager.as_ref() {
                            // Increment commit messages counter
                            metrics.inc_commit_messages(&topic, 1);

                            // Record transaction finish latency (in seconds)
                            let commit_latency_secs = current_millis().saturating_sub(born_timestamp) / 1000;
                            metrics.record_transaction_finish_latency(&topic, commit_latency_secs);
                        }

                        self.transactional_message_service
                            .get_transaction_metrics()
                            .add_and_get(topic.as_str(), -1);
                    }
                    return Ok(Some(send_result));
                }
                // Validation failed, return error response
                return Ok(Some(res));
            }
            result
        } else if MessageSysFlag::TRANSACTION_ROLLBACK_TYPE == request_header.commit_or_rollback {
            let result = self
                .transactional_message_service
                .rollback_message(&request_header)
                .await;
            if result.response_code == ResponseCode::Success {
                let Some(prepared) = result.prepare_message.as_ref() else {
                    return Ok(Some(self.check_prepare_message(None, &request_header)));
                };
                if self.reject_commit_or_rollback(request_header.from_transaction_check, prepared) {
                    warn!(
                        "Message commit fail [producer end]. currentTimeMillis - bornTime > checkImmunityTime, \
                         msgId={},commitLogOffset={}, wait check",
                        request_header.msg_id, request_header.commit_log_offset
                    );
                    return Ok(Some(
                        self.context
                            .command_factory
                            .create_response_command_with_code(ResponseCode::IllegalOperation),
                    ));
                }
                let res = self.check_prepare_message(Some(prepared), &request_header);
                if ResponseCode::from(res.code()) == ResponseCode::Success {
                    let _ = self
                        .transactional_message_service
                        .delete_prepare_message(prepared)
                        .await;

                    // Record metrics for successful rollback
                    let real_topic = prepared
                        .properties
                        .get(MessageConst::PROPERTY_REAL_TOPIC)
                        .unwrap_or_default();
                    if let Some(metrics) = self.context.broker_metrics_manager.as_ref() {
                        metrics.inc_rollback_messages(real_topic, 1);
                    }
                    self.transactional_message_service
                        .get_transaction_metrics()
                        .add_and_get(real_topic, -1);
                }
                return Ok(Some(res));
            }
            result
        } else {
            OperationResult::default()
        };

        Ok(Some(final_end_transaction_response(
            &self.context.command_factory,
            response_code,
            response_remark,
        )))
    }

    pub fn reject_commit_or_rollback(&self, from_transaction_check: bool, message_ext: &StoredMessage) -> bool {
        if from_transaction_check {
            return false;
        }

        // The setting of MessageConst::PROPERTY_CHECK_IMMUNITY_TIME_IN_SECONDS is configured in the
        // SendMessageActivity of the Proxy. Therefore, messages sent through the SDK will not have
        // this property.
        if let Some(check_immunity_time_str) = message_ext
            .properties
            .get(MessageConst::PROPERTY_CHECK_IMMUNITY_TIME_IN_SECONDS)
        {
            if !check_immunity_time_str.is_empty() {
                // Keep the difference signed like DefaultTransactionalMessageService: a future or
                // negative client-supplied born_timestamp must not reject the request.
                let value_of_current_minus_born =
                    (current_millis() as i64).saturating_sub(message_ext.meta.born_timestamp);
                let check_immunity_time = TransactionalMessageUtil::get_immunity_time(
                    check_immunity_time_str,
                    self.context.policy.transaction_timeout,
                );
                return u64::try_from(value_of_current_minus_born).unwrap_or(0) > check_immunity_time;
            }
        }
        false
    }

    fn check_prepare_message(
        &self,
        message_ext: Option<&StoredMessage>,
        // params: &(String, i64, i64),
        request_header: &EndTransactionRequestHeader,
    ) -> RemotingCommand {
        let mut command = self.context.command_factory.create_success_response_command();
        if let Some(message_ext) = message_ext {
            let pgroup_read = message_ext.properties.get(MessageConst::PROPERTY_PRODUCER_GROUP);
            match pgroup_read {
                Some(pgroup) if pgroup == request_header.producer_group.as_str() => {
                    // Producer group matches, continue validation
                }
                Some(_) => {
                    command.set_code_mut(ResponseCode::SystemError);
                    command.set_remark_mut("The producer group wrong");
                    return command;
                }
                None => {
                    command.set_code_mut(ResponseCode::SystemError);
                    command.set_remark_mut("The producer group wrong");
                    return command;
                }
            }
            if message_ext.meta.queue_offset != request_header.tran_state_table_offset {
                command.set_code_mut(ResponseCode::SystemError);
                command.set_remark_mut("The transaction state table offset wrong");
                return command;
            }
            if message_ext.meta.commit_log_offset != request_header.commit_log_offset {
                command.set_code_mut(ResponseCode::SystemError);
                command.set_remark_mut("The commit log offset wrong");
                return command;
            }
            // All validations passed
            command.set_code_mut(ResponseCode::Success);
        } else {
            command.set_code_mut(ResponseCode::SystemError);
            command.set_remark_mut("Find prepared transaction message failed");
        }
        command
    }

    async fn send_final_message(&self, msg_inner: AppendMessage) -> RemotingCommand {
        // Save topic before moving msg_inner
        let topic = msg_inner.topic().clone();

        let put_message_result = match self.context.message_store.put_message(msg_inner).await {
            Ok(result) => result,
            Err(_) => return message_store_unavailable_response(&self.context.command_factory),
        };

        build_put_message_response(
            &self.context.command_factory,
            &self.context.policy,
            self.context.broker_stats_manager.as_ref(),
            &topic,
            put_message_result,
        )
    }
}

fn message_store_unavailable_response(command_factory: &RemotingCommandFactory) -> RemotingCommand {
    command_factory
        .create_response_command_with_code(ResponseCode::ServiceNotAvailable)
        .set_remark("Message store is unavailable now.")
}

fn final_end_transaction_response(
    command_factory: &RemotingCommandFactory,
    response_code: ResponseCode,
    response_remark: Option<String>,
) -> RemotingCommand {
    command_factory
        .create_response_command_with_code(response_code)
        .set_remark_option(response_remark)
}

fn build_put_message_response(
    command_factory: &RemotingCommandFactory,
    policy: &EndTransactionPolicy,
    broker_stats_manager: &BrokerStatsManager,
    topic: &CheetahString,
    put_message_result: PutMessageResult,
) -> RemotingCommand {
    let mut response = command_factory.create_success_response_command();
    match put_message_result.put_message_status() {
        PutMessageStatus::PutOk
        | PutMessageStatus::FlushDiskTimeout
        | PutMessageStatus::FlushSlaveTimeout
        | PutMessageStatus::SlaveNotAvailable => {
            // P2: Update BrokerStats for successful message put
            if let PutMessageStatus::PutOk = put_message_result.put_message_status() {
                if let Some(append_result) = put_message_result.append_message_result() {
                    broker_stats_manager.inc_topic_put_nums(topic, append_result.msg_num, 1);
                    broker_stats_manager.inc_topic_put_size(topic, append_result.wrote_bytes);
                    broker_stats_manager.inc_broker_put_nums(topic, append_result.msg_num);
                }
            }
        }
        PutMessageStatus::ServiceNotAvailable => {
            response.set_code_mut(ResponseCode::ServiceNotAvailable);
            response.set_remark_mut("Service not available now. ");
        }
        PutMessageStatus::CreateMappedFileFailed => {
            response.set_code_mut(ResponseCode::SystemError);
            response.set_remark_mut("Create mapped file failed.");
        }
        PutMessageStatus::MessageIllegal | PutMessageStatus::PropertiesSizeExceeded => {
            response.set_code_mut(ResponseCode::MessageIllegal);
            response.set_remark_mut(format!(
                "The message is illegal, maybe msg body or properties length not matched. msg body length limit {}B, \
                 msg properties length limit 32KB.",
                policy.max_message_size
            ));
        }
        PutMessageStatus::OsPageCacheBusy => {
            response.set_code_mut(ResponseCode::SystemError);
            response.set_remark_mut("OS page cache busy, please try another machine");
        }
        PutMessageStatus::UnknownError => {
            response.set_code_mut(ResponseCode::SystemError);
            response.set_remark_mut("Unknown error");
        }
        PutMessageStatus::InSyncReplicasNotEnough => {
            response.set_code_mut(ResponseCode::SystemError);
            response.set_remark_mut("In sync replicas not enough");
        }
        PutMessageStatus::PutToRemoteBrokerFail => {
            response.set_code_mut(ResponseCode::SystemError);
            response.set_remark_mut("Put to remote broker failed");
        }
        PutMessageStatus::LmqConsumeQueueNumExceeded => {
            response.set_code_mut(ResponseCode::LmqQuotaExceeded);
            response.set_remark_mut("LMQ consume queue number exceeded");
        }
        PutMessageStatus::WheelTimerFlowControl => {
            response.set_code_mut(ResponseCode::SystemError);
            response.set_remark_mut(format!(
                "timer message is under flow control, max num limit is {} or the current value is greater than {} and \
                 less than {}, trigger random flow control",
                policy.timer_congest_num_each_slot * 2,
                policy.timer_congest_num_each_slot,
                policy.timer_congest_num_each_slot * 2,
            ));
        }
        PutMessageStatus::WheelTimerMsgIllegal => {
            response.set_code_mut(ResponseCode::MessageIllegal);
            response.set_remark_mut(format!(
                "timer message illegal, the delay time should not be bigger than the max delay {}ms; or if set del \
                 msg, the delay time should be bigger than the current time",
                policy.timer_max_delay_sec * 1000
            ));
        }
        PutMessageStatus::WheelTimerNotEnable => {
            response.set_code_mut(ResponseCode::SystemError);
            response.set_remark_mut(format!(
                "accurate timer message is not enabled, timerWheelEnable is {}",
                policy.timer_wheel_enable
            ));
        }
    }
    response
}

fn end_message_transaction(stored: &StoredMessage) -> Result<AppendMessage, AppendError> {
    let mut append = AppendMessage::resend(stored)?;
    let topic = stored
        .properties
        .get(MessageConst::PROPERTY_REAL_TOPIC)
        .ok_or(AppendError::InvalidTopic)?;
    if topic.is_empty() {
        return Err(AppendError::InvalidTopic);
    }
    append.message_mut().set_topic(CheetahString::from_slice(topic));
    append.metadata_mut().queue_id = stored
        .properties
        .get(MessageConst::PROPERTY_REAL_QUEUE_ID)
        .and_then(|value| value.parse().ok())
        .unwrap_or_default();
    let properties = append.message_mut().properties_mut();
    properties.remove(MessageConst::PROPERTY_REAL_TOPIC);
    properties.remove(MessageConst::PROPERTY_REAL_QUEUE_ID);
    properties.remove(MessageConst::PROPERTY_TRANSACTION_PREPARED);
    Ok(append)
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use super::*;
    use crate::broker_runtime::BrokerRuntime;
    use rocketmq_protocol::protocol::remoting_command_defaults::application_remoting_command_factory;
    use rocketmq_protocol::protocol::SerializeType;
    use rocketmq_security_api::AuthenticatedRequestContext;
    use rocketmq_security_api::AuthorizationDecision;
    use rocketmq_security_api::Principal;
    use rocketmq_security_api::RequestPolicy;
    use rocketmq_store::MessageStore;
    use rocketmq_transport::api::AdmissionController;
    use rocketmq_transport::api::AdmissionLimits;
    use rocketmq_transport::api::AuthorizedCommandDispatcher;
    use rocketmq_transport::api::EmbeddedDispatchResult;
    use rocketmq_transport::api::TransportSecurity;
    use rocketmq_transport::test_support::EmbeddedRequestHarness;

    struct AllowEmbeddedPolicy;

    impl RequestPolicy for AllowEmbeddedPolicy {
        fn evaluate_authenticated(&self, _context: AuthenticatedRequestContext<'_>) -> AuthorizationDecision {
            AuthorizationDecision::Allow
        }
    }

    fn temp_test_root(label: &str) -> PathBuf {
        let unique = format!(
            "rocketmq-broker-end-transaction-{label}-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("system time before unix epoch")
                .as_nanos()
        );
        std::env::temp_dir().join(unique)
    }

    async fn new_test_runtime(label: &str) -> BrokerRuntime {
        let temp_root = temp_test_root(label);
        let broker_config = Arc::new(BrokerConfig {
            store_path_root_dir: temp_root.to_string_lossy().into_owned().into(),
            auth_config_path: temp_root.join("auth.json").to_string_lossy().into_owned().into(),
            ..BrokerConfig::default()
        });
        let message_store_config = Arc::new(MessageStoreConfig {
            store_path_root_dir: temp_root.to_string_lossy().into_owned().into(),
            ..MessageStoreConfig::default()
        });
        let mut runtime = BrokerRuntime::new(broker_config, message_store_config);
        assert!(runtime.initialize().await.is_ok());
        runtime
    }

    async fn dispatch_request<P>(processor: P, command: RemotingCommand) -> EmbeddedDispatchResult
    where
        P: RequestProcessor + Clone + Sync + 'static,
    {
        let dispatcher = Arc::new(AuthorizedCommandDispatcher::new(
            processor,
            Vec::new(),
            Arc::new(TransportSecurity::secure_enforced(
                Some(Arc::new(AllowEmbeddedPolicy)),
                None,
            )),
            Arc::new(AdmissionController::new(AdmissionLimits::default())),
        ));
        EmbeddedRequestHarness::new(
            dispatcher,
            crate::test_task_group("end-transaction"),
            Principal::new("end-transaction-test"),
        )
        .dispatch(None, command)
        .await
        .expect("end transaction dispatch should complete")
    }

    #[tokio::test]
    async fn end_transaction_maps_pending_none_to_illegal_operation() {
        let mut runtime = new_test_runtime("pending").await;
        let processor = {
            let inner = runtime.runtime_state_mut();
            let transactional_message_service = inner
                .transactional_message_service()
                .cloned()
                .expect("transactional message service should be initialized");
            let escape_bridge = inner.escape_bridge();
            EndTransactionProcessor::new(
                transactional_message_service,
                EndTransactionProcessorContext::new(
                    EndTransactionPolicy::from_configs(&inner.broker_config(), &inner.message_store_config()),
                    EndTransactionStoreCapability::new(&escape_bridge),
                    inner.broker_stats_manager_handle(),
                    None,
                ),
            )
        };
        let request = RemotingCommand::create_request_command(
            RequestCode::EndTransaction,
            EndTransactionRequestHeader {
                producer_group: "producer-group".into(),
                commit_or_rollback: MessageSysFlag::TRANSACTION_NOT_TYPE,
                msg_id: "message-id".into(),
                ..Default::default()
            },
        )
        .set_opaque(6_606);

        let EmbeddedDispatchResult::Reply(plan) = dispatch_request(processor, request).await else {
            panic!("end transaction must return an inline remoting response");
        };

        assert_eq!(ResponseCode::from(plan.response_code()), ResponseCode::IllegalOperation);
        assert_eq!(plan.body_len(), 0);
        let _ = std::fs::remove_dir_all(runtime.message_store_config().store_path_root_dir.as_str());
    }

    #[tokio::test]
    async fn ending_a_transaction_without_its_half_message_reports_the_failure() {
        let mut runtime = new_test_runtime("missing-half-message").await;
        let processor = {
            let inner = runtime.runtime_state_mut();
            let transactional_message_service = inner
                .transactional_message_service()
                .cloned()
                .expect("transactional message service should be initialized");
            let escape_bridge = inner.escape_bridge();
            EndTransactionProcessor::new(
                transactional_message_service,
                EndTransactionProcessorContext::new(
                    EndTransactionPolicy::from_configs(&inner.broker_config(), &inner.message_store_config()),
                    EndTransactionStoreCapability::new(&escape_bridge),
                    inner.broker_stats_manager_handle(),
                    None,
                ),
            )
        };
        for commit_or_rollback in [
            MessageSysFlag::TRANSACTION_COMMIT_TYPE,
            MessageSysFlag::TRANSACTION_ROLLBACK_TYPE,
        ] {
            let mut request = RemotingCommand::create_request_command(
                RequestCode::EndTransaction,
                EndTransactionRequestHeader {
                    producer_group: "producer-group".into(),
                    commit_log_offset: 5150,
                    commit_or_rollback,
                    msg_id: "message-id".into(),
                    ..Default::default()
                },
            );
            request.make_custom_header_to_net();
            let response = processor.process_command(&mut request).await.unwrap().unwrap();
            assert_eq!(ResponseCode::from(response.code()), ResponseCode::SystemError);
            assert_eq!(
                response.remark().map(CheetahString::as_str),
                Some("Find prepared transaction message failed")
            );
        }

        let _ = std::fs::remove_dir_all(runtime.message_store_config().store_path_root_dir.as_str());
    }

    #[tokio::test]
    async fn reject_commit_or_rollback_handles_client_supplied_born_timestamp() {
        let mut runtime = new_test_runtime("reject-born-timestamp").await;
        let processor = {
            let inner = runtime.runtime_state_mut();
            let transactional_message_service = inner
                .transactional_message_service()
                .cloned()
                .expect("transactional message service should be initialized");
            let escape_bridge = inner.escape_bridge();
            EndTransactionProcessor::new(
                transactional_message_service,
                EndTransactionProcessorContext::new(
                    EndTransactionPolicy::from_configs(&inner.broker_config(), &inner.message_store_config()),
                    EndTransactionStoreCapability::new(&escape_bridge),
                    inner.broker_stats_manager_handle(),
                    None,
                ),
            )
        };

        let mut msg_ext = StoredMessage::default();
        msg_ext
            .properties
            .set(MessageConst::PROPERTY_CHECK_IMMUNITY_TIME_IN_SECONDS, "60")
            .unwrap();

        // A future born timestamp must not underflow the elapsed-time subtraction
        // nor reject a fresh commit/rollback (matching the Java broker).
        msg_ext.meta.born_timestamp = current_millis() as i64 + 3_600_000;
        assert!(!processor.reject_commit_or_rollback(false, &msg_ext));

        // A negative born timestamp counts as a long-elapsed message, as in Java.
        msg_ext.meta.born_timestamp = -1;
        assert!(processor.reject_commit_or_rollback(false, &msg_ext));

        let _ = std::fs::remove_dir_all(runtime.message_store_config().store_path_root_dir.as_str());
    }

    #[test]
    fn final_end_transaction_reply_preserves_error_semantics_on_both_wire_formats() {
        for serialize_type in [SerializeType::JSON, SerializeType::ROCKETMQ] {
            let mut response = final_end_transaction_response(
                &application_remoting_command_factory(),
                ResponseCode::SystemError,
                Some("transaction failed".to_owned()),
            )
            .set_serialize_type(serialize_type);
            assert_eq!(ResponseCode::from(response.code()), ResponseCode::SystemError);
            assert_eq!(response.remark().map(CheetahString::as_str), Some("transaction failed"));
            assert!(response.is_response_type());

            let mut encoded = bytes::BytesMut::new();
            response
                .try_fast_header_encode(&mut encoded)
                .expect("end-transaction response should encode");
            let decoded = RemotingCommand::decode(&mut encoded)
                .expect("end-transaction response should decode")
                .expect("encoded response should contain one frame");
            assert_eq!(ResponseCode::from(decoded.code()), ResponseCode::SystemError);
            assert_eq!(decoded.remark().map(CheetahString::as_str), Some("transaction failed"));
            assert!(decoded.is_response_type());
        }
    }

    fn prepared(body: Option<bytes::Bytes>) -> StoredMessage {
        let mut stored = StoredMessage {
            topic: TransactionalMessageUtil::build_half_topic().into(),
            body,
            meta: rocketmq_model::message::StoreMeta {
                queue_offset: 30,
                commit_log_offset: 5150,
                born_timestamp: 62,
                reconsume_times: 3,
                flag: 32,
                ..Default::default()
            },
            ..Default::default()
        };
        for (name, value) in [
            (MessageConst::PROPERTY_REAL_TOPIC, "orders"),
            (MessageConst::PROPERTY_REAL_QUEUE_ID, "3"),
            (MessageConst::PROPERTY_TRANSACTION_PREPARED, "true"),
            (MessageConst::PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX, "order-17"),
            (MessageConst::PROPERTY_TAGS, "A"),
            (MessageConst::PROPERTY_WAIT_STORE_MSG_OK, "false"),
        ] {
            stored.properties.set(name, value).unwrap();
        }
        stored
    }

    #[test]
    fn end_message_transaction_restores_route_and_clears_half_message_markers() {
        let stored = prepared(Some(bytes::Bytes::from_static(b"prepared-order")));
        let final_append = end_message_transaction(&stored).unwrap();
        assert_eq!(final_append.topic(), "orders");
        assert_eq!(final_append.queue_id(), 3);
        assert_eq!(final_append.message().body_slice(), b"prepared-order");
        assert_eq!(final_append.message().flag(), 32);
        assert_eq!(final_append.born_timestamp(), 62);
        assert_eq!(final_append.reconsume_times(), 3);
        assert_eq!(
            final_append
                .message()
                .property(MessageConst::PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX),
            Some("order-17")
        );
        let props = final_append.message().properties();
        assert_eq!(props.get(MessageConst::PROPERTY_WAIT_STORE_MSG_OK), Some("false"));
        assert_eq!(props.get(MessageConst::PROPERTY_TAGS), Some("A"));
        for key in [
            MessageConst::PROPERTY_REAL_TOPIC,
            MessageConst::PROPERTY_REAL_QUEUE_ID,
            MessageConst::PROPERTY_TRANSACTION_PREPARED,
        ] {
            assert_eq!(props.get(key), None);
            assert!(stored.properties.get(key).is_some());
        }
    }

    #[test]
    fn end_message_transaction_distinguishes_empty_and_skipped_body() {
        let empty = prepared(Some(bytes::Bytes::new()));
        assert_eq!(
            end_message_transaction(&empty).unwrap().message().body(),
            Some(bytes::Bytes::new())
        );
        assert!(matches!(
            end_message_transaction(&prepared(None)),
            Err(AppendError::MissingBody)
        ));
    }

    #[test]
    fn end_message_transaction_requires_a_real_topic() {
        let mut stored = prepared(Some(bytes::Bytes::new()));
        stored.properties.remove(MessageConst::PROPERTY_REAL_TOPIC);
        assert!(matches!(
            end_message_transaction(&stored),
            Err(AppendError::InvalidTopic)
        ));
    }

    #[test]
    fn end_transaction_policy_snapshots_response_configuration() {
        let broker_config = BrokerConfig {
            transaction_timeout: 12_345,
            ..Default::default()
        };
        let message_store_config = MessageStoreConfig {
            max_message_size: 4_321,
            timer_congest_num_each_slot: 77,
            timer_max_delay_sec: 88,
            timer_wheel_enable: false,
            ..Default::default()
        };

        let policy = EndTransactionPolicy::from_configs(&broker_config, &message_store_config);

        assert_eq!(policy.transaction_timeout, 12_345);
        assert_eq!(policy.max_message_size, 4_321);
        assert_eq!(policy.timer_congest_num_each_slot, 77);
        assert_eq!(policy.timer_max_delay_sec, 88);
        assert!(!policy.timer_wheel_enable);
    }

    #[tokio::test]
    async fn end_transaction_store_capability_fails_closed_after_provider_shutdown() {
        let capability = EndTransactionStoreCapability::<MessageStore> {
            escape_bridge: Weak::new(),
        };

        assert!(capability.is_slave().is_err());
        assert!(capability
            .put_message(end_message_transaction(&prepared(Some(bytes::Bytes::new()))).unwrap())
            .await
            .is_err());

        let response = message_store_unavailable_response(&application_remoting_command_factory());
        assert_eq!(ResponseCode::from(response.code()), ResponseCode::ServiceNotAvailable);
        assert_eq!(
            response.remark().map(CheetahString::as_str),
            Some("Message store is unavailable now.")
        );
    }

    #[test]
    fn end_transaction_put_error_responses_use_policy_snapshot() {
        let policy = EndTransactionPolicy {
            transaction_timeout: 1,
            max_message_size: 4_321,
            timer_congest_num_each_slot: 77,
            timer_max_delay_sec: 88,
            timer_wheel_enable: false,
        };
        let broker_stats_manager = BrokerStatsManager::new(
            Arc::new(rocketmq_store::StoreRuntimeConfig::default()),
            crate::test_task_group("broker-stats"),
        );
        let topic = CheetahString::from_static_str("transaction-topic");

        let illegal = build_put_message_response(
            &application_remoting_command_factory(),
            &policy,
            &broker_stats_manager,
            &topic,
            PutMessageResult::new_default(PutMessageStatus::MessageIllegal),
        );
        assert_eq!(ResponseCode::from(illegal.code()), ResponseCode::MessageIllegal);
        assert!(illegal.remark().is_some_and(|remark| remark.contains("4321B")));

        let timer_flow_control = build_put_message_response(
            &application_remoting_command_factory(),
            &policy,
            &broker_stats_manager,
            &topic,
            PutMessageResult::new_default(PutMessageStatus::WheelTimerFlowControl),
        );
        assert_eq!(ResponseCode::from(timer_flow_control.code()), ResponseCode::SystemError);
        assert!(timer_flow_control
            .remark()
            .is_some_and(|remark| remark.contains("154") && remark.contains("77")));

        let timer_disabled = build_put_message_response(
            &application_remoting_command_factory(),
            &policy,
            &broker_stats_manager,
            &topic,
            PutMessageResult::new_default(PutMessageStatus::WheelTimerNotEnable),
        );
        assert_eq!(ResponseCode::from(timer_disabled.code()), ResponseCode::SystemError);
        assert!(timer_disabled.remark().is_some_and(|remark| remark.contains("false")));

        let lmq_quota = build_put_message_response(
            &application_remoting_command_factory(),
            &policy,
            &broker_stats_manager,
            &topic,
            PutMessageResult::new_default(PutMessageStatus::LmqConsumeQueueNumExceeded),
        );
        assert_eq!(ResponseCode::from(lmq_quota.code()), ResponseCode::LmqQuotaExceeded);
    }

    #[test]
    fn end_transaction_put_ok_returns_explicit_success() {
        let policy = EndTransactionPolicy {
            transaction_timeout: 1,
            max_message_size: 4_321,
            timer_congest_num_each_slot: 77,
            timer_max_delay_sec: 88,
            timer_wheel_enable: false,
        };
        let broker_stats_manager = BrokerStatsManager::new(
            Arc::new(rocketmq_store::StoreRuntimeConfig::default()),
            crate::test_task_group("broker-stats"),
        );

        let response = build_put_message_response(
            &application_remoting_command_factory(),
            &policy,
            &broker_stats_manager,
            &CheetahString::from_static_str("transaction-topic"),
            PutMessageResult::new_default(PutMessageStatus::PutOk),
        );

        assert_eq!(ResponseCode::from(response.code()), ResponseCode::Success);
        assert!(response.remark().is_none());
    }

    #[test]
    fn end_transaction_processor_source_uses_explicit_capabilities() {
        let source = include_str!("end_transaction_processor.rs");

        assert!(!source.contains(concat!("rocketmq_rust::", "ArcMut")));
        assert!(!source.contains(concat!("BrokerRuntime", "Inner")));
        assert!(source.contains("Weak<EscapeBridge<MS>>"));
        assert!(source.contains("EndTransactionProcessorContext<MS>"));
    }
}
