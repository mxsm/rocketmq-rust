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

use std::sync::Arc;

use cheetah_string::CheetahString;
use rocketmq_error::PublicErrorView;
use rocketmq_model::common::constant::PermName;
use rocketmq_model::common::filter::expression_type::ExpressionType;
use rocketmq_model::common::FAQUrl;
use rocketmq_protocol::code::request_code::RequestCode;
use rocketmq_protocol::code::response_code::ResponseCode;
use rocketmq_protocol::protocol::filter::filter_api::FilterAPI;
use rocketmq_protocol::protocol::header::pop_message_request_header::PopMessageRequestHeader;
use rocketmq_protocol::protocol::heartbeat::subscription_data::SubscriptionData;
use rocketmq_protocol::protocol::remoting_command::RemotingCommand;
use rocketmq_runtime::common::time_utils::current_millis;
use rocketmq_store::ArcMessageFilter;
use rocketmq_store::BrokerReadWriteStore;
use rocketmq_transport::api::error_response as remoting_error_response;
use rocketmq_transport::api::DeferredResponderTakeResult;
use rocketmq_transport::api::EmbeddedCaller;
use rocketmq_transport::api::RemotingErrorTarget;
use rocketmq_transport::api::RemotingRequest;
use rocketmq_transport::api::RequestControlView;
use rocketmq_transport::api::RequestOrigin;
use rocketmq_transport::api::RequestProcessor;
use rocketmq_transport::api::ResponseAction;
use rocketmq_transport::api::SessionView;
#[cfg(feature = "rocksdb_store")]
use tracing::error;
use tracing::warn;

use super::resume::PopCallerHost;
use super::resume::PopStoreReadRequest;
use super::resume::PopStoreReadResult;
use super::PopMessageProcessor;
use crate::filter::expression_message_filter::ExpressionMessageFilter;
use crate::long_polling::embedded_pop::BacklogRetry;
use crate::long_polling::pop_deferred::deadline::{LongPollingDeadline, PopWaitDecision};
use crate::long_polling::pop_deferred::service::PopDeferredPreparationStatus;
use crate::long_polling::pop_deferred::service::PopDeferredPrepareError;
use crate::long_polling::pop_deferred::service::PopDeferredPrepareRejection;
use crate::long_polling::pop_deferred::service::PopDeferredRegisterError;
use crate::long_polling::pop_deferred::service::PopDeferredRegisterRejection;
use crate::long_polling::pop_deferred::service::PopDeferredRegistrationStatus;
use crate::long_polling::pop_deferred::service::PopRetainedEstimate;
use crate::processor::normalize_born_time;
use crate::processor::response_assembly::BrokerResponseParts;

pub(super) struct PopInitialSuspend {
    pub(super) request_header: PopMessageRequestHeader,
    pub(super) subscription_data: SubscriptionData,
    pub(super) message_filter: Option<ArcMessageFilter>,
    pub(super) head: RemotingCommand,
    pub(super) rest_num: i64,
}

pub(super) enum PopInitialRequestDecision {
    Reply(BrokerResponseParts),
    Suspend(Box<PopInitialSuspend>),
}

impl<MS> RequestProcessor for PopMessageProcessor<MS>
where
    MS: BrokerReadWriteStore + Send + Sync + 'static,
{
    async fn process(&mut self, request: &mut RemotingRequest) -> crate::broker_error::BrokerResult<ResponseAction> {
        self.process_shared(request).await
    }
}

impl<MS> PopMessageProcessor<MS>
where
    MS: BrokerReadWriteStore,
{
    pub(crate) async fn process_shared(
        &self,
        request: &mut RemotingRequest,
    ) -> crate::broker_error::BrokerResult<ResponseAction> {
        if RequestCode::from(request.original_identity().original_code()) != RequestCode::PopMessage {
            return BrokerResponseParts::command(remoting_error_response(
                PublicErrorView::descriptor_only(&rocketmq_error::PROTOCOL_REQUEST_UNSUPPORTED),
                RemotingErrorTarget::Reply {
                    factory: &self.context.command_factory,
                    opaque: request.original_identity().original_opaque(),
                },
            ))?
            .into_response_action();
        }
        if request.original_identity().is_one_way() {
            return self.invalid_reply(request.original_identity().original_opaque());
        }
        let caller = match (request.origin(), request.session()) {
            (RequestOrigin::Network { peer }, SessionView::Network { .. }) => PopCallerHost::Network(peer.address()),
            (
                RequestOrigin::Embedded {
                    caller: EmbeddedCaller::BrokerProxy,
                    client_addr: Some(peer),
                },
                SessionView::Embedded { .. },
            ) => {
                return self
                    .process_embedded_pop(request, PopCallerHost::EmbeddedClient(*peer))
                    .await
            }
            _ => return self.invalid_reply(request.original_identity().original_opaque()),
        };
        let control = request.control().clone();
        let pop_initial_request_decision = self
            .execute_pop_initial(request.command_mut(), caller, &control)
            .await?;
        match pop_initial_request_decision {
            PopInitialRequestDecision::Reply(parts) => parts.into_response_action(),
            PopInitialRequestDecision::Suspend(suspension) => {
                let suspension = *suspension;
                let Some(service) = self.pop_deferred_service.get() else {
                    return self.reply_with_code(
                        ResponseCode::ServiceNotAvailable,
                        "the deferred POP service is not installed",
                    );
                };
                let backlog = (suspension.rest_num > 0).then(|| {
                    let header = &suspension.request_header;
                    (header.topic.clone(), header.queue_id, header.consumer_group.clone())
                });
                let prepared = match service.prepare(
                    request,
                    Some(suspension.subscription_data),
                    suspension.message_filter,
                    PopRetainedEstimate::default(),
                ) {
                    Ok(PopDeferredPreparationStatus::Prepared(prepared)) => prepared,
                    Ok(PopDeferredPreparationStatus::Rejected(rejection)) => {
                        return self.prepare_rejection_outcome(suspension.head, rejection);
                    }
                    Err(error) => return self.prepare_error_outcome(suspension.head, error),
                };
                match service.register(*prepared, request) {
                    Ok(PopDeferredRegistrationStatus::Registered(registration)) => {
                        // Another POP held a queue lock. It wakes nobody when it is done before this one
                        // waits or when its filter skips the rest of the queue, so this POP has to come
                        // back for these messages, as in Java.
                        if let Some((topic, queue_id, group)) = backlog {
                            service.latch_backlog(&topic, queue_id, &group);
                        }
                        Ok(ResponseAction::Deferred(*registration))
                    }
                    Ok(PopDeferredRegistrationStatus::Rejected(rejection)) => {
                        self.register_rejection_outcome(suspension.head, *rejection)
                    }
                    Err(error) => self.register_error_outcome(suspension.head, error),
                }
            }
        }
    }

    async fn process_embedded_pop(
        &self,
        request: &mut RemotingRequest,
        caller: PopCallerHost<'_>,
    ) -> crate::broker_error::BrokerResult<ResponseAction> {
        let control = request.control().clone();
        let opaque = request.original_identity().original_opaque();
        normalize_born_time(request.command_mut());
        let Ok(header) = request
            .command()
            .decode_command_custom_header::<PopMessageRequestHeader>()
        else {
            return self.invalid_reply(opaque);
        };
        let target = header
            .topic_request_header
            .as_ref()
            .and_then(|topic| topic.rpc.as_ref())
            .and_then(|rpc| rpc.broker_name.as_ref());
        if target != Some(&self.context.policy.snapshot().broker_name) {
            return self.invalid_reply(opaque);
        }
        let deadline = LongPollingDeadline::checked(
            header.born_time,
            header.poll_time,
            current_millis(),
            tokio::time::Instant::now(),
        );
        let wait = match deadline {
            Ok(PopWaitDecision::Pending(deadline)) => {
                let arrivals = self.embedded_arrivals.get_or_init(Default::default);
                let retries = self
                    .retry_policy_for_group(&header.consumer_group)
                    .read_topics(&header.topic, &header.consumer_group);
                Some((
                    arrivals.listen(&header.topic, &header.consumer_group, header.queue_id, retries),
                    deadline,
                ))
            }
            Ok(PopWaitDecision::Immediate) => None,
            Err(_) => return self.invalid_reply(opaque),
        };

        let mut backlog = BacklogRetry::default();
        loop {
            if control.is_cancelled() {
                return self.reply_with_code(ResponseCode::PollingTimeout, "embedded POP request expired");
            }
            match self
                .execute_pop_initial(request.command_mut(), caller, &control)
                .await?
            {
                PopInitialRequestDecision::Reply(parts) => return parts.into_response_action(),
                PopInitialRequestDecision::Suspend(suspension) => {
                    let mut head = suspension.head;
                    head.set_code_ref(ResponseCode::PollingTimeout);
                    if let Some((arrival, deadline)) = &wait {
                        if let Some(filter) = &suspension.message_filter {
                            arrival.filter_by(filter);
                        }
                        let retry = backlog.next_delay(suspension.rest_num);
                        tokio::select! {
                            biased;
                            _ = control.cancelled() => {}
                            _ = tokio::time::sleep_until(deadline.protocol_at()) => {}
                            _ = arrival.notified() => continue,
                            _ = tokio::time::sleep(retry.unwrap_or_default()), if retry.is_some() => continue,
                        }
                    }
                    return BrokerResponseParts::command(head)?.into_response_action();
                }
            }
        }
    }

    pub(super) async fn execute_pop_initial(
        &self,
        request: &mut RemotingCommand,
        caller: PopCallerHost<'_>,
        control: &RequestControlView,
    ) -> crate::broker_error::BrokerResult<PopInitialRequestDecision> {
        normalize_born_time(request);
        let opaque = request.opaque();
        let request_header = match request.decode_command_custom_header::<PopMessageRequestHeader>() {
            Ok(header) => header,
            Err(_) => {
                return self.initial_invalid_reply(opaque);
            }
        };
        let policy = self.context.policy.snapshot();
        let retry_policy = self.retry_policy_for_group(&request_header.consumer_group);

        if request_header.is_timeout_too_much_at(current_millis() as i64) {
            return self.initial_reply(
                opaque,
                ResponseCode::PollingTimeout,
                format!("the broker[{}] pop message is timeout too much", policy.broker_ip),
            );
        }
        if !PermName::is_readable(policy.broker_permission.get()) {
            return self.initial_permission_denied(opaque);
        }
        if request_header.max_msg_nums > 32 {
            return self.initial_internal_reply(opaque);
        }
        if !policy.timer_wheel_enable {
            return self.initial_internal_reply(opaque);
        }
        let Some(topic_config) = self.context.topics.select_topic_config(&request_header.topic) else {
            return self.initial_reply(
                opaque,
                ResponseCode::TopicNotExist,
                format!(
                    "topic[{}] not exist, apply first please! {}",
                    request_header.topic,
                    FAQUrl::suggest_todo(FAQUrl::APPLY_TOPIC_URL)
                ),
            );
        };
        if !PermName::is_readable(topic_config.perm) {
            return self.initial_permission_denied(opaque);
        }
        if request_header.queue_id >= topic_config.read_queue_nums as i32 {
            return self.initial_internal_reply(opaque);
        }
        let Some(subscription_group_config) = self
            .context
            .subscriptions
            .find_subscription_group_config(&request_header.consumer_group)
        else {
            return self.initial_reply(
                opaque,
                ResponseCode::SubscriptionGroupNotExist,
                format!(
                    "the consumer group[{}] not online, apply first please! {}",
                    request_header.consumer_group,
                    FAQUrl::suggest_todo(FAQUrl::SUBSCRIPTION_GROUP_NOT_EXIST)
                ),
            );
        };
        if !subscription_group_config.consume_enable() {
            return self.initial_permission_denied(opaque);
        }

        let expression = request_header.exp.as_ref().filter(|value| !value.is_empty());
        let (subscription_data, retry_subscription_data, message_filter) = if let Some(expression) = expression {
            let subscription_data =
                match FilterAPI::build(&request_header.topic, expression, request_header.exp_type.clone()) {
                    Ok(value) => value,
                    Err(_) => {
                        warn!(
                            "Parse the consumer's subscription[{:?}] error, group: {}",
                            request_header.exp, request_header.consumer_group
                        );
                        return self.initial_reply(
                            opaque,
                            ResponseCode::SubscriptionParseFailed,
                            "parse the consumer's subscription failed",
                        );
                    }
                };
            let retry_topic = CheetahString::from_string(
                retry_policy.write_topic(&request_header.topic, &request_header.consumer_group),
            );
            let retry_subscription_data = match FilterAPI::build(
                &retry_topic,
                &CheetahString::from_static_str(SubscriptionData::SUB_ALL),
                request_header.exp_type.clone(),
            ) {
                Ok(value) => value,
                Err(_) => {
                    return self.initial_reply(
                        opaque,
                        ResponseCode::SubscriptionParseFailed,
                        "parse the consumer's subscription failed",
                    );
                }
            };
            let by_tag = ExpressionType::is_tag_type(Some(subscription_data.expression_type.as_str()));
            let consumer_filter_data = if by_tag {
                None
            } else {
                let Some(consumer_filter_data) = self.context.filters.resolve(
                    request_header.topic.clone(),
                    request_header.consumer_group.clone(),
                    request_header.exp.clone(),
                    request_header.exp_type.clone(),
                    current_millis(),
                ) else {
                    return self.initial_reply(
                        opaque,
                        ResponseCode::SubscriptionParseFailed,
                        "parse the consumer's subscription failed",
                    );
                };
                Some(consumer_filter_data)
            };
            // The wildcard takes every message, so its reads need no filter.
            let takes_all = by_tag && subscription_data.sub_string == SubscriptionData::SUB_ALL;
            let message_filter = (!takes_all).then(|| {
                Arc::new(ExpressionMessageFilter::new(
                    Some(subscription_data.clone()),
                    consumer_filter_data,
                    Arc::clone(&self.context.filters),
                )) as ArcMessageFilter
            });
            (subscription_data, retry_subscription_data, message_filter)
        } else {
            let subscription_data = FilterAPI::build(
                &request_header.topic,
                &CheetahString::from_static_str(SubscriptionData::SUB_ALL),
                Some(CheetahString::from_static_str(ExpressionType::TAG)),
            )
            .map_err(|error| {
                crate::broker_error::internal("build POP wildcard subscription", std::io::Error::other(error))
            })?;
            let retry_topic = CheetahString::from_string(
                retry_policy.write_topic(&request_header.topic, &request_header.consumer_group),
            );
            let retry_subscription_data = FilterAPI::build(
                &retry_topic,
                &CheetahString::from_static_str(SubscriptionData::SUB_ALL),
                Some(CheetahString::from_static_str(ExpressionType::TAG)),
            )
            .map_err(|error| {
                crate::broker_error::internal("build retry POP wildcard subscription", std::io::Error::other(error))
            })?;
            (subscription_data, retry_subscription_data, None)
        };

        let mut durable_subscriptions = vec![subscription_data.clone(), retry_subscription_data];
        for retry_topic in retry_policy.read_topics(&request_header.topic, &request_header.consumer_group) {
            if durable_subscriptions
                .iter()
                .any(|subscription| subscription.topic.as_str() == retry_topic)
            {
                continue;
            }
            durable_subscriptions.push(
                FilterAPI::build(
                    &CheetahString::from_string(retry_topic),
                    &CheetahString::from_static_str(SubscriptionData::SUB_ALL),
                    request_header.exp_type.clone(),
                )
                .map_err(|error| {
                    crate::broker_error::internal("build durable POP subscription", std::io::Error::other(error))
                })?,
            );
        }
        #[cfg(feature = "rocksdb_store")]
        let retry_policy = if let Some(profile_store) = &self.profile_store {
            let profile_store = Arc::clone(profile_store);
            let group = request_header.consumer_group.clone();
            let subscriptions = durable_subscriptions.clone();
            let requested_retry_policy = retry_policy.clone();
            let persist_result = self
                .context
                .metadata_io
                .spawn_io("broker.pop-consumer-profile.upsert", move || {
                    profile_store.upsert(group, subscriptions, requested_retry_policy, current_millis() as i64)
                })
                .await;
            match persist_result {
                Ok(Ok(profile)) => {
                    let persisted_policy = profile
                        .retry_policy
                        .unwrap_or_else(|| policy.default_retry_policy.clone());
                    self.context
                        .policy
                        .restore_retry_policy(request_header.consumer_group.clone(), persisted_policy.clone());
                    persisted_policy
                }
                Ok(Err(error)) => {
                    error!(%error, group = %request_header.consumer_group, "Failed to persist POP consumer profile");
                    return self.initial_reply(
                        opaque,
                        ResponseCode::ServiceNotAvailable,
                        "POP consumer profile persistence is unavailable",
                    );
                }
                Err(error) => {
                    error!(%error, group = %request_header.consumer_group, "Failed to persist POP consumer profile");
                    return self.initial_reply(
                        opaque,
                        ResponseCode::ServiceNotAvailable,
                        "POP consumer profile persistence is unavailable",
                    );
                }
            }
        } else {
            retry_policy
        };
        self.context
            .consumers
            .restore_pop_consumer_profile(&request_header.consumer_group, &durable_subscriptions);

        match self
            .read_pop_store_past_filtered(
                PopStoreReadRequest::new(
                    &request_header,
                    &topic_config,
                    &policy,
                    &retry_policy,
                    subscription_group_config.priority_factor(),
                    message_filter.clone(),
                    caller,
                    opaque,
                ),
                Some(control),
            )
            .await?
        {
            PopStoreReadResult::Found(parts) => Ok(PopInitialRequestDecision::Reply(parts)),
            PopStoreReadResult::Empty { head, rest_num, .. } => {
                Ok(PopInitialRequestDecision::Suspend(Box::new(PopInitialSuspend {
                    request_header,
                    subscription_data,
                    message_filter,
                    head,
                    rest_num,
                })))
            }
        }
    }

    fn prepare_rejection_outcome(
        &self,
        mut head: RemotingCommand,
        rejection: PopDeferredPrepareRejection,
    ) -> crate::broker_error::BrokerResult<ResponseAction> {
        match rejection {
            PopDeferredPrepareRejection::DeadlineElapsed => {
                head.set_code_ref(ResponseCode::PollingTimeout);
                BrokerResponseParts::command(head)?.into_response_action()
            }
            PopDeferredPrepareRejection::Index(_) | PopDeferredPrepareRejection::Admission(_) => {
                head.set_code_ref(ResponseCode::PollingFull);
                BrokerResponseParts::command(head)?.into_response_action()
            }
            PopDeferredPrepareRejection::ServiceClosed => self.reply_with_code(
                ResponseCode::ServiceNotAvailable,
                "the deferred POP service is unavailable",
            ),
        }
    }

    fn prepare_error_outcome(
        &self,
        mut head: RemotingCommand,
        error: PopDeferredPrepareError,
    ) -> crate::broker_error::BrokerResult<ResponseAction> {
        match error {
            PopDeferredPrepareError::EmbeddedOrigin
            | PopDeferredPrepareError::Header(_)
            | PopDeferredPrepareError::MissingCallerHost => self.invalid_reply(0),
            PopDeferredPrepareError::Deadline(_) => {
                head.set_code_ref(ResponseCode::PollingTimeout);
                BrokerResponseParts::command(head)?.into_response_action()
            }
            PopDeferredPrepareError::InvalidExpiryMargins
            | PopDeferredPrepareError::RetainedSizeOverflow
            | PopDeferredPrepareError::Index(_)
            | PopDeferredPrepareError::Contract(_) => self.internal_reply(0),
        }
    }

    fn register_rejection_outcome(
        &self,
        mut head: RemotingCommand,
        rejection: PopDeferredRegisterRejection,
    ) -> crate::broker_error::BrokerResult<ResponseAction> {
        match rejection {
            PopDeferredRegisterRejection::ProvenanceMismatch => self.internal_reply(head.opaque()),
            PopDeferredRegisterRejection::ServiceClosed => self.reply_with_code(
                ResponseCode::ServiceNotAvailable,
                "the deferred POP service is unavailable",
            ),
            PopDeferredRegisterRejection::Responder(DeferredResponderTakeResult::OneWayRequest) => {
                head.set_code_ref(ResponseCode::PollingTimeout);
                BrokerResponseParts::command(head)?.into_response_action()
            }
            PopDeferredRegisterRejection::Responder(DeferredResponderTakeResult::Unavailable) => self.reply_with_code(
                ResponseCode::ServiceNotAvailable,
                "a deferred POP responder is unavailable",
            ),
            PopDeferredRegisterRejection::Responder(
                DeferredResponderTakeResult::AlreadyTaken | DeferredResponderTakeResult::OutcomeCompleted,
            ) => self.internal_reply(head.opaque()),
            PopDeferredRegisterRejection::Responder(DeferredResponderTakeResult::Taken(responder)) => {
                drop(responder);
                self.internal_reply(head.opaque())
            }
            PopDeferredRegisterRejection::Expiry { outcome: _, parts } => {
                drop(parts);
                self.internal_reply(head.opaque())
            }
            PopDeferredRegisterRejection::RegistryRejected => self.internal_reply(head.opaque()),
        }
    }

    fn register_error_outcome(
        &self,
        head: RemotingCommand,
        error: PopDeferredRegisterError,
    ) -> crate::broker_error::BrokerResult<ResponseAction> {
        match error {
            PopDeferredRegisterError::RegistryIdentityExhausted => self.internal_reply(head.opaque()),
            PopDeferredRegisterError::RegistryContract(violation) => Err(crate::broker_error::internal(
                "register deferred POP request",
                violation,
            )),
            PopDeferredRegisterError::RegistryOperational(error) => {
                Err(crate::broker_error::internal("register deferred POP request", error))
            }
            PopDeferredRegisterError::Contract { violation, parts } => {
                drop(parts);
                Err(crate::broker_error::internal(
                    "register deferred POP request",
                    violation,
                ))
            }
        }
    }

    fn initial_reply(
        &self,
        opaque: i32,
        code: ResponseCode,
        remark: impl Into<CheetahString>,
    ) -> crate::broker_error::BrokerResult<PopInitialRequestDecision> {
        let command = self
            .context
            .command_factory
            .create_response_command_with_code_remark(code, remark)
            .set_opaque(opaque);
        Ok(PopInitialRequestDecision::Reply(BrokerResponseParts::command(command)?))
    }

    fn initial_invalid_reply(&self, opaque: i32) -> crate::broker_error::BrokerResult<PopInitialRequestDecision> {
        let command = remoting_error_response(
            PublicErrorView::descriptor_only(&rocketmq_error::CORE_ARGUMENT_INVALID),
            RemotingErrorTarget::Reply {
                factory: &self.context.command_factory,
                opaque,
            },
        );
        Ok(PopInitialRequestDecision::Reply(BrokerResponseParts::command(command)?))
    }

    fn initial_permission_denied(&self, opaque: i32) -> crate::broker_error::BrokerResult<PopInitialRequestDecision> {
        let command = remoting_error_response(
            PublicErrorView::descriptor_only(&rocketmq_error::AUTH_PERMISSION_DENIED),
            RemotingErrorTarget::Reply {
                factory: &self.context.command_factory,
                opaque,
            },
        );
        Ok(PopInitialRequestDecision::Reply(BrokerResponseParts::command(command)?))
    }

    fn initial_internal_reply(&self, opaque: i32) -> crate::broker_error::BrokerResult<PopInitialRequestDecision> {
        let command = remoting_error_response(
            PublicErrorView::descriptor_only(&rocketmq_error::CORE_INTERNAL_FAILURE),
            RemotingErrorTarget::Reply {
                factory: &self.context.command_factory,
                opaque,
            },
        );
        Ok(PopInitialRequestDecision::Reply(BrokerResponseParts::command(command)?))
    }

    fn reply_with_code(
        &self,
        code: ResponseCode,
        remark: &'static str,
    ) -> crate::broker_error::BrokerResult<ResponseAction> {
        BrokerResponseParts::command(
            self.context
                .command_factory
                .create_response_command_with_code_remark(code, remark),
        )?
        .into_response_action()
    }

    fn invalid_reply(&self, opaque: i32) -> crate::broker_error::BrokerResult<ResponseAction> {
        BrokerResponseParts::command(remoting_error_response(
            PublicErrorView::descriptor_only(&rocketmq_error::CORE_ARGUMENT_INVALID),
            RemotingErrorTarget::Reply {
                factory: &self.context.command_factory,
                opaque,
            },
        ))?
        .into_response_action()
    }

    fn internal_reply(&self, opaque: i32) -> crate::broker_error::BrokerResult<ResponseAction> {
        BrokerResponseParts::command(remoting_error_response(
            PublicErrorView::descriptor_only(&rocketmq_error::CORE_INTERNAL_FAILURE),
            RemotingErrorTarget::Reply {
                factory: &self.context.command_factory,
                opaque,
            },
        ))?
        .into_response_action()
    }
}

#[cfg(test)]
#[path = "../../../tests/unit/processor/pop_message/tag_filter.rs"]
mod tag_filter_tests;
#[cfg(test)]
#[path = "../../../tests/unit/processor/pop_message/wakeups.rs"]
mod wakeup_tests;

#[cfg(test)]
mod tests {
    use std::num::NonZeroUsize;
    use std::sync::Arc;
    use std::time::Duration;

    use cheetah_string::CheetahString;
    use rocketmq_model::common::config::TopicConfig;
    use rocketmq_model::common::constant::consume_init_mode::ConsumeInitMode;
    use rocketmq_model::common::constant::PermName;
    use rocketmq_protocol::code::request_code::RequestCode;
    use rocketmq_protocol::code::response_code::ResponseCode;
    use rocketmq_protocol::protocol::header::namesrv::topic_operation_header::TopicRequestHeader;
    use rocketmq_protocol::protocol::header::pop_message_request_header::PopMessageRequestHeader;
    use rocketmq_protocol::rpc::rpc_request_header::RpcRequestHeader;
    use rocketmq_runtime::common::time_utils::current_millis;
    use rocketmq_runtime::RuntimeContext;
    use rocketmq_security_api::AuthenticatedRequestContext;
    use rocketmq_security_api::AuthorizationDecision;
    use rocketmq_security_api::Principal;
    use rocketmq_security_api::RequestPolicy;
    use rocketmq_transport::api::AdmissionController;
    use rocketmq_transport::api::AdmissionLimits;
    use rocketmq_transport::api::AuthorizedCommandDispatcher;
    use rocketmq_transport::api::DeferredAdmission;
    use rocketmq_transport::api::DeferredExpiryMargins;
    use rocketmq_transport::api::DeferredWaitLimits;
    use rocketmq_transport::api::EmbeddedDispatchResult;
    use rocketmq_transport::api::RemotingRequest;
    use rocketmq_transport::api::RequestProcessor;
    use rocketmq_transport::api::ResponseAction;
    use rocketmq_transport::api::TransportSecurity;

    use super::super::tests::new_test_runtime;
    use super::super::PopMessageProcessor;
    use super::RemotingCommand;
    use crate::broker_runtime::BrokerMessageStore;
    use crate::long_polling::pop_deferred::deadline::LongPollingDeadline;
    use crate::long_polling::pop_deferred::index::PopCriteriaLimits;
    use crate::long_polling::pop_deferred::service::PopDeferredPrepareError;
    use crate::long_polling::pop_deferred::service::PopDeferredService;
    use crate::processor::processor_service::pop_buffer_merge_service::retirement_tests::Fixture;
    use crate::processor::processor_test_support::start_processor_server;

    #[derive(Clone)]
    pub(super) struct ArcHeldPopProcessor {
        pub(super) inner: Arc<PopMessageProcessor<BrokerMessageStore>>,
    }

    impl RequestProcessor for ArcHeldPopProcessor {
        async fn process(
            &mut self,
            request: &mut RemotingRequest,
        ) -> crate::broker_error::BrokerResult<ResponseAction> {
            self.inner.process_shared(request).await
        }
    }

    pub(super) struct AllowEmbeddedPolicy;

    impl RequestPolicy for AllowEmbeddedPolicy {
        fn evaluate_authenticated(&self, _context: AuthenticatedRequestContext<'_>) -> AuthorizationDecision {
            AuthorizationDecision::Allow
        }
    }

    fn nonzero(value: usize) -> NonZeroUsize {
        NonZeroUsize::new(value).expect("test limit is nonzero")
    }

    pub(super) fn deferred_service(controller: &AdmissionController) -> Arc<PopDeferredService> {
        let admission = DeferredAdmission::try_configure(controller, DeferredWaitLimits::new(4, 4 * 1024 * 1024))
            .expect("POP deferred admission");
        Arc::new(PopDeferredService::new(
            admission,
            PopCriteriaLimits::new(nonzero(4), nonzero(4)),
            DeferredExpiryMargins::new(Duration::from_millis(2), Duration::from_millis(2)),
            nonzero(1),
        ))
    }

    fn pop_request(opaque: i32) -> RemotingCommand {
        let header = PopMessageRequestHeader {
            consumer_group: CheetahString::from_static_str("group-a"),
            topic: CheetahString::from_static_str("topic-a"),
            queue_id: 0,
            max_msg_nums: 1,
            invisible_time: 30_000,
            poll_time: 60_000,
            born_time: 0,
            init_mode: ConsumeInitMode::MIN,
            exp_type: None,
            exp: None,
            order: Some(false),
            attempt_id: None,
            topic_request_header: None,
        };
        let mut command = RemotingCommand::create_request_command(RequestCode::PopMessage, header).set_opaque(opaque);
        command.make_custom_header_to_net();
        command
    }

    #[tokio::test]
    async fn pop_deadline_operational_failure_preserves_owner_response_state() {
        let runtime = new_test_runtime("pop-deadline-operational").await;
        let processor = runtime.pop_message_processor_for_test();
        let deadline_error = LongPollingDeadline::checked(u64::MAX, 1, 0, tokio::time::Instant::now())
            .expect_err("protocol deadline overflows");
        let mut head = RemotingCommand::create_response_command_with_code(ResponseCode::Success)
            .set_opaque(98_481)
            .set_version(501)
            .set_flag(0b1001)
            .set_remark("preserved-owner-remark");
        head.add_ext_field("preserved-owner-key", "preserved-owner-value");

        let outcome = processor
            .prepare_error_outcome(head, PopDeferredPrepareError::Deadline(deadline_error))
            .expect("deadline failure has a protocol response");
        let ResponseAction::Reply(response) = outcome else {
            panic!("deadline failure must reply")
        };
        let response = response.into_embedded_response();
        let head = response.head();

        assert_eq!(head.code(), ResponseCode::PollingTimeout as i32);
        assert_eq!(head.opaque(), 98_481);
        assert_eq!(head.version(), 501);
        assert_eq!(head.flag(), 0b1001);
        assert_eq!(head.remark().map(CheetahString::as_str), Some("preserved-owner-remark"));
        assert_eq!(
            head.get_ext_fields()
                .and_then(|fields| fields.get("preserved-owner-key"))
                .map(CheetahString::as_str),
            Some("preserved-owner-value")
        );

        let root = runtime.message_store_config().store_path_root_dir.to_string();
        drop(processor);
        drop(runtime);
        let _ = std::fs::remove_dir_all(root);
    }

    #[tokio::test]
    async fn pop_arc_leaf_fails_closed_without_service_then_seals_deferred_wait() {
        let mut runtime = new_test_runtime("pop-leaf").await;
        runtime.seed_pop_topic_and_group_for_test("topic-a", "group-a");
        let processor = runtime.pop_message_processor_for_test();

        let unavailable_controller = Arc::new(AdmissionController::new(AdmissionLimits::default()));
        let (mut unavailable_client, unavailable_server) = start_processor_server(
            "pop-unavailable",
            ArcHeldPopProcessor {
                inner: Arc::clone(&processor),
            },
            unavailable_controller,
        )
        .await;
        unavailable_client
            .send_command(pop_request(98_482))
            .await
            .expect("send POP request");
        let unavailable = unavailable_client
            .receive_command()
            .await
            .expect("read POP connection")
            .expect("POP unavailable response");
        assert_eq!(unavailable.code(), ResponseCode::ServiceNotAvailable as i32);
        assert_eq!(unavailable.opaque(), 98_482);
        drop(unavailable_client);
        unavailable_server.finish().await;

        let controller = Arc::new(AdmissionController::new(AdmissionLimits::default()));
        let service = deferred_service(controller.as_ref());
        assert!(processor.install_pop_deferred_service(Arc::clone(&service)).is_ok());
        let (mut deferred_client, deferred_server) =
            start_processor_server("pop-deferred", ArcHeldPopProcessor { inner: processor }, controller).await;
        deferred_client
            .send_command(pop_request(98_483))
            .await
            .expect("send deferred POP request");
        tokio::time::timeout(Duration::from_secs(5), async {
            while service.admission_snapshot().waiting_count() != 1 || service.index_snapshot().live() != 1 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("POP request seals one deferred registration");

        let _ = service.shutdown();
        tokio::time::timeout(Duration::from_secs(5), async {
            while service.admission_snapshot().waiting_count() != 0 || service.index_snapshot().live() != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("POP deferred owners are released after dispatcher commit");
        assert_eq!(service.admission_snapshot().waiting_count(), 0);
        assert_eq!(service.index_snapshot().live(), 0);
        drop(deferred_client);
        deferred_server.finish().await;

        let root = runtime.message_store_config().store_path_root_dir.to_string();
        drop(runtime);
        let _ = std::fs::remove_dir_all(root);
    }

    #[tokio::test]
    async fn waiting_in_process_pops_share_a_backlog_that_no_arrival_announces() {
        let topic = CheetahString::from_static_str("retirement-topic");
        let group = CheetahString::from_static_str("retirement-group");
        let mut fixture = Fixture::new().await;
        let readable = TopicConfig::with_perm(topic.clone(), 1, 1, PermName::PERM_READ | PermName::PERM_WRITE);
        let topics = fixture.broker.runtime_state_mut().topic_config_manager_handle();
        let _ = topics.update_topic_config(readable, 0);
        drop(topics);
        let admin = fixture.broker.admin_runtime_for_test();
        for _ in 0..3 {
            let message = crate::test_support::append_message(topic.clone(), bytes::Bytes::from_static(b"body"));
            assert!(admin.put_message(message).await.unwrap().is_ok());
        }
        fixture.broker.reput_message_store_once_for_test().await;
        let processor = Arc::clone(&fixture.processor);
        let context = RuntimeContext::from_current("pop-embedded-backlog-request");
        let service = context.service_context("proxy");
        let dispatcher = AuthorizedCommandDispatcher::new(
            ArcHeldPopProcessor {
                inner: Arc::clone(&processor),
            },
            Vec::new(),
            Arc::new(TransportSecurity::secure_enforced(
                Some(Arc::new(AllowEmbeddedPolicy)),
                None,
            )),
            Arc::new(AdmissionController::new(AdmissionLimits::default())),
        );
        let pop = async || {
            let header = PopMessageRequestHeader {
                consumer_group: group.clone(),
                topic: topic.clone(),
                queue_id: 0,
                max_msg_nums: 1,
                invisible_time: 30_000,
                poll_time: 60_000,
                born_time: current_millis(),
                init_mode: ConsumeInitMode::MIN,
                exp_type: None,
                exp: None,
                order: Some(false),
                attempt_id: None,
                topic_request_header: Some(TopicRequestHeader {
                    rpc: Some(RpcRequestHeader {
                        broker_name: Some(processor.context.policy.snapshot().broker_name.clone()),
                        ..Default::default()
                    }),
                    ..Default::default()
                }),
            };
            let mut command = RemotingCommand::create_request_command(RequestCode::PopMessage, header);
            command.make_custom_header_to_net();
            let result = dispatcher
                .dispatch_embedded_wait_response_for_client(
                    service.task_group(),
                    Principal::new("broker-proxy"),
                    Some("198.51.100.20:50001".parse().unwrap()),
                    None,
                    command,
                )
                .await
                .unwrap();
            let EmbeddedDispatchResult::Reply(response) = result else {
                panic!("an in-process POP ends with a reply")
            };
            ResponseCode::from(response.response_code())
        };

        // Another POP holds the queue while both requests read it, so both start to wait.
        let locks = processor.queue_lock_manager();
        assert!(locks.try_lock(&topic, &group, 0).await);
        {
            let mut both = std::pin::pin!(async { tokio::join!(pop(), pop()) });
            let early = tokio::time::timeout(Duration::from_millis(100), &mut both).await;
            assert!(early.is_err(), "{early:?}");
            locks.unlock(&topic, &group, 0).await;
            let codes = tokio::time::timeout(Duration::from_secs(10), both)
                .await
                .expect("the stored messages end the wait long before the poll time");
            assert_eq!(codes, (ResponseCode::Success, ResponseCode::Success));
        }

        // The POP that takes the last message has nothing to pass on, one that leaves a message has.
        let arrivals = processor.embedded_arrivals.get().unwrap();
        let listener = arrivals.listen(&topic, &group, 0, Vec::new());
        let mut waiting = Box::pin(listener.notified());
        assert!(futures::poll!(&mut waiting).is_pending());
        assert_eq!(pop().await, ResponseCode::Success);
        assert!(futures::poll!(&mut waiting).is_pending());
        for _ in 0..2 {
            let message = crate::test_support::append_message(topic.clone(), bytes::Bytes::from_static(b"body"));
            assert!(admin.put_message(message).await.unwrap().is_ok());
        }
        fixture.broker.reput_message_store_once_for_test().await;
        assert_eq!(pop().await, ResponseCode::Success);
        assert!(futures::poll!(&mut waiting).is_ready());

        drop(waiting);
        drop(listener);
        drop(dispatcher);
        assert!(service.task_group().shutdown(Duration::from_secs(5)).await.is_healthy());
        drop(processor);
        drop(admin);
        fixture.close().await;
    }
}
