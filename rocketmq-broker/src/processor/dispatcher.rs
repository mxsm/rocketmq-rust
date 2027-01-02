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

//! Broker-owned aggregate for the formal processor contract.
//!
//! Production composition constructs this graph directly from formal processors;
//! no alternate aggregate is built or adapted on the listener startup path.

use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;

use rocketmq_auth::AuthRuntime;
use rocketmq_auth::RemotingAuthContext;
use rocketmq_error::PublicErrorView;
use rocketmq_error::PROTOCOL_REQUEST_UNSUPPORTED;
use rocketmq_protocol::code::request_code::RequestCode;
use rocketmq_protocol::code::response_code::ResponseCode;
use rocketmq_protocol::protocol::remoting_command::RemotingCommand;
use rocketmq_protocol::protocol::remoting_command_defaults::application_remoting_command_factory;
use rocketmq_protocol::protocol::remoting_command_defaults::RemotingCommandFactory;
use rocketmq_store::BrokerStorePort;
use rocketmq_transport::api::error_response;
use rocketmq_transport::api::IngressRequestView;
use rocketmq_transport::api::RejectRequestDecision;
use rocketmq_transport::api::RemotingErrorTarget;
use rocketmq_transport::api::RemotingRequest;
use rocketmq_transport::api::RemotingResponse;
use rocketmq_transport::api::RequestOrdering;
use rocketmq_transport::api::RequestProcessor;
use rocketmq_transport::api::ResponseAction;
use rocketmq_transport::api::ResponseObservation;
use tracing::warn;

use super::ack_message_processor::AckMessageProcessor;
use super::admin_broker_processor::AdminBrokerProcessor;
use super::change_invisible_time_processor::ChangeInvisibleTimeProcessor;
use super::client_manage_processor::ClientManageProcessor;
use super::consumer_manage_processor::ConsumerManageProcessor;
use super::end_transaction_processor::EndTransactionProcessor;
use super::fast_failure_dispatch;
use super::fast_failure_queue_kind;
use super::is_privileged_maintenance_request;
use super::lite_manager_processor::LiteManagerProcessor;
use super::lite_subscription_ctl_processor::LiteSubscriptionCtlProcessor;
use super::maintenance_request_processor::MaintenanceRequestProcessor;
use super::notification_processor::NotificationProcessor;
use super::peek_message_processor::PeekMessageProcessor;
use super::polling_info_processor::PollingInfoProcessor;
use super::pop_lite_message_processor::PopLiteMessageProcessor;
use super::pop_message_processor::PopMessageProcessor;
use super::pull_message_processor::PullMessageProcessor;
use super::query_assignment_processor::QueryAssignmentProcessor;
use super::query_message_processor::QueryMessageProcessor;
use super::query_message_processor::QueryMessageStoreCapability;
use super::recall_message_processor::RecallMessageProcessor;
use super::reply_message_processor::ReplyMessageProcessor;
use super::request_ordering;
use super::send_message_processor::SendMessageProcessor;
use crate::latency::broker_fast_failure::BrokerFastFailure;
use crate::processor::response_assembly::BrokerResponseParts;
use crate::transaction::transactional_message_service::TransactionalMessageService;

/// Every Broker leaf that implements the formal processor contract.
pub enum BrokerProcessorType<MS: BrokerStorePort, TS> {
    Send(Arc<SendMessageProcessor<MS, TS>>),
    Pull(Arc<PullMessageProcessor<MS>>),
    Peek(Arc<PeekMessageProcessor<MS>>),
    Pop(Arc<PopMessageProcessor<MS>>),
    PopLite(Arc<PopLiteMessageProcessor<MS>>),
    Ack(Arc<AckMessageProcessor<MS>>),
    ChangeInvisible(Arc<ChangeInvisibleTimeProcessor<MS>>),
    Notification(Arc<NotificationProcessor<MS>>),
    PollingInfo(Arc<PollingInfoProcessor>),
    Reply(Arc<ReplyMessageProcessor<MS, TS>>),
    Recall(Arc<RecallMessageProcessor<MS>>),
    QueryMessage(Arc<QueryMessageProcessor<QueryMessageStoreCapability<MS>>>),
    ClientManage(Arc<ClientManageProcessor<MS>>),
    ConsumerManage(Arc<ConsumerManageProcessor<MS>>),
    QueryAssignment(Arc<QueryAssignmentProcessor>),
    LiteManager(Arc<LiteManagerProcessor<MS>>),
    LiteSubscriptionCtl(Arc<LiteSubscriptionCtlProcessor<MS>>),
    EndTransaction(Arc<EndTransactionProcessor<TS, MS>>),
    Maintenance(Arc<MaintenanceRequestProcessor>),
    AdminBroker(Arc<AdminBrokerProcessor<MS>>),
}

impl<MS, TS> Clone for BrokerProcessorType<MS, TS>
where
    MS: BrokerStorePort,
{
    fn clone(&self) -> Self {
        match self {
            Self::Send(processor) => Self::Send(Arc::clone(processor)),
            Self::Pull(processor) => Self::Pull(Arc::clone(processor)),
            Self::Peek(processor) => Self::Peek(Arc::clone(processor)),
            Self::Pop(processor) => Self::Pop(Arc::clone(processor)),
            Self::PopLite(processor) => Self::PopLite(Arc::clone(processor)),
            Self::Ack(processor) => Self::Ack(Arc::clone(processor)),
            Self::ChangeInvisible(processor) => Self::ChangeInvisible(Arc::clone(processor)),
            Self::Notification(processor) => Self::Notification(Arc::clone(processor)),
            Self::PollingInfo(processor) => Self::PollingInfo(Arc::clone(processor)),
            Self::Reply(processor) => Self::Reply(Arc::clone(processor)),
            Self::Recall(processor) => Self::Recall(Arc::clone(processor)),
            Self::QueryMessage(processor) => Self::QueryMessage(Arc::clone(processor)),
            Self::ClientManage(processor) => Self::ClientManage(Arc::clone(processor)),
            Self::ConsumerManage(processor) => Self::ConsumerManage(Arc::clone(processor)),
            Self::QueryAssignment(processor) => Self::QueryAssignment(Arc::clone(processor)),
            Self::LiteManager(processor) => Self::LiteManager(Arc::clone(processor)),
            Self::LiteSubscriptionCtl(processor) => Self::LiteSubscriptionCtl(Arc::clone(processor)),
            Self::EndTransaction(processor) => Self::EndTransaction(Arc::clone(processor)),
            Self::Maintenance(processor) => Self::Maintenance(Arc::clone(processor)),
            Self::AdminBroker(processor) => Self::AdminBroker(Arc::clone(processor)),
        }
    }
}

#[cfg(test)]
impl<MS: BrokerStorePort, TS> BrokerProcessorType<MS, TS> {
    const fn variant_name_for_test(&self) -> &'static str {
        match self {
            Self::Send(_) => "Send",
            Self::Pull(_) => "Pull",
            Self::Peek(_) => "Peek",
            Self::Pop(_) => "Pop",
            Self::PopLite(_) => "PopLite",
            Self::Ack(_) => "Ack",
            Self::ChangeInvisible(_) => "ChangeInvisible",
            Self::Notification(_) => "Notification",
            Self::PollingInfo(_) => "PollingInfo",
            Self::Reply(_) => "Reply",
            Self::Recall(_) => "Recall",
            Self::QueryMessage(_) => "QueryMessage",
            Self::ClientManage(_) => "ClientManage",
            Self::ConsumerManage(_) => "ConsumerManage",
            Self::QueryAssignment(_) => "QueryAssignment",
            Self::LiteManager(_) => "LiteManager",
            Self::LiteSubscriptionCtl(_) => "LiteSubscriptionCtl",
            Self::EndTransaction(_) => "EndTransaction",
            Self::Maintenance(_) => "Maintenance",
            Self::AdminBroker(_) => "AdminBroker",
        }
    }
}

impl<MS, TS> RequestProcessor for BrokerProcessorType<MS, TS>
where
    MS: BrokerStorePort + Send + Sync + 'static,
    TS: TransactionalMessageService + Send + Sync + 'static,
{
    async fn process(&mut self, request: &mut RemotingRequest) -> crate::broker_error::BrokerResult<ResponseAction> {
        // Each processor future is boxed. Inline, this future would be as large as the largest of
        // them, and every future that holds it would copy that size whenever it moves, whatever
        // the request.
        match self {
            Self::Send(processor) => Box::pin(processor.process_shared(request)).await,
            Self::Pull(processor) => Box::pin(processor.process_shared(request)).await,
            Self::Peek(processor) => Box::pin(processor.process_shared(request)).await,
            Self::Pop(processor) => Box::pin(processor.process_shared(request)).await,
            Self::PopLite(processor) => Box::pin(processor.process_shared(request)).await,
            Self::Ack(processor) => Box::pin(processor.process_shared(request)).await,
            Self::ChangeInvisible(processor) => Box::pin(processor.process_shared(request)).await,
            Self::Notification(processor) => Box::pin(processor.process_shared(request)).await,
            Self::PollingInfo(processor) => Box::pin(processor.process_shared(request)).await,
            Self::Reply(processor) => Box::pin(processor.process_shared(request)).await,
            Self::Recall(processor) => Box::pin(processor.process_shared(request)).await,
            Self::QueryMessage(processor) => Box::pin(processor.process_shared(request)).await,
            Self::ClientManage(processor) => Box::pin(processor.process_shared(request)).await,
            Self::ConsumerManage(processor) => Box::pin(processor.process_shared(request)).await,
            Self::QueryAssignment(processor) => Box::pin(processor.process_shared(request)).await,
            Self::LiteManager(processor) => Box::pin(processor.process_shared(request)).await,
            Self::LiteSubscriptionCtl(processor) => Box::pin(processor.process_shared(request)).await,
            Self::EndTransaction(processor) => Box::pin(processor.process_shared(request)).await,
            Self::Maintenance(processor) => Box::pin(processor.process_shared(request)).await,
            Self::AdminBroker(processor) => Box::pin(processor.process_shared(request)).await,
        }
    }

    fn reject_request(&self, _code: i32) -> RejectRequestDecision {
        let response = match self {
            Self::Send(processor) => processor.rejection_response(),
            Self::Pull(processor) => processor.rejection_response(),
            Self::Peek(_)
            | Self::Pop(_)
            | Self::PopLite(_)
            | Self::Ack(_)
            | Self::ChangeInvisible(_)
            | Self::Notification(_)
            | Self::PollingInfo(_)
            | Self::Reply(_)
            | Self::Recall(_)
            | Self::QueryMessage(_)
            | Self::ClientManage(_)
            | Self::ConsumerManage(_)
            | Self::QueryAssignment(_)
            | Self::LiteManager(_)
            | Self::LiteSubscriptionCtl(_)
            | Self::EndTransaction(_)
            | Self::Maintenance(_) => None,
            Self::AdminBroker(_) => None,
        };
        response.map_or(RejectRequestDecision::Proceed, |response| {
            response_rejection(response, "Broker processor rejection")
        })
    }

    fn observe_response(&self, observation: ResponseObservation) {
        match self {
            Self::Send(processor) => RequestProcessor::observe_response(processor.as_ref(), observation),
            Self::Pull(processor) => RequestProcessor::observe_response(processor.as_ref(), observation),
            Self::Peek(processor) => RequestProcessor::observe_response(processor.as_ref(), observation),
            Self::Pop(processor) => RequestProcessor::observe_response(processor.as_ref(), observation),
            Self::PopLite(processor) => RequestProcessor::observe_response(processor.as_ref(), observation),
            Self::Ack(processor) => RequestProcessor::observe_response(processor.as_ref(), observation),
            Self::ChangeInvisible(processor) => {
                RequestProcessor::observe_response(processor.as_ref(), observation);
            }
            Self::Notification(processor) => {
                RequestProcessor::observe_response(processor.as_ref(), observation);
            }
            Self::PollingInfo(processor) => {
                RequestProcessor::observe_response(processor.as_ref(), observation);
            }
            Self::Reply(processor) => RequestProcessor::observe_response(processor.as_ref(), observation),
            Self::Recall(processor) => RequestProcessor::observe_response(processor.as_ref(), observation),
            Self::QueryMessage(processor) => {
                RequestProcessor::observe_response(processor.as_ref(), observation);
            }
            Self::ClientManage(processor) => {
                RequestProcessor::observe_response(processor.as_ref(), observation);
            }
            Self::ConsumerManage(processor) => {
                RequestProcessor::observe_response(processor.as_ref(), observation);
            }
            Self::QueryAssignment(processor) => {
                RequestProcessor::observe_response(processor.as_ref(), observation);
            }
            Self::LiteManager(processor) => {
                RequestProcessor::observe_response(processor.as_ref(), observation);
            }
            Self::LiteSubscriptionCtl(processor) => {
                RequestProcessor::observe_response(processor.as_ref(), observation);
            }
            Self::EndTransaction(processor) => {
                RequestProcessor::observe_response(processor.as_ref(), observation);
            }
            Self::Maintenance(processor) => {
                RequestProcessor::observe_response(processor.as_ref(), observation);
            }
            Self::AdminBroker(_) => {}
        }
    }
}

fn response_rejection(response: RemotingCommand, source: &'static str) -> RejectRequestDecision {
    match RemotingResponse::from_command(response) {
        Ok(response) => RejectRequestDecision::Reject(response),
        Err(error) => {
            warn!(%error, source, "Broker rejection command could not become an owned response");
            fallback_rejection(source)
        }
    }
}

fn fallback_rejection(source: &'static str) -> RejectRequestDecision {
    warn!(source, "Broker rejection is using the canonical fallback response");
    RejectRequestDecision::Reject(RemotingResponse::empty_response(ResponseCode::SystemBusy as i32))
}

/// Code-indexed Broker router over one statically selected processor type.
///
/// The generic form supports focused test processors; production uses
/// [`BrokerProcessorType`].
pub struct BrokerRequestProcessor<P> {
    command_factory: RemotingCommandFactory,
    process_table: Arc<HashMap<i32, P>>,
    default_request_processor: Option<Arc<P>>,
    maintenance_routes: Arc<HashSet<i32>>,
    broker_fast_failure: Option<BrokerFastFailure>,
    auth: BrokerAuthState,
    auth_sync: Option<Arc<crate::auth::replication::AuthSync>>,
}

#[derive(Clone, Default)]
enum BrokerAuthState {
    #[default]
    Unconfigured,
    DisabledByValidatedConfig,
    Runtime(Arc<AuthRuntime>),
}

impl<P> BrokerRequestProcessor<P>
where
    P: Clone,
{
    pub fn new() -> Self {
        Self::new_with_factory(application_remoting_command_factory())
    }

    pub fn new_with_factory(command_factory: RemotingCommandFactory) -> Self {
        Self {
            command_factory,
            process_table: Arc::new(HashMap::new()),
            default_request_processor: None,
            maintenance_routes: Arc::new(HashSet::new()),
            broker_fast_failure: None,
            auth: BrokerAuthState::Unconfigured,
            auth_sync: None,
        }
    }

    pub fn register_processor(&mut self, request_code: i32, processor: P) {
        Arc::make_mut(&mut self.process_table).insert(request_code, processor);
    }

    pub fn register_maintenance_processor(&mut self, request_code: i32, processor: P) {
        self.register_processor(request_code, processor);
        Arc::make_mut(&mut self.maintenance_routes).insert(request_code);
    }

    pub fn register_default_processor(&mut self, processor: P) {
        self.default_request_processor = Some(Arc::new(processor));
    }

    pub fn set_broker_fast_failure(&mut self, broker_fast_failure: BrokerFastFailure) {
        if broker_fast_failure.legacy_send_detach_requested() {
            warn!("sendRequestExecutorDetachedEnable is deprecated and ignored by structured fast-failure dispatch");
        }
        self.broker_fast_failure = Some(broker_fast_failure);
    }

    pub(crate) fn set_auth_sync(&mut self, sync: Arc<crate::auth::replication::AuthSync>) {
        self.auth_sync = Some(sync);
    }

    /// Installs the Broker ACL runtime used before any ordinary leaf dispatch.
    pub(crate) fn set_auth_runtime(&mut self, auth_runtime: Arc<AuthRuntime>) {
        self.auth = BrokerAuthState::Runtime(auth_runtime);
    }

    /// Explicitly records that both Broker authentication and authorization
    /// were disabled by validated composition configuration.
    pub(crate) fn set_auth_disabled_by_validated_config(&mut self) {
        self.auth = BrokerAuthState::DisabledByValidatedConfig;
    }

    /// Returns whether composition made an explicit fail-closed ACL decision.
    #[must_use]
    pub(crate) const fn is_auth_configured(&self) -> bool {
        !matches!(self.auth, BrokerAuthState::Unconfigured)
    }
}

impl<P> Default for BrokerRequestProcessor<P>
where
    P: Clone,
{
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
impl<MS: BrokerStorePort, TS> BrokerRequestProcessor<BrokerProcessorType<MS, TS>> {
    pub(crate) fn install_send_hook_for_test(
        &mut self,
        request_code: RequestCode,
        hook: Box<dyn crate::mqtrace::send_message_hook::SendMessageHook>,
    ) {
        let code = request_code.to_i32();
        let processor = match self.process_table.get(&code).expect("send/reply route") {
            BrokerProcessorType::Send(processor) => {
                BrokerProcessorType::Send(Arc::new(processor.with_hook_for_test(hook)))
            }
            BrokerProcessorType::Reply(processor) => {
                BrokerProcessorType::Reply(Arc::new(processor.with_hook_for_test(hook)))
            }
            _ => panic!("test hook requires a send/reply route"),
        };
        self.register_processor(code, processor);
    }

    pub(crate) fn dispatch_processor_variant_for_test(&self, request_code: RequestCode) -> Option<&'static str> {
        self.process_table
            .get(&request_code.to_i32())
            .or(self.default_request_processor.as_deref())
            .map(BrokerProcessorType::variant_name_for_test)
    }
}

impl<P> Clone for BrokerRequestProcessor<P> {
    fn clone(&self) -> Self {
        Self {
            command_factory: self.command_factory,
            process_table: Arc::clone(&self.process_table),
            default_request_processor: self.default_request_processor.clone(),
            maintenance_routes: Arc::clone(&self.maintenance_routes),
            broker_fast_failure: self.broker_fast_failure.clone(),
            auth: self.auth.clone(),
            auth_sync: self.auth_sync.clone(),
        }
    }
}

impl<P> RequestProcessor for BrokerRequestProcessor<P>
where
    P: RequestProcessor + Clone + Sync + 'static,
{
    async fn process(&mut self, request: &mut RemotingRequest) -> crate::broker_error::BrokerResult<ResponseAction> {
        let original = request.original_identity();
        let request_code = original.original_code();
        let opaque = original.original_opaque();
        let code = RequestCode::from(request_code);
        let denial = if code == RequestCode::AuthSyncMetadata {
            if let Some(sync) = &self.auth_sync {
                if let Some(body) = Box::pin(sync.serve(request)).await {
                    let response = self
                        .command_factory
                        .create_success_response_command()
                        .set_body(body)
                        .set_opaque(opaque);
                    return BrokerResponseParts::from_command(response)?.into_response_action();
                }
            }
            Some("Broker auth synchronization denied")
        } else if code != RequestCode::NotifyBrokerRoleChanged
            && self.auth_sync.as_ref().is_some_and(|sync| !sync.ready())
        {
            Some("Broker authentication metadata not ready")
        } else if is_privileged_maintenance_request(code) && !self.maintenance_routes.contains(&request_code) {
            Some("Broker maintenance API is disabled or unavailable")
        } else {
            None
        };
        if let Some(reason) = denial {
            let error = crate::broker_error::authentication_failed(reason);
            let context = error.context();
            let view = PublicErrorView::try_new(error.descriptor(), context)
                .unwrap_or_else(|_| PublicErrorView::descriptor_only(error.descriptor()));
            let response = error_response(
                view,
                RemotingErrorTarget::Reply {
                    factory: &self.command_factory,
                    opaque,
                },
            );
            return BrokerResponseParts::from_command(response)?.into_response_action();
        }

        if !is_privileged_maintenance_request(RequestCode::from(request_code)) {
            match &self.auth {
                BrokerAuthState::Unconfigured => {
                    let error = crate::broker_error::authentication_failed("Broker authentication is not configured");
                    let context = error.context();
                    let view = PublicErrorView::try_new(error.descriptor(), context)
                        .unwrap_or_else(|_| PublicErrorView::descriptor_only(error.descriptor()));
                    let response = error_response(
                        view,
                        RemotingErrorTarget::Reply {
                            factory: &self.command_factory,
                            opaque,
                        },
                    );
                    return BrokerResponseParts::from_command(response)?.into_response_action();
                }
                BrokerAuthState::DisabledByValidatedConfig => {}
                BrokerAuthState::Runtime(auth_runtime) => {
                    let auth_context = match RemotingAuthContext::from_request(request) {
                        Ok(auth_context) => auth_context,
                        Err(error) => {
                            let error = crate::broker_error::auth_service_error(error);
                            let view = PublicErrorView::try_new(error.descriptor(), error.context())
                                .unwrap_or_else(|_| PublicErrorView::descriptor_only(error.descriptor()));
                            let response = error_response(
                                view,
                                RemotingErrorTarget::Reply {
                                    factory: &self.command_factory,
                                    opaque,
                                },
                            );
                            return BrokerResponseParts::from_command(response)?.into_response_action();
                        }
                    };
                    if let Err(error) = auth_runtime
                        .check_remoting_for_code(&auth_context, request.command(), request_code)
                        .await
                    {
                        let error = crate::broker_error::auth_service_error(error);
                        let view = PublicErrorView::try_new(error.descriptor(), error.context())
                            .unwrap_or_else(|_| PublicErrorView::descriptor_only(error.descriptor()));
                        let response = error_response(
                            view,
                            RemotingErrorTarget::Reply {
                                factory: &self.command_factory,
                                opaque,
                            },
                        );
                        return BrokerResponseParts::from_command(response)?.into_response_action();
                    }
                    if let Some(sync) = &self.auth_sync {
                        if let Some(code) = Box::pin(sync.forward_if_follower(request, &auth_context, code)).await {
                            let response = self
                                .command_factory
                                .create_success_response_command()
                                .set_code(code)
                                .set_opaque(opaque);
                            return BrokerResponseParts::from_command(response)?.into_response_action();
                        }
                    }
                }
            }
        }

        let (processor, default_processor) = match self.process_table.get(&request_code).cloned() {
            Some(processor) => (processor, false),
            None => match self.default_request_processor.as_ref() {
                Some(processor) => (processor.as_ref().clone(), true),
                None => {
                    let response = error_response(
                        PublicErrorView::descriptor_only(&PROTOCOL_REQUEST_UNSUPPORTED),
                        RemotingErrorTarget::Reply {
                            factory: &self.command_factory,
                            opaque,
                        },
                    );
                    return BrokerResponseParts::from_command(response)?.into_response_action();
                }
            },
        };

        // `BrokerProcessorType` boxes its handler futures, which keeps this future small inside
        // the transport dispatch future.
        let result = self
            .process_with_optional_fast_failure(
                fast_failure_queue_kind(request_code, default_processor),
                processor,
                request,
            )
            .await;
        map_request_header_error(&self.command_factory, result, opaque)
    }

    fn reject_request(&self, code: i32) -> RejectRequestDecision {
        match self.process_table.get(&code) {
            Some(processor) => processor.reject_request(code),
            None => match self.default_request_processor.as_ref() {
                Some(processor) => processor.reject_request(code),
                None => {
                    let response = error_response(
                        PublicErrorView::descriptor_only(&PROTOCOL_REQUEST_UNSUPPORTED),
                        RemotingErrorTarget::Fresh(&self.command_factory),
                    );
                    response_rejection(response, "unsupported request code")
                }
            },
        }
    }

    fn request_ordering(&self, ingress: IngressRequestView<'_>) -> RequestOrdering {
        request_ordering::broker_request_ordering(ingress)
    }

    fn observe_response(&self, observation: ResponseObservation) {
        let original_code = observation.metadata().original_code();
        if let Some(processor) = self.process_table.get(&original_code) {
            processor.observe_response(observation);
        } else if let Some(processor) = self.default_request_processor.as_ref() {
            processor.observe_response(observation);
        }
    }
}

impl<P> BrokerRequestProcessor<P>
where
    P: RequestProcessor + Clone + Sync + 'static,
{
    async fn process_with_optional_fast_failure(
        &self,
        queue_kind: Option<crate::latency::broker_fast_failure::FastFailureQueueKind>,
        mut processor: P,
        request: &mut RemotingRequest,
    ) -> crate::broker_error::BrokerResult<ResponseAction> {
        let Some(queue_kind) = queue_kind else {
            return processor.process(request).await;
        };
        let is_send = queue_kind == crate::latency::broker_fast_failure::FastFailureQueueKind::Send;
        let Some(broker_fast_failure) = self
            .broker_fast_failure
            .as_ref()
            .filter(|broker_fast_failure| broker_fast_failure.is_enabled())
        else {
            return if is_send {
                process_send(&mut processor, request, None).await
            } else {
                processor.process(request).await
            };
        };

        let opaque = request.original_identity().original_opaque();
        let metadata = fast_failure_dispatch::FastFailureRequestMetadata::from_command(request.command());
        let admission = match fast_failure_dispatch::try_admit(broker_fast_failure, queue_kind, metadata) {
            Ok(admission) => admission,
            Err(rejection) => {
                return rejection
                    .into_remoting_response()
                    .map(ResponseAction::Reply)
                    .map_err(|error| crate::broker_error::internal("broker-fast-failure", error));
            }
        };
        let mut run = match admission
            .await_run(fast_failure_dispatch::FastFailureControl::from(request.control()))
            .await
        {
            Ok(run) => run,
            Err(fast_failure_dispatch::FastFailureAwaitError::Rejected(rejection)) => {
                return rejection
                    .into_remoting_response()
                    .map(ResponseAction::Reply)
                    .map_err(|error| crate::broker_error::internal("broker-fast-failure", error));
            }
            Err(fast_failure_dispatch::FastFailureAwaitError::LifecycleStopped) => {
                return Err(crate::broker_error::invariant_violated(
                    "fast-failure request lifecycle stopped before Broker dispatch",
                ));
            }
        };
        let result = if is_send {
            process_send(&mut processor, request, run.take_permit()).await
        } else {
            processor.process(request).await
        };
        run.finish();
        match result {
            Ok(outcome) => Ok(outcome),
            Err(error) => {
                let context = error.context();
                let view = PublicErrorView::try_new(error.descriptor(), context)
                    .unwrap_or_else(|_| PublicErrorView::descriptor_only(error.descriptor()));
                let response = error_response(
                    view,
                    RemotingErrorTarget::Reply {
                        factory: &self.command_factory,
                        opaque,
                    },
                );
                BrokerResponseParts::from_command(response)?.into_response_action()
            }
        }
    }
}

/// Runs a send so that what it needs only for its append is released once the message is in the
/// CommitLog, before it waits for the flush or replicas.
///
/// - The fast-failure permit stands for one of Java's send threads, which `asyncPutMessage` frees
///   after the append.
/// - The transport ordering slot keeps sends to the same queue appending in order; the next one
///   may append while this one waits for durability.
///
/// When the send appends nothing, both are released when the processor returns.
fn process_send<'a, P: RequestProcessor>(
    processor: &'a mut P,
    request: &'a mut RemotingRequest,
    permit: Option<tokio::sync::OwnedSemaphorePermit>,
) -> impl std::future::Future<Output = crate::broker_error::BrokerResult<ResponseAction>> + Send + 'a {
    rocketmq_store::hold_until_appended((permit, SendOrderingRelease), processor.process(request))
}

/// Ends the current send's transport ordering slot when dropped.
struct SendOrderingRelease;

impl Drop for SendOrderingRelease {
    fn drop(&mut self) {
        rocketmq_transport::api::release_request_ordering();
    }
}

fn map_request_header_error(
    command_factory: &RemotingCommandFactory,
    result: crate::broker_error::BrokerResult<ResponseAction>,
    opaque: i32,
) -> crate::broker_error::BrokerResult<ResponseAction> {
    match result {
        Err(error) if error.descriptor() == &rocketmq_error::PROTOCOL_HEADER_INVALID => {
            let context = error.context();
            let view = PublicErrorView::try_new(error.descriptor(), context)
                .unwrap_or_else(|_| PublicErrorView::descriptor_only(error.descriptor()));
            let response = error_response(
                view,
                RemotingErrorTarget::Reply {
                    factory: command_factory,
                    opaque,
                },
            );
            BrokerResponseParts::from_command(response)?.into_response_action()
        }
        result => result,
    }
}

#[cfg(test)]
#[path = "../../tests/unit/processor/dispatcher.rs"]
mod tests;
