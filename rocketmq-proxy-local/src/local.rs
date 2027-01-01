//  Copyright 2023 The RocketMQ Rust Authors
//
//  Licensed under the Apache License, Version 2.0 (the "License");
//  you may not use this file except in compliance with the License.
//  You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
//  Unless required by applicable law or agreed to in writing, software
//  distributed under the License is distributed on an "AS IS" BASIS,
//  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//  See the License for the specific language governing permissions and
//  limitations under the License.

use std::collections::HashMap;
use std::fmt;
use std::net::SocketAddr;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;
use std::time::Instant;

use cheetah_string::CheetahString;
use rocketmq_broker::proxy_facade::BrokerConfig;
use rocketmq_broker::EmbeddedBroker;
use rocketmq_model::common::attribute::topic_message_type::TopicMessageType;
use rocketmq_model::common::boundary_type::BoundaryType;
use rocketmq_model::common::constant::consume_init_mode::ConsumeInitMode;
use rocketmq_model::common::filter::expression_type::ExpressionType;
use rocketmq_model::common::message::message_batch::MessageBatch;
use rocketmq_model::common::message::message_queue::MessageQueue;
use rocketmq_model::common::message::message_queue_assignment::MessageQueueAssignment;
use rocketmq_model::common::message::MessageConst;
use rocketmq_model::common::mix_all;
use rocketmq_model::common::sys_flag::message_sys_flag::MessageSysFlag;
use rocketmq_model::common::sys_flag::pull_sys_flag::PullSysFlag;
use rocketmq_model::common::topic::TopicValidator;
use rocketmq_model::message::StoredMessage;
use rocketmq_model::result::SendResult;
use rocketmq_model::result::SendStatus;
use rocketmq_model::utils::string_utils::cheetah_from_integer;
use rocketmq_observability::TelemetryHandle;
use rocketmq_protocol::code::request_code::RequestCode;
use rocketmq_protocol::code::response_code::ResponseCode;
use rocketmq_protocol::common::message::message_decoder as MessageDecoder;
use rocketmq_protocol::protocol::body::batch_ack_builder::build_batch_ack_requests;
use rocketmq_protocol::protocol::body::batch_ack_builder::BatchAckInput;
use rocketmq_protocol::protocol::body::lite_subscription_ctl_request_body::LiteSubscriptionCtlRequestBody;
use rocketmq_protocol::protocol::body::query_assignment_request_body::QueryAssignmentRequestBody;
use rocketmq_protocol::protocol::body::query_assignment_response_body::QueryAssignmentResponseBody;
use rocketmq_protocol::protocol::command_custom_header::FromMap;
use rocketmq_protocol::protocol::header::ack_message_request_header::AckMessageRequestHeader;
use rocketmq_protocol::protocol::header::change_invisible_time_request_header::ChangeInvisibleTimeRequestHeader;
use rocketmq_protocol::protocol::header::change_invisible_time_response_header::ChangeInvisibleTimeResponseHeader;
use rocketmq_protocol::protocol::header::consumer_send_msg_back_request_header::ConsumerSendMsgBackRequestHeader;
use rocketmq_protocol::protocol::header::empty_header::EmptyHeader;
use rocketmq_protocol::protocol::header::end_transaction_request_header::EndTransactionRequestHeader;
use rocketmq_protocol::protocol::header::extra_info_util::ExtraInfoUtil;
use rocketmq_protocol::protocol::header::get_max_offset_request_header::GetMaxOffsetRequestHeader;
use rocketmq_protocol::protocol::header::get_max_offset_response_header::GetMaxOffsetResponseHeader;
use rocketmq_protocol::protocol::header::get_min_offset_request_header::GetMinOffsetRequestHeader;
use rocketmq_protocol::protocol::header::get_min_offset_response_header::GetMinOffsetResponseHeader;
use rocketmq_protocol::protocol::header::message_operation_header::send_message_request_header::SendMessageRequestHeader;
use rocketmq_protocol::protocol::header::message_operation_header::send_message_response_header::SendMessageResponseHeader;
use rocketmq_protocol::protocol::header::namesrv::topic_operation_header::TopicRequestHeader as OperationTopicRequestHeader;
use rocketmq_protocol::protocol::header::pop_message_request_header::PopMessageRequestHeader;
use rocketmq_protocol::protocol::header::pop_message_response_header::PopMessageResponseHeader;
use rocketmq_protocol::protocol::header::pull_message_request_header::PullMessageRequestHeader;
use rocketmq_protocol::protocol::header::pull_message_response_header::PullMessageResponseHeader;
use rocketmq_protocol::protocol::header::query_consumer_offset_request_header::QueryConsumerOffsetRequestHeader;
use rocketmq_protocol::protocol::header::query_consumer_offset_response_header::QueryConsumerOffsetResponseHeader;
use rocketmq_protocol::protocol::header::recall_message_request_header::RecallMessageRequestHeader;
use rocketmq_protocol::protocol::header::recall_message_response_header::RecallMessageResponseHeader;
use rocketmq_protocol::protocol::header::search_offset_request_header::SearchOffsetRequestHeader;
use rocketmq_protocol::protocol::header::search_offset_response_header::SearchOffsetResponseHeader;
use rocketmq_protocol::protocol::header::update_consumer_offset_header::UpdateConsumerOffsetRequestHeader;
use rocketmq_protocol::protocol::heartbeat::message_model::MessageModel;
use rocketmq_protocol::protocol::remoting_command::RemotingCommand;
use rocketmq_protocol::protocol::route::topic_route_data::TopicRouteData;
use rocketmq_protocol::protocol::subscription::subscription_group_config::SubscriptionGroupConfig;
use rocketmq_protocol::protocol::RemotingSerializable;
use rocketmq_proxy_core::error::canonical;
use rocketmq_proxy_core::status::ProxyStatusMapper;
use rocketmq_proxy_core::AckMessageRequest;
use rocketmq_proxy_core::AckMessageResultEntry;
use rocketmq_proxy_core::AssignmentService;
use rocketmq_proxy_core::ChangeInvisibleDurationPlan;
use rocketmq_proxy_core::ChangeInvisibleDurationRequest;
use rocketmq_proxy_core::ConsumerService;
use rocketmq_proxy_core::EndTransactionPlan;
use rocketmq_proxy_core::EndTransactionRequest;
use rocketmq_proxy_core::ForwardMessageToDeadLetterQueuePlan;
use rocketmq_proxy_core::ForwardMessageToDeadLetterQueueRequest;
use rocketmq_proxy_core::GetOffsetPlan;
use rocketmq_proxy_core::GetOffsetRequest;
use rocketmq_proxy_core::LiteSubscriptionSyncRequest;
use rocketmq_proxy_core::MessageService;
use rocketmq_proxy_core::MetadataService;
use rocketmq_proxy_core::ProxyContext;
use rocketmq_proxy_core::ProxyError;
use rocketmq_proxy_core::ProxyMessage;
use rocketmq_proxy_core::ProxyRemotingRequestHandler;
use rocketmq_proxy_core::ProxyResult;
use rocketmq_proxy_core::ProxyServiceFuture;
use rocketmq_proxy_core::ProxyTopicMessageType;
use rocketmq_proxy_core::PullMessagePlan;
use rocketmq_proxy_core::PullMessageRequest;
use rocketmq_proxy_core::QueryOffsetPlan;
use rocketmq_proxy_core::QueryOffsetPolicy;
use rocketmq_proxy_core::QueryOffsetRequest;
use rocketmq_proxy_core::RecallMessagePlan;
use rocketmq_proxy_core::RecallMessageRequest;
use rocketmq_proxy_core::ReceiveMessagePlan;
use rocketmq_proxy_core::ReceiveMessageRequest;
use rocketmq_proxy_core::ReceivedMessage;
use rocketmq_proxy_core::ResolvedEndpoint;
use rocketmq_proxy_core::ResourceIdentity;
use rocketmq_proxy_core::RouteService;
use rocketmq_proxy_core::SendMessageEntry;
use rocketmq_proxy_core::SendMessageRequest;
use rocketmq_proxy_core::SendMessageResultEntry;
use rocketmq_proxy_core::SubscriptionGroupMetadata;
use rocketmq_proxy_core::TransactionResolution;
use rocketmq_proxy_core::TransactionService;
use rocketmq_proxy_core::TransactionSource;
use rocketmq_proxy_core::UpdateOffsetPlan;
use rocketmq_proxy_core::UpdateOffsetRequest;
use rocketmq_runtime::common::time_utils::current_millis;
use rocketmq_runtime::ChildServiceContext;
use rocketmq_runtime::ShutdownDeadline;
use rocketmq_runtime::TaskGroup;
use rocketmq_runtime::TaskId;
use rocketmq_runtime::{
    BudgetCapacity, BudgetClass, BudgetLimit, FullPolicy, ResourceBudget, ResourceBudgetTree, ResourcePermit,
};
use rocketmq_transport::api::EmbeddedDispatchResult;
use rocketmq_transport::api::EmbeddedResponse;
use rocketmq_transport::api::EmbeddedResponseBody;
use rocketmq_transport::api::RemotingDeserializable;
use rocketmq_transport::api::RpcRequestHeader;
use rocketmq_transport::api::TopicRequestHeader;
use tokio::sync::mpsc;
use tokio::sync::mpsc::error::TrySendError;
use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;

use crate::command_control::RequestControl;
use crate::config::LocalConfig;
use crate::execution::run_local_execution;
use crate::execution::LocalCommandHandler;
use crate::execution::LocalExecutionClass;
use crate::execution::LocalExecutionPolicy;
use crate::message::message_from_core;
use crate::service::LocalServiceManager;
use rocketmq_proxy_core::ProxyMessageExt;

const LOCAL_LONG_POLL_TIMEOUT_MARGIN: Duration = Duration::from_millis(500);
const LOCAL_REMOTING_RESPONSE_TIMEOUT: Duration = Duration::from_secs(3);
/// A negative delay level makes the Broker move a sent-back message to the dead-letter queue,
/// whatever its reconsume count.
const DEAD_LETTER_DELAY_LEVEL: i32 = -1;

#[derive(Clone)]
pub struct LocalBrokerCommandGateway {
    sender: mpsc::Sender<QueuedLocalBrokerCommand>,
    budgets: LocalCommandBudgets,
    rejected: Arc<AtomicU64>,
    broker_name: String,
    context_deadline: Option<Instant>,
    /// Client address the Proxy observed at network ingress for the request
    /// this gateway clone serves; see [`Self::with_context`].
    client_addr: Option<SocketAddr>,
    cancellation: CancellationToken,
    worker_shutdown: Option<Arc<LocalBrokerWorkerShutdown>>,
}

/// What the commands that wait or run may hold.
///
/// Long polls have a budget of their own: every idle consumer keeps one receive waiting, and
/// those must not use up the queue of the sends and acknowledgements.
#[derive(Clone)]
struct LocalCommandBudgets {
    commands: ResourceBudget,
    long_polls: ResourceBudget,
}

impl LocalCommandBudgets {
    fn from_config(config: &LocalConfig) -> ProxyResult<Self> {
        let limit = BudgetLimit::new(
            config.command_queue_capacity,
            config.command_queue_max_bytes,
            FullPolicy::Reject,
        );
        let reserve = BudgetCapacity::new(config.control_reserve, local_control_reserve_bytes(config)?);
        Ok(Self {
            commands: local_budget("proxy-local-commands", limit.with_control_reserve(reserve))?,
            long_polls: local_budget("proxy-local-long-polls", limit)?,
        })
    }

    fn try_acquire(&self, bytes: usize, class: LocalExecutionClass) -> Option<ResourcePermit> {
        match class {
            LocalExecutionClass::Control => self.commands.try_acquire(bytes, BudgetClass::Control),
            LocalExecutionClass::ShortData => self.commands.try_acquire(bytes, BudgetClass::Data),
            LocalExecutionClass::LongPoll => self.long_polls.try_acquire(bytes, BudgetClass::Data),
        }
        .ok()
    }
}

fn local_budget(name: &'static str, limit: BudgetLimit) -> ProxyResult<ResourceBudget> {
    ResourceBudgetTree::new(name, limit)
        .map(|tree| tree.root())
        .map_err(|error| canonical::configuration_invalid_with_source("proxy.local.command_budget", error).into())
}

struct LocalBrokerWorkerShutdown {
    task_group: TaskGroup,
    task_id: TaskId,
}

pub(crate) struct QueuedLocalBrokerCommand {
    pub(crate) command: LocalBrokerCommand,
    pub(crate) enqueued_at: Instant,
    pub(crate) control: RequestControl,
    pub(crate) _permit: ResourcePermit,
}

pub(crate) enum LocalBrokerCommand {
    ReadinessCheck {
        reply: oneshot::Sender<ProxyResult<()>>,
    },
    QueryRoute {
        topic: ResourceIdentity,
        reply: oneshot::Sender<ProxyResult<TopicRouteData>>,
    },
    QueryTopicMessageType {
        topic: ResourceIdentity,
        reply: oneshot::Sender<ProxyResult<ProxyTopicMessageType>>,
    },
    QuerySubscriptionGroup {
        group: ResourceIdentity,
        reply: oneshot::Sender<ProxyResult<Option<SubscriptionGroupMetadata>>>,
    },
    QueryAssignment {
        topic: ResourceIdentity,
        group: ResourceIdentity,
        client_id: String,
        strategy_name: String,
        reply: oneshot::Sender<ProxyResult<Option<Vec<MessageQueueAssignment>>>>,
    },
    SendMessage {
        request: SendMessageRequest,
        client_id: Option<String>,
        request_id: String,
        client_addr: Option<SocketAddr>,
        reply: oneshot::Sender<ProxyResult<Vec<SendMessageResultEntry>>>,
    },
    RecallMessage {
        request: RecallMessageRequest,
        client_id: Option<String>,
        request_id: String,
        client_addr: Option<SocketAddr>,
        reply: oneshot::Sender<ProxyResult<RecallMessagePlan>>,
    },
    EndTransaction {
        request: EndTransactionRequest,
        client_id: Option<String>,
        request_id: String,
        reply: oneshot::Sender<ProxyResult<EndTransactionPlan>>,
    },
    ProcessRemoting {
        request: RemotingCommand,
        timeout: Duration,
        client_addr: Option<SocketAddr>,
        reply: oneshot::Sender<ProxyResult<EmbeddedDispatchResult>>,
    },
}

impl QueuedLocalBrokerCommand {
    pub(crate) fn is_expired(&self, now: Instant, max_queue_age: Duration) -> bool {
        now.saturating_duration_since(self.enqueued_at) >= max_queue_age
    }

    pub(crate) fn deadline_expired(&self, now: Instant) -> bool {
        self.control.deadline_at.is_some_and(|deadline| now >= deadline)
    }

    pub(crate) fn apply_remaining_deadline(&mut self, now: Instant) {
        let Some(deadline_at) = self.control.deadline_at else {
            return;
        };
        if let LocalBrokerCommand::ProcessRemoting { timeout, .. } = &mut self.command {
            *timeout = deadline_at.saturating_duration_since(now);
        }
    }
}

impl LocalBrokerCommand {
    fn timeout(&self) -> Option<Duration> {
        match self {
            Self::ProcessRemoting { timeout, .. } => Some(*timeout),
            Self::SendMessage { request, .. } => request.timeout,
            _ => None,
        }
    }

    fn estimated_bytes(&self) -> usize {
        let base = std::mem::size_of::<Self>();
        match self {
            Self::ReadinessCheck { .. } => base,
            Self::QueryRoute { topic, .. } | Self::QueryTopicMessageType { topic, .. } => base
                .saturating_add(topic.namespace().len())
                .saturating_add(topic.name().len()),
            Self::QuerySubscriptionGroup { group, .. } => base
                .saturating_add(group.namespace().len())
                .saturating_add(group.name().len()),
            Self::QueryAssignment {
                topic,
                group,
                client_id,
                strategy_name,
                ..
            } => base
                .saturating_add(topic.namespace().len())
                .saturating_add(topic.name().len())
                .saturating_add(group.namespace().len())
                .saturating_add(group.name().len())
                .saturating_add(client_id.len())
                .saturating_add(strategy_name.len()),
            Self::SendMessage {
                request,
                client_id,
                request_id,
                ..
            } => request.messages.iter().fold(
                base.saturating_add(request_id.len())
                    .saturating_add(client_id.as_ref().map_or(0, String::len)),
                |bytes, entry| {
                    let message = &entry.message;
                    bytes
                        .saturating_add(entry.topic.namespace().len())
                        .saturating_add(entry.topic.name().len())
                        .saturating_add(entry.client_message_id.len())
                        .saturating_add(message.retained_bytes())
                },
            ),
            Self::RecallMessage {
                request,
                client_id,
                request_id,
                ..
            } => base
                .saturating_add(request.topic.namespace().len())
                .saturating_add(request.topic.name().len())
                .saturating_add(request.recall_handle.len())
                .saturating_add(client_id.as_ref().map_or(0, String::len))
                .saturating_add(request_id.len()),
            Self::EndTransaction {
                request,
                client_id,
                request_id,
                ..
            } => base
                .saturating_add(request.topic.namespace().len())
                .saturating_add(request.topic.name().len())
                .saturating_add(request.message_id.len())
                .saturating_add(request.transaction_id.len())
                .saturating_add(request.trace_context.as_ref().map_or(0, String::len))
                .saturating_add(request.producer_group.as_ref().map_or(0, String::len))
                .saturating_add(request.commit_log_message_id.as_ref().map_or(0, String::len))
                .saturating_add(client_id.as_ref().map_or(0, String::len))
                .saturating_add(request_id.len()),
            Self::ProcessRemoting { request, .. } => base.saturating_add(request.body().map_or(0, bytes::Bytes::len)),
        }
        .max(1)
    }

    pub(crate) fn reject_overload(self) {
        self.reject_with(local_queue_overloaded());
    }

    pub(crate) fn reject_unavailable(self) {
        self.reject_with_transport("local broker command execution is unavailable".to_owned());
    }

    pub(crate) fn reject_with_transport(self, message: String) {
        self.reject_with(ProxyError::Transport { message });
    }

    pub(crate) fn reject_with_transport_source(self, source: impl std::error::Error + Send + Sync + 'static) {
        self.reject_with(ProxyError::from(canonical::transport_unavailable_with_source(source)));
    }

    pub(crate) fn reject_timeout(self, timeout: Duration) {
        self.reject_with(
            canonical::timed_out(
                "local broker command queue",
                timeout.as_millis().min(u128::from(u64::MAX)) as u64,
            )
            .into(),
        );
    }

    fn reject_with(self, error: ProxyError) {
        match self {
            Self::ReadinessCheck { reply } => {
                let _ = reply.send(Err(error));
            }
            Self::QueryRoute { reply, .. } => {
                let _ = reply.send(Err(error));
            }
            Self::QueryTopicMessageType { reply, .. } => {
                let _ = reply.send(Err(error));
            }
            Self::QuerySubscriptionGroup { reply, .. } => {
                let _ = reply.send(Err(error));
            }
            Self::QueryAssignment { reply, .. } => {
                let _ = reply.send(Err(error));
            }
            Self::SendMessage { reply, .. } => {
                let _ = reply.send(Err(error));
            }
            Self::RecallMessage { reply, .. } => {
                let _ = reply.send(Err(error));
            }
            Self::EndTransaction { reply, .. } => {
                let _ = reply.send(Err(error));
            }
            Self::ProcessRemoting { reply, .. } => {
                let _ = reply.send(Err(error));
            }
        }
    }
}

fn local_queue_overloaded() -> ProxyError {
    ProxyError::too_many_requests("local broker command queue")
}

fn validate_local_queue_config(config: &LocalConfig) -> ProxyResult<()> {
    if config.command_queue_capacity <= config.control_reserve {
        return Err(ProxyError::Transport {
            message: "local command queue capacity must exceed control_reserve".to_owned(),
        });
    }
    if config.command_queue_max_bytes == 0 || config.command_queue_max_bytes > u32::MAX as usize {
        return Err(ProxyError::Transport {
            message: "local command queue byte budget must be in 1..=u32::MAX".to_owned(),
        });
    }
    local_control_reserve_bytes(config)?;
    if config.command_queue_max_age().is_zero() {
        return Err(ProxyError::Transport {
            message: "local command queue maximum age must be greater than zero".to_owned(),
        });
    }
    if config.control_reserve == 0 || config.io_max_inflight <= config.control_reserve {
        return Err(ProxyError::Transport {
            message: "local io_max_inflight must be greater than a nonzero control_reserve".to_owned(),
        });
    }
    if config.long_poll_max_inflight == 0 {
        return Err(ProxyError::Transport {
            message: "local long_poll_max_inflight must be greater than zero".to_owned(),
        });
    }
    if config.execution_lane_idle_timeout().is_zero() {
        return Err(ProxyError::Transport {
            message: "local execution lane idle timeout must be greater than zero".to_owned(),
        });
    }
    Ok(())
}

fn local_control_reserve_bytes(config: &LocalConfig) -> ProxyResult<usize> {
    let reserved = config
        .command_queue_max_bytes
        .checked_mul(config.control_reserve)
        .and_then(|bytes| bytes.checked_div(config.command_queue_capacity))
        .map(|bytes| bytes.max(size_of::<LocalBrokerCommand>()))
        .filter(|bytes| *bytes < config.command_queue_max_bytes)
        .ok_or_else(|| ProxyError::Transport {
            message: "local command byte budget must leave room beyond the control reserve".to_owned(),
        })?;
    Ok(reserved)
}

impl LocalBrokerCommandGateway {
    /// Stops the embedded Broker while its Store and metadata I/O scopes are
    /// still open, then waits for the worker to release them.
    ///
    /// # Errors
    ///
    /// Returns an unavailable error if the worker does not finish by `deadline`.
    pub async fn shutdown_until(&self, deadline: ShutdownDeadline) -> ProxyResult<()> {
        self.cancellation.cancel();
        if let Some(worker) = &self.worker_shutdown {
            if !worker.task_group.wait_task(worker.task_id, deadline.remaining()).await {
                return Err(ProxyError::Transport {
                    message: "embedded Broker shutdown exceeded the shared deadline".to_owned(),
                });
            }
        }
        Ok(())
    }

    pub async fn readiness_check(&self) -> ProxyResult<()> {
        self.execute(|reply| LocalBrokerCommand::ReadinessCheck { reply }).await
    }
    pub fn new(
        config: LocalConfig,
        service_context: &ChildServiceContext,
        telemetry_handle: TelemetryHandle,
    ) -> ProxyResult<Self> {
        validate_local_queue_config(&config)?;
        let broker_config = build_broker_config(&config);
        let budgets = LocalCommandBudgets::from_config(&config)?;
        // The two budgets limit the queue; the channel has room for all that they admit.
        let (sender, receiver) = mpsc::channel(config.command_queue_capacity.saturating_mul(2));
        let rejected = Arc::new(AtomicU64::new(0));
        let capacity_items = config.command_queue_capacity.saturating_mul(2);
        let capacity_bytes = config.command_queue_max_bytes.saturating_mul(2);
        let metric_budgets = budgets.clone();
        let metric_rejected = Arc::clone(&rejected);
        rocketmq_observability::metrics::resource::ResourceStabilityMetrics::from_handle(
            &telemetry_handle,
            rocketmq_observability::PROXY_METER_SCOPE,
        )
        .register_queue("proxy-local", "commands", "aggregate", move || {
            let commands = metric_budgets.commands.snapshot();
            let long_polls = metric_budgets.long_polls.snapshot();
            rocketmq_observability::metrics::resource::ResourceQueueSnapshot {
                items: commands.current_count.saturating_add(long_polls.current_count) as u64,
                bytes: commands.current_bytes.saturating_add(long_polls.current_bytes) as u64,
                capacity_items: capacity_items as u64,
                capacity_bytes: capacity_bytes as u64,
                active: 0,
                rejected_total: metric_rejected.load(Ordering::Relaxed),
                ..rocketmq_observability::metrics::resource::ResourceQueueSnapshot::default()
            }
        });
        let max_queue_age = config.command_queue_max_age();
        let broker_name = config.broker_name.clone();
        let worker_context = service_context.component("command-worker");
        let broker_context = worker_context.component("embedded-broker-store");
        let facade = EmbeddedBroker::try_new_from_broker_config(broker_config, broker_context, telemetry_handle)
            .map_err(|error| {
                ProxyError::from(canonical::configuration_invalid_with_source(
                    "proxy.local.embeddedBroker",
                    error,
                ))
            })?;
        let shutdown_context = service_context.clone();
        // This child token lets the Proxy stop the worker before closing the
        // parent task group and its Store and metadata I/O descendants.
        let cancellation = worker_context.task_group().cancellation_token().child_token();
        let shutdown_cancellation = cancellation.clone();
        let lane_context = worker_context.component("command-lanes");
        let task_id = worker_context
            .spawn_service("proxy.local.worker", async move {
                run_local_broker_worker(
                    config,
                    facade,
                    receiver,
                    cancellation,
                    shutdown_context,
                    lane_context,
                    max_queue_age,
                )
                .await;
            })
            .map_err(|error| ProxyError::from(canonical::transport_unavailable_with_source(error)))?;
        Ok(Self {
            sender,
            budgets,
            rejected,
            broker_name,
            context_deadline: None,
            client_addr: None,
            cancellation: shutdown_cancellation,
            worker_shutdown: Some(Arc::new(LocalBrokerWorkerShutdown {
                task_group: worker_context.task_group().clone(),
                task_id,
            })),
        })
    }

    /// Returns a gateway clone scoped to one Proxy request.
    ///
    /// The clone carries the request deadline and the client address that the
    /// Proxy ingress observed. The embedded Broker records that address as
    /// the trusted born host of messages the request writes, as Java local mode
    /// does through the channel it builds from the Proxy context.
    fn with_context(&self, context: &ProxyContext) -> Self {
        let mut client = self.clone();
        client.context_deadline = context.deadline_at();
        client.client_addr = context.remote_socket_addr();
        client
    }

    pub fn broker_name(&self) -> &str {
        self.broker_name.as_str()
    }

    pub fn transaction_producer_group(&self, context: &ProxyContext) -> String {
        build_local_proxy_producer_group(context.client_id(), context.request_id())
    }

    pub async fn query_route(&self, topic: ResourceIdentity) -> ProxyResult<TopicRouteData> {
        self.execute(|reply| LocalBrokerCommand::QueryRoute { topic, reply })
            .await
    }

    pub async fn query_topic_message_type(&self, topic: ResourceIdentity) -> ProxyResult<ProxyTopicMessageType> {
        self.execute(|reply| LocalBrokerCommand::QueryTopicMessageType { topic, reply })
            .await
    }

    pub async fn query_subscription_group(
        &self,
        _topic: ResourceIdentity,
        group: ResourceIdentity,
    ) -> ProxyResult<Option<SubscriptionGroupMetadata>> {
        self.execute(|reply| LocalBrokerCommand::QuerySubscriptionGroup { group, reply })
            .await
    }

    pub async fn query_assignment(
        &self,
        topic: ResourceIdentity,
        group: ResourceIdentity,
        client_id: String,
        strategy_name: String,
    ) -> ProxyResult<Option<Vec<MessageQueueAssignment>>> {
        self.execute(|reply| LocalBrokerCommand::QueryAssignment {
            topic,
            group,
            client_id,
            strategy_name,
            reply,
        })
        .await
    }

    /// Processes one local remoting command through the Broker dispatcher.
    ///
    /// # Errors
    ///
    /// Returns an error when the local Broker worker is unavailable, rejects
    /// the command, or does not complete within the default timeout.
    pub async fn process_remoting(&self, request: RemotingCommand) -> ProxyResult<EmbeddedDispatchResult> {
        self.process_remoting_with_timeout(request, LOCAL_REMOTING_RESPONSE_TIMEOUT)
            .await
    }

    /// Processes one local remoting command through the Broker dispatcher
    /// with an explicit terminal-response timeout.
    ///
    /// # Errors
    ///
    /// Returns an error when the local Broker worker is unavailable, rejects
    /// the command, or does not complete within `timeout`.
    pub async fn process_remoting_with_timeout(
        &self,
        mut request: RemotingCommand,
        timeout: Duration,
    ) -> ProxyResult<EmbeddedDispatchResult> {
        request.make_custom_header_to_net();
        let client_addr = self.client_addr;
        self.execute(|reply| LocalBrokerCommand::ProcessRemoting {
            request,
            timeout,
            client_addr,
            reply,
        })
        .await
    }

    async fn process_embedded_response(&self, request: RemotingCommand) -> ProxyResult<EmbeddedResponse> {
        self.process_embedded_response_with_timeout(request, LOCAL_REMOTING_RESPONSE_TIMEOUT)
            .await
    }

    async fn process_embedded_response_with_timeout(
        &self,
        request: RemotingCommand,
        timeout: Duration,
    ) -> ProxyResult<EmbeddedResponse> {
        embedded_response(self.process_remoting_with_timeout(request, timeout).await?)
    }

    pub async fn send_message(
        &self,
        request: SendMessageRequest,
        client_id: Option<String>,
        request_id: String,
    ) -> ProxyResult<Vec<SendMessageResultEntry>> {
        let client_addr = self.client_addr;
        self.execute(|reply| LocalBrokerCommand::SendMessage {
            request,
            client_id,
            request_id,
            client_addr,
            reply,
        })
        .await
    }

    pub async fn recall_message(
        &self,
        request: RecallMessageRequest,
        client_id: Option<String>,
        request_id: String,
    ) -> ProxyResult<RecallMessagePlan> {
        let client_addr = self.client_addr;
        self.execute(|reply| LocalBrokerCommand::RecallMessage {
            request,
            client_id,
            request_id,
            client_addr,
            reply,
        })
        .await
    }

    pub async fn end_transaction(
        &self,
        request: EndTransactionRequest,
        client_id: Option<String>,
        request_id: String,
    ) -> ProxyResult<EndTransactionPlan> {
        self.execute(|reply| LocalBrokerCommand::EndTransaction {
            request,
            client_id,
            request_id,
            reply,
        })
        .await
    }

    async fn execute<T>(
        &self,
        build: impl FnOnce(oneshot::Sender<ProxyResult<T>>) -> LocalBrokerCommand,
    ) -> ProxyResult<T> {
        let (reply_rx, control) = self.enqueue(build)?;
        let _caller = control.cancellation.clone().drop_guard();
        tokio::select! {
            biased;
            reply = reply_rx => reply.map_err(|error| ProxyError::from(canonical::transport_unavailable_with_source(error)))?,
            () = control.expired() => Err(control.timeout_error()),
            () = control.cancellation.cancelled() => Err(ProxyError::Transport { message: "local broker request cancelled".to_owned() }),
        }
    }

    fn enqueue<T>(
        &self,
        build: impl FnOnce(oneshot::Sender<ProxyResult<T>>) -> LocalBrokerCommand,
    ) -> ProxyResult<(oneshot::Receiver<ProxyResult<T>>, RequestControl)> {
        let (reply_tx, reply_rx) = oneshot::channel();
        let command = build(reply_tx);
        let enqueued_at = Instant::now();
        let control = RequestControl::new(
            enqueued_at,
            self.context_deadline,
            command.timeout(),
            &self.cancellation,
        )?;
        control.check()?;
        let estimated_bytes = command.estimated_bytes();
        let permit = self
            .budgets
            .try_acquire(estimated_bytes, command.execution_class())
            .ok_or_else(|| self.queue_overloaded())?;
        let queued = QueuedLocalBrokerCommand {
            command,
            enqueued_at,
            control: control.clone(),
            _permit: permit,
        };
        match self.sender.try_send(queued) {
            Ok(()) => {}
            Err(TrySendError::Full(_)) => return Err(self.queue_overloaded()),
            Err(TrySendError::Closed(_)) => {
                return Err(ProxyError::Transport {
                    message: "local broker worker is not available".to_owned(),
                });
            }
        }
        Ok((reply_rx, control))
    }

    fn queue_overloaded(&self) -> ProxyError {
        self.rejected.fetch_add(1, Ordering::Relaxed);
        local_queue_overloaded()
    }
}

#[derive(Clone)]
pub struct LocalBrokerRemotingAdapter {
    client: LocalBrokerCommandGateway,
}

impl LocalBrokerRemotingAdapter {
    pub fn new(client: LocalBrokerCommandGateway) -> Self {
        Self { client }
    }
}

impl ProxyRemotingRequestHandler for LocalBrokerRemotingAdapter {
    type Response = EmbeddedDispatchResult;

    fn process(&self, request: RemotingCommand) -> ProxyServiceFuture<'_, EmbeddedDispatchResult> {
        Box::pin(async move { self.client.process_remoting(request).await })
    }

    fn process_for_client(
        &self,
        request: RemotingCommand,
        client_addr: Option<SocketAddr>,
    ) -> ProxyServiceFuture<'_, EmbeddedDispatchResult> {
        Box::pin(async move {
            let mut client = self.client.clone();
            client.client_addr = client_addr;
            client.process_remoting(request).await
        })
    }

    fn shutdown_until(&self, deadline: ShutdownDeadline) -> ProxyServiceFuture<'_, ()> {
        Box::pin(self.client.shutdown_until(deadline))
    }
}

#[derive(Clone)]
pub struct LocalRouteService {
    client: LocalBrokerCommandGateway,
}

impl LocalRouteService {
    pub fn new(client: LocalBrokerCommandGateway) -> Self {
        Self { client }
    }
}

impl RouteService for LocalRouteService {
    fn query_route<'a>(
        &'a self,
        context: &'a ProxyContext,
        topic: &'a ResourceIdentity,
        _endpoints: &'a [ResolvedEndpoint],
    ) -> ProxyServiceFuture<'a, TopicRouteData> {
        Box::pin(async move { self.client.with_context(context).query_route(topic.clone()).await })
    }
}

#[derive(Clone)]
pub struct LocalMetadataService {
    client: LocalBrokerCommandGateway,
}

impl LocalMetadataService {
    pub fn new(client: LocalBrokerCommandGateway) -> Self {
        Self { client }
    }
}

impl MetadataService for LocalMetadataService {
    fn readiness_check(&self) -> ProxyServiceFuture<'_, ()> {
        Box::pin(async move { self.client.readiness_check().await })
    }
    fn topic_message_type<'a>(
        &'a self,
        context: &'a ProxyContext,
        topic: &'a ResourceIdentity,
    ) -> ProxyServiceFuture<'a, ProxyTopicMessageType> {
        Box::pin(async move {
            self.client
                .with_context(context)
                .query_topic_message_type(topic.clone())
                .await
        })
    }

    fn subscription_group<'a>(
        &'a self,
        context: &'a ProxyContext,
        topic: &'a ResourceIdentity,
        group: &'a ResourceIdentity,
    ) -> ProxyServiceFuture<'a, Option<SubscriptionGroupMetadata>> {
        Box::pin(async move {
            self.client
                .with_context(context)
                .query_subscription_group(topic.clone(), group.clone())
                .await
        })
    }
}

#[derive(Clone)]
pub struct LocalAssignmentService {
    client: LocalBrokerCommandGateway,
    strategy_name: String,
}

impl LocalAssignmentService {
    pub fn new(client: LocalBrokerCommandGateway, strategy_name: impl Into<String>) -> Self {
        Self {
            client,
            strategy_name: strategy_name.into(),
        }
    }
}

impl AssignmentService for LocalAssignmentService {
    fn query_assignment<'a>(
        &'a self,
        context: &'a ProxyContext,
        topic: &'a ResourceIdentity,
        group: &'a ResourceIdentity,
        _endpoints: &'a [ResolvedEndpoint],
    ) -> ProxyServiceFuture<'a, Option<Vec<MessageQueueAssignment>>> {
        Box::pin(async move {
            self.client
                .with_context(context)
                .query_assignment(
                    topic.clone(),
                    group.clone(),
                    context.require_client_id()?.to_owned(),
                    self.strategy_name.clone(),
                )
                .await
        })
    }
}

#[derive(Clone)]
pub struct LocalMessageService {
    client: LocalBrokerCommandGateway,
}

impl LocalMessageService {
    pub fn new(client: LocalBrokerCommandGateway) -> Self {
        Self { client }
    }
}

impl MessageService for LocalMessageService {
    fn send_message<'a>(
        &'a self,
        context: &'a ProxyContext,
        request: &'a SendMessageRequest,
    ) -> ProxyServiceFuture<'a, Vec<SendMessageResultEntry>> {
        Box::pin(async move {
            self.client
                .with_context(context)
                .send_message(
                    request.clone(),
                    context.client_id().map(ToOwned::to_owned),
                    context.request_id().to_owned(),
                )
                .await
        })
    }

    fn recall_message<'a>(
        &'a self,
        context: &'a ProxyContext,
        request: &'a RecallMessageRequest,
    ) -> ProxyServiceFuture<'a, RecallMessagePlan> {
        Box::pin(async move {
            self.client
                .with_context(context)
                .recall_message(
                    request.clone(),
                    context.client_id().map(ToOwned::to_owned),
                    context.request_id().to_owned(),
                )
                .await
        })
    }
}

#[derive(Clone)]
pub struct LocalTransactionService {
    client: LocalBrokerCommandGateway,
}

impl LocalTransactionService {
    pub fn new(client: LocalBrokerCommandGateway) -> Self {
        Self { client }
    }
}

impl TransactionService for LocalTransactionService {
    fn transaction_producer_group(&self, context: &ProxyContext) -> Option<String> {
        Some(self.client.transaction_producer_group(context))
    }

    fn end_transaction<'a>(
        &'a self,
        context: &'a ProxyContext,
        request: &'a EndTransactionRequest,
    ) -> ProxyServiceFuture<'a, EndTransactionPlan> {
        Box::pin(async move {
            self.client
                .with_context(context)
                .end_transaction(
                    request.clone(),
                    context.client_id().map(ToOwned::to_owned),
                    context.request_id().to_owned(),
                )
                .await
        })
    }
}

#[derive(Clone)]
pub struct LocalConsumerService {
    client: LocalBrokerCommandGateway,
}

impl LocalConsumerService {
    pub fn new(client: LocalBrokerCommandGateway) -> Self {
        Self { client }
    }
}

impl ConsumerService for LocalConsumerService {
    fn sync_lite_subscription<'a>(
        &'a self,
        context: &'a ProxyContext,
        client_id: &'a str,
        request: &'a LiteSubscriptionSyncRequest,
    ) -> ProxyServiceFuture<'a, ()> {
        Box::pin(async move {
            sync_lite_subscription_via_broker(&self.client.with_context(context), client_id, request).await
        })
    }

    fn receive_message<'a>(
        &'a self,
        context: &'a ProxyContext,
        request: &'a ReceiveMessageRequest,
    ) -> ProxyServiceFuture<'a, ReceiveMessagePlan> {
        Box::pin(async move {
            receive_message_via_broker(&self.client.with_context(context), request, context.deadline()).await
        })
    }

    fn pull_message<'a>(
        &'a self,
        context: &'a ProxyContext,
        request: &'a PullMessageRequest,
    ) -> ProxyServiceFuture<'a, PullMessagePlan> {
        Box::pin(async move {
            pull_message_via_broker(&self.client.with_context(context), request, context.deadline()).await
        })
    }

    fn ack_message<'a>(
        &'a self,
        context: &'a ProxyContext,
        request: &'a AckMessageRequest,
    ) -> ProxyServiceFuture<'a, Vec<AckMessageResultEntry>> {
        Box::pin(async move { ack_message_via_broker(&self.client.with_context(context), request).await })
    }

    fn forward_message_to_dead_letter_queue<'a>(
        &'a self,
        context: &'a ProxyContext,
        request: &'a ForwardMessageToDeadLetterQueueRequest,
    ) -> ProxyServiceFuture<'a, ForwardMessageToDeadLetterQueuePlan> {
        Box::pin(async move {
            forward_message_to_dead_letter_queue_via_broker(&self.client.with_context(context), request).await
        })
    }

    fn change_invisible_duration<'a>(
        &'a self,
        context: &'a ProxyContext,
        request: &'a ChangeInvisibleDurationRequest,
    ) -> ProxyServiceFuture<'a, ChangeInvisibleDurationPlan> {
        Box::pin(async move { change_invisible_duration_via_broker(&self.client.with_context(context), request).await })
    }

    fn update_offset<'a>(
        &'a self,
        context: &'a ProxyContext,
        request: &'a UpdateOffsetRequest,
    ) -> ProxyServiceFuture<'a, UpdateOffsetPlan> {
        Box::pin(async move { update_offset_via_broker(&self.client.with_context(context), request).await })
    }

    fn get_offset<'a>(
        &'a self,
        context: &'a ProxyContext,
        request: &'a GetOffsetRequest,
    ) -> ProxyServiceFuture<'a, GetOffsetPlan> {
        Box::pin(async move { get_offset_via_broker(&self.client.with_context(context), request).await })
    }

    fn query_offset<'a>(
        &'a self,
        context: &'a ProxyContext,
        request: &'a QueryOffsetRequest,
    ) -> ProxyServiceFuture<'a, QueryOffsetPlan> {
        Box::pin(async move { query_offset_via_broker(&self.client.with_context(context), request).await })
    }
}

pub fn local_components_from_config_with_service_context(
    config: LocalConfig,
    strategy_name: impl Into<String>,
    service_context: &ChildServiceContext,
    telemetry_handle: TelemetryHandle,
) -> ProxyResult<(LocalServiceManager, LocalBrokerCommandGateway)> {
    Ok(local_components(
        LocalBrokerCommandGateway::new(config, service_context, telemetry_handle)?,
        strategy_name,
    ))
}

fn local_components(
    client: LocalBrokerCommandGateway,
    strategy_name: impl Into<String>,
) -> (LocalServiceManager, LocalBrokerCommandGateway) {
    let backend_client = client.clone();
    let manager = LocalServiceManager::with_services(
        std::sync::Arc::new(LocalRouteService::new(client.clone())),
        std::sync::Arc::new(LocalMetadataService::new(client.clone())),
        std::sync::Arc::new(LocalAssignmentService::new(client.clone(), strategy_name)),
        std::sync::Arc::new(LocalMessageService::new(client.clone())),
        std::sync::Arc::new(LocalConsumerService::new(client.clone())),
        std::sync::Arc::new(LocalTransactionService::new(client)),
    );
    (manager, backend_client)
}

pub fn local_service_manager_from_config(
    config: LocalConfig,
    strategy_name: impl Into<String>,
    service_context: &ChildServiceContext,
    telemetry_handle: TelemetryHandle,
) -> ProxyResult<LocalServiceManager> {
    Ok(local_components_from_config_with_service_context(config, strategy_name, service_context, telemetry_handle)?.0)
}

async fn run_local_broker_worker(
    config: LocalConfig,
    mut facade: EmbeddedBroker,
    mut receiver: mpsc::Receiver<QueuedLocalBrokerCommand>,
    cancellation: CancellationToken,
    shutdown_context: ChildServiceContext,
    lane_context: ChildServiceContext,
    max_queue_age: Duration,
) {
    let initialization = tokio::select! {
        biased;
        () = cancellation.cancelled() => {
            let deadline = shutdown_deadline(&shutdown_context, &config);
            drain_local_commands(
                &facade,
                Some("embedded broker stopped before initialization completed"),
                &mut receiver,
                max_queue_age,
                deadline,
            )
            .await;
            shutdown_local_broker(&mut facade, deadline).await;
            return;
        }
        initialized = facade.initialize() => initialized,
    };
    let startup_error = if let Err(error) = initialization {
        Some(Arc::new(canonical::transport_unavailable_with_source(error)))
    } else {
        tokio::select! {
            biased;
            () = cancellation.cancelled() => {
                let deadline = shutdown_deadline(&shutdown_context, &config);
                drain_local_commands(
                    &facade,
                    Some("embedded broker stopped before startup completed"),
                    &mut receiver,
                    max_queue_age,
                    deadline,
                )
                .await;
                shutdown_local_broker(&mut facade, deadline).await;
                return;
            }
            result = facade.start() => {
                if let Err(error) = result {
                    Some(Arc::new(canonical::transport_unavailable_with_source(error)))
                } else {
                    None
                }
            }
        }
    };

    let policy = LocalExecutionPolicy::from_config(&config);
    let shutdown_timeout = config.shutdown_timeout();
    let facade = Arc::new(facade);
    let handler = Arc::new(BrokerLocalCommandHandler {
        facade: facade.clone(),
        startup_error,
    });
    run_local_execution(
        policy,
        receiver,
        cancellation,
        shutdown_context.clone(),
        lane_context,
        handler.clone(),
        shutdown_timeout,
    )
    .await;
    drop(handler);

    match Arc::try_unwrap(facade) {
        Ok(mut facade) => {
            shutdown_local_broker(&mut facade, shutdown_deadline(&shutdown_context, &config)).await;
        }
        Err(_) => {
            tracing::error!("proxy local command lanes retained the embedded Broker facade during shutdown");
        }
    }
}

struct BrokerLocalCommandHandler {
    facade: Arc<EmbeddedBroker>,
    startup_error: Option<rocketmq_error::SharedError>,
}

impl LocalCommandHandler for BrokerLocalCommandHandler {
    async fn handle(&self, command: LocalBrokerCommand, control: RequestControl) {
        handle_local_broker_command(&self.facade, self.startup_error.as_ref(), command, control).await;
    }
}

fn shutdown_deadline(shutdown_context: &ChildServiceContext, config: &LocalConfig) -> ShutdownDeadline {
    shutdown_context
        .task_group()
        .shutdown_deadline()
        .unwrap_or_else(|| ShutdownDeadline::after(config.shutdown_timeout()))
}

async fn drain_local_commands(
    facade: &EmbeddedBroker,
    startup_error: Option<&str>,
    receiver: &mut mpsc::Receiver<QueuedLocalBrokerCommand>,
    max_queue_age: Duration,
    deadline: ShutdownDeadline,
) {
    receiver.close();
    while !deadline.is_expired() {
        let Some(queued) = receiver.recv().await else {
            break;
        };
        if queued.is_expired(Instant::now(), max_queue_age) {
            queued.command.reject_overload();
            continue;
        }
        let QueuedLocalBrokerCommand {
            command,
            enqueued_at: _,
            control,
            _permit,
        } = queued;
        if let Some(message) = startup_error {
            command.reject_with_transport(message.to_owned());
            continue;
        }
        if tokio::time::timeout(
            deadline.remaining(),
            handle_local_broker_command(facade, None, command, control),
        )
        .await
        .is_err()
        {
            break;
        }
    }
}

async fn handle_local_broker_command(
    facade: &EmbeddedBroker,
    startup_error: Option<&rocketmq_error::SharedError>,
    command: LocalBrokerCommand,
    control: RequestControl,
) {
    if let Err(error) = control.check() {
        command.reject_with(error);
        return;
    }
    match command {
        LocalBrokerCommand::ReadinessCheck { reply } => {
            let result = if let Some(error) = startup_error {
                Err(ProxyError::from(Arc::clone(error)))
            } else if facade.is_ready() {
                Ok(())
            } else {
                Err(ProxyError::Transport {
                    message: "embedded Broker is not running with a writable Store".into(),
                })
            };
            let _ = reply.send(result);
        }
        LocalBrokerCommand::QueryRoute { topic, reply } => {
            let _ = reply.send(startup_error.map_or_else(
                || facade.query_route(topic.name()).map_err(Into::into),
                |error| Err(ProxyError::from(Arc::clone(error))),
            ));
        }
        LocalBrokerCommand::QueryTopicMessageType { topic, reply } => {
            let _ = reply.send(startup_error.map_or_else(
                || {
                    facade
                        .query_topic_message_type(topic.name())
                        .map(convert_topic_message_type)
                        .map_err(Into::into)
                },
                |error| Err(ProxyError::from(Arc::clone(error))),
            ));
        }
        LocalBrokerCommand::QuerySubscriptionGroup { group, reply } => {
            let _ = reply.send(startup_error.map_or_else(
                || {
                    facade
                        .query_subscription_group(group.name())
                        .map(|config| config.map(convert_subscription_group))
                        .map_err(Into::into)
                },
                |error| Err(ProxyError::from(Arc::clone(error))),
            ));
        }
        LocalBrokerCommand::QueryAssignment {
            topic,
            group,
            client_id,
            strategy_name,
            reply,
        } => {
            let result = if let Some(error) = startup_error {
                Err(ProxyError::from(Arc::clone(error)))
            } else {
                query_assignment(facade, topic, group, client_id, strategy_name, &control).await
            };
            let _ = reply.send(result);
        }
        LocalBrokerCommand::SendMessage {
            request,
            client_id,
            request_id,
            client_addr,
            reply,
        } => {
            let result = if let Some(error) = startup_error {
                Err(ProxyError::from(Arc::clone(error)))
            } else {
                send_message(facade, request, client_id, request_id, client_addr, &control).await
            };
            let _ = reply.send(result);
        }
        LocalBrokerCommand::RecallMessage {
            request,
            client_id,
            request_id,
            client_addr,
            reply,
        } => {
            let result = if let Some(error) = startup_error {
                Err(ProxyError::from(Arc::clone(error)))
            } else {
                recall_message(facade, request, client_id, request_id, client_addr, &control).await
            };
            let _ = reply.send(result);
        }
        LocalBrokerCommand::EndTransaction {
            request,
            client_id,
            request_id,
            reply,
        } => {
            let result = if let Some(error) = startup_error {
                Err(ProxyError::from(Arc::clone(error)))
            } else {
                end_transaction(facade, request, client_id, request_id, &control).await
            };
            let _ = reply.send(result);
        }
        LocalBrokerCommand::ProcessRemoting {
            request,
            timeout,
            client_addr,
            reply,
        } => {
            let result = if let Some(error) = startup_error {
                Err(ProxyError::from(Arc::clone(error)))
            } else if RequestCode::from(request.code()) == RequestCode::PopMessage {
                tokio::select! {
                    biased;
                    _ = control.cancellation.cancelled() => Err(ProxyError::Transport { message: "local POP cancelled".to_owned() }),
                    _ = control.expired() => Err(control.timeout_error()),
                    result = facade.process_client_request(request, client_addr, timeout) => result.map_err(Into::into),
                }
            } else {
                facade
                    .process_client_request(request, client_addr, timeout)
                    .await
                    .map_err(Into::into)
            };
            let _ = reply.send(result);
        }
    }
}

async fn shutdown_local_broker(facade: &mut EmbeddedBroker, deadline: ShutdownDeadline) {
    if tokio::time::timeout(deadline.remaining(), facade.shutdown())
        .await
        .is_err()
    {
        tracing::warn!("proxy local embedded Broker shutdown exceeded the shared deadline");
    }
}

fn embedded_response(outcome: EmbeddedDispatchResult) -> ProxyResult<EmbeddedResponse> {
    match outcome {
        EmbeddedDispatchResult::Reply(response) => Ok(response.into_embedded_response()),
        EmbeddedDispatchResult::OneWay { .. } => Err(ProxyError::Transport {
            message: "local Broker returned one-way completion where a response was required".to_owned(),
        }),
        EmbeddedDispatchResult::Deferred { .. } => Err(ProxyError::Transport {
            message: "local Broker returned an unresolved deferred completion".to_owned(),
        }),
        EmbeddedDispatchResult::NoReply { .. } => Err(ProxyError::Transport {
            message: "local Broker suppressed a required response".to_owned(),
        }),
        _ => Err(ProxyError::Transport {
            message: "local Broker returned an unsupported embedded completion".to_owned(),
        }),
    }
}

async fn facade_embedded_response(
    facade: &EmbeddedBroker,
    request: RemotingCommand,
    timeout: Duration,
) -> ProxyResult<EmbeddedResponse> {
    embedded_response(facade.process_request(request, timeout).await?)
}

/// Dispatches a command issued for a Proxy client, which the embedded Broker
/// needs for writes that persist the client address as the born host.
async fn facade_client_embedded_response(
    facade: &EmbeddedBroker,
    request: RemotingCommand,
    client_addr: Option<SocketAddr>,
    timeout: Duration,
) -> ProxyResult<EmbeddedResponse> {
    embedded_response(facade.process_client_request(request, client_addr, timeout).await?)
}

async fn query_assignment(
    facade: &EmbeddedBroker,
    topic: ResourceIdentity,
    group: ResourceIdentity,
    client_id: String,
    strategy_name: String,
    control: &RequestControl,
) -> ProxyResult<Option<Vec<MessageQueueAssignment>>> {
    let request_body = QueryAssignmentRequestBody {
        topic: topic.to_cheetah_string(),
        consumer_group: group.to_cheetah_string(),
        client_id: CheetahString::from(client_id),
        strategy_name: CheetahString::from(strategy_name),
        message_model: MessageModel::Clustering,
    };
    let request = RemotingCommand::new_request(
        RequestCode::QueryAssignment,
        request_body
            .encode()
            .map_err(|error| ProxyError::from(canonical::transport_unavailable_with_source(error)))?,
    );
    let response =
        facade_embedded_response(facade, request, control.remaining(LOCAL_REMOTING_RESPONSE_TIMEOUT)?).await?;
    if ResponseCode::from(response.response_code()) != ResponseCode::Success {
        return Err(broker_operation_error("queryAssignment", &response));
    }

    let Some(body) = embedded_contiguous_body(response.body())? else {
        return Ok(None);
    };
    let decoded = QueryAssignmentResponseBody::decode(body)
        .map_err(|error| ProxyError::from(canonical::transport_unavailable_with_source(error)))?;
    Ok(Some(decoded.message_queue_assignments.into_iter().collect()))
}

async fn send_message(
    facade: &EmbeddedBroker,
    request: SendMessageRequest,
    client_id: Option<String>,
    request_id: String,
    client_addr: Option<SocketAddr>,
    control: &RequestControl,
) -> ProxyResult<Vec<SendMessageResultEntry>> {
    let producer_group = build_local_proxy_producer_group(client_id.as_deref(), request_id.as_str());
    let broker_name = facade.broker_config().broker_identity.broker_name.clone();
    let target = LocalSendTarget {
        facade,
        broker_name: &broker_name,
        producer_group: producer_group.as_str(),
        client_addr,
    };
    let entries = request.messages;
    if compatible_batch_entries(&entries) {
        return Ok(send_compatible_batch(&target, entries, control).await);
    }
    Ok(send_entries(entries, control, |entry| send_message_entry(&target, entry, control)).await)
}

/// Where and for whom one local send request writes its messages.
struct LocalSendTarget<'a> {
    facade: &'a EmbeddedBroker,
    broker_name: &'a CheetahString,
    producer_group: &'a str,
    client_addr: Option<SocketAddr>,
}

async fn send_entries<F>(
    entries: Vec<SendMessageEntry>,
    control: &RequestControl,
    mut send: impl FnMut(SendMessageEntry) -> F,
) -> Vec<SendMessageResultEntry>
where
    F: std::future::Future<Output = SendMessageResultEntry>,
{
    let mut results = Vec::with_capacity(entries.len());
    for entry in entries {
        results.push(match control.check() {
            Ok(()) => send(entry).await,
            Err(error) => SendMessageResultEntry {
                status: ProxyStatusMapper::from_error_payload(&error),
                send_result: None,
            },
        });
    }
    results
}

async fn sync_lite_subscription_via_broker(
    client: &LocalBrokerCommandGateway,
    client_id: &str,
    request: &LiteSubscriptionSyncRequest,
) -> ProxyResult<()> {
    let mut body = LiteSubscriptionCtlRequestBody::new();
    body.set_subscription_set(vec![request.broker_dto(client_id)?]);
    let command = RemotingCommand::create_request_command(RequestCode::LiteSubscriptionCtl, EmptyHeader {})
        .set_body(body.encode()?);
    let response = client.process_embedded_response(command).await?;
    if ResponseCode::from(response.response_code()) != ResponseCode::Success {
        return Err(broker_operation_error("syncLiteSubscription", &response));
    }
    Ok(())
}

fn compatible_batch_entries(entries: &[SendMessageEntry]) -> bool {
    let Some(first) = entries.first() else {
        return false;
    };
    entries.len() > 1
        && entries.iter().all(|entry| {
            entry.topic == first.topic
                && entry.queue_id == first.queue_id
                && !entry.message.properties().iter().any(|(key, _)| {
                    matches!(
                        key,
                        MessageConst::PROPERTY_SHARDING_KEY
                            | MessageConst::PROPERTY_TIMER_DELIVER_MS
                            | MessageConst::PROPERTY_TRANSACTION_PREPARED
                            | MessageConst::PROPERTY_LITE_TOPIC
                            | MessageConst::PROPERTY_PRIORITY
                    )
                })
        })
}

async fn send_compatible_batch(
    target: &LocalSendTarget<'_>,
    mut entries: Vec<SendMessageEntry>,
    control: &RequestControl,
) -> Vec<SendMessageResultEntry> {
    let result = async {
        let request = build_send_batch_message_request(target.broker_name, target.producer_group, &mut entries)?;
        let response = facade_client_embedded_response(
            target.facade,
            request,
            target.client_addr,
            control.remaining(LOCAL_REMOTING_RESPONSE_TIMEOUT)?,
        )
        .await?;
        build_send_result(entries[0].topic.clone(), target.broker_name, response)
    }
    .await;
    match result {
        Ok(result) => SendMessageResultEntry::from_batch(result, &entries),
        Err(error) => entries
            .iter()
            .map(|_| SendMessageResultEntry {
                status: ProxyStatusMapper::from_error_payload(&error),
                send_result: None,
            })
            .collect(),
    }
}

async fn send_message_entry(
    target: &LocalSendTarget<'_>,
    entry: SendMessageEntry,
    control: &RequestControl,
) -> SendMessageResultEntry {
    match send_message_entry_inner(target, entry, control).await {
        Ok(send_result) => SendMessageResultEntry {
            status: ProxyStatusMapper::from_send_result_payload(&send_result),
            send_result: Some(send_result),
        },
        Err(error) => SendMessageResultEntry {
            status: ProxyStatusMapper::from_error_payload(&error),
            send_result: None,
        },
    }
}

async fn send_message_entry_inner(
    target: &LocalSendTarget<'_>,
    mut entry: SendMessageEntry,
    control: &RequestControl,
) -> ProxyResult<SendResult> {
    attach_transaction_producer_group(&mut entry.message, target.producer_group)?;
    let request = build_send_message_request(target.broker_name, target.producer_group, &mut entry)?;
    let response = facade_client_embedded_response(
        target.facade,
        request,
        target.client_addr,
        control.remaining(LOCAL_REMOTING_RESPONSE_TIMEOUT)?,
    )
    .await?;
    let mut result = build_send_result(entry.topic, target.broker_name, response)?;
    if let Some(id) = entry
        .message
        .property(MessageConst::PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX)
        .filter(|id| !id.is_empty())
    {
        result.msg_id = Some(CheetahString::from_slice(id));
    }
    Ok(result)
}

async fn recall_message(
    facade: &EmbeddedBroker,
    request: RecallMessageRequest,
    client_id: Option<String>,
    request_id: String,
    client_addr: Option<SocketAddr>,
    control: &RequestControl,
) -> ProxyResult<RecallMessagePlan> {
    let producer_group = build_local_proxy_producer_group(client_id.as_deref(), request_id.as_str());
    let header = RecallMessageRequestHeader::new(
        request.topic.to_cheetah_string(),
        request.recall_handle.as_str(),
        Some(producer_group.as_str()),
    );
    let mut command = RemotingCommand::create_request_command(RequestCode::RecallMessage, header);
    command.make_custom_header_to_net();
    let response = facade_client_embedded_response(
        facade,
        command,
        client_addr,
        control.remaining(LOCAL_REMOTING_RESPONSE_TIMEOUT)?,
    )
    .await?;
    if ResponseCode::from(response.response_code()) != ResponseCode::Success {
        return Err(broker_operation_error("recallMessage", &response));
    }

    let header = decode_embedded_response_header::<RecallMessageResponseHeader>(response.head())
        .map_err(|error| ProxyError::from(canonical::transport_unavailable_with_source(error)))?;
    Ok(RecallMessagePlan {
        status: ProxyStatusMapper::ok_payload(),
        message_id: header.msg_id().to_string(),
    })
}

async fn end_transaction(
    facade: &EmbeddedBroker,
    request: EndTransactionRequest,
    client_id: Option<String>,
    request_id: String,
    control: &RequestControl,
) -> ProxyResult<EndTransactionPlan> {
    let producer_group = request
        .producer_group
        .clone()
        .unwrap_or_else(|| build_local_proxy_producer_group(client_id.as_deref(), request_id.as_str()));
    let transaction_state_table_offset = request
        .transaction_state_table_offset
        .ok_or_else(|| ProxyError::invalid_transaction_id("missing transactional message offset for endTransaction"))?;
    let transaction_state_table_offset = i64::try_from(transaction_state_table_offset)
        .map_err(|_| ProxyError::invalid_transaction_id("transaction state table offset exceeds Java long range"))?;
    let commit_log_message_id = request
        .commit_log_message_id
        .as_deref()
        .unwrap_or(request.message_id.as_str());
    let broker_message_id =
        MessageDecoder::decode_message_id(&CheetahString::from(commit_log_message_id)).map_err(|error| {
            ProxyError::from(canonical::transaction_id_invalid_with_source(MessageIdDecodeError(
                error,
            )))
        })?;

    let header = EndTransactionRequestHeader {
        topic: request.topic.to_cheetah_string(),
        producer_group: CheetahString::from(producer_group),
        tran_state_table_offset: transaction_state_table_offset,
        commit_log_offset: broker_message_id.offset,
        commit_or_rollback: transaction_resolution_flag(request.resolution),
        from_transaction_check: matches!(request.source, TransactionSource::ServerCheck),
        msg_id: CheetahString::from(request.message_id.as_str()),
        transaction_id: Some(CheetahString::from(request.transaction_id.as_str())),
        rpc_request_header: RpcRequestHeader::default(),
    };
    let mut command = RemotingCommand::create_request_command(RequestCode::EndTransaction, header)
        .set_remark(CheetahString::from(request.trace_context.as_deref().unwrap_or("")));
    command.make_custom_header_to_net();
    let response =
        facade_embedded_response(facade, command, control.remaining(LOCAL_REMOTING_RESPONSE_TIMEOUT)?).await?;
    if ResponseCode::from(response.response_code()) != ResponseCode::Success {
        return Err(broker_operation_error("endTransaction", &response));
    }

    Ok(EndTransactionPlan {
        status: ProxyStatusMapper::ok_payload(),
    })
}

async fn receive_message_via_broker(
    client: &LocalBrokerCommandGateway,
    request: &ReceiveMessageRequest,
    caller_deadline: Option<Duration>,
) -> ProxyResult<ReceiveMessagePlan> {
    let started = Instant::now();
    if let Some(name) = request
        .target
        .broker_name
        .as_deref()
        .filter(|name| *name != client.broker_name())
    {
        return Err(canonical::broker_not_found(name).into());
    }
    let header = build_pop_request_header(client.broker_name(), request);
    let response = client
        .process_embedded_response_with_timeout(
            RemotingCommand::create_request_command(RequestCode::PopMessage, header),
            local_long_poll_timeout(request.long_polling_timeout, caller_deadline),
        )
        .await?;
    let queue = MessageQueue::from_parts(
        request.target.topic.to_cheetah_string(),
        client.broker_name(),
        request.target.queue_id,
    );
    let (plan, undecodable) = process_pop_response(response, &queue, request.target.fifo)?;
    if let Some(record) = undecodable {
        let remaining = caller_deadline.map(|deadline| deadline.saturating_sub(started.elapsed()));
        dead_letter_undecodable_via_broker(client, request, &record, remaining).await;
    }
    Ok(plan)
}

async fn pull_message_via_broker(
    client: &LocalBrokerCommandGateway,
    request: &PullMessageRequest,
    caller_deadline: Option<Duration>,
) -> ProxyResult<PullMessagePlan> {
    let header = build_pull_request_header(client.broker_name(), request);
    let response = client
        .process_embedded_response_with_timeout(
            RemotingCommand::create_request_command(RequestCode::PullMessage, header),
            local_long_poll_timeout(request.long_polling_timeout, caller_deadline),
        )
        .await?;
    process_pull_response(
        response,
        &MessageQueue::from_parts(
            request.target.topic.to_cheetah_string(),
            client.broker_name(),
            request.target.queue_id,
        ),
    )
}

fn local_long_poll_timeout(long_polling_timeout: Duration, caller_deadline: Option<Duration>) -> Duration {
    let broker_timeout = long_polling_timeout.saturating_add(LOCAL_LONG_POLL_TIMEOUT_MARGIN);
    caller_deadline.map_or(broker_timeout, |deadline| deadline.min(broker_timeout))
}

async fn ack_message_via_broker(
    client: &LocalBrokerCommandGateway,
    request: &AckMessageRequest,
) -> ProxyResult<Vec<AckMessageResultEntry>> {
    let group_name = request.group.to_cheetah_string();
    let topic = request.topic.to_cheetah_string();
    let batch_inputs = request
        .entries
        .iter()
        .enumerate()
        .filter(|(_, entry)| entry.lite_topic.is_none())
        .map(|(entry_index, entry)| BatchAckInput {
            entry_index,
            consumer_group: group_name.as_str(),
            topic: topic.as_str(),
            receipt_handle: entry.receipt_handle.as_str(),
        })
        .collect::<Vec<_>>();
    let built = build_batch_ack_requests(&batch_inputs);
    let mut statuses = std::iter::repeat_with(|| None)
        .take(request.entries.len())
        .collect::<Vec<Option<rocketmq_proxy_core::ProxyPayloadStatus>>>();

    let mut fallback_indexes = request
        .entries
        .iter()
        .enumerate()
        .filter_map(|(index, entry)| entry.lite_topic.is_some().then_some(index))
        .chain(built.failures.into_iter().map(|failure| failure.entry_index))
        .collect::<Vec<_>>();

    for batch_request in built.requests {
        let command = RemotingCommand::new_request(RequestCode::BatchAckMessage, batch_request.body.encode()?);
        match client.process_embedded_response(command).await {
            Ok(response) => {
                let status = if ResponseCode::from(response.response_code()) == ResponseCode::Success {
                    ProxyStatusMapper::ok_payload()
                } else {
                    invalid_receipt_handle_status()
                };
                for index in batch_request.entry_indexes {
                    statuses[index] = Some(status.clone());
                }
            }
            Err(error) => {
                tracing::warn!(
                    broker = %batch_request.broker_name,
                    entries = batch_request.entry_indexes.len(),
                    error = %error,
                    "local BatchAck failed; falling back to single ACK"
                );
                fallback_indexes.extend(batch_request.entry_indexes);
            }
        }
    }

    fallback_indexes.sort_unstable();
    fallback_indexes.dedup();
    for index in fallback_indexes {
        let status = match ack_message_entry_via_broker(client, request, &request.entries[index]).await {
            Ok(status) => status,
            Err(error) => ProxyStatusMapper::from_error_payload(&error),
        };
        statuses[index] = Some(status);
    }

    Ok(request
        .entries
        .iter()
        .enumerate()
        .map(|(index, entry)| AckMessageResultEntry {
            message_id: entry.message_id.clone(),
            receipt_handle: entry.receipt_handle.clone(),
            status: statuses[index].take().unwrap_or_else(|| {
                ProxyStatusMapper::from_payload_code(
                    rocketmq_proxy_core::proto::v2::Code::InternalError,
                    "ACK result was not produced",
                )
            }),
        })
        .collect())
}

fn invalid_receipt_handle_status() -> rocketmq_proxy_core::ProxyPayloadStatus {
    ProxyStatusMapper::from_payload_code(
        rocketmq_proxy_core::proto::v2::Code::InvalidReceiptHandle,
        "receipt handle has expired or message no longer exists",
    )
}

async fn ack_message_entry_via_broker(
    client: &LocalBrokerCommandGateway,
    request: &AckMessageRequest,
    entry: &rocketmq_proxy_core::AckMessageEntry,
) -> ProxyResult<rocketmq_proxy_core::ProxyPayloadStatus> {
    let topic_name = entry
        .lite_topic
        .as_deref()
        .map(CheetahString::from_slice)
        .unwrap_or_else(|| request.topic.to_cheetah_string());
    let group_name = request.group.to_cheetah_string();
    let parsed = parse_receipt_handle(entry.receipt_handle.as_str(), topic_name.as_str(), group_name.as_str())?;
    let header = ack_request_header(
        group_name,
        &parsed,
        entry
            .lite_topic
            .as_ref()
            .map(|topic| CheetahString::from(topic.as_str())),
    );
    let response = client
        .process_embedded_response(RemotingCommand::create_request_command(RequestCode::AckMessage, header))
        .await?;

    Ok(
        if ResponseCode::from(response.response_code()) == ResponseCode::Success {
            ProxyStatusMapper::ok_payload()
        } else {
            invalid_receipt_handle_status()
        },
    )
}

fn ack_request_header(
    consumer_group: CheetahString,
    parsed: &ParsedReceiptHandle,
    lite_topic: Option<CheetahString>,
) -> AckMessageRequestHeader {
    AckMessageRequestHeader {
        consumer_group,
        topic: parsed.topic.clone(),
        queue_id: parsed.queue_id,
        extra_info: parsed.raw.clone(),
        offset: parsed.queue_offset,
        lite_topic,
        topic_request_header: Some(TopicRequestHeader {
            rpc_request_header: Some(RpcRequestHeader {
                broker_name: Some(parsed.broker_name.clone()),
                ..Default::default()
            }),
            lo: None,
        }),
    }
}

/// Moves a popped record that could not be decoded to the dead-letter queue of the receiving
/// group, then acknowledges it.
///
/// Decoding it again can never succeed, and the Broker revives an unacknowledged record after
/// every invisible time, so it would otherwise come back forever. The record is sent back by its
/// CommitLog offset, which the Broker reads without decompressing it. If either step fails or
/// `remaining` runs out, the record stays unacknowledged and is offered again after the invisible
/// time.
async fn dead_letter_undecodable_via_broker(
    client: &LocalBrokerCommandGateway,
    request: &ReceiveMessageRequest,
    record: &ProxyMessageExt,
    remaining: Option<Duration>,
) {
    let group = request.group.to_cheetah_string();
    match send_undecodable_to_dead_letter_queue_via_broker(client, request, &group, record, remaining).await {
        Ok(()) => tracing::warn!(
            group = %group,
            topic = %record.topic(),
            queue_id = record.queue_id,
            queue_offset = record.queue_offset,
            commit_log_offset = record.commit_log_offset,
            "moved an undecodable POP message to the dead-letter queue"
        ),
        Err(error) => tracing::warn!(
            group = %group,
            topic = %record.topic(),
            queue_id = record.queue_id,
            queue_offset = record.queue_offset,
            commit_log_offset = record.commit_log_offset,
            error = %error,
            "could not move an undecodable POP message to the dead-letter queue; it is offered again after the \
             invisible time"
        ),
    }
}

async fn send_undecodable_to_dead_letter_queue_via_broker(
    client: &LocalBrokerCommandGateway,
    request: &ReceiveMessageRequest,
    group: &CheetahString,
    record: &ProxyMessageExt,
    remaining: Option<Duration>,
) -> ProxyResult<()> {
    const OPERATION: &str = "moveUndecodablePopMessageToDeadLetterQueue";
    let budget = remaining.map_or(LOCAL_REMOTING_RESPONSE_TIMEOUT, |remaining| {
        remaining.min(LOCAL_REMOTING_RESPONSE_TIMEOUT)
    });
    let deadline = Instant::now() + budget;
    let step_timeout = || {
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            Err(ProxyError::from(canonical::timed_out(
                OPERATION,
                budget.as_millis().min(u128::from(u64::MAX)) as u64,
            )))
        } else {
            Ok(left)
        }
    };
    let receipt = record
        .property(MessageConst::PROPERTY_POP_CK)
        .ok_or_else(|| ProxyError::invalid_receipt_handle("undecodable POP message has no receipt"))?;
    let parsed = parse_receipt_handle(
        receipt,
        request.target.topic.to_cheetah_string().as_str(),
        group.as_str(),
    )?;
    let send_back = ConsumerSendMsgBackRequestHeader {
        offset: record.commit_log_offset,
        group: group.clone(),
        delay_level: DEAD_LETTER_DELAY_LEVEL,
        origin_msg_id: Some(CheetahString::from_slice(record.msg_id.as_str())),
        origin_topic: Some(parsed.topic.clone()),
        unit_mode: false,
        max_reconsume_times: None,
        rpc_request_header: Some(RpcRequestHeader {
            broker_name: Some(parsed.broker_name.clone()),
            ..Default::default()
        }),
    };
    let response = client
        .process_embedded_response_with_timeout(
            RemotingCommand::create_request_command(RequestCode::ConsumerSendMsgBack, send_back),
            step_timeout()?,
        )
        .await?;
    if ResponseCode::from(response.response_code()) != ResponseCode::Success {
        return Err(broker_operation_error(OPERATION, &response));
    }
    let response = client
        .process_embedded_response_with_timeout(
            RemotingCommand::create_request_command(
                RequestCode::AckMessage,
                ack_request_header(group.clone(), &parsed, None),
            ),
            step_timeout()?,
        )
        .await?;
    if ResponseCode::from(response.response_code()) != ResponseCode::Success {
        return Err(broker_operation_error(OPERATION, &response));
    }
    Ok(())
}

async fn forward_message_to_dead_letter_queue_via_broker(
    client: &LocalBrokerCommandGateway,
    request: &ForwardMessageToDeadLetterQueueRequest,
) -> ProxyResult<ForwardMessageToDeadLetterQueuePlan> {
    let topic_name = request
        .lite_topic
        .as_deref()
        .map(CheetahString::from_slice)
        .unwrap_or_else(|| request.topic.to_cheetah_string());
    let group = request.group.to_cheetah_string();
    let parsed = parse_receipt_handle(request.receipt_handle.as_str(), topic_name.as_str(), group.as_str())?;
    if parsed.broker_name.as_str() != client.broker_name() {
        return Err(ProxyError::invalid_receipt_handle(
            "receipt belongs to a different Broker",
        ));
    }
    let source = rocketmq_proxy_core::receipt_source::ReceiptSource::new(
        MessageQueue::from_parts(parsed.topic.clone(), client.broker_name(), parsed.queue_id),
        parsed.queue_offset,
        &request.message_id,
    )?;
    let pulled = client
        .process_embedded_response(RemotingCommand::create_request_command(
            RequestCode::PullMessage,
            source.pull_header(group.clone()),
        ))
        .await?;
    match ResponseCode::from(pulled.response_code()) {
        ResponseCode::Success => {}
        ResponseCode::PullNotFound | ResponseCode::PullOffsetMoved | ResponseCode::PullRetryImmediately => {
            return Err(ProxyError::invalid_receipt_handle(
                "receipt source message was not observed",
            ));
        }
        _ => return Err(broker_operation_error("forwardMessageToDeadLetterQueue", &pulled)),
    }
    let (_, body) = pulled.into_parts();
    let message = source.resolve(decode_embedded_messages(body)?)?;
    let header = ConsumerSendMsgBackRequestHeader {
        offset: message.meta.commit_log_offset,
        group: group.clone(),
        delay_level: DEAD_LETTER_DELAY_LEVEL,
        origin_msg_id: Some(CheetahString::from_slice(message.client_msg_id().as_str())),
        origin_topic: Some(message.topic),
        unit_mode: false,
        max_reconsume_times: Some(request.max_delivery_attempts),
        rpc_request_header: Some(RpcRequestHeader {
            broker_name: Some(parsed.broker_name.clone()),
            ..Default::default()
        }),
    };
    let response = client
        .process_embedded_response(RemotingCommand::create_request_command(
            RequestCode::ConsumerSendMsgBack,
            header,
        ))
        .await?;
    if ResponseCode::from(response.response_code()) != ResponseCode::Success {
        return Err(broker_operation_error("forwardMessageToDeadLetterQueue", &response));
    }
    acknowledge_forwarded_via_broker(client, request, group, &parsed).await;

    Ok(ForwardMessageToDeadLetterQueuePlan {
        status: ProxyStatusMapper::ok_payload(),
    })
}

/// Acknowledges a message that was just forwarded to the dead-letter queue.
///
/// Without the acknowledgement the Broker revives the message after the invisible time, and it is
/// forwarded again, adding one more copy to the dead-letter queue each time. As in the Java Proxy,
/// the forward still reports the send-back result: the copy is already written, so a failed
/// acknowledgement is only logged.
async fn acknowledge_forwarded_via_broker(
    client: &LocalBrokerCommandGateway,
    request: &ForwardMessageToDeadLetterQueueRequest,
    group: CheetahString,
    parsed: &ParsedReceiptHandle,
) {
    let header = ack_request_header(
        group,
        parsed,
        request.lite_topic.as_deref().map(CheetahString::from_slice),
    );
    let failure = match client
        .process_embedded_response(RemotingCommand::create_request_command(RequestCode::AckMessage, header))
        .await
    {
        Ok(response) if ResponseCode::from(response.response_code()) == ResponseCode::Success => return,
        Ok(response) => broker_operation_error("forwardMessageToDeadLetterQueue", &response).to_string(),
        Err(error) => error.to_string(),
    };
    tracing::warn!(
        group = %request.group.to_cheetah_string(),
        topic = %parsed.topic,
        queue_id = parsed.queue_id,
        queue_offset = parsed.queue_offset,
        error = %failure,
        "could not acknowledge a message forwarded to the dead-letter queue; it is forwarded again after the \
         invisible time"
    );
}

async fn change_invisible_duration_via_broker(
    client: &LocalBrokerCommandGateway,
    request: &ChangeInvisibleDurationRequest,
) -> ProxyResult<ChangeInvisibleDurationPlan> {
    let topic_name = request
        .lite_topic
        .as_deref()
        .map(CheetahString::from_slice)
        .unwrap_or_else(|| request.topic.to_cheetah_string());
    let group = request.group.to_cheetah_string();
    let parsed = parse_receipt_handle(request.receipt_handle.as_str(), topic_name.as_str(), group.as_str())?;
    let header = ChangeInvisibleTimeRequestHeader {
        consumer_group: group,
        topic: parsed.topic.clone(),
        queue_id: parsed.queue_id,
        extra_info: parsed.raw.clone(),
        offset: parsed.queue_offset,
        invisible_time: request.invisible_duration.as_millis().clamp(1, i64::MAX as u128) as i64,
        lite_topic: request
            .lite_topic
            .as_ref()
            .map(|topic| CheetahString::from(topic.as_str())),
        suspend: request.suspend.unwrap_or(false),
        topic_request_header: Some(TopicRequestHeader {
            rpc_request_header: Some(RpcRequestHeader {
                broker_name: Some(parsed.broker_name.clone()),
                ..Default::default()
            }),
            lo: None,
        }),
    };
    let response = client
        .process_embedded_response(RemotingCommand::create_request_command(
            RequestCode::ChangeMessageInvisibleTime,
            header,
        ))
        .await?;
    if ResponseCode::from(response.response_code()) != ResponseCode::Success {
        return Ok(ChangeInvisibleDurationPlan {
            status: ProxyStatusMapper::from_payload_code(
                rocketmq_proxy_core::proto::v2::Code::InvalidReceiptHandle,
                "receipt handle has expired or message no longer exists",
            ),
            receipt_handle: String::new(),
        });
    }

    let response_header = decode_embedded_response_header::<ChangeInvisibleTimeResponseHeader>(response.head())
        .map_err(|error| ProxyError::from(canonical::transport_unavailable_with_source(error)))?;
    Ok(ChangeInvisibleDurationPlan {
        status: ProxyStatusMapper::ok_payload(),
        receipt_handle: format!(
            "{}{}{}",
            ExtraInfoUtil::build_extra_info(
                parsed.queue_offset,
                response_header.pop_time as i64,
                response_header.invisible_time,
                response_header.revive_qid as i32,
                parsed.topic.as_str(),
                &parsed.broker_name,
                parsed.queue_id,
            ),
            MessageConst::KEY_SEPARATOR,
            parsed.queue_offset
        ),
    })
}

async fn update_offset_via_broker(
    client: &LocalBrokerCommandGateway,
    request: &UpdateOffsetRequest,
) -> ProxyResult<UpdateOffsetPlan> {
    let header = build_update_offset_request_header(client.broker_name(), request);
    let response = client
        .process_embedded_response(RemotingCommand::create_request_command(
            RequestCode::UpdateConsumerOffset,
            header,
        ))
        .await?;
    if ResponseCode::from(response.response_code()) != ResponseCode::Success {
        return Err(broker_operation_error("updateOffset", &response));
    }

    Ok(UpdateOffsetPlan {
        status: ProxyStatusMapper::ok_payload(),
    })
}

async fn get_offset_via_broker(
    client: &LocalBrokerCommandGateway,
    request: &GetOffsetRequest,
) -> ProxyResult<GetOffsetPlan> {
    let header = build_query_consumer_offset_request_header(client.broker_name(), request);
    let response = client
        .process_embedded_response(RemotingCommand::create_request_command(
            RequestCode::QueryConsumerOffset,
            header,
        ))
        .await?;
    if ResponseCode::from(response.response_code()) != ResponseCode::Success {
        return Err(broker_operation_error("getOffset", &response));
    }

    let response_header = decode_embedded_response_header::<QueryConsumerOffsetResponseHeader>(response.head())
        .map_err(|error| ProxyError::from(canonical::transport_unavailable_with_source(error)))?;
    Ok(GetOffsetPlan {
        status: ProxyStatusMapper::ok_payload(),
        offset: response_header.offset.unwrap_or_default(),
    })
}

async fn query_offset_via_broker(
    client: &LocalBrokerCommandGateway,
    request: &QueryOffsetRequest,
) -> ProxyResult<QueryOffsetPlan> {
    let broker_name = CheetahString::from(client.broker_name());
    let (request_code, command) = match request.policy {
        QueryOffsetPolicy::Beginning => {
            let header = GetMinOffsetRequestHeader {
                topic: request.target.topic.to_cheetah_string(),
                queue_id: request.target.queue_id,
                topic_request_header: Some(TopicRequestHeader {
                    rpc_request_header: Some(RpcRequestHeader {
                        broker_name: Some(broker_name.clone()),
                        ..Default::default()
                    }),
                    lo: None,
                }),
            };
            (
                RequestCode::GetMinOffset,
                RemotingCommand::create_request_command(RequestCode::GetMinOffset, header),
            )
        }
        QueryOffsetPolicy::End => {
            let header = GetMaxOffsetRequestHeader {
                topic: request.target.topic.to_cheetah_string(),
                queue_id: request.target.queue_id,
                committed: false,
                topic_request_header: Some(TopicRequestHeader {
                    rpc_request_header: Some(RpcRequestHeader {
                        broker_name: Some(broker_name.clone()),
                        ..Default::default()
                    }),
                    lo: None,
                }),
            };
            (
                RequestCode::GetMaxOffset,
                RemotingCommand::create_request_command(RequestCode::GetMaxOffset, header),
            )
        }
        QueryOffsetPolicy::Timestamp => {
            let header = SearchOffsetRequestHeader {
                topic: request.target.topic.to_cheetah_string(),
                lite_topic: None,
                queue_id: request.target.queue_id,
                timestamp: request
                    .timestamp_ms
                    .ok_or_else(|| ProxyError::illegal_offset("timestamp policy requires timestamp to be present"))?,
                boundary_type: BoundaryType::Lower,
                topic_request_header: Some(TopicRequestHeader {
                    rpc_request_header: Some(RpcRequestHeader {
                        broker_name: Some(broker_name),
                        ..Default::default()
                    }),
                    lo: None,
                }),
            };
            (
                RequestCode::SearchOffsetByTimestamp,
                RemotingCommand::create_request_command(RequestCode::SearchOffsetByTimestamp, header),
            )
        }
    };
    let response = client.process_embedded_response(command).await?;
    if ResponseCode::from(response.response_code()) != ResponseCode::Success {
        return Err(broker_operation_error("queryOffset", &response));
    }

    let offset = match request_code {
        RequestCode::GetMinOffset => decode_embedded_response_header::<GetMinOffsetResponseHeader>(response.head())
            .map(|header| header.offset)
            .map_err(|error| ProxyError::from(canonical::transport_unavailable_with_source(error)))?,
        RequestCode::GetMaxOffset => decode_embedded_response_header::<GetMaxOffsetResponseHeader>(response.head())
            .map(|header| header.offset)
            .map_err(|error| ProxyError::from(canonical::transport_unavailable_with_source(error)))?,
        RequestCode::SearchOffsetByTimestamp => {
            decode_embedded_response_header::<SearchOffsetResponseHeader>(response.head())
                .map(|header| header.offset)
                .map_err(|error| ProxyError::from(canonical::transport_unavailable_with_source(error)))?
        }
        _ => unreachable!("query offset uses only min/max/search request codes"),
    };

    Ok(QueryOffsetPlan {
        status: ProxyStatusMapper::ok_payload(),
        offset,
    })
}

fn build_send_message_request(
    broker_name: &CheetahString,
    producer_group: &str,
    entry: &mut SendMessageEntry,
) -> ProxyResult<RemotingCommand> {
    let header = SendMessageRequestHeader {
        producer_group: CheetahString::from(producer_group),
        topic: entry.topic.to_cheetah_string(),
        default_topic: CheetahString::from_static_str(TopicValidator::AUTO_CREATE_TOPIC_KEY_TOPIC),
        default_topic_queue_nums: 8,
        queue_id: entry.queue_id.unwrap_or(-1),
        sys_flag: send_message_sys_flag(&entry.message),
        born_timestamp: current_millis() as i64,
        flag: entry.message.flag(),
        properties: Some(entry.message.properties_mut().freeze()),
        reconsume_times: None,
        unit_mode: Some(false),
        batch: Some(false),
        max_reconsume_times: None,
        topic_request_header: Some(TopicRequestHeader {
            rpc_request_header: Some(RpcRequestHeader {
                broker_name: Some(broker_name.clone()),
                ..Default::default()
            }),
            lo: None,
        }),
    };
    // The gRPC request already owns the body as `Bytes`; the embedded Broker shares it.
    let body = entry.message.body_bytes().cloned().ok_or_else(|| {
        canonical::request_body_invalid(
            "sendMessage",
            format!("message body is missing for topic '{}'", entry.topic),
        )
    })?;
    let mut command = RemotingCommand::create_request_command(RequestCode::SendMessage, header).set_body(body);
    command.make_custom_header_to_net();
    Ok(command)
}

fn build_send_batch_message_request(
    broker_name: &CheetahString,
    producer_group: &str,
    entries: &mut [SendMessageEntry],
) -> ProxyResult<RemotingCommand> {
    let first = entries
        .first()
        .ok_or_else(|| canonical::request_body_invalid("sendMessage", "batch must contain at least one message"))?;
    let topic = first.topic.to_cheetah_string();
    let queue_id = first.queue_id.unwrap_or(-1);
    let messages = entries
        .iter_mut()
        .map(|entry| message_from_core(std::mem::take(&mut entry.message)))
        .collect::<Result<Vec<_>, _>>()?;
    let batch = MessageBatch::generate_from_messages(messages)?;
    let body = MessageDecoder::encode_messages(&batch.messages)
        .map_err(|_| canonical::request_body_invalid("sendMessage", "invalid message batch member"))?;
    let header = SendMessageRequestHeader {
        producer_group: CheetahString::from(producer_group),
        topic,
        default_topic: CheetahString::from_static_str(TopicValidator::AUTO_CREATE_TOPIC_KEY_TOPIC),
        default_topic_queue_nums: 8,
        queue_id,
        sys_flag: MessageSysFlag::TRANSACTION_NOT_TYPE,
        born_timestamp: current_millis() as i64,
        flag: 0,
        properties: None,
        reconsume_times: None,
        unit_mode: Some(false),
        batch: Some(true),
        max_reconsume_times: None,
        topic_request_header: Some(TopicRequestHeader {
            rpc_request_header: Some(RpcRequestHeader {
                broker_name: Some(broker_name.clone()),
                ..Default::default()
            }),
            lo: None,
        }),
    };
    let mut command = RemotingCommand::create_request_command(RequestCode::SendBatchMessage, header).set_body(body);
    command.make_custom_header_to_net();
    Ok(command)
}

fn build_pop_request_header(broker_name: &str, request: &ReceiveMessageRequest) -> PopMessageRequestHeader {
    PopMessageRequestHeader {
        consumer_group: request.group.to_cheetah_string(),
        topic: request.target.topic.to_cheetah_string(),
        queue_id: request.target.queue_id,
        max_msg_nums: request.batch_size,
        invisible_time: request.invisible_duration.as_millis().clamp(1, u128::from(u64::MAX)) as u64,
        poll_time: request.long_polling_timeout.as_millis().clamp(0, u128::from(u64::MAX)) as u64,
        born_time: current_millis(),
        // As in the Java Proxy, a new group starts at the end of a queue whose first message is no
        // longer in the Broker's memory.
        init_mode: ConsumeInitMode::MAX,
        exp_type: Some(CheetahString::from(request.filter_expression.expression_type.as_str())),
        exp: Some(CheetahString::from(request.filter_expression.expression.as_str())),
        order: Some(request.target.fifo),
        attempt_id: request.attempt_id.as_deref().map(CheetahString::from),
        topic_request_header: Some(OperationTopicRequestHeader {
            lo: None,
            rpc: Some(RpcRequestHeader {
                broker_name: Some(CheetahString::from(broker_name)),
                ..Default::default()
            }),
        }),
    }
}

fn build_pull_request_header(broker_name: &str, request: &PullMessageRequest) -> PullMessageRequestHeader {
    PullMessageRequestHeader {
        consumer_group: request.group.to_cheetah_string(),
        topic: request.target.topic.to_cheetah_string(),
        lite_topic: None,
        queue_id: request.target.queue_id,
        queue_offset: request.offset,
        max_msg_nums: request.batch_size.min(i32::MAX as u32) as i32,
        sys_flag: PullSysFlag::build_sys_flag(
            false,
            !request.long_polling_timeout.is_zero(),
            true,
            request.filter_expression.expression_type != ExpressionType::TAG,
        ) as i32,
        commit_offset: 0,
        suspend_timeout_millis: request.long_polling_timeout.as_millis().clamp(0, u128::from(u64::MAX)) as u64,
        sub_version: 0,
        subscription: Some(CheetahString::from(request.filter_expression.expression.as_str())),
        expression_type: Some(CheetahString::from(request.filter_expression.expression_type.as_str())),
        max_msg_bytes: None,
        request_source: None,
        proxy_forward_client_id: None,
        topic_request: Some(OperationTopicRequestHeader {
            lo: None,
            rpc: Some(RpcRequestHeader {
                broker_name: Some(CheetahString::from(broker_name)),
                ..Default::default()
            }),
        }),
    }
}

fn build_update_offset_request_header(
    broker_name: &str,
    request: &UpdateOffsetRequest,
) -> UpdateConsumerOffsetRequestHeader {
    UpdateConsumerOffsetRequestHeader {
        consumer_group: request.group.to_cheetah_string(),
        topic: request.target.topic.to_cheetah_string(),
        queue_id: request.target.queue_id,
        commit_offset: request.offset,
        topic_request_header: Some(OperationTopicRequestHeader {
            lo: None,
            rpc: Some(RpcRequestHeader {
                broker_name: Some(CheetahString::from(broker_name)),
                ..Default::default()
            }),
        }),
    }
}

fn build_query_consumer_offset_request_header(
    broker_name: &str,
    request: &GetOffsetRequest,
) -> QueryConsumerOffsetRequestHeader {
    QueryConsumerOffsetRequestHeader {
        consumer_group: request.group.to_cheetah_string(),
        topic: request.target.topic.to_cheetah_string(),
        queue_id: request.target.queue_id,
        set_zero_if_not_found: Some(false),
        topic_request_header: Some(OperationTopicRequestHeader {
            lo: None,
            rpc: Some(RpcRequestHeader {
                broker_name: Some(CheetahString::from(broker_name)),
                ..Default::default()
            }),
        }),
    }
}

fn build_send_result(
    topic: ResourceIdentity,
    broker_name: &CheetahString,
    response: EmbeddedResponse,
) -> ProxyResult<SendResult> {
    let response_code = ResponseCode::from(response.response_code());
    let send_status = match response_code {
        ResponseCode::Success => SendStatus::SendOk,
        ResponseCode::FlushDiskTimeout => SendStatus::FlushDiskTimeout,
        ResponseCode::FlushSlaveTimeout => SendStatus::FlushSlaveTimeout,
        ResponseCode::SlaveNotAvailable => SendStatus::SlaveNotAvailable,
        _ => return Err(broker_operation_error("sendMessage", &response)),
    };
    let header = decode_embedded_response_header::<SendMessageResponseHeader>(response.head())
        .map_err(|error| ProxyError::from(canonical::transport_unavailable_with_source(error)))?;

    let mut result = SendResult::new(
        send_status,
        Some(header.msg_id().clone()),
        Some(header.msg_id().to_string()),
        Some(MessageQueue::from_parts(
            topic.to_cheetah_string(),
            broker_name.clone(),
            header.queue_id(),
        )),
        header.queue_offset().max(0) as u64,
    );
    if let Some(transaction_id) = header.transaction_id() {
        result.set_transaction_id(transaction_id.to_owned());
    }
    if let Some(recall_handle) = header.recall_handle() {
        result.set_recall_handle(recall_handle.to_owned());
    }
    Ok(result)
}

/// Builds the receive plan of a POP response. A record that could not be decoded is returned
/// beside the plan with its receipt, so that it can be moved to the dead-letter queue.
fn process_pop_response(
    response: EmbeddedResponse,
    queue: &MessageQueue,
    is_order: bool,
) -> ProxyResult<(ReceiveMessagePlan, Option<ProxyMessageExt>)> {
    match ResponseCode::from(response.response_code()) {
        ResponseCode::Success => {
            let response_header = decode_embedded_response_header::<PopMessageResponseHeader>(response.head())
                .map_err(|error| ProxyError::from(canonical::transport_unavailable_with_source(error)))?;
            let delivery_timestamp_ms = (response_header.pop_time > 0).then_some(response_header.pop_time as i64);
            let (_, body) = response.into_parts();
            let (decoded, undecodable) = decode_embedded_pop_messages(body, queue)?;
            // The undecodable record directly follows the decoded ones, so appending it keeps
            // every position and gives it the receipt a decodable record would get there. LMQ
            // receipts need dispatch properties that it does not have.
            let undecodable = undecodable.filter(|_| !mix_all::is_lmq(Some(queue.topic_str())));
            let receipt_for_undecodable = undecodable.is_some();
            let mut messages: Vec<_> = decoded
                .into_iter()
                .chain(undecodable)
                .map(|message| ProxyMessageExt::from_stored(message, queue))
                .collect();
            attach_pop_receipt_handles(
                &mut messages,
                queue.topic_str(),
                queue.broker_name(),
                &response_header,
                is_order,
            )?;
            let undecodable = if receipt_for_undecodable { messages.pop() } else { None };
            let invisible_duration = Duration::from_millis(response_header.invisible_time.max(1));
            let status = if messages.is_empty() {
                ProxyStatusMapper::from_payload_code(
                    rocketmq_proxy_core::proto::v2::Code::MessageNotFound,
                    "no message available",
                )
            } else {
                ProxyStatusMapper::ok_payload()
            };
            let plan = ReceiveMessagePlan {
                status,
                delivery_timestamp_ms,
                messages: messages
                    .into_iter()
                    .map(|message| ReceivedMessage {
                        message,
                        invisible_duration,
                    })
                    .collect(),
            };
            Ok((plan, undecodable))
        }
        ResponseCode::PollingFull => Ok((
            ReceiveMessagePlan {
                status: ProxyStatusMapper::from_payload_code(
                    rocketmq_proxy_core::proto::v2::Code::TooManyRequests,
                    "broker polling queue is full",
                ),
                delivery_timestamp_ms: None,
                messages: Vec::new(),
            },
            None,
        )),
        ResponseCode::PollingTimeout | ResponseCode::PullNotFound => Ok((
            ReceiveMessagePlan {
                status: ProxyStatusMapper::from_payload_code(
                    rocketmq_proxy_core::proto::v2::Code::MessageNotFound,
                    "no message available",
                ),
                delivery_timestamp_ms: None,
                messages: Vec::new(),
            },
            None,
        )),
        _ => Err(broker_operation_error("receiveMessage", &response)),
    }
}

fn process_pull_response(response: EmbeddedResponse, queue: &MessageQueue) -> ProxyResult<PullMessagePlan> {
    enum PullResponseStatus {
        Found,
        NotFound,
        OffsetMoved,
    }

    let response_status = match ResponseCode::from(response.response_code()) {
        ResponseCode::Success => PullResponseStatus::Found,
        ResponseCode::PullNotFound | ResponseCode::PullRetryImmediately => PullResponseStatus::NotFound,
        ResponseCode::PullOffsetMoved => PullResponseStatus::OffsetMoved,
        _ => return Err(broker_operation_error("pullMessage", &response)),
    };
    let response_header = decode_embedded_response_header::<PullMessageResponseHeader>(response.head())
        .map_err(|error| ProxyError::from(canonical::transport_unavailable_with_source(error)))?;
    let next_offset = response_header.next_begin_offset;
    let min_offset = response_header.min_offset;
    let max_offset = response_header.max_offset;
    match response_status {
        PullResponseStatus::Found => {
            let (_, body) = response.into_parts();
            Ok(PullMessagePlan {
                status: ProxyStatusMapper::ok_payload(),
                next_offset,
                min_offset,
                max_offset,
                messages: decode_embedded_pull_messages(body, queue)?
                    .into_iter()
                    .map(|message| ProxyMessageExt::from_stored(message, queue))
                    .collect(),
            })
        }
        PullResponseStatus::NotFound => Ok(PullMessagePlan {
            status: ProxyStatusMapper::from_payload_code(
                rocketmq_proxy_core::proto::v2::Code::MessageNotFound,
                "no message available",
            ),
            next_offset,
            min_offset,
            max_offset,
            messages: Vec::new(),
        }),
        PullResponseStatus::OffsetMoved => Ok(PullMessagePlan {
            status: ProxyStatusMapper::from_payload_code(
                rocketmq_proxy_core::proto::v2::Code::IllegalOffset,
                "pull offset is illegal",
            ),
            next_offset,
            min_offset,
            max_offset,
            messages: Vec::new(),
        }),
    }
}

fn attach_pop_receipt_handles(
    messages: &mut [ProxyMessageExt],
    topic: &str,
    broker_name: &CheetahString,
    response_header: &PopMessageResponseHeader,
    is_order: bool,
) -> ProxyResult<()> {
    let start_offset_info = ExtraInfoUtil::parse_start_offset_info(
        response_header
            .start_offset_info
            .as_ref()
            .unwrap_or(&CheetahString::from_slice("")),
    )?;
    let msg_offset_info =
        ExtraInfoUtil::parse_msg_offset_info(response_header.msg_offset_info.as_deref().unwrap_or_default())?;
    let order_count_info = ExtraInfoUtil::parse_order_count_info(
        response_header
            .order_count_info
            .as_ref()
            .unwrap_or(&CheetahString::from_slice("")),
    )?;
    let sort_map = build_queue_offset_sorted_map(topic, messages)?;
    // Every message of one response gets the same first-pop time and topic.
    let first_pop_time = cheetah_from_integer(response_header.pop_time);
    let topic_name = CheetahString::from_slice(topic);
    let mut cached_extra: HashMap<(CheetahString, i32), CheetahString> = HashMap::with_capacity(5);
    // Lookup keys for the sorted offset and order count tables, reused per message.
    let mut queue_id_key = String::new();
    let mut queue_offset_key = String::new();
    for message in messages {
        if start_offset_info.is_empty() {
            let extra_info = cached_extra
                .entry((message.topic().clone(), message.queue_id()))
                .or_insert_with(|| {
                    ExtraInfoUtil::build_extra_info_cheetah(
                        message.queue_offset(),
                        response_header.pop_time as i64,
                        response_header.invisible_time as i64,
                        response_header.revive_qid as i32,
                        message.topic(),
                        broker_name,
                        message.queue_id(),
                    )
                });
            let pop_ck = CheetahString::concat(&[
                extra_info.as_str(),
                MessageConst::KEY_SEPARATOR,
                cheetah_from_integer(message.queue_offset()).as_str(),
            ]);
            message.message.put_property(MessageConst::PROPERTY_POP_CK, pop_ck)?;
        } else if message.property(MessageConst::PROPERTY_POP_CK).is_none() {
            let dispatch = message
                .property(MessageConst::PROPERTY_INNER_MULTI_DISPATCH)
                .unwrap_or_default();
            let (lookup_topic, queue_id, queue_offset) =
                if mix_all::is_lmq(Some(topic)) && message.reconsume_times() == 0 && !dispatch.is_empty() {
                    let offsets = message
                        .property(MessageConst::PROPERTY_INNER_MULTI_QUEUE_OFFSET)
                        .unwrap_or_default();
                    let offset = dispatch
                        .split(mix_all::MULTI_DISPATCH_QUEUE_SPLITTER)
                        .zip(offsets.split(mix_all::MULTI_DISPATCH_QUEUE_SPLITTER))
                        .find(|(queue, _)| *queue == topic)
                        .and_then(|(_, offset)| offset.parse::<i64>().ok())
                        .filter(|offset| *offset >= 0)
                        .unwrap_or_default();
                    (topic, mix_all::LMQ_QUEUE_ID as i32, offset)
                } else {
                    (message.topic().as_str(), message.queue_id(), message.queue_offset())
                };
            ExtraInfoUtil::write_start_offset_info_map_key(&mut queue_id_key, lookup_topic, i64::from(queue_id));
            ExtraInfoUtil::write_queue_offset_map_key(
                &mut queue_offset_key,
                lookup_topic,
                i64::from(queue_id),
                queue_offset,
            );
            let start = start_offset_info
                .get(&queue_id_key)
                .copied()
                .ok_or_else(|| ProxyError::invalid_receipt_handle("POP response is missing the queue start offset"))?;
            let offset = sort_map
                .get(&queue_id_key)
                .and_then(|offsets| offsets.iter().position(|&offset| offset == queue_offset as u64))
                .and_then(|position| msg_offset_info.get(&queue_id_key)?.get(position))
                .copied()
                .ok_or_else(|| {
                    ProxyError::invalid_receipt_handle("POP response is missing the message queue offset")
                })?;
            let receipt = ExtraInfoUtil::build_extra_info_with_offset_cheetah(
                start,
                response_header.pop_time as i64,
                response_header.invisible_time as i64,
                response_header.revive_qid as i32,
                message.topic(),
                broker_name,
                queue_id,
                offset,
            );
            message.message.put_property(MessageConst::PROPERTY_POP_CK, receipt)?;
            if is_order && !order_count_info.is_empty() {
                let count = order_count_info
                    .get(&queue_offset_key)
                    .or_else(|| order_count_info.get(&queue_id_key));
                if let Some(count) = count {
                    message.reconsume_times = *count;
                }
            }
        }
        message
            .message
            .put_property(MessageConst::PROPERTY_FIRST_POP_TIME, &first_pop_time)?;
        message.message.set_topic(topic_name.clone());
    }
    Ok(())
}

fn build_queue_offset_sorted_map(topic: &str, messages: &[ProxyMessageExt]) -> ProxyResult<HashMap<String, Vec<u64>>> {
    let mut sort_map = HashMap::with_capacity(16);
    for message in messages {
        let dispatch = message
            .property(MessageConst::PROPERTY_INNER_MULTI_DISPATCH)
            .unwrap_or_default();
        if mix_all::is_lmq(Some(topic)) && message.reconsume_times() == 0 && !dispatch.is_empty() {
            let queues: Vec<&str> = dispatch.split(mix_all::MULTI_DISPATCH_QUEUE_SPLITTER).collect();
            let data = message
                .property(MessageConst::PROPERTY_INNER_MULTI_QUEUE_OFFSET)
                .unwrap_or_default();
            let queue_offsets: Vec<&str> = data.split(mix_all::MULTI_DISPATCH_QUEUE_SPLITTER).collect();
            let key = ExtraInfoUtil::get_start_offset_info_map_key(topic, mix_all::LMQ_QUEUE_ID as i64);
            sort_map.entry(key).or_insert_with(|| Vec::with_capacity(4)).push(
                queues
                    .iter()
                    .position(|&queue| queue == topic)
                    .and_then(|index| queue_offsets.get(index))
                    .and_then(|value| value.parse::<i64>().ok())
                    .filter(|offset| *offset >= 0)
                    .map(|offset| offset as u64)
                    .unwrap_or_default(),
            );
            continue;
        }
        let key = ExtraInfoUtil::get_start_offset_info_map_key_with_pop_ck(
            message.topic(),
            message.property(MessageConst::PROPERTY_POP_CK),
            message.queue_id() as i64,
        )
        .map_err(|error| ProxyError::from(canonical::transport_unavailable_with_source(error)))?;
        sort_map
            .entry(key)
            .or_insert_with(|| Vec::with_capacity(4))
            .push(message.queue_offset() as u64);
    }
    Ok(sort_map)
}

#[derive(Debug, Clone)]
struct ParsedReceiptHandle {
    raw: CheetahString,
    broker_name: CheetahString,
    topic: CheetahString,
    queue_id: i32,
    queue_offset: i64,
}

fn parse_receipt_handle(receipt_handle: &str, topic: &str, consumer_group: &str) -> ProxyResult<ParsedReceiptHandle> {
    let trimmed = receipt_handle.trim();
    if trimmed.is_empty() {
        return Err(ProxyError::invalid_receipt_handle("receipt handle must not be empty"));
    }

    let parts = ExtraInfoUtil::split(trimmed);
    let broker_name = ExtraInfoUtil::get_broker_name(parts.as_slice())
        .map(CheetahString::from_string)
        .map_err(|error| ProxyError::from(canonical::receipt_handle_invalid_with_source(error)))?;
    let queue_id = ExtraInfoUtil::get_queue_id(parts.as_slice())
        .map_err(|error| ProxyError::from(canonical::receipt_handle_invalid_with_source(error)))?;
    let queue_offset = ExtraInfoUtil::get_queue_offset(parts.as_slice())
        .map_err(|error| ProxyError::from(canonical::receipt_handle_invalid_with_source(error)))?;
    let real_topic = ExtraInfoUtil::get_real_topic(parts.as_slice(), topic, consumer_group)
        .map(CheetahString::from_string)
        .map_err(|error| ProxyError::from(canonical::receipt_handle_invalid_with_source(error)))?;

    Ok(ParsedReceiptHandle {
        raw: CheetahString::from(trimmed),
        broker_name,
        topic: real_topic,
        queue_id,
        queue_offset,
    })
}

#[derive(Debug)]
struct MessageIdDecodeError(String);

impl fmt::Display for MessageIdDecodeError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl std::error::Error for MessageIdDecodeError {}

fn attach_transaction_producer_group(message: &mut ProxyMessage, producer_group: &str) -> ProxyResult<()> {
    if !is_transaction_prepared(message) {
        return Ok(());
    }

    message.put_property(MessageConst::PROPERTY_PRODUCER_GROUP, producer_group)?;
    Ok(())
}

fn is_transaction_prepared(message: &ProxyMessage) -> bool {
    message
        .property(MessageConst::PROPERTY_TRANSACTION_PREPARED)
        .and_then(|value| value.parse().ok())
        .unwrap_or(false)
}

fn send_message_sys_flag(message: &ProxyMessage) -> i32 {
    if is_transaction_prepared(message) {
        MessageSysFlag::TRANSACTION_PREPARED_TYPE
    } else {
        MessageSysFlag::TRANSACTION_NOT_TYPE
    }
}

fn build_local_proxy_producer_group(client_id: Option<&str>, request_id: &str) -> String {
    let identity = sanitize_thread_component(client_id.unwrap_or(request_id));
    format!("PROXY_SEND-{identity}")
}

fn transaction_resolution_flag(resolution: TransactionResolution) -> i32 {
    match resolution {
        TransactionResolution::Commit => MessageSysFlag::TRANSACTION_COMMIT_TYPE,
        TransactionResolution::Rollback => MessageSysFlag::TRANSACTION_ROLLBACK_TYPE,
    }
}

trait BrokerResponseMetadata {
    fn response_code(&self) -> i32;
    fn response_remark(&self) -> Option<&str>;
}

impl BrokerResponseMetadata for RemotingCommand {
    fn response_code(&self) -> i32 {
        self.code()
    }

    fn response_remark(&self) -> Option<&str> {
        self.remark().map(CheetahString::as_str)
    }
}

impl BrokerResponseMetadata for EmbeddedResponse {
    fn response_code(&self) -> i32 {
        self.response_code()
    }

    fn response_remark(&self) -> Option<&str> {
        self.head().remark().map(CheetahString::as_str)
    }
}

fn broker_operation_error(operation: &'static str, response: &impl BrokerResponseMetadata) -> ProxyError {
    ProxyError::BrokerResponse(canonical::broker_response(
        operation,
        response.response_code(),
        None,
        response.response_remark().unwrap_or_default(),
    ))
}

/// Decodes a response header from the head of an embedded Broker response.
///
/// An in-process response keeps the header its processor set as a typed value;
/// only the network encoder merges it into the extension fields. Decode the
/// view the wire would carry: the typed header's fields, plus any extension
/// field the header does not set.
fn decode_embedded_response_header<T>(head: &RemotingCommand) -> rocketmq_error::Result<T>
where
    T: FromMap<Target = T, Error = rocketmq_error::Error>,
{
    let Some(mut fields) = head.command_custom_header_ref().and_then(|header| header.to_map()) else {
        return head.decode_command_custom_header::<T>();
    };
    if let Some(ext_fields) = head.ext_fields() {
        for (key, value) in ext_fields {
            fields.entry(key.clone()).or_insert_with(|| value.clone());
        }
    }
    T::from(&fields)
}

fn embedded_contiguous_body(body: &EmbeddedResponseBody) -> ProxyResult<Option<&[u8]>> {
    match body {
        EmbeddedResponseBody::Empty => Ok(None),
        EmbeddedResponseBody::Bytes(body) => Ok(Some(body.as_ref())),
        EmbeddedResponseBody::Segments(segments) if segments.len() == 1 => Ok(Some(segments[0].as_ref())),
        EmbeddedResponseBody::Segments(_) => Err(ProxyError::Transport {
            message: "local Broker returned segmented body for a contiguous metadata response".to_owned(),
        }),
        EmbeddedResponseBody::FileRegions(_) => Err(ProxyError::Transport {
            message: "local Broker returned file regions for a metadata response".to_owned(),
        }),
    }
}

const EMBEDDED_MESSAGE_READ_POLICY: rocketmq_protocol::message::frame::ReadPolicy =
    rocketmq_protocol::message::frame::ReadPolicy {
        read_body: true,
        decompress_body: true,
        check_crc: false,
    };

fn embedded_message_segments(body: EmbeddedResponseBody) -> ProxyResult<Vec<bytes::Bytes>> {
    match body {
        EmbeddedResponseBody::Empty => Ok(Vec::new()),
        EmbeddedResponseBody::Bytes(body) => Ok(vec![body]),
        EmbeddedResponseBody::Segments(segments) => Ok(segments),
        EmbeddedResponseBody::FileRegions(_) => Err(ProxyError::Transport {
            message: "local Proxy cannot decode message payload from file regions".to_owned(),
        }),
    }
}

fn embedded_decode_error(error: rocketmq_protocol::message::frame::FrameError) -> ProxyError {
    ProxyError::from(canonical::transport_unavailable_with_source(error))
}

fn decode_embedded_messages(body: EmbeddedResponseBody) -> ProxyResult<Vec<StoredMessage>> {
    use rocketmq_protocol::message::frame::decode_batch_with_policy;
    let mut messages = Vec::new();
    for segment in embedded_message_segments(body)? {
        messages
            .extend(decode_batch_with_policy(&segment, EMBEDDED_MESSAGE_READ_POLICY).map_err(embedded_decode_error)?);
    }
    Ok(messages)
}

/// Decodes a pull response and leaves out each complete record that cannot be decoded, so the
/// client moves past it with the returned next offset instead of pulling it again forever.
/// A segment whose record sizes are broken still fails the response.
fn decode_embedded_pull_messages(body: EmbeddedResponseBody, queue: &MessageQueue) -> ProxyResult<Vec<StoredMessage>> {
    use rocketmq_protocol::message::frame::decode_batch_skipping_invalid;
    let mut messages = Vec::new();
    for (segment_index, segment) in embedded_message_segments(body)?.iter().enumerate() {
        let decoded =
            decode_batch_skipping_invalid(segment, EMBEDDED_MESSAGE_READ_POLICY).map_err(embedded_decode_error)?;
        for skipped in &decoded.skipped {
            tracing::warn!(
                "skipped an undecodable message in a local pull response, mq={}, segment={}, record={}, \
                 queue_offset={:?}, error={}",
                queue,
                segment_index,
                skipped.index,
                skipped.queue_offset,
                skipped.error
            );
        }
        messages.extend(decoded.messages);
    }
    Ok(messages)
}

/// Decodes a POP response up to the first record that cannot be decoded, across all segments.
/// Receipts are matched to the Broker's offset lists by position, so the messages before that
/// record keep valid receipts; the records after it are retried by the Broker after the invisible
/// time.
///
/// Retrying the undecodable record itself can never succeed. When its topic and store metadata
/// are still readable, it is returned without body or properties, so that it can get a receipt
/// and be moved to the dead-letter queue.
fn decode_embedded_pop_messages(
    body: EmbeddedResponseBody,
    queue: &MessageQueue,
) -> ProxyResult<(Vec<StoredMessage>, Option<StoredMessage>)> {
    use rocketmq_protocol::message::frame::decode_batch_until_invalid;
    let segments = embedded_message_segments(body)?;
    let mut messages = Vec::new();
    for (segment_index, segment) in segments.iter().enumerate() {
        let decoded =
            decode_batch_until_invalid(segment, EMBEDDED_MESSAGE_READ_POLICY).map_err(embedded_decode_error)?;
        messages.extend(decoded.messages);
        if let Some(skipped) = decoded.skipped.into_iter().next() {
            tracing::warn!(
                "stopped at an undecodable message in a local POP response, mq={}, segment={}, record={}, \
                 queue_offset={:?}, unread in this segment={}, later segments={}, error={}",
                queue,
                segment_index,
                skipped.index,
                skipped.queue_offset,
                decoded.unread,
                segments.len() - segment_index - 1,
                skipped.error
            );
            let undecodable = skipped.header.map(|header| StoredMessage {
                topic: header.topic,
                meta: header.meta,
                ..Default::default()
            });
            return Ok((messages, undecodable));
        }
    }
    Ok((messages, None))
}

fn build_broker_config(config: &LocalConfig) -> BrokerConfig {
    let mut broker_config = BrokerConfig::default();
    broker_config.broker_identity.broker_cluster_name = CheetahString::from(config.broker_cluster_name.as_str());
    broker_config.broker_identity.broker_name = CheetahString::from(config.broker_name.as_str());
    broker_config.broker_ip1 = CheetahString::from(config.broker_ip.as_str());
    broker_config.broker_ip2 = Some(CheetahString::from(config.broker_ip.as_str()));
    broker_config.listen_port = u32::from(config.broker_listen_port);
    broker_config.broker_server_config.listen_port = u32::from(config.broker_listen_port);
    broker_config.store_path_root_dir = CheetahString::from(config.store_root_dir.as_str());
    broker_config.namesrv_addr = None;
    broker_config.force_register = false;
    broker_config.skip_pre_online = true;
    broker_config.transfer_msg_by_heap = true;
    broker_config
}

fn convert_topic_message_type(message_type: TopicMessageType) -> ProxyTopicMessageType {
    match message_type {
        TopicMessageType::Unspecified => ProxyTopicMessageType::Unspecified,
        TopicMessageType::Normal => ProxyTopicMessageType::Normal,
        TopicMessageType::Fifo => ProxyTopicMessageType::Fifo,
        TopicMessageType::Delay => ProxyTopicMessageType::Delay,
        TopicMessageType::Transaction => ProxyTopicMessageType::Transaction,
        TopicMessageType::Mixed => ProxyTopicMessageType::Mixed,
        TopicMessageType::Lite => ProxyTopicMessageType::Lite,
        TopicMessageType::Priority => ProxyTopicMessageType::Priority,
    }
}

fn convert_subscription_group(config: Arc<SubscriptionGroupConfig>) -> SubscriptionGroupMetadata {
    SubscriptionGroupMetadata::from(config.as_ref())
}

fn sanitize_thread_component(value: &str) -> String {
    let sanitized: String = value
        .chars()
        .filter(|character| character.is_ascii_alphanumeric() || matches!(character, '_' | '-'))
        .collect();
    if sanitized.is_empty() {
        "local".to_owned()
    } else {
        sanitized
    }
}

#[cfg(test)]
mod tests {
    use std::net::SocketAddr;
    use std::net::TcpListener;
    use std::sync::Arc;
    use std::time::Duration;
    use std::time::Instant;

    use cheetah_string::CheetahString;
    use rocketmq_model::common::attribute::topic_message_type::TopicMessageType;
    use rocketmq_model::common::message::MessageConst;
    use rocketmq_model::common::mix_all;
    use rocketmq_model::message::MessageQueue;
    use rocketmq_model::result::SendResult;
    use rocketmq_model::result::SendStatus;
    use rocketmq_observability::TelemetryHandle;
    use rocketmq_protocol::code::request_code::RequestCode;
    use rocketmq_protocol::code::response_code::ResponseCode;
    use rocketmq_protocol::protocol::header::extra_info_util::ExtraInfoUtil;
    use rocketmq_protocol::protocol::header::message_operation_header::send_message_request_header::SendMessageRequestHeader;
    use rocketmq_protocol::protocol::header::message_operation_header::send_message_response_header::SendMessageResponseHeader;
    use rocketmq_protocol::protocol::header::pop_message_response_header::PopMessageResponseHeader;
    use rocketmq_protocol::protocol::header::pull_message_response_header::PullMessageResponseHeader;
    use rocketmq_protocol::protocol::header::recall_message_request_header::RecallMessageRequestHeader;
    use rocketmq_protocol::protocol::header::view_message_request_header::ViewMessageRequestHeader;
    use rocketmq_protocol::protocol::remoting_command::RemotingCommand;
    use rocketmq_proxy_core::context::ProxyRequestMetadata;
    use rocketmq_proxy_core::ConsumerFilterExpression;
    use rocketmq_proxy_core::ConsumerService;
    use rocketmq_proxy_core::MessageQueueTarget;
    use rocketmq_proxy_core::MessageService;
    use rocketmq_proxy_core::ProxyContext;
    use rocketmq_proxy_core::ProxyError;
    use rocketmq_proxy_core::ProxyMessage;
    use rocketmq_proxy_core::ProxyMessageExt;
    use rocketmq_proxy_core::ProxyRemotingRequestHandler;
    use rocketmq_proxy_core::ProxyTopicMessageType;
    use rocketmq_proxy_core::PullMessageRequest;
    use rocketmq_proxy_core::ReceiveMessageRequest;
    use rocketmq_proxy_core::ReceiveTarget;
    use rocketmq_proxy_core::ResourceIdentity;
    use rocketmq_proxy_core::SendMessageEntry;
    use rocketmq_proxy_core::TransactionResolution;
    use rocketmq_runtime::ShutdownDeadline;
    use rocketmq_transport::api::EmbeddedDispatchResult;
    use rocketmq_transport::api::EmbeddedResponse;
    use rocketmq_transport::api::RemotingResponse;

    use super::attach_pop_receipt_handles;
    use super::broker_operation_error;
    use super::build_local_proxy_producer_group;
    use super::build_pop_request_header;
    use super::build_pull_request_header;
    use super::build_queue_offset_sorted_map;
    use super::build_send_batch_message_request;
    use super::build_send_message_request;
    use super::build_send_result;
    use super::compatible_batch_entries;
    use super::convert_topic_message_type;
    use super::local_long_poll_timeout;
    use super::parse_receipt_handle;
    use super::process_pop_response;
    use super::process_pull_response;
    use super::transaction_resolution_flag;
    use super::validate_local_queue_config;
    use super::ConsumeInitMode;
    use super::LocalBrokerCommandGateway;
    use super::LocalBrokerRemotingAdapter;
    use crate::LocalConfig;
    use rocketmq_protocol::common::message::message_decoder as MessageDecoder;

    #[test]
    fn receipt_handles_without_start_offsets_reuse_extra_info_per_topic_queue() {
        let header = PopMessageResponseHeader {
            pop_time: 1_700_000_000_123,
            invisible_time: 30_000,
            revive_qid: 2,
            ..Default::default()
        };
        // ("TopicA1", 2) and ("TopicA", 12) once shared one formatted cache key.
        let queues = [("TopicA", 1, 5), ("TopicA", 1, 6), ("TopicA1", 2, 7), ("TopicA", 12, 8)];
        let mut messages = queues
            .iter()
            .map(|&(topic, queue_id, queue_offset)| {
                let mut message = ProxyMessageExt {
                    broker_name: "broker-a".into(),
                    queue_id,
                    queue_offset,
                    ..Default::default()
                };
                message.message.set_topic(topic);
                message
            })
            .collect::<Vec<_>>();

        attach_pop_receipt_handles(&mut messages, "TopicA", &"broker-a".into(), &header, false)
            .expect("receipt handles should attach");

        let extra_info = |topic, queue_id, first_offset| {
            ExtraInfoUtil::build_extra_info(first_offset, 1_700_000_000_123, 30_000, 2, topic, "broker-a", queue_id)
        };
        let expected = [
            format!("{} 5", extra_info("TopicA", 1, 5)),
            format!("{} 6", extra_info("TopicA", 1, 5)),
            format!("{} 7", extra_info("TopicA1", 2, 7)),
            format!("{} 8", extra_info("TopicA", 12, 8)),
        ];
        for (message, expected) in messages.iter().zip(expected) {
            assert_eq!(message.property(MessageConst::PROPERTY_POP_CK), Some(expected.as_str()));
            assert_eq!(
                message.property(MessageConst::PROPERTY_FIRST_POP_TIME),
                Some("1700000000123")
            );
            assert_eq!(message.topic().as_str(), "TopicA");
            assert_eq!(message.broker_name.as_str(), "broker-a");
        }
    }

    /// Encodes one stored frame per `(queue_offset, undecodable)` pair in queue 7 of `TopicA`. An
    /// undecodable frame claims a zlib body that is not a zlib stream.
    fn stored_frames(records: &[(i64, bool)]) -> bytes::Bytes {
        let compressed = rocketmq_model::common::sys_flag::message_sys_flag::MessageSysFlag::COMPRESSED_FLAG
            | rocketmq_model::common::sys_flag::message_sys_flag::MessageSysFlag::COMPRESSION_ZLIB_TYPE;
        let mut body = bytes::BytesMut::new();
        for &(queue_offset, bad) in records {
            let message = rocketmq_model::message::StoredMessage {
                topic: "TopicA".into(),
                body: Some(bytes::Bytes::from_static(b"not a zlib stream")),
                meta: rocketmq_model::message::StoreMeta {
                    queue_id: 7,
                    queue_offset,
                    sys_flag: rocketmq_model::message::SysFlag::from_bits(if bad { compressed } else { 0 }),
                    ..Default::default()
                },
                ..Default::default()
            };
            rocketmq_protocol::message::frame::encode_frame(&message, &mut body).expect("message should encode");
        }
        body.freeze()
    }

    fn stored_offsets(messages: Vec<rocketmq_model::message::StoredMessage>) -> Vec<i64> {
        messages.iter().map(|m| m.meta.queue_offset).collect()
    }

    #[test]
    fn local_pull_skips_undecodable_records_and_keeps_their_neighbours() {
        let queue = MessageQueue::from_parts("TopicA", "broker-a", 7);
        let found = |body: bytes::Bytes| {
            embedded_response(
                RemotingCommand::create_response_command_with_code_and_header(
                    ResponseCode::Success,
                    PullMessageResponseHeader {
                        next_begin_offset: 8,
                        min_offset: 0,
                        max_offset: 10,
                        ..Default::default()
                    },
                )
                .set_body(body),
            )
        };

        let plan = process_pull_response(found(stored_frames(&[(5, false), (6, true), (7, false)])), &queue)
            .expect("an undecodable record must not fail the pull");
        assert_eq!(plan.next_offset, 8, "the client moves past the skipped record");
        assert_eq!(
            plan.messages.iter().map(|m| m.queue_offset()).collect::<Vec<_>>(),
            [5, 7]
        );

        let segmented = rocketmq_transport::api::EmbeddedResponseBody::Segments(vec![
            stored_frames(&[(5, false), (6, true)]),
            stored_frames(&[(7, true), (8, false)]),
        ]);
        assert_eq!(
            stored_offsets(super::decode_embedded_pull_messages(segmented, &queue).unwrap()),
            [5, 8]
        );

        let complete = stored_frames(&[(5, false), (6, false)]);
        process_pull_response(found(complete.slice(..complete.len() - 1)), &queue)
            .expect_err("a response whose record sizes are broken still fails");
    }

    #[test]
    fn local_pop_decode_stops_at_the_first_undecodable_record_across_segments() {
        let queue = MessageQueue::from_parts("TopicA", "broker-a", 7);

        let single =
            rocketmq_transport::api::EmbeddedResponseBody::Bytes(stored_frames(&[(5, false), (6, true), (7, false)]));
        let (decoded, undecodable) = super::decode_embedded_pop_messages(single, &queue).unwrap();
        assert_eq!(stored_offsets(decoded), [5]);
        let undecodable = undecodable.expect("the undecodable record keeps its store metadata");
        assert_eq!(undecodable.meta.queue_offset, 6);
        assert_eq!(undecodable.topic.as_str(), "TopicA");
        assert!(undecodable.body.is_none(), "its body could not be decoded");

        let segmented = rocketmq_transport::api::EmbeddedResponseBody::Segments(vec![
            stored_frames(&[(5, false), (6, false)]),
            stored_frames(&[(7, true), (8, false)]),
            stored_frames(&[(9, false)]),
        ]);
        let (decoded, undecodable) = super::decode_embedded_pop_messages(segmented, &queue).unwrap();
        assert_eq!(stored_offsets(decoded), [5, 6]);
        assert_eq!(undecodable.map(|record| record.meta.queue_offset), Some(7));
    }

    /// A found POP response over `stored_frames(records)` whose offset lists cover every record.
    fn found_pop_response(records: &[(i64, bool)]) -> EmbeddedResponse {
        let mut start = String::new();
        ExtraInfoUtil::build_start_offset_info(&mut start, "TopicA", 7, records[0].0);
        let mut offsets = String::new();
        let queue_offsets: Vec<_> = records.iter().map(|&(offset, _)| offset as u64).collect();
        ExtraInfoUtil::build_msg_offset_info(&mut offsets, "TopicA", 7, &queue_offsets);
        embedded_response(
            RemotingCommand::create_response_command_with_code_and_header(
                ResponseCode::Success,
                PopMessageResponseHeader {
                    start_offset_info: Some(start.into()),
                    msg_offset_info: Some(offsets.into()),
                    pop_time: 1000,
                    invisible_time: 5000,
                    revive_qid: 2,
                    ..Default::default()
                },
            )
            .set_body(stored_frames(records)),
        )
    }

    #[test]
    fn local_pop_response_returns_the_undecodable_record_with_its_own_receipt() {
        let queue = MessageQueue::from_parts("TopicA", "broker-a", 7);
        let (plan, undecodable) =
            process_pop_response(found_pop_response(&[(5, false), (6, true), (7, false)]), &queue, false)
                .expect("an undecodable record must not fail the receive");

        assert!(plan.status.is_ok());
        let [delivered] = plan.messages.as_slice() else {
            panic!("only the record before the undecodable one is delivered")
        };
        assert_eq!(delivered.message.queue_offset(), 5);
        let undecodable = undecodable.expect("the undecodable record is handed back to be dead-lettered");
        assert_eq!(undecodable.queue_offset(), 6);
        let expected = ExtraInfoUtil::build_extra_info_with_offset(5, 1000, 5000, 2, "TopicA", "broker-a", 7, 6);
        assert_eq!(
            undecodable.property(MessageConst::PROPERTY_POP_CK),
            Some(expected.as_str()),
            "its receipt must name its own queue offset"
        );

        let lmq = MessageQueue::from_parts("%LMQ%target", "broker-a", 7);
        let (plan, undecodable) = process_pop_response(found_pop_response(&[(5, false), (6, true)]), &lmq, false)
            .expect("an undecodable LMQ record must not fail the receive");
        assert_eq!(plan.messages.len(), 1);
        assert!(
            undecodable.is_none(),
            "an LMQ receipt needs dispatch properties the record does not have"
        );
    }

    #[test]
    fn returned_pop_offsets_are_bound_to_their_queue_and_message_in_each_receipt() {
        let mut messages: Vec<_> = [50, 53]
            .into_iter()
            .map(|queue_offset| ProxyMessageExt {
                message: ProxyMessage::new("TopicA", vec![1]),
                queue_id: 7,
                queue_offset,
                ..ProxyMessageExt::default()
            })
            .collect();
        let mut start = String::new();
        ExtraInfoUtil::build_start_offset_info(&mut start, "TopicA", 7, 49);
        let mut offsets = String::new();
        ExtraInfoUtil::build_msg_offset_info(&mut offsets, "TopicA", 7, &[50, 53]);
        let header = PopMessageResponseHeader {
            start_offset_info: Some(start.into()),
            msg_offset_info: Some(offsets.into()),
            pop_time: 1000,
            invisible_time: 5000,
            revive_qid: 2,
            ..Default::default()
        };
        attach_pop_receipt_handles(&mut messages, "TopicA", &"broker-a".into(), &header, false).unwrap();
        for msg in messages {
            let expected = ExtraInfoUtil::build_extra_info_with_offset(
                49,
                1000,
                5000,
                2,
                "TopicA",
                "broker-a",
                7,
                msg.queue_offset,
            );
            assert_eq!(msg.property(MessageConst::PROPERTY_POP_CK), Some(expected.as_str()));
        }
    }

    #[test]
    fn multi_dispatch_offsets_default_only_for_malformed_properties() {
        let topic = "%LMQ%target";
        for (dispatch, offsets, expected_offset) in [
            ("%LMQ%other", "42", 0_u64),
            ("%LMQ%other,%LMQ%target", "42", 0),
            ("%LMQ%target", "invalid", 0),
            ("%LMQ%target", "-1", 0),
            ("%LMQ%target", "42", 42),
        ] {
            let mut message = ProxyMessageExt::default();
            message.message.set_topic("TopicA");
            message.queue_offset = 9;
            message
                .message
                .put_property(MessageConst::PROPERTY_INNER_MULTI_DISPATCH, dispatch)
                .unwrap();
            message
                .message
                .put_property(MessageConst::PROPERTY_INNER_MULTI_QUEUE_OFFSET, offsets)
                .unwrap();
            let mut messages = vec![message];

            let sorted = build_queue_offset_sorted_map(topic, &messages).expect("malformed offsets must not panic");
            let key = ExtraInfoUtil::get_start_offset_info_map_key(topic, mix_all::LMQ_QUEUE_ID as i64);
            assert_eq!(
                sorted.get(&key).map(Vec::as_slice),
                Some(&[expected_offset][..]),
                "{dispatch}, {offsets}"
            );

            let mut start_offset_info = String::new();
            ExtraInfoUtil::build_start_offset_info(&mut start_offset_info, topic, mix_all::LMQ_QUEUE_ID as i32, 0);
            let mut order_count_info = String::new();
            ExtraInfoUtil::build_queue_offset_order_count_info(
                &mut order_count_info,
                topic,
                mix_all::LMQ_QUEUE_ID as i64,
                expected_offset as i64,
                7,
            );
            let mut msg_offset_info = String::new();
            ExtraInfoUtil::build_msg_offset_info(
                &mut msg_offset_info,
                topic,
                mix_all::LMQ_QUEUE_ID as i32,
                &[expected_offset],
            );
            let header = PopMessageResponseHeader {
                msg_offset_info: Some(msg_offset_info.into()),
                start_offset_info: Some(start_offset_info.into()),
                order_count_info: Some(order_count_info.into()),
                ..Default::default()
            };
            attach_pop_receipt_handles(&mut messages, topic, &"broker-a".into(), &header, true)
                .expect("malformed offsets must still produce a receipt");
            assert_eq!(
                messages[0].reconsume_times(),
                7,
                "the parsed offset must select its order count"
            );
            assert!(messages[0].property(MessageConst::PROPERTY_POP_CK).is_some());
        }
    }

    fn batch_entry(id: &str) -> SendMessageEntry {
        SendMessageEntry {
            topic: ResourceIdentity::new("", "TopicA"),
            client_message_id: id.to_owned(),
            message: ProxyMessage::new("TopicA", id.as_bytes().to_vec()),
            queue_id: None,
            broker_name: None,
        }
    }

    fn test_budget(count: usize, bytes: usize) -> rocketmq_runtime::ResourceBudget {
        rocketmq_runtime::ResourceBudgetTree::new(
            "test",
            rocketmq_runtime::BudgetLimit::new(count, bytes, rocketmq_runtime::FullPolicy::Reject),
        )
        .unwrap()
        .root()
    }

    /// The same budget for commands and long polls.
    fn test_budgets(budget: rocketmq_runtime::ResourceBudget) -> super::LocalCommandBudgets {
        super::LocalCommandBudgets {
            commands: budget.clone(),
            long_polls: budget,
        }
    }

    #[test]
    fn compatible_entries_build_one_local_batch_request() {
        let mut entries = vec![batch_entry("a"), batch_entry("b")];
        assert!(compatible_batch_entries(&entries));

        let command =
            build_send_batch_message_request(&"broker-a".into(), "group-a", &mut entries).expect("batch command");
        assert_eq!(RequestCode::from(command.code()), RequestCode::SendBatchMessage);
        let header = command
            .decode_command_custom_header::<SendMessageRequestHeader>()
            .expect("batch header");
        assert_eq!(header.batch, Some(true));
        assert!(command.body().is_some_and(|body| !body.is_empty()));

        let mut fifo = vec![batch_entry("a"), batch_entry("b")];
        fifo[0]
            .message
            .put_property(MessageConst::PROPERTY_SHARDING_KEY, "group")
            .unwrap();
        assert!(!compatible_batch_entries(&fifo));
    }

    #[test]
    fn local_batch_result_preserves_per_entry_ids_and_offsets() {
        let entries = vec![batch_entry("client-a"), batch_entry("client-b")];
        let result = SendResult::new(
            SendStatus::SendOk,
            Some(CheetahString::from("client-a,client-b")),
            Some("broker-a,broker-b".to_owned()),
            None,
            8,
        );

        let split = super::SendMessageResultEntry::from_batch(result, &entries);

        assert_eq!(split.len(), 2);
        assert_eq!(
            split[0].send_result.as_ref().expect("first").msg_id.as_deref(),
            Some("client-a")
        );
        assert_eq!(split[1].send_result.as_ref().expect("second").queue_offset, 9);
        assert_eq!(
            split[0].send_result.as_ref().unwrap().offset_msg_id.as_deref(),
            Some("broker-a")
        );
        assert_eq!(
            split[1].send_result.as_ref().unwrap().offset_msg_id.as_deref(),
            Some("broker-b")
        );
    }

    /// Serializes tests that start a real embedded Broker.
    ///
    /// The embedded message store binds the default HA listener port, so two
    /// embedded Brokers cannot run at the same time.
    static EMBEDDED_BROKER: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

    /// Picks a Broker listen port whose fast listener (`port - 2`) is free too.
    fn available_local_broker_port() -> u16 {
        loop {
            let listener = TcpListener::bind(("127.0.0.1", 0)).expect("reserve an ephemeral broker port");
            let port = listener.local_addr().expect("read ephemeral broker port").port();
            if port > 2
                && port != 10_912
                && port.checked_sub(2) != Some(10_912)
                && TcpListener::bind(("0.0.0.0", port - 2)).is_ok()
            {
                return port;
            }
        }
    }

    fn embedded_response(mut command: RemotingCommand) -> EmbeddedResponse {
        command
            .try_make_custom_header_to_net()
            .expect("materialize Broker response header");
        RemotingResponse::from_command(command)
            .expect("build embedded Broker response")
            .into_embedded_response()
    }

    #[test]
    fn topic_message_type_conversion_maps_lite_topics() {
        assert_eq!(
            convert_topic_message_type(TopicMessageType::Lite),
            ProxyTopicMessageType::Lite
        );
        assert_eq!(
            convert_topic_message_type(TopicMessageType::Priority),
            ProxyTopicMessageType::Priority
        );
    }

    #[test]
    fn broker_operation_error_is_normalized_once_and_redacts_remote_remark() {
        const PRIVATE_REMARK: &str = "token=secret\r\nC:\\private\\broker.log";
        let response =
            RemotingCommand::create_response_command_with_code_remark(ResponseCode::SystemError, PRIVATE_REMARK);

        let error = broker_operation_error("queryAssignment", &response);

        let ProxyError::BrokerResponse(error) = error else {
            panic!("expected normalized BrokerResponse error");
        };
        assert_eq!(error.descriptor(), &rocketmq_error::PROXY_BROKER_RESPONSE_FAILED);
        let public = error.public_view().expect("valid public Broker response view");
        assert_eq!(public.message(), "Broker response failed");
        assert_eq!(public.fields().count(), 0);
        assert!(!public.message().contains(PRIVATE_REMARK));
        assert!(!error.to_string().contains(PRIVATE_REMARK));

        assert!(
            std::error::Error::source(&error).is_some(),
            "retain typed broker response source"
        );
    }

    #[test]
    fn headerless_broker_failures_normalize_before_business_header_decoding() {
        let send_response = embedded_response(RemotingCommand::create_response_command_with_code_remark(
            ResponseCode::TopicNotExist,
            "private send failure",
        ));
        let send_error = build_send_result(
            ResourceIdentity::new("", "TopicA"),
            &CheetahString::from("broker-a"),
            send_response,
        )
        .expect_err("failure response must not require a send header");
        let ProxyError::BrokerResponse(send_error) = send_error else {
            panic!("send failure must use the normalized Broker response");
        };
        assert_eq!(send_error.descriptor(), &rocketmq_error::PROXY_BROKER_TOPIC_NOT_FOUND);

        let pull_response = embedded_response(RemotingCommand::create_response_command_with_code_remark(
            ResponseCode::NoPermission,
            "private pull failure",
        ));
        let pull_error = process_pull_response(pull_response, &MessageQueue::from_parts("TopicA", "broker-a", 0))
            .expect_err("failure response must not require a pull header");
        let ProxyError::BrokerResponse(pull_error) = pull_error else {
            panic!("pull failure must use the normalized Broker response");
        };
        assert_eq!(pull_error.descriptor(), &rocketmq_error::PROXY_BROKER_PERMISSION_DENIED);
    }

    #[test]
    fn local_send_business_response_codes_remain_send_outcomes() {
        for (response_code, expected_status) in [
            (ResponseCode::Success, SendStatus::SendOk),
            (ResponseCode::FlushDiskTimeout, SendStatus::FlushDiskTimeout),
            (ResponseCode::FlushSlaveTimeout, SendStatus::FlushSlaveTimeout),
            (ResponseCode::SlaveNotAvailable, SendStatus::SlaveNotAvailable),
        ] {
            let response = embedded_response(RemotingCommand::create_response_command_with_code_and_header(
                response_code,
                SendMessageResponseHeader::new(CheetahString::from("message-id"), 2, 7, None, None, None),
            ));

            let result = build_send_result(
                ResourceIdentity::new("", "TopicA"),
                &CheetahString::from("broker-a"),
                response,
            )
            .expect("business send response remains a normal outcome");

            assert_eq!(result.send_status, expected_status);
        }
    }

    #[test]
    fn local_receive_business_response_codes_remain_receive_outcomes() {
        for (response_code, expected_code) in [
            (
                ResponseCode::PullNotFound,
                rocketmq_proxy_core::proto::v2::Code::MessageNotFound,
            ),
            (
                ResponseCode::PollingFull,
                rocketmq_proxy_core::proto::v2::Code::TooManyRequests,
            ),
            (
                ResponseCode::PollingTimeout,
                rocketmq_proxy_core::proto::v2::Code::MessageNotFound,
            ),
        ] {
            let response = embedded_response(RemotingCommand::create_response_command_with_code(response_code));

            let (result, undecodable) =
                process_pop_response(response, &MessageQueue::from_parts("TopicA", "broker-a", 0), false)
                    .expect("business receive response remains a normal outcome");

            assert_eq!(result.status.code(), expected_code as i32);
            assert!(undecodable.is_none());
        }
    }

    #[test]
    fn local_pull_business_response_codes_remain_pull_outcomes() {
        for (response_code, expected_code) in [
            (
                ResponseCode::PullNotFound,
                rocketmq_proxy_core::proto::v2::Code::MessageNotFound,
            ),
            (
                ResponseCode::PullRetryImmediately,
                rocketmq_proxy_core::proto::v2::Code::MessageNotFound,
            ),
            (
                ResponseCode::PullOffsetMoved,
                rocketmq_proxy_core::proto::v2::Code::IllegalOffset,
            ),
        ] {
            let response = embedded_response(RemotingCommand::create_response_command_with_code_and_header(
                response_code,
                PullMessageResponseHeader {
                    suggest_which_broker_id: 0,
                    next_begin_offset: 7,
                    min_offset: 1,
                    max_offset: 11,
                    ..Default::default()
                },
            ));

            let result = process_pull_response(response, &MessageQueue::from_parts("TopicA", "broker-a", 0))
                .expect("business pull response remains a normal outcome");

            assert_eq!(result.status.code(), expected_code as i32);
            assert_eq!(result.next_offset, 7);
            assert!(result.messages.is_empty());
        }
    }

    #[test]
    fn local_send_request_preserves_core_message_contract() {
        let mut message = ProxyMessage::default();
        message.set_topic("TopicA");
        message.set_body(Some(vec![1, 2, 3]));
        message.set_flag(7);
        message.put_property("key", "value").unwrap();
        let mut entry = SendMessageEntry {
            topic: ResourceIdentity::new("", "TopicA"),
            client_message_id: "client-message-id".to_owned(),
            message,
            queue_id: Some(2),
            broker_name: None,
        };

        let command = build_send_message_request(&CheetahString::from("broker-a"), "producer-a", &mut entry)
            .expect("build local send request");
        let header = command
            .decode_command_custom_header::<SendMessageRequestHeader>()
            .expect("decode local send header");

        assert_eq!(header.topic.as_str(), "TopicA");
        assert_eq!(header.producer_group.as_str(), "producer-a");
        assert_eq!(header.queue_id, 2);
        assert_eq!(command.body().map(|body| body.as_ref()), Some(&[1, 2, 3][..]));
        assert_eq!(
            command.body().map(|body| body.as_ptr()),
            entry.message.body_bytes().map(|body| body.as_ptr()),
            "the request shares the message body instead of copying it"
        );
    }

    #[test]
    fn local_pop_and_pull_requests_preserve_consumer_contracts() {
        let receive = ReceiveMessageRequest {
            group: ResourceIdentity::new("", "group-a"),
            target: ReceiveTarget {
                topic: ResourceIdentity::new("", "TopicA"),
                queue_id: 3,
                broker_name: Some("broker-a".to_owned()),
                broker_addr: None,
                fifo: true,
            },
            filter_expression: ConsumerFilterExpression {
                expression_type: "TAG".to_owned(),
                expression: "green".to_owned(),
            },
            batch_size: 16,
            invisible_duration: Duration::from_secs(30),
            auto_renew: false,
            long_polling_timeout: Duration::from_secs(2),
            attempt_id: Some("attempt-a".to_owned()),
        };
        let pop = build_pop_request_header("broker-a", &receive);
        assert_eq!(pop.consumer_group.as_str(), "group-a");
        assert_eq!(pop.topic.as_str(), "TopicA");
        assert_eq!(pop.queue_id, 3);
        assert_eq!(pop.max_msg_nums, 16);
        assert_eq!(pop.order, Some(true));
        assert_eq!(pop.init_mode, ConsumeInitMode::MAX);

        let pull = PullMessageRequest {
            group: receive.group.clone(),
            target: MessageQueueTarget {
                topic: receive.target.topic.clone(),
                queue_id: receive.target.queue_id,
                broker_name: receive.target.broker_name.clone(),
                broker_addr: None,
            },
            offset: 41,
            batch_size: 8,
            filter_expression: receive.filter_expression,
            long_polling_timeout: Duration::from_secs(1),
        };
        let pull = build_pull_request_header("broker-a", &pull);
        assert_eq!(pull.consumer_group.as_str(), "group-a");
        assert_eq!(pull.topic.as_str(), "TopicA");
        assert_eq!(pull.queue_id, 3);
        assert_eq!(pull.queue_offset, 41);
        assert_eq!(pull.max_msg_nums, 8);
    }

    #[test]
    fn local_ack_receipt_and_transaction_contracts_are_adapter_owned() {
        let broker_name = CheetahString::from("broker-a");
        let handle = ExtraInfoUtil::build_extra_info_with_offset(9, 10, 30_000, 0, "TopicA", &broker_name, 4, 9);
        let parsed = parse_receipt_handle(&handle, "TopicA", "group-a").expect("parse local receipt handle");
        assert_eq!(parsed.broker_name.as_str(), "broker-a");
        assert_eq!(parsed.topic.as_str(), "TopicA");
        assert_eq!(parsed.queue_offset, 9);

        assert_eq!(
            build_local_proxy_producer_group(Some("client@a"), "request-a"),
            "PROXY_SEND-clienta"
        );
        assert_ne!(
            transaction_resolution_flag(TransactionResolution::Commit),
            transaction_resolution_flag(TransactionResolution::Rollback)
        );
    }

    #[test]
    fn local_long_poll_timeout_adds_margin_without_extending_the_caller_deadline() {
        assert_eq!(
            local_long_poll_timeout(Duration::from_secs(15), None),
            Duration::from_millis(15_500)
        );
        assert_eq!(
            local_long_poll_timeout(Duration::from_secs(15), Some(Duration::from_secs(10))),
            Duration::from_secs(10)
        );
        assert_eq!(
            local_long_poll_timeout(Duration::from_secs(15), Some(Duration::from_secs(20))),
            Duration::from_millis(15_500)
        );
    }

    #[test]
    fn local_execution_config_rejects_invalid_concurrency_limits() {
        let cases = [
            LocalConfig {
                control_reserve: 0,
                ..LocalConfig::default()
            },
            LocalConfig {
                io_max_inflight: 2,
                control_reserve: 2,
                ..LocalConfig::default()
            },
            LocalConfig {
                long_poll_max_inflight: 0,
                ..LocalConfig::default()
            },
            LocalConfig {
                execution_lane_idle_timeout_millis: 0,
                ..LocalConfig::default()
            },
        ];

        for config in cases {
            assert!(matches!(
                validate_local_queue_config(&config),
                Err(ProxyError::Transport { .. })
            ));
        }
    }

    #[tokio::test]
    async fn local_command_queue_is_bounded_by_count_and_bytes() {
        let _embedded_broker = EMBEDDED_BROKER.lock().await;
        let runtime =
            rocketmq_runtime::RuntimeContext::try_from_current("proxy-local-queue-test").expect("test runtime context");
        let service = runtime.service_context("proxy-local-queue-test.service");
        let store = tempfile::tempdir().expect("create local Broker store directory");
        let config = LocalConfig {
            command_queue_capacity: 7,
            command_queue_max_bytes: 4096,
            broker_listen_port: available_local_broker_port(),
            store_root_dir: store.path().to_string_lossy().into_owned(),
            ..LocalConfig::default()
        };
        let client = LocalBrokerCommandGateway::new(config, &service, TelemetryHandle::noop())
            .expect("managed local client builds");
        assert_eq!(client.sender.max_capacity(), 14, "room for both budgets");

        let error = client
            .query_route(ResourceIdentity::new("", "x".repeat(4096)))
            .await
            .expect_err("request exceeding the queue byte budget must be rejected");
        assert!(matches!(
            error,
            ProxyError::TooManyRequests {
                resource: "local broker command queue"
            }
        ));

        client
            .shutdown_until(ShutdownDeadline::after(Duration::from_secs(5)))
            .await
            .expect("embedded Broker should stop before its owner scope closes");
        let report = service.task_group().shutdown(Duration::from_secs(5)).await;
        assert!(report.is_healthy(), "{}", report.to_json());
    }

    #[test]
    fn local_command_queue_rejects_count_overload_immediately() {
        let (sender, _receiver) = tokio::sync::mpsc::channel(1);
        let client = LocalBrokerCommandGateway {
            sender,
            budgets: test_budgets(test_budget(1, 4096)),
            rejected: Arc::new(std::sync::atomic::AtomicU64::new(0)),
            broker_name: "broker-a".to_owned(),
            context_deadline: None,
            client_addr: None,
            cancellation: tokio_util::sync::CancellationToken::new(),
            worker_shutdown: None,
        };
        let _first_reply = client
            .enqueue(|reply| super::LocalBrokerCommand::QueryRoute {
                topic: ResourceIdentity::new("", "TopicA"),
                reply,
            })
            .expect("first command should consume the count slot");
        let error = client
            .enqueue(|reply| super::LocalBrokerCommand::QueryRoute {
                topic: ResourceIdentity::new("", "TopicB"),
                reply,
            })
            .expect_err("second command must be rejected without waiting for capacity");

        assert!(matches!(
            error,
            ProxyError::TooManyRequests {
                resource: "local broker command queue"
            }
        ));
    }

    #[tokio::test]
    async fn raw_command_backend_enqueues_only_one_dispatch() {
        let (sender, mut receiver) = tokio::sync::mpsc::channel(1);
        let client = LocalBrokerCommandGateway {
            sender,
            budgets: test_budgets(test_budget(1, 4096)),
            rejected: Arc::new(std::sync::atomic::AtomicU64::new(0)),
            broker_name: "broker-a".to_owned(),
            context_deadline: None,
            client_addr: None,
            cancellation: tokio_util::sync::CancellationToken::new(),
            worker_shutdown: None,
        };
        let backend = LocalBrokerRemotingAdapter::new(client);
        let request = RemotingCommand::create_remoting_command(RequestCode::GetBrokerConfig).set_opaque(9_852);

        let call = tokio::spawn(async move { backend.process(request).await });
        let queued = receiver
            .recv()
            .await
            .expect("raw-command backend must enqueue local work");
        match queued.command {
            super::LocalBrokerCommand::ProcessRemoting {
                request,
                timeout,
                reply,
                ..
            } => {
                assert_eq!(RequestCode::from(request.code()), RequestCode::GetBrokerConfig);
                assert_eq!(request.opaque(), 9_852);
                assert_eq!(timeout, Duration::from_secs(3));
                let response = RemotingResponse::command(
                    RemotingCommand::create_response_command_with_code(ResponseCode::Success)
                        .set_opaque(request.opaque())
                        .mark_response_type(),
                )
                .map(EmbeddedDispatchResult::Reply)
                .expect("valid embedded response");
                assert!(
                    reply.send(Ok(response)).is_ok(),
                    "backend call must own the reply receiver"
                );
            }
            _ => panic!("raw-command backend enqueued an unrelated command"),
        }

        let response = call.await.expect("backend task joins").expect("backend succeeds");
        let EmbeddedDispatchResult::Reply(response) = response else {
            panic!("backend must return a reply plan")
        };
        assert_eq!(ResponseCode::from(response.response_code()), ResponseCode::Success);
    }

    #[tokio::test]
    async fn client_api_preserves_timeout_and_identity() {
        let (sender, mut receiver) = tokio::sync::mpsc::channel(1);
        let client = LocalBrokerCommandGateway {
            sender,
            budgets: test_budgets(test_budget(1, 4096)),
            rejected: Arc::new(std::sync::atomic::AtomicU64::new(0)),
            broker_name: "broker-a".to_owned(),
            context_deadline: None,
            client_addr: None,
            cancellation: tokio_util::sync::CancellationToken::new(),
            worker_shutdown: None,
        };
        let request = RemotingCommand::create_remoting_command(RequestCode::GetBrokerConfig).set_opaque(9_857);

        let call = tokio::spawn(async move {
            client
                .process_remoting_with_timeout(request, Duration::from_millis(275))
                .await
        });
        let queued = receiver.recv().await.expect("client API must enqueue local work");
        match queued.command {
            super::LocalBrokerCommand::ProcessRemoting {
                request,
                timeout,
                reply,
                ..
            } => {
                assert_eq!(RequestCode::from(request.code()), RequestCode::GetBrokerConfig);
                assert_eq!(request.opaque(), 9_857);
                assert_eq!(timeout, Duration::from_millis(275));
                let response = RemotingResponse::command(
                    RemotingCommand::create_response_command_with_code(ResponseCode::Success)
                        .set_opaque(request.opaque())
                        .mark_response_type(),
                )
                .map(EmbeddedDispatchResult::Reply)
                .expect("valid embedded response");
                assert!(
                    reply.send(Ok(response)).is_ok(),
                    "client call must own the reply receiver"
                );
            }
            _ => panic!("client API enqueued an unrelated command"),
        }

        let response = call.await.expect("client task joins").expect("client call succeeds");
        let EmbeddedDispatchResult::Reply(response) = response else {
            panic!("client must return a reply plan")
        };
        assert_eq!(ResponseCode::from(response.response_code()), ResponseCode::Success);
    }

    #[test]
    fn local_command_queue_rejects_expired_entries() {
        let (reply, mut receiver) = tokio::sync::oneshot::channel();
        let permit = test_budget(1, 1).try_acquire_data(1).unwrap();
        let enqueued_at = Instant::now();
        let queued = super::QueuedLocalBrokerCommand {
            command: super::LocalBrokerCommand::QueryRoute {
                topic: ResourceIdentity::new("", "TopicA"),
                reply,
            },
            enqueued_at,
            control: super::RequestControl::new(
                Instant::now(),
                None,
                None,
                &tokio_util::sync::CancellationToken::new(),
            )
            .unwrap(),
            _permit: permit,
        };

        assert!(queued.is_expired(enqueued_at + Duration::from_millis(11), Duration::from_millis(10)));
        queued.command.reject_overload();
        assert!(matches!(
            receiver
                .try_recv()
                .expect("expired command must receive an overload reply"),
            Err(ProxyError::TooManyRequests {
                resource: "local broker command queue"
            })
        ));
    }

    #[tokio::test]
    async fn embedded_broker_configuration_is_validated_before_worker_spawn() {
        let runtime = rocketmq_runtime::RuntimeContext::try_from_current("proxy-local-config-test")
            .expect("test runtime context");
        let service = runtime.service_context("proxy-local-config-test.service");
        let store = tempfile::tempdir().expect("create local Broker store directory");
        let config = LocalConfig {
            broker_ip: "invalid host!".to_owned(),
            broker_listen_port: available_local_broker_port(),
            store_root_dir: store.path().to_string_lossy().into_owned(),
            ..LocalConfig::default()
        };

        match LocalBrokerCommandGateway::new(config, &service, TelemetryHandle::noop()) {
            Err(error) if error.descriptor() == &rocketmq_error::CORE_CONFIGURATION_INVALID => {}
            Err(error) => panic!("unexpected error: {error}"),
            Ok(_) => panic!("invalid embedded broker configuration must be rejected"),
        }
        assert_eq!(service.task_group().component_count(), 0);
    }

    #[tokio::test]
    async fn embedded_local_readiness_tracks_started_worker_and_shutdown() {
        let _embedded_broker = EMBEDDED_BROKER.lock().await;
        let runtime =
            rocketmq_runtime::RuntimeContext::try_from_current("proxy-local-test").expect("test runtime context");
        let service = runtime.service_context("proxy-local-test.service");
        let store = tempfile::tempdir().expect("create local Broker store directory");
        let config = LocalConfig {
            broker_listen_port: available_local_broker_port(),
            store_root_dir: store.path().to_string_lossy().into_owned(),
            ..LocalConfig::default()
        };
        let client = LocalBrokerCommandGateway::new(config, &service, TelemetryHandle::noop())
            .expect("managed local client builds");
        assert_eq!(service.task_group().task_count(), 0);
        assert_eq!(service.task_group().component_count(), 1);

        tokio::time::timeout(Duration::from_secs(15), client.readiness_check())
            .await
            .expect("embedded startup must remain bounded")
            .expect("started embedded Broker must have a writable Store");
        let deadline = ShutdownDeadline::after(Duration::from_secs(5));
        client
            .shutdown_until(deadline)
            .await
            .expect("embedded Broker should stop before its owner scope closes");
        let report = service.task_group().shutdown_until(deadline).await;
        assert!(report.is_healthy(), "{}", report.to_json());
        assert_eq!(service.task_group().task_count(), 0);
        assert!(client.readiness_check().await.is_err());
    }

    /// A started Proxy-local gateway around a real embedded Broker.
    struct EmbeddedLocalBroker {
        service: rocketmq_runtime::ChildServiceContext,
        client: LocalBrokerCommandGateway,
        _store: tempfile::TempDir,
        _exclusive: tokio::sync::MutexGuard<'static, ()>,
    }

    impl EmbeddedLocalBroker {
        async fn start(name: &'static str) -> Self {
            let exclusive = EMBEDDED_BROKER.lock().await;
            let runtime = rocketmq_runtime::RuntimeContext::try_from_current(name).expect("test runtime context");
            let service = runtime.service_context(
                rocketmq_runtime::ScopeId::try_new(format!("{name}.service"))
                    .expect("embedded Broker test contexts use the fixed .service suffix"),
            );
            let store = tempfile::tempdir().expect("create local Broker store directory");
            let config = LocalConfig {
                broker_listen_port: available_local_broker_port(),
                store_root_dir: store.path().to_string_lossy().into_owned(),
                ..LocalConfig::default()
            };
            let client = LocalBrokerCommandGateway::new(config, &service, TelemetryHandle::noop())
                .expect("managed local client builds");
            tokio::time::timeout(Duration::from_secs(15), client.readiness_check())
                .await
                .expect("embedded startup must remain bounded")
                .expect("started embedded Broker must have a writable Store");
            Self {
                service,
                client,
                _store: store,
                _exclusive: exclusive,
            }
        }

        /// Stops the Broker; the lock is released only after its listeners close.
        async fn shutdown(self) {
            let deadline = ShutdownDeadline::after(Duration::from_secs(5));
            self.client
                .shutdown_until(deadline)
                .await
                .expect("embedded Broker should stop before its owner scope closes");
            let report = self.service.task_group().shutdown_until(deadline).await;
            assert!(report.is_healthy(), "{}", report.to_json());
        }

        /// Reads the stored message back by its commit log message id and
        /// returns the born host the Broker persisted.
        async fn stored_born_host(&self, topic: &str, message_id: &str) -> SocketAddr {
            let message_id =
                MessageDecoder::decode_message_id(&CheetahString::from(message_id)).expect("Broker message id decodes");
            let header = ViewMessageRequestHeader {
                topic: Some(CheetahString::from(topic)),
                offset: message_id.offset,
            };
            let response = self
                .client
                .process_embedded_response(RemotingCommand::create_request_command(
                    RequestCode::ViewMessageById,
                    header,
                ))
                .await
                .expect("embedded view request completes");
            assert_eq!(ResponseCode::from(response.response_code()), ResponseCode::Success);
            let body = super::embedded_contiguous_body(response.body())
                .expect("view response body is contiguous")
                .expect("view response carries the message");
            let body = bytes::Bytes::copy_from_slice(body);
            rocketmq_protocol::message::frame::FrameView::parse(&body)
                .expect("stored message decodes")
                .meta()
                .born_host
                .into()
        }
    }

    fn client_context(rpc_name: &'static str, remote_addr: Option<SocketAddr>) -> ProxyContext {
        ProxyContext::from_metadata(
            rpc_name,
            ProxyRequestMetadata {
                request_id: format!("{rpc_name}-request"),
                remote_addr: remote_addr.map(|addr| addr.to_string()),
                local_addr: None,
                client_id: Some("embedded-client".to_owned()),
                language: None,
                client_version: None,
                namespace: None,
                connection_id: None,
                deadline_at: None,
                received_at: Instant::now(),
            },
        )
    }

    fn send_request(topic: &str, messages: Vec<ProxyMessage>) -> super::SendMessageRequest {
        super::SendMessageRequest {
            messages: messages
                .into_iter()
                .enumerate()
                .map(|(index, message)| SendMessageEntry {
                    topic: ResourceIdentity::new("", topic),
                    client_message_id: format!("client-message-{index}"),
                    message,
                    queue_id: Some(0),
                    broker_name: None,
                })
                .collect(),
            timeout: Some(Duration::from_secs(3)),
            validate_message_type: false,
        }
    }

    fn sent(entry: &super::SendMessageResultEntry) -> &SendResult {
        let result = entry
            .send_result
            .as_ref()
            .unwrap_or_else(|| panic!("embedded send must succeed: {:?}", entry.status));
        assert_eq!(result.send_status, SendStatus::SendOk);
        result
    }

    fn embedded_pop_request(topic: &str, group: &str, broker: &str) -> ReceiveMessageRequest {
        ReceiveMessageRequest {
            group: ResourceIdentity::new("", group),
            target: ReceiveTarget {
                topic: ResourceIdentity::new("", topic),
                broker_name: Some(broker.to_owned()),
                queue_id: 0,
                broker_addr: None,
                fifo: false,
            },
            filter_expression: ConsumerFilterExpression {
                expression_type: "TAG".into(),
                expression: "*".into(),
            },
            batch_size: 1,
            invisible_duration: Duration::from_secs(15),
            auto_renew: false,
            long_polling_timeout: Duration::from_secs(5),
            attempt_id: None,
        }
    }

    #[tokio::test]
    async fn embedded_pop_waits_for_an_arrival_and_acknowledges_its_handle() {
        const TOPIC: &str = "EmbeddedPopTopic";
        let broker = EmbeddedLocalBroker::start("proxy-local-embedded-pop").await;
        let messages = super::LocalMessageService::new(broker.client.clone());
        let consumer = super::LocalConsumerService::new(broker.client.clone());
        let client: SocketAddr = "198.51.100.40:51001".parse().unwrap();
        let context = client_context("ReceiveMessage", Some(client));
        let mut seed = send_request(TOPIC, vec![ProxyMessage::new(TOPIC, b"other queue".to_vec())]);
        seed.messages[0].queue_id = Some(1);
        sent(&messages.send_message(&context, &seed).await.unwrap()[0]);

        let mut request = embedded_pop_request(TOPIC, "EmbeddedPopGroup", "wrong-broker");
        assert!(consumer.receive_message(&context, &request).await.is_err());
        request.target.broker_name = Some(broker.client.broker_name().to_owned());
        assert!(consumer
            .receive_message(&client_context("ReceiveMessage", None), &request)
            .await
            .is_err());

        // A client may leave while its POP is outstanding. A successor for the same
        // group and queue must be able to claim the next arrival with its own request.
        let mut cancelled = consumer.receive_message(&context, &request);
        assert!(tokio::time::timeout(Duration::from_millis(100), &mut cancelled)
            .await
            .is_err());
        drop(cancelled);
        let mut receive = consumer.receive_message(&context, &request);
        assert!(tokio::time::timeout(Duration::from_millis(100), &mut receive)
            .await
            .is_err());
        let mut message = ProxyMessage::new(TOPIC, b"arrives during POP".to_vec());
        message.put_property("custom", "value").unwrap();
        let sends = messages
            .send_message(&context, &send_request(TOPIC, vec![message]))
            .await
            .unwrap();
        let stored = sent(&sends[0]);
        let plan = receive.await.expect("suspended POP completes on arrival");
        assert!(plan.status.is_ok(), "{:?}", plan.status);
        assert_eq!(plan.messages.len(), 1);
        let received = &plan.messages[0].message;
        assert_eq!(received.msg_id(), stored.offset_msg_id.as_deref().unwrap());
        assert_eq!(received.queue_offset(), stored.queue_offset as i64);
        assert_eq!(received.queue_id(), 0);
        assert_eq!(received.broker_name(), broker.client.broker_name());
        assert_eq!(received.body(), Some(&b"arrives during POP"[..]));
        assert_eq!(received.property("custom"), Some("value"));
        let receipt = received.property(MessageConst::PROPERTY_POP_CK).unwrap().to_owned();
        let acknowledgments = consumer
            .ack_message(
                &context,
                &super::AckMessageRequest {
                    topic: request.target.topic.clone(),
                    group: request.group.clone(),
                    entries: vec![rocketmq_proxy_core::AckMessageEntry {
                        message_id: received.msg_id().to_owned(),
                        receipt_handle: receipt.clone(),
                        lite_topic: None,
                    }],
                },
            )
            .await
            .unwrap();
        assert_eq!(acknowledgments.len(), 1);
        assert!(acknowledgments[0].status.is_ok(), "{:?}", acknowledgments[0].status);
        assert_eq!(acknowledgments[0].receipt_handle, receipt);

        request.long_polling_timeout = Duration::from_millis(200);
        let empty = consumer.receive_message(&context, &request).await.unwrap();
        assert_eq!(
            empty.status.code(),
            rocketmq_proxy_core::proto::v2::Code::MessageNotFound as i32
        );
        assert!(empty.messages.is_empty());
        broker.shutdown().await;
    }

    #[tokio::test]
    async fn embedded_idle_receives_of_one_group_wait_together() {
        const TOPIC: &str = "EmbeddedIdleTopic";
        let broker = EmbeddedLocalBroker::start("proxy-local-embedded-idle").await;
        let messages = super::LocalMessageService::new(broker.client.clone());
        let consumer = super::LocalConsumerService::new(broker.client.clone());
        let context = client_context("ReceiveMessage", Some("198.51.100.41:51002".parse().unwrap()));
        let mut seed = send_request(TOPIC, vec![ProxyMessage::new(TOPIC, b"other queue".to_vec())]);
        seed.messages[0].queue_id = Some(1);
        sent(&messages.send_message(&context, &seed).await.unwrap()[0]);

        // Longer than a command may stay in the queue: a receive that waited for the others
        // would be rejected as overload.
        let mut request = embedded_pop_request(TOPIC, "EmbeddedIdleGroup", broker.client.broker_name());
        request.long_polling_timeout = Duration::from_millis(1_500);
        let started = Instant::now();
        let receive = || consumer.receive_message(&context, &request);
        let (first, second, third, fourth) = tokio::join!(receive(), receive(), receive(), receive());
        for plan in [first, second, third, fourth] {
            assert_eq!(
                plan.expect("an idle receive ends without an error").status.code(),
                rocketmq_proxy_core::proto::v2::Code::MessageNotFound as i32
            );
        }
        assert!(started.elapsed() < Duration::from_secs(4), "{:?}", started.elapsed());
        assert_eq!(broker.client.budgets.commands.snapshot().current_count, 0);
        assert_eq!(broker.client.budgets.long_polls.snapshot().current_count, 0);
        broker.shutdown().await;
    }

    #[tokio::test]
    async fn an_ordered_receive_gets_the_next_message_when_the_previous_one_is_acknowledged() {
        const TOPIC: &str = "EmbeddedOrderedTopic";
        const GROUP: &str = "EmbeddedOrderedGroup";
        let broker = EmbeddedLocalBroker::start("proxy-local-embedded-ordered").await;
        let messages = super::LocalMessageService::new(broker.client.clone());
        let consumer = super::LocalConsumerService::new(broker.client.clone());
        let context = client_context("ReceiveMessage", Some("198.51.100.42:51003".parse().unwrap()));
        for body in [b"first", b"other"] {
            let message = ProxyMessage::new(TOPIC, body.to_vec());
            sent(
                &messages
                    .send_message(&context, &send_request(TOPIC, vec![message]))
                    .await
                    .unwrap()[0],
            );
        }
        let mut request = embedded_pop_request(TOPIC, GROUP, broker.client.broker_name());
        request.target.fifo = true;
        request.long_polling_timeout = Duration::from_secs(8);
        let first = consumer.receive_message(&context, &request).await.unwrap();
        let [first] = first.messages.as_slice() else {
            panic!("the first ordered receive returns one message")
        };

        let mut next = consumer.receive_message(&context, &request);
        assert!(
            tokio::time::timeout(Duration::from_millis(200), &mut next)
                .await
                .is_err(),
            "the queue stays closed until the acknowledgment"
        );
        let acknowledged = Instant::now();
        let acknowledgments = consumer
            .ack_message(
                &context,
                &super::AckMessageRequest {
                    topic: request.target.topic.clone(),
                    group: request.group.clone(),
                    entries: vec![rocketmq_proxy_core::AckMessageEntry {
                        message_id: first.message.msg_id().to_owned(),
                        receipt_handle: first
                            .message
                            .property(MessageConst::PROPERTY_POP_CK)
                            .unwrap()
                            .to_owned(),
                        lite_topic: None,
                    }],
                },
            )
            .await
            .unwrap();
        assert!(acknowledgments[0].status.is_ok(), "{:?}", acknowledgments[0].status);
        let next = next.await.unwrap();
        assert_eq!(next.messages.len(), 1, "{:?}", next.status);
        assert_eq!(next.messages[0].message.body(), Some(&b"other"[..]));
        assert!(
            acknowledged.elapsed() < Duration::from_secs(4),
            "{:?}",
            acknowledged.elapsed()
        );
        broker.shutdown().await;
    }

    #[test]
    fn waiting_receives_leave_the_command_queue_to_other_commands() {
        let config = LocalConfig {
            command_queue_capacity: 4,
            ..LocalConfig::default()
        };
        let budgets = super::LocalCommandBudgets::from_config(&config).expect("budgets");
        let polls = (0..4)
            .map(|_| {
                budgets
                    .try_acquire(1, super::LocalExecutionClass::LongPoll)
                    .expect("receive within the long-poll budget")
            })
            .collect::<Vec<_>>();
        assert!(budgets.try_acquire(1, super::LocalExecutionClass::LongPoll).is_none());
        assert_eq!(budgets.commands.snapshot().current_count, 0);
        assert!(budgets.try_acquire(1, super::LocalExecutionClass::ShortData).is_some());
        assert!(budgets.try_acquire(1, super::LocalExecutionClass::Control).is_some());
        drop(polls);
        assert_eq!(budgets.long_polls.snapshot().current_count, 0);
    }

    #[tokio::test]
    async fn local_dead_letter_forward_resolves_the_client_id_from_its_pop_receipt() {
        const TOPIC: &str = "EmbeddedDlqSource";
        const GROUP: &str = "EmbeddedDlqGroup";
        // Also a plausible-looking physical ID. Only the receipt determines the read position.
        const CLIENT_ID: &str = "0A00000100002A9F0000000000000007";
        let broker = EmbeddedLocalBroker::start("proxy-local-dlq").await;
        let client = "198.51.100.41:51002".parse().unwrap();
        let context = client_context("ForwardMessageToDeadLetterQueue", Some(client));
        let consumer = super::LocalConsumerService::new(broker.client.clone());
        let messages = super::LocalMessageService::new(broker.client.clone());
        let mut message = ProxyMessage::new(TOPIC, b"dead letter body".to_vec());
        message
            .put_property(MessageConst::PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX, CLIENT_ID)
            .unwrap();
        message.put_property("custom", "kept").unwrap();
        sent(
            &messages
                .send_message(&context, &send_request(TOPIC, vec![message]))
                .await
                .unwrap()[0],
        );
        let pop = embedded_pop_request(TOPIC, GROUP, broker.client.broker_name());
        let first = consumer.receive_message(&context, &pop).await.unwrap();
        let [received] = first.messages.as_slice() else {
            panic!("expected one source message: {:?}", first.status)
        };
        assert_eq!(
            received
                .message
                .property(MessageConst::PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX),
            Some(CLIENT_ID)
        );
        let mut forward = super::ForwardMessageToDeadLetterQueueRequest {
            group: pop.group.clone(),
            topic: pop.target.topic.clone(),
            receipt_handle: received
                .message
                .property(MessageConst::PROPERTY_POP_CK)
                .unwrap()
                .to_owned(),
            message_id: "wrong-id".to_owned(),
            delivery_attempt: 1,
            max_delivery_attempts: 3,
            lite_topic: None,
        };
        let error = consumer
            .forward_message_to_dead_letter_queue(&context, &forward)
            .await
            .unwrap_err();
        assert_eq!(error.descriptor(), &rocketmq_error::PROXY_RECEIPT_HANDLE_INVALID);
        forward.message_id = CLIENT_ID.to_owned();
        let plan = consumer
            .forward_message_to_dead_letter_queue(&context, &forward)
            .await
            .unwrap();
        assert!(plan.status.is_ok(), "{:?}", plan.status);
        let dlq = embedded_pop_request(
            &super::mix_all::get_dlq_topic(GROUP),
            "EmbeddedDlqObserver",
            broker.client.broker_name(),
        );
        let output = consumer.receive_message(&context, &dlq).await.unwrap();
        let [record] = output.messages.as_slice() else {
            panic!("expected one dead letter: {:?}", output.status)
        };
        assert_eq!(record.message.queue_offset(), 0);
        assert_eq!(record.message.body(), Some(&b"dead letter body"[..]));
        assert_eq!(record.message.property("custom"), Some("kept"));
        assert_eq!(
            record
                .message
                .property(MessageConst::PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX),
            Some(CLIENT_ID)
        );
        broker.shutdown().await;
    }

    #[tokio::test]
    async fn local_dead_letter_forward_acknowledges_the_forwarded_message() {
        const TOPIC: &str = "EmbeddedDlqAckSource";
        const GROUP: &str = "EmbeddedDlqAckGroup";
        let broker = EmbeddedLocalBroker::start("proxy-local-dlq-ack").await;
        let client = "198.51.100.43:51004".parse().unwrap();
        let context = client_context("ForwardMessageToDeadLetterQueue", Some(client));
        let consumer = super::LocalConsumerService::new(broker.client.clone());
        let messages = super::LocalMessageService::new(broker.client.clone());
        let send = |body: &[u8]| send_request(TOPIC, vec![ProxyMessage::new(TOPIC, body.to_vec())]);
        sent(&messages.send_message(&context, &send(b"exhausted")).await.unwrap()[0]);

        // A FIFO queue moves on only after the popped message is acknowledged, so the receive
        // after the forward shows whether the forward acknowledged it.
        let mut pop = embedded_pop_request(TOPIC, GROUP, broker.client.broker_name());
        pop.target.fifo = true;
        let first = consumer.receive_message(&context, &pop).await.unwrap();
        let [exhausted] = first.messages.as_slice() else {
            panic!("expected one source message: {:?}", first.status)
        };
        let forward = super::ForwardMessageToDeadLetterQueueRequest {
            group: pop.group.clone(),
            topic: pop.target.topic.clone(),
            receipt_handle: exhausted
                .message
                .property(MessageConst::PROPERTY_POP_CK)
                .unwrap()
                .to_owned(),
            message_id: exhausted.message.msg_id().to_owned(),
            delivery_attempt: 3,
            max_delivery_attempts: 3,
            lite_topic: None,
        };
        let plan = consumer
            .forward_message_to_dead_letter_queue(&context, &forward)
            .await
            .unwrap();
        assert!(plan.status.is_ok(), "{:?}", plan.status);
        let dead_letters = pull_stored(&broker, &context, &super::mix_all::get_dlq_topic(GROUP)).await;
        let [dead_letter] = dead_letters.as_slice() else {
            panic!("expected one dead letter, found {}", dead_letters.len())
        };
        assert_eq!(dead_letter.body.as_deref(), Some(&b"exhausted"[..]));

        sent(&messages.send_message(&context, &send(b"next")).await.unwrap()[0]);
        let next = consumer.receive_message(&context, &pop).await.unwrap();
        let [next] = next.messages.as_slice() else {
            panic!("the queue must move past the forwarded message: {:?}", next.status)
        };
        assert_eq!(next.message.body(), Some(&b"next"[..]));
        broker.shutdown().await;
    }

    /// Stores a record in queue 0 of `topic` whose header claims a zlib body that is not a zlib
    /// stream, as a broken producer could send it.
    async fn send_undecodable(broker: &EmbeddedLocalBroker, context: &ProxyContext, topic: &str, body: &'static [u8]) {
        let mut entry = SendMessageEntry {
            topic: ResourceIdentity::new("", topic),
            client_message_id: "undecodable".to_owned(),
            message: ProxyMessage::new(topic, body.to_vec()),
            queue_id: Some(0),
            broker_name: None,
        };
        entry.message.put_property("custom", "kept").unwrap();
        let broker_name = CheetahString::from(broker.client.broker_name());
        let command = build_send_message_request(&broker_name, "EmbeddedRawProducer", &mut entry).unwrap();
        let mut header = command
            .decode_command_custom_header::<SendMessageRequestHeader>()
            .expect("send header");
        header.sys_flag |= super::MessageSysFlag::COMPRESSED_FLAG | super::MessageSysFlag::COMPRESSION_ZLIB_TYPE;
        let mut command = RemotingCommand::create_request_command(RequestCode::SendMessage, header)
            .set_body(bytes::Bytes::from_static(body));
        command.make_custom_header_to_net();
        let response = broker
            .client
            .with_context(context)
            .process_embedded_response(command)
            .await
            .unwrap();
        assert_eq!(ResponseCode::from(response.response_code()), ResponseCode::Success);
    }

    /// Pulls queue 0 of `topic` from offset 0 and decodes it without decompressing any body.
    async fn pull_stored(
        broker: &EmbeddedLocalBroker,
        context: &ProxyContext,
        topic: &str,
    ) -> Vec<rocketmq_model::message::StoredMessage> {
        let request = PullMessageRequest {
            group: ResourceIdentity::new("", "EmbeddedRawReader"),
            target: MessageQueueTarget {
                topic: ResourceIdentity::new("", topic),
                queue_id: 0,
                broker_name: None,
                broker_addr: None,
            },
            offset: 0,
            batch_size: 16,
            filter_expression: ConsumerFilterExpression {
                expression_type: "TAG".into(),
                expression: "*".into(),
            },
            long_polling_timeout: Duration::ZERO,
        };
        let header = build_pull_request_header(broker.client.broker_name(), &request);
        let response = broker
            .client
            .with_context(context)
            .process_embedded_response(RemotingCommand::create_request_command(
                RequestCode::PullMessage,
                header,
            ))
            .await
            .unwrap();
        assert_eq!(
            ResponseCode::from(response.response_code()),
            ResponseCode::Success,
            "{:?}",
            super::BrokerResponseMetadata::response_remark(&response)
        );
        let (_, body) = response.into_parts();
        super::embedded_message_segments(body)
            .unwrap()
            .iter()
            .flat_map(|segment| {
                rocketmq_protocol::message::frame::decode_batch_with_policy(
                    segment,
                    rocketmq_protocol::message::frame::ReadPolicy::default(),
                )
                .unwrap()
            })
            .collect()
    }

    #[tokio::test]
    async fn embedded_pop_moves_an_undecodable_record_to_the_dead_letter_queue_and_acknowledges_it() {
        const TOPIC: &str = "EmbeddedUndecodableTopic";
        const GROUP: &str = "EmbeddedUndecodableGroup";
        let broker = EmbeddedLocalBroker::start("proxy-local-undecodable-dlq").await;
        let client = "198.51.100.42:51003".parse().unwrap();
        let context = client_context("ReceiveMessage", Some(client));
        let consumer = super::LocalConsumerService::new(broker.client.clone());
        let messages = super::LocalMessageService::new(broker.client.clone());
        let send = |body: &[u8]| send_request(TOPIC, vec![ProxyMessage::new(TOPIC, body.to_vec())]);
        sent(&messages.send_message(&context, &send(b"before")).await.unwrap()[0]);
        send_undecodable(&broker, &context, TOPIC, b"not a zlib stream").await;

        // A FIFO queue moves on only after every record of a POP is acknowledged, so the
        // receive after the first one shows whether the undecodable record was.
        let mut pop = embedded_pop_request(TOPIC, GROUP, broker.client.broker_name());
        pop.target.fifo = true;
        pop.batch_size = 16;
        let first = consumer.receive_message(&context, &pop).await.unwrap();
        let [before] = first.messages.as_slice() else {
            panic!("expected only the decodable record: {:?}", first.status)
        };
        assert_eq!(before.message.body(), Some(&b"before"[..]));

        let dead_letters = pull_stored(&broker, &context, &super::mix_all::get_dlq_topic(GROUP)).await;
        let [dead_letter] = dead_letters.as_slice() else {
            panic!("expected one dead letter, found {}", dead_letters.len())
        };
        assert_eq!(
            dead_letter.body.as_deref(),
            Some(&b"not a zlib stream"[..]),
            "the Broker copies the stored record without decoding its body"
        );
        assert_eq!(dead_letter.property("custom"), Some("kept"));

        let acknowledgments = consumer
            .ack_message(
                &context,
                &super::AckMessageRequest {
                    topic: pop.target.topic.clone(),
                    group: pop.group.clone(),
                    entries: vec![rocketmq_proxy_core::AckMessageEntry {
                        message_id: before.message.msg_id().to_owned(),
                        receipt_handle: before
                            .message
                            .property(MessageConst::PROPERTY_POP_CK)
                            .unwrap()
                            .to_owned(),
                        lite_topic: None,
                    }],
                },
            )
            .await
            .unwrap();
        assert!(acknowledgments[0].status.is_ok(), "{:?}", acknowledgments[0].status);
        sent(&messages.send_message(&context, &send(b"after")).await.unwrap()[0]);
        let next = consumer.receive_message(&context, &pop).await.unwrap();
        let [after] = next.messages.as_slice() else {
            panic!("the queue must move past the dead-lettered record: {:?}", next.status)
        };
        assert_eq!(after.message.body(), Some(&b"after"[..]));
        broker.shutdown().await;
    }

    #[tokio::test]
    async fn embedded_sends_persist_the_proxy_client_as_born_host() {
        const TOPIC: &str = "EmbeddedSendTopic";
        let broker = EmbeddedLocalBroker::start("proxy-local-embedded-send").await;
        let messages = super::LocalMessageService::new(broker.client.clone());
        let client: SocketAddr = "198.51.100.40:51001".parse().expect("client address parses");
        let context = client_context("SendMessage", Some(client));

        let single = messages
            .send_message(
                &context,
                &send_request(TOPIC, vec![ProxyMessage::new(TOPIC, b"single".to_vec())]),
            )
            .await
            .expect("embedded send completes");
        let single = sent(&single[0]);
        let message_id = single
            .offset_msg_id
            .as_ref()
            .expect("send result carries a physical ID");
        assert_eq!(broker.stored_born_host(TOPIC, message_id.as_str()).await, client);

        // A local pull for the same client reads the message back.
        let consumer = super::LocalConsumerService::new(broker.client.clone());
        let pull = PullMessageRequest {
            group: ResourceIdentity::new("", "EmbeddedSendGroup"),
            target: MessageQueueTarget {
                topic: ResourceIdentity::new("", TOPIC),
                queue_id: 0,
                broker_name: Some(broker.client.broker_name().to_owned()),
                broker_addr: None,
            },
            offset: single.queue_offset as i64,
            batch_size: 1,
            filter_expression: ConsumerFilterExpression {
                expression_type: "TAG".to_owned(),
                expression: "*".to_owned(),
            },
            long_polling_timeout: Duration::ZERO,
        };
        // The store dispatches appended messages to the consume queue
        // asynchronously, and a non-suspended local pull has only a short
        // budget, which the group's first pull can exceed while the Broker
        // creates the group; retry both within one deadline.
        let dispatch_deadline = Instant::now() + Duration::from_secs(10);
        let pulled = loop {
            let pulled = consumer
                .pull_message(&client_context("PullMessage", Some(client)), &pull)
                .await;
            match pulled {
                Ok(plan) if !plan.messages.is_empty() => break plan,
                Ok(plan) if Instant::now() >= dispatch_deadline => break plan,
                Err(error) if Instant::now() >= dispatch_deadline => {
                    panic!("embedded pull for a client must complete: {error}")
                }
                Err(error) if error.descriptor() != &rocketmq_error::CORE_OPERATION_TIMED_OUT => {
                    panic!("embedded pull for a client must not fail: {error}")
                }
                Ok(_) | Err(_) => tokio::time::sleep(Duration::from_millis(20)).await,
            }
        };
        assert_eq!(pulled.messages.len(), 1, "pull status: {:?}", pulled.status);
        assert_eq!(pulled.messages[0].message.body(), Some(&b"single"[..]));
        assert_eq!(pulled.messages[0].born_host(), client);

        let batch = messages
            .send_message(
                &context,
                &send_request(
                    TOPIC,
                    vec![
                        ProxyMessage::new(TOPIC, b"batch-a".to_vec()),
                        ProxyMessage::new(TOPIC, b"batch-b".to_vec()),
                    ],
                ),
            )
            .await
            .expect("embedded batch send completes");
        assert_eq!(batch.len(), 2);
        for entry in &batch {
            let message_id = sent(entry)
                .offset_msg_id
                .as_ref()
                .expect("batch entry carries a physical ID");
            assert_eq!(broker.stored_born_host(TOPIC, message_id.as_str()).await, client);
        }

        // A raw command the Remoting ingress forwards carries its client too.
        let forwarded_client: SocketAddr = "198.51.100.41:51002".parse().expect("client address parses");
        let mut entry = send_request(TOPIC, vec![ProxyMessage::new(TOPIC, b"forwarded".to_vec())])
            .messages
            .remove(0);
        let command = build_send_message_request(
            &CheetahString::from(broker.client.broker_name()),
            "forwarded-group",
            &mut entry,
        )
        .expect("send command builds");
        let EmbeddedDispatchResult::Reply(response) = LocalBrokerRemotingAdapter::new(broker.client.clone())
            .process_for_client(command, Some(forwarded_client))
            .await
            .expect("forwarded send completes")
        else {
            panic!("forwarded send must reply");
        };
        let response = response.into_embedded_response();
        let forwarded = build_send_result(
            ResourceIdentity::new("", TOPIC),
            &CheetahString::from("broker"),
            response,
        )
        .expect("forwarded send succeeds");
        let message_id = forwarded.msg_id.as_ref().expect("forwarded send carries a message id");
        assert_eq!(
            broker.stored_born_host(TOPIC, message_id.as_str()).await,
            forwarded_client
        );

        // Without a client address the Broker keeps refusing to invent a born host.
        let internal = messages
            .send_message(
                &client_context("SendMessage", None),
                &send_request(TOPIC, vec![ProxyMessage::new(TOPIC, b"internal".to_vec())]),
            )
            .await
            .expect("embedded send completes");
        assert!(internal[0].send_result.is_none());
        assert!(!internal[0].status.is_ok());

        broker.shutdown().await;
    }

    #[tokio::test]
    async fn embedded_recall_runs_for_the_proxy_client() {
        const TOPIC: &str = "EmbeddedRecallTopic";
        let broker = EmbeddedLocalBroker::start("proxy-local-embedded-recall").await;
        let messages = super::LocalMessageService::new(broker.client.clone());
        let client: SocketAddr = "198.51.100.42:51003".parse().expect("client address parses");
        let context = client_context("SendMessage", Some(client));
        let deliver_at = (super::current_millis() + 600_000).to_string();
        let send_timer = || {
            let mut message = ProxyMessage::new(TOPIC, b"timer".to_vec());
            message
                .put_property(MessageConst::PROPERTY_TIMER_DELIVER_MS, deliver_at.as_str())
                .unwrap();
            send_request(TOPIC, vec![message])
        };
        let mut recall_handles = Vec::new();
        for _ in 0..3 {
            let sent_timer = messages
                .send_message(&context, &send_timer())
                .await
                .expect("embedded timer send completes");
            recall_handles.push(
                sent(&sent_timer[0])
                    .recall_handle
                    .clone()
                    .expect("a timer send returns a recall handle"),
            );
        }

        let recall = |handle: &str| super::RecallMessageRequest {
            topic: ResourceIdentity::new("", TOPIC),
            recall_handle: handle.to_owned(),
        };
        let plan = messages
            .recall_message(
                &client_context("RecallMessage", Some(client)),
                &recall(&recall_handles[0]),
            )
            .await
            .expect("embedded recall for a client succeeds");
        assert!(plan.status.is_ok());

        let header = RecallMessageRequestHeader::new(TOPIC, recall_handles[1].as_str(), Some("forwarded-group"));
        let mut command = RemotingCommand::create_request_command(RequestCode::RecallMessage, header);
        command.make_custom_header_to_net();
        let EmbeddedDispatchResult::Reply(response) = LocalBrokerRemotingAdapter::new(broker.client.clone())
            .process_for_client(command, Some(client))
            .await
            .expect("forwarded recall completes")
        else {
            panic!("forwarded recall must reply");
        };
        assert_eq!(ResponseCode::from(response.response_code()), ResponseCode::Success);

        messages
            .recall_message(&client_context("RecallMessage", None), &recall(&recall_handles[2]))
            .await
            .expect_err("an embedded recall without a client address stays rejected");

        broker.shutdown().await;
    }
    #[tokio::test]
    async fn caller_drop_cancels_envelope_but_keeps_queue_budget() {
        let (sender, mut receiver) = tokio::sync::mpsc::channel(1);
        let budget = test_budget(1, 4096);
        let client = LocalBrokerCommandGateway {
            sender,
            budgets: test_budgets(budget.clone()),
            rejected: Arc::new(std::sync::atomic::AtomicU64::new(0)),
            broker_name: "broker-a".to_owned(),
            context_deadline: None,
            client_addr: None,
            cancellation: tokio_util::sync::CancellationToken::new(),
            worker_shutdown: None,
        };
        let mut call = Box::pin(client.query_route(ResourceIdentity::new("", "topic")));
        tokio::select! { result = &mut call => panic!("must wait for worker: {result:?}"), () = tokio::task::yield_now() => {} }
        let queued = receiver.recv().await.unwrap();
        drop(call);
        assert!(queued.control.cancellation.is_cancelled());
        assert_eq!(
            budget.snapshot().current_count,
            1,
            "caller cannot release an envelope's payload budget"
        );
        drop(queued);
        assert_eq!(budget.snapshot().current_count, 0);
    }

    #[tokio::test]
    async fn typed_send_rejects_expired_deadline_before_admission() {
        let (sender, mut receiver) = tokio::sync::mpsc::channel(1);
        let client = LocalBrokerCommandGateway {
            sender,
            budgets: test_budgets(test_budget(1, 4096)),
            rejected: Arc::new(std::sync::atomic::AtomicU64::new(0)),
            broker_name: "broker-a".to_owned(),
            context_deadline: Some(Instant::now()),
            client_addr: None,
            cancellation: tokio_util::sync::CancellationToken::new(),
            worker_shutdown: None,
        };
        let error = client
            .send_message(
                super::SendMessageRequest {
                    messages: Vec::new(),
                    timeout: Some(Duration::from_secs(3)),
                    validate_message_type: false,
                },
                None,
                "expired".to_owned(),
            )
            .await
            .unwrap_err();
        assert_eq!(error.descriptor(), &rocketmq_error::CORE_OPERATION_TIMED_OUT);
        assert!(receiver.try_recv().is_err());
    }
    #[tokio::test]
    async fn batch_control_preserves_completed_entry_and_prevents_next_dispatch() {
        let control =
            super::RequestControl::new(Instant::now(), None, None, &tokio_util::sync::CancellationToken::new())
                .unwrap();
        let calls = std::sync::atomic::AtomicUsize::new(0);
        let results = super::send_entries(vec![batch_entry("first"), batch_entry("second")], &control, |_| async {
            calls.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            control.cancellation.cancel();
            super::SendMessageResultEntry {
                status: super::ProxyStatusMapper::ok_payload(),
                send_result: None,
            }
        })
        .await;
        assert_eq!(calls.load(std::sync::atomic::Ordering::Relaxed), 1);
        assert!(results[0].status.is_ok());
        assert!(!results[1].status.is_ok());
    }
    #[tokio::test]
    async fn facade_control_commands_execute_when_data_count_or_bytes_are_full() {
        use super::*;
        struct Handler {
            release_data: CancellationToken,
        }
        impl LocalCommandHandler for Handler {
            async fn handle(&self, command: LocalBrokerCommand, _control: RequestControl) {
                match command {
                    LocalBrokerCommand::ReadinessCheck { reply } => {
                        let _ = reply.send(Ok(()));
                    }
                    LocalBrokerCommand::QueryRoute { reply, .. } => {
                        let _ = reply.send(Ok(TopicRouteData::default()));
                    }
                    LocalBrokerCommand::ProcessRemoting { request, reply, .. }
                        if request.code() == RequestCode::AckMessage as i32 =>
                    {
                        let response = RemotingResponse::command(RemotingCommand::create_response_command_with_code(
                            ResponseCode::Success,
                        ))
                        .unwrap();
                        let _ = reply.send(Ok(EmbeddedDispatchResult::Reply(response)));
                    }
                    LocalBrokerCommand::SendMessage { reply, .. } => {
                        self.release_data.cancelled().await;
                        let _ = reply.send(Ok(Vec::new()));
                    }
                    command => command.reject_unavailable(),
                }
            }
        }
        for bytes_full in [false, true] {
            let config = LocalConfig {
                command_queue_capacity: 5,
                command_queue_max_bytes: 65536,
                control_reserve: 1,
                io_max_inflight: 2,
                ..Default::default()
            };
            let budgets = LocalCommandBudgets::from_config(&config).unwrap();
            let budget = budgets.commands.clone();
            let (sender, receiver) = mpsc::channel(config.command_queue_capacity);
            let client = LocalBrokerCommandGateway {
                sender,
                budgets,
                rejected: Arc::new(AtomicU64::new(0)),
                broker_name: "test".into(),
                context_deadline: None,
                client_addr: None,
                cancellation: CancellationToken::new(),
                worker_shutdown: None,
            };
            let data_bytes = config.command_queue_max_bytes - local_control_reserve_bytes(&config).unwrap();
            let count = if bytes_full {
                1
            } else {
                config.command_queue_capacity - config.control_reserve
            };
            let mut replies = Vec::new();
            for _ in 0..count {
                replies.push(
                    client
                        .enqueue(|reply| LocalBrokerCommand::SendMessage {
                            request: SendMessageRequest {
                                messages: Vec::new(),
                                timeout: None,
                                validate_message_type: false,
                            },
                            client_id: None,
                            client_addr: None,
                            request_id: if bytes_full {
                                "d".repeat(data_bytes - size_of::<LocalBrokerCommand>())
                            } else {
                                "data".into()
                            },
                            reply,
                        })
                        .unwrap(),
                );
            }
            assert!(matches!(
                client
                    .send_message(
                        SendMessageRequest {
                            messages: Vec::new(),
                            timeout: None,
                            validate_message_type: false
                        },
                        None,
                        "extra".into()
                    )
                    .await,
                Err(ProxyError::TooManyRequests { .. })
            ));
            let mut route = Box::pin(client.query_route(ResourceIdentity::new("", "TopicA")));
            tokio::select! { result = &mut route => panic!("control must reach the queue: {result:?}"), () = tokio::task::yield_now() => {} }
            if !bytes_full {
                assert_eq!(budget.snapshot().current_count, config.command_queue_capacity);
                assert!(matches!(
                    client.query_route(ResourceIdentity::new("", "TopicB")).await,
                    Err(ProxyError::TooManyRequests { .. })
                ));
            } else {
                assert!(budget.snapshot().current_bytes > data_bytes);
                assert!(budget.snapshot().current_bytes <= config.command_queue_max_bytes);
            }
            let runtime = rocketmq_runtime::RuntimeContext::try_from_current("local-control-reserve-test").unwrap();
            let service = runtime.service_context("local-control-reserve-test.service");
            let release = CancellationToken::new();
            let stopping = CancellationToken::new();
            let run = run_local_execution(
                LocalExecutionPolicy::from_config(&config),
                receiver,
                stopping.clone(),
                service.clone(),
                service.component("lanes"),
                Arc::new(Handler {
                    release_data: release.clone(),
                }),
                Duration::from_secs(1),
            );
            let observe = async {
                route.as_mut().await.unwrap();
                client.readiness_check().await.unwrap();
                assert!(matches!(
                    client
                        .process_remoting(RemotingCommand::create_remoting_command(RequestCode::AckMessage))
                        .await
                        .unwrap(),
                    EmbeddedDispatchResult::Reply(_)
                ));
                assert_eq!(
                    budget.snapshot().current_count,
                    count,
                    "data owners remain charged after control completes"
                );
                release.cancel();
                for (reply, _control) in replies {
                    reply.await.unwrap().unwrap();
                }
                stopping.cancel();
            };
            tokio::join!(run, observe);
            assert_eq!(budget.snapshot().current_count, 0);
            assert_eq!(budget.snapshot().current_bytes, 0);
            assert!(service.task_group().shutdown(Duration::from_secs(1)).await.is_healthy());
        }
    }

    #[test]
    fn local_reserve_rejects_configs_without_data_capacity() {
        for config in [
            LocalConfig {
                command_queue_capacity: 2,
                ..Default::default()
            },
            LocalConfig {
                command_queue_max_bytes: size_of::<super::LocalBrokerCommand>(),
                ..Default::default()
            },
            LocalConfig {
                command_queue_max_bytes: usize::MAX,
                ..Default::default()
            },
        ] {
            assert!(validate_local_queue_config(&config).is_err());
        }
    }
}
