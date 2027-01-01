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

use std::collections::HashMap;
use std::hash::Hash;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;
use std::time::Instant;

use rocketmq_model::common::message::MessageConst;
use rocketmq_protocol::code::request_code::RequestCode;
use rocketmq_protocol::protocol::header::query_consumer_offset_request_header::QueryConsumerOffsetRequestHeader;
use rocketmq_protocol::protocol::header::update_consumer_offset_header::UpdateConsumerOffsetRequestHeader;
use rocketmq_runtime::task::box_in_place;
use rocketmq_runtime::ChildServiceContext;
use rocketmq_runtime::CountedTaskSet;
use rocketmq_runtime::ShutdownDeadline;
use tokio::sync::mpsc;
use tokio::sync::oneshot;
use tokio::sync::Notify;
use tokio::sync::OwnedSemaphorePermit;
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;

use crate::command_control::RequestControl;
use crate::config::LocalConfig;
use crate::local::LocalBrokerCommand;
use crate::local::QueuedLocalBrokerCommand;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum LocalExecutionClass {
    Control,
    ShortData,
    LongPoll,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct LocalOrderingKey {
    domain: &'static str,
    components: Vec<String>,
}

impl LocalOrderingKey {
    fn new(domain: &'static str, components: impl IntoIterator<Item = String>) -> Self {
        Self {
            domain,
            components: components.into_iter().collect(),
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct LocalExecutionPolicy {
    capacity_count: usize,
    max_queue_age: Duration,
    io_max_inflight: usize,
    control_reserve: usize,
    long_poll_max_inflight: usize,
    lane_idle_timeout: Duration,
}

impl LocalExecutionPolicy {
    pub(crate) fn from_config(config: &LocalConfig) -> Self {
        Self {
            capacity_count: config.command_queue_capacity,
            max_queue_age: config.command_queue_max_age(),
            io_max_inflight: config.io_max_inflight,
            control_reserve: config.control_reserve,
            long_poll_max_inflight: config.long_poll_max_inflight,
            lane_idle_timeout: config.execution_lane_idle_timeout(),
        }
    }
}

#[trait_variant::make(Send)]
pub(crate) trait LocalCommandHandler: Sync + 'static {
    async fn handle(&self, command: LocalBrokerCommand, control: RequestControl);
}

struct LocalExecutionLimits {
    total_inflight: Arc<Semaphore>,
    short_data_inflight: Arc<Semaphore>,
    long_poll_inflight: Arc<Semaphore>,
}

impl LocalExecutionLimits {
    fn new(policy: LocalExecutionPolicy) -> Self {
        Self {
            total_inflight: Arc::new(Semaphore::new(policy.io_max_inflight)),
            short_data_inflight: Arc::new(Semaphore::new(policy.io_max_inflight - policy.control_reserve)),
            long_poll_inflight: Arc::new(Semaphore::new(policy.long_poll_max_inflight)),
        }
    }

    /// Takes the permits of `class` if they are free now.
    ///
    /// A freed permit goes to the longest waiter first, so this never overtakes a command that
    /// waits in [`Self::acquire`].
    fn try_acquire(&self, class: LocalExecutionClass) -> Option<LocalInflightPermit> {
        let (short_data, total, long_poll) = match class {
            LocalExecutionClass::Control => (None, Some(self.total_inflight.clone().try_acquire_owned().ok()?), None),
            LocalExecutionClass::ShortData => (
                Some(self.short_data_inflight.clone().try_acquire_owned().ok()?),
                Some(self.total_inflight.clone().try_acquire_owned().ok()?),
                None,
            ),
            LocalExecutionClass::LongPoll => (
                None,
                None,
                Some(self.long_poll_inflight.clone().try_acquire_owned().ok()?),
            ),
        };
        Some(LocalInflightPermit {
            _short_data: short_data,
            _total: total,
            _long_poll: long_poll,
        })
    }

    async fn acquire(&self, class: LocalExecutionClass) -> Option<LocalInflightPermit> {
        let (short_data, total, long_poll) = match class {
            LocalExecutionClass::Control => (
                None,
                Some(self.total_inflight.clone().acquire_owned().await.ok()?),
                None,
            ),
            LocalExecutionClass::ShortData => (
                Some(self.short_data_inflight.clone().acquire_owned().await.ok()?),
                Some(self.total_inflight.clone().acquire_owned().await.ok()?),
                None,
            ),
            LocalExecutionClass::LongPoll => (
                None,
                None,
                Some(self.long_poll_inflight.clone().acquire_owned().await.ok()?),
            ),
        };
        Some(LocalInflightPermit {
            _short_data: short_data,
            _total: total,
            _long_poll: long_poll,
        })
    }
}

struct LocalInflightPermit {
    _short_data: Option<OwnedSemaphorePermit>,
    _total: Option<OwnedSemaphorePermit>,
    _long_poll: Option<OwnedSemaphorePermit>,
}

#[derive(Clone)]
struct RegisteredLane {
    generation: u64,
    sender: mpsc::Sender<QueuedLocalBrokerCommand>,
}

struct LaneRetirement {
    key: LocalOrderingKey,
    generation: u64,
    decision: oneshot::Sender<bool>,
}

struct ActiveLanes {
    count: AtomicUsize,
    idle: Notify,
}

impl ActiveLanes {
    fn new() -> Self {
        Self {
            count: AtomicUsize::new(0),
            idle: Notify::new(),
        }
    }

    fn start(self: &Arc<Self>) -> ActiveLaneGuard {
        self.count.fetch_add(1, Ordering::AcqRel);
        ActiveLaneGuard { lanes: self.clone() }
    }

    async fn wait_until_idle(&self, deadline: ShutdownDeadline) -> bool {
        loop {
            let idle = self.idle.notified();
            if self.count.load(Ordering::Acquire) == 0 {
                return true;
            }
            if tokio::time::timeout(deadline.remaining(), idle).await.is_err() {
                return self.count.load(Ordering::Acquire) == 0;
            }
        }
    }
}

struct ActiveLaneGuard {
    lanes: Arc<ActiveLanes>,
}

impl Drop for ActiveLaneGuard {
    fn drop(&mut self) {
        if self.lanes.count.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.lanes.idle.notify_waiters();
        }
    }
}

/// Runs the commands of the local gateway until it closes or `cancellation` fires.
///
/// Commands with an ordering key run one at a time in the lane of that key. All others, among
/// them every receive and acknowledgement, start as soon as a permit of their class is free: a
/// lane would let one consumer's long poll block the other consumers of its group. The Broker
/// keeps the order of an ordered queue with its own queue lock.
pub(crate) async fn run_local_execution<H>(
    policy: LocalExecutionPolicy,
    mut receiver: mpsc::Receiver<QueuedLocalBrokerCommand>,
    cancellation: CancellationToken,
    shutdown_context: ChildServiceContext,
    lane_context: ChildServiceContext,
    handler: Arc<H>,
    shutdown_timeout: Duration,
) where
    H: LocalCommandHandler,
{
    let limits = Arc::new(LocalExecutionLimits::new(policy));
    let active_lanes = Arc::new(ActiveLanes::new());
    let next_generation = AtomicU64::new(1);
    let (retirement_tx, mut retirement_rx) = mpsc::channel(policy.capacity_count);
    let mut registry = HashMap::<LocalOrderingKey, RegisteredLane>::new();
    // Its own token, not the lanes' one: a command that has reached the Broker finishes and
    // answers its caller during the shutdown, unless the shutdown runs out of time.
    let unordered = lane_context.task_group().counted_task_set(CancellationToken::new());
    let mut cancelled = false;

    loop {
        tokio::select! {
            biased;
            () = cancellation.cancelled() => {
                cancelled = true;
                receiver.close();
                while let Ok(queued) = receiver.try_recv() {
                    queued.command.reject_unavailable();
                }
                break;
            }
            retirement = retirement_rx.recv() => {
                if let Some(retirement) = retirement {
                    decide_lane_retirement(&mut registry, retirement);
                }
            }
            queued = receiver.recv() => match queued {
                Some(queued) => dispatch_command(
                    queued,
                    policy,
                    &mut registry,
                    &next_generation,
                    &retirement_tx,
                    &lane_context,
                    &active_lanes,
                    &unordered,
                    &limits,
                    &handler,
                ),
                None => break,
            },
        }
    }

    registry.clear();
    drop(retirement_tx);
    let deadline = shutdown_context
        .task_group()
        .shutdown_deadline()
        .unwrap_or_else(|| ShutdownDeadline::after(shutdown_timeout));
    if cancelled {
        lane_context.task_group().cancel();
    }
    let (lanes_idle, _) = tokio::join!(active_lanes.wait_until_idle(deadline), unordered.drain_until(deadline));
    if !lanes_idle {
        lane_context.task_group().cancel();
    }
    let report = lane_context.task_group().shutdown_until(deadline).await;
    if !report.is_healthy() {
        tracing::warn!(report = %report.to_json(), "proxy local command lanes did not shut down cleanly");
    }
}

#[allow(
    clippy::too_many_arguments,
    reason = "lane construction keeps all lifecycle and budget owners explicit"
)]
fn dispatch_command<H>(
    mut queued: QueuedLocalBrokerCommand,
    policy: LocalExecutionPolicy,
    registry: &mut HashMap<LocalOrderingKey, RegisteredLane>,
    next_generation: &AtomicU64,
    retirement_tx: &mpsc::Sender<LaneRetirement>,
    lane_context: &ChildServiceContext,
    active_lanes: &Arc<ActiveLanes>,
    unordered: &CountedTaskSet,
    limits: &Arc<LocalExecutionLimits>,
    handler: &Arc<H>,
) where
    H: LocalCommandHandler,
{
    if queued.control.cancellation.is_cancelled() {
        queued.command.reject_unavailable();
        return;
    }
    let now = Instant::now();
    if queued.is_expired(now, policy.max_queue_age) {
        queued.command.reject_overload();
        return;
    }
    if queued.deadline_expired(now) {
        queued
            .command
            .reject_timeout(queued.control.timeout_budget.unwrap_or_default());
        return;
    }
    let Some(key) = queued.command.ordering_key() else {
        let cancellation = lane_context.task_group().cancellation_token();
        let limits = limits.clone();
        let handler = handler.clone();
        let spawned = unordered.spawn(async move {
            execute_queued_command(queued, policy.max_queue_age, &limits, handler.as_ref(), &cancellation).await;
        });
        if let Err(error) = spawned {
            // The command was dropped with its task, which tells its caller that it did not run.
            tracing::debug!(error = %error, "proxy local command arrived after its task owner closed");
        }
        return;
    };
    loop {
        if let Some(registered) = registry.get(&key) {
            match registered.sender.try_send(queued) {
                Ok(()) => return,
                Err(mpsc::error::TrySendError::Full(rejected)) => {
                    rejected.command.reject_overload();
                    return;
                }
                Err(mpsc::error::TrySendError::Closed(rejected)) => {
                    registry.remove(&key);
                    queued = rejected;
                    continue;
                }
            }
        }

        let generation = next_generation.fetch_add(1, Ordering::Relaxed);
        let (sender, receiver) = mpsc::channel(policy.capacity_count);
        let lane_cancellation = lane_context.task_group().cancellation_token();
        let lane_retirement = retirement_tx.clone();
        let lane_key = key.clone();
        let lane_limits = limits.clone();
        let lane_handler = handler.clone();
        let active_guard = active_lanes.start();
        let spawn = lane_context.spawn_service(format!("proxy.local.lane.{generation}"), async move {
            let _active_guard = active_guard;
            run_local_lane(
                lane_key,
                generation,
                receiver,
                lane_retirement,
                lane_cancellation,
                policy,
                lane_limits,
                lane_handler,
            )
            .await;
        });
        if let Err(error) = spawn {
            queued.command.reject_with_transport_source(error);
            return;
        }
        registry.insert(
            key.clone(),
            RegisteredLane {
                generation,
                sender: sender.clone(),
            },
        );
        match sender.try_send(queued) {
            Ok(()) => return,
            Err(mpsc::error::TrySendError::Full(rejected)) | Err(mpsc::error::TrySendError::Closed(rejected)) => {
                registry.remove(&key);
                rejected.command.reject_overload();
                return;
            }
        }
    }
}

fn decide_lane_retirement(registry: &mut HashMap<LocalOrderingKey, RegisteredLane>, retirement: LaneRetirement) {
    let retire = registry.get(&retirement.key).is_some_and(|registered| {
        registered.generation == retirement.generation
            && registered.sender.capacity() == registered.sender.max_capacity()
    });
    if retire {
        registry.remove(&retirement.key);
    }
    let _ = retirement.decision.send(retire);
}

#[allow(
    clippy::too_many_arguments,
    reason = "lane execution keeps ownership and limits explicit"
)]
async fn run_local_lane<H>(
    key: LocalOrderingKey,
    generation: u64,
    mut receiver: mpsc::Receiver<QueuedLocalBrokerCommand>,
    retirement_tx: mpsc::Sender<LaneRetirement>,
    cancellation: CancellationToken,
    policy: LocalExecutionPolicy,
    limits: Arc<LocalExecutionLimits>,
    handler: Arc<H>,
) where
    H: LocalCommandHandler,
{
    loop {
        let queued = tokio::select! {
            biased;
            () = cancellation.cancelled() => {
                reject_lane(&mut receiver);
                return;
            }
            queued = tokio::time::timeout(policy.lane_idle_timeout, receiver.recv()) => match queued {
                Ok(Some(queued)) => queued,
                Ok(None) => return,
                Err(_) => {
                    let (decision, response) = oneshot::channel();
                    if retirement_tx
                        .send(LaneRetirement {
                            key: key.clone(),
                            generation,
                            decision,
                        })
                        .await
                        .is_err()
                    {
                        return;
                    }
                    match response.await {
                        Ok(true) => return,
                        Ok(false) => continue,
                        Err(_) => return,
                    }
                }
            },
        };
        execute_queued_command(queued, policy.max_queue_age, &limits, handler.as_ref(), &cancellation).await;
    }
}

async fn execute_queued_command<H>(
    mut queued: QueuedLocalBrokerCommand,
    max_queue_age: Duration,
    limits: &LocalExecutionLimits,
    handler: &H,
    cancellation: &CancellationToken,
) where
    H: LocalCommandHandler,
{
    if queued.control.cancellation.is_cancelled() {
        queued.command.reject_unavailable();
        return;
    }
    let now = Instant::now();
    if queued.is_expired(now, max_queue_age) {
        queued.command.reject_overload();
        return;
    }
    if queued.deadline_expired(now) {
        queued
            .command
            .reject_timeout(queued.control.timeout_budget.unwrap_or_default());
        return;
    }
    let class = queued.command.execution_class();
    let permit = match limits.try_acquire(class) {
        Some(permit) => Some(permit),
        None => tokio::select! {
            biased;
            () = cancellation.cancelled() => {
                queued.command.reject_unavailable();
                return;
            }
            () = queued.control.cancellation.cancelled() => {
                queued.command.reject_unavailable();
                return;
            }
            () = queued.control.expired() => {
                queued.command.reject_timeout(queued.control.timeout_budget.unwrap_or_default());
                return;
            }
            // The wait for a permit is part of the command's time in the queue.
            () = tokio::time::sleep(max_queue_age.saturating_sub(now.saturating_duration_since(queued.enqueued_at))) => {
                queued.command.reject_overload();
                return;
            }
            permit = limits.acquire(class) => permit,
        },
    };
    let Some(_permit) = permit else {
        queued.command.reject_unavailable();
        return;
    };
    let now = Instant::now();
    if queued.deadline_expired(now) {
        queued
            .command
            .reject_timeout(queued.control.timeout_budget.unwrap_or_default());
        return;
    }
    if cancellation.is_cancelled() || queued.control.cancellation.is_cancelled() {
        queued.command.reject_unavailable();
        return;
    }
    queued.apply_remaining_deadline(now);
    // Once Broker execution begins, its lane owns the payload and permits until it exits.
    // Caller cancellation stops waiting and subsequent batch entries, not a committed write.
    // Boxed because its state is much larger than the rest of the command's task: starting a task
    // copies all of its state.
    box_in_place(|| handler.handle(queued.command, queued.control)).await;
}

fn reject_lane(receiver: &mut mpsc::Receiver<QueuedLocalBrokerCommand>) {
    receiver.close();
    while let Ok(queued) = receiver.try_recv() {
        queued.command.reject_unavailable();
    }
}

impl LocalBrokerCommand {
    pub(crate) fn execution_class(&self) -> LocalExecutionClass {
        match self {
            Self::ReadinessCheck { .. } => LocalExecutionClass::Control,
            Self::QueryRoute { .. }
            | Self::QueryTopicMessageType { .. }
            | Self::QuerySubscriptionGroup { .. }
            | Self::QueryAssignment { .. } => LocalExecutionClass::Control,
            Self::ProcessRemoting { request, .. } => match RequestCode::from(request.code()) {
                RequestCode::PopMessage | RequestCode::PullMessage => LocalExecutionClass::LongPoll,
                RequestCode::AckMessage
                | RequestCode::BatchAckMessage
                | RequestCode::ChangeMessageInvisibleTime
                | RequestCode::ConsumerSendMsgBack
                | RequestCode::UpdateConsumerOffset
                | RequestCode::QueryConsumerOffset => LocalExecutionClass::Control,
                _ => LocalExecutionClass::ShortData,
            },
            Self::SendMessage { .. } | Self::RecallMessage { .. } | Self::EndTransaction { .. } => {
                LocalExecutionClass::ShortData
            }
        }
    }

    /// The lane whose order the command needs, or `None` for a command that may run at any time.
    ///
    /// Only two kinds of commands have an order that this Proxy must keep: messages that one
    /// client sends with a message group, and the offsets of one queue. The caller of any other
    /// command waits for the response before it sends a command that depends on it.
    fn ordering_key(&self) -> Option<LocalOrderingKey> {
        match self {
            Self::SendMessage {
                request,
                client_id,
                request_id,
                ..
            } => request
                .messages
                .iter()
                .any(|entry| entry.message.property(MessageConst::PROPERTY_SHARDING_KEY).is_some())
                .then(|| LocalOrderingKey::new("producer", [client_id.clone().unwrap_or_else(|| request_id.clone())])),
            Self::ProcessRemoting { request, .. } => offset_ordering_key(request),
            Self::ReadinessCheck { .. }
            | Self::QueryRoute { .. }
            | Self::QueryTopicMessageType { .. }
            | Self::QuerySubscriptionGroup { .. }
            | Self::QueryAssignment { .. }
            | Self::RecallMessage { .. }
            | Self::EndTransaction { .. } => None,
        }
    }
}

/// Keeps a reader of a queue's offset behind the updates that arrived before it.
fn offset_ordering_key(
    request: &rocketmq_protocol::protocol::remoting_command::RemotingCommand,
) -> Option<LocalOrderingKey> {
    let (group, topic, queue_id) = match RequestCode::from(request.code()) {
        RequestCode::UpdateConsumerOffset => request
            .decode_command_custom_header::<UpdateConsumerOffsetRequestHeader>()
            .map(|header| (header.consumer_group, header.topic, header.queue_id))
            .ok()?,
        RequestCode::QueryConsumerOffset => request
            .decode_command_custom_header::<QueryConsumerOffsetRequestHeader>()
            .map(|header| (header.consumer_group, header.topic, header.queue_id))
            .ok()?,
        _ => return None,
    };
    Some(LocalOrderingKey::new(
        "consumer-offset",
        [group.to_string(), topic.to_string(), queue_id.to_string()],
    ))
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;
    use std::sync::Arc;
    use std::time::Duration;
    use std::time::Instant;

    use cheetah_string::CheetahString;
    use rocketmq_protocol::protocol::header::pop_message_request_header::PopMessageRequestHeader;
    use rocketmq_protocol::protocol::remoting_command::RemotingCommand;
    use rocketmq_proxy_core::ProxyError;
    use rocketmq_proxy_core::ProxyMessage;
    use rocketmq_proxy_core::ResourceIdentity;
    use rocketmq_proxy_core::SendMessageEntry;
    use rocketmq_proxy_core::SendMessageRequest;
    use tokio::sync::oneshot;
    use tokio::sync::Semaphore;
    use tokio_util::sync::CancellationToken;

    use super::*;
    use crate::local::LocalBrokerCommand;
    use crate::local::QueuedLocalBrokerCommand;

    struct BlockingHandler {
        entered: mpsc::Sender<i32>,
        release: Arc<Semaphore>,
        current: AtomicUsize,
        maximum: AtomicUsize,
    }

    impl LocalCommandHandler for BlockingHandler {
        async fn handle(&self, command: LocalBrokerCommand, _control: RequestControl) {
            let id = match &command {
                LocalBrokerCommand::ProcessRemoting { request, .. } => request.opaque(),
                LocalBrokerCommand::QueryRoute { .. } => -1,
                _ => -2,
            };
            let current = self.current.fetch_add(1, Ordering::AcqRel) + 1;
            self.maximum.fetch_max(current, Ordering::AcqRel);
            let _ = self.entered.send(id).await;
            if let Ok(permit) = self.release.acquire().await {
                permit.forget();
            }
            self.current.fetch_sub(1, Ordering::AcqRel);
            command.reject_unavailable();
        }
    }

    fn queued(command: LocalBrokerCommand) -> QueuedLocalBrokerCommand {
        let budget = rocketmq_runtime::ResourceBudgetTree::new(
            "test",
            rocketmq_runtime::BudgetLimit::new(1, 1, rocketmq_runtime::FullPolicy::Reject),
        )
        .unwrap()
        .root();
        QueuedLocalBrokerCommand {
            command,
            enqueued_at: Instant::now(),
            control: RequestControl::new(Instant::now(), None, None, &CancellationToken::new()).unwrap(),
            _permit: budget.try_acquire_data(1).expect("command permit"),
        }
    }

    fn pop_command(queue_id: i32, opaque: i32) -> LocalBrokerCommand {
        let (reply, _receiver) = oneshot::channel();
        let mut request = RemotingCommand::create_request_command(
            RequestCode::PopMessage,
            PopMessageRequestHeader {
                consumer_group: CheetahString::from("GroupA"),
                topic: CheetahString::from("TopicA"),
                queue_id,
                poll_time: 15_000,
                ..Default::default()
            },
        )
        .set_opaque(opaque);
        request.make_custom_header_to_net();
        LocalBrokerCommand::ProcessRemoting {
            request,
            timeout: Duration::from_millis(15_500),
            client_addr: None,
            reply,
        }
    }

    fn offset_command(code: RequestCode, queue_id: i32, opaque: i32) -> LocalBrokerCommand {
        let (reply, _receiver) = oneshot::channel();
        let consumer_group = CheetahString::from("GroupA");
        let topic = CheetahString::from("TopicA");
        let mut request = if code == RequestCode::UpdateConsumerOffset {
            RemotingCommand::create_request_command(
                code,
                UpdateConsumerOffsetRequestHeader {
                    consumer_group,
                    topic,
                    queue_id,
                    ..Default::default()
                },
            )
        } else {
            RemotingCommand::create_request_command(
                code,
                QueryConsumerOffsetRequestHeader {
                    consumer_group,
                    topic,
                    queue_id,
                    ..Default::default()
                },
            )
        }
        .set_opaque(opaque);
        request.make_custom_header_to_net();
        LocalBrokerCommand::ProcessRemoting {
            request,
            timeout: Duration::from_secs(3),
            client_addr: None,
            reply,
        }
    }

    fn route_command() -> LocalBrokerCommand {
        let (reply, _receiver) = oneshot::channel();
        LocalBrokerCommand::QueryRoute {
            topic: ResourceIdentity::new("", "TopicA"),
            reply,
        }
    }

    fn execution_contexts(name: &str) -> (ChildServiceContext, ChildServiceContext) {
        let runtime = rocketmq_runtime::RuntimeContext::try_from_current(name).expect("runtime context");
        let service = runtime.service_context(
            rocketmq_runtime::ScopeId::try_new(format!("{name}.service"))
                .expect("local execution test contexts use the fixed .service suffix"),
        );
        let lanes = service.component("lanes");
        (service, lanes)
    }

    #[test]
    fn long_poll_and_control_commands_use_independent_domains() {
        let pop = RemotingCommand::create_request_command(
            RequestCode::PopMessage,
            PopMessageRequestHeader {
                consumer_group: CheetahString::from("GroupA"),
                topic: CheetahString::from("TopicA"),
                queue_id: 1,
                poll_time: 15_000,
                ..Default::default()
            },
        );
        let (pop_reply, _pop_receiver) = oneshot::channel();
        let pop = LocalBrokerCommand::ProcessRemoting {
            request: pop,
            timeout: Duration::from_millis(15_500),
            client_addr: None,
            reply: pop_reply,
        };
        let (route_reply, _route_receiver) = oneshot::channel();
        let route = LocalBrokerCommand::QueryRoute {
            topic: ResourceIdentity::new("", "TopicA"),
            reply: route_reply,
        };

        assert_eq!(pop.execution_class(), LocalExecutionClass::LongPoll);
        assert_eq!(route.execution_class(), LocalExecutionClass::Control);
        assert_eq!(pop.ordering_key(), None);
        assert_eq!(route.ordering_key(), None);
    }

    #[test]
    fn only_message_groups_and_queue_offsets_have_an_order() {
        let send = |client: &str, group: Option<&str>| {
            let (reply, _receiver) = oneshot::channel();
            let mut message = ProxyMessage::new("TopicA", b"body".to_vec());
            if let Some(group) = group {
                message
                    .put_property(MessageConst::PROPERTY_SHARDING_KEY, group)
                    .expect("message group");
            }
            LocalBrokerCommand::SendMessage {
                request: SendMessageRequest {
                    messages: vec![SendMessageEntry {
                        topic: ResourceIdentity::new("", "TopicA"),
                        client_message_id: "id".to_owned(),
                        message,
                        queue_id: None,
                        broker_name: None,
                    }],
                    timeout: None,
                    validate_message_type: false,
                },
                client_id: Some(client.to_owned()),
                request_id: "request".to_owned(),
                client_addr: None,
                reply,
            }
        };
        assert_eq!(send("client-a", None).ordering_key(), None);
        let ordered = send("client-a", Some("order-1")).ordering_key();
        assert!(ordered.is_some());
        assert_eq!(ordered, send("client-a", Some("order-1")).ordering_key());
        assert_ne!(ordered, send("client-b", Some("order-1")).ordering_key());

        let update = offset_command(RequestCode::UpdateConsumerOffset, 0, 1).ordering_key();
        assert!(update.is_some());
        assert_eq!(
            update,
            offset_command(RequestCode::QueryConsumerOffset, 0, 2).ordering_key(),
            "a query reads the updates that arrived before it"
        );
        assert_ne!(
            update,
            offset_command(RequestCode::UpdateConsumerOffset, 1, 3).ordering_key()
        );
        for code in [
            RequestCode::AckMessage,
            RequestCode::BatchAckMessage,
            RequestCode::ChangeMessageInvisibleTime,
            RequestCode::PullMessage,
            RequestCode::ConsumerSendMsgBack,
        ] {
            let (reply, _receiver) = oneshot::channel();
            let command = LocalBrokerCommand::ProcessRemoting {
                request: RemotingCommand::create_remoting_command(code),
                timeout: Duration::from_secs(3),
                client_addr: None,
                reply,
            };
            assert_eq!(command.ordering_key(), None, "{code:?}");
        }
    }

    #[tokio::test]
    async fn saturated_long_poll_lane_does_not_block_control_work() {
        let config = LocalConfig {
            command_queue_capacity: 4,
            io_max_inflight: 2,
            control_reserve: 1,
            long_poll_max_inflight: 1,
            ..LocalConfig::default()
        };
        let policy = LocalExecutionPolicy::from_config(&config);
        let (sender, receiver) = mpsc::channel(4);
        sender.send(queued(pop_command(0, 1))).await.expect("first poll");
        sender.send(queued(pop_command(1, 2))).await.expect("second poll");
        sender.send(queued(route_command())).await.expect("control command");
        drop(sender);
        let (entered_tx, mut entered_rx) = mpsc::channel(4);
        let release = Arc::new(Semaphore::new(0));
        let handler = Arc::new(BlockingHandler {
            entered: entered_tx,
            release: release.clone(),
            current: AtomicUsize::new(0),
            maximum: AtomicUsize::new(0),
        });
        let (service, lanes) = execution_contexts("proxy-local-long-poll-isolation");
        let run = run_local_execution(
            policy,
            receiver,
            CancellationToken::new(),
            service.clone(),
            lanes,
            handler.clone(),
            Duration::from_secs(1),
        );
        let observe = async {
            let first = entered_rx.recv().await.expect("first active command");
            let second = entered_rx.recv().await.expect("control command");
            assert_ne!(first, second);
            assert!([first, second].contains(&1));
            assert!([first, second].contains(&-1));
            assert!(matches!(entered_rx.try_recv(), Err(mpsc::error::TryRecvError::Empty)));
            release.add_permits(2);
            assert_eq!(entered_rx.recv().await, Some(2));
            release.add_permits(1);
        };
        let ((), ()) = tokio::join!(run, observe);
        assert_eq!(handler.maximum.load(Ordering::Acquire), 2);
        let report = service.task_group().shutdown(Duration::from_secs(1)).await;
        assert!(report.is_healthy(), "{}", report.to_json());
    }

    #[tokio::test]
    async fn offset_updates_of_one_queue_remain_fifo() {
        let config = LocalConfig {
            command_queue_capacity: 3,
            ..LocalConfig::default()
        };
        let (sender, receiver) = mpsc::channel(3);
        sender
            .send(queued(offset_command(RequestCode::UpdateConsumerOffset, 0, 1)))
            .await
            .expect("first update");
        sender
            .send(queued(offset_command(RequestCode::UpdateConsumerOffset, 0, 2)))
            .await
            .expect("second update");
        drop(sender);
        let (entered_tx, mut entered_rx) = mpsc::channel(3);
        let release = Arc::new(Semaphore::new(0));
        let handler = Arc::new(BlockingHandler {
            entered: entered_tx,
            release: release.clone(),
            current: AtomicUsize::new(0),
            maximum: AtomicUsize::new(0),
        });
        let (service, lanes) = execution_contexts("proxy-local-queue-fifo");
        let run = run_local_execution(
            LocalExecutionPolicy::from_config(&config),
            receiver,
            CancellationToken::new(),
            service.clone(),
            lanes,
            handler.clone(),
            Duration::from_secs(1),
        );
        let observe = async {
            assert_eq!(entered_rx.recv().await, Some(1));
            tokio::task::yield_now().await;
            assert!(matches!(entered_rx.try_recv(), Err(mpsc::error::TryRecvError::Empty)));
            release.add_permits(1);
            assert_eq!(entered_rx.recv().await, Some(2));
            release.add_permits(1);
        };
        let ((), ()) = tokio::join!(run, observe);
        assert_eq!(handler.maximum.load(Ordering::Acquire), 1);
        let report = service.task_group().shutdown(Duration::from_secs(1)).await;
        assert!(report.is_healthy(), "{}", report.to_json());
    }

    #[test]
    fn the_task_of_a_command_does_not_hold_the_state_of_its_handler() {
        struct LargeHandler;
        impl LocalCommandHandler for LargeHandler {
            async fn handle(&self, command: LocalBrokerCommand, _control: RequestControl) {
                let state = [1_u8; 64 * 1024];
                tokio::task::yield_now().await;
                assert_eq!(state.iter().map(|byte| usize::from(*byte)).sum::<usize>(), state.len());
                command.reject_unavailable();
            }
        }
        let limits = LocalExecutionLimits::new(LocalExecutionPolicy::from_config(&LocalConfig::default()));
        let cancellation = CancellationToken::new();

        let task = execute_queued_command(
            queued(pop_command(-1, 1)),
            Duration::from_secs(1),
            &limits,
            &LargeHandler,
            &cancellation,
        );

        let size = std::mem::size_of_val(&task);
        assert!(size < 8 * 1024, "starting a command copies {size} bytes");
    }

    #[tokio::test]
    async fn commands_of_one_consumer_queue_run_at_the_same_time() {
        let (sender, receiver) = mpsc::channel(4);
        for opaque in 1..=4 {
            sender
                .send(queued(pop_command(-1, opaque)))
                .await
                .expect("receive of the same group, topic and queue");
        }
        drop(sender);
        let (entered_tx, mut entered_rx) = mpsc::channel(4);
        let release = Arc::new(Semaphore::new(0));
        let handler = Arc::new(BlockingHandler {
            entered: entered_tx,
            release: release.clone(),
            current: AtomicUsize::new(0),
            maximum: AtomicUsize::new(0),
        });
        let (service, lanes) = execution_contexts("proxy-local-concurrent-receives");
        let run = run_local_execution(
            LocalExecutionPolicy::from_config(&LocalConfig::default()),
            receiver,
            CancellationToken::new(),
            service.clone(),
            lanes,
            handler.clone(),
            Duration::from_secs(5),
        );
        let observe = async {
            for _ in 0..4 {
                tokio::time::timeout(Duration::from_secs(5), entered_rx.recv())
                    .await
                    .expect("no receive waits for another one")
                    .expect("running receive");
            }
            release.add_permits(4);
        };
        let ((), ()) = tokio::join!(run, observe);
        assert_eq!(handler.maximum.load(Ordering::Acquire), 4);
        assert_eq!(handler.current.load(Ordering::Acquire), 0);
        let report = service.task_group().shutdown(Duration::from_secs(1)).await;
        assert!(report.is_healthy(), "{}", report.to_json());
    }

    #[tokio::test]
    async fn shutdown_lets_a_running_command_finish_and_rejects_a_waiting_one() {
        let config = LocalConfig {
            long_poll_max_inflight: 1,
            command_queue_max_age_millis: 60_000,
            ..LocalConfig::default()
        };
        let (sender, receiver) = mpsc::channel(2);
        sender.send(queued(pop_command(0, 1))).await.expect("running receive");
        let (entered_tx, mut entered_rx) = mpsc::channel(2);
        let release = Arc::new(Semaphore::new(0));
        let handler = Arc::new(BlockingHandler {
            entered: entered_tx,
            release: release.clone(),
            current: AtomicUsize::new(0),
            maximum: AtomicUsize::new(0),
        });
        let (service, lanes) = execution_contexts("proxy-local-unordered-shutdown");
        let stopping = CancellationToken::new();
        let run = run_local_execution(
            LocalExecutionPolicy::from_config(&config),
            receiver,
            stopping.clone(),
            service.clone(),
            lanes,
            handler.clone(),
            Duration::from_secs(5),
        );
        let observe = async {
            assert_eq!(entered_rx.recv().await, Some(1));
            let (reply, waiting) = oneshot::channel();
            let mut command = pop_command(0, 2);
            if let LocalBrokerCommand::ProcessRemoting { reply: slot, .. } = &mut command {
                *slot = reply;
            }
            sender
                .send(queued(command))
                .await
                .expect("receive that waits for a permit");
            while sender.capacity() < sender.max_capacity() {
                tokio::task::yield_now().await;
            }
            stopping.cancel();
            assert!(waiting.await.expect("the waiting receive is answered").is_err());
            assert_eq!(handler.current.load(Ordering::Acquire), 1, "the running one continues");
            release.add_permits(1);
        };
        let ((), ()) = tokio::join!(run, observe);
        assert_eq!(handler.current.load(Ordering::Acquire), 0);
        assert_eq!(handler.maximum.load(Ordering::Acquire), 1);
        let report = service.task_group().shutdown(Duration::from_secs(1)).await;
        assert!(report.is_healthy(), "{}", report.to_json());
    }

    #[tokio::test]
    async fn the_wait_for_a_permit_ends_with_the_queue_age() {
        let (entered, mut events) = mpsc::channel(1);
        let handler = BlockingHandler {
            entered,
            release: Arc::new(Semaphore::new(0)),
            current: AtomicUsize::new(0),
            maximum: AtomicUsize::new(0),
        };
        let limits = LocalExecutionLimits::new(LocalExecutionPolicy::from_config(&LocalConfig {
            long_poll_max_inflight: 1,
            ..LocalConfig::default()
        }));
        let _held = limits
            .try_acquire(LocalExecutionClass::LongPoll)
            .expect("the only long-poll permit");
        let (reply, waiting) = oneshot::channel();
        let mut command = pop_command(0, 1);
        if let LocalBrokerCommand::ProcessRemoting { reply: slot, .. } = &mut command {
            *slot = reply;
        }
        execute_queued_command(
            queued(command),
            Duration::from_millis(50),
            &limits,
            &handler,
            &CancellationToken::new(),
        )
        .await;
        assert!(matches!(
            waiting.await.expect("the receive is answered"),
            Err(ProxyError::TooManyRequests { .. })
        ));
        assert!(events.try_recv().is_err());
    }

    #[tokio::test]
    async fn cancelled_or_expired_commands_never_enter_handler() {
        let (entered, mut events) = mpsc::channel(1);
        let handler = BlockingHandler {
            entered,
            release: Arc::new(Semaphore::new(1)),
            current: AtomicUsize::new(0),
            maximum: AtomicUsize::new(0),
        };
        let limits = LocalExecutionLimits::new(LocalExecutionPolicy::from_config(&LocalConfig::default()));
        for expired in [false, true] {
            let mut command = queued(route_command());
            if expired {
                command.control.deadline_at = Some(Instant::now());
            } else {
                command.control.cancellation.cancel();
            }
            execute_queued_command(
                command,
                Duration::from_secs(60),
                &limits,
                &handler,
                &CancellationToken::new(),
            )
            .await;
            assert!(events.try_recv().is_err());
            assert_eq!(handler.maximum.load(Ordering::Acquire), 0);
        }
    }

    #[tokio::test]
    async fn cancellation_interrupts_slot_wait_without_releasing_running_owner() {
        let (entered, mut events) = mpsc::channel(2);
        let release = Arc::new(Semaphore::new(0));
        let handler = BlockingHandler {
            entered,
            release: release.clone(),
            current: AtomicUsize::new(0),
            maximum: AtomicUsize::new(0),
        };
        let limits = LocalExecutionLimits::new(LocalExecutionPolicy::from_config(&LocalConfig::default()));
        let command = queued(route_command());
        let caller = command.control.cancellation.clone();
        let cancellation = CancellationToken::new();
        let running = execute_queued_command(command, Duration::from_secs(60), &limits, &handler, &cancellation);
        let observe = async {
            events.recv().await.unwrap();
            caller.cancel();
            tokio::task::yield_now().await;
            assert_eq!(
                handler.current.load(Ordering::Acquire),
                1,
                "started handler remains owned"
            );
            release.add_permits(1);
        };
        tokio::join!(running, observe);
        assert_eq!(handler.current.load(Ordering::Acquire), 0);
        let held = limits
            .total_inflight
            .clone()
            .acquire_many_owned(limits.total_inflight.available_permits() as u32)
            .await
            .unwrap();
        let command = queued(route_command());
        let caller = command.control.cancellation.clone();
        let waiting = execute_queued_command(command, Duration::from_secs(60), &limits, &handler, &cancellation);
        let cancel = async {
            tokio::task::yield_now().await;
            caller.cancel();
        };
        tokio::join!(waiting, cancel);
        assert!(events.try_recv().is_err());
        drop(held);
    }
}
