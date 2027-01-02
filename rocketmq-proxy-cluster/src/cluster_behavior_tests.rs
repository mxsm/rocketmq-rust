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

use std::collections::HashSet;
use std::collections::VecDeque;
use std::future::Future;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use async_trait::async_trait;
use rocketmq_error::Error as CanonicalError;
use rocketmq_model::result::PullResponse;
use rocketmq_protocol::protocol::header::extra_info_util::ExtraInfoUtil;
use rocketmq_proxy_core::ConsumerFilterExpression;
use rocketmq_proxy_core::ProxyMessage;
use rocketmq_proxy_core::ReceiveTarget;
use rocketmq_security_api::SecurityProviderError;
use rocketmq_security_api::SecurityRequestView;
use rocketmq_security_api::Signature;
use tokio::sync::oneshot;
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

use super::*;

#[path = "cluster_behavior_tests/concurrent_consume.rs"]
mod concurrent_consume;
#[path = "cluster_behavior_tests/concurrent_send.rs"]
mod concurrent_send;
#[path = "cluster_behavior_tests/dead_letter.rs"]
mod dead_letter;

type EventLog = Arc<Mutex<Vec<&'static str>>>;
/// Broker address, Broker name, consumer group and delay level of one send-back.
type SendBackTarget = (String, Option<String>, String, i32);
type SendScript = Arc<Mutex<VecDeque<Result<Option<SendResult>, CanonicalError>>>>;

fn readiness_cluster() -> ClusterInfo {
    let broker = rocketmq_protocol::protocol::route::route_data_view::BrokerData::new(
        "DefaultCluster".into(),
        "broker-a".into(),
        HashMap::from([(MASTER_ID, "127.0.0.1:10911".into())]),
        None,
    );
    ClusterInfo::new(
        Some(HashMap::from([("broker-a".into(), broker)])),
        Some(HashMap::from([(
            "DefaultCluster".into(),
            std::collections::HashSet::from(["broker-a".into()]),
        )])),
    )
}

#[tokio::test]
async fn readiness_requires_fresh_configured_cluster_and_read_only_broker_metadata() {
    use rocketmq_protocol::code::response_code::ResponseCode;
    let events = Arc::new(Mutex::new(Vec::new()));
    let client = Arc::new(ScriptedClientIo::new(events.clone()));
    let mut state = ClusterWorkerState::new();
    state.client = Some(client.clone());
    for (code, body, healthy) in [
        (
            ResponseCode::Success,
            Some(br#"{"table":{"brokerVersion":"5.3"}}"#.to_vec()),
            true,
        ),
        (
            ResponseCode::Success,
            Some(br#"{"table":{"authWriteScope":"unavailable"}}"#.to_vec()),
            false,
        ),
        (
            ResponseCode::Success,
            Some(br#"{"table":{"authWriteScope":"{\"cluster\":\"DefaultCluster\",\"group\":\"broker-a\",\"master\":2,\"epoch\":3,\"revision\":1}"}}"#.to_vec()),
            true,
        ),
        (
            ResponseCode::Success,
            Some(br#"{"table":{"authWriteScope":"{\"cluster\":\"DefaultCluster\",\"group\":\"broker-b\",\"master\":2,\"epoch\":3,\"revision\":1}"}}"#.to_vec()),
            false,
        ),
        (ResponseCode::NoPermission, None, false),
        (ResponseCode::Success, None, false),
        (ResponseCode::Success, Some(b"invalid".to_vec()), false),
    ] {
        client.clusters.lock().unwrap().push_back(Ok(readiness_cluster()));
        let mut response = RemotingCommand::create_response_command_with_code(code);
        if let Some(body) = body {
            response = response.set_body(body);
        }
        client.metadata_responses.lock().unwrap().push_back(Ok(response));
        assert_eq!(
            cluster_readiness_inner(&ClusterConfig::default(), &mut state)
                .await
                .is_ok(),
            healthy
        );
    }
    let config = ClusterConfig {
        broker_cluster_name: "other-cluster".into(),
        ..Default::default()
    };
    client.clusters.lock().unwrap().push_back(Ok(readiness_cluster()));
    assert!(cluster_readiness_inner(&config, &mut state).await.is_err());
    assert_eq!(client.readiness_calls.load(Ordering::Acquire), 8);
    assert_eq!(client.metadata_calls.load(Ordering::Acquire), 7);
    assert!(
        events.lock().unwrap().is_empty(),
        "readiness must not start a producer or send messages"
    );
}

#[tokio::test(start_paused = true)]
async fn auth_metadata_reads_bypass_positive_and_negative_cache_and_require_a_master() {
    let config = ClusterConfig::default();
    assert!(!config.metadata_cache_ttl().is_zero());
    let client = Arc::new(ScriptedClientIo::new(Arc::new(Mutex::new(Vec::new()))));
    let mut state = ClusterWorkerState::new();
    state.client = Some(client.clone());
    let mut follower_only = readiness_cluster();
    follower_only
        .broker_addr_table
        .as_mut()
        .unwrap()
        .get_mut("broker-a")
        .unwrap()
        .set_broker_addrs(HashMap::from([(1, "127.0.0.2:10911".into())]));
    client.clusters.lock().unwrap().extend([
        Ok(readiness_cluster()),
        Ok(readiness_cluster()),
        Ok(readiness_cluster()),
        Ok(readiness_cluster()),
        Ok(follower_only.clone()),
        Ok(follower_only),
        Ok(readiness_cluster()),
        Ok(readiness_cluster()),
    ]);
    client
        .users
        .lock()
        .unwrap()
        .extend([None, Some(UserInfo::default()), None]);
    client
        .acls
        .lock()
        .unwrap()
        .extend([None, Some(AclInfo::default()), None]);

    // No clock advance between creation, loss of the master and revocation.
    for present in [false, true] {
        assert_eq!(
            query_user_inner(&config, &mut state, "alice".into())
                .await
                .unwrap()
                .is_some(),
            present
        );
        assert_eq!(
            query_acl_inner(&config, &mut state, "User:alice".into())
                .await
                .unwrap()
                .is_some(),
            present
        );
    }
    assert!(query_user_inner(&config, &mut state, "alice".into()).await.is_err());
    assert!(query_acl_inner(&config, &mut state, "User:alice".into()).await.is_err());
    assert!(query_user_inner(&config, &mut state, "alice".into())
        .await
        .unwrap()
        .is_none());
    assert!(query_acl_inner(&config, &mut state, "User:alice".into())
        .await
        .unwrap()
        .is_none());
    assert_eq!(client.readiness_calls.load(Ordering::Acquire), 8);
}

#[tokio::test(start_paused = true)]
async fn readiness_route_and_broker_reads_share_one_deadline() {
    let mut client = ScriptedClientIo::new(Arc::new(Mutex::new(Vec::new())));
    client.cluster_delay = Some(Duration::from_secs(2));
    client.metadata_delay = Some(Duration::from_secs(2));
    client.clusters.lock().unwrap().push_back(Ok(readiness_cluster()));
    let client = Arc::new(client);
    let mut state = ClusterWorkerState::new();
    state.client = Some(client.clone());
    let started = tokio::time::Instant::now();
    assert!(cluster_readiness_inner(&ClusterConfig::default(), &mut state)
        .await
        .is_err());
    assert_eq!(started.elapsed(), Duration::from_secs(3));
    assert_eq!(client.metadata_calls.load(Ordering::Acquire), 1);
}

struct EmptySigner;

impl OutboundSigner for EmptySigner {
    fn sign(&self, _request: SecurityRequestView<'_>) -> Result<Signature, SecurityProviderError> {
        Ok(Signature::new(Vec::new()))
    }
}

struct ProducerStartControl {
    entered: Mutex<Option<oneshot::Sender<()>>>,
    block: Notify,
}

struct ScriptedClientIo {
    events: EventLog,
    routes: Mutex<VecDeque<Result<Option<TopicRouteData>, CanonicalError>>>,
    pulls: Mutex<VecDeque<Result<PullResponse<StoredMessage>, CanonicalError>>>,
    pull_requests: Mutex<Vec<(PullMessageRequestHeader, u64)>>,
    send_backs: Mutex<VecDeque<Result<(), CanonicalError>>>,
    send_back_messages: Mutex<Vec<(StoredMessage, u64)>>,
    send_back_targets: Mutex<Vec<SendBackTarget>>,
    pops: Mutex<VecDeque<Result<PopResult, CanonicalError>>>,
    acks: Mutex<VecDeque<Result<AckResult, CanonicalError>>>,
    pop_requests: Mutex<Vec<PopMessageRequestHeader>>,
    ack_requests: Mutex<Vec<(CheetahString, AckMessageRequestHeader)>>,
    broker_lookup_misses: AtomicUsize,
    route_panics: AtomicUsize,
    route_calls: AtomicUsize,
    refresh_calls: AtomicUsize,
    ack_calls: AtomicUsize,
    pull_calls: AtomicUsize,
    readiness_calls: AtomicUsize,
    clusters: Mutex<VecDeque<Result<ClusterInfo, CanonicalError>>>,
    users: Mutex<VecDeque<Option<UserInfo>>>,
    acls: Mutex<VecDeque<Option<AclInfo>>>,
    metadata_responses: Mutex<VecDeque<Result<RemotingCommand, CanonicalError>>>,
    metadata_calls: AtomicUsize,
    cluster_delay: Option<Duration>,
    metadata_delay: Option<Duration>,
    start_entered: Mutex<Option<oneshot::Sender<()>>>,
    start_block: Option<Arc<Notify>>,
    pull_entered: Mutex<Option<oneshot::Sender<()>>>,
    pull_block: Option<Arc<Notify>>,
    pull_delay: Option<Duration>,
    pull_wait_poll_gate: Option<CancellationToken>,
    shutdown_block: Option<Arc<Notify>>,
    call_gate: Option<Arc<concurrent_consume::CallGate>>,
}

impl ScriptedClientIo {
    fn new(events: EventLog) -> Self {
        Self {
            events,
            routes: Mutex::new(VecDeque::new()),
            pulls: Mutex::new(VecDeque::new()),
            pull_requests: Mutex::new(Vec::new()),
            send_backs: Mutex::new(VecDeque::new()),
            send_back_messages: Mutex::new(Vec::new()),
            send_back_targets: Mutex::new(Vec::new()),
            pops: Mutex::new(VecDeque::new()),
            acks: Mutex::new(VecDeque::new()),
            pop_requests: Mutex::new(Vec::new()),
            ack_requests: Mutex::new(Vec::new()),
            broker_lookup_misses: AtomicUsize::new(0),
            route_panics: AtomicUsize::new(0),
            route_calls: AtomicUsize::new(0),
            refresh_calls: AtomicUsize::new(0),
            ack_calls: AtomicUsize::new(0),
            pull_calls: AtomicUsize::new(0),
            readiness_calls: AtomicUsize::new(0),
            clusters: Mutex::new(VecDeque::new()),
            users: Mutex::new(VecDeque::new()),
            acls: Mutex::new(VecDeque::new()),
            metadata_responses: Mutex::new(VecDeque::new()),
            metadata_calls: AtomicUsize::new(0),
            cluster_delay: None,
            metadata_delay: None,
            start_entered: Mutex::new(None),
            start_block: None,
            pull_entered: Mutex::new(None),
            pull_block: None,
            pull_delay: None,
            pull_wait_poll_gate: None,
            shutdown_block: None,
            call_gate: None,
        }
    }

    fn blocking_start(events: EventLog) -> (Self, oneshot::Receiver<()>) {
        let (sender, receiver) = oneshot::channel();
        let mut client = Self::new(events);
        client.start_entered = Mutex::new(Some(sender));
        client.start_block = Some(Arc::new(Notify::new()));
        (client, receiver)
    }

    fn blocking_shutdown(events: EventLog) -> Self {
        let mut client = Self::new(events);
        client.shutdown_block = Some(Arc::new(Notify::new()));
        client
    }

    fn blocking_pull(events: EventLog) -> (Self, oneshot::Receiver<()>) {
        let (sender, receiver) = oneshot::channel();
        let mut client = Self::new(events);
        client.pull_entered = Mutex::new(Some(sender));
        client.pull_block = Some(Arc::new(Notify::new()));
        (client, receiver)
    }

    fn record(&self, event: &'static str) {
        self.events.lock().expect("event log lock poisoned").push(event);
    }

    async fn pass_call_gate(&self) {
        if let Some(gate) = &self.call_gate {
            gate.pass().await;
        }
    }

    fn push_route(&self, route: TopicRouteData) {
        self.routes
            .lock()
            .expect("route script lock poisoned")
            .push_back(Ok(Some(route)));
    }

    fn push_pull(&self, response: PullResponse<StoredMessage>) {
        self.pulls
            .lock()
            .expect("pull script lock poisoned")
            .push_back(Ok(response));
    }

    fn push_pop(&self, result: PopResult) {
        self.pops
            .lock()
            .expect("pop script lock poisoned")
            .push_back(Ok(result));
    }

    fn push_ack(&self, result: AckResult) {
        self.acks
            .lock()
            .expect("ack script lock poisoned")
            .push_back(Ok(result));
    }

    fn push_ack_error(&self, message: &str) {
        self.acks
            .lock()
            .expect("ack script lock poisoned")
            .push_back(Err(canonical::argument(message.to_owned())));
    }

    fn fail_broker_lookup_times(&self, count: usize) {
        self.broker_lookup_misses.store(count, Ordering::Release);
    }

    fn panic_route_times(&self, count: usize) {
        self.route_panics.store(count, Ordering::Release);
    }

    fn scripted<T>(queue: &Mutex<VecDeque<Result<T, CanonicalError>>>, operation: &str) -> Result<T, CanonicalError> {
        queue
            .lock()
            .expect("Client script lock poisoned")
            .pop_front()
            .unwrap_or_else(|| Err(unexpected_client_call(operation)))
    }
}

fn unexpected_client_call(operation: &str) -> CanonicalError {
    canonical::argument(format!("unexpected scripted Client operation: {operation}"))
}

#[async_trait]
impl ClusterClientIo for ScriptedClientIo {
    async fn start(&self) -> Result<(), CanonicalError> {
        self.record("client.start");
        if let Some(sender) = self
            .start_entered
            .lock()
            .expect("start notification lock poisoned")
            .take()
        {
            let _ = sender.send(());
        }
        if let Some(block) = &self.start_block {
            block.notified().await;
        }
        Ok(())
    }

    async fn shutdown(&self) {
        self.record("client.shutdown");
        if let Some(block) = &self.shutdown_block {
            block.notified().await;
        }
    }

    async fn topic_route(&self, _topic: &str, _timeout_millis: u64) -> Result<Option<TopicRouteData>, CanonicalError> {
        self.record("client.route");
        self.route_calls.fetch_add(1, Ordering::AcqRel);
        if self
            .route_panics
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |remaining| {
                remaining.checked_sub(1)
            })
            .is_ok()
        {
            panic!("scripted route panic");
        }
        Self::scripted(&self.routes, "topic_route")
    }

    async fn lock_batch_mq(
        &self,
        _broker_addr: &str,
        _request: LockBatchRequestBody,
        _timeout_millis: u64,
    ) -> Result<HashSet<MessageQueue>, CanonicalError> {
        Err(unexpected_client_call("lock_batch_mq"))
    }

    async fn unlock_batch_mq(
        &self,
        _broker_addr: &CheetahString,
        _request: UnlockBatchRequestBody,
        _timeout_millis: u64,
    ) -> Result<(), CanonicalError> {
        Err(unexpected_client_call("unlock_batch_mq"))
    }

    async fn query_assignment(
        &self,
        _broker_addr: &CheetahString,
        _topic: CheetahString,
        _consumer_group: CheetahString,
        _client_id: CheetahString,
        _strategy_name: CheetahString,
        _message_model: MessageModel,
        _timeout_millis: u64,
    ) -> Result<Option<Vec<MessageQueueAssignment>>, CanonicalError> {
        Err(unexpected_client_call("query_assignment"))
    }

    async fn pop_message(
        &self,
        _broker_name: &CheetahString,
        _broker_addr: &CheetahString,
        request: PopMessageRequestHeader,
        _timeout_millis: u64,
    ) -> Result<PopResult, CanonicalError> {
        self.record("client.pop");
        self.pop_requests.lock().unwrap().push(request);
        self.pass_call_gate().await;
        Self::scripted(&self.pops, "pop_message")
    }

    async fn ack_message(
        &self,
        broker_addr: &CheetahString,
        request: AckMessageRequestHeader,
        _timeout_millis: u64,
    ) -> Result<AckResult, CanonicalError> {
        self.record("client.ack");
        self.ack_calls.fetch_add(1, Ordering::AcqRel);
        self.ack_requests.lock().unwrap().push((broker_addr.clone(), request));
        Self::scripted(&self.acks, "ack_message")
    }

    async fn batch_ack_message(
        &self,
        _broker_addr: &CheetahString,
        _request: BatchAckMessageRequestBody,
        _timeout_millis: u64,
    ) -> Result<AckResult, CanonicalError> {
        self.record("client.batch-ack");
        self.ack_calls.fetch_add(1, Ordering::AcqRel);
        self.pass_call_gate().await;
        Self::scripted(&self.acks, "batch_ack_message")
    }

    async fn change_invisible_time(
        &self,
        _broker_name: &CheetahString,
        _broker_addr: &CheetahString,
        _request: ChangeInvisibleTimeRequestHeader,
        _timeout_millis: u64,
    ) -> Result<AckResult, CanonicalError> {
        Err(unexpected_client_call("change_invisible_time"))
    }

    async fn end_transaction(
        &self,
        _broker_addr: &CheetahString,
        _request: EndTransactionRequestHeader,
        _remark: CheetahString,
        _timeout_millis: u64,
    ) -> Result<(), CanonicalError> {
        Err(unexpected_client_call("end_transaction"))
    }

    async fn find_subscribe_broker_addr(
        &self,
        _broker_name: &CheetahString,
        _broker_id: u64,
        _only_this_broker: bool,
    ) -> Option<CheetahString> {
        self.record("client.find-broker");
        let mut misses = self.broker_lookup_misses.load(Ordering::Acquire);
        while misses > 0 {
            match self.broker_lookup_misses.compare_exchange_weak(
                misses,
                misses - 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return None,
                Err(actual) => misses = actual,
            }
        }
        Some(CheetahString::from("127.0.0.1:10911"))
    }

    async fn refresh_topic_route(&self, _topic: &CheetahString) -> bool {
        self.record("client.refresh-route");
        self.refresh_calls.fetch_add(1, Ordering::AcqRel);
        true
    }

    async fn broker_name_for_queue(&self, queue: &MessageQueue) -> CheetahString {
        CheetahString::from(queue.broker_name())
    }

    async fn pull_response_from_broker(
        &self,
        _broker_addr: &str,
        request: PullMessageRequestHeader,
        timeout_millis: u64,
    ) -> Result<PullResponse<StoredMessage>, CanonicalError> {
        // Subscribe before publishing readiness so a broadcast cannot be lost
        // between the call count becoming visible and the wait being polled.
        let released = self.pull_block.as_ref().map(|block| block.notified());
        self.record("client.pull");
        self.pull_requests.lock().unwrap().push((request, timeout_millis));
        self.pull_calls.fetch_add(1, Ordering::AcqRel);
        if let Some(sender) = self
            .pull_entered
            .lock()
            .expect("pull notification lock poisoned")
            .take()
        {
            let _ = sender.send(());
        }
        if let Some(gate) = &self.pull_wait_poll_gate {
            gate.cancelled().await;
        }
        if let Some(released) = released {
            released.await;
        }
        if let Some(delay) = self.pull_delay {
            tokio::time::sleep(delay).await;
        }
        Self::scripted(&self.pulls, "pull_response_from_broker")
    }

    async fn consumer_send_message_back(
        &self,
        broker_addr: &str,
        broker_name: Option<&str>,
        message: &StoredMessage,
        consumer_group: &str,
        delay_level: i32,
        timeout_millis: u64,
        _max_consume_retry_times: i32,
    ) -> Result<(), CanonicalError> {
        self.record("client.send-back");
        self.send_back_targets.lock().unwrap().push((
            broker_addr.to_owned(),
            broker_name.map(ToOwned::to_owned),
            consumer_group.to_owned(),
            delay_level,
        ));
        self.send_back_messages
            .lock()
            .unwrap()
            .push((message.clone(), timeout_millis));
        Self::scripted(&self.send_backs, "consumer_send_message_back")
    }

    async fn update_consumer_offset(
        &self,
        _broker_addr: &CheetahString,
        _request: UpdateConsumerOffsetRequestHeader,
        _timeout_millis: u64,
    ) -> Result<(), CanonicalError> {
        Err(unexpected_client_call("update_consumer_offset"))
    }

    async fn query_consumer_offset(
        &self,
        _broker_addr: &str,
        _request: QueryConsumerOffsetRequestHeader,
        _timeout_millis: u64,
    ) -> Result<i64, CanonicalError> {
        Err(unexpected_client_call("query_consumer_offset"))
    }

    async fn min_offset(
        &self,
        _broker_addr: &str,
        _queue: &MessageQueue,
        _timeout_millis: u64,
    ) -> Result<i64, CanonicalError> {
        Err(unexpected_client_call("min_offset"))
    }

    async fn max_offset(
        &self,
        _broker_addr: &str,
        _queue: &MessageQueue,
        _timeout_millis: u64,
    ) -> Result<i64, CanonicalError> {
        Err(unexpected_client_call("max_offset"))
    }

    async fn search_offset(
        &self,
        _broker_addr: &str,
        _queue: &MessageQueue,
        _timestamp: i64,
        _boundary_type: BoundaryType,
        _timeout_millis: u64,
    ) -> Result<i64, CanonicalError> {
        Err(unexpected_client_call("search_offset"))
    }

    async fn topic_config(
        &self,
        _broker_addr: &CheetahString,
        _topic: CheetahString,
        _timeout_millis: u64,
    ) -> Result<rocketmq_model::topic::TopicConfig, CanonicalError> {
        Err(unexpected_client_call("topic_config"))
    }

    async fn subscription_group_config(
        &self,
        _broker_addr: &CheetahString,
        _group: CheetahString,
        _timeout_millis: u64,
    ) -> Result<SubscriptionGroupConfig, CanonicalError> {
        Err(unexpected_client_call("subscription_group_config"))
    }

    async fn broker_cluster_info(&self, _timeout_millis: u64) -> Result<ClusterInfo, CanonicalError> {
        self.readiness_calls.fetch_add(1, Ordering::AcqRel);
        if let Some(delay) = self.cluster_delay {
            tokio::time::sleep(delay).await;
        }
        self.clusters
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or_else(|| Err(unexpected_client_call("broker_cluster_info")))
    }

    async fn invoke_remoting(
        &self,
        broker_addr: &CheetahString,
        request: RemotingCommand,
        timeout_millis: u64,
    ) -> Result<RemotingCommand, CanonicalError> {
        assert_eq!(broker_addr.as_str(), "127.0.0.1:10911");
        assert_eq!(
            request.code(),
            rocketmq_protocol::code::request_code::RequestCode::GetBrokerRuntimeInfo as i32
        );
        assert!(request.get_body().is_none());
        assert!((1..=3_000).contains(&timeout_millis));
        self.metadata_calls.fetch_add(1, Ordering::AcqRel);
        self.pass_call_gate().await;
        if let Some(delay) = self.metadata_delay {
            tokio::time::sleep(delay).await;
        }
        self.metadata_responses
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or_else(|| Err(unexpected_client_call("invoke_remoting")))
    }

    async fn user(
        &self,
        _broker_addr: CheetahString,
        _username: CheetahString,
        _timeout_millis: u64,
    ) -> Result<Option<UserInfo>, CanonicalError> {
        self.users
            .lock()
            .unwrap()
            .pop_front()
            .ok_or_else(|| unexpected_client_call("user"))
    }

    async fn acl(
        &self,
        _broker_addr: CheetahString,
        _subject: CheetahString,
        _timeout_millis: u64,
    ) -> Result<Option<AclInfo>, CanonicalError> {
        self.acls
            .lock()
            .unwrap()
            .pop_front()
            .ok_or_else(|| unexpected_client_call("acl"))
    }
}

struct ScriptedProducerFactory {
    events: EventLog,
    send_results: SendScript,
    start_control: Option<Arc<ProducerStartControl>>,
}

struct CapturingClientFactory {
    client: Arc<dyn ClusterClientIo>,
    observed: Arc<Mutex<Option<(u64, bool)>>>,
}

impl ClusterClientFactory for CapturingClientFactory {
    fn get_or_create(
        &self,
        _client_runtime: &ClientRuntime,
        domain_id: u64,
        _client_config: RocketmqClientConfig,
        rpc_hook: Option<Arc<ClientRpcHook>>,
    ) -> Result<Arc<dyn ClusterClientIo>, CanonicalError> {
        *self.observed.lock().expect("Client factory observation lock poisoned") =
            Some((domain_id, rpc_hook.is_some()));
        Ok(self.client.clone())
    }
}

impl ClusterProducerFactory for ScriptedProducerFactory {
    fn create(
        &self,
        _client_runtime: Arc<ClientRuntime>,
        _domain_id: u64,
        _config: &ClusterConfig,
        producer_group: &str,
        _timeout_millis: u64,
        _rpc_hook: Option<Arc<ClientRpcHook>>,
    ) -> Box<dyn ClusterProducerIo> {
        self.events
            .lock()
            .expect("event log lock poisoned")
            .push("producer.create");
        Box::new(ScriptedProducer {
            events: self.events.clone(),
            send_results: self.send_results.clone(),
            group: producer_group.to_owned(),
            topics: Vec::new(),
            start_control: self.start_control.clone(),
        })
    }
}

struct ScriptedProducer {
    events: EventLog,
    send_results: SendScript,
    group: String,
    topics: Vec<CheetahString>,
    start_control: Option<Arc<ProducerStartControl>>,
}

#[async_trait]
impl ClusterProducerIo for ScriptedProducer {
    fn set_topics(&mut self, topics: Vec<CheetahString>) {
        self.topics = topics;
    }

    fn topics(&self) -> Vec<CheetahString> {
        self.topics.clone()
    }

    fn set_send_timeout(&mut self, _timeout_millis: u32) {}

    fn producer_group(&self) -> CheetahString {
        self.group.clone().into()
    }

    async fn start(&mut self) -> Result<(), CanonicalError> {
        self.events
            .lock()
            .expect("event log lock poisoned")
            .push("producer.start");
        if let Some(control) = &self.start_control {
            if let Some(sender) = control
                .entered
                .lock()
                .expect("producer start notification lock poisoned")
                .take()
            {
                let _ = sender.send(());
            }
            control.block.notified().await;
        }
        Ok(())
    }

    async fn shutdown(&mut self) {
        self.events
            .lock()
            .expect("event log lock poisoned")
            .push("producer.shutdown");
    }

    async fn recall_message(
        &mut self,
        _topic: CheetahString,
        _recall_handle: CheetahString,
    ) -> Result<String, CanonicalError> {
        Err(unexpected_client_call("producer.recall_message"))
    }

    async fn fetch_publish_message_queues(&mut self, _topic: &str) -> Result<Vec<MessageQueue>, CanonicalError> {
        Err(unexpected_client_call("producer.fetch_publish_message_queues"))
    }

    async fn send(&mut self, _message: Message, _timeout_millis: u64) -> Result<Option<SendResult>, CanonicalError> {
        self.events
            .lock()
            .expect("event log lock poisoned")
            .push("producer.send");
        self.send_results
            .lock()
            .expect("send script lock poisoned")
            .pop_front()
            .unwrap_or_else(|| Err(unexpected_client_call("producer.send")))
    }

    async fn send_to_queue(
        &mut self,
        message: Message,
        _queue: MessageQueue,
        timeout_millis: u64,
    ) -> Result<Option<SendResult>, CanonicalError> {
        self.send(message, timeout_millis).await
    }

    async fn send_batch(
        &mut self,
        _messages: Vec<Message>,
        _timeout_millis: u64,
    ) -> Result<SendResult, CanonicalError> {
        self.events
            .lock()
            .expect("event log lock poisoned")
            .push("producer.send_batch");
        self.send_results
            .lock()
            .expect("send script lock poisoned")
            .pop_front()
            .unwrap_or_else(|| Err(unexpected_client_call("producer.send_batch")))?
            .ok_or_else(|| unexpected_client_call("producer.send_batch.empty_result"))
    }

    async fn send_batch_to_queue(
        &mut self,
        messages: Vec<Message>,
        _queue: MessageQueue,
        timeout_millis: u64,
    ) -> Result<SendResult, CanonicalError> {
        self.send_batch(messages, timeout_millis).await
    }
}

async fn run_test_worker<T, F, Fut>(
    client: Arc<dyn ClusterClientIo>,
    producer_factory: Arc<dyn ClusterProducerFactory>,
    scenario: F,
) -> T
where
    F: FnOnce(ClusterTaskExecutor, CancellationToken) -> Fut,
    Fut: Future<Output = T>,
{
    run_test_worker_with_config(ClusterConfig::default(), client, producer_factory, scenario).await
}

async fn run_test_worker_with_config<T, F, Fut>(
    config: ClusterConfig,
    client: Arc<dyn ClusterClientIo>,
    producer_factory: Arc<dyn ClusterProducerFactory>,
    scenario: F,
) -> T
where
    F: FnOnce(ClusterTaskExecutor, CancellationToken) -> Fut,
    Fut: Future<Output = T>,
{
    let state = ClusterWorkerState::with_test_runtime(client, producer_factory);
    run_scripted_worker(config, state, scenario).await
}

async fn run_scripted_worker<T, F, Fut>(config: ClusterConfig, state: ClusterWorkerState, scenario: F) -> T
where
    F: FnOnce(ClusterTaskExecutor, CancellationToken) -> Fut,
    Fut: Future<Output = T>,
{
    run_scripted_worker_with_policy(config, state, ClusterExecutionPolicy::default(), scenario).await
}

async fn run_scripted_worker_with_policy<T, F, Fut>(
    config: ClusterConfig,
    state: ClusterWorkerState,
    policy: ClusterExecutionPolicy,
    scenario: F,
) -> T
where
    F: FnOnce(ClusterTaskExecutor, CancellationToken) -> Fut,
    Fut: Future<Output = T>,
{
    let service = test_service_context("proxy-cluster-scripted");
    let executor_result = ClusterTaskExecutor::new_with_test_state(config, state, &service, policy);
    assert!(executor_result.is_ok(), "scripted cluster execution starts");
    let Some((executor, cancellation)) = executor_result.ok() else {
        std::process::abort();
    };
    let result = scenario(executor, cancellation.clone()).await;
    cancellation.cancel();
    let report = service.task_group().shutdown(Duration::from_secs(1)).await;
    assert!(report.is_healthy(), "{}", report.to_json());
    result
}

fn found_message(offset: i64, body: &'static [u8]) -> StoredMessage {
    let host = rocketmq_model::message::HostAddr::V4([127, 0, 0, 1], 10911);
    StoredMessage {
        topic: "TopicA".into(),
        body: Some(bytes::Bytes::from_static(body)),
        properties: Default::default(),
        meta: rocketmq_model::message::StoreMeta {
            queue_id: 0,
            queue_offset: 0,
            commit_log_offset: offset,
            born_host: host,
            store_host: host,
            flag: 0,
            store_size: 0,
            body_crc: 0,
            sys_flag: Default::default(),
            born_timestamp: 0,
            store_timestamp: 0,
            reconsume_times: 0,
            prepared_transaction_offset: 0,
        },
    }
}

fn filter_expression() -> ConsumerFilterExpression {
    ConsumerFilterExpression {
        expression_type: "TAG".to_owned(),
        expression: "*".to_owned(),
    }
}

fn target() -> MessageQueueTarget {
    MessageQueueTarget {
        topic: ResourceIdentity::new("", "TopicA"),
        queue_id: 0,
        broker_name: Some("broker-a".to_owned()),
        broker_addr: Some("127.0.0.1:10911".to_owned()),
    }
}

fn pull_request(group: &str) -> PullMessageRequest {
    PullMessageRequest {
        group: ResourceIdentity::new("", group),
        target: target(),
        offset: 5,
        batch_size: 16,
        filter_expression: filter_expression(),
        long_polling_timeout: Duration::from_secs(1),
    }
}

fn ack_request(group: &str) -> AckMessageRequest {
    AckMessageRequest {
        group: ResourceIdentity::new("", group),
        topic: ResourceIdentity::new("", "TopicA"),
        entries: vec![AckMessageEntry {
            message_id: "message-id".to_owned(),
            receipt_handle: ExtraInfoUtil::build_extra_info_with_offset(0, 1, 30_000, 0, "TopicA", "broker-a", 0, 7),
            lite_topic: None,
        }],
    }
}

fn batch_ack_request(group: &str, count: usize) -> AckMessageRequest {
    AckMessageRequest {
        group: ResourceIdentity::new("", group),
        topic: ResourceIdentity::new("", "TopicA"),
        entries: (0..count)
            .map(|offset| AckMessageEntry {
                message_id: format!("message-{offset}"),
                receipt_handle: ExtraInfoUtil::build_extra_info_with_offset(
                    100,
                    1,
                    30_000,
                    0,
                    "TopicA",
                    "broker-a",
                    0,
                    100 + offset as i64,
                ),
                lite_topic: None,
            })
            .collect(),
    }
}

#[tokio::test]
async fn compatible_ack_entries_use_one_broker_batch() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let client = Arc::new(ScriptedClientIo::new(events.clone()));
    client.push_ack(AckResult::default());
    let factory = Arc::new(ScriptedProducerFactory {
        events: events.clone(),
        send_results: Arc::new(Mutex::new(VecDeque::new())),
        start_control: None,
    });

    run_test_worker(client.clone(), factory, |executor, cancellation| async move {
        let results = executor
            .ack_message(batch_ack_request("GroupA", 32), Some(Duration::from_secs(1)))
            .await
            .expect("batch ACK command");
        assert_eq!(results.len(), 32);
        assert!(results.iter().all(|result| result.status.is_ok()));
        assert_eq!(client.ack_calls.load(Ordering::Acquire), 1);
        assert_eq!(
            events
                .lock()
                .expect("event log lock poisoned")
                .iter()
                .filter(|event| **event == "client.batch-ack")
                .count(),
            1
        );
        cancellation.cancel();
    })
    .await;
}

#[tokio::test]
async fn failed_batch_falls_back_once_per_entry() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let client = Arc::new(ScriptedClientIo::new(events.clone()));
    client.push_ack_error("batch unavailable");
    client.push_ack(AckResult::default());
    client.push_ack(AckResult::default());
    let factory = Arc::new(ScriptedProducerFactory {
        events,
        send_results: Arc::new(Mutex::new(VecDeque::new())),
        start_control: None,
    });

    run_test_worker(client.clone(), factory, |executor, cancellation| async move {
        let results = executor
            .ack_message(batch_ack_request("GroupA", 2), Some(Duration::from_secs(1)))
            .await
            .expect("fallback ACK command");
        assert!(results.iter().all(|result| result.status.is_ok()));
        assert_eq!(client.ack_calls.load(Ordering::Acquire), 3);
        cancellation.cancel();
    })
    .await;
}

#[tokio::test]
async fn malformed_receipt_failure_is_mapped_to_only_that_entry() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let client = Arc::new(ScriptedClientIo::new(events.clone()));
    client.push_ack(AckResult::default());
    let factory = Arc::new(ScriptedProducerFactory {
        events,
        send_results: Arc::new(Mutex::new(VecDeque::new())),
        start_control: None,
    });
    let mut request = batch_ack_request("GroupA", 2);
    request.entries[1].receipt_handle = "malformed".to_owned();

    run_test_worker(client.clone(), factory, |executor, cancellation| async move {
        let results = executor
            .ack_message(request, Some(Duration::from_secs(1)))
            .await
            .expect("partially valid ACK command");
        assert_eq!(results.len(), 2);
        assert!(results[0].status.is_ok());
        assert!(!results[1].status.is_ok());
        assert_eq!(results[1].status.code(), v2::Code::InvalidReceiptHandle as i32);
        assert_eq!(client.ack_calls.load(Ordering::Acquire), 1);
        cancellation.cancel();
    })
    .await;
}

async fn wait_until(mut condition: impl FnMut() -> bool) {
    tokio::time::timeout(Duration::from_millis(250), async {
        while !condition() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("deterministic execution condition was not reached");
}

fn shutdown_report_panics(report: &rocketmq_runtime::ShutdownReport) -> usize {
    report.panicked + report.children.iter().map(shutdown_report_panics).sum::<usize>()
}

#[tokio::test]
async fn unrelated_route_progresses_while_pull_is_blocked() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let (client, pull_entered) = ScriptedClientIo::blocking_pull(events.clone());
    client.push_pull(PullResponse::new(
        PullStatus::NoNewMsg,
        7,
        1,
        11,
        None::<Vec<StoredMessage>>,
    ));
    client.push_route(TopicRouteData::default());
    let client = Arc::new(client);
    let factory = Arc::new(ScriptedProducerFactory {
        events,
        send_results: Arc::new(Mutex::new(VecDeque::new())),
        start_control: None,
    });

    run_test_worker(client.clone(), factory, |executor, cancellation| async move {
        let pull = executor.pull_message(
            PullMessageRequest {
                group: ResourceIdentity::new("", "BlockedGroup"),
                target: target(),
                offset: 5,
                batch_size: 16,
                filter_expression: filter_expression(),
                long_polling_timeout: Duration::from_secs(1),
            },
            Some(Duration::from_secs(2)),
        );
        let probe = async {
            let pull_started = pull_entered.await;
            assert!(pull_started.is_ok(), "pull operation was entered");
            let route = executor.query_route(ResourceIdentity::new("", "IndependentTopic"));
            let observe = async {
                let progress = tokio::time::timeout(Duration::from_millis(250), async {
                    while client.route_calls.load(Ordering::Acquire) == 0 {
                        tokio::task::yield_now().await;
                    }
                })
                .await;
                if let Some(block) = &client.pull_block {
                    block.notify_one();
                }
                progress
            };
            let (route_result, progress) = tokio::join!(route, observe);
            assert!(route_result.is_ok(), "unrelated route query");
            progress
        };
        let (pull_result, route_progress) = tokio::join!(pull, probe);
        assert!(pull_result.is_ok(), "blocked pull result");
        cancellation.cancel();
        assert!(
            route_progress.is_ok(),
            "an unrelated route query must not wait behind a blocked pull"
        );
    })
    .await;
}

#[tokio::test]
async fn same_consumer_key_is_fifo_without_serializing_distinct_keys() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let (client, first_pull_entered) = ScriptedClientIo::blocking_pull(events.clone());
    client.push_pull(PullResponse::new(
        PullStatus::NoNewMsg,
        11,
        1,
        21,
        None::<Vec<StoredMessage>>,
    ));
    client.push_pull(PullResponse::new(
        PullStatus::NoNewMsg,
        22,
        1,
        32,
        None::<Vec<StoredMessage>>,
    ));
    let client = Arc::new(client);
    let factory = Arc::new(ScriptedProducerFactory {
        events,
        send_results: Arc::new(Mutex::new(VecDeque::new())),
        start_control: None,
    });

    run_test_worker(client.clone(), factory, |executor, cancellation| async move {
        let first = executor.pull_message(pull_request("GroupA"), Some(Duration::from_secs(2)));
        let probe = async {
            first_pull_entered.await.expect("first pull entered remote I/O");
            let second = executor.pull_message(pull_request("GroupA"), Some(Duration::from_secs(2)));
            let observe = async {
                wait_until(|| executor.lanes.snapshot().queued_and_active == 2).await;
                assert_eq!(
                    client.pull_calls.load(Ordering::Acquire),
                    1,
                    "the second same-key command must remain queued"
                );
                client.pull_block.as_ref().expect("blocking pull control").notify_one();
                wait_until(|| client.pull_calls.load(Ordering::Acquire) == 2).await;
                client.pull_block.as_ref().expect("blocking pull control").notify_one();
            };
            let (second, ()) = tokio::join!(second, observe);
            second
        };
        let (first, second) = tokio::join!(first, probe);
        assert_eq!(first.expect("first pull").next_offset, 11);
        assert_eq!(second.expect("second pull").next_offset, 22);
        cancellation.cancel();
    })
    .await;
}

#[tokio::test]
async fn distinct_consumer_keys_reach_remote_io_concurrently() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let (mut client, first_pull_entered) = ScriptedClientIo::blocking_pull(events.clone());
    let pull_wait_poll_gate = CancellationToken::new();
    client.pull_wait_poll_gate = Some(pull_wait_poll_gate.clone());
    client.push_pull(PullResponse::new(
        PullStatus::NoNewMsg,
        11,
        1,
        21,
        None::<Vec<StoredMessage>>,
    ));
    client.push_pull(PullResponse::new(
        PullStatus::NoNewMsg,
        22,
        1,
        32,
        None::<Vec<StoredMessage>>,
    ));
    let client = Arc::new(client);
    let factory = Arc::new(ScriptedProducerFactory {
        events,
        send_results: Arc::new(Mutex::new(VecDeque::new())),
        start_control: None,
    });

    run_test_worker(client.clone(), factory, |executor, cancellation| async move {
        let first = executor.pull_message(pull_request("GroupA"), Some(Duration::from_secs(2)));
        let probe = async {
            first_pull_entered.await.expect("first pull entered remote I/O");
            let second = executor.pull_message(pull_request("GroupB"), Some(Duration::from_secs(2)));
            let observe = async {
                wait_until(|| client.pull_calls.load(Ordering::Acquire) == 2).await;
                assert_eq!(executor.lanes.snapshot().current_inflight, 2);
                client
                    .pull_block
                    .as_ref()
                    .expect("blocking pull control")
                    .notify_waiters();
                // Broadcast before either mock is allowed to poll its wait.
                pull_wait_poll_gate.cancel();
            };
            let (second, ()) = tokio::join!(second, observe);
            second
        };
        let (first, second) = tokio::join!(first, probe);
        first.expect("first distinct-key pull");
        second.expect("second distinct-key pull");
        assert_eq!(executor.lanes.snapshot().max_inflight, 2);
        cancellation.cancel();
    })
    .await;
}

#[tokio::test]
async fn long_poll_saturation_preserves_short_data_and_control_capacity() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let (client, first_pull_entered) = ScriptedClientIo::blocking_pull(events.clone());
    client.push_pull(PullResponse::new(
        PullStatus::NoNewMsg,
        11,
        1,
        21,
        None::<Vec<StoredMessage>>,
    ));
    client.push_pull(PullResponse::new(
        PullStatus::NoNewMsg,
        22,
        1,
        32,
        None::<Vec<StoredMessage>>,
    ));
    client.push_route(TopicRouteData::default());
    client.push_ack(AckResult::default());
    let client = Arc::new(client);
    let factory = Arc::new(ScriptedProducerFactory {
        events,
        send_results: Arc::new(Mutex::new(VecDeque::new())),
        start_control: None,
    });
    let state = ClusterWorkerState::with_test_runtime(client.clone(), factory);
    let policy = ClusterExecutionPolicy {
        capacity_count: 3,
        capacity_bytes: 16 * 1024,
        max_queue_age: Duration::from_secs(2),
        io_max_inflight: 2,
        control_reserve: 1,
        long_poll_max_inflight: 1,
        lane_idle_timeout: Duration::from_secs(1),
    };

    run_scripted_worker_with_policy(
        ClusterConfig::default(),
        state,
        policy,
        |executor, cancellation| async move {
            let first = executor.pull_message(pull_request("GroupA"), Some(Duration::from_secs(2)));
            let probe = async {
                first_pull_entered.await.expect("first pull entered remote I/O");
                let second = executor.pull_message(pull_request("GroupB"), Some(Duration::from_secs(2)));
                let checks = async {
                    wait_until(|| {
                        let snapshot = executor.lanes.snapshot();
                        snapshot.long_poll_queued_and_active == 2 && snapshot.current_long_poll_inflight == 1
                    })
                    .await;
                    executor
                        .query_route(ResourceIdentity::new("", "DataOverflow"))
                        .await
                        .expect("short-data request must not wait behind long polling");
                    let ack = executor
                        .ack_message(ack_request("GroupA"), Some(Duration::from_secs(1)))
                        .await
                        .expect("control request must not wait behind long polling");
                    assert_eq!(ack.len(), 1);
                    assert!(ack[0].status.is_ok());
                    assert_eq!(client.route_calls.load(Ordering::Acquire), 1);
                    assert_eq!(client.ack_calls.load(Ordering::Acquire), 1);
                    cancellation.cancel();
                };
                let (second, ()) = tokio::join!(second, checks);
                second
            };
            let (first, second) = tokio::join!(first, probe);
            assert!(first.is_err(), "shutdown cancels the active data command");
            assert!(second.is_err(), "shutdown cancels the queued data command");
            wait_until(|| {
                let snapshot = executor.lanes.snapshot();
                snapshot.current_inflight == 0
                    && snapshot.current_long_poll_inflight == 0
                    && snapshot.queued_and_active == 0
                    && snapshot.active_keys == 0
            })
            .await;
            assert_eq!(executor.lanes.snapshot().oldest_queued_age_ms, None);
        },
    )
    .await;
}

#[tokio::test(start_paused = true)]
async fn idle_key_lane_is_reclaimed_without_leaking_budget_or_tasks() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let client = Arc::new(ScriptedClientIo::new(events.clone()));
    client.push_route(TopicRouteData::default());
    client.push_route(TopicRouteData::default());
    let factory = Arc::new(ScriptedProducerFactory {
        events,
        send_results: Arc::new(Mutex::new(VecDeque::new())),
        start_control: None,
    });
    let state = ClusterWorkerState::with_test_runtime(client, factory);
    let policy = ClusterExecutionPolicy {
        capacity_count: 4,
        capacity_bytes: 16 * 1024,
        max_queue_age: Duration::from_secs(1),
        io_max_inflight: 2,
        control_reserve: 1,
        long_poll_max_inflight: 2,
        lane_idle_timeout: Duration::from_millis(10),
    };

    run_scripted_worker_with_policy(
        ClusterConfig::default(),
        state,
        policy,
        |executor, cancellation| async move {
            executor
                .query_route(ResourceIdentity::new("", "TopicA"))
                .await
                .expect("route command");
            assert_eq!(executor.lanes.snapshot().active_keys, 1);
            tokio::time::advance(Duration::from_millis(10)).await;
            wait_until(|| {
                let snapshot = executor.lanes.snapshot();
                snapshot.active_keys == 0
                    && snapshot.active_lane_tasks == 0
                    && snapshot.current_inflight == 0
                    && snapshot.queued_and_active == 0
            })
            .await;
            executor
                .query_route(ResourceIdentity::new("", "TopicA"))
                .await
                .expect("retired exact key is recreated with a new generation");
            assert_eq!(executor.lanes.snapshot().active_keys, 1);
            tokio::time::advance(Duration::from_millis(10)).await;
            wait_until(|| executor.lanes.snapshot().active_lane_tasks == 0).await;
            tokio::time::resume();
            cancellation.cancel();
        },
    )
    .await;
}

#[tokio::test]
async fn active_long_poll_uses_only_the_long_poll_budget() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let (client, pull_entered) = ScriptedClientIo::blocking_pull(events.clone());
    client.push_pull(PullResponse::new(
        PullStatus::NoNewMsg,
        7,
        1,
        11,
        None::<Vec<StoredMessage>>,
    ));
    client.push_route(TopicRouteData::default());
    let client = Arc::new(client);
    let factory = Arc::new(ScriptedProducerFactory {
        events,
        send_results: Arc::new(Mutex::new(VecDeque::new())),
        start_control: None,
    });
    let state = ClusterWorkerState::with_test_runtime(client.clone(), factory);
    let policy = ClusterExecutionPolicy {
        capacity_count: 2,
        capacity_bytes: 4 * 1024,
        max_queue_age: Duration::from_secs(1),
        io_max_inflight: 2,
        control_reserve: 1,
        long_poll_max_inflight: 1,
        lane_idle_timeout: Duration::from_secs(1),
    };

    run_scripted_worker_with_policy(
        ClusterConfig::default(),
        state,
        policy,
        |executor, cancellation| async move {
            let pull = executor.pull_message(
                PullMessageRequest {
                    group: ResourceIdentity::new("", "BlockedGroup"),
                    target: target(),
                    offset: 5,
                    batch_size: 16,
                    filter_expression: filter_expression(),
                    long_polling_timeout: Duration::from_secs(1),
                },
                Some(Duration::from_secs(2)),
            );
            let probe = async {
                let pull_started = pull_entered.await;
                assert!(pull_started.is_ok(), "pull operation was entered");
                let snapshot = executor.lanes.snapshot();
                assert_eq!(snapshot.long_poll_queued_and_active, 1);
                assert_eq!(snapshot.current_long_poll_inflight, 1);
                assert_eq!(executor.lanes.root_budget.snapshot().current_count, 0);
                executor
                    .query_route(ResourceIdentity::new("", "IndependentTopic"))
                    .await
                    .expect("short-data admission remains available during long polling");
                if let Some(block) = &client.pull_block {
                    block.notify_one();
                }
            };
            let (pull_result, ()) = tokio::join!(pull, probe);
            assert!(pull_result.is_ok(), "blocked pull result");
            cancellation.cancel();
            wait_until(|| {
                let snapshot = executor.lanes.snapshot();
                snapshot.current_long_poll_inflight == 0 && snapshot.long_poll_queued_and_active == 0
            })
            .await;
        },
    )
    .await;
}

#[tokio::test]
async fn request_timeout_cancels_remote_io_and_releases_all_permits() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let (client, pull_entered) = ScriptedClientIo::blocking_pull(events.clone());
    client.push_pull(PullResponse::new(
        PullStatus::NoNewMsg,
        7,
        1,
        11,
        None::<Vec<StoredMessage>>,
    ));
    let client = Arc::new(client);
    let factory = Arc::new(ScriptedProducerFactory {
        events,
        send_results: Arc::new(Mutex::new(VecDeque::new())),
        start_control: None,
    });

    run_test_worker(client, factory, |executor, cancellation| async move {
        let request = executor.pull_message(pull_request("TimedOutGroup"), Some(Duration::from_millis(10)));
        let observe = async {
            pull_entered.await.expect("pull entered remote I/O");
        };
        let (result, ()) = tokio::join!(request, observe);
        assert_eq!(
            result
                .expect_err("deadline must reject the queued command")
                .descriptor(),
            &rocketmq_error::CORE_OPERATION_TIMED_OUT
        );
        wait_until(|| {
            let snapshot = executor.lanes.snapshot();
            snapshot.current_inflight == 0
                && snapshot.queued_and_active == 0
                && snapshot.cancelled == 1
                && snapshot.timed_out == 1
        })
        .await;
        cancellation.cancel();
        wait_until(|| executor.lanes.snapshot().active_lane_tasks == 0).await;
    })
    .await;
}

#[tokio::test]
async fn panicked_lane_is_reclaimed_and_closes_without_leaks() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let client = Arc::new(ScriptedClientIo::new(events.clone()));
    client.panic_route_times(1);
    let factory = Arc::new(ScriptedProducerFactory {
        events,
        send_results: Arc::new(Mutex::new(VecDeque::new())),
        start_control: None,
    });
    let state = ClusterWorkerState::with_test_runtime(client, factory);
    let service = test_service_context("proxy-cluster-panicked-lane");
    let executor_result = ClusterTaskExecutor::new_with_test_state(
        ClusterConfig::default(),
        state,
        &service,
        ClusterExecutionPolicy::default(),
    );
    assert!(executor_result.is_ok(), "scripted cluster execution starts");
    let Some((executor, cancellation)) = executor_result.ok() else {
        std::process::abort();
    };

    let first = executor
        .query_route(ResourceIdentity::new("", "RecoveredTopic"))
        .await
        .expect_err("first keyed lane panics");
    // The unwinding lane drops the in-flight reply, so the caller observes the canonical
    // transport carrier, which keeps the dropped-reply error as its typed source.
    assert_eq!(
        first.descriptor(),
        &rocketmq_error::PROXY_TRANSPORT_UNAVAILABLE,
        "unexpected panicked lane error: {first:?}"
    );
    wait_until(|| {
        let snapshot = executor.lanes.snapshot();
        snapshot.active_keys == 0
            && snapshot.active_lane_tasks == 0
            && snapshot.current_inflight == 0
            && snapshot.queued_and_active == 0
    })
    .await;

    let closed = executor
        .query_route(ResourceIdentity::new("", "RecoveredTopic"))
        .await
        .expect_err("a lane panic cancels the owning execution task group");
    assert!(
        matches!(closed, ProxyError::Transport { .. }),
        "unexpected post-panic lane error: {closed:?}"
    );
    cancellation.cancel();
    let report = service.task_group().shutdown(Duration::from_secs(1)).await;
    assert_eq!(report.leaked, 0, "{}", report.to_json());
    assert_eq!(shutdown_report_panics(&report), 1, "{}", report.to_json());
}

#[tokio::test]
async fn worker_maps_route_pull_pop_and_ack_with_retry() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let client = Arc::new(ScriptedClientIo::new(events.clone()));
    client.push_route(TopicRouteData::default());
    client.push_pull(PullResponse::new(
        PullStatus::NoNewMsg,
        7,
        1,
        11,
        None::<Vec<StoredMessage>>,
    ));
    client.push_pop(PopResult {
        pop_status: PopStatus::NoNewMsg,
        pop_time: 10,
        invisible_time: 30_000,
        ..Default::default()
    });
    client.push_ack(AckResult::default());
    client.fail_broker_lookup_times(1);
    let factory = Arc::new(ScriptedProducerFactory {
        events: events.clone(),
        send_results: Arc::new(Mutex::new(VecDeque::new())),
        start_control: None,
    });
    run_test_worker(client.clone(), factory, |executor, cancellation| async move {
        executor
            .query_route(ResourceIdentity::new("", "TopicA"))
            .await
            .expect("first route query");
        executor
            .query_route(ResourceIdentity::new("", "TopicA"))
            .await
            .expect("cached route query");

        let pull = executor
            .pull_message(
                PullMessageRequest {
                    group: ResourceIdentity::new("", "GroupA"),
                    target: target(),
                    offset: 5,
                    batch_size: 16,
                    filter_expression: filter_expression(),
                    long_polling_timeout: Duration::from_millis(50),
                },
                None,
            )
            .await
            .expect("pull command");
        assert!(!pull.status.is_ok());
        assert_eq!((pull.next_offset, pull.min_offset, pull.max_offset), (7, 1, 11));
        assert!(pull.messages.is_empty());

        let receive = executor
            .receive_message(
                ReceiveMessageRequest {
                    group: ResourceIdentity::new("", "GroupA"),
                    target: ReceiveTarget {
                        topic: ResourceIdentity::new("", "TopicA"),
                        queue_id: 0,
                        broker_name: Some("broker-a".to_owned()),
                        broker_addr: Some("127.0.0.1:10911".to_owned()),
                        fifo: false,
                    },
                    filter_expression: filter_expression(),
                    batch_size: 16,
                    invisible_duration: Duration::from_secs(30),
                    auto_renew: false,
                    long_polling_timeout: Duration::from_millis(50),
                    attempt_id: None,
                },
                None,
            )
            .await
            .expect("receive command");
        assert!(!receive.status.is_ok());
        assert!(receive.messages.is_empty());

        let receipt_handle = ExtraInfoUtil::build_extra_info_with_offset(0, 1, 30_000, 0, "TopicA", "broker-a", 0, 7);
        let ack = executor
            .ack_message(
                AckMessageRequest {
                    group: ResourceIdentity::new("", "GroupA"),
                    topic: ResourceIdentity::new("", "TopicA"),
                    entries: vec![AckMessageEntry {
                        message_id: "message-id".to_owned(),
                        receipt_handle,
                        lite_topic: None,
                    }],
                },
                None,
            )
            .await
            .expect("ack command");
        assert_eq!(ack.len(), 1);
        assert!(ack[0].status.is_ok());
        cancellation.cancel();
    })
    .await;

    assert_eq!(client.route_calls.load(Ordering::Acquire), 1);
    assert_eq!(client.refresh_calls.load(Ordering::Acquire), 1);
    assert_eq!(client.ack_calls.load(Ordering::Acquire), 1);
    let pop_requests = client.pop_requests.lock().unwrap();
    assert_eq!(pop_requests.len(), 1);
    assert_eq!(pop_requests[0].init_mode, ConsumeInitMode::MAX);
    assert_eq!(
        events.lock().expect("event log lock poisoned").last(),
        Some(&"client.shutdown")
    );
}

#[tokio::test]
async fn worker_preserves_owned_messages_for_found_pull_and_pop_results() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let client = Arc::new(ScriptedClientIo::new(events.clone()));
    client.push_pull(PullResponse::new(
        PullStatus::Found,
        8,
        1,
        12,
        vec![found_message(1, b"pull-body")],
    ));
    client.push_pop(PopResult {
        msg_found_list: Some(vec![found_message(2, b"pop-body")]),
        pop_status: PopStatus::Found,
        pop_time: 10,
        invisible_time: 30_000,
        rest_num: 0,
        undecodable: None,
    });
    let factory = Arc::new(ScriptedProducerFactory {
        events,
        send_results: Arc::new(Mutex::new(VecDeque::new())),
        start_control: None,
    });

    run_test_worker(client, factory, |executor, cancellation| async move {
        let pull = executor
            .pull_message(
                PullMessageRequest {
                    group: ResourceIdentity::new("", "GroupA"),
                    target: target(),
                    offset: 5,
                    batch_size: 16,
                    filter_expression: filter_expression(),
                    long_polling_timeout: Duration::from_millis(50),
                },
                None,
            )
            .await
            .expect("found pull command");
        assert!(pull.status.is_ok());
        assert_eq!(pull.messages.len(), 1);
        assert_eq!(pull.messages[0].topic(), "TopicA");
        assert_eq!(pull.messages[0].body(), Some(b"pull-body".as_slice()));
        assert_eq!(pull.messages[0].msg_id, "7F00000100002A9F0000000000000001");

        let receive = executor
            .receive_message(
                ReceiveMessageRequest {
                    group: ResourceIdentity::new("", "GroupA"),
                    target: ReceiveTarget {
                        topic: ResourceIdentity::new("", "TopicA"),
                        queue_id: 0,
                        broker_name: Some("broker-a".to_owned()),
                        broker_addr: Some("127.0.0.1:10911".to_owned()),
                        fifo: false,
                    },
                    filter_expression: filter_expression(),
                    batch_size: 16,
                    invisible_duration: Duration::from_secs(30),
                    auto_renew: false,
                    long_polling_timeout: Duration::from_millis(50),
                    attempt_id: None,
                },
                None,
            )
            .await
            .expect("found pop command");
        assert!(receive.status.is_ok());
        assert_eq!(receive.messages.len(), 1);
        assert_eq!(receive.messages[0].message.topic(), "TopicA");
        assert_eq!(receive.messages[0].message.body(), Some(b"pop-body".as_slice()));
        assert_eq!(receive.messages[0].message.msg_id, "7F00000100002A9F0000000000000002");
        cancellation.cancel();
    })
    .await;
}

#[tokio::test]
async fn worker_passes_the_outbound_signer_hook_to_the_client_transport_factory() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let client = Arc::new(ScriptedClientIo::new(events.clone()));
    client.push_route(TopicRouteData::default());
    let observed = Arc::new(Mutex::new(None));
    let client_factory = Arc::new(CapturingClientFactory {
        client,
        observed: observed.clone(),
    });
    let producer_factory = Arc::new(ScriptedProducerFactory {
        events,
        send_results: Arc::new(Mutex::new(VecDeque::new())),
        start_control: None,
    });
    let domain_id = 71_010;
    let state = ClusterWorkerState::with_test_factories(
        test_client_runtime(),
        domain_id,
        Some(rpc_hook_from_outbound_signer(Arc::new(EmptySigner))),
        client_factory,
        producer_factory,
    );
    let topic = ResourceIdentity::new("", "TopicA");
    let expected_domain_id = domain_id;

    run_scripted_worker(ClusterConfig::default(), state, |executor, cancellation| async move {
        let route_result = executor.query_route(topic).await;
        assert!(route_result.is_ok(), "signed Client route command");
        cancellation.cancel();
    })
    .await;

    let observed = observed.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    assert_eq!(*observed, Some((expected_domain_id, true)));
}

#[tokio::test]
async fn worker_shutdown_is_bounded_by_one_shared_deadline() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let client = Arc::new(ScriptedClientIo::blocking_shutdown(events.clone()));
    client.push_route(TopicRouteData::default());
    let factory = Arc::new(ScriptedProducerFactory {
        events: events.clone(),
        send_results: Arc::new(Mutex::new(VecDeque::new())),
        start_control: None,
    });
    let config = ClusterConfig {
        shutdown_timeout_ms: 1,
        ..Default::default()
    };

    tokio::time::timeout(
        Duration::from_millis(250),
        run_test_worker_with_config(config, client, factory, |executor, cancellation| async move {
            executor
                .query_route(ResourceIdentity::new("", "TopicA"))
                .await
                .expect("route command before shutdown");
            cancellation.cancel();
        }),
    )
    .await
    .expect("worker shutdown must honor its configured deadline");

    assert_eq!(
        events.lock().expect("event log lock poisoned").as_slice(),
        ["client.start", "client.route", "client.shutdown"]
    );
}

#[tokio::test]
async fn worker_maps_send_results_and_orders_shutdown() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let client = Arc::new(ScriptedClientIo::new(events.clone()));
    let send_results = Arc::new(Mutex::new(VecDeque::from([
        Ok(Some(SendResult::default())),
        Err(canonical::argument("scripted send failure".to_owned())),
    ])));
    let factory = Arc::new(ScriptedProducerFactory {
        events: events.clone(),
        send_results,
        start_control: None,
    });
    run_test_worker(client, factory, |executor, cancellation| async move {
        let entries = executor
            .send_message(
                SendMessageRequest {
                    messages: vec![
                        SendMessageEntry {
                            topic: ResourceIdentity::new("", "TopicA"),
                            client_message_id: "client-message-1".to_owned(),
                            message: ProxyMessage::new("TopicA", b"first".to_vec()),
                            queue_id: None,
                            broker_name: None,
                        },
                        // A second topic keeps this entry out of the compatible-batch fast
                        // path, so each entry reports the send result scripted for it.
                        SendMessageEntry {
                            topic: ResourceIdentity::new("", "TopicB"),
                            client_message_id: "client-message-2".to_owned(),
                            message: ProxyMessage::new("TopicB", b"second".to_vec()),
                            queue_id: None,
                            broker_name: None,
                        },
                    ],
                    timeout: None,
                    validate_message_type: true,
                },
                Some("client-a".to_owned()),
                "request-a".to_owned(),
            )
            .await
            .expect("send command");
        assert_eq!(entries.len(), 2);
        assert!(entries[0].status.is_ok());
        assert!(entries[0].send_result.is_some());
        assert!(!entries[1].status.is_ok());
        assert!(entries[1].send_result.is_none());
        cancellation.cancel();
    })
    .await;

    let events = events.lock().expect("event log lock poisoned");
    let producer_shutdown = events
        .iter()
        .position(|event| *event == "producer.shutdown")
        .expect("producer shutdown event");
    let client_shutdown = events
        .iter()
        .position(|event| *event == "client.shutdown")
        .expect("Client shutdown event");
    assert!(producer_shutdown < client_shutdown, "events: {events:?}");
}

#[tokio::test]
async fn cancellation_during_client_start_still_shuts_down_owned_client() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let (client, start_entered) = ScriptedClientIo::blocking_start(events.clone());
    let client = Arc::new(client);
    let factory = Arc::new(ScriptedProducerFactory {
        events: events.clone(),
        send_results: Arc::new(Mutex::new(VecDeque::new())),
        start_control: None,
    });
    let error = run_test_worker(client, factory, |executor, cancellation| async move {
        let command = executor.query_route(ResourceIdentity::new("", "TopicA"));
        tokio::pin!(command);
        tokio::select! {
            result = &mut command => panic!("blocked Client startup completed unexpectedly: {result:?}"),
            entered = start_entered => entered.expect("Client start was entered"),
        }
        cancellation.cancel();
        // Keep the caller unpolled until the lane exits so the closed reply is observed before
        // the executor's shutdown notification, independently of scheduler timing.
        assert!(
            executor
                .lanes
                .wait_for_lane_tasks(rocketmq_runtime::ShutdownDeadline::after(Duration::from_secs(1)))
                .await,
            "cancelled startup must retire its owned lane"
        );
        command.await.expect_err("cancelled startup must not produce a route")
    })
    .await;
    assert_eq!(
        events.lock().expect("event log lock poisoned").as_slice(),
        ["client.start", "client.shutdown"]
    );
    assert_eq!(
        error.descriptor(),
        &rocketmq_error::PROXY_TRANSPORT_UNAVAILABLE,
        "unexpected startup cancellation error: {error:?}"
    );
}

#[tokio::test]
async fn cancellation_during_active_pull_cancels_the_command_and_shuts_down_client() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let (client, pull_entered) = ScriptedClientIo::blocking_pull(events.clone());
    let client = Arc::new(client);
    let factory = Arc::new(ScriptedProducerFactory {
        events: events.clone(),
        send_results: Arc::new(Mutex::new(VecDeque::new())),
        start_control: None,
    });

    let error = run_test_worker(client, factory, |executor, cancellation| async move {
        let command = executor.pull_message(
            PullMessageRequest {
                group: ResourceIdentity::new("", "GroupA"),
                target: target(),
                offset: 5,
                batch_size: 16,
                filter_expression: filter_expression(),
                long_polling_timeout: Duration::from_millis(50),
            },
            None,
        );
        let cancel = async move {
            pull_entered.await.expect("pull operation was entered");
            cancellation.cancel();
        };
        let (result, ()) = tokio::join!(command, cancel);
        result.expect_err("cancelled pull must not produce a response")
    })
    .await;

    assert_eq!(
        error.descriptor(),
        &rocketmq_error::PROXY_TRANSPORT_UNAVAILABLE,
        "unexpected pull cancellation error: {error:?}"
    );
    assert_eq!(
        events.lock().expect("event log lock poisoned").as_slice(),
        ["client.start", "client.pull", "client.shutdown"]
    );
}

#[tokio::test]
async fn cancellation_during_producer_start_still_shuts_down_producer_before_client() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let client = Arc::new(ScriptedClientIo::new(events.clone()));
    let (sender, start_entered) = oneshot::channel();
    let start_control = Arc::new(ProducerStartControl {
        entered: Mutex::new(Some(sender)),
        block: Notify::new(),
    });
    let factory = Arc::new(ScriptedProducerFactory {
        events: events.clone(),
        send_results: Arc::new(Mutex::new(VecDeque::new())),
        start_control: Some(start_control),
    });
    let error = run_test_worker(client, factory, |executor, cancellation| async move {
        let command = executor.send_message(
            SendMessageRequest {
                messages: vec![SendMessageEntry {
                    topic: ResourceIdentity::new("", "TopicA"),
                    client_message_id: "client-message".to_owned(),
                    message: ProxyMessage::new("TopicA", b"body".to_vec()),
                    queue_id: None,
                    broker_name: None,
                }],
                timeout: None,
                validate_message_type: true,
            },
            None,
            "request".to_owned(),
        );
        let cancel = async move {
            start_entered.await.expect("producer start was entered");
            cancellation.cancel();
        };
        let (result, ()) = tokio::join!(command, cancel);
        result.expect_err("cancelled producer startup must not send")
    });
    let error = error.await;
    assert_eq!(
        error.descriptor(),
        &rocketmq_error::PROXY_TRANSPORT_UNAVAILABLE,
        "producer startup cancellation must surface as transport shutdown: {error:?}"
    );
    let events = events.lock().expect("event log lock poisoned");
    assert_eq!(
        events.as_slice(),
        [
            "client.start",
            "producer.create",
            "producer.start",
            "producer.shutdown",
            "client.shutdown",
        ]
    );
}

/// Publishes queues 0..=3 on broker-a and 0..=1 on broker-b, so queue ids 0 and 1 exist on both
/// Brokers and a queue-id-only lookup would pick broker-a.
struct QueueRecordingProducer {
    queues: Vec<MessageQueue>,
    sent: Vec<MessageQueue>,
}

impl QueueRecordingProducer {
    fn two_brokers() -> Self {
        let queues = [("broker-a", 4), ("broker-b", 2)]
            .into_iter()
            .flat_map(|(broker, count)| {
                (0..count).map(move |queue_id| MessageQueue::from_parts("TopicA", broker, queue_id))
            })
            .collect();
        Self {
            queues,
            sent: Vec::new(),
        }
    }
}

#[async_trait]
impl ClusterProducerIo for QueueRecordingProducer {
    fn set_topics(&mut self, _topics: Vec<CheetahString>) {}

    fn topics(&self) -> Vec<CheetahString> {
        Vec::new()
    }

    fn set_send_timeout(&mut self, _timeout_millis: u32) {}

    fn producer_group(&self) -> CheetahString {
        CheetahString::from_static_str("proxy-producer")
    }

    async fn start(&mut self) -> Result<(), CanonicalError> {
        Ok(())
    }

    async fn shutdown(&mut self) {}

    async fn recall_message(
        &mut self,
        _topic: CheetahString,
        _recall_handle: CheetahString,
    ) -> Result<String, CanonicalError> {
        Err(unexpected_client_call("producer.recall_message"))
    }

    async fn fetch_publish_message_queues(&mut self, _topic: &str) -> Result<Vec<MessageQueue>, CanonicalError> {
        Ok(self.queues.clone())
    }

    async fn send(&mut self, _message: Message, _timeout_millis: u64) -> Result<Option<SendResult>, CanonicalError> {
        Err(unexpected_client_call("producer.send"))
    }

    async fn send_to_queue(
        &mut self,
        _message: Message,
        queue: MessageQueue,
        _timeout_millis: u64,
    ) -> Result<Option<SendResult>, CanonicalError> {
        self.sent.push(queue);
        Ok(Some(SendResult::default()))
    }

    async fn send_batch(
        &mut self,
        _messages: Vec<Message>,
        _timeout_millis: u64,
    ) -> Result<SendResult, CanonicalError> {
        Err(unexpected_client_call("producer.send_batch"))
    }

    async fn send_batch_to_queue(
        &mut self,
        _messages: Vec<Message>,
        queue: MessageQueue,
        _timeout_millis: u64,
    ) -> Result<SendResult, CanonicalError> {
        self.sent.push(queue);
        Ok(SendResult::default())
    }
}

fn routed_entry(id: &str, broker_name: Option<&str>, queue_id: i32) -> SendMessageEntry {
    SendMessageEntry {
        topic: ResourceIdentity::new("", "TopicA"),
        client_message_id: id.to_owned(),
        message: ProxyMessage::new("TopicA", id.as_bytes().to_vec()),
        queue_id: Some(queue_id),
        broker_name: broker_name.map(str::to_owned),
    }
}

#[tokio::test]
async fn send_writes_to_the_queue_on_the_broker_the_client_picked() {
    let mut producer = QueueRecordingProducer::two_brokers();

    let single = send_message_entry(&mut producer, routed_entry("single", Some("broker-b"), 1), 1_000).await;
    assert!(single.status.is_ok(), "single send failed: {:?}", single.status);

    let batch = vec![
        routed_entry("batch-1", Some("broker-b"), 1),
        routed_entry("batch-2", Some("broker-b"), 1),
    ];
    assert!(compatible_batch_entries(&batch));
    let results = send_compatible_batch(&mut producer, batch, 1_000).await;
    assert!(results.iter().all(|entry| entry.status.is_ok()), "batch failed");

    // Without a Broker name, as from gRPC, the first queue with the id still wins.
    let unnamed = send_message_entry(&mut producer, routed_entry("unnamed", None, 1), 1_000).await;
    assert!(unnamed.status.is_ok(), "unnamed send failed: {:?}", unnamed.status);

    assert_eq!(
        producer.sent,
        [
            MessageQueue::from_parts("TopicA", "broker-b", 1),
            MessageQueue::from_parts("TopicA", "broker-b", 1),
            MessageQueue::from_parts("TopicA", "broker-a", 1),
        ]
    );
    assert!(
        !compatible_batch_entries(&[
            routed_entry("a", Some("broker-a"), 1),
            routed_entry("b", Some("broker-b"), 1),
        ]),
        "entries for different Brokers must not share one batch queue"
    );
}

#[tokio::test]
async fn send_rejects_queues_the_chosen_broker_does_not_publish() {
    let mut producer = QueueRecordingProducer::two_brokers();

    let unknown = resolve_target_queue(&mut producer, &routed_entry("unknown", Some("broker-c"), 0))
        .await
        .expect_err("unknown Broker must not fall back to another Broker's queue");
    assert_eq!(unknown.descriptor(), &rocketmq_error::BROKER_LOOKUP_NOT_FOUND);

    // broker-a publishes queue 3, but broker-b does not.
    let out_of_range = resolve_target_queue(&mut producer, &routed_entry("range", Some("broker-b"), 3))
        .await
        .expect_err("queue outside the chosen Broker must be rejected");
    assert_eq!(out_of_range.descriptor(), &rocketmq_error::BROKER_QUEUE_ID_OUT_OF_RANGE);
    assert!(producer.sent.is_empty());
}
