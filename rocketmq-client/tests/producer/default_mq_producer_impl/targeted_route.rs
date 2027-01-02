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

use super::*;
use rocketmq_protocol::code::response_code::ResponseCode;
use rocketmq_protocol::protocol::header::message_operation_header::send_message_response_header::SendMessageResponseHeader;
use rocketmq_runtime::RuntimeContext;
use rocketmq_runtime::ShutdownDeadline;
use rocketmq_transport::api::AdmissionController;
use rocketmq_transport::api::AdmissionLimits;
use rocketmq_transport::test_support::SessionTransportServer;
use rocketmq_transport::test_support::SessionTransportServerConfig;

struct TargetedRouteFixture {
    processor: Arc<ProducerRoutePreparationProcessor>,
    producer: Arc<DefaultMQProducerImpl>,
    instance: Arc<MQClientInstance>,
    runtime: Arc<ClientRuntime>,
    server: Arc<SessionTransportServer>,
    server_runtime: RuntimeContext,
}

impl TargetedRouteFixture {
    async fn start() -> Self {
        Self::start_with_hook(None, false).await
    }

    async fn start_with_hook(hook: Option<Arc<dyn SendMessageHook>>, vip_channel_enabled: bool) -> Self {
        let server_runtime = RuntimeContext::from_current("targeted-producer-route-test");
        let processor = Arc::new(ProducerRoutePreparationProcessor::default());
        let server = SessionTransportServer::bind(
            server_runtime.service_context("route-server"),
            SessionTransportServerConfig::loopback(),
            processor.clone(),
            Arc::new(AdmissionController::new(AdmissionLimits::default())),
        )
        .await
        .expect("bind route server");
        let address = CheetahString::from_string(server.local_addr().to_string());
        processor
            .responses
            .lock()
            .unwrap()
            .push_back(producer_route_response("broker-a", 8, &address));
        server.start().expect("start route server");

        let runtime = test_runtime();
        let config = ClientConfig {
            vip_channel_enabled,
            ..ClientConfig::default()
        };
        let instance = MQClientInstance::new_arc(
            config.clone(),
            0,
            "targeted-route-client",
            None,
            runtime.component("instance"),
            runtime.telemetry_handle().clone(),
            runtime.pool().request_future_holder(),
        );
        let api = instance.get_mq_client_api_impl().unwrap();
        api.update_name_server_address_list_sync(address.as_str());
        api.start().await.unwrap();
        let configured = DefaultMQProducer::builder(runtime.clone())
            .producer_group("targeted-route-group")
            .build();
        let producer = Arc::new(DefaultMQProducerImpl::new(
            runtime.clone(),
            config,
            configured.producer_config_snapshot().as_ref().clone(),
            None,
        ));
        producer
            .initialize_self_reference(&producer)
            .expect("fixture producer self reference should initialize");
        if let Some(hook) = hook {
            producer.register_send_message_hook(hook);
            producer.freeze_hook_lists();
        }
        producer.store_state(ProducerState::Running, Ordering::SeqCst);
        producer.set_service_state(ServiceState::Running);
        producer.bind_client_instance(&instance).unwrap();
        Self {
            processor,
            producer,
            instance,
            runtime,
            server,
            server_runtime,
        }
    }

    fn namespaced_producer(&self, group: &str) -> DefaultMQProducer {
        let mut config = self.producer.client_config_snapshot();
        config.set_namespace("tenant".into());
        let producer = DefaultMQProducer::builder(self.runtime.clone())
            .client_config(config)
            .producer_group(group)
            .build();
        let inner = producer.default_mq_producer_impl().unwrap();
        inner.store_state(ProducerState::Running, Ordering::SeqCst);
        inner.bind_client_instance(&self.instance).unwrap();
        producer
    }

    fn accept_send(&self, queue_id: i32) {
        let mut response = RemotingCommand::create_success_response_command_with_header(
            SendMessageResponseHeader::new("targeted-message-id".into(), queue_id, 1, None, None, None),
        );
        response.try_make_custom_header_to_net().unwrap();
        self.processor.primary_responses.lock().unwrap().push_back(response);
    }

    async fn send(&self, broker: &str, timeout: u64) -> crate::ClientResult<Option<SendResult>> {
        self.producer
            .sync_send_with_message_queue_timeout(
                Message::builder()
                    .topic("targeted-topic")
                    .body_slice(b"route fixture")
                    .build_unchecked()
                    .into(),
                MessageQueue::from_parts("targeted-topic", broker, 2),
                timeout,
            )
            .await
    }

    async fn shutdown(self) {
        self.instance.shutdown().await;
        self.runtime.shutdown().await.assert_no_task_leak().unwrap();
        self.server
            .shutdown_until(ShutdownDeadline::after(Duration::from_secs(5)))
            .await
            .assert_no_task_leak()
            .unwrap();
        self.server_runtime
            .shutdown_tasks(Duration::from_secs(5))
            .await
            .assert_no_task_leak()
            .unwrap();
    }
}

#[tokio::test]
async fn explicit_batch_rejects_a_reply_member_but_single_reply_still_uses_the_reply_command() {
    use rocketmq_protocol::code::request_code::RequestCode;

    let fixture = TargetedRouteFixture::start().await;
    let producer = fixture.namespaced_producer("reply-batch");
    let mut request = Message::default();
    request
        .put_property(MessageConst::PROPERTY_CLUSTER, "ClusterA")
        .unwrap();
    let reply = crate::MessageUtil::create_reply_message(&request, b"answer").unwrap();
    let queue = MessageQueue::from_parts(reply.topic().clone(), "broker-a", 2);
    let ordinary = Message::builder()
        .topic(reply.topic().clone())
        .body_slice(b"ordinary")
        .build_unchecked();
    fixture.accept_send(2);
    let error = producer
        .send_batch_to_queue(vec![ordinary, reply.clone()], queue.clone())
        .await
        .unwrap_err();
    assert_eq!(
        client_exception(&error).response_code(),
        ResponseCode::MessageIllegal.to_i32()
    );
    producer.send_to_queue(reply, queue).await.unwrap().unwrap();
    let processor = fixture.processor.clone();
    fixture.shutdown().await;
    let requests = processor.send_requests.lock().unwrap();
    assert_eq!(requests.len(), 1);
    assert!(matches!(
        RequestCode::from(requests[0].code()),
        RequestCode::SendReplyMessage | RequestCode::SendReplyMessageV2
    ));
}

#[tokio::test]
async fn default_timeout_selectors_send_batches_to_the_selected_queue() {
    use rocketmq_protocol::code::request_code::RequestCode;
    use rocketmq_protocol::protocol::header::message_operation_header::send_message_request_header::parse_request_header;

    let fixture = TargetedRouteFixture::start().await;
    let producer = fixture.namespaced_producer("batch-selector");
    let inner = producer.default_mq_producer_impl().unwrap();
    assert!(
        fixture
            .instance
            .register_producer(producer.producer_group().as_str(), inner.registry_owner().unwrap())
            .await
    );

    let message = || Message::builder().topic("Orders").body_slice(b"item").build_unchecked();
    let batch = || MessageBatch::try_from(vec![message(), message()]).unwrap();

    let mut invalid = batch();
    invalid.messages[1].set_body(None);
    let error = producer
        .send_with_selector(invalid, |_, _, _| panic!("invalid batch reached the selector"), ())
        .await
        .unwrap_err();
    assert_eq!(
        client_exception(&error).response_code(),
        ResponseCode::MessageIllegal.to_i32()
    );

    let select = |queues: &[MessageQueue], msg: &Message, _: &()| {
        assert_eq!(msg.topic().as_str(), "Orders");
        queues.iter().find(|queue| queue.queue_id() == 2).cloned()
    };
    fixture.accept_send(2);
    producer.send_with_selector(batch(), select, ()).await.unwrap().unwrap();

    fixture.accept_send(2);
    let (tx, mut rx) = tokio::sync::mpsc::channel(1);
    let callback: ArcSendCallback = Arc::new(move |result: Option<&SendResult>, _: Option<&ClientError>| {
        tx.try_send(result.is_some()).unwrap();
    });
    producer
        .send_with_selector_callback(batch(), select, (), Some(callback))
        .await
        .unwrap();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), rx.recv()).await.unwrap(),
        Some(true)
    );
    let processor = fixture.processor.clone();
    fixture.shutdown().await;
    let requests = processor.send_requests.lock().unwrap();
    assert_eq!(requests.len(), 2);
    for request in requests.iter() {
        let code = RequestCode::from(request.code());
        assert_eq!(code, RequestCode::SendBatchMessage);
        let header = parse_request_header(request, code).unwrap();
        assert_eq!(header.queue_id, 2);
        assert_eq!(header.topic.as_str(), "tenant%Orders");
    }
}

#[tokio::test]
async fn send_results_use_the_producer_namespace_even_on_a_shared_client() {
    let fixture = TargetedRouteFixture::start().await;
    let mut runtime = fixture.producer.runtime_snapshot().as_ref().clone();
    runtime.client_config.set_namespace("tenant".into());
    let topic = runtime.client_config.with_namespace("Orders");
    let queue = MessageQueue::from_parts(topic.clone(), "broker-a", 2);
    let mut receipts = Vec::new();

    for mode in [CommunicationMode::Sync, CommunicationMode::Async] {
        fixture.accept_send(2);
        let mut msg = Outgoing::Single(
            Message::builder()
                .topic(topic.clone())
                .body_slice(b"order")
                .build_unchecked(),
        );
        let (tx, mut rx) = tokio::sync::mpsc::channel(1);
        let callback: ArcSendCallback = Arc::new(move |result: Option<&SendResult>, _: Option<&ClientError>| {
            tx.try_send(result.cloned()).unwrap();
        });
        let result = fixture
            .producer
            .send_kernel_impl_with_runtime(
                &mut msg,
                &queue,
                mode,
                (mode == CommunicationMode::Async).then_some(callback),
                None,
                RequestDeadline::from_timeout_millis(2_000),
                &runtime,
            )
            .await
            .unwrap();
        let receipt = match result {
            Some(result) => result,
            None => tokio::time::timeout(Duration::from_secs(2), rx.recv())
                .await
                .unwrap()
                .unwrap()
                .unwrap(),
        };
        receipts.push(receipt.message_queue.unwrap());
    }
    let processor = fixture.processor.clone();
    fixture.shutdown().await;
    assert_eq!(
        *processor.topics.lock().unwrap(),
        [CheetahString::from("tenant%Orders")]
    );
    assert_eq!(receipts, vec![MessageQueue::from_parts("Orders", "broker-a", 2); 2]);
}

#[tokio::test]
async fn query_message_distinguishes_broker_failures_from_a_miss() {
    use rocketmq_protocol::code::request_code::RequestCode;
    use rocketmq_protocol::protocol::route::route_data_view::BrokerData;
    use rocketmq_protocol::protocol::route::topic_route_data::TopicRouteData;
    use rocketmq_protocol::protocol::RemotingSerializable;
    use ResponseCode::{QueryNotFound, SystemBusy, SystemError};

    let fixture = TargetedRouteFixture::start().await;
    let mut producer = fixture.namespaced_producer("query-group");
    let processor = &fixture.processor;
    // Both brokers use the same loopback server, which replies in query order.
    let addrs = HashMap::from([(mix_all::MASTER_ID, fixture.server.local_addr().to_string().into())]);
    let route = TopicRouteData {
        broker_datas: ["broker-a", "broker-b"]
            .map(|name| BrokerData::new("cluster-a".into(), name.into(), addrs.clone(), None))
            .into(),
        ..Default::default()
    };
    let cases = [
        ([SystemError, SystemBusy], Some(SystemError)),
        ([SystemBusy, SystemError], Some(SystemBusy)),
        ([SystemError, QueryNotFound], None),
        ([QueryNotFound, SystemError], None),
    ];
    let response = RemotingCommand::create_success_response_command().set_body(route.encode().unwrap());
    *processor.responses.lock().unwrap() = vec![response; cases.len()].into();
    for (replies, expected) in cases {
        processor
            .primary_responses
            .lock()
            .unwrap()
            .extend(replies.map(RemotingCommand::create_response_command_with_code));

        let error = producer.query_message("Orders", "key", 32, 0, 1000).await.unwrap_err();
        assert!(processor.primary_responses.lock().unwrap().is_empty());
        if let Some(code) = expected {
            assert_eq!(error.broker_response_code(), Some(code.to_i32()));
        } else {
            assert_eq!(
                client_exception(&error).response_code(),
                ResponseCode::NoMessage.to_i32()
            );
        }
    }
    assert!(processor
        .send_requests
        .lock()
        .unwrap()
        .iter()
        .all(|r| r.code() == RequestCode::QueryMessage.to_i32()));
    fixture.shutdown().await;
}

#[tokio::test]
async fn query_message_returns_a_matching_result_when_another_broker_fails() {
    use rocketmq_model::message::{StoredMessage, SystemKey};
    use rocketmq_protocol::message::frame::encode_frame;
    use rocketmq_protocol::protocol::header::query_message_response_header::QueryMessageResponseHeader;
    use rocketmq_protocol::protocol::route::route_data_view::BrokerData;
    use rocketmq_protocol::protocol::route::topic_route_data::TopicRouteData;
    use rocketmq_protocol::protocol::RemotingSerializable;

    let fixture = TargetedRouteFixture::start().await;
    let mut producer = fixture.namespaced_producer("query-result-group");
    let processor = &fixture.processor;
    // Both brokers use the same loopback server, which replies in query order.
    let addrs = HashMap::from([(mix_all::MASTER_ID, fixture.server.local_addr().to_string().into())]);
    let route = TopicRouteData {
        broker_datas: ["broker-a", "broker-b"]
            .map(|name| BrokerData::new("cluster-a".into(), name.into(), addrs.clone(), None))
            .into(),
        ..Default::default()
    };
    let mut body = bytes::BytesMut::new();
    let mut message = StoredMessage {
        topic: "tenant%Orders".into(),
        body: Some(bytes::Bytes::from_static(b"query-body")),
        ..Default::default()
    };
    message.properties.set(SystemKey::Keys, "key").unwrap();
    for timestamp in [1000, 1001] {
        message.meta.store_timestamp = timestamp;
        encode_frame(&message, &mut body).unwrap();
    }
    let mut success = RemotingCommand::create_success_response_command_with_header(QueryMessageResponseHeader {
        index_last_update_timestamp: 42,
        index_last_update_phyoffset: 0,
    })
    .set_body(body.freeze());
    success.try_make_custom_header_to_net().unwrap();

    let route_response = RemotingCommand::create_success_response_command().set_body(route.encode().unwrap());
    *processor.responses.lock().unwrap() = vec![route_response].into();
    processor.primary_responses.lock().unwrap().extend([
        RemotingCommand::create_response_command_with_code(ResponseCode::SystemError),
        success,
    ]);

    let result = producer
        .query_message("Orders", "key", 32, 0, 1000)
        .await
        .expect("a matching result from one broker wins over another broker failing");
    assert!(processor.primary_responses.lock().unwrap().is_empty());
    assert_eq!(result.index_last_update_timestamp(), 42);
    assert_eq!(result.message_list().len(), 1);
    assert_eq!(result.message_list()[0].store_timestamp(), 1000);
    assert_eq!(result.message_list()[0].topic().as_str(), "tenant%Orders");
    assert_eq!(result.message_list()[0].body().unwrap().as_ref(), b"query-body");
    fixture.shutdown().await;
}

#[tokio::test]
async fn query_message_route_without_a_broker_address_sends_no_query() {
    use rocketmq_protocol::protocol::route::route_data_view::BrokerData;
    use rocketmq_protocol::protocol::route::topic_route_data::TopicRouteData;
    use rocketmq_protocol::protocol::RemotingSerializable;

    let fixture = TargetedRouteFixture::start().await;
    let mut producer = fixture.namespaced_producer("query-empty-route-group");
    let processor = &fixture.processor;
    let route = TopicRouteData {
        broker_datas: vec![BrokerData::new(
            "cluster-a".into(),
            "broker-a".into(),
            HashMap::new(),
            None,
        )],
        ..Default::default()
    };
    let route_response = RemotingCommand::create_success_response_command().set_body(route.encode().unwrap());
    *processor.responses.lock().unwrap() = vec![route_response].into();

    let error = producer
        .query_message("Orders", "key", 32, 0, 1000)
        .await
        .expect_err("a route without a broker address cannot return a message");
    assert_eq!(
        client_exception(&error).response_code(),
        ResponseCode::NoMessage.to_i32()
    );
    assert_eq!(processor.primary_sends.load(Ordering::SeqCst), 0);
    fixture.shutdown().await;
}

#[tokio::test]
async fn view_message_uses_the_producer_namespace_for_both_lookup_paths() {
    use rocketmq_model::utils::message_utils::build_message_id_cheetah;
    use rocketmq_protocol::code::request_code::RequestCode;

    let fixture = TargetedRouteFixture::start().await;
    let mut producer = fixture.namespaced_producer("view-group");
    let processor = fixture.processor.clone();
    processor.primary_responses.lock().unwrap().extend([
        RemotingCommand::create_response_command_with_code(ResponseCode::NoMessage),
        RemotingCommand::create_response_command_with_code(ResponseCode::QueryNotFound),
    ]);
    let id = build_message_id_cheetah(fixture.server.local_addr(), 7);
    let result = producer.view_message("Orders", id.as_str()).await;
    fixture.shutdown().await;

    assert!(result.is_err());
    assert_eq!(
        processor.topics.lock().unwrap().as_slice(),
        [CheetahString::from("tenant%Orders")]
    );
    let requests = processor.send_requests.lock().unwrap();
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[0].code(), RequestCode::ViewMessageById.to_i32());
    assert_eq!(requests[0].ext_field("topic"), Some("tenant%Orders"));
    assert_eq!(requests[1].code(), RequestCode::QueryMessage.to_i32());
    assert_eq!(requests[1].ext_field("topic"), Some("tenant%Orders"));
}

#[tokio::test]
async fn recall_uses_the_producer_namespace_for_routing_and_the_broker_request() {
    use rocketmq_model::common::producer::recall_message_handle::HandleV1;
    use rocketmq_protocol::protocol::header::recall_message_response_header::RecallMessageResponseHeader;

    let fixture = TargetedRouteFixture::start().await;
    let producer = fixture.namespaced_producer("recall-group");
    let processor = fixture.processor.clone();
    // The unregistered producer also queries the default route on a cache miss.
    processor
        .responses
        .lock()
        .unwrap()
        .push_back(RemotingCommand::create_response_command_with_code(
            ResponseCode::TopicNotExist,
        ));

    let mut response =
        RemotingCommand::create_success_response_command_with_header(RecallMessageResponseHeader::new("id"));
    response.try_make_custom_header_to_net().unwrap();
    processor.primary_responses.lock().unwrap().push_back(response);
    let handle = HandleV1::build_handle("tenant%Orders", "broker-a", "1707111111111", "id");
    let result = producer.recall_message("Orders", handle).await;
    fixture.shutdown().await;

    assert_eq!(result.unwrap(), "id");
    let header = processor.send_requests.lock().unwrap()[0]
        .decode_command_custom_header::<RecallMessageRequestHeader>()
        .unwrap();
    assert_eq!(header.topic().as_str(), "tenant%Orders");
    assert_eq!(processor.topics.lock().unwrap()[0], "tenant%Orders");
}

#[tokio::test]
async fn targeted_requests_reject_oversized_messages_before_sending() {
    let fixture = TargetedRouteFixture::start().await;
    let mut producer = fixture.namespaced_producer("request-size");
    producer.set_max_message_size(4);
    fixture
        .instance
        .refresh_topic_route_info_once(&"tenant%Orders".into(), RequestDeadline::from_timeout_millis(2_000))
        .await
        .unwrap()
        .unwrap();
    let message = || {
        Message::builder()
            .topic("Orders")
            .body_slice(b"12345")
            .build_unchecked()
    };
    let queue = MessageQueue::from_parts("Orders", "broker-a", 2);
    let direct = producer.request_to_queue(message(), queue.clone(), 2_000).await;
    let callback = producer
        .request_to_queue_with_callback(message(), queue, |_, _| {}, 2_000)
        .await;
    assert_eq!(fixture.processor.primary_sends.load(Ordering::SeqCst), 0);
    for error in [direct.unwrap_err(), callback.unwrap_err()] {
        assert_eq!(
            client_exception(&error).response_code(),
            ResponseCode::MessageIllegal.to_i32()
        );
    }
    fixture.shutdown().await;
}

#[tokio::test]
async fn targeted_queue_send_loads_a_cold_route_and_reuses_the_cached_address() {
    let fixture = TargetedRouteFixture::start().await;
    fixture.accept_send(2);
    fixture.accept_send(2);
    let first = fixture.send("broker-a", 2_000).await;
    let second = fixture.send("broker-a", 2_000).await;
    let processor = fixture.processor.clone();
    fixture.shutdown().await;

    for result in [first, second] {
        let result = result
            .expect("targeted send succeeds without a prior discovery call")
            .unwrap();
        assert_eq!(result.send_status, SendStatus::SendOk);
        assert_eq!(
            result.message_queue,
            Some(MessageQueue::from_parts("targeted-topic", "broker-a", 2))
        );
    }
    assert_eq!(processor.primary_sends.load(Ordering::SeqCst), 2);
    assert_eq!(
        *processor.topics.lock().unwrap(),
        [CheetahString::from("targeted-topic")]
    );
}

#[tokio::test]
async fn targeted_queue_send_does_not_switch_to_an_unrequested_broker() {
    let fixture = TargetedRouteFixture::start().await;
    let result = fixture.send("missing-broker", 2_000).await;
    let processor = fixture.processor.clone();
    fixture.shutdown().await;

    assert!(result.is_err());
    assert_eq!(processor.primary_sends.load(Ordering::SeqCst), 0);
    assert_eq!(
        *processor.topics.lock().unwrap(),
        [CheetahString::from("targeted-topic")]
    );
}

#[tokio::test]
async fn targeted_queue_send_does_not_query_or_send_after_its_deadline() {
    let fixture = TargetedRouteFixture::start().await;
    let result = fixture.send("broker-a", 0).await;
    let processor = fixture.processor.clone();
    fixture.shutdown().await;

    assert!(result.is_err());
    assert_eq!(processor.primary_sends.load(Ordering::SeqCst), 0);
    assert!(processor.topics.lock().unwrap().is_empty());
}

#[tokio::test]
async fn targeted_queue_send_propagates_route_failure_without_retrying() {
    let fixture = TargetedRouteFixture::start().await;
    *fixture.processor.responses.lock().unwrap() = [RemotingCommand::create_response_command_with_code(
        ResponseCode::SystemError,
    )]
    .into_iter()
    .collect();
    let result = fixture.send("broker-a", 2_000).await;
    let processor = fixture.processor.clone();
    fixture.shutdown().await;

    assert!(result.is_err());
    assert_eq!(processor.primary_sends.load(Ordering::SeqCst), 0);
    assert_eq!(
        *processor.topics.lock().unwrap(),
        [CheetahString::from("targeted-topic")]
    );
}

#[tokio::test]
async fn targeted_queue_send_does_not_add_route_attempts_to_the_automatic_retry_path() {
    let fixture = TargetedRouteFixture::start().await;
    let message = Message::builder()
        .topic("targeted-topic")
        .body_slice(b"route fixture")
        .build_unchecked();
    let result = fixture
        .producer
        .send_kernel_impl_with_runtime(
            &mut Outgoing::Single(message),
            &MessageQueue::from_parts("targeted-topic", "broker-a", 2),
            CommunicationMode::Sync,
            None,
            Some(&Arc::new(TopicPublishInfo::new())),
            RequestDeadline::from_timeout_millis(2_000),
            &fixture.producer.runtime_snapshot(),
        )
        .await;
    let processor = fixture.processor.clone();
    fixture.shutdown().await;

    assert!(matches!(result, Err(RetryInput::RouteUnavailable)));
    assert_eq!(processor.primary_sends.load(Ordering::SeqCst), 0);
    assert!(processor.topics.lock().unwrap().is_empty());
}

#[derive(Default)]
struct RetryRouteHook {
    before: std::sync::Mutex<Vec<MessageQueue>>,
    after: std::sync::Mutex<Vec<(MessageQueue, CheetahString)>>,
}

impl SendMessageHook for RetryRouteHook {
    fn hook_name(&self) -> &'static str {
        "retry-route"
    }

    fn send_message_before(&self, context: &Option<SendMessageContext<'_>>) {
        self.before
            .lock()
            .unwrap()
            .push(context.as_ref().unwrap().mq.unwrap().clone());
    }

    fn send_message_after(&self, context: &Option<SendMessageContext<'_>>) {
        let context = context.as_ref().unwrap();
        assert_eq!(context.send_result.unwrap().message_queue.as_ref(), context.mq);
        self.after
            .lock()
            .unwrap()
            .push((context.mq.unwrap().clone(), context.broker_addr.clone().unwrap()));
    }
}

#[tokio::test]
async fn async_retry_switches_the_serialized_route_before_delivering_to_the_second_broker() {
    use rocketmq_protocol::code::request_code::RequestCode;
    use rocketmq_protocol::protocol::header::message_operation_header::send_message_request_header::parse_request_header;
    use rocketmq_protocol::protocol::header::message_operation_header::TopicRequestHeaderTrait;

    let hook = Arc::new(RetryRouteHook::default());
    let fixture = TargetedRouteFixture::start_with_hook(Some(hook.clone()), true).await;
    // The client was started with VIP enabled, but both attempts must use the producer's current setting.
    fixture.producer.set_send_message_with_vip_channel(false);
    let second_processor = Arc::new(ProducerRoutePreparationProcessor::default());
    let second_server = SessionTransportServer::bind(
        fixture.server_runtime.service_context("second-broker"),
        SessionTransportServerConfig::loopback(),
        second_processor.clone(),
        Arc::new(AdmissionController::new(AdmissionLimits::default())),
    )
    .await
    .unwrap();
    second_server.start().unwrap();
    fixture
        .processor
        .responses
        .lock()
        .unwrap()
        .push_back(producer_route_response(
            "broker-b",
            8,
            &second_server.local_addr().to_string().into(),
        ));
    for topic in ["targeted-topic", "alternate-route"] {
        fixture
            .instance
            .refresh_topic_route_info_once(&topic.into(), RequestDeadline::from_timeout_millis(2000))
            .await
            .unwrap()
            .unwrap();
    }
    fixture
        .processor
        .primary_responses
        .lock()
        .unwrap()
        .push_back(RemotingCommand::create_response_command_with_code(
            ResponseCode::SystemError,
        ));
    let mut ack = RemotingCommand::create_success_response_command_with_header(SendMessageResponseHeader::new(
        "offset-id-b".into(),
        7,
        91,
        None,
        None,
        None,
    ));
    ack.try_make_custom_header_to_net().unwrap();
    second_processor.primary_responses.lock().unwrap().push_back(ack);

    let queue_a = MessageQueue::from_parts("targeted-topic", "broker-a", 1);
    let queue_b = MessageQueue::from_parts("targeted-topic", "broker-b", 7);
    let retry_info = Arc::new(TopicPublishInfo {
        message_queue_list: vec![queue_b.clone()],
        ..TopicPublishInfo::new()
    });
    let mut msg = Outgoing::Single(
        Message::builder()
            .topic("targeted-topic")
            .tags("gold")
            .body_slice(b"route-switch")
            .build_unchecked(),
    );
    let (tx, rx) = tokio::sync::oneshot::channel();
    let callback = std::sync::Mutex::new(Some(tx));
    let callback: ArcSendCallback = Arc::new(move |result: Option<&SendResult>, error: Option<&ClientError>| {
        let outcome = result.cloned().ok_or_else(|| error.map(ToString::to_string));
        if let Some(tx) = callback.lock().unwrap().take() {
            let _ = tx.send(outcome);
        }
    });
    fixture
        .producer
        .send_kernel_impl_with_runtime(
            &mut msg,
            &queue_a,
            CommunicationMode::Async,
            Some(callback),
            Some(&retry_info),
            RequestDeadline::from_timeout_millis(2000),
            &fixture.producer.runtime_snapshot(),
        )
        .await
        .unwrap();
    let receipt = tokio::time::timeout(Duration::from_secs(2), rx)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(receipt.message_queue.as_ref(), Some(&queue_b));
    assert_eq!(receipt.offset_msg_id.as_deref(), Some("offset-id-b"));
    assert_eq!(receipt.queue_offset, 91);
    assert_eq!(hook.before.lock().unwrap().as_slice(), std::slice::from_ref(&queue_a));
    assert_eq!(
        *hook.after.lock().unwrap(),
        [(queue_b.clone(), second_server.local_addr().to_string().into(),)]
    );
    let observed = [&fixture.processor, &second_processor].map(|processor| {
        let mut requests = processor.send_requests.lock().unwrap();
        assert_eq!(requests.len(), 1);
        requests.pop().unwrap()
    });
    assert_ne!(observed[0].opaque(), observed[1].opaque());
    assert_eq!(observed[0].body(), observed[1].body());
    assert_eq!(observed[0].body().unwrap().as_ref(), b"route-switch");
    let [first, second] = observed.map(|cmd| parse_request_header(&cmd, RequestCode::from(cmd.code())).unwrap());
    assert_eq!(first.broker_name(), Some(queue_a.broker_name()));
    assert_eq!(second.broker_name(), Some(queue_b.broker_name()));
    assert_eq!((first.queue_id, second.queue_id), (1, 7));
    assert_eq!(first.properties, second.properties);
    let properties = first.properties.unwrap();
    assert!(properties.as_str().contains("TAGS\x01gold\x02"));
    assert!(properties.as_str().contains(receipt.msg_id.unwrap().as_str()));
    second_server
        .shutdown_until(ShutdownDeadline::after(Duration::from_secs(5)))
        .await
        .assert_no_task_leak()
        .unwrap();
    fixture.shutdown().await;
}

#[tokio::test]
async fn transaction_listener_sees_the_application_topic_with_a_namespace() {
    struct RecordingTransactionListener {
        execute_topics: Arc<std::sync::Mutex<Vec<CheetahString>>>,
        check_topics: Arc<std::sync::Mutex<Vec<CheetahString>>>,
    }

    impl TransactionListener for RecordingTransactionListener {
        fn execute_local_transaction(
            &self,
            msg: &Message,
            _arg: Option<&(dyn Any + Send + Sync)>,
        ) -> LocalTransactionState {
            self.execute_topics.lock().unwrap().push(msg.topic().clone());
            LocalTransactionState::Unknown
        }

        fn check_local_transaction(&self, msg: &StoredMessage) -> LocalTransactionState {
            self.check_topics.lock().unwrap().push(msg.topic().clone());
            LocalTransactionState::CommitMessage
        }
    }

    let fixture = TargetedRouteFixture::start().await;
    let mut runtime = fixture.producer.runtime_snapshot().as_ref().clone();
    runtime.client_config.set_namespace("tenant".into());
    fixture
        .producer
        .store_runtime_config(runtime.client_config.clone(), runtime.producer_config.as_ref().clone());
    fixture.producer.init_transaction_env(1, 1, 1).unwrap();
    let execute_topics = Arc::new(std::sync::Mutex::new(Vec::new()));
    let check_topics = Arc::new(std::sync::Mutex::new(Vec::new()));
    fixture
        .producer
        .set_transaction_listener(Arc::new(RecordingTransactionListener {
            execute_topics: Arc::clone(&execute_topics),
            check_topics: Arc::clone(&check_topics),
        }));
    let producer_group = fixture.producer.producer_config_snapshot().producer_group().clone();
    assert!(
        fixture
            .instance
            .register_producer(producer_group.as_str(), fixture.producer.registry_owner().unwrap())
            .await
    );

    let mut response = RemotingCommand::create_success_response_command_with_header(SendMessageResponseHeader::new(
        "0A00000100002A9F0000000000000001".into(),
        2,
        1,
        Some("tx-id".into()),
        None,
        None,
    ));
    response.try_make_custom_header_to_net().unwrap();
    fixture.processor.primary_responses.lock().unwrap().push_back(response);

    let result = fixture
        .producer
        .send_message_in_transaction(
            Message::builder()
                .topic("tenant%Orders")
                .body_slice(b"order")
                .build_unchecked(),
            None,
        )
        .await
        .expect("transaction send should succeed");

    assert_eq!(*execute_topics.lock().unwrap(), vec![CheetahString::from("Orders")]);
    assert_eq!(
        result
            .send_result
            .as_ref()
            .unwrap()
            .message_queue
            .as_ref()
            .unwrap()
            .topic_str(),
        "Orders"
    );
    let send_request = fixture.processor.send_requests.lock().unwrap().pop().unwrap();
    let send_header = rocketmq_protocol::protocol::header::message_operation_header::send_message_request_header::parse_request_header(
        &send_request,
        rocketmq_protocol::code::request_code::RequestCode::from(send_request.code()),
    )
    .unwrap();
    assert_eq!(send_header.topic, "tenant%Orders");
    tokio::time::timeout(Duration::from_secs(2), async {
        while fixture.processor.end_transaction_topics.lock().unwrap().is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("end transaction request should reach the broker");
    assert_eq!(
        *fixture.processor.end_transaction_topics.lock().unwrap(),
        vec![CheetahString::from("tenant%Orders")]
    );

    let mut half = StoredMessage {
        topic: CheetahString::from_static_str("tenant%Orders"),
        body: Some(bytes::Bytes::from_static(b"order")),
        ..Default::default()
    };
    half.properties
        .set(MessageConst::PROPERTY_PRODUCER_GROUP, producer_group.as_str())
        .unwrap();
    half.properties
        .set(MessageConst::PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX, "unique-key")
        .unwrap();
    let mut frame = bytes::BytesMut::new();
    rocketmq_protocol::message::frame::encode_frame(&half, &mut frame).unwrap();
    let mut check_request = RemotingCommand::create_request_command(
        rocketmq_protocol::code::request_code::RequestCode::CheckTransactionState,
        CheckTransactionStateRequestHeader {
            topic: Some(CheetahString::from_static_str("tenant%Orders")),
            tran_state_table_offset: 1,
            commit_log_offset: 2,
            msg_id: Some(CheetahString::from_static_str("unique-key")),
            transaction_id: Some(CheetahString::from_static_str("tx-id")),
            rpc_request_header: Some(RpcRequestHeader {
                broker_name: Some(CheetahString::from_static_str("broker-a")),
                ..Default::default()
            }),
            ..Default::default()
        },
    )
    .set_body(frame.freeze());
    check_request.make_custom_header_to_net();
    let mut processor =
        crate::implementation::client_remoting_processor::ClientRemotingProcessor::new(&fixture.instance);
    let response = processor
        .check_transaction_state(fixture.server.local_addr(), &mut check_request)
        .await
        .expect("check transaction state callback should not fail");
    assert!(response.is_none());

    tokio::time::timeout(Duration::from_secs(2), async {
        while fixture.processor.end_transaction_topics.lock().unwrap().len() < 2 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("check end transaction request should reach the broker");
    assert_eq!(*check_topics.lock().unwrap(), vec![CheetahString::from("Orders")]);
    assert_eq!(
        *fixture.processor.end_transaction_topics.lock().unwrap(),
        vec![
            CheetahString::from("tenant%Orders"),
            CheetahString::from("tenant%Orders")
        ]
    );
    fixture.shutdown().await;
}

#[tokio::test]
async fn a_stopped_producer_cannot_publish_requests_through_a_shared_client() {
    let fixture = TargetedRouteFixture::start().await;
    let mut stopped = fixture.namespaced_producer("stopped-request-peer");
    stopped.shutdown_for_shared_factory().await;
    let inner = stopped.default_mq_producer_impl().unwrap();
    assert_eq!(inner.load_state(Ordering::SeqCst), ProducerState::Stopped);

    let queue = MessageQueue::from_parts("Orders", "broker-a", 2);
    let message = || {
        Message::builder()
            .topic("Orders")
            .body_slice(b"request")
            .build_unchecked()
    };

    let direct = stopped.request_to_queue(message(), queue.clone(), 750).await;
    let callback = stopped
        .request_to_queue_with_callback(message(), queue, |_, _| {}, 750)
        .await;

    for error in [direct.unwrap_err(), callback.unwrap_err()] {
        assert!(
            client_exception(&error)
                .error_message()
                .unwrap_or_default()
                .contains("producer service state not OK"),
            "both explicit-queue request paths must report the stopped producer state"
        );
    }
    // The broker must receive neither request from the stopped producer.
    assert_eq!(fixture.processor.primary_sends.load(Ordering::SeqCst), 0);
    assert!(fixture.processor.send_requests.lock().unwrap().is_empty());

    // A live peer on the same shared client keeps publishing.
    fixture.accept_send(2);
    fixture.send("broker-a", 2_000).await.unwrap().unwrap();
    assert_eq!(fixture.processor.primary_sends.load(Ordering::SeqCst), 1);
    fixture.shutdown().await;
}

#[path = "accumulator_cancellation.rs"]
mod accumulator_cancellation;
