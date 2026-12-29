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
use std::time::Duration;

use bytes::Bytes;
use cheetah_string::CheetahString;
use rocketmq_model::common::config::TopicConfig;
use rocketmq_model::common::constant::consume_init_mode::ConsumeInitMode;
use rocketmq_model::common::constant::PermName;
use rocketmq_model::common::filter::expression_type::ExpressionType;
use rocketmq_protocol::code::request_code::RequestCode;
use rocketmq_protocol::code::response_code::ResponseCode;
use rocketmq_protocol::protocol::header::namesrv::topic_operation_header::TopicRequestHeader;
use rocketmq_protocol::protocol::header::pop_message_request_header::PopMessageRequestHeader;
use rocketmq_protocol::protocol::header::pop_message_response_header::PopMessageResponseHeader;
use rocketmq_protocol::protocol::remoting_command::RemotingCommand;
use rocketmq_protocol::rpc::rpc_request_header::RpcRequestHeader;
use rocketmq_runtime::common::time_utils::current_millis;
use rocketmq_runtime::ChildServiceContext;
use rocketmq_runtime::RuntimeContext;
use rocketmq_security_api::Principal;
use rocketmq_transport::api::AdmissionController;
use rocketmq_transport::api::AdmissionLimits;
use rocketmq_transport::api::AuthorizedCommandDispatcher;
use rocketmq_transport::api::EmbeddedDispatchResult;
use rocketmq_transport::api::TransportSecurity;

use super::tests::deferred_service;
use super::tests::AllowEmbeddedPolicy;
use super::tests::ArcHeldPopProcessor;
use crate::processor::processor_service::pop_buffer_merge_service::retirement_tests::Fixture;
use crate::processor::processor_test_support::start_processor_server;

const GROUP: CheetahString = CheetahString::from_static_str("retirement-group");
/// More messages than one filtered read of a queue looks at.
const PAST_ONE_READ: usize = 1_700;

struct Broker {
    fixture: Fixture,
    dispatcher: AuthorizedCommandDispatcher<ArcHeldPopProcessor>,
    service: ChildServiceContext,
}

impl Broker {
    async fn new() -> Self {
        let fixture = Fixture::new().await;
        let dispatcher = AuthorizedCommandDispatcher::new(
            ArcHeldPopProcessor {
                inner: Arc::clone(&fixture.processor),
            },
            Vec::new(),
            Arc::new(TransportSecurity::secure_enforced(
                Some(Arc::new(AllowEmbeddedPolicy)),
                None,
            )),
            Arc::new(AdmissionController::new(AdmissionLimits::default())),
        );
        Self {
            fixture,
            dispatcher,
            service: RuntimeContext::from_current("pop-tag-filter-request").service_context("proxy"),
        }
    }

    async fn store<'a>(&mut self, topic: &str, tags: impl IntoIterator<Item = Option<&'a str>>) -> CheetahString {
        let topic = CheetahString::from_slice(topic);
        let config = TopicConfig::with_perm(topic.clone(), 1, 1, PermName::PERM_READ | PermName::PERM_WRITE);
        let topics = self.fixture.broker.runtime_state_mut().topic_config_manager_handle();
        let _ = topics.update_topic_config(config, 0);
        drop(topics);
        let admin = self.fixture.broker.admin_runtime_for_test();
        for tag in tags {
            let mut message = crate::test_support::append_message(topic.clone(), Bytes::from_static(b"body"));
            message.message_mut().set_wait_store_msg_ok(false).unwrap();
            if let Some(tag) = tag {
                message.message_mut().set_tags(tag).unwrap();
            }
            assert!(admin.put_message(message).await.unwrap().is_ok());
        }
        drop(admin);
        self.fixture.broker.reput_message_store_once_for_test().await;
        topic
    }

    fn header(&self, topic: &CheetahString, expression: &str) -> PopMessageRequestHeader {
        PopMessageRequestHeader {
            consumer_group: GROUP,
            topic: topic.clone(),
            queue_id: 0,
            max_msg_nums: 10,
            invisible_time: 30_000,
            poll_time: 0,
            born_time: current_millis(),
            init_mode: ConsumeInitMode::MIN,
            exp_type: Some(CheetahString::from_static_str(ExpressionType::TAG)),
            exp: Some(CheetahString::from_slice(expression)),
            order: Some(false),
            attempt_id: None,
            topic_request_header: Some(TopicRequestHeader {
                rpc: Some(RpcRequestHeader {
                    broker_name: Some(self.fixture.processor.context.policy.snapshot().broker_name.clone()),
                    ..Default::default()
                }),
                ..Default::default()
            }),
        }
    }

    /// Returns the queue offsets of the popped messages, or `None` when the POP found nothing.
    async fn pop(&self, header: PopMessageRequestHeader) -> Option<String> {
        let mut command = RemotingCommand::create_request_command(RequestCode::PopMessage, header);
        command.make_custom_header_to_net();
        let result = self
            .dispatcher
            .dispatch_embedded_wait_response_for_client(
                self.service.task_group(),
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
        popped_offsets(response.into_embedded_response().into_parts().0)
    }

    async fn close(self) {
        drop(self.dispatcher);
        let report = self.service.task_group().shutdown(Duration::from_secs(5)).await;
        assert!(report.is_healthy());
        self.fixture.close().await;
    }
}

fn popped_offsets(mut head: RemotingCommand) -> Option<String> {
    if head.code() == ResponseCode::PollingTimeout as i32 {
        return None;
    }
    assert_eq!(head.code(), ResponseCode::Success as i32);
    head.make_custom_header_to_net();
    let header = head
        .decode_command_custom_header::<PopMessageResponseHeader>()
        .expect("POP response header");
    header.msg_offset_info.map(|info| info.to_string())
}

#[tokio::test]
async fn a_pop_returns_only_the_messages_of_its_tags_and_moves_past_the_others() {
    let mut broker = Broker::new().await;
    let mixed = [Some("A"), Some("B"), None, Some("A"), Some("C"), Some("A"), None];
    let topic = broker.store("tag-one", mixed).await;
    let first = broker.pop(broker.header(&topic, "A")).await;
    // Nothing is left for the group, whatever the next filter is.
    let rest = broker.pop(broker.header(&topic, "*")).await;

    let topic = broker.store("tag-two", mixed).await;
    let either = broker.pop(broker.header(&topic, "B || C")).await;

    let topic = broker.store("tag-all", mixed).await;
    let all = broker.pop(broker.header(&topic, "*")).await;

    let topic = broker.store("tag-none", mixed).await;
    let none = broker.pop(broker.header(&topic, "D")).await;
    let after_none = broker.pop(broker.header(&topic, "*")).await;

    let topic = broker.store("tag-order", mixed).await;
    let mut ordered = broker.header(&topic, "A");
    ordered.order = Some(true);
    let ordered = broker.pop(ordered).await;
    broker.close().await;

    assert_eq!(first.as_deref(), Some("0 0 0,3,5"));
    assert_eq!(rest, None);
    assert_eq!(either.as_deref(), Some("0 0 1,4"));
    assert_eq!(all.as_deref(), Some("0 0 0,1,2,3,4,5,6"));
    assert_eq!((none, after_none), (None, None));
    assert_eq!(ordered.as_deref(), Some("0 0 0,3,5"));
}

#[tokio::test]
async fn a_pop_filters_the_retry_topic_too() {
    let mut broker = Broker::new().await;
    let topic = broker.store("tag-retry", []).await;
    let retry_topic = broker
        .fixture
        .processor
        .retry_policy_for_group(&GROUP)
        .write_topic(&topic, &GROUP);
    broker.store(&retry_topic, [Some("B"), Some("A"), None]).await;
    let popped = broker.pop(broker.header(&topic, "A")).await;
    broker.close().await;

    let popped = popped.expect("the retry topic holds a message with the tag");
    assert!(popped.ends_with(" 0 1"), "{popped}");
}

#[tokio::test]
async fn a_waiting_pop_reads_on_past_a_long_run_of_other_messages() {
    let mut broker = Broker::new().await;
    let other = std::iter::repeat_n(Some("B"), PAST_ONE_READ);
    let topic = broker.store("tag-far", other.chain([Some("A")])).await;

    // No producer replays arrivals here, so a POP that starts to wait never gets an answer.
    let controller = Arc::new(AdmissionController::new(AdmissionLimits::default()));
    let deferred = deferred_service(controller.as_ref());
    let processor = Arc::clone(&broker.fixture.processor);
    assert!(processor.install_pop_deferred_service(Arc::clone(&deferred)).is_ok());
    let (mut client, server) =
        start_processor_server("pop-tag-far", ArcHeldPopProcessor { inner: processor }, controller).await;
    let mut header = broker.header(&topic, "A");
    header.poll_time = 60_000;
    let mut command = RemotingCommand::create_request_command(RequestCode::PopMessage, header);
    command.make_custom_header_to_net();
    client.send_command(command).await.expect("send POP request");
    let response = tokio::time::timeout(Duration::from_secs(10), client.receive_command())
        .await
        .map(|response| popped_offsets(response.expect("read POP connection").expect("POP response")));

    let _ = deferred.shutdown();
    drop(client);
    server.finish().await;
    drop(deferred);
    broker.close().await;
    assert_eq!(
        response.expect("the stored message ends the wait"),
        Some(format!("0 0 {PAST_ONE_READ}"))
    );
}

#[tokio::test]
async fn a_filtered_pop_that_waits_with_messages_left_is_woken_for_them() {
    let mut broker = Broker::new().await;
    let topic = broker.store("tag-locked", [Some("B"), Some("A")]).await;
    let controller = Arc::new(AdmissionController::new(AdmissionLimits::default()));
    let deferred = deferred_service(controller.as_ref());
    let processor = Arc::clone(&broker.fixture.processor);
    assert!(processor.install_pop_deferred_service(Arc::clone(&deferred)).is_ok());

    // Another POP of the group skips messages of this queue, so it wakes nobody when it is done.
    let locks = processor.queue_lock_manager().clone();
    assert!(locks.try_lock(&topic, &GROUP, 0).await);
    let (mut client, server) =
        start_processor_server("pop-tag-locked", ArcHeldPopProcessor { inner: processor }, controller).await;
    let mut header = broker.header(&topic, "A");
    header.poll_time = 60_000;
    let mut command = RemotingCommand::create_request_command(RequestCode::PopMessage, header);
    command.make_custom_header_to_net();
    client.send_command(command).await.expect("send POP request");
    let announced = tokio::time::timeout(Duration::from_secs(5), async {
        while deferred.pending_arrival_reservations().is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await;
    let waiting = deferred.index_snapshot().live();
    locks.unlock(&topic, &GROUP, 0).await;

    let _ = deferred.shutdown();
    drop(client);
    server.finish().await;
    drop(deferred);
    broker.close().await;
    assert!(announced.is_ok(), "the messages left are announced to the waiting POP");
    assert_eq!(waiting, 1);
}
