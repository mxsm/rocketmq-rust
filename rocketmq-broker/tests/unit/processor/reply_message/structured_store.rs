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

use std::net::SocketAddr;
use std::sync::Arc;

use bytes::Bytes;
use cheetah_string::CheetahString;
use parking_lot::Mutex;
use rocketmq_error::PublicErrorView;
use rocketmq_error::RPC_RESPONSE_FAILED;
use rocketmq_model::common::message::message_single::Message;
use rocketmq_model::common::message::MessageConst;
use rocketmq_model::common::message::MessageTrait;
use rocketmq_protocol::code::request_code::RequestCode;
use rocketmq_protocol::code::response_code::ResponseCode as ProtocolResponseCode;
use rocketmq_protocol::protocol::header::message_operation_header::send_message_response_header::SendMessageResponseHeader;
use rocketmq_protocol::protocol::header::reply_message_request_header::ReplyMessageRequestHeader;
use rocketmq_protocol::protocol::remoting_command::RemotingCommand;
use rocketmq_protocol::protocol::remoting_command_defaults::application_remoting_command_factory;
use rocketmq_runtime::RuntimeConfig;
use rocketmq_runtime::RuntimeOwner;
use rocketmq_security_api::AuthenticatedRequestContext;
use rocketmq_security_api::AuthorizationDecision;
use rocketmq_security_api::Principal;
use rocketmq_security_api::RequestPolicy;
use rocketmq_store::store_append_receipt;
use rocketmq_store::AppendMessageResult;
use rocketmq_store::AppendMessageStatus;
use rocketmq_store::PutMessageResult;
use rocketmq_store::PutMessageStatus;
use rocketmq_store::StoreAppendReceipt;
use rocketmq_store_api::MessageAppender;
use rocketmq_store_api::StoreError;
use rocketmq_store_api::StoreOperation;
use rocketmq_transport::api::error_response;
use rocketmq_transport::api::AdmissionController;
use rocketmq_transport::api::AdmissionLimits;
use rocketmq_transport::api::AuthorizedCommandDispatcher;
use rocketmq_transport::api::EmbeddedDispatchResult;
use rocketmq_transport::api::RemotingErrorTarget;
use rocketmq_transport::api::RemotingRequest;
use rocketmq_transport::api::RequestProcessor;
use rocketmq_transport::api::ResponseAction;
use rocketmq_transport::api::ResponseObservation;
use rocketmq_transport::api::TransportSecurity;
use rocketmq_transport::test_support::EmbeddedRequestHarness;

use super::add_reply_response_metadata;
use super::append_reply_message_with_control_reply;
use super::apply_reply_store_result;
use super::push_reply_message;
use super::ReplyPushPort;
use super::ReplyPushPortError;
use crate::processor::send_message_processor::structured_store::StoreHookCompletion;

const OPAQUE: i32 = 98_308;

#[derive(Clone, Copy)]
enum StoreBehavior {
    Success,
    Error,
}

#[derive(Debug, Eq, PartialEq)]
struct BuiltReply {
    opaque: i32,
    code: i32,
    remark: Option<String>,
    region: Option<String>,
    trace: Option<String>,
    msg_id: String,
    queue_id: i32,
    queue_offset: i64,
}

struct State {
    events: Mutex<Vec<&'static str>>,
    built: Mutex<Option<BuiltReply>>,
}

#[derive(Clone, Copy)]
enum PushBehavior {
    Success,
    NonSuccess,
    MissingChannel,
    CallError,
}

#[derive(Debug, Eq, PartialEq)]
struct PushCall {
    sender_id: String,
    born_host: String,
    store_host: String,
    topic: String,
    body: Option<Bytes>,
    timeout_millis: u64,
    properties: Option<String>,
}

struct ProbePushPort {
    behavior: PushBehavior,
    state: Arc<State>,
    calls: Arc<Mutex<Vec<PushCall>>>,
}

impl ProbePushPort {
    fn new(behavior: PushBehavior, state: Arc<State>) -> Self {
        Self {
            behavior,
            state,
            calls: Arc::new(Mutex::new(Vec::new())),
        }
    }
}

impl ReplyPushPort for ProbePushPort {
    type Target = String;

    fn acquire(&mut self, sender_id: &str) -> Result<Self::Target, ReplyPushPortError> {
        if matches!(self.behavior, PushBehavior::MissingChannel) {
            Err(ReplyPushPortError::SessionNotFound)
        } else {
            Ok(sender_id.to_string())
        }
    }

    async fn push(
        &mut self,
        sender_id: Self::Target,
        header: ReplyMessageRequestHeader,
        body: Option<Bytes>,
        timeout_millis: u64,
    ) -> Result<RemotingCommand, ReplyPushPortError> {
        self.state.events.lock().push("push_completed");
        self.calls.lock().push(PushCall {
            sender_id,
            born_host: header.born_host.to_string(),
            store_host: header.store_host.to_string(),
            topic: header.topic.to_string(),
            body,
            timeout_millis,
            properties: header.properties.map(|value| value.to_string()),
        });
        match self.behavior {
            PushBehavior::Success => Ok(RemotingCommand::create_response_command_with_code(
                ProtocolResponseCode::Success,
            )),
            PushBehavior::NonSuccess => Ok(error_response(
                PublicErrorView::descriptor_only(&RPC_RESPONSE_FAILED),
                RemotingErrorTarget::Reply {
                    factory: &application_remoting_command_factory(),
                    opaque: 0,
                },
            )),
            PushBehavior::MissingChannel => unreachable!("missing channels stop before message mutation"),
            PushBehavior::CallError => Err(ReplyPushPortError::TestCall),
        }
    }
}

fn push_message() -> Message {
    let mut message = Message::default();
    message.put_property(
        CheetahString::from_static_str(MessageConst::PROPERTY_MESSAGE_REPLY_TO_CLIENT),
        CheetahString::from_static_str("reply-client"),
    );
    message.set_body(Some(Bytes::from_static(b"reply-body")));
    message
}

fn push_header(
) -> rocketmq_protocol::protocol::header::message_operation_header::send_message_request_header::SendMessageRequestHeader
{
    rocketmq_protocol::protocol::header::message_operation_header::send_message_request_header::SendMessageRequestHeader {
        producer_group: "reply-producer".into(),
        topic: "reply-topic".into(),
        default_topic: "TBW102".into(),
        default_topic_queue_nums: 4,
        queue_id: 5,
        born_timestamp: 83,
        ..Default::default()
    }
}

impl State {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            events: Mutex::new(Vec::new()),
            built: Mutex::new(None),
        })
    }
}

struct ReplyAppender {
    behavior: StoreBehavior,
    state: Arc<State>,
}

impl MessageAppender<()> for ReplyAppender {
    type Receipt = StoreAppendReceipt;

    fn append_message(
        &mut self,
        (): (),
    ) -> impl std::future::Future<Output = Result<Self::Receipt, StoreError>> + Send {
        self.state.events.lock().push("store_entered");
        std::future::ready(match self.behavior {
            StoreBehavior::Success => {
                let append_result = AppendMessageResult {
                    status: AppendMessageStatus::PutOk,
                    msg_id: Some("RID-9838".to_string()),
                    logics_offset: 0,
                    ..AppendMessageResult::default()
                };
                Ok(store_append_receipt(
                    PutMessageResult::new_append_result(PutMessageStatus::PutOk, Some(append_result)),
                    23,
                    23,
                ))
            }
            StoreBehavior::Error => Err(StoreError::new(
                &rocketmq_error::STORAGE_UNAVAILABLE,
                StoreOperation::Append,
            )),
        })
    }
}

#[derive(Clone)]
struct ReplyProbeProcessor {
    behavior: StoreBehavior,
    state: Arc<State>,
}

impl RequestProcessor for ReplyProbeProcessor {
    async fn process(&mut self, request: &mut RemotingRequest) -> crate::broker_error::BrokerResult<ResponseAction> {
        let control = request.control().clone();
        let identity = request.original_identity();
        let opaque = identity.original_opaque();
        self.state.events.lock().push("before_hook");
        let mut push_port = ProbePushPort::new(PushBehavior::Success, Arc::clone(&self.state));
        let mut push_message = push_message();
        let push_result = push_reply_message(
            &mut push_port,
            "127.0.0.1:18080".parse().expect("inbound peer"),
            "127.0.0.1:10911".parse().expect("store host"),
            &push_header(),
            &mut push_message,
        )
        .await
        .expect("representable reply properties");
        assert!(push_result.success);
        let mut store = ReplyAppender {
            behavior: self.behavior,
            state: Arc::clone(&self.state),
        };
        let state = Arc::clone(&self.state);
        let reply = append_reply_message_with_control_reply(control, &mut store, (), move |result| {
            let (mut response, msg_id, queue_id, queue_offset) = match result {
                Ok(receipt) => {
                    let mut header = SendMessageResponseHeader::default();
                    assert!(apply_reply_store_result(receipt.result(), &mut header, 5, 1024));
                    let msg_id = header.msg_id().to_string();
                    let queue_id = header.queue_id();
                    let queue_offset = header.queue_offset();
                    (
                        application_remoting_command_factory().create_success_response_command_with_header(header),
                        msg_id,
                        queue_id,
                        queue_offset,
                    )
                }
                Err(error) => {
                    let view = error
                        .public_view()
                        .unwrap_or_else(|_| PublicErrorView::descriptor_only(error.descriptor()));
                    (
                        error_response(
                            view,
                            RemotingErrorTarget::Reply {
                                factory: &application_remoting_command_factory(),
                                opaque,
                            },
                        ),
                        String::new(),
                        0,
                        0,
                    )
                }
            };
            response.set_opaque_mut(opaque);
            add_reply_response_metadata(&mut response, "region-r", true);
            let fields = response.ext_fields().cloned().unwrap_or_default();
            *state.built.lock() = Some(BuiltReply {
                opaque: response.opaque(),
                code: response.code(),
                remark: response.remark().map(ToString::to_string),
                region: fields.get(MessageConst::PROPERTY_MSG_REGION).map(ToString::to_string),
                trace: fields.get(MessageConst::PROPERTY_TRACE_SWITCH).map(ToString::to_string),
                msg_id,
                queue_id,
                queue_offset,
            });
            (response, StoreHookCompletion::BeforeReply)
        })
        .await
        .map_err(|_| crate::broker_error::invariant_violated("structured Reply conversion failed"))?;
        let (response_action, completion) = reply.into_parts();
        assert_eq!(completion, StoreHookCompletion::BeforeReply);
        self.state.events.lock().push("after_hook");
        Ok(response_action)
    }

    fn observe_response(&self, observation: ResponseObservation) {
        let Some(observation) = observation.write_projection() else {
            return;
        };
        assert_eq!(observation.original_code(), RequestCode::SendReplyMessage as i32);
        self.state.events.lock().push("write_observed");
    }
}

struct AllowEmbeddedPolicy;

impl RequestPolicy for AllowEmbeddedPolicy {
    fn evaluate_authenticated(&self, _context: AuthenticatedRequestContext<'_>) -> AuthorizationDecision {
        AuthorizationDecision::Allow
    }
}

async fn dispatch(behavior: StoreBehavior, state: Arc<State>, name: &'static str) -> EmbeddedDispatchResult {
    let owner = RuntimeOwner::plan(RuntimeConfig::server_default(name))
        .expect("test runtime configuration is valid")
        .build()
        .expect("structured Reply runtime");
    let context = owner.root_context().component(
        rocketmq_runtime::ScopeId::try_new(format!("{name}.request"))
            .expect("the request scope has a fixed nonblank suffix"),
    );
    let dispatcher = Arc::new(AuthorizedCommandDispatcher::new(
        ReplyProbeProcessor { behavior, state },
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
        Principal::new("structured-reply-test"),
    );
    let outcome = harness
        .dispatch(
            None,
            RemotingCommand::create_remoting_command(RequestCode::SendReplyMessage).set_opaque(OPAQUE),
        )
        .await
        .expect("structured Reply dispatch");
    drop(harness);
    drop(context);
    assert!(owner.shutdown_tasks().await.is_healthy());
    assert!(owner.shutdown_background().is_healthy());
    outcome
}

#[tokio::test]
async fn structured_reply_store_leaf_preserves_push_hook_metadata_and_error_visibility() {
    let success = State::new();
    let EmbeddedDispatchResult::Reply(success_plan) =
        dispatch(StoreBehavior::Success, Arc::clone(&success), "structured-reply-success").await
    else {
        panic!("successful Reply store must return one reply")
    };
    assert_eq!(success_plan.response_code(), ProtocolResponseCode::Success as i32);
    assert_eq!(
        success.events.lock().as_slice(),
        [
            "before_hook",
            "push_completed",
            "store_entered",
            "after_hook",
            "write_observed"
        ]
    );
    assert_eq!(
        success.built.lock().as_ref(),
        Some(&BuiltReply {
            opaque: OPAQUE,
            code: ProtocolResponseCode::Success as i32,
            remark: None,
            region: Some("region-r".to_string()),
            trace: Some("true".to_string()),
            msg_id: "RID-9838".to_string(),
            queue_id: 5,
            queue_offset: 0,
        })
    );
    drop(success_plan);

    let failed = State::new();
    let EmbeddedDispatchResult::Reply(error_plan) =
        dispatch(StoreBehavior::Error, Arc::clone(&failed), "structured-reply-error").await
    else {
        panic!("failed Reply store must return one visible reply")
    };
    assert_eq!(error_plan.response_code(), ProtocolResponseCode::SystemError as i32);
    {
        let built = failed.built.lock();
        let built = built.as_ref().expect("Reply store error response built");
        assert_eq!(error_plan.response_code(), built.code);
        assert_eq!(built.opaque, OPAQUE);
        assert_eq!(built.remark.as_deref(), Some("Storage is unavailable"));
    }
    assert_eq!(
        failed.events.lock().as_slice(),
        [
            "before_hook",
            "push_completed",
            "store_entered",
            "after_hook",
            "write_observed"
        ]
    );
}

#[tokio::test]
async fn reply_push_rejects_overflow_before_transmitting_to_the_client_session() {
    let mut port = ProbePushPort::new(PushBehavior::Success, State::new());
    let mut message = push_message();
    let padding = usize::from(u16::MAX) - message.message_properties().as_wire().unwrap().encoded_len() - 5;
    message.put_property("pad".into(), "x".repeat(padding).into());
    let result = push_reply_message(
        &mut port,
        ([127, 0, 0, 1], 18080).into(),
        ([127, 0, 0, 1], 10911).into(),
        &push_header(),
        &mut message,
    )
    .await;
    assert!(matches!(result, Err(rocketmq_model::message::PropertyError::TooLong)));
    assert!(port.calls.lock().is_empty());
    assert_eq!(
        message.message_properties().as_wire().unwrap().encoded_len(),
        usize::from(u16::MAX)
    );
}

#[tokio::test]
async fn successful_reply_push_and_commit_log_store_the_same_final_properties() {
    use crate::broker_runtime::BrokerRuntime;
    use rocketmq_protocol::common::message::message_decoder;
    use rocketmq_store::BrokerReadStore;

    let runtime = BrokerRuntime::new_commit_log_readback_test("successful-reply-properties").await;
    let admin = runtime.admin_runtime_for_test();
    let mut port = ProbePushPort::new(PushBehavior::Success, State::new());
    let header = push_header();
    let mut message = push_message();
    message.set_topic(header.topic.clone());
    for (key, value) in [
        ("OrderId", "A-17"),
        (MessageConst::PROPERTY_MSG_REGION, "reply-region"),
        (MessageConst::PROPERTY_TRACE_SWITCH, "true"),
    ] {
        message.put_property(key.into(), value.into());
    }
    let push = push_reply_message(
        &mut port,
        "127.0.0.1:18080".parse().unwrap(),
        "127.0.0.1:10911".parse().unwrap(),
        &header,
        &mut message,
    )
    .await
    .unwrap();
    assert!(push.success);
    let encoded = CheetahString::from_slice(port.calls.lock()[0].properties.as_deref().unwrap());
    let sent = message_decoder::string_to_message_properties(Some(&encoded));
    assert_eq!(sent.get("OrderId").unwrap(), "A-17");
    assert_eq!(sent.get(MessageConst::PROPERTY_MSG_REGION).unwrap(), "reply-region");
    assert_eq!(sent.get(MessageConst::PROPERTY_TRACE_SWITCH).unwrap(), "true");
    assert!(
        sent.get(MessageConst::PROPERTY_PUSH_REPLY_TIME)
            .unwrap()
            .parse::<u64>()
            .unwrap()
            > 0
    );

    let append = rocketmq_store::append::AppendMessage::from_request(
        message,
        rocketmq_store::append::AppendMetadata {
            queue_id: header.queue_id,
            ..Default::default()
        },
    )
    .unwrap();
    let append = admin.put_message(append).await.unwrap();
    let offset = append.append_message_result().unwrap().wrote_offset;
    let stored = admin
        .message_store()
        .unwrap()
        .look_stored_message_by_offset(offset)
        .unwrap();
    assert_eq!(stored.properties.iter().count(), sent.len());
    for (key, value) in &sent {
        assert_eq!(stored.property(key), Some(value.as_str()));
    }
    assert_eq!(stored.body().unwrap().as_ref(), b"reply-body");
    drop(admin);
    runtime.finish_commit_log_readback_test().await;
}

#[tokio::test]
async fn reply_push_capability_covers_success_missing_channel_non_success_and_call_error() {
    let cases = [
        (PushBehavior::Success, true, ""),
        (
            PushBehavior::MissingChannel,
            false,
            "push reply message fail, session of <reply-client> not found.",
        ),
        (
            PushBehavior::NonSuccess,
            false,
            "push reply message to reply-clientfail.",
        ),
        (
            PushBehavior::CallError,
            false,
            "push reply message to reply-clientfail.",
        ),
    ];

    for (behavior, expected_success, expected_remark) in cases {
        let state = State::new();
        let mut port = ProbePushPort::new(behavior, state);
        let calls = Arc::clone(&port.calls);
        let mut message = push_message();
        let result = push_reply_message(
            &mut port,
            "127.0.0.1:18080".parse::<SocketAddr>().expect("inbound peer"),
            "127.0.0.1:10911".parse::<SocketAddr>().expect("store host"),
            &push_header(),
            &mut message,
        )
        .await
        .expect("representable reply properties");

        assert_eq!(result.success, expected_success);
        assert_eq!(result.remark, expected_remark);
        let calls = calls.lock();
        if matches!(behavior, PushBehavior::MissingChannel) {
            assert!(calls.is_empty());
            assert!(
                message
                    .property(&CheetahString::from_static_str(MessageConst::PROPERTY_PUSH_REPLY_TIME))
                    .is_none(),
                "missing-channel compatibility must not mutate the message before optional storage"
            );
            continue;
        }
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].sender_id, "reply-client");
        assert_eq!(calls[0].born_host, "127.0.0.1:18080");
        assert_eq!(calls[0].store_host, "127.0.0.1:10911");
        assert_eq!(calls[0].topic, "reply-topic");
        assert_eq!(calls[0].body.as_deref(), Some(b"reply-body".as_slice()));
        assert_eq!(
            calls[0].timeout_millis,
            super::PUSH_REPLY_MESSAGE_TO_CLIENT_TIMEOUT_MILLIS
        );
        assert!(
            calls[0]
                .properties
                .as_deref()
                .is_some_and(|properties| properties.contains(MessageConst::PROPERTY_PUSH_REPLY_TIME)),
            "push timestamp must be captured before the capability call"
        );
    }
}
