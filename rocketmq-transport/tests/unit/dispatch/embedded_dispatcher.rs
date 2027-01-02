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

use std::net::IpAddr;
use std::net::Ipv4Addr;
use std::net::SocketAddr;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;
use std::time::Instant;

use bytes::Bytes;
use rocketmq_protocol::protocol::remoting_command::RemotingCommand;
use rocketmq_runtime::ChildServiceContext;
use rocketmq_runtime::RuntimeConfig;
use rocketmq_runtime::RuntimeOwner;
use rocketmq_security_api::AuthenticatedRequestContext;
use rocketmq_security_api::AuthorizationDecision;
use rocketmq_security_api::AuthorizationDenial;
use rocketmq_security_api::Principal;
use rocketmq_security_api::RequestPolicy;

use super::*;
use crate::admission::AdmissionController;
use crate::admission::AdmissionLimits;
use crate::admission::AdmissionResource;
use crate::admission::AdmissionScope;
use crate::admission::ResourceLimit;
use crate::contract::TransportContractViolation;
use crate::dispatch::AuthenticationState;
use crate::dispatch::DeferredResponderTakeResult;
use crate::dispatch::ProtocolNoResponseReason;
use crate::dispatch::RemotingRequest;
use crate::dispatch::RequestMeta;
use crate::dispatch::RequestOrigin;
use crate::dispatch::ResponseAction;
use crate::dispatch::ResponseBody;
use crate::dispatch::ResponseCompletionResult;
use crate::dispatch::ResponseDisposition;
use crate::error::TransportError;
use crate::runtime::processor::RejectRequestDecision;
use crate::runtime::processor::ResponseDeliveryEvent;
use crate::runtime::processor::ResponseWriteObservation;
use crate::security::TransportSecurity;

fn assert_dispatch_error(error: TransportError) {
    assert_eq!(error.code(), rocketmq_error::TRANSPORT_DISPATCH_FAILED.code());
    assert!(std::error::Error::source(&error).is_some());
}

fn assert_dispatch_contract(error: &TransportError, expected: TransportContractViolation) {
    let dispatch_error = std::error::Error::source(error)
        .and_then(|source| source.downcast_ref::<EmbeddedDispatchError>())
        .expect("transport facade retains the private embedded dispatch source");
    let contract = std::error::Error::source(dispatch_error)
        .and_then(|source| source.downcast_ref::<TransportContractViolation>())
        .expect("embedded dispatch source retains the canonical contract");
    assert_eq!(contract, &expected);
}
#[path = "embedded_dispatcher/lifecycle.rs"]
mod lifecycle;
#[path = "embedded_dispatcher/ownership.rs"]
mod ownership;
#[path = "embedded_dispatcher/policy.rs"]
mod policy;
#[path = "embedded_dispatcher/terminal_wait.rs"]
mod terminal_wait;
use policy::DenyPolicy;

#[derive(Clone, Copy)]
enum Behavior {
    Reply,
    Reject,
    Error,
    NoReply,
    Deferred,
    UnclaimedDeferred,
    ForgedDeferred,
    OneWayNoReply,
    CrossRequestDeferred,
    CrossRequestNoReply,
    Wait,
}

#[derive(Default)]
struct ProcessorState {
    clones: AtomicUsize,
    orderings: AtomicUsize,
    rejects: AtomicUsize,
    processes: AtomicUsize,
    request_body_pointer: Mutex<Option<usize>>,
    facts: Mutex<Vec<(bool, bool, String)>>,
    client_addrs: Mutex<Vec<Option<SocketAddr>>>,
    observations: Mutex<Vec<ResponseWriteObservation>>,
    entered: tokio::sync::Notify,
    resume: tokio::sync::Notify,
}

struct TestProcessor {
    behavior: Behavior,
    state: Arc<ProcessorState>,
    response: Bytes,
}

impl TestProcessor {
    fn new(behavior: Behavior) -> (Self, Arc<ProcessorState>, usize) {
        let state = Arc::new(ProcessorState::default());
        let response = Bytes::from_static(b"channel-free embedded response");
        let response_pointer = response.as_ptr() as usize;
        (
            Self {
                behavior,
                state: Arc::clone(&state),
                response,
            },
            state,
            response_pointer,
        )
    }
}

impl Clone for TestProcessor {
    fn clone(&self) -> Self {
        self.state.clones.fetch_add(1, Ordering::SeqCst);
        Self {
            behavior: self.behavior,
            state: Arc::clone(&self.state),
            response: self.response.clone(),
        }
    }
}

impl RequestProcessor for TestProcessor {
    async fn process(&mut self, request: &mut RemotingRequest) -> Result<ResponseAction, rocketmq_error::SharedError> {
        self.state.processes.fetch_add(1, Ordering::SeqCst);
        *self.state.request_body_pointer.lock().expect("request pointer lock") =
            request.command().body().map(|body| body.as_ptr() as usize);
        let embedded = matches!(
            request.origin(),
            RequestOrigin::Embedded {
                caller: EmbeddedCaller::BrokerProxy,
                ..
            }
        );
        let client_addr = match request.origin() {
            RequestOrigin::Embedded { client_addr, .. } => *client_addr,
            _ => None,
        };
        self.state
            .client_addrs
            .lock()
            .expect("client address lock")
            .push(client_addr);
        let embedded_session = matches!(request.session(), crate::session_view::SessionView::Embedded { .. });
        let principal = match request.authentication() {
            AuthenticationState::Authenticated(principal, ..) => principal.id().to_owned(),
            AuthenticationState::Anonymous | AuthenticationState::SecurityDisabled => "missing".to_owned(),
        };
        self.state
            .facts
            .lock()
            .expect("facts lock")
            .push((embedded, embedded_session, principal));
        if matches!(self.behavior, Behavior::Wait) {
            self.state.entered.notify_one();
            self.state.resume.notified().await;
        }
        match self.behavior {
            Behavior::Reply | Behavior::Reject | Behavior::Wait => {
                request.command_mut().set_code_ref(999_001);
                request.command_mut().set_opaque_mut(-900);
                Ok(ResponseAction::Reply(
                    RemotingResponse::bytes(
                        RemotingCommand::create_response_command_with_code(71).set_opaque(-777),
                        self.response.clone(),
                    )
                    .expect("remoting response"),
                ))
            }
            Behavior::Error => Err(crate::error_helpers::argument_invalid()),
            Behavior::NoReply => Ok(ResponseAction::NoReply(
                request
                    .protocol_no_response(ProtocolNoResponseReason::CallbackHandled)
                    .map_err(|_| crate::error_helpers::argument_invalid())?,
            )),
            Behavior::Deferred => {
                assert!(matches!(
                    request.take_deferred_responder(),
                    DeferredResponderTakeResult::Unavailable
                ));
                Ok(ResponseAction::Reply(
                    RemotingResponse::bytes(
                        RemotingCommand::create_response_command_with_code(71).set_opaque(-777),
                        self.response.clone(),
                    )
                    .expect("remoting response"),
                ))
            }
            Behavior::UnclaimedDeferred | Behavior::ForgedDeferred => Ok(ResponseAction::Deferred(
                crate::dispatch::DeferredRegistration::for_test(request.original_identity().request_id()),
            )),
            Behavior::OneWayNoReply => Ok(ResponseAction::NoReply(crate::dispatch::ProtocolNoResponse::for_test(
                request.original_identity().request_id(),
                request.original_identity().original_code(),
                ProtocolNoResponseReason::CallbackHandled,
            ))),
            Behavior::CrossRequestDeferred => Ok(ResponseAction::Deferred(
                crate::dispatch::DeferredRegistration::for_test(
                    crate::dispatch::RequestId::real(9_999_991, 1).expect("foreign request id"),
                ),
            )),
            Behavior::CrossRequestNoReply => {
                Ok(ResponseAction::NoReply(crate::dispatch::ProtocolNoResponse::for_test(
                    crate::dispatch::RequestId::real(9_999_992, 1).expect("foreign request id"),
                    request.original_identity().original_code(),
                    ProtocolNoResponseReason::CallbackHandled,
                )))
            }
        }
    }

    fn reject_request(&self, _code: i32) -> RejectRequestDecision {
        self.state.rejects.fetch_add(1, Ordering::SeqCst);
        if matches!(self.behavior, Behavior::Reject) {
            RejectRequestDecision::Reject(
                RemotingResponse::bytes(
                    RemotingCommand::create_response_command_with_code(73).set_opaque(-778),
                    self.response.clone(),
                )
                .expect("rejection plan"),
            )
        } else {
            RejectRequestDecision::Proceed
        }
    }

    fn request_ordering(
        &self,
        ingress: crate::dispatch::IngressRequestView<'_>,
    ) -> crate::request_ordering::RequestOrdering {
        self.state.orderings.fetch_add(1, Ordering::SeqCst);
        assert_eq!(ingress.original_identity().original_code(), 39);
        crate::request_ordering::RequestOrdering::Concurrent
    }

    fn observe_response(&self, observation: crate::runtime::processor::ResponseObservation) {
        if let Some(write) = observation.write_projection() {
            self.state.observations.lock().expect("observation lock").push(write);
        }
    }
}

struct EmbeddedFixture {
    runtime: RuntimeOwner,
    _service: ChildServiceContext,
    task_group: rocketmq_runtime::TaskGroup,
}

struct AllowPolicy;

impl RequestPolicy for AllowPolicy {
    fn evaluate_authenticated(&self, _context: AuthenticatedRequestContext<'_>) -> AuthorizationDecision {
        AuthorizationDecision::Allow
    }
}

impl EmbeddedFixture {
    fn new(name: &'static str) -> Self {
        let runtime = RuntimeOwner::plan(RuntimeConfig::server_default(name))
            .expect("test runtime configuration is valid")
            .build()
            .expect("embedded test runtime owner");
        let service = runtime.root_context().component(name);
        let task_group = service.task_group().clone();
        Self {
            runtime,
            _service: service,
            task_group,
        }
    }

    fn dispatcher(
        &self,
        processor: TestProcessor,
        admission: Arc<AdmissionController>,
    ) -> AuthorizedCommandDispatcher<TestProcessor> {
        AuthorizedCommandDispatcher::new(
            processor,
            Vec::new(),
            Arc::new(TransportSecurity::secure_enforced(Some(Arc::new(AllowPolicy)), None)),
            admission,
        )
    }

    async fn shutdown(self) {
        self.runtime
            .shutdown_tasks()
            .await
            .assert_no_task_leak()
            .expect("embedded fixture tasks must drain");
    }
}

fn request(one_way: bool) -> (RemotingCommand, usize) {
    let body = Bytes::from_static(b"embedded request storage");
    let pointer = body.as_ptr() as usize;
    let mut command = RemotingCommand::create_remoting_command(39)
        .set_opaque(811)
        .set_body(body);
    if one_way {
        command.mark_oneway_rpc_ref();
    }
    (command, pointer)
}

#[tokio::test]
async fn public_reply_is_channel_free_zero_copy_bound_and_observed_once_after_one_admitted_clone() {
    let fixture = EmbeddedFixture::new("embedded-reply");
    let (processor, state, response_pointer) = TestProcessor::new(Behavior::Reply);
    let dispatcher = fixture.dispatcher(
        processor,
        Arc::new(AdmissionController::new(AdmissionLimits::default())),
    );
    let (command, request_pointer) = request(false);

    let outcome = dispatcher
        .dispatch_embedded(&fixture.task_group, Principal::new("broker-proxy"), None, command)
        .await
        .expect("embedded reply");
    let EmbeddedDispatchResult::Reply(plan) = outcome else {
        panic!("expected embedded reply")
    };
    let ResponseBody::Bytes(body) = plan.test_body() else {
        panic!("expected contiguous response body")
    };

    assert_eq!(body.as_ptr() as usize, response_pointer);
    assert_eq!(plan.test_head().opaque(), 811);
    assert!(plan.test_head().is_response_type());
    assert_eq!(state.clones.load(Ordering::SeqCst), 1);
    assert_eq!(state.orderings.load(Ordering::SeqCst), 1);
    assert_eq!(state.rejects.load(Ordering::SeqCst), 1);
    assert_eq!(state.processes.load(Ordering::SeqCst), 1);
    assert_eq!(
        *state.request_body_pointer.lock().expect("request pointer lock"),
        Some(request_pointer)
    );
    assert_eq!(
        state.facts.lock().expect("facts lock").as_slice(),
        [(true, true, "broker-proxy".to_owned())]
    );
    {
        let observations = state.observations.lock().expect("observation lock");
        assert_eq!(observations.len(), 1);
        let ResponseDeliveryEvent::DeliveryCompleted(receipt) = observations[0].event() else {
            panic!("local remoting response must be accepted")
        };
        assert_eq!(receipt.disposition(), ResponseDisposition::InProcessAccepted);
        assert_eq!(
            observations[0].path(),
            crate::runtime::processor::ResponseWritePath::Inline
        );
    }
    fixture.shutdown().await;
}

#[tokio::test]
async fn embedded_client_address_reaches_the_processor_only_from_the_trusted_argument() {
    let fixture = EmbeddedFixture::new("embedded-client-address");
    let (processor, state, _) = TestProcessor::new(Behavior::Reply);
    let dispatcher = fixture.dispatcher(
        processor,
        Arc::new(AdmissionController::new(AdmissionLimits::default())),
    );
    let client_addr = "198.51.100.31:50212"
        .parse::<SocketAddr>()
        .expect("client address parses");
    let (mut forged, _) = request(false);
    forged.add_ext_field("clientAddr", "203.0.113.9:1");
    forged.add_ext_field("bornHost", "203.0.113.9:1");

    for (command, client) in [(forged, None), (request(false).0, Some(client_addr))] {
        let outcome = dispatcher
            .dispatch_embedded_wait_response_for_client(
                &fixture.task_group,
                Principal::new("broker-proxy"),
                client,
                None,
                command,
            )
            .await
            .expect("embedded reply");
        assert!(matches!(outcome, EmbeddedDispatchResult::Reply(_)));
    }
    let outcome = dispatcher
        .dispatch_embedded(
            &fixture.task_group,
            Principal::new("broker-proxy"),
            None,
            request(false).0,
        )
        .await
        .expect("embedded reply");
    assert!(matches!(outcome, EmbeddedDispatchResult::Reply(_)));

    assert_eq!(
        state.client_addrs.lock().expect("client address lock").as_slice(),
        [None, Some(client_addr), None],
        "only the caller argument sets the client address; headers never do"
    );
    assert!(state
        .facts
        .lock()
        .expect("facts lock")
        .iter()
        .all(|(embedded, embedded_session, _)| *embedded && *embedded_session));
    fixture.shutdown().await;
}

#[tokio::test]
async fn one_way_discards_processor_rejection_and_error_plans_before_binding_without_observation() {
    for behavior in [Behavior::Reply, Behavior::Reject, Behavior::Error] {
        let fixture = EmbeddedFixture::new("embedded-oneway");
        let (processor, state, _) = TestProcessor::new(behavior);
        let dispatcher = fixture.dispatcher(
            processor,
            Arc::new(AdmissionController::new(AdmissionLimits::default())),
        );
        let (command, _) = request(true);

        let outcome = dispatcher
            .dispatch_embedded(&fixture.task_group, Principal::new("broker-proxy"), None, command)
            .await
            .expect("one-way terminal outcome");
        assert!(matches!(outcome, EmbeddedDispatchResult::OneWay { .. }));
        assert!(state.observations.lock().expect("observation lock").is_empty());
        let failures = dispatcher.core.reported_failure_categories();
        if matches!(behavior, Behavior::Error) {
            assert_eq!(failures, ["processor_error"]);
        } else {
            assert!(failures.is_empty());
        }
        fixture.shutdown().await;
    }
}

#[tokio::test]
async fn non_oneway_processor_error_is_observed_without_terminal_failure_reporting() {
    let fixture = EmbeddedFixture::new("embedded-processor-error-response");
    let (processor, state, _) = TestProcessor::new(Behavior::Error);
    let dispatcher = fixture.dispatcher(
        processor,
        Arc::new(AdmissionController::new(AdmissionLimits::default())),
    );

    let dispatch_result_on_processor_error = dispatcher
        .dispatch_embedded(
            &fixture.task_group,
            Principal::new("broker-proxy"),
            None,
            request(false).0,
        )
        .await
        .expect("processor error response must use the local plan handoff");
    assert!(matches!(
        dispatch_result_on_processor_error,
        EmbeddedDispatchResult::Reply(_)
    ));
    assert!(dispatcher.core.reported_failure_categories().is_empty());
    {
        let observations = state.observations.lock().expect("observation lock");
        assert_eq!(observations.len(), 1);
        assert!(matches!(
            observations[0].event(),
            ResponseDeliveryEvent::DeliveryCompleted(_)
        ));
    }
    fixture.shutdown().await;
}

#[tokio::test]
async fn one_way_discards_pre_admission_deadline_security_and_admission_plans_without_observation() {
    let fixture = EmbeddedFixture::new("embedded-pre-oneway");

    let (processor, deadline_state, _) = TestProcessor::new(Behavior::Reply);
    let deadline_dispatcher = fixture.dispatcher(
        processor,
        Arc::new(AdmissionController::new(AdmissionLimits::default())),
    );
    let one_way_result_on_expired_deadline = deadline_dispatcher
        .dispatch_embedded(
            &fixture.task_group,
            Principal::new("broker-proxy"),
            Some(RequestDeadline::after(Duration::ZERO)),
            request(true).0,
        )
        .await
        .expect("one-way pre-admission deadline");
    assert!(matches!(
        one_way_result_on_expired_deadline,
        EmbeddedDispatchResult::OneWay { .. }
    ));
    assert_eq!(deadline_state.clones.load(Ordering::SeqCst), 0);
    assert!(deadline_state.observations.lock().expect("observation lock").is_empty());

    let (processor, security_state, _) = TestProcessor::new(Behavior::Reply);
    let deny = Arc::new(DenyPolicy {
        evaluations: AtomicUsize::new(0),
        peerless: AtomicUsize::new(0),
    });
    let security_dispatcher = AuthorizedCommandDispatcher::new(
        processor,
        Vec::new(),
        Arc::new(TransportSecurity::secure_enforced(Some(deny), None)),
        Arc::new(AdmissionController::new(AdmissionLimits::default())),
    );
    let one_way_result_on_access_denial = security_dispatcher
        .dispatch_embedded(
            &fixture.task_group,
            Principal::new("broker-proxy"),
            None,
            request(true).0,
        )
        .await
        .expect("one-way security denial");
    assert!(matches!(
        one_way_result_on_access_denial,
        EmbeddedDispatchResult::OneWay { .. }
    ));
    assert_eq!(security_state.clones.load(Ordering::SeqCst), 0);
    assert!(security_state.observations.lock().expect("observation lock").is_empty());

    let limits = AdmissionLimits {
        per_ip: ResourceLimit { count: 1, bytes: 1024 },
        per_session: ResourceLimit { count: 1, bytes: 1024 },
        control_reserve: ResourceLimit { count: 0, bytes: 0 },
        ..AdmissionLimits::default()
    };
    let admission = Arc::new(AdmissionController::new(limits));
    let held_scope = admission
        .prepare_embedded_scope(EmbeddedCaller::BrokerProxy, 9_002)
        .expect("typed embedded scope");
    let held = held_scope
        .try_acquire(AdmissionResource::Queued, 128, AdmissionClass::Data)
        .expect("hold embedded caller queue");
    let (processor, admission_state, _) = TestProcessor::new(Behavior::Reply);
    let admission_dispatcher = fixture.dispatcher(processor, admission);
    let one_way_result_on_queue_rejection = admission_dispatcher
        .dispatch_embedded(
            &fixture.task_group,
            Principal::new("broker-proxy"),
            None,
            request(true).0,
        )
        .await
        .expect("one-way admission rejection");
    assert!(matches!(
        one_way_result_on_queue_rejection,
        EmbeddedDispatchResult::OneWay { .. }
    ));
    assert_eq!(admission_state.clones.load(Ordering::SeqCst), 0);
    assert!(admission_state
        .observations
        .lock()
        .expect("observation lock")
        .is_empty());
    drop(held);
    fixture.shutdown().await;
}

#[tokio::test]
async fn expired_reply_maps_once_to_deadline_with_one_failed_observation() {
    let fixture = EmbeddedFixture::new("embedded-deadline-error");
    let (processor, state, _) = TestProcessor::new(Behavior::Reply);
    let dispatcher = fixture.dispatcher(
        processor,
        Arc::new(AdmissionController::new(AdmissionLimits::default())),
    );
    let outcome = dispatcher
        .dispatch_embedded(
            &fixture.task_group,
            Principal::new("broker-proxy"),
            Some(RequestDeadline::after(Duration::ZERO)),
            request(false).0,
        )
        .await
        .expect("expired reply handoff is a normal deadline outcome");
    assert!(matches!(outcome, EmbeddedDispatchResult::DeadlineExceeded));
    {
        let observations = state.observations.lock().expect("observation lock");
        assert_eq!(observations.len(), 1);
        assert!(matches!(
            observations[0].event(),
            ResponseDeliveryEvent::Failed {
                completion: Some(ResponseCompletionResult::DeadlineExpired),
                progress: Some(crate::dispatch::WriteProgress::NotStarted),
            }
        ));
    }
    fixture.shutdown().await;
}

#[tokio::test]
async fn embedded_deferred_take_is_unavailable_while_protocol_no_reply_stays_observation_free() {
    for (behavior, code) in [(Behavior::Deferred, 39), (Behavior::NoReply, 39)] {
        let fixture = EmbeddedFixture::new("embedded-affine-outcomes");
        let (processor, state, _) = TestProcessor::new(behavior);
        let dispatcher = fixture.dispatcher(
            processor,
            Arc::new(AdmissionController::new(AdmissionLimits::default())),
        );
        let command = RemotingCommand::create_remoting_command(code).set_opaque(812);
        let outcome = dispatcher
            .dispatch_embedded(&fixture.task_group, Principal::new("broker-proxy"), None, command)
            .await
            .expect("affine embedded outcome");
        match behavior {
            Behavior::Deferred => assert!(matches!(outcome, EmbeddedDispatchResult::Reply(_))),
            Behavior::NoReply => assert!(matches!(
                outcome,
                EmbeddedDispatchResult::NoReply {
                    reason: ProtocolNoResponseReason::CallbackHandled,
                    ..
                }
            )),
            Behavior::Reply
            | Behavior::Reject
            | Behavior::Error
            | Behavior::Wait
            | Behavior::UnclaimedDeferred
            | Behavior::ForgedDeferred
            | Behavior::OneWayNoReply
            | Behavior::CrossRequestDeferred
            | Behavior::CrossRequestNoReply => unreachable!(),
        }
        {
            let observations = state.observations.lock().expect("observation lock");
            assert_eq!(observations.len(), usize::from(matches!(behavior, Behavior::Deferred)));
        }
        fixture.shutdown().await;
    }
}

#[tokio::test]
async fn malformed_request_and_affine_handler_contracts_map_to_the_dispatch_descriptor() {
    let fixture = EmbeddedFixture::new("embedded-contract-errors");

    let (processor, state, _) = TestProcessor::new(Behavior::UnclaimedDeferred);
    let dispatcher = fixture.dispatcher(
        processor,
        Arc::new(AdmissionController::new(AdmissionLimits::default())),
    );
    let error = dispatcher
        .dispatch_embedded(
            &fixture.task_group,
            Principal::new("broker-proxy"),
            None,
            request(false).0,
        )
        .await
        .expect_err("unclaimed deferred proof must fail");
    assert_dispatch_error(error);
    assert!(state.observations.lock().expect("observation lock").is_empty());

    let (processor, state, _) = TestProcessor::new(Behavior::ForgedDeferred);
    let dispatcher = fixture.dispatcher(
        processor,
        Arc::new(AdmissionController::new(AdmissionLimits::default())),
    );
    let error = dispatcher
        .dispatch_embedded(
            &fixture.task_group,
            Principal::new("broker-proxy"),
            None,
            request(true).0,
        )
        .await
        .expect_err("one-way deferred proof must fail");
    assert_dispatch_contract(&error, TransportContractViolation::OneWayDeferredHandlerOutcome);
    assert_dispatch_error(error);
    assert!(state.observations.lock().expect("observation lock").is_empty());

    let (processor, state, _) = TestProcessor::new(Behavior::OneWayNoReply);
    let dispatcher = fixture.dispatcher(
        processor,
        Arc::new(AdmissionController::new(AdmissionLimits::default())),
    );
    let error = dispatcher
        .dispatch_embedded(
            &fixture.task_group,
            Principal::new("broker-proxy"),
            None,
            request(true).0,
        )
        .await
        .expect_err("one-way no-reply proof must fail");
    assert_dispatch_contract(&error, TransportContractViolation::OneWayNoReplyHandlerOutcome);
    assert_dispatch_error(error);
    assert!(state.observations.lock().expect("observation lock").is_empty());

    for behavior in [Behavior::CrossRequestDeferred, Behavior::CrossRequestNoReply] {
        let (processor, state, _) = TestProcessor::new(behavior);
        let dispatcher = fixture.dispatcher(
            processor,
            Arc::new(AdmissionController::new(AdmissionLimits::default())),
        );
        let error = dispatcher
            .dispatch_embedded(
                &fixture.task_group,
                Principal::new("broker-proxy"),
                None,
                request(true).0,
            )
            .await
            .expect_err("cross-request one-way proof must fail closed");
        assert_dispatch_error(error);
        assert_eq!(state.processes.load(Ordering::SeqCst), 1);
        assert!(state.observations.lock().expect("observation lock").is_empty());
    }

    let (processor, state, _) = TestProcessor::new(Behavior::Reply);
    let dispatcher = fixture.dispatcher(
        processor,
        Arc::new(AdmissionController::new(AdmissionLimits::default())),
    );
    let error = dispatcher
        .dispatch_embedded(
            &fixture.task_group,
            Principal::new("broker-proxy"),
            None,
            RemotingCommand::create_response_command_with_code(39).set_opaque(811),
        )
        .await
        .expect_err("response-shaped ingress must fail request construction");
    assert_dispatch_error(error);
    assert_eq!(state.processes.load(Ordering::SeqCst), 0);
    fixture.shutdown().await;
}

#[tokio::test]
async fn embedded_admission_rejection_uses_typed_caller_scope_without_processor_clone() {
    let fixture = EmbeddedFixture::new("embedded-admission");
    let limits = AdmissionLimits {
        per_ip: ResourceLimit { count: 1, bytes: 1024 },
        per_session: ResourceLimit { count: 1, bytes: 1024 },
        control_reserve: ResourceLimit { count: 0, bytes: 0 },
        ..AdmissionLimits::default()
    };
    let admission = Arc::new(AdmissionController::new(limits));
    let held_scope = admission
        .prepare_embedded_scope(EmbeddedCaller::BrokerProxy, 9_001)
        .expect("typed embedded scope");
    let held = held_scope
        .try_acquire(AdmissionResource::Queued, 128, AdmissionClass::Data)
        .expect("hold caller-scoped queue capacity");
    let (processor, state, _) = TestProcessor::new(Behavior::Reply);
    let dispatcher = fixture.dispatcher(processor, Arc::clone(&admission));

    let dispatch_result_on_admission_rejection = dispatcher
        .dispatch_embedded(
            &fixture.task_group,
            Principal::new("broker-proxy"),
            None,
            request(false).0,
        )
        .await
        .expect("reject policy returns a reply plan");
    let EmbeddedDispatchResult::Reply(plan) = dispatch_result_on_admission_rejection else {
        panic!("admission rejection must return an embedded reply")
    };
    assert_eq!(
        plan.response_code(),
        rocketmq_protocol::code::response_code::ResponseCode::SystemBusy.to_i32()
    );
    assert_eq!(state.clones.load(Ordering::SeqCst), 0);
    assert_eq!(state.processes.load(Ordering::SeqCst), 0);
    assert_eq!(state.observations.lock().expect("observation lock").len(), 1);
    drop(held);
    fixture.shutdown().await;
}

#[tokio::test]
async fn embedded_caller_admission_isolated_from_the_loopback_network_scope() {
    let fixture = EmbeddedFixture::new("embedded-admission-isolation");
    let limits = AdmissionLimits {
        per_ip: ResourceLimit { count: 1, bytes: 1024 },
        per_session: ResourceLimit { count: 1, bytes: 1024 },
        control_reserve: ResourceLimit { count: 0, bytes: 0 },
        ..AdmissionLimits::default()
    };
    let admission = Arc::new(AdmissionController::new(limits));
    let network_scope = admission
        .prepare_scope(AdmissionScope::new(IpAddr::V4(Ipv4Addr::LOCALHOST)).with_session(8_001))
        .expect("loopback network scope");
    let held_network = network_scope
        .try_acquire(AdmissionResource::Queued, 128, AdmissionClass::Data)
        .expect("hold network loopback capacity");
    let (processor, state, _) = TestProcessor::new(Behavior::Reply);
    let dispatcher = fixture.dispatcher(processor, Arc::clone(&admission));

    assert!(matches!(
        dispatcher
            .dispatch_embedded(
                &fixture.task_group,
                Principal::new("broker-proxy"),
                None,
                request(false).0
            )
            .await
            .expect("typed embedded capacity remains isolated"),
        EmbeddedDispatchResult::Reply(_)
    ));
    assert_eq!(state.clones.load(Ordering::SeqCst), 1);
    drop(held_network);
    fixture.shutdown().await;
}
