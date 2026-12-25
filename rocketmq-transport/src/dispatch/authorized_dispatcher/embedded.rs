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

//! Channel-free embedded dispatch through the explicit processor contract.

use std::net::SocketAddr;
use std::sync::atomic::AtomicU64;
use std::sync::Arc;
use std::time::Duration;
use std::time::Instant;

use super::admission_response;
use super::authorization_denied_response;
use super::deadline_response;
use super::request_code_resource;
use super::AuthorizedCommandDispatcher;
use super::AuthorizedDispatchSession;
use crate::admission::AdmissionClass;
use crate::admission::FullPolicy;
use crate::base::pending_request_table::materialize_and_estimate_remoting_command_retained_bytes;
use crate::deadline::RequestDeadline;
use crate::dispatch::remoting_request::RemotingRequestBuilder;
use crate::dispatch::remoting_request::RequestLifecycleProvenance;
use crate::dispatch::DeferredCommitErrorKind;
use crate::dispatch::DeferredSessionCleanupOwner;
use crate::dispatch::EmbeddedCaller;
use crate::dispatch::EmbeddedDispatchError;
use crate::dispatch::EmbeddedDispatchResult;
use crate::dispatch::EmbeddedResponseAction;
use crate::dispatch::ExplicitProcessor;
use crate::dispatch::InternalFailureOrigin;
use crate::dispatch::InternalProcessorCandidate;
use crate::dispatch::OriginalRequestIdentity;
use crate::dispatch::RemotingResponse;
use crate::dispatch::RequestContext;
use crate::dispatch::RequestControlView;
use crate::dispatch::RequestLifecycleState;
use crate::dispatch::ResponseCompletionResult;
use crate::dispatch::ResponseSink;
use crate::error::TransportError;
use crate::runtime::processor::RequestProcessor;
use crate::session_executor::SessionDispatchAttempt;
use crate::session_view::EmbeddedSessionRecord;
#[cfg(test)]
use rocketmq_protocol::code::response_code::ResponseCode;
use rocketmq_protocol::protocol::remoting_command::RemotingCommand;
use rocketmq_runtime::ShutdownDeadline;
use rocketmq_runtime::TaskGroup;
use rocketmq_security_api::Action;
use rocketmq_security_api::AuthorizationDecision;
use rocketmq_security_api::Principal;

#[path = "embedded/terminal.rs"]
mod terminal;
use terminal::terminal;
use terminal::EmbeddedTerminalSender;

type TerminalResult = Result<EmbeddedDispatchResult, EmbeddedDispatchError>;

impl<P> AuthorizedCommandDispatcher<P>
where
    P: RequestProcessor + Clone + Sync + 'static,
{
    /// Dispatches one command through the channel-free embedded boundary.
    ///
    /// The supplied principal is authoritative. Command headers cannot replace
    /// it, and embedded requests intentionally have no network peer.
    ///
    /// # Errors
    ///
    /// Returns a typed, redacted error when identity capture, security,
    /// admission, request construction, processor execution, response binding,
    /// in-process handoff, or lifecycle completion fails.
    pub async fn dispatch_embedded(
        &self,
        task_group: &TaskGroup,
        principal: Principal,
        deadline: Option<RequestDeadline>,
        command: RemotingCommand,
    ) -> Result<EmbeddedDispatchResult, TransportError> {
        converge_embedded_result(
            self.dispatch_embedded_inner(task_group, principal, None, deadline, command, false)
                .await,
        )
    }

    /// Dispatches one embedded command and resolves an accepted deferred
    /// response into its final in-process remoting response.
    ///
    /// This terminal form is intended for the Broker-owned local Proxy. It
    /// retains the embedded session and its deferred cleanup owner while the
    /// processor's registration is live, but waits only after the admitted
    /// processor future has returned and released its processor permit.
    ///
    /// # Errors
    ///
    /// Returns a typed, redacted error for the same boundary failures as
    /// [`Self::dispatch_embedded`], plus deferred response cancellation,
    /// deadline, session-close, or local handoff failure.
    pub async fn dispatch_embedded_wait_response(
        &self,
        task_group: &TaskGroup,
        principal: Principal,
        deadline: Option<RequestDeadline>,
        command: RemotingCommand,
    ) -> Result<EmbeddedDispatchResult, TransportError> {
        self.dispatch_embedded_wait_response_for_client(task_group, principal, None, deadline, command)
            .await
    }

    /// Dispatches one embedded command on behalf of an end client and
    /// resolves an accepted deferred response, like
    /// [`Self::dispatch_embedded_wait_response`].
    ///
    /// `client_addr` is the end-client address that the trusted caller
    /// observed at its own network ingress. It is recorded as the `client_addr`
    /// of [`RequestOrigin::Embedded`](crate::dispatch::RequestOrigin::Embedded),
    /// where processors may persist it (for example as a message born host).
    /// Like the principal it is authoritative: command headers cannot replace
    /// it, and it never becomes a network peer for authentication or
    /// authorization. Pass `None` when the command is not issued for a client.
    ///
    /// # Errors
    ///
    /// Returns the same typed, redacted errors as
    /// [`Self::dispatch_embedded_wait_response`].
    pub async fn dispatch_embedded_wait_response_for_client(
        &self,
        task_group: &TaskGroup,
        principal: Principal,
        client_addr: Option<SocketAddr>,
        deadline: Option<RequestDeadline>,
        command: RemotingCommand,
    ) -> Result<EmbeddedDispatchResult, TransportError> {
        converge_embedded_result(
            self.dispatch_embedded_inner(task_group, principal, client_addr, deadline, command, true)
                .await,
        )
    }

    async fn dispatch_embedded_inner(
        &self,
        task_group: &TaskGroup,
        principal: Principal,
        client_addr: Option<SocketAddr>,
        deadline: Option<RequestDeadline>,
        mut command: RemotingCommand,
        wait_for_deferred_response: bool,
    ) -> TerminalResult {
        let (terminal_sender, mut terminal_receiver) = terminal();
        let request_started = Instant::now();
        let (session_id, original) = match capture_identity(&command) {
            Some(identity) => identity,
            None => {
                let _ = terminal_sender.complete(Ok(EmbeddedDispatchResult::IdentityExhausted));
                return terminal_receiver.receive().await;
            }
        };
        let session_record = EmbeddedSessionRecord::new(session_id);
        let embedded_session_view = session_record.view();
        let deferred_cleanup =
            wait_for_deferred_response.then(|| DeferredSessionCleanupOwner::new(embedded_session_view.id()));
        let principal_for_security = principal.clone();
        let context = match RequestContext::try_embedded_for_client(
            EmbeddedCaller::BrokerProxy,
            Some(principal),
            client_addr,
            deadline,
        ) {
            Ok(context) => context,
            Err(_) => {
                let error = EmbeddedDispatchError::request_construction(
                    crate::contract::TransportContractViolation::MissingEmbeddedAuthentication,
                );
                let _ = terminal_sender.complete(Err(error));
                return terminal_receiver.receive().await;
            }
        };
        let retained_bytes = materialize_and_estimate_remoting_command_retained_bytes(&mut command);
        let lifecycle = RequestLifecycleProvenance::from_embedded_session(&session_record, task_group);
        let mut session_record = Some(session_record);
        let mut deferred_cleanup = deferred_cleanup;
        let builder = RemotingRequestBuilder::new(original, request_started, context, lifecycle, command);
        let ordering = self
            .core
            .explicit_processor()
            .embedded_request_ordering(builder.ingress_view());
        let control = builder.control().clone();
        terminal_receiver.attach_control(control, original.is_one_way());
        let mut admitted_session = None;
        let mut deferred_lifecycle = None;
        let mut deferred_receiver = None;

        if builder.deadline().is_some_and(RequestDeadline::is_expired) {
            match RemotingResponse::command(deadline_response(original.original_opaque())) {
                Ok(response) => {
                    complete_candidate(
                        self.core.explicit_processor(),
                        builder,
                        original,
                        request_started,
                        reply_candidate(response),
                        terminal_sender,
                    )
                    .await;
                }
                Err(error) => {
                    let _ = terminal_sender.complete(Err(EmbeddedDispatchError::response_construction(error)));
                }
            }
        } else if !matches!(
            self.boundary.security.authorize_embedded_for_dispatch(
                builder.command(),
                &principal_for_security,
                request_code_resource(original.original_code()),
                Action::Manage,
            ),
            Ok(AuthorizationDecision::Allow)
        ) {
            match RemotingResponse::command(authorization_denied_response().set_opaque(original.original_opaque())) {
                Ok(response) => {
                    complete_candidate(
                        self.core.explicit_processor(),
                        builder,
                        original,
                        request_started,
                        reply_candidate(response),
                        terminal_sender,
                    )
                    .await;
                }
                Err(error) => {
                    let _ = terminal_sender.complete(Err(EmbeddedDispatchError::response_construction(error)));
                }
            }
        } else {
            match self
                .boundary
                .admission
                .prepare_embedded_scope(EmbeddedCaller::BrokerProxy, session_id)
            {
                Ok(scope) => match self.boundary.session(task_group, scope) {
                    Ok(session) => {
                        let class = AdmissionClass::for_request_code(original.original_code());
                        let builder = if wait_for_deferred_response && !original.is_one_way() {
                            let (sink, receiver) = ResponseSink::local(builder.control().clone());
                            deferred_receiver = Some(receiver);
                            sink.local_deferred_seed_with_resume(
                                self.telemetry.clone(),
                                &embedded_session_view,
                                task_group,
                                ordering,
                                class,
                                session.executor.deferred_resume_executor(),
                            )
                            .map(|seed| {
                                let seed = match deferred_cleanup.as_ref() {
                                    Some(cleanup) => seed.with_session_cleanup(cleanup.registration()),
                                    None => seed,
                                };
                                builder.with_deferred_response_seed(seed)
                            })
                            .ok_or(crate::contract::TransportContractViolation::DeferredResponseOwnerMismatch)
                        } else {
                            Ok(builder)
                        };
                        match builder {
                            Ok(builder) => {
                                if wait_for_deferred_response {
                                    match (session_record.take(), deferred_cleanup.take()) {
                                        (Some(record), Some(cleanup)) => {
                                            deferred_lifecycle =
                                                Some(EmbeddedDeferredLifecycle::new(session, record, cleanup));
                                            if let Some(lifecycle) = deferred_lifecycle.as_ref() {
                                                self.admit_embedded(
                                                    lifecycle.session(),
                                                    builder,
                                                    ordering,
                                                    retained_bytes,
                                                    original,
                                                    request_started,
                                                    terminal_sender,
                                                    true,
                                                )
                                                .await;
                                            } else {
                                                let _ = terminal_sender
                                                    .complete(Ok(EmbeddedDispatchResult::CompletionClosed));
                                            }
                                        }
                                        _ => {
                                            let _ =
                                                terminal_sender.complete(Ok(EmbeddedDispatchResult::CompletionClosed));
                                        }
                                    }
                                } else {
                                    self.admit_embedded(
                                        &session,
                                        builder,
                                        ordering,
                                        retained_bytes,
                                        original,
                                        request_started,
                                        terminal_sender,
                                        false,
                                    )
                                    .await;
                                    admitted_session = Some(session);
                                }
                            }
                            Err(error) => {
                                let _ =
                                    terminal_sender.complete(Err(EmbeddedDispatchError::request_construction(error)));
                            }
                        }
                    }
                    Err(error) => {
                        let _ = terminal_sender.complete(Err(EmbeddedDispatchError::runtime(error)));
                    }
                },
                Err(error) => {
                    let _ = error;
                    let _ = terminal_sender.complete(Ok(EmbeddedDispatchResult::AdmissionRejected));
                }
            }
        }

        let initial_result = terminal_receiver.receive().await;
        let result = match initial_result {
            Ok(EmbeddedDispatchResult::Deferred { .. }) if wait_for_deferred_response => {
                match deferred_receiver.take() {
                    Some(receiver) => match receiver.receive().await {
                        Ok(response) => Ok(EmbeddedDispatchResult::Reply(response)),
                        Err(completion) => Ok(embedded_dispatch_result_from_completion(completion)),
                    },
                    None => Ok(EmbeddedDispatchResult::CompletionClosed),
                }
            }
            result => result,
        };
        if let Some(lifecycle) = deferred_lifecycle.as_mut() {
            lifecycle.close();
        }
        let session = deferred_lifecycle
            .as_ref()
            .map(EmbeddedDeferredLifecycle::session)
            .or(admitted_session.as_ref());
        if let Some(session) = session {
            session.begin_close();
            let drain_budget = deadline.map_or(Duration::from_secs(3), RequestDeadline::remaining);
            session
                .drain_until(ShutdownDeadline::after(drain_budget))
                .await
                .log_if_unhealthy();
        }
        drop(deferred_lifecycle);
        drop(session_record);
        result
    }

    async fn admit_embedded(
        &self,
        session: &AuthorizedDispatchSession,
        builder: RemotingRequestBuilder,
        ordering: crate::request_ordering::RequestOrdering,
        retained_bytes: usize,
        original: OriginalRequestIdentity,
        request_started: Instant,
        terminal_sender: EmbeddedTerminalSender,
        commit_deferred: bool,
    ) {
        let admitted_core = Arc::clone(&self.core);
        let rejected_core = Arc::clone(&self.core);
        let rejected_control = builder.control().clone();
        let delayed_rejected_control = rejected_control.clone();
        let rejected_original = original;
        let admitted_terminal = terminal_sender.clone();
        let rejected_terminal = terminal_sender.clone();
        match session.executor.try_execute(
            retained_bytes,
            AdmissionClass::for_request_code(original.original_code()),
            None,
            ordering,
            move |_operation| async move {
                let mut processor = admitted_core.clone_explicit_processor();
                let result = execute_admitted(
                    &admitted_core,
                    &mut processor,
                    builder,
                    original,
                    request_started,
                    commit_deferred,
                )
                .await;
                if admitted_terminal.complete(result).receiver_dropped() {
                    admitted_core.report_failure_category("completion_closed");
                }
            },
            move |_operation, error| async move {
                let response =
                    RemotingResponse::command(admission_response(rejected_original.original_opaque(), &error));
                let result = match response {
                    Ok(response) => {
                        let lifecycle_result = finish_rejected_candidate(
                            rejected_core.explicit_processor(),
                            delayed_rejected_control,
                            rejected_original,
                            request_started,
                            reply_candidate(response),
                        )
                        .await;
                        lifecycle_result
                    }
                    Err(error) => Err(EmbeddedDispatchError::response_construction(error)),
                };
                if rejected_terminal.complete(result).receiver_dropped() {
                    rejected_core.report_failure_category("completion_closed");
                }
            },
        ) {
            Ok(SessionDispatchAttempt::Accepted) => {}
            Ok(SessionDispatchAttempt::AdmissionRejected {
                rejection,
                retained_partial,
            }) if rejection.policy() == FullPolicy::Reject => {
                drop(retained_partial);
                let response = RemotingResponse::command(admission_response(original.original_opaque(), &rejection));
                let result = match response {
                    Ok(response) => {
                        finish_rejected_candidate(
                            self.core.explicit_processor(),
                            rejected_control,
                            original,
                            request_started,
                            reply_candidate(response),
                        )
                        .await
                    }
                    Err(error) => Err(EmbeddedDispatchError::response_construction(error)),
                };
                let _ = terminal_sender.complete(result);
            }
            Ok(SessionDispatchAttempt::AdmissionRejected {
                rejection: _,
                retained_partial,
            }) => {
                drop(retained_partial);
                let _ = terminal_sender.complete(Ok(EmbeddedDispatchResult::AdmissionRejected));
            }
            Ok(SessionDispatchAttempt::SessionClosed { retained_partial }) => {
                drop(retained_partial);
                let _ = terminal_sender.complete(Ok(EmbeddedDispatchResult::SessionClosed));
            }
            Err(error) => {
                let _ = terminal_sender.complete(Err(EmbeddedDispatchError::runtime(error)));
            }
        }
    }
}

fn converge_embedded_result(result: TerminalResult) -> Result<EmbeddedDispatchResult, TransportError> {
    result.map_err(|source| TransportError::dispatch(source))
}

struct EmbeddedDeferredLifecycle {
    session: AuthorizedDispatchSession,
    session_record: EmbeddedSessionRecord,
    cleanup: DeferredSessionCleanupOwner,
    active: bool,
}

impl EmbeddedDeferredLifecycle {
    fn new(
        session: AuthorizedDispatchSession,
        session_record: EmbeddedSessionRecord,
        cleanup: DeferredSessionCleanupOwner,
    ) -> Self {
        Self {
            session,
            session_record,
            cleanup,
            active: true,
        }
    }

    const fn session(&self) -> &AuthorizedDispatchSession {
        &self.session
    }

    fn close(&mut self) {
        if !self.active {
            return;
        }
        let _ = self.cleanup.close();
        self.session_record.close();
        self.session.begin_close();
        self.active = false;
    }
}

impl Drop for EmbeddedDeferredLifecycle {
    fn drop(&mut self) {
        self.close();
    }
}

fn capture_identity(command: &RemotingCommand) -> Option<(u64, OriginalRequestIdentity)> {
    let session_id = crate::dispatch::reserve_session_owner()?;
    let sequence = AtomicU64::new(1);
    let original = OriginalRequestIdentity::capture(session_id, &sequence, command)?;
    Some((session_id, original))
}

async fn execute_admitted<P>(
    core: &super::AuthorizedDispatcherCore<ExplicitProcessor<P>>,
    processor: &mut ExplicitProcessor<P>,
    builder: RemotingRequestBuilder,
    original: OriginalRequestIdentity,
    request_started: Instant,
    commit_deferred: bool,
) -> TerminalResult
where
    P: RequestProcessor + Clone + Sync + 'static,
{
    if builder.deadline().is_some_and(RequestDeadline::is_expired) {
        let response = RemotingResponse::command(deadline_response(original.original_opaque()))
            .map_err(EmbeddedDispatchError::response_construction)?;
        let result = finish_rejected_candidate(
            processor,
            builder.control().clone(),
            original,
            request_started,
            InternalProcessorCandidate::failure(
                crate::dispatch::ResponseAction::Reply(response),
                InternalFailureOrigin::Deadline,
            ),
        )
        .await;
        if matches!(&result, Ok(EmbeddedDispatchResult::OneWay { .. })) {
            core.report_failure_category(InternalFailureOrigin::Deadline.category());
        }
        return result;
    }
    if let Some(candidate) = processor.embedded_reject_request(original.original_code()) {
        return finish_candidate(processor, builder, original, request_started, candidate).await;
    }
    let mut request = builder.build().map_err(EmbeddedDispatchError::request_construction)?;
    let candidate = processor
        .process_embedded(&mut request)
        .await
        .map_err(map_processor_error)?;
    let InternalProcessorCandidate { action, failure } = candidate;
    let resolved_action = processor
        .resolve_embedded_response_action(&mut request, action)
        .map_err(map_resolve_error)?;
    if matches!(&resolved_action, EmbeddedResponseAction::OneWay) {
        if let Some(failure) = failure {
            core.report_failure_category(failure.category());
        }
    }
    finish_resolved(
        processor,
        request.control().clone(),
        original,
        request_started,
        resolved_action,
        commit_deferred,
    )
    .await
}

async fn complete_candidate<P>(
    processor: &ExplicitProcessor<P>,
    builder: RemotingRequestBuilder,
    original: OriginalRequestIdentity,
    request_started: Instant,
    candidate: InternalProcessorCandidate,
    sender: EmbeddedTerminalSender,
) where
    P: RequestProcessor + Clone + Sync + 'static,
{
    let result = finish_candidate(processor, builder, original, request_started, candidate).await;
    let _ = sender.complete(result);
}

async fn finish_candidate<P>(
    processor: &ExplicitProcessor<P>,
    builder: RemotingRequestBuilder,
    original: OriginalRequestIdentity,
    request_started: Instant,
    candidate: InternalProcessorCandidate,
) -> TerminalResult
where
    P: RequestProcessor + Clone + Sync + 'static,
{
    let control = builder.control().clone();
    let mut request = builder.build().map_err(EmbeddedDispatchError::request_construction)?;
    let resolved_action = processor
        .resolve_embedded_response_action(&mut request, candidate.action)
        .map_err(map_resolve_error)?;
    finish_resolved(processor, control, original, request_started, resolved_action, false).await
}

async fn finish_rejected_candidate<P>(
    processor: &ExplicitProcessor<P>,
    control: RequestControlView,
    original: OriginalRequestIdentity,
    request_started: Instant,
    candidate: InternalProcessorCandidate,
) -> TerminalResult
where
    P: RequestProcessor + Clone + Sync + 'static,
{
    let crate::dispatch::ResponseAction::Reply(response) = candidate.action else {
        return Err(EmbeddedDispatchError::one_way_contract(
            crate::contract::TransportContractViolation::OneWayInvalidRejection,
        ));
    };
    let resolved_action = if original.is_one_way() {
        drop(response);
        EmbeddedResponseAction::OneWay
    } else {
        EmbeddedResponseAction::Reply(response)
    };
    finish_resolved(processor, control, original, request_started, resolved_action, false).await
}

async fn finish_resolved<P>(
    processor: &ExplicitProcessor<P>,
    control: RequestControlView,
    original: OriginalRequestIdentity,
    request_started: Instant,
    resolved_action: EmbeddedResponseAction,
    commit_deferred: bool,
) -> TerminalResult
where
    P: RequestProcessor + Clone + Sync + 'static,
{
    match resolved_action {
        EmbeddedResponseAction::OneWay => Ok(EmbeddedDispatchResult::OneWay {
            request_id: original.request_id(),
        }),
        EmbeddedResponseAction::Deferred(registration) => {
            let request_id = registration.request_id();
            if commit_deferred {
                if let Err(error) = registration.commit() {
                    return match error.kind() {
                        DeferredCommitErrorKind::ParentCancelled => Ok(EmbeddedDispatchResult::Cancelled),
                        DeferredCommitErrorKind::SessionClosed => Ok(EmbeddedDispatchResult::SessionClosed),
                        DeferredCommitErrorKind::DeadlineExpired => Ok(EmbeddedDispatchResult::DeadlineExceeded),
                        DeferredCommitErrorKind::ResponseState | DeferredCommitErrorKind::RegistryInvariant => {
                            Err(EmbeddedDispatchError::deferred_commit(error))
                        }
                    };
                }
            }
            Ok(EmbeddedDispatchResult::Deferred { request_id })
        }
        EmbeddedResponseAction::NoReply(marker) => Ok(EmbeddedDispatchResult::NoReply {
            request_id: marker.request_id(),
            reason: marker.reason(),
        }),
        EmbeddedResponseAction::Reply(response) => {
            let response_code = response.response_code();
            let body_kind = response.body_kind();
            let bound = response
                .bind(original)
                .map_err(EmbeddedDispatchError::response_binding)?;
            let (sink, receiver) = ResponseSink::local(control);
            let write_started = Instant::now();
            let send_result = sink.send_response(bound).await;
            processor.observe_embedded_response(
                original,
                response_code,
                body_kind,
                write_started.elapsed(),
                request_started.elapsed(),
                &send_result,
            );
            match send_result {
                Ok(ResponseCompletionResult::Completed(_)) => {}
                Ok(completion) => return Ok(embedded_dispatch_result_from_completion(completion)),
                Err(error) => return Err(EmbeddedDispatchError::response(error)),
            }
            match receiver.receive().await {
                Ok(response) => Ok(EmbeddedDispatchResult::Reply(response)),
                Err(completion) => Ok(embedded_dispatch_result_from_completion(completion)),
            }
        }
    }
}

const fn embedded_dispatch_result_from_completion(completion: ResponseCompletionResult) -> EmbeddedDispatchResult {
    match completion {
        ResponseCompletionResult::Completed(_) | ResponseCompletionResult::AlreadyCompleted(_) => {
            EmbeddedDispatchResult::CompletionClosed
        }
        ResponseCompletionResult::DeadlineExpired => EmbeddedDispatchResult::DeadlineExceeded,
        ResponseCompletionResult::Cancelled => EmbeddedDispatchResult::Cancelled,
        ResponseCompletionResult::SessionClosed => EmbeddedDispatchResult::SessionClosed,
        ResponseCompletionResult::QueueSaturated => EmbeddedDispatchResult::AdmissionRejected,
    }
}

fn reply_candidate(response: RemotingResponse) -> InternalProcessorCandidate {
    InternalProcessorCandidate::success(crate::dispatch::ResponseAction::Reply(response))
}

fn map_processor_error(error: crate::dispatch::DispatchProcessorError) -> EmbeddedDispatchError {
    match error {
        crate::dispatch::DispatchProcessorError::Contract(error) => EmbeddedDispatchError::handler_contract(error),
    }
}

fn map_resolve_error(error: crate::contract::TransportContractViolation) -> EmbeddedDispatchError {
    EmbeddedDispatchError::handler_contract(error)
}

fn receiver_stop(control: &RequestControlView, original_one_way: bool) -> Option<EmbeddedDispatchResult> {
    match control.lifecycle_state() {
        RequestLifecycleState::ParentCancelled => Some(EmbeddedDispatchResult::Cancelled),
        RequestLifecycleState::SessionClosed => Some(EmbeddedDispatchResult::SessionClosed),
        RequestLifecycleState::Active
            if !original_one_way && control.deadline().is_some_and(RequestDeadline::is_expired) =>
        {
            Some(EmbeddedDispatchResult::DeadlineExceeded)
        }
        RequestLifecycleState::Active => None,
    }
}

#[cfg(test)]
#[path = "../../../tests/unit/dispatch/embedded_dispatcher.rs"]
mod tests;
