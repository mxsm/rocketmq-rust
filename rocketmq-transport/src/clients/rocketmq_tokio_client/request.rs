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

//! Canonical request and one-way execution for the Tokio transport client.

use cheetah_string::CheetahString;
use rocketmq_error::SharedError;
use rocketmq_runtime::common::time_utils::current_millis;
use rocketmq_runtime::ResourcePermit;
use tokio::time;
use tracing::debug;
use tracing::error;
use tracing::warn;

use super::RequestTarget;
use super::SendReceipt;
use super::TransportClient;
use crate::clients::TransportSession;
use crate::deadline::RequestDeadline;
use crate::error::RequestOperation;
use crate::error::TransportError;
use crate::error_helpers::client_not_started;
use crate::error_helpers::connection_failed_without_source_for_remote;
use crate::error_helpers::TransportStage;
use crate::outbound_request::OutboundRequestContract;
use crate::outbound_request::OutboundRequestRejection;
use crate::outbound_request::OutboundRequestResult;
use crate::outbound_request::OutboundRequestStage;
use rocketmq_protocol::code::response_code::ResponseCode;
use rocketmq_protocol::protocol::remoting_command::RemotingCommand;

impl<PR: Send + Sync + Clone + 'static> TransportClient<PR> {
    pub(super) fn session_cache_identity(
        &self,
        requested_addr: Option<&CheetahString>,
        session: &TransportSession<PR>,
    ) -> CheetahString {
        requested_addr
            .cloned()
            .or_else(|| self.connection_registry.session_identity(session))
            .or_else(|| self.endpoint_state.load().chosen().cloned())
            .unwrap_or_else(|| CheetahString::from_string(session.remote_address().to_string()))
    }

    pub(super) fn remove_cached_session_if_matches(
        &self,
        identity: &CheetahString,
        expected: &TransportSession<PR>,
    ) -> bool {
        self.connection_registry
            .remove_session_if_matches(identity, expected)
            .is_some()
    }

    fn start_go_away_drain(&self, _identity: CheetahString, session: TransportSession<PR>) {
        session.begin_drain();
        let drain_timeout = session.max_pending_request_age();
        let spawned = self.spawn_worker_task("rocketmq.transport.go-away-drain", async move {
            let report = session.drain_and_close(drain_timeout).await;
            if !report.is_healthy() {
                warn!(report = %report.to_json(), "GO_AWAY session drain was unhealthy");
            }
        });
        if spawned.is_none() {
            warn!("GO_AWAY session drain could not be scheduled because the client is shutting down");
        }
    }

    pub(super) async fn invoke_oneway_until(
        &self,
        addr: &CheetahString,
        request: RemotingCommand,
        deadline: RequestDeadline,
        permit: Option<ResourcePermit>,
    ) -> Result<(), rocketmq_error::SharedError> {
        deadline.ensure_before_send()?;
        if self.is_stopping() {
            return Err(client_not_started());
        }
        let Some(mut client) = self.get_and_create_client_until(Some(addr), deadline).await? else {
            return Err(connection_failed_without_source_for_remote(
                addr,
                TransportStage::Closed,
            ));
        };
        if self.is_stopping() {
            return Err(client_not_started());
        }

        let mut request = request;
        let remote_address = client.remote_address();
        if let Some(hooks) = self.cmd_handler.hook_snapshot() {
            request.make_custom_header_to_net();
            self.cmd_handler.do_before_rpc_hooks_with_snapshot(
                Some(hooks.as_ref()),
                remote_address,
                Some(&mut request),
            )?;
        }
        deadline.ensure_before_send()?;
        request.mark_oneway_rpc_ref();
        match permit {
            Some(permit) => client.send_until_with_permit(request, deadline, permit).await,
            None => client.send_until(request, deadline).await,
        }
    }

    /// Sends one canonical request under an absolute deadline.
    pub(super) async fn request_inner(
        &self,
        target: RequestTarget,
        request: RemotingCommand,
        deadline: RequestDeadline,
    ) -> Result<OutboundRequestResult, TransportError> {
        match target {
            RequestTarget::Endpoint(endpoint) => {
                self.invoke_request_with_deadline(Some(&endpoint), request, deadline)
                    .await
            }
            RequestTarget::NameServer => self.invoke_request_with_deadline(None, request, deadline).await,
        }
    }

    /// Sends one command and resolves only after the sole writer has completed it.
    pub(super) async fn send_oneway_inner(
        &self,
        target: RequestTarget,
        request: RemotingCommand,
        deadline: RequestDeadline,
    ) -> Result<SendReceipt, rocketmq_error::SharedError> {
        match target {
            RequestTarget::Endpoint(endpoint) => {
                self.invoke_oneway_until(&endpoint, request, deadline, None).await?;
                Ok(SendReceipt {
                    endpoint,
                    written_at_millis: current_millis(),
                })
            }
            RequestTarget::NameServer => {
                let started_at = time::Instant::now();
                deadline.ensure_before_send()?;
                let Some(selection) = self.get_and_create_nameserver_client_until(deadline).await? else {
                    return Err(connection_failed_without_source_for_remote(
                        "<nameserver>",
                        TransportStage::Closed,
                    ));
                };
                let metric_identity = selection.identity.clone();
                let metric_lease = selection.lease.clone();
                let selection_generation = selection.state.generation();
                let mut client = selection.session;
                debug!(
                    generation = selection_generation,
                    "Sending one-way request to selected nameserver"
                );
                let result = async {
                    let endpoint = CheetahString::from_string(client.remote_address().to_string());
                    let mut request = request;
                    if let Some(hooks) = self.cmd_handler.hook_snapshot() {
                        request.make_custom_header_to_net();
                        self.cmd_handler.do_before_rpc_hooks_with_snapshot(
                            Some(hooks.as_ref()),
                            client.remote_address(),
                            Some(&mut request),
                        )?;
                    }
                    request.mark_oneway_rpc_ref();
                    client.send_until(request, deadline).await?;
                    Ok(SendReceipt {
                        endpoint,
                        written_at_millis: current_millis(),
                    })
                }
                .await;
                self.record_nameserver_latency_or_error(
                    Some(&metric_identity),
                    Some(&metric_lease),
                    started_at.elapsed(),
                    result.is_ok(),
                );
                result
            }
        }
    }

    /// Sends a request under the caller's absolute deadline.
    ///
    /// Normal deadline, lifecycle, admission, endpoint-availability, and
    /// request-contract outcomes are returned as typed values. A deadline
    /// observed after a response arrives is returned as a deadline rejection
    /// at [`OutboundRequestStage::ResponseReceived`].
    ///
    /// # Errors
    ///
    /// Returns an operational Transport failure when connection setup, request
    /// signing, socket I/O, response correlation, or a final response hook
    /// fails. A final-hook failure records
    /// [`OutboundRequestStage::ResponseReceived`].
    pub async fn invoke_request_with_deadline(
        &self,
        addr: Option<&CheetahString>,
        request: RemotingCommand,
        deadline: RequestDeadline,
    ) -> Result<OutboundRequestResult, TransportError> {
        let nameserver_request = addr.is_none_or(CheetahString::is_empty);
        let start = time::Instant::now();
        let timeout_millis = deadline.budget_millis();
        let target = if nameserver_request {
            "<nameserver>".to_string()
        } else {
            addr.map_or_else(|| "<nameserver>".to_string(), ToString::to_string)
        };
        if deadline.is_expired() {
            return Ok(OutboundRequestResult::Rejected(
                OutboundRequestRejection::deadline_expired(
                    OutboundRequestStage::BeforeWrite,
                    timeout_millis,
                    !nameserver_request,
                ),
            ));
        }
        let nameserver_diagnostics = nameserver_request.then(|| self.endpoint_state.load());
        let nameserver_selection = if nameserver_request {
            match self.get_and_create_nameserver_client_until(deadline).await {
                Ok(selection) => selection,
                Err(error) => return classify_before_write_error(error, deadline, false),
            }
        } else {
            None
        };
        let nameserver_metric_addr = nameserver_selection
            .as_ref()
            .map(|selection| selection.identity.clone());
        let nameserver_lease = nameserver_selection.as_ref().map(|selection| selection.lease.clone());
        let nameserver_generation = nameserver_selection
            .as_ref()
            .map(|selection| selection.state.generation());
        let client = match nameserver_selection {
            Some(selection) => Some(selection.session),
            None if nameserver_request => None,
            None => match self.get_and_create_client_until(addr, deadline).await {
                Ok(session) => session,
                Err(error) => return classify_before_write_error(error, deadline, true),
            },
        };
        let Some(mut client) = client else {
            if target == "<nameserver>" {
                if let Some(state) = nameserver_diagnostics.as_ref() {
                    error!(
                        configured = state.endpoints().len(),
                        available = state.available().len(),
                        cached_choice = state.chosen().is_some(),
                        connections = self.connection_registry.len(),
                        "Failed to get client for <nameserver>"
                    );
                }
            } else {
                error!("Failed to get client for direct endpoint");
            }

            if nameserver_request
                && nameserver_diagnostics
                    .as_ref()
                    .is_some_and(|state| state.endpoints().is_empty())
            {
                return Ok(OutboundRequestResult::Contract(
                    OutboundRequestContract::name_server_endpoint_missing(),
                ));
            }
            return Ok(OutboundRequestResult::Rejected(
                OutboundRequestRejection::endpoint_unavailable(OutboundRequestStage::BeforeWrite, !nameserver_request),
            ));
        };

        if self.is_stopping() {
            return Ok(OutboundRequestResult::Rejected(
                OutboundRequestRejection::client_stopping(OutboundRequestStage::BeforeWrite, true),
            ));
        }

        let mut request = request;
        let initial_remote_address = client.remote_address();
        if deadline.is_expired() {
            return Ok(OutboundRequestResult::Rejected(
                OutboundRequestRejection::deadline_expired(OutboundRequestStage::BeforeWrite, timeout_millis, true),
            ));
        }
        let hooks = self.cmd_handler.hook_snapshot();
        let request_for_after = if let Some(hooks) = hooks {
            request.make_custom_header_to_net();
            if let Err(error) = self.cmd_handler.do_before_rpc_hooks_with_snapshot(
                Some(hooks.as_ref()),
                initial_remote_address,
                Some(&mut request),
            ) {
                return Err(request_transport_error(
                    RequestOperation::BeforeHook,
                    OutboundRequestStage::BeforeWrite,
                    error,
                ));
            }
            if deadline.is_expired() {
                return Ok(OutboundRequestResult::Rejected(
                    OutboundRequestRejection::deadline_expired(OutboundRequestStage::BeforeWrite, timeout_millis, true),
                ));
            }
            Some((request.clone(), hooks))
        } else {
            None
        };
        let apply_final_hooks = |mut response: RemotingCommand,
                                 remote_address: std::net::SocketAddr|
         -> Result<OutboundRequestResult, TransportError> {
            if let Some((request, hooks)) = request_for_after.as_ref() {
                if let Err(error) = self.cmd_handler.do_after_rpc_hooks_with_snapshot(
                    Some(hooks.as_ref()),
                    remote_address,
                    request,
                    Some(&mut response),
                ) {
                    return Err(request_transport_error(
                        RequestOperation::AfterHook,
                        OutboundRequestStage::ResponseReceived,
                        error,
                    ));
                }
            }
            if deadline.is_expired() {
                return Ok(OutboundRequestResult::Rejected(
                    OutboundRequestRejection::deadline_expired(
                        OutboundRequestStage::ResponseReceived,
                        timeout_millis,
                        true,
                    ),
                ));
            }
            Ok(OutboundRequestResult::Response(response))
        };
        let remote_address = client.remote_address();
        let identity = if nameserver_request {
            self.connection_registry
                .session_identity(&client)
                .or_else(|| nameserver_metric_addr.clone())
                .unwrap_or_else(|| CheetahString::from_string(remote_address.to_string()))
        } else {
            self.session_cache_identity(addr, &client)
        };

        let final_request_result = match client.send_read(request, deadline).await {
            Ok(OutboundRequestResult::Response(response)) => {
                if response.code() == ResponseCode::GoAway.to_i32() {
                    self.telemetry.record_go_away_received();
                    self.remove_cached_session_if_matches(&identity, &client);
                    self.start_go_away_drain(identity, client);
                }
                apply_final_hooks(response, remote_address)
            }
            Ok(OutboundRequestResult::Rejected(rejection)) => {
                if rejection.reason() == crate::outbound_request::OutboundRequestRejectionReason::DeadlineExpired
                    && matches!(
                        rejection.stage(),
                        OutboundRequestStage::Writing | OutboundRequestStage::AwaitingResponse
                    )
                    && client.retire_after_timeout_if_silent(start).await
                {
                    self.remove_cached_session_if_matches(&identity, &client);
                }
                Ok(OutboundRequestResult::Rejected(rejection))
            }
            Ok(OutboundRequestResult::Contract(contract)) => Ok(OutboundRequestResult::Contract(contract)),
            Err(error) => {
                if matches!(
                    error.descriptor().code(),
                    code if code == rocketmq_error::TRANSPORT_WRITE_TIMEOUT.code()
                        || code == rocketmq_error::TRANSPORT_RESPONSE_TIMEOUT.code()
                ) && client.retire_after_timeout_if_silent(start).await
                {
                    self.remove_cached_session_if_matches(&identity, &client);
                }
                Err(error)
            }
        };
        let latency = start.elapsed();
        self.record_nameserver_latency_or_error(
            nameserver_metric_addr.as_ref(),
            nameserver_lease.as_ref(),
            latency,
            matches!(&final_request_result, Ok(OutboundRequestResult::Response(_))),
        );
        match &final_request_result {
            Ok(OutboundRequestResult::Response(_)) => debug!(
                endpoint_kind = if nameserver_request { "nameserver" } else { "direct" },
                nameserver_generation = ?nameserver_generation,
                elapsed_ms = latency.as_millis() as u64,
                "request completed"
            ),
            Ok(OutboundRequestResult::Rejected(_) | OutboundRequestResult::Contract(_)) | Err(_) => warn!(
                endpoint_kind = if nameserver_request { "nameserver" } else { "direct" },
                elapsed_ms = latency.as_millis() as u64,
                "request did not produce a response"
            ),
        }
        final_request_result
    }
}

fn classify_before_write_error(
    error: SharedError,
    deadline: RequestDeadline,
    remote_addr_present: bool,
) -> Result<OutboundRequestResult, TransportError> {
    if error.descriptor() == &rocketmq_error::CORE_OPERATION_TIMED_OUT {
        Ok(OutboundRequestResult::Rejected(
            OutboundRequestRejection::deadline_expired(
                OutboundRequestStage::BeforeWrite,
                deadline.budget_millis(),
                remote_addr_present,
            ),
        ))
    } else if error.descriptor() == &rocketmq_error::CLIENT_LIFECYCLE_NOT_STARTED {
        Ok(OutboundRequestResult::Rejected(
            OutboundRequestRejection::client_stopping(OutboundRequestStage::BeforeWrite, remote_addr_present),
        ))
    } else {
        Err(TransportError::request(
            RequestOperation::Connect,
            OutboundRequestStage::BeforeWrite,
            error,
        ))
    }
}

fn request_transport_error(
    operation: RequestOperation,
    stage: OutboundRequestStage,
    error: SharedError,
) -> TransportError {
    TransportError::request(operation, stage, error)
}
