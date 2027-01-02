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
use rocketmq_error::fields;
use rocketmq_error::Error;
use rocketmq_error::ErrorContext;
use rocketmq_transport::api::OutboundRequestContract;
use rocketmq_transport::api::OutboundRequestContractReason;
use rocketmq_transport::api::OutboundRequestRejection;
use rocketmq_transport::api::OutboundRequestRejectionReason;
use rocketmq_transport::api::OutboundRequestStage;
use rocketmq_transport::api::TransportError;

pub(super) fn direct_invoke_result(
    result: Result<OutboundRequestResult, TransportError>,
) -> ClientResult<RemotingCommand> {
    match result {
        Ok(OutboundRequestResult::Response(response)) => Ok(response),
        Ok(OutboundRequestResult::Rejected(rejection)) => Err(request_rejection_error("client_invoke", &rejection)),
        Ok(OutboundRequestResult::Contract(contract)) => Err(request_contract_error(&contract)),
        Err(error) => Err(ClientError::from_shared(error.into_shared_error())),
    }
}

pub(in crate::implementation) fn retry_rejection_error(
    operation: &'static str,
    rejection: &OutboundRequestRejection,
) -> ClientError {
    // For unavailable endpoints, admin, consumer and create-topic calls retain the request
    // stage. Route lookups and direct calls report a connect failure.
    if rejection.reason() == OutboundRequestRejectionReason::EndpointUnavailable {
        return connection_error(request_stage_phase(rejection.stage()), rejection.remote_addr_present());
    }
    request_rejection_error(operation, rejection)
}

pub(super) fn request_rejection_error(operation: &'static str, rejection: &OutboundRequestRejection) -> ClientError {
    match rejection.reason() {
        OutboundRequestRejectionReason::DeadlineExpired => {
            let mut context = ErrorContext::new().with_text(fields::OPERATION_DIAGNOSTIC, operation);
            if let Some(timeout_millis) = rejection.timeout_millis() {
                context = context.with_u64(fields::TIMEOUT_MS, timeout_millis);
            }
            ClientError::from_shared(Arc::new(
                Error::new(&rocketmq_error::CORE_OPERATION_TIMED_OUT).with_context(context),
            ))
        }
        OutboundRequestRejectionReason::ClientStopping => {
            ClientError::from_shared(Arc::new(Error::new(&rocketmq_error::CLIENT_LIFECYCLE_NOT_STARTED)))
        }
        OutboundRequestRejectionReason::QueueSaturated => ClientError::from_shared(Arc::new(Error::new(
            &rocketmq_error::TRANSPORT_ADMISSION_QUEUE_SATURATED,
        ))),
        OutboundRequestRejectionReason::Cancelled => {
            connection_error(request_stage_phase(rejection.stage()), rejection.remote_addr_present())
        }
        OutboundRequestRejectionReason::SessionClosed => connection_error("closed", rejection.remote_addr_present()),
        OutboundRequestRejectionReason::EndpointUnavailable => {
            connection_error("connect", rejection.remote_addr_present())
        }
    }
}

pub(super) fn request_contract_error(contract: &OutboundRequestContract) -> ClientError {
    match contract.reason() {
        OutboundRequestContractReason::NameServerEndpointMissing => {
            connection_error("connect", contract.remote_addr_present())
        }
    }
}

fn connection_error(phase: &'static str, remote_addr_present: bool) -> ClientError {
    let mut context = ErrorContext::new().with_text(fields::PHASE, phase);
    if remote_addr_present {
        context = context.with_secret_presence(fields::REMOTE_ADDR_PRESENT);
    }
    ClientError::from_shared(Arc::new(
        Error::new(&rocketmq_error::TRANSPORT_CONNECTION_FAILED).with_context(context),
    ))
}

const fn request_stage_phase(stage: OutboundRequestStage) -> &'static str {
    match stage {
        OutboundRequestStage::BeforeWrite => "before_write",
        OutboundRequestStage::Writing => "writing",
        OutboundRequestStage::AwaitingResponse => "awaiting_response",
        OutboundRequestStage::ResponseReceived => "response_received",
    }
}
