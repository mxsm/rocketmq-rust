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

//! A single supervised log-filter write with fresh pinned evidence. No
//! generation predicate is available for log-filter keys on this RPC.

use rocketmq_client_rust::{ClientError, MQAdminMutationExt, MQAdminReadExt};
use rocketmq_protocol::code::response_code::ResponseCode;

use super::{LogLevelError, LogLevelState, MutationAdminSession};
use crate::client_adapter::services::errors::mutation_response_code;
use crate::core::supervised_operation::{validate_operation_id, BrokerLogFilterOverride};
use crate::read_client_adapter::log_level::{observe, project, Observation};
use crate::read_client_adapter::DoctorRequest;

impl MutationAdminSession {
    /// Recheck all pins and the exact reviewed state, submit one temporary
    /// override, and return the verified Broker expiry in Unix milliseconds.
    /// The caller must use a fresh operation ID and a signed, non-VIP session.
    ///
    /// # Errors
    /// Rejects any observed active override, missing prerequisite or change to
    /// the review before dispatch. Another operator can race the final check:
    /// the Broker does not support conditional writes for this command. Neither
    /// an uncertain response nor an unverified acknowledgement is retried.
    pub async fn apply_log_level(
        &mut self,
        pins: &DoctorRequest,
        broker: &str,
        requested: &BrokerLogFilterOverride,
        expected: &LogLevelState,
        operation_id: &str,
    ) -> Result<u64, LogLevelError> {
        validate_operation_id(operation_id).map_err(|_| LogLevelError::Invalid)?;
        self.inner.ensure_open().map_err(|_| LogLevelError::Invalid)?;
        if self.inner.request_signing_hook.is_none() {
            return Err(LogLevelError::Denied);
        }
        let client = &self.inner.inner;
        let address = pins.master_address(broker).ok_or(LogLevelError::InventoryChanged)?;
        let before = observe(client, pins, broker, requested).await?;
        check(&before, expected, operation_id)?;
        let sent = self.inner.clock.now_millis();
        client
            .set_broker_log_filter_ttl(
                address.into(),
                requested.logger().into(),
                requested.level().as_uppercase().into(),
                requested.ttl_seconds(),
                operation_id.into(),
            )
            .await
            .map_err(write_error)?;

        let runtime = client
            .fetch_broker_runtime_stats(address.into())
            .await
            .map_err(|_| LogLevelError::Unverified)?;
        let received = self.inner.clock.now_millis();
        let after = project(pins, broker, requested, &runtime).map_err(|_| LogLevelError::Unverified)?;
        before.verify(&after, &runtime, requested, operation_id, sent, received)
    }
}

fn check(before: &Observation, expected: &LogLevelState, operation_id: &str) -> Result<(), LogLevelError> {
    let state = &before.state;
    if state.active {
        return Err(LogLevelError::Active);
    }
    if state.supported.is_none() {
        return Err(LogLevelError::Unsupported);
    }
    if state.authentication != Some(true) {
        return Err(LogLevelError::AuthenticationDisabled);
    }
    if state.authorization != Some(true) {
        return Err(LogLevelError::AuthorizationDisabled);
    }
    if state.supported != Some(true) {
        return Err(LogLevelError::ReloadDisabled);
    }
    if state != expected || before.completed.as_deref() == Some(operation_id) {
        return Err(LogLevelError::Changed);
    }
    Ok(())
}

fn write_error(error: ClientError) -> LogLevelError {
    match mutation_response_code(&error) {
        Some(ResponseCode::NoPermission) => LogLevelError::Denied,
        Some(ResponseCode::InvalidParameter | ResponseCode::RequestCodeNotSupported) => LogLevelError::Rejected,
        // A failure while recording success can occur after the filter
        // changed. SystemError alone cannot prove that rollback succeeded.
        _ => LogLevelError::Unknown,
    }
}

#[cfg(test)]
#[path = "log_level/tests.rs"]
mod tests;
