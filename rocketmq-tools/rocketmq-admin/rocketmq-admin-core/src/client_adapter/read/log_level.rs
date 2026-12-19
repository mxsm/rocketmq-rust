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

//! One pinned Broker's log control state. A preview exposes no raw filter,
//! endpoint, operation identifier or capability to issue a write.

use std::fmt::Write;

use cheetah_string::CheetahString;
use rocketmq_client_rust::{ClientError, DefaultMQAdminExt, MQAdminReadExt};
use rocketmq_protocol::code::response_code::ResponseCode;
use rocketmq_protocol::protocol::body::kv_table::KVTable;
use sha2::{Digest, Sha256};

use super::{DoctorRequest, ReadAdminSession};
use crate::client_adapter::services::{cluster::verify_cluster, errors::mutation_response_code};
use crate::core::broker::{project_broker_log_filter_state, runtime_bool, BrokerLogLevel, BrokerLoggerTargetIdentity};
use crate::core::supervised_operation::BrokerLogFilterOverride;

const ACTIVE: &str = "sreLogFilterActiveOperationId";
const COMPLETED: &str = "sreLogFilterLastCompletedOperationId";
const EXPIRES: &str = "sreLogFilterExpiresAtMillis";
const EFFECTIVE: &str = "sreLogFilterEffective";

/// A closed status with no remote remarks, credentials or transport details.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LogLevelError {
    Invalid,
    InventoryChanged,
    Denied,
    Unavailable,
    Changed,
    Active,
    /// The write may have reached the Broker. Never repeat it automatically.
    Unknown,
    /// The Broker acknowledged the write, but its effect could not be verified.
    Unverified,
    AuthenticationDisabled,
    AuthorizationDisabled,
    Unsupported,
    ReloadDisabled,
    Rejected,
}

/// The comparison reviewed by the caller. Missing evidence never enables a write.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LogLevelState {
    pub current: Option<BrokerLogLevel>,
    /// Absent for a peer without the runtime extension. False if reload is disabled.
    pub supported: Option<bool>,
    pub authentication: Option<bool>,
    pub authorization: Option<bool>,
    /// Any sign of an active owner blocks replacement, including a stale expiry.
    pub active: bool,
    /// Hash of the scope, desired change and stable evidence, including the full filter.
    pub identity: String,
}

pub(crate) struct Observation {
    pub(crate) state: LogLevelState,
    target: Option<BrokerLoggerTargetIdentity>,
    pub(crate) completed: Option<String>,
    observed: Option<u64>,
}

impl ReadAdminSession {
    /// Verify the entire registered inventory, then sample the named master once.
    ///
    /// # Errors
    /// Fails before contacting a Broker for a closed session, a scope mismatch
    /// or failed discovery. Denied and malformed runtime reads are distinct.
    pub async fn review_log_level(
        &mut self,
        pins: &DoctorRequest,
        broker: &str,
        requested: &BrokerLogFilterOverride,
    ) -> Result<LogLevelState, LogLevelError> {
        self.ensure_open().map_err(|_| LogLevelError::Invalid)?;
        Ok(observe(&self.inner, pins, broker, requested).await?.state)
    }
}

fn read_error(error: ClientError) -> LogLevelError {
    if mutation_response_code(&error) == Some(ResponseCode::NoPermission) {
        LogLevelError::Denied
    } else {
        LogLevelError::Unavailable
    }
}

pub(crate) async fn observe(
    client: &DefaultMQAdminExt,
    pins: &DoctorRequest,
    broker: &str,
    requested: &BrokerLogFilterOverride,
) -> Result<Observation, LogLevelError> {
    let address = pins.master_address(broker).ok_or(LogLevelError::InventoryChanged)?;
    let config = client.client_config();
    if config.is_vip_channel_enabled() || config.get_namesrv_addr().as_deref() != Some(pins.nameserver()) {
        return Err(LogLevelError::InventoryChanged);
    }
    let cluster = client.examine_broker_cluster_info().await.map_err(read_error)?;
    verify_cluster(pins, &cluster).map_err(|_| LogLevelError::InventoryChanged)?;
    let runtime = client
        .fetch_broker_runtime_stats(address.into())
        .await
        .map_err(read_error)?;
    project(pins, broker, requested, &runtime)
}

pub(crate) fn project(
    pins: &DoctorRequest,
    broker: &str,
    requested: &BrokerLogFilterOverride,
    runtime: &KVTable,
) -> Result<Observation, LogLevelError> {
    let field = |key: &str| runtime.table.get(key).map(CheetahString::as_str);
    let control = project_broker_log_filter_state(requested.logger().to_owned(), runtime);
    let supported = runtime_bool(runtime, "sreLogFilterControlSupported");
    let (authentication, authorization) = if runtime_bool(runtime, "authDiagnosticsSupported") == Some(true) {
        (
            runtime_bool(runtime, "authAuthenticationEnabled"),
            runtime_bool(runtime, "authAuthorizationEnabled"),
        )
    } else {
        (None, None)
    };
    // Never discard malformed evidence of a possible owner just because its
    // identifier or expiry could not be projected into a typed value.
    let active = field(ACTIVE).is_some() || field(EXPIRES).is_some();
    let filter = field(EFFECTIVE);
    let has_target = [
        "sreLoggerTargetInstance",
        "sreLoggerTargetGeneration",
        "sreLoggerSoftwareVersion",
    ]
    .iter()
    .any(|key| field(key).is_some());
    if (field("sreLogFilterControlSupported").is_some() && supported.is_none())
        || (supported == Some(true)
            && filter.is_none_or(|value| value.trim().is_empty() || value.chars().any(char::is_control)))
        || (has_target && control.target_identity.is_none())
        || (field(COMPLETED).is_some() && control.last_completed_operation_id.is_none())
    {
        return Err(LogLevelError::Unavailable);
    }

    let observed = field("sreDiagnosticsObservedAtMillis")
        .map(|raw| {
            raw.parse::<u64>()
                .ok()
                .filter(|value| *value > 0)
                .ok_or(LogLevelError::Unavailable)
        })
        .transpose()?;
    let payload = serde_json::to_vec(&(
        "broker-log-level/v1",
        (pins.nameserver(), pins.cluster(), pins.topic(), pins.pins(), broker),
        (requested.logger(), requested.level(), requested.ttl_seconds()),
        (supported, authentication, authorization, active),
        (&control.target_identity, filter, &control.last_completed_operation_id),
    ))
    .map_err(|_| LogLevelError::Unavailable)?;
    let mut identity = String::with_capacity(64);
    for byte in Sha256::digest(payload) {
        write!(identity, "{byte:02x}").map_err(|_| LogLevelError::Unavailable)?;
    }
    Ok(Observation {
        state: LogLevelState {
            current: control
                .level
                .filter(|_| filter.is_some_and(|value| static_level_known(value, requested.logger()))),
            supported,
            authentication,
            authorization,
            active,
            identity,
        },
        target: control.target_identity,
        completed: control.last_completed_operation_id,
        observed,
    })
}

// The legacy projection skips levels outside INFO and DEBUG. Do not show an
// inherited INFO for a more specific WARN, or guess at span/field directives.
fn static_level_known(filter: &str, logger: &str) -> bool {
    if filter.contains(['[', ']', '{', '}']) {
        return false;
    }
    filter
        .split(',')
        .map(str::trim)
        .filter(|rule| !rule.is_empty())
        .filter_map(|rule| {
            if let Some((target, level)) = rule.split_once('=') {
                let target = target.trim();
                return logger.starts_with(target).then_some((target.len(), level.trim()));
            }
            match rule.to_ascii_lowercase().as_str() {
                "off" | "error" | "warn" | "info" | "debug" | "trace" => Some((0, rule)),
                // A bare target enables all levels for that target.
                _ if logger.starts_with(rule) => Some((rule.len(), "trace")),
                _ => None,
            }
        })
        .max_by_key(|(length, _)| *length)
        .is_some_and(|(_, level)| level.eq_ignore_ascii_case("info") || level.eq_ignore_ascii_case("debug"))
}

impl Observation {
    /// Check the exact wire filter, not just the resulting level: an inherited
    /// INFO directive alone does not prove that the requested module was set.
    pub(crate) fn verify(
        &self,
        after: &Self,
        runtime: &KVTable,
        requested: &BrokerLogFilterOverride,
        operation_id: &str,
        sent: u64,
        received: u64,
    ) -> Result<u64, LogLevelError> {
        let field = |key: &str| runtime.table.get(key).map(CheetahString::as_str);
        let expected = format!("info,{}={}", requested.logger(), requested.level().as_filter_value());
        let expiry = field(EXPIRES)
            .filter(|value| value.bytes().all(|b| b.is_ascii_digit()))
            .and_then(|value| value.parse::<u64>().ok())
            .ok_or(LogLevelError::Unverified)?;
        // The Broker computes expiry from its own remaining monotonic TTL.
        // Bound it by the two observations on that same clock when available.
        let (start, end) = match (self.observed, after.observed) {
            (Some(before), Some(after)) => (before, after),
            (None, None) => (sent, received),
            _ => return Err(LogLevelError::Unverified),
        };
        let ttl = u64::from(requested.ttl_seconds()) * 1_000;
        if self.target != after.target
            || self.completed != after.completed
            || after.state.supported != Some(true)
            || after.state.authentication != Some(true)
            || after.state.authorization != Some(true)
            || field(ACTIVE) != Some(operation_id)
            || field(EFFECTIVE) != Some(expected.as_str())
            || start > end
            || expiry <= end
            || expiry <= received
            || expiry > 253_402_300_799_999 // Outside a four-digit UTC year.
            || expiry < start.saturating_add(ttl - 1_000)
            || expiry > end.saturating_add(ttl + 1_000)
        {
            return Err(LogLevelError::Unverified);
        }
        Ok(expiry)
    }
}
