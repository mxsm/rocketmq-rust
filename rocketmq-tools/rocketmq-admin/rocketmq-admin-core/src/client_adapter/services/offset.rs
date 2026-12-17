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

//! Consumer offset-related admin service models and operations.

mod queue;

pub use queue::{QueueResetPosition, ResetQueueOffsetRequest};

use cheetah_string::CheetahString;
use rocketmq_client_rust::{ConsumerAdmin as _, OffsetAdmin as _};
use rocketmq_model::common::message::message_queue::MessageQueue;
use rocketmq_protocol::code::response_code::ResponseCode;
use rocketmq_protocol::protocol::admin::rollback_stats::RollbackStats;
use serde::Deserialize;
use serde::Serialize;
use std::collections::HashMap;

use crate::client_adapter::services::admin::AdminBuilder;
use crate::client_adapter::services::errors;
use rocketmq_client_rust::ClientError;
use rocketmq_client_rust::ConsumerOffsetResetError;
use rocketmq_client_rust::DefaultMQAdminExt;
use rocketmq_error::Result as CanonicalResult;

pub const SKIP_TO_LATEST_TIMESTAMP: u64 = u64::MAX;

fn trim_optional_string(value: Option<String>) -> Option<String> {
    value
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
}

fn trim_required_cheetah(field: &'static str, value: impl Into<String>) -> CanonicalResult<CheetahString> {
    let value = value.into();
    let value = value.trim();
    if value.is_empty() {
        return Err(crate::client_adapter::services::errors::admin_validation_failed(
            field,
            format!("{field} must not be empty"),
        ));
    }
    Ok(CheetahString::from(value))
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CloneGroupOffsetRequest {
    src_group: CheetahString,
    dest_group: CheetahString,
    topic: CheetahString,
    offline: bool,
    namesrv_addr: Option<String>,
}

impl CloneGroupOffsetRequest {
    pub fn try_new(
        src_group: impl Into<String>,
        dest_group: impl Into<String>,
        topic: impl Into<String>,
        offline: bool,
    ) -> CanonicalResult<Self> {
        Ok(Self {
            src_group: trim_required_cheetah("srcGroup", src_group)?,
            dest_group: trim_required_cheetah("destGroup", dest_group)?,
            topic: trim_required_cheetah("topic", topic)?,
            offline,
            namesrv_addr: None,
        })
    }

    pub fn with_optional_namesrv_addr(mut self, namesrv_addr: Option<String>) -> Self {
        self.namesrv_addr = trim_optional_string(namesrv_addr);
        self
    }

    pub fn src_group(&self) -> &CheetahString {
        &self.src_group
    }

    pub fn dest_group(&self) -> &CheetahString {
        &self.dest_group
    }

    pub fn topic(&self) -> &CheetahString {
        &self.topic
    }

    pub fn offline(&self) -> bool {
        self.offline
    }

    pub(crate) fn admin_builder(&self) -> AdminBuilder {
        let builder = AdminBuilder::new();
        match self.namesrv_addr.as_deref() {
            Some(addr) => builder.namesrv_addr(addr),
            None => builder,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConsumerStatusQueryRequest {
    group: CheetahString,
    topic: CheetahString,
    origin_client_id: CheetahString,
    namesrv_addr: Option<String>,
}

impl ConsumerStatusQueryRequest {
    pub fn try_new(
        group: impl Into<String>,
        topic: impl Into<String>,
        origin_client_id: Option<String>,
    ) -> CanonicalResult<Self> {
        Ok(Self {
            group: trim_required_cheetah("group", group)?,
            topic: trim_required_cheetah("topic", topic)?,
            origin_client_id: CheetahString::from(trim_optional_string(origin_client_id).unwrap_or_default()),
            namesrv_addr: None,
        })
    }

    pub fn with_optional_namesrv_addr(mut self, namesrv_addr: Option<String>) -> Self {
        self.namesrv_addr = trim_optional_string(namesrv_addr);
        self
    }

    pub fn group(&self) -> &CheetahString {
        &self.group
    }

    pub fn topic(&self) -> &CheetahString {
        &self.topic
    }

    pub fn origin_client_id(&self) -> &CheetahString {
        &self.origin_client_id
    }

    pub(crate) fn admin_builder(&self) -> AdminBuilder {
        let builder = AdminBuilder::new();
        match self.namesrv_addr.as_deref() {
            Some(addr) => builder.namesrv_addr(addr),
            None => builder,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConsumerStatusRow {
    pub client_id: CheetahString,
    pub broker_name: CheetahString,
    pub queue_id: i32,
    pub offset: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConsumerStatusResult {
    pub rows: Vec<ConsumerStatusRow>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SkipAccumulatedMessageRequest {
    group: CheetahString,
    topic: CheetahString,
    cluster: Option<CheetahString>,
    force: bool,
    namesrv_addr: Option<String>,
}

impl SkipAccumulatedMessageRequest {
    pub fn try_new(
        group: impl Into<String>,
        topic: impl Into<String>,
        cluster: Option<String>,
        force: Option<bool>,
        namesrv_addr: Option<String>,
    ) -> CanonicalResult<Self> {
        Ok(Self {
            group: trim_required_cheetah("group", group)?,
            topic: trim_required_cheetah("topic", topic)?,
            cluster: trim_optional_string(cluster)
                .map(|cluster| trim_required_cheetah("cluster", cluster))
                .transpose()?,
            force: force.unwrap_or(true),
            namesrv_addr: trim_optional_string(namesrv_addr),
        })
    }

    pub fn group(&self) -> &CheetahString {
        &self.group
    }

    pub fn topic(&self) -> &CheetahString {
        &self.topic
    }

    pub fn cluster(&self) -> Option<&CheetahString> {
        self.cluster.as_ref()
    }

    pub fn force(&self) -> bool {
        self.force
    }

    pub(crate) fn admin_builder(&self) -> AdminBuilder {
        let builder = AdminBuilder::new();
        match self.namesrv_addr.as_deref() {
            Some(addr) => builder.namesrv_addr(addr),
            None => builder,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum SkipAccumulatedMessageResult {
    Current(HashMap<MessageQueue, u64>),
    Legacy(Vec<RollbackStats>),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResetOffsetByTimeRequest {
    group: CheetahString,
    topic: CheetahString,
    timestamp: u64,
    namesrv_addr: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    cluster: Option<CheetahString>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    force: Option<bool>,
}

impl ResetOffsetByTimeRequest {
    pub fn try_new(group: impl Into<String>, topic: impl Into<String>, timestamp: u64) -> CanonicalResult<Self> {
        Ok(Self {
            group: trim_required_cheetah("group", group)?,
            topic: trim_required_cheetah("topic", topic)?,
            timestamp,
            namesrv_addr: None,
            cluster: None,
            force: None,
        })
    }

    pub fn with_optional_namesrv_addr(mut self, namesrv_addr: Option<String>) -> Self {
        self.namesrv_addr = trim_optional_string(namesrv_addr);
        self
    }

    /// Restrict both the initial reset and any legacy fallback to one cluster.
    ///
    /// # Errors
    /// A supplied blank cluster is invalid. It must never widen the target.
    pub fn with_cluster(mut self, cluster: Option<String>) -> CanonicalResult<Self> {
        self.cluster = cluster.map(|name| trim_required_cheetah("cluster", name)).transpose()?;
        Ok(self)
    }

    pub fn with_force(mut self, force: Option<bool>) -> Self {
        self.force = force;
        self
    }

    pub fn cluster(&self) -> Option<&CheetahString> {
        self.cluster.as_ref()
    }

    /// Preserve the non-forcing default used by existing Rust callers.
    pub fn force(&self) -> bool {
        self.force.unwrap_or(false)
    }

    pub fn group(&self) -> &CheetahString {
        &self.group
    }

    pub fn topic(&self) -> &CheetahString {
        &self.topic
    }

    pub fn timestamp(&self) -> u64 {
        self.timestamp
    }

    pub fn namesrv_addr(&self) -> Option<&str> {
        self.namesrv_addr.as_deref()
    }

    pub(crate) fn admin_builder(&self) -> AdminBuilder {
        let builder = AdminBuilder::new();
        match self.namesrv_addr.as_deref() {
            Some(addr) => builder.namesrv_addr(addr),
            None => builder,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResetOffsetByTimeOldRequest {
    group: CheetahString,
    topic: CheetahString,
    timestamp: u64,
    force: bool,
    cluster: Option<CheetahString>,
    namesrv_addr: Option<String>,
}

impl ResetOffsetByTimeOldRequest {
    pub fn try_new(
        group: impl Into<String>,
        topic: impl Into<String>,
        timestamp: u64,
        force: Option<bool>,
        cluster: Option<String>,
        namesrv_addr: Option<String>,
    ) -> CanonicalResult<Self> {
        Ok(Self {
            group: trim_required_cheetah("group", group)?,
            topic: trim_required_cheetah("topic", topic)?,
            timestamp,
            force: force.unwrap_or(true),
            cluster: trim_optional_string(cluster)
                .map(|cluster| trim_required_cheetah("cluster", cluster))
                .transpose()?,
            namesrv_addr: trim_optional_string(namesrv_addr),
        })
    }

    pub fn group(&self) -> &CheetahString {
        &self.group
    }

    pub fn topic(&self) -> &CheetahString {
        &self.topic
    }

    pub fn timestamp(&self) -> u64 {
        self.timestamp
    }

    pub fn force(&self) -> bool {
        self.force
    }

    pub fn cluster(&self) -> Option<&CheetahString> {
        self.cluster.as_ref()
    }

    pub fn namesrv_addr(&self) -> Option<&str> {
        self.namesrv_addr.as_deref()
    }

    pub(crate) fn admin_builder(&self) -> AdminBuilder {
        let builder = AdminBuilder::new();
        match self.namesrv_addr.as_deref() {
            Some(addr) => builder.namesrv_addr(addr),
            None => builder,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ResetOffsetByTimeResult {
    Current(HashMap<MessageQueue, u64>),
    Legacy {
        rollback_stats: Vec<RollbackStats>,
        current_error: String,
    },
}

// Keep both typed RPC errors without exposing broker remarks in public output.
#[derive(Debug)]
struct ResetFailures {
    current: ClientError,
    legacy: rocketmq_error::Error,
}

impl std::fmt::Display for ResetFailures {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "reset returned ConsumerNotOnline (206), legacy reset failed ({})",
            self.legacy.descriptor().code().as_str()
        )
    }
}

impl std::error::Error for ResetFailures {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.current)
    }
}

pub struct OffsetService;

impl OffsetService {
    pub async fn clone_group_offset_by_request_with_credentials(
        request: CloneGroupOffsetRequest,
        credentials: Option<crate::core::security::AdminCredentials>,
        client_runtime: std::sync::Arc<rocketmq_client_rust::ClientRuntime>,
    ) -> CanonicalResult<()> {
        let mut admin = admin_builder_with_credentials(request.admin_builder(), credentials, client_runtime.clone())
            .build_and_start()
            .await
            .map_err(crate::IntoCanonicalError::into_canonical_error)?;
        let result = admin
            .clone_group_offset(
                request.src_group().clone(),
                request.dest_group().clone(),
                request.topic().clone(),
                request.offline(),
            )
            .await
            .map_err(|error| errors::broker_operation_failed_by("clone_group_offset", error));
        admin.shutdown().await;
        result
    }

    pub async fn query_consumer_status_by_request_with_credentials(
        request: ConsumerStatusQueryRequest,
        credentials: Option<crate::core::security::AdminCredentials>,
        client_runtime: std::sync::Arc<rocketmq_client_rust::ClientRuntime>,
    ) -> CanonicalResult<ConsumerStatusResult> {
        let mut admin = admin_builder_with_credentials(request.admin_builder(), credentials, client_runtime.clone())
            .build_and_start()
            .await
            .map_err(crate::IntoCanonicalError::into_canonical_error)?;
        let result = Self::query_consumer_status_with_admin(&admin, &request).await;
        admin.shutdown().await;
        result
    }

    pub(crate) async fn query_consumer_status_with_admin(
        admin: &DefaultMQAdminExt,
        request: &ConsumerStatusQueryRequest,
    ) -> CanonicalResult<ConsumerStatusResult> {
        let consumer_status_table = admin
            .get_consume_status(
                request.topic().clone(),
                request.group().clone(),
                request.origin_client_id().clone(),
            )
            .await
            .map_err(crate::IntoCanonicalError::into_canonical_error)?;
        let mut rows = Vec::new();
        for (client_id, mq_table) in consumer_status_table {
            for (mq, offset) in mq_table {
                rows.push(ConsumerStatusRow {
                    client_id: client_id.clone(),
                    broker_name: mq.broker_name().clone(),
                    queue_id: mq.queue_id(),
                    offset,
                });
            }
        }
        rows.sort_by(|left, right| {
            left.client_id
                .cmp(&right.client_id)
                .then_with(|| left.broker_name.cmp(&right.broker_name))
                .then_with(|| left.queue_id.cmp(&right.queue_id))
        });

        Ok(ConsumerStatusResult { rows })
    }

    pub async fn skip_accumulated_message_by_request_with_credentials(
        request: SkipAccumulatedMessageRequest,
        credentials: Option<crate::core::security::AdminCredentials>,
        client_runtime: std::sync::Arc<rocketmq_client_rust::ClientRuntime>,
    ) -> CanonicalResult<SkipAccumulatedMessageResult> {
        let mut admin = admin_builder_with_credentials(request.admin_builder(), credentials, client_runtime.clone())
            .build_and_start()
            .await
            .map_err(crate::IntoCanonicalError::into_canonical_error)?;
        let result = Self::skip_accumulated_message_with_admin(&mut admin, &request).await;
        admin.shutdown().await;
        result
    }

    pub(crate) async fn skip_accumulated_message_with_admin(
        admin: &mut DefaultMQAdminExt,
        request: &SkipAccumulatedMessageRequest,
    ) -> CanonicalResult<SkipAccumulatedMessageResult> {
        match admin
            .reset_offset_by_timestamp(
                request.cluster().cloned(),
                request.topic().clone(),
                request.group().clone(),
                SKIP_TO_LATEST_TIMESTAMP,
                request.force(),
            )
            .await
        {
            Ok(offset_table) => Ok(SkipAccumulatedMessageResult::Current(offset_table)),
            Err(err) => {
                if !super::operator::active()
                    && errors::broker_response_code(&err)
                        .is_some_and(|code| ResponseCode::from(code) == ResponseCode::ConsumerNotOnline)
                {
                    let rollback_stats = admin
                        .reset_offset_by_timestamp_old(
                            request.cluster().cloned(),
                            request.group().clone(),
                            request.topic().clone(),
                            SKIP_TO_LATEST_TIMESTAMP,
                            request.force(),
                        )
                        .await
                        .map_err(crate::IntoCanonicalError::into_canonical_error)?;
                    Ok(SkipAccumulatedMessageResult::Legacy(rollback_stats))
                } else {
                    Err(crate::IntoCanonicalError::into_canonical_error(err))
                }
            }
        }
    }

    pub async fn reset_offset_by_time_by_request_with_credentials(
        request: ResetOffsetByTimeRequest,
        credentials: Option<crate::core::security::AdminCredentials>,
        client_runtime: std::sync::Arc<rocketmq_client_rust::ClientRuntime>,
    ) -> CanonicalResult<ResetOffsetByTimeResult> {
        let mut admin = admin_builder_with_credentials(request.admin_builder(), credentials, client_runtime.clone())
            .build_and_start()
            .await
            .map_err(crate::IntoCanonicalError::into_canonical_error)?;
        let result = Self::reset_offset_by_time_with_admin(&mut admin, &request).await;
        admin.shutdown().await;
        result
    }

    pub(crate) async fn reset_offset_by_time_with_admin(
        admin: &mut DefaultMQAdminExt,
        request: &ResetOffsetByTimeRequest,
    ) -> CanonicalResult<ResetOffsetByTimeResult> {
        Self::reset_with(
            request.force(),
            |force| {
                admin.reset_consumer_offset_checked_in_cluster(
                    request.cluster(),
                    request.topic().clone(),
                    request.group().clone(),
                    request.timestamp(),
                    force,
                )
            },
            |force| {
                admin.reset_consumer_offset_legacy_checked_in_cluster(
                    request.cluster(),
                    request.topic().clone(),
                    request.group().clone(),
                    request.timestamp(),
                    force,
                )
            },
        )
        .await
    }

    async fn reset_with<Current, Legacy>(
        force: bool,
        current: impl FnOnce(bool) -> Current,
        legacy: impl FnOnce(bool) -> Legacy,
    ) -> CanonicalResult<ResetOffsetByTimeResult>
    where
        Current: std::future::Future<Output = Result<HashMap<MessageQueue, u64>, ConsumerOffsetResetError>>,
        Legacy: std::future::Future<Output = Result<Vec<RollbackStats>, ConsumerOffsetResetError>>,
    {
        match current(force).await {
            Ok(offset_table) => Ok(ResetOffsetByTimeResult::Current(offset_table)),
            Err(ConsumerOffsetResetError::Broker(err))
                if errors::mutation_response_code(&err) == Some(ResponseCode::ConsumerNotOnline) =>
            {
                let rollback_stats = legacy(force).await.map_err(|legacy| {
                    let legacy = Self::reset_error("resetOffsetByTimeOld", legacy);
                    let context = legacy.context().clone();
                    rocketmq_error::Error::caused_by(legacy.descriptor(), ResetFailures { current: err, legacy })
                        .with_context(context)
                })?;
                Ok(ResetOffsetByTimeResult::Legacy {
                    rollback_stats,
                    current_error: "ConsumerNotOnline (206)".to_owned(),
                })
            }
            Err(error) => Err(Self::reset_error("resetOffsetByTime", error)),
        }
    }

    fn reset_error(operation: &'static str, error: ConsumerOffsetResetError) -> rocketmq_error::Error {
        match error {
            // A NameServer cannot confirm consumer liveness on either lookup.
            ConsumerOffsetResetError::Resolution(err)
                if errors::mutation_response_code(&err) == Some(ResponseCode::ConsumerNotOnline) =>
            {
                rocketmq_error::Error::caused_by(&rocketmq_error::ROUTE_TOPIC_INCONSISTENT, err)
            }
            ConsumerOffsetResetError::Resolution(err) | ConsumerOffsetResetError::Broker(err) => {
                errors::mutation_error(operation, err)
            }
        }
    }

    pub async fn reset_offset_by_time_old_by_request_with_credentials(
        request: ResetOffsetByTimeOldRequest,
        credentials: Option<crate::core::security::AdminCredentials>,
        client_runtime: std::sync::Arc<rocketmq_client_rust::ClientRuntime>,
    ) -> CanonicalResult<Vec<RollbackStats>> {
        let mut admin = admin_builder_with_credentials(request.admin_builder(), credentials, client_runtime.clone())
            .build_and_start()
            .await
            .map_err(crate::IntoCanonicalError::into_canonical_error)?;
        let result = Self::reset_offset_by_time_old_with_admin(&admin, &request).await;
        admin.shutdown().await;
        result
    }

    pub(crate) async fn reset_offset_by_time_old_with_admin(
        admin: &DefaultMQAdminExt,
        request: &ResetOffsetByTimeOldRequest,
    ) -> CanonicalResult<Vec<RollbackStats>> {
        admin
            .reset_offset_by_timestamp_old(
                request.cluster().cloned(),
                request.group().clone(),
                request.topic().clone(),
                request.timestamp(),
                request.force(),
            )
            .await
            .map_err(crate::IntoCanonicalError::into_canonical_error)
    }
}

fn admin_builder_with_credentials(
    builder: AdminBuilder,
    credentials: Option<crate::core::security::AdminCredentials>,
    client_runtime: std::sync::Arc<rocketmq_client_rust::ClientRuntime>,
) -> AdminBuilder {
    let builder = builder.client_runtime(client_runtime);
    match credentials {
        Some(hook) => builder.credentials(hook),
        None => builder,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use rocketmq_client_rust::MQClientException;
    use std::cell::Cell;
    use std::future::ready;

    #[tokio::test]
    async fn reset_by_time_preserves_non_offline_errors_without_a_second_write() {
        for error in [
            ClientError::from_error(rocketmq_error::Error::new(&rocketmq_error::CORE_OPERATION_TIMED_OUT)),
            ClientError::from_error(rocketmq_error::Error::new(&rocketmq_error::AUTH_PERMISSION_DENIED)),
            ClientError::from(MQClientException::new_with_code(999, "offline")),
        ] {
            let current_calls = Cell::new(0);
            let legacy_calls = Cell::new(0);
            let result = OffsetService::reset_with(
                false,
                |force| {
                    assert!(!force);
                    current_calls.set(current_calls.get() + 1);
                    ready(Err(ConsumerOffsetResetError::Broker(error.clone())))
                },
                |_| {
                    legacy_calls.set(legacy_calls.get() + 1);
                    ready(Ok(Vec::new()))
                },
            )
            .await;
            assert_eq!((current_calls.get(), legacy_calls.get()), (1, 0));
            assert_eq!(result.unwrap_err().code(), error.descriptor().code());
        }
    }

    #[tokio::test]
    async fn route_failures_never_authorize_broker_fallback() {
        use std::error::Error;

        for lookup in [
            ClientError::from_error(errors::broker_response_failed("route", 206)),
            ClientError::from(MQClientException::new_with_code(206, "sensitive route remark")),
            ClientError::from_error(rocketmq_error::Error::new(&rocketmq_error::CORE_OPERATION_TIMED_OUT)),
        ] {
            let timed_out = lookup.is(&rocketmq_error::CORE_OPERATION_TIMED_OUT);
            let error = OffsetService::reset_with(
                false,
                |_| ready(Err(ConsumerOffsetResetError::Resolution(lookup))),
                |_| -> std::future::Ready<Result<Vec<RollbackStats>, ConsumerOffsetResetError>> {
                    panic!("route failure triggered a legacy reset")
                },
            )
            .await
            .unwrap_err();
            if timed_out {
                assert_eq!(error.code(), rocketmq_error::CORE_OPERATION_TIMED_OUT.code());
            } else {
                assert_eq!(error.code(), rocketmq_error::ROUTE_TOPIC_INCONSISTENT.code());
                let cause = error.source().unwrap().downcast_ref::<ClientError>().unwrap();
                assert_eq!(
                    errors::mutation_response_code(cause),
                    Some(ResponseCode::ConsumerNotOnline)
                );
                assert!(!error.to_string().contains("sensitive route remark"));
            }
        }
    }

    #[tokio::test]
    async fn reset_rpc_denials_preserve_the_error_and_never_fall_back() {
        for denied in errors::permission_tests::denied_responses() {
            let calls = Cell::new(0);
            let error = OffsetService::reset_with(
                false,
                |_| ready(Err(ConsumerOffsetResetError::Broker(denied))),
                |_| {
                    calls.set(calls.get() + 1);
                    ready(Ok(Vec::new()))
                },
            )
            .await
            .unwrap_err();
            assert_eq!(calls.get(), 0);
            errors::permission_tests::assert_denied(&error);
        }
    }

    #[tokio::test]
    async fn reset_by_time_only_falls_back_on_a_typed_206_and_keeps_force_false() {
        for error in [
            ClientError::from_error(errors::broker_response_failed("reset", 206)),
            ClientError::from(MQClientException::new_with_code(206, "sensitive broker remark")),
        ] {
            let calls = Cell::new(0);
            let result = OffsetService::reset_with(
                false,
                |force| {
                    assert!(!force);
                    calls.set(calls.get() + 1);
                    ready(Err(ConsumerOffsetResetError::Broker(error)))
                },
                |force| {
                    assert!(!force);
                    assert_eq!(calls.get(), 1);
                    calls.set(calls.get() + 1);
                    ready(Ok(Vec::new()))
                },
            )
            .await
            .unwrap();
            let ResetOffsetByTimeResult::Legacy { current_error, .. } = result else {
                panic!("expected fallback")
            };
            assert_eq!(current_error, "ConsumerNotOnline (206)");
            assert!(!current_error.contains("sensitive broker remark"));
            assert_eq!(calls.get(), 2);
        }
        let result = OffsetService::reset_with(
            false,
            |force| {
                assert!(!force);
                ready(Ok(HashMap::new()))
            },
            |_| -> std::future::Ready<Result<Vec<RollbackStats>, ConsumerOffsetResetError>> {
                panic!("unexpected fallback")
            },
        )
        .await
        .unwrap();
        assert!(matches!(result, ResetOffsetByTimeResult::Current(_)));
    }

    #[tokio::test]
    async fn reset_by_time_keeps_both_errors_when_the_legacy_reset_fails() {
        use std::error::Error;
        let current = ClientError::from(MQClientException::new_with_code(206, "sensitive broker remark"));
        let legacy = ClientError::from_error(rocketmq_error::Error::new(&rocketmq_error::AUTH_PERMISSION_DENIED));
        let error = OffsetService::reset_with(
            false,
            |_| ready(Err(ConsumerOffsetResetError::Broker(current))),
            |_| ready(Err(ConsumerOffsetResetError::Resolution(legacy))),
        )
        .await
        .unwrap_err();
        assert_eq!(error.code(), rocketmq_error::AUTH_PERMISSION_DENIED.code());
        let failures = error.source().unwrap().downcast_ref::<ResetFailures>().unwrap();
        assert_eq!(
            failures
                .current
                .source_ref::<MQClientException>()
                .unwrap()
                .response_code(),
            206
        );
        assert_eq!(failures.legacy.descriptor().code(), error.code());
        assert!(!failures.to_string().contains("sensitive broker remark"));
    }

    #[tokio::test]
    async fn legacy_rpc_denials_after_206_preserve_both_errors() {
        use std::error::Error;
        for denied in errors::permission_tests::denied_responses() {
            let current = ClientError::from_error(errors::broker_response_failed("reset", 206));
            let error = OffsetService::reset_with(
                false,
                |_| ready(Err(ConsumerOffsetResetError::Broker(current))),
                |_| ready(Err(ConsumerOffsetResetError::Broker(denied))),
            )
            .await
            .unwrap_err();
            let failures = error.source().unwrap().downcast_ref::<ResetFailures>().unwrap();
            assert_eq!(failures.current.broker_response_code(), Some(206));
            errors::permission_tests::assert_denied(&failures.legacy);
            assert_eq!(error.code(), failures.legacy.code());
        }
    }

    #[test]
    fn clone_group_offset_request_trims_fields() {
        let request = CloneGroupOffsetRequest::try_new(" SourceGroup ", " DestGroup ", " TestTopic ", true).unwrap();
        assert_eq!(request.src_group().as_str(), "SourceGroup");
        assert_eq!(request.dest_group().as_str(), "DestGroup");
        assert_eq!(request.topic().as_str(), "TestTopic");
        assert!(request.offline());
    }

    #[test]
    fn consumer_status_query_request_trims_fields() {
        let request =
            ConsumerStatusQueryRequest::try_new(" TestGroup ", " TestTopic ", Some(" client-a ".into())).unwrap();
        assert_eq!(request.group().as_str(), "TestGroup");
        assert_eq!(request.topic().as_str(), "TestTopic");
        assert_eq!(request.origin_client_id().as_str(), "client-a");
    }

    #[test]
    fn skip_accumulated_message_request_defaults_force_and_trims() {
        let request = SkipAccumulatedMessageRequest::try_new(
            " TestGroup ",
            " TestTopic ",
            Some(" DefaultCluster ".into()),
            None,
            Some(" 127.0.0.1:9876 ".into()),
        )
        .unwrap();
        assert_eq!(request.group().as_str(), "TestGroup");
        assert_eq!(request.topic().as_str(), "TestTopic");
        assert_eq!(request.cluster().unwrap().as_str(), "DefaultCluster");
        assert!(request.force());
    }

    #[test]
    fn reset_offset_by_time_request_trims_fields() {
        let request = ResetOffsetByTimeRequest::try_new(" TestGroup ", " TestTopic ", 1234)
            .unwrap()
            .with_optional_namesrv_addr(Some(" 127.0.0.1:9876 ".into()));

        assert_eq!(request.group().as_str(), "TestGroup");
        assert_eq!(request.topic().as_str(), "TestTopic");
        assert_eq!(request.timestamp(), 1234);
        assert_eq!(request.namesrv_addr(), Some("127.0.0.1:9876"));
    }

    #[test]
    fn reset_by_time_keeps_the_default_wire_shape_and_rejects_an_empty_cluster() {
        let original = serde_json::json!({"group":"billing","topic":"Orders","timestamp":1234,"namesrv_addr":null});
        let request: ResetOffsetByTimeRequest = serde_json::from_value(original.clone()).unwrap();
        assert_eq!(serde_json::to_value(&request).unwrap(), original);
        assert!(!request.force());
        assert!(request.cluster().is_none());
        assert!(request.with_cluster(Some(" ".into())).is_err());
    }

    #[test]
    fn reset_offset_by_time_old_request_trims_fields() {
        let request = ResetOffsetByTimeOldRequest::try_new(
            " TestGroup ",
            " TestTopic ",
            1234,
            Some(false),
            Some(" DefaultCluster ".into()),
            Some(" 127.0.0.1:9876 ".into()),
        )
        .unwrap();

        assert_eq!(request.group().as_str(), "TestGroup");
        assert_eq!(request.topic().as_str(), "TestTopic");
        assert_eq!(request.cluster().unwrap().as_str(), "DefaultCluster");
        assert_eq!(request.timestamp(), 1234);
        assert!(!request.force());
        assert_eq!(request.namesrv_addr(), Some("127.0.0.1:9876"));
    }
}
