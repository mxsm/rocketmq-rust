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

//! Authentication and authorization admin service models and operations.

use cheetah_string::CheetahString;
use rocketmq_client_rust::{AuthAdmin as _, RouteAdmin as _};
use rocketmq_error::REDACTED;
use rocketmq_protocol::protocol::body::acl_info::AclInfo;
use rocketmq_protocol::protocol::body::acl_info::PolicyEntryInfo;
use rocketmq_protocol::protocol::body::acl_info::PolicyInfo;
use rocketmq_protocol::protocol::body::user_info::UserInfo;
use serde::Deserialize;
use serde::Serialize;
use std::fmt;

use crate::client_adapter::services::admin::AdminBuilder;
use crate::client_adapter::services::error_view::ClusterReadPolicy;
use crate::client_adapter::services::resolver::BrokerAddressResolver;
use crate::client_adapter::services::stable_error_code;
use crate::client_adapter::services::stable_error_message;
use rocketmq_client_rust::DefaultMQAdminExt;
use rocketmq_error::Error as CanonicalError;
use rocketmq_error::Result as CanonicalResult;

mod copy;

// Keep per-broker failures for partial results, including a successful
// lookup that returned no matching records.
fn collect_auth_reads<T>(
    policy: ClusterReadPolicy,
    results: Vec<(CheetahString, CanonicalResult<T>)>,
) -> CanonicalResult<(Vec<T::Item>, Vec<CheetahString>)>
where
    T: IntoIterator,
{
    policy.check(results.iter().map(|(_, reply)| reply.as_ref().err()))?;
    let mut records = Vec::new();
    let mut failed_broker_addrs = Vec::new();
    for (broker, reply) in results {
        match reply {
            Ok(rows) => records.extend(rows),
            Err(_) => failed_broker_addrs.push(broker),
        }
    }
    Ok((records, failed_broker_addrs))
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum AuthTarget {
    BrokerAddr(CheetahString),
    ClusterName(CheetahString),
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CreateUserRequest {
    target: AuthTarget,
    username: CheetahString,
    password: CheetahString,
    user_type: CheetahString,
    namesrv_addr: Option<String>,
}

impl fmt::Debug for CreateUserRequest {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("CreateUserRequest")
            .field("target", &self.target)
            .field("username", &self.username)
            .field("password", &REDACTED)
            .field("user_type", &self.user_type)
            .field("namesrv_addr", &self.namesrv_addr)
            .finish()
    }
}

impl CreateUserRequest {
    pub fn try_new(
        broker_addr: Option<String>,
        cluster_name: Option<String>,
        username: impl Into<String>,
        password: impl Into<String>,
        user_type: Option<String>,
    ) -> CanonicalResult<Self> {
        Ok(Self {
            target: target_from_options(broker_addr, cluster_name)?,
            username: trim_required_cheetah("username", username)?,
            password: trim_required_cheetah("password", password)?,
            user_type: trim_optional_string(user_type)
                .map(CheetahString::from)
                .unwrap_or_default(),
            namesrv_addr: None,
        })
    }

    pub fn with_optional_namesrv_addr(mut self, namesrv_addr: Option<String>) -> Self {
        self.namesrv_addr = trim_optional_string(namesrv_addr);
        self
    }

    pub fn target(&self) -> &AuthTarget {
        &self.target
    }

    pub fn username(&self) -> &CheetahString {
        &self.username
    }

    pub fn password(&self) -> &CheetahString {
        &self.password
    }

    pub fn user_type(&self) -> &CheetahString {
        &self.user_type
    }

    pub fn namesrv_addr(&self) -> Option<&str> {
        self.namesrv_addr.as_deref()
    }

    pub(crate) fn admin_builder(&self) -> AdminBuilder {
        builder_with_namesrv(self.namesrv_addr())
    }
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UpdateUserRequest {
    target: AuthTarget,
    username: CheetahString,
    password: Option<CheetahString>,
    user_type: Option<CheetahString>,
    user_status: Option<CheetahString>,
    namesrv_addr: Option<String>,
}

impl fmt::Debug for UpdateUserRequest {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("UpdateUserRequest")
            .field("target", &self.target)
            .field("username", &self.username)
            .field("password", &self.password.as_ref().map(|_| REDACTED))
            .field("user_type", &self.user_type)
            .field("user_status", &self.user_status)
            .field("namesrv_addr", &self.namesrv_addr)
            .finish()
    }
}

impl UpdateUserRequest {
    pub fn try_new(
        broker_addr: Option<String>,
        cluster_name: Option<String>,
        username: impl Into<String>,
        password: Option<String>,
        user_type: Option<String>,
        user_status: Option<String>,
    ) -> CanonicalResult<Self> {
        let password = trim_optional_string(password).map(CheetahString::from);
        let user_type = trim_optional_string(user_type).map(CheetahString::from);
        let user_status = trim_optional_string(user_status).map(CheetahString::from);
        if password.is_none() && user_type.is_none() && user_status.is_none() {
            return Err(crate::client_adapter::services::errors::admin_validation_failed(
                "updateField",
                "at least one of password, userType, or userStatus must be provided",
            ));
        }

        Ok(Self {
            target: target_from_options(broker_addr, cluster_name)?,
            username: trim_required_cheetah("username", username)?,
            password,
            user_type,
            user_status,
            namesrv_addr: None,
        })
    }

    pub fn with_optional_namesrv_addr(mut self, namesrv_addr: Option<String>) -> Self {
        self.namesrv_addr = trim_optional_string(namesrv_addr);
        self
    }

    pub fn target(&self) -> &AuthTarget {
        &self.target
    }

    pub fn username(&self) -> &CheetahString {
        &self.username
    }

    pub fn password(&self) -> Option<&str> {
        self.password.as_ref().map(|value| value.as_str())
    }

    pub fn user_type(&self) -> Option<&str> {
        self.user_type.as_ref().map(|value| value.as_str())
    }

    pub fn user_status(&self) -> Option<&str> {
        self.user_status.as_ref().map(|value| value.as_str())
    }

    pub(crate) fn admin_builder(&self) -> AdminBuilder {
        builder_with_namesrv(self.namesrv_addr.as_deref())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeleteUserRequest {
    target: AuthTarget,
    username: CheetahString,
    namesrv_addr: Option<String>,
}

impl DeleteUserRequest {
    pub fn try_new(
        broker_addr: Option<String>,
        cluster_name: Option<String>,
        username: impl Into<String>,
    ) -> CanonicalResult<Self> {
        Ok(Self {
            target: target_from_options(broker_addr, cluster_name)?,
            username: trim_required_cheetah("username", username)?,
            namesrv_addr: None,
        })
    }

    pub fn with_optional_namesrv_addr(mut self, namesrv_addr: Option<String>) -> Self {
        self.namesrv_addr = trim_optional_string(namesrv_addr);
        self
    }

    pub fn target(&self) -> &AuthTarget {
        &self.target
    }

    pub fn username(&self) -> &CheetahString {
        &self.username
    }

    pub(crate) fn admin_builder(&self) -> AdminBuilder {
        builder_with_namesrv(self.namesrv_addr.as_deref())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GetUserRequest {
    target: AuthTarget,
    username: CheetahString,
    namesrv_addr: Option<String>,
    #[serde(skip)]
    cluster_read_policy: ClusterReadPolicy,
}

impl GetUserRequest {
    pub fn try_new(
        broker_addr: Option<String>,
        cluster_name: Option<String>,
        username: impl Into<String>,
    ) -> CanonicalResult<Self> {
        Ok(Self {
            target: target_from_options(broker_addr, cluster_name)?,
            username: trim_required_cheetah("username", username)?,
            namesrv_addr: None,
            cluster_read_policy: ClusterReadPolicy::default(),
        })
    }

    /// Selects a local reporting policy for cluster reads. It is never serialized.
    #[must_use]
    pub fn with_cluster_read_policy(mut self, policy: ClusterReadPolicy) -> Self {
        self.cluster_read_policy = policy;
        self
    }

    pub fn with_optional_namesrv_addr(mut self, namesrv_addr: Option<String>) -> Self {
        self.namesrv_addr = trim_optional_string(namesrv_addr);
        self
    }

    pub fn target(&self) -> &AuthTarget {
        &self.target
    }

    pub fn username(&self) -> &CheetahString {
        &self.username
    }

    pub(crate) fn admin_builder(&self) -> AdminBuilder {
        builder_with_namesrv(self.namesrv_addr.as_deref())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ListUsersRequest {
    target: AuthTarget,
    filter: Option<CheetahString>,
    namesrv_addr: Option<String>,
    #[serde(skip)]
    cluster_read_policy: ClusterReadPolicy,
}

impl ListUsersRequest {
    pub fn try_new(
        broker_addr: Option<String>,
        cluster_name: Option<String>,
        filter: Option<String>,
    ) -> CanonicalResult<Self> {
        Ok(Self {
            target: target_from_options(broker_addr, cluster_name)?,
            filter: trim_optional_string(filter).map(CheetahString::from),
            namesrv_addr: None,
            cluster_read_policy: ClusterReadPolicy::default(),
        })
    }

    /// Selects a local reporting policy for cluster reads. It is never serialized.
    #[must_use]
    pub fn with_cluster_read_policy(mut self, policy: ClusterReadPolicy) -> Self {
        self.cluster_read_policy = policy;
        self
    }

    pub fn with_optional_namesrv_addr(mut self, namesrv_addr: Option<String>) -> Self {
        self.namesrv_addr = trim_optional_string(namesrv_addr);
        self
    }

    pub fn target(&self) -> &AuthTarget {
        &self.target
    }

    pub fn filter(&self) -> Option<&str> {
        self.filter.as_ref().map(|filter| filter.as_str())
    }

    pub(crate) fn admin_builder(&self) -> AdminBuilder {
        builder_with_namesrv(self.namesrv_addr.as_deref())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CopyUsersRequest {
    from_broker: CheetahString,
    to_broker: CheetahString,
    usernames: Option<Vec<CheetahString>>,
    namesrv_addr: Option<String>,
}

impl CopyUsersRequest {
    pub fn try_new(
        from_broker: impl Into<String>,
        to_broker: impl Into<String>,
        usernames: Option<String>,
    ) -> CanonicalResult<Self> {
        let usernames = usernames
            .map(|names| split_required_csv("usernames", names))
            .transpose()?;

        Ok(Self {
            from_broker: trim_required_cheetah("fromBroker", from_broker)?,
            to_broker: trim_required_cheetah("toBroker", to_broker)?,
            usernames,
            namesrv_addr: None,
        })
    }

    pub fn with_optional_namesrv_addr(mut self, namesrv_addr: Option<String>) -> Self {
        self.namesrv_addr = trim_optional_string(namesrv_addr);
        self
    }

    pub fn from_broker(&self) -> &CheetahString {
        &self.from_broker
    }

    pub fn to_broker(&self) -> &CheetahString {
        &self.to_broker
    }

    pub fn usernames(&self) -> Option<&[CheetahString]> {
        self.usernames.as_deref()
    }

    pub(crate) fn admin_builder(&self) -> AdminBuilder {
        builder_with_namesrv(self.namesrv_addr.as_deref())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CreateAclRequest {
    target: AuthTarget,
    subject: CheetahString,
    resources: Vec<CheetahString>,
    actions: Vec<CheetahString>,
    decision: CheetahString,
    source_ips: Vec<CheetahString>,
    namesrv_addr: Option<String>,
}

impl CreateAclRequest {
    pub fn try_new(
        broker_addr: Option<String>,
        cluster_name: Option<String>,
        subject: impl Into<String>,
        resources: impl Into<String>,
        actions: impl Into<String>,
        decision: impl Into<String>,
        source_ip: Option<String>,
    ) -> CanonicalResult<Self> {
        Ok(Self {
            target: target_from_options(broker_addr, cluster_name)?,
            subject: trim_required_cheetah("subject", subject)?,
            resources: split_required_csv("resources", resources)?,
            actions: split_required_csv("actions", actions)?,
            decision: trim_required_cheetah("decision", decision)?,
            source_ips: split_optional_csv(source_ip),
            namesrv_addr: None,
        })
    }

    pub fn with_optional_namesrv_addr(mut self, namesrv_addr: Option<String>) -> Self {
        self.namesrv_addr = trim_optional_string(namesrv_addr);
        self
    }

    pub fn target(&self) -> &AuthTarget {
        &self.target
    }

    pub fn subject(&self) -> &CheetahString {
        &self.subject
    }

    pub fn resources(&self) -> &[CheetahString] {
        &self.resources
    }

    pub fn actions(&self) -> &[CheetahString] {
        &self.actions
    }

    pub fn decision(&self) -> &CheetahString {
        &self.decision
    }

    pub fn source_ips(&self) -> &[CheetahString] {
        &self.source_ips
    }

    pub fn namesrv_addr(&self) -> Option<&str> {
        self.namesrv_addr.as_deref()
    }

    pub fn build_acl_info(&self) -> AclInfo {
        build_acl_info(
            &self.subject,
            &self.resources,
            &self.actions,
            &self.decision,
            &self.source_ips,
        )
    }

    pub(crate) fn admin_builder(&self) -> AdminBuilder {
        builder_with_namesrv(self.namesrv_addr())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UpdateAclRequest {
    target: AuthTarget,
    subject: CheetahString,
    resources: Vec<CheetahString>,
    actions: Vec<CheetahString>,
    decision: CheetahString,
    source_ips: Vec<CheetahString>,
    namesrv_addr: Option<String>,
}

impl UpdateAclRequest {
    pub fn try_new(
        broker_addr: Option<String>,
        cluster_name: Option<String>,
        subject: impl Into<String>,
        resources: impl Into<String>,
        actions: impl Into<String>,
        decision: impl Into<String>,
        source_ip: Option<String>,
    ) -> CanonicalResult<Self> {
        Ok(Self {
            target: target_from_options(broker_addr, cluster_name)?,
            subject: trim_required_cheetah("subject", subject)?,
            resources: split_required_csv("resources", resources)?,
            actions: split_required_csv("actions", actions)?,
            decision: trim_required_cheetah("decision", decision)?,
            source_ips: split_optional_csv(source_ip),
            namesrv_addr: None,
        })
    }

    pub fn with_optional_namesrv_addr(mut self, namesrv_addr: Option<String>) -> Self {
        self.namesrv_addr = trim_optional_string(namesrv_addr);
        self
    }

    pub fn target(&self) -> &AuthTarget {
        &self.target
    }

    pub fn subject(&self) -> &CheetahString {
        &self.subject
    }

    pub fn resources(&self) -> &[CheetahString] {
        &self.resources
    }

    pub fn actions(&self) -> &[CheetahString] {
        &self.actions
    }

    pub fn decision(&self) -> &CheetahString {
        &self.decision
    }

    pub fn source_ips(&self) -> &[CheetahString] {
        &self.source_ips
    }

    pub fn build_acl_info(&self) -> AclInfo {
        build_acl_info(
            &self.subject,
            &self.resources,
            &self.actions,
            &self.decision,
            &self.source_ips,
        )
    }

    pub(crate) fn admin_builder(&self) -> AdminBuilder {
        builder_with_namesrv(self.namesrv_addr.as_deref())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeleteAclRequest {
    target: AuthTarget,
    subject: CheetahString,
    resource: Option<CheetahString>,
    namesrv_addr: Option<String>,
}

impl DeleteAclRequest {
    pub fn try_new(
        broker_addr: Option<String>,
        cluster_name: Option<String>,
        subject: impl Into<String>,
        resource: Option<String>,
    ) -> CanonicalResult<Self> {
        Ok(Self {
            target: target_from_options(broker_addr, cluster_name)?,
            subject: trim_required_cheetah("subject", subject)?,
            resource: trim_optional_string(resource).map(CheetahString::from),
            namesrv_addr: None,
        })
    }

    pub fn with_optional_namesrv_addr(mut self, namesrv_addr: Option<String>) -> Self {
        self.namesrv_addr = trim_optional_string(namesrv_addr);
        self
    }

    pub fn target(&self) -> &AuthTarget {
        &self.target
    }

    pub fn subject(&self) -> &CheetahString {
        &self.subject
    }

    pub fn resource(&self) -> Option<&str> {
        self.resource.as_ref().map(|resource| resource.as_str())
    }

    pub(crate) fn admin_builder(&self) -> AdminBuilder {
        builder_with_namesrv(self.namesrv_addr.as_deref())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GetAclRequest {
    target: AuthTarget,
    subject: CheetahString,
    namesrv_addr: Option<String>,
    #[serde(skip)]
    cluster_read_policy: ClusterReadPolicy,
}

impl GetAclRequest {
    pub fn try_new(
        broker_addr: Option<String>,
        cluster_name: Option<String>,
        subject: impl Into<String>,
    ) -> CanonicalResult<Self> {
        Ok(Self {
            target: target_from_options(broker_addr, cluster_name)?,
            subject: trim_required_cheetah("subject", subject)?,
            namesrv_addr: None,
            cluster_read_policy: ClusterReadPolicy::default(),
        })
    }

    /// Selects a local reporting policy for cluster reads. It is never serialized.
    #[must_use]
    pub fn with_cluster_read_policy(mut self, policy: ClusterReadPolicy) -> Self {
        self.cluster_read_policy = policy;
        self
    }

    pub fn with_optional_namesrv_addr(mut self, namesrv_addr: Option<String>) -> Self {
        self.namesrv_addr = trim_optional_string(namesrv_addr);
        self
    }

    pub fn target(&self) -> &AuthTarget {
        &self.target
    }

    pub fn subject(&self) -> &CheetahString {
        &self.subject
    }

    pub(crate) fn admin_builder(&self) -> AdminBuilder {
        builder_with_namesrv(self.namesrv_addr.as_deref())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ListAclRequest {
    target: AuthTarget,
    subject_filter: Option<CheetahString>,
    resource_filter: Option<CheetahString>,
    namesrv_addr: Option<String>,
    #[serde(skip)]
    cluster_read_policy: ClusterReadPolicy,
}

impl ListAclRequest {
    pub fn try_new(
        broker_addr: Option<String>,
        cluster_name: Option<String>,
        subject_filter: Option<String>,
    ) -> CanonicalResult<Self> {
        Ok(Self {
            target: target_from_options(broker_addr, cluster_name)?,
            subject_filter: trim_optional_string(subject_filter).map(CheetahString::from),
            resource_filter: None,
            namesrv_addr: None,
            cluster_read_policy: ClusterReadPolicy::default(),
        })
    }

    pub fn with_resource_filter(mut self, resource_filter: Option<String>) -> Self {
        self.resource_filter = trim_optional_string(resource_filter).map(CheetahString::from);
        self
    }

    /// Selects a local reporting policy for cluster reads. It is never serialized.
    #[must_use]
    pub fn with_cluster_read_policy(mut self, policy: ClusterReadPolicy) -> Self {
        self.cluster_read_policy = policy;
        self
    }

    pub fn with_optional_namesrv_addr(mut self, namesrv_addr: Option<String>) -> Self {
        self.namesrv_addr = trim_optional_string(namesrv_addr);
        self
    }

    pub fn target(&self) -> &AuthTarget {
        &self.target
    }

    pub fn subject_filter(&self) -> Option<&str> {
        self.subject_filter.as_ref().map(|filter| filter.as_str())
    }

    pub fn resource_filter(&self) -> Option<&str> {
        self.resource_filter.as_ref().map(|filter| filter.as_str())
    }

    pub(crate) fn admin_builder(&self) -> AdminBuilder {
        builder_with_namesrv(self.namesrv_addr.as_deref())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CopyAclRequest {
    from_broker: CheetahString,
    to_broker: CheetahString,
    subjects: Option<Vec<CheetahString>>,
    namesrv_addr: Option<String>,
}

impl CopyAclRequest {
    pub fn try_new(
        from_broker: impl Into<String>,
        to_broker: impl Into<String>,
        subjects: Option<String>,
    ) -> CanonicalResult<Self> {
        let subjects = subjects
            .map(|names| split_required_csv("subjects", names))
            .transpose()?;

        Ok(Self {
            from_broker: trim_required_cheetah("fromBroker", from_broker)?,
            to_broker: trim_required_cheetah("toBroker", to_broker)?,
            subjects,
            namesrv_addr: None,
        })
    }

    pub fn with_optional_namesrv_addr(mut self, namesrv_addr: Option<String>) -> Self {
        self.namesrv_addr = trim_optional_string(namesrv_addr);
        self
    }

    pub fn from_broker(&self) -> &CheetahString {
        &self.from_broker
    }

    pub fn to_broker(&self) -> &CheetahString {
        &self.to_broker
    }

    pub fn subjects(&self) -> Option<&[CheetahString]> {
        self.subjects.as_deref()
    }

    pub(crate) fn admin_builder(&self) -> AdminBuilder {
        builder_with_namesrv(self.namesrv_addr.as_deref())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuthOperationResult {
    pub broker_addrs: Vec<CheetahString>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuthOperationFailure {
    pub broker_addr: CheetahString,
    pub error_code: String,
    pub error: String,
}

impl AuthOperationFailure {
    pub fn from_error(broker_addr: CheetahString, error: &CanonicalError) -> Self {
        Self {
            broker_addr,
            error_code: stable_error_code(error),
            error: stable_error_message(error),
        }
    }

    pub fn from_operation_error(
        broker_addr: CheetahString,
        operation: impl Into<String>,
        error: &CanonicalError,
    ) -> Self {
        let operation = operation.into();
        Self {
            broker_addr,
            error_code: stable_error_code(error),
            error: format!("{}: {}", operation, stable_error_message(error)),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GetUserResult {
    pub users: Vec<UserInfo>,
    pub failed_broker_addrs: Vec<CheetahString>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ListUsersResult {
    pub users: Vec<UserInfo>,
    pub failed_broker_addrs: Vec<CheetahString>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GetAclResult {
    pub acl_infos: Vec<AclInfo>,
    pub failed_broker_addrs: Vec<CheetahString>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ListAclResult {
    pub acl_infos: Vec<AclInfo>,
    pub failed_broker_addrs: Vec<CheetahString>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CopyUsersResult {
    pub copied_usernames: Vec<CheetahString>,
    pub skipped_usernames: Vec<CheetahString>,
    pub failures: Vec<AuthOperationFailure>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CopyAclResult {
    pub copied_subjects: Vec<CheetahString>,
    pub skipped_subjects: Vec<CheetahString>,
    pub failures: Vec<AuthOperationFailure>,
}

pub struct AuthService;

impl AuthService {
    pub async fn create_user_by_request_with_credentials(
        request: CreateUserRequest,
        credentials: Option<crate::core::security::AdminCredentials>,
        client_runtime: std::sync::Arc<rocketmq_client_rust::ClientRuntime>,
    ) -> CanonicalResult<AuthOperationResult> {
        let mut admin = admin_builder_with_credentials(request.admin_builder(), credentials, client_runtime.clone())
            .build_and_start()
            .await
            .map_err(crate::IntoCanonicalError::into_canonical_error)?;
        let result = Self::create_user_with_admin(&admin, &request).await;
        admin.shutdown().await;
        result
    }

    pub(crate) async fn create_user_with_admin(
        admin: &DefaultMQAdminExt,
        request: &CreateUserRequest,
    ) -> CanonicalResult<AuthOperationResult> {
        let broker_addrs = resolve_master_and_slave_targets(admin, request.target())
            .await
            .map_err(crate::IntoCanonicalError::into_canonical_error)?;
        for broker_addr in &broker_addrs {
            admin
                .create_user(
                    broker_addr.clone(),
                    request.username().clone(),
                    request.password().clone(),
                    request.user_type().clone(),
                )
                .await
                .map_err(crate::IntoCanonicalError::into_canonical_error)?;
        }
        Ok(AuthOperationResult { broker_addrs })
    }

    pub async fn update_user_by_request_with_credentials(
        request: UpdateUserRequest,
        credentials: Option<crate::core::security::AdminCredentials>,
        client_runtime: std::sync::Arc<rocketmq_client_rust::ClientRuntime>,
    ) -> CanonicalResult<AuthOperationResult> {
        let mut admin = admin_builder_with_credentials(request.admin_builder(), credentials, client_runtime.clone())
            .build_and_start()
            .await
            .map_err(crate::IntoCanonicalError::into_canonical_error)?;
        let result = Self::update_user_with_admin(&admin, &request).await;
        admin.shutdown().await;
        result
    }

    pub(crate) async fn update_user_with_admin(
        admin: &DefaultMQAdminExt,
        request: &UpdateUserRequest,
    ) -> CanonicalResult<AuthOperationResult> {
        let broker_addrs = resolve_master_targets(admin, request.target())
            .await
            .map_err(crate::IntoCanonicalError::into_canonical_error)?;
        for broker_addr in &broker_addrs {
            admin
                .update_user(
                    broker_addr.clone(),
                    request.username().clone(),
                    request.password.clone().unwrap_or_default(),
                    request.user_type.clone().unwrap_or_default(),
                    request.user_status.clone().unwrap_or_default(),
                )
                .await
                .map_err(crate::IntoCanonicalError::into_canonical_error)?;
        }
        Ok(AuthOperationResult { broker_addrs })
    }

    pub async fn delete_user_by_request_with_credentials(
        request: DeleteUserRequest,
        credentials: Option<crate::core::security::AdminCredentials>,
        client_runtime: std::sync::Arc<rocketmq_client_rust::ClientRuntime>,
    ) -> CanonicalResult<AuthOperationResult> {
        let mut admin = admin_builder_with_credentials(request.admin_builder(), credentials, client_runtime.clone())
            .build_and_start()
            .await
            .map_err(crate::IntoCanonicalError::into_canonical_error)?;
        let result = Self::delete_user_with_admin(&admin, &request).await;
        admin.shutdown().await;
        result
    }

    pub(crate) async fn delete_user_with_admin(
        admin: &DefaultMQAdminExt,
        request: &DeleteUserRequest,
    ) -> CanonicalResult<AuthOperationResult> {
        let broker_addrs = resolve_master_and_slave_targets(admin, request.target())
            .await
            .map_err(crate::IntoCanonicalError::into_canonical_error)?;
        for broker_addr in &broker_addrs {
            admin
                .delete_user(broker_addr.clone(), request.username().clone())
                .await
                .map_err(crate::IntoCanonicalError::into_canonical_error)?;
        }
        Ok(AuthOperationResult { broker_addrs })
    }

    pub async fn get_user_by_request_with_credentials(
        request: GetUserRequest,
        credentials: Option<crate::core::security::AdminCredentials>,
        client_runtime: std::sync::Arc<rocketmq_client_rust::ClientRuntime>,
    ) -> CanonicalResult<GetUserResult> {
        let mut admin = admin_builder_with_credentials(request.admin_builder(), credentials, client_runtime.clone())
            .build_and_start()
            .await
            .map_err(crate::IntoCanonicalError::into_canonical_error)?;
        let result = Self::get_user_with_admin(&admin, &request).await;
        admin.shutdown().await;
        result
    }

    pub(crate) async fn get_user_with_admin(
        admin: &DefaultMQAdminExt,
        request: &GetUserRequest,
    ) -> CanonicalResult<GetUserResult> {
        match request.target() {
            AuthTarget::BrokerAddr(broker_addr) => {
                let user = admin
                    .get_user(broker_addr.clone(), request.username().clone())
                    .await
                    .map_err(crate::IntoCanonicalError::into_canonical_error)?;
                Ok(GetUserResult {
                    users: user.into_iter().collect(),
                    failed_broker_addrs: Vec::new(),
                })
            }
            AuthTarget::ClusterName(_) => {
                let broker_addrs = resolve_master_targets(admin, request.target())
                    .await
                    .map_err(crate::IntoCanonicalError::into_canonical_error)?;
                let results = futures::future::join_all(broker_addrs.into_iter().map(|broker_addr| async move {
                    let reply = admin
                        .get_user(broker_addr.clone(), request.username().clone())
                        .await
                        .map_err(crate::IntoCanonicalError::into_canonical_error);
                    (broker_addr, reply)
                }))
                .await;

                let (users, failed_broker_addrs) = collect_auth_reads(request.cluster_read_policy, results)?;
                Ok(GetUserResult {
                    users,
                    failed_broker_addrs,
                })
            }
        }
    }

    pub async fn list_users_by_request_with_credentials(
        request: ListUsersRequest,
        credentials: Option<crate::core::security::AdminCredentials>,
        client_runtime: std::sync::Arc<rocketmq_client_rust::ClientRuntime>,
    ) -> CanonicalResult<ListUsersResult> {
        let mut admin = admin_builder_with_credentials(request.admin_builder(), credentials, client_runtime.clone())
            .build_and_start()
            .await
            .map_err(crate::IntoCanonicalError::into_canonical_error)?;
        let result = Self::list_users_with_admin(&admin, &request).await;
        admin.shutdown().await;
        result
    }

    pub(crate) async fn list_users_with_admin(
        admin: &DefaultMQAdminExt,
        request: &ListUsersRequest,
    ) -> CanonicalResult<ListUsersResult> {
        let filter = request.filter.clone().unwrap_or_default();
        match request.target() {
            AuthTarget::BrokerAddr(broker_addr) => {
                let users = admin
                    .list_users(broker_addr.clone(), filter)
                    .await
                    .map_err(crate::IntoCanonicalError::into_canonical_error)?;
                Ok(ListUsersResult {
                    users,
                    failed_broker_addrs: Vec::new(),
                })
            }
            AuthTarget::ClusterName(_) => {
                let broker_addrs = resolve_master_targets(admin, request.target())
                    .await
                    .map_err(crate::IntoCanonicalError::into_canonical_error)?;
                let results = futures::future::join_all(broker_addrs.into_iter().map(|broker_addr| {
                    let filter = filter.clone();
                    async move {
                        let reply = admin
                            .list_users(broker_addr.clone(), filter)
                            .await
                            .map_err(crate::IntoCanonicalError::into_canonical_error);
                        (broker_addr, reply)
                    }
                }))
                .await;

                let (users, failed_broker_addrs) = collect_auth_reads(request.cluster_read_policy, results)?;
                Ok(ListUsersResult {
                    users,
                    failed_broker_addrs,
                })
            }
        }
    }

    pub async fn copy_users_by_request_with_credentials(
        request: CopyUsersRequest,
        credentials: Option<crate::core::security::AdminCredentials>,
        client_runtime: std::sync::Arc<rocketmq_client_rust::ClientRuntime>,
    ) -> CanonicalResult<CopyUsersResult> {
        let mut admin = admin_builder_with_credentials(request.admin_builder(), credentials, client_runtime.clone())
            .build_and_start()
            .await
            .map_err(crate::IntoCanonicalError::into_canonical_error)?;
        let result = Self::copy_users_with_admin(&admin, &request).await;
        admin.shutdown().await;
        result
    }

    pub(crate) async fn copy_users_with_admin(
        admin: &DefaultMQAdminExt,
        request: &CopyUsersRequest,
    ) -> CanonicalResult<CopyUsersResult> {
        copy::copy_users(admin, request).await
    }

    pub async fn create_acl_by_request_with_credentials(
        request: CreateAclRequest,
        credentials: Option<crate::core::security::AdminCredentials>,
        client_runtime: std::sync::Arc<rocketmq_client_rust::ClientRuntime>,
    ) -> CanonicalResult<AuthOperationResult> {
        let mut admin = admin_builder_with_credentials(request.admin_builder(), credentials, client_runtime.clone())
            .build_and_start()
            .await
            .map_err(crate::IntoCanonicalError::into_canonical_error)?;
        let result = Self::create_acl_with_admin(&admin, &request).await;
        admin.shutdown().await;
        result
    }

    pub(crate) async fn create_acl_with_admin(
        admin: &DefaultMQAdminExt,
        request: &CreateAclRequest,
    ) -> CanonicalResult<AuthOperationResult> {
        let acl_info = request.build_acl_info();
        let broker_addrs = resolve_master_and_slave_targets(admin, request.target())
            .await
            .map_err(crate::IntoCanonicalError::into_canonical_error)?;
        for broker_addr in &broker_addrs {
            admin
                .create_acl_with_acl_info(broker_addr.clone(), acl_info.clone())
                .await
                .map_err(crate::IntoCanonicalError::into_canonical_error)?;
        }
        Ok(AuthOperationResult { broker_addrs })
    }

    pub async fn update_acl_by_request_with_credentials(
        request: UpdateAclRequest,
        credentials: Option<crate::core::security::AdminCredentials>,
        client_runtime: std::sync::Arc<rocketmq_client_rust::ClientRuntime>,
    ) -> CanonicalResult<AuthOperationResult> {
        let mut admin = admin_builder_with_credentials(request.admin_builder(), credentials, client_runtime.clone())
            .build_and_start()
            .await
            .map_err(crate::IntoCanonicalError::into_canonical_error)?;
        let result = Self::update_acl_with_admin(&admin, &request).await;
        admin.shutdown().await;
        result
    }

    pub(crate) async fn update_acl_with_admin(
        admin: &DefaultMQAdminExt,
        request: &UpdateAclRequest,
    ) -> CanonicalResult<AuthOperationResult> {
        let broker_addrs = resolve_master_targets(admin, request.target())
            .await
            .map_err(crate::IntoCanonicalError::into_canonical_error)?;
        for broker_addr in &broker_addrs {
            admin
                .update_acl(
                    broker_addr.clone(),
                    request.subject().clone(),
                    request.resources().to_vec(),
                    request.actions().to_vec(),
                    request.source_ips().to_vec(),
                    request.decision().clone(),
                )
                .await
                .map_err(crate::IntoCanonicalError::into_canonical_error)?;
        }
        Ok(AuthOperationResult { broker_addrs })
    }

    pub async fn delete_acl_by_request_with_credentials(
        request: DeleteAclRequest,
        credentials: Option<crate::core::security::AdminCredentials>,
        client_runtime: std::sync::Arc<rocketmq_client_rust::ClientRuntime>,
    ) -> CanonicalResult<AuthOperationResult> {
        let mut admin = admin_builder_with_credentials(request.admin_builder(), credentials, client_runtime.clone())
            .build_and_start()
            .await
            .map_err(crate::IntoCanonicalError::into_canonical_error)?;
        let result = Self::delete_acl_with_admin(&admin, &request).await;
        admin.shutdown().await;
        result
    }

    pub(crate) async fn delete_acl_with_admin(
        admin: &DefaultMQAdminExt,
        request: &DeleteAclRequest,
    ) -> CanonicalResult<AuthOperationResult> {
        let broker_addrs = resolve_master_and_slave_targets(admin, request.target())
            .await
            .map_err(crate::IntoCanonicalError::into_canonical_error)?;
        let resource = request.resource.clone().unwrap_or_default();
        for broker_addr in &broker_addrs {
            admin
                .delete_acl(broker_addr.clone(), request.subject().clone(), resource.clone())
                .await
                .map_err(crate::IntoCanonicalError::into_canonical_error)?;
        }
        Ok(AuthOperationResult { broker_addrs })
    }

    pub async fn get_acl_by_request_with_credentials(
        request: GetAclRequest,
        credentials: Option<crate::core::security::AdminCredentials>,
        client_runtime: std::sync::Arc<rocketmq_client_rust::ClientRuntime>,
    ) -> CanonicalResult<GetAclResult> {
        let mut admin = admin_builder_with_credentials(request.admin_builder(), credentials, client_runtime.clone())
            .build_and_start()
            .await
            .map_err(crate::IntoCanonicalError::into_canonical_error)?;
        let result = Self::get_acl_with_admin(&admin, &request).await;
        admin.shutdown().await;
        result
    }

    pub(crate) async fn get_acl_with_admin(
        admin: &DefaultMQAdminExt,
        request: &GetAclRequest,
    ) -> CanonicalResult<GetAclResult> {
        match request.target() {
            AuthTarget::BrokerAddr(broker_addr) => {
                let acl_info = admin
                    .get_acl(broker_addr.clone(), request.subject().clone())
                    .await
                    .map_err(crate::IntoCanonicalError::into_canonical_error)?;
                Ok(GetAclResult {
                    acl_infos: vec![acl_info],
                    failed_broker_addrs: Vec::new(),
                })
            }
            AuthTarget::ClusterName(_) => {
                let broker_addrs = resolve_master_targets(admin, request.target())
                    .await
                    .map_err(crate::IntoCanonicalError::into_canonical_error)?;
                let results = futures::future::join_all(broker_addrs.into_iter().map(|broker_addr| async move {
                    let reply = admin
                        .get_acl(broker_addr.clone(), request.subject().clone())
                        .await
                        .map(std::iter::once)
                        .map_err(crate::IntoCanonicalError::into_canonical_error);
                    (broker_addr, reply)
                }))
                .await;

                let (acl_infos, failed_broker_addrs) = collect_auth_reads(request.cluster_read_policy, results)?;
                Ok(GetAclResult {
                    acl_infos,
                    failed_broker_addrs,
                })
            }
        }
    }

    pub async fn list_acl_by_request_with_credentials(
        request: ListAclRequest,
        credentials: Option<crate::core::security::AdminCredentials>,
        client_runtime: std::sync::Arc<rocketmq_client_rust::ClientRuntime>,
    ) -> CanonicalResult<ListAclResult> {
        let mut admin = admin_builder_with_credentials(request.admin_builder(), credentials, client_runtime.clone())
            .build_and_start()
            .await
            .map_err(crate::IntoCanonicalError::into_canonical_error)?;
        let result = Self::list_acl_with_admin(&admin, &request).await;
        admin.shutdown().await;
        result
    }

    pub(crate) async fn list_acl_with_admin(
        admin: &DefaultMQAdminExt,
        request: &ListAclRequest,
    ) -> CanonicalResult<ListAclResult> {
        let subject_filter = request.subject_filter.clone().unwrap_or_default();
        let resource_filter = request.resource_filter.clone().unwrap_or_default();
        match request.target() {
            AuthTarget::BrokerAddr(broker_addr) => {
                let acl_infos = admin
                    .list_acl(broker_addr.clone(), subject_filter, resource_filter)
                    .await
                    .map_err(crate::IntoCanonicalError::into_canonical_error)?;
                Ok(ListAclResult {
                    acl_infos,
                    failed_broker_addrs: Vec::new(),
                })
            }
            AuthTarget::ClusterName(_) => {
                let broker_addrs = resolve_master_and_slave_targets(admin, request.target())
                    .await
                    .map_err(crate::IntoCanonicalError::into_canonical_error)?;
                let results = futures::future::join_all(broker_addrs.into_iter().map(|broker_addr| {
                    let subject_filter = subject_filter.clone();
                    let resource_filter = resource_filter.clone();
                    async move {
                        let reply = admin
                            .list_acl(broker_addr.clone(), subject_filter, resource_filter)
                            .await
                            .map_err(crate::IntoCanonicalError::into_canonical_error);
                        (broker_addr, reply)
                    }
                }))
                .await;

                let (acl_infos, failed_broker_addrs) = collect_auth_reads(request.cluster_read_policy, results)?;
                Ok(ListAclResult {
                    acl_infos,
                    failed_broker_addrs,
                })
            }
        }
    }

    pub async fn copy_acl_by_request_with_credentials(
        request: CopyAclRequest,
        credentials: Option<crate::core::security::AdminCredentials>,
        client_runtime: std::sync::Arc<rocketmq_client_rust::ClientRuntime>,
    ) -> CanonicalResult<CopyAclResult> {
        let mut admin = admin_builder_with_credentials(request.admin_builder(), credentials, client_runtime.clone())
            .build_and_start()
            .await
            .map_err(crate::IntoCanonicalError::into_canonical_error)?;
        let result = Self::copy_acl_with_admin(&admin, &request).await;
        admin.shutdown().await;
        result
    }

    pub(crate) async fn copy_acl_with_admin(
        admin: &DefaultMQAdminExt,
        request: &CopyAclRequest,
    ) -> CanonicalResult<CopyAclResult> {
        copy::copy_acl(admin, request).await
    }
}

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

fn target_from_options(broker_addr: Option<String>, cluster_name: Option<String>) -> CanonicalResult<AuthTarget> {
    let broker_addr = trim_optional_string(broker_addr);
    let cluster_name = trim_optional_string(cluster_name);
    match (broker_addr, cluster_name) {
        (Some(addr), None) => Ok(AuthTarget::BrokerAddr(trim_required_cheetah("brokerAddr", addr)?)),
        (None, Some(cluster)) => Ok(AuthTarget::ClusterName(trim_required_cheetah("clusterName", cluster)?)),
        (None, None) => Err(crate::client_adapter::services::errors::admin_validation_failed(
            "target",
            "either brokerAddr or clusterName must be provided",
        )),
        (Some(_), Some(_)) => Err(crate::client_adapter::services::errors::admin_validation_failed(
            "target",
            "brokerAddr and clusterName cannot be provided together",
        )),
    }
}

fn split_csv_values(value: impl Into<String>) -> Vec<CheetahString> {
    value
        .into()
        .split(',')
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(CheetahString::from)
        .collect()
}

fn split_required_csv(field: &'static str, value: impl Into<String>) -> CanonicalResult<Vec<CheetahString>> {
    let values = split_csv_values(value);
    if values.is_empty() {
        return Err(crate::client_adapter::services::errors::admin_validation_failed(
            field,
            format!("{field} must not be empty"),
        ));
    }
    Ok(values)
}

fn split_optional_csv(value: Option<String>) -> Vec<CheetahString> {
    value.map(split_csv_values).unwrap_or_default()
}

fn build_acl_info(
    subject: &CheetahString,
    resources: &[CheetahString],
    actions: &[CheetahString],
    decision: &CheetahString,
    source_ips: &[CheetahString],
) -> AclInfo {
    let entry = PolicyEntryInfo {
        resource: Some(join_cheetah_strings(resources)),
        actions: Some(actions.to_vec()),
        source_ips: if source_ips.is_empty() {
            None
        } else {
            Some(source_ips.to_vec())
        },
        decision: Some(decision.clone()),
    };
    let policy = PolicyInfo {
        policy_type: None,
        entries: Some(vec![entry]),
    };
    AclInfo {
        subject: Some(subject.clone()),
        policies: Some(vec![policy]),
    }
}

fn join_cheetah_strings(values: &[CheetahString]) -> CheetahString {
    values
        .iter()
        .map(|value| value.as_str())
        .collect::<Vec<_>>()
        .join(",")
        .into()
}

fn builder_with_namesrv(namesrv_addr: Option<&str>) -> AdminBuilder {
    let builder = AdminBuilder::new();
    match namesrv_addr {
        Some(addr) => builder.namesrv_addr(addr),
        None => builder,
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

async fn resolve_master_targets(admin: &DefaultMQAdminExt, target: &AuthTarget) -> CanonicalResult<Vec<CheetahString>> {
    match target {
        AuthTarget::BrokerAddr(addr) => Ok(vec![addr.clone()]),
        AuthTarget::ClusterName(cluster_name) => {
            let cluster_info = admin
                .examine_broker_cluster_info()
                .await
                .map_err(crate::IntoCanonicalError::into_canonical_error)?;
            BrokerAddressResolver::fetch_master_addr_by_cluster_name(&cluster_info, cluster_name.as_str())
        }
    }
}

async fn resolve_master_and_slave_targets(
    admin: &DefaultMQAdminExt,
    target: &AuthTarget,
) -> CanonicalResult<Vec<CheetahString>> {
    match target {
        AuthTarget::BrokerAddr(addr) => Ok(vec![addr.clone()]),
        AuthTarget::ClusterName(cluster_name) => {
            let cluster_info = admin
                .examine_broker_cluster_info()
                .await
                .map_err(crate::IntoCanonicalError::into_canonical_error)?;
            BrokerAddressResolver::fetch_master_and_slave_addr_by_cluster_name(&cluster_info, cluster_name.as_str())
        }
    }
}
