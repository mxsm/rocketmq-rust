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

//! One signed write per distinct member in a single NameServer snapshot.

use std::collections::BTreeSet;

use rocketmq_client_rust::{AuthAdmin as _, ClientError, ClientResult, RouteAdmin as _};
use rocketmq_protocol::code::response_code::ResponseCode;
use rocketmq_protocol::protocol::body::broker_body::cluster_info::ClusterInfo;

use super::*;
use crate::client_adapter::services::errors;

mod verify;

#[cfg(test)]
mod tests;

/// Acknowledgement or observed state of one Broker. No server remarks or request data are retained.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AuthWriteStatus {
    Applied,
    /// A legacy or standalone Broker returned the requested state after a lost acknowledgement.
    Verified,
    Denied,
    Failed,
    /// The write may have taken effect. Do not automatically replay it.
    Unconfirmed,
    /// An HA member may have applied the change locally. Group replication is unconfirmed.
    ReplicationUnconfirmed,
    /// An explicitly expected member was absent from discovery and was never contacted.
    Missing,
}

impl AuthWriteStatus {
    pub fn is_success(self) -> bool {
        matches!(self, Self::Applied | Self::Verified)
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Applied => "applied",
            Self::Verified => "verified",
            Self::Denied => "denied",
            Self::Failed => "failed",
            Self::Unconfirmed => "unconfirmed",
            Self::ReplicationUnconfirmed => "replication_unconfirmed",
            Self::Missing => "missing",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthWriteOutcome {
    pub broker_addr: CheetahString,
    pub status: AuthWriteStatus,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthWriteReport {
    pub outcomes: Vec<AuthWriteOutcome>,
}

impl AuthWriteReport {
    /// Preserves the legacy all-success result without treating partial writes as success.
    ///
    /// # Errors
    /// Uniform access denials retain the permission error. Empty, mixed or incomplete
    /// outcomes fail with a Broker operation error. Applied writes are never rolled back.
    pub fn into_result(self) -> CanonicalResult<AuthOperationResult> {
        if !self.outcomes.is_empty() && self.outcomes.iter().all(|item| item.status == AuthWriteStatus::Denied) {
            return Err(CanonicalError::new(&rocketmq_error::AUTH_PERMISSION_DENIED));
        }
        if self.outcomes.is_empty() || self.outcomes.iter().any(|item| !item.status.is_success()) {
            return Err(errors::broker_operation_failed(
                "auth write",
                "incomplete Broker results",
            ));
        }
        Ok(AuthOperationResult {
            broker_addrs: self.outcomes.into_iter().map(|item| item.broker_addr).collect(),
        })
    }
}

pub(super) enum Mutation<'a> {
    CreateUser(&'a CreateUserRequest),
    UpdateUser(&'a UpdateUserRequest),
    DeleteUser(&'a DeleteUserRequest),
    CreateAcl(&'a CreateAclRequest),
    UpdateAcl(&'a UpdateAclRequest),
    DeleteAcl(&'a DeleteAclRequest),
}

impl Mutation<'_> {
    async fn write(&self, admin: &DefaultMQAdminExt, addr: CheetahString) -> ClientResult<()> {
        match self {
            Self::CreateUser(r) => {
                admin
                    .create_user(addr, r.username.clone(), r.password.clone(), r.user_type.clone())
                    .await
            }
            Self::UpdateUser(r) => {
                admin
                    .update_user(
                        addr,
                        r.username.clone(),
                        r.password.clone().unwrap_or_default(),
                        r.user_type.clone().unwrap_or_default(),
                        r.user_status.clone().unwrap_or_default(),
                    )
                    .await
            }
            Self::DeleteUser(r) => admin.delete_user(addr, r.username.clone()).await,
            Self::CreateAcl(r) => admin.create_acl_with_acl_info(addr, r.build_acl_info()).await,
            Self::UpdateAcl(r) => admin.update_acl_with_acl_info(addr, r.build_acl_info()).await,
            Self::DeleteAcl(r) => {
                admin
                    .delete_acl(addr, r.subject.clone(), r.resource.clone().unwrap_or_default())
                    .await
            }
        }
    }
}

pub(super) fn valid_endpoint(addr: &str) -> bool {
    let Some((host, port)) = addr.rsplit_once(':') else {
        return false;
    };
    let valid_host = if host.starts_with('[') {
        host.strip_prefix('[')
            .and_then(|h| h.strip_suffix(']'))
            .is_some_and(|h| h.parse::<std::net::Ipv6Addr>().is_ok())
    } else {
        host.trim_end_matches('.').split('.').all(|part| {
            !part.is_empty()
                && part
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_'))
        })
    };
    valid_host && port.bytes().all(|c| c.is_ascii_digit()) && port.parse::<u16>().is_ok_and(|p| p != 0)
}

pub(super) fn expected_brokers(target: &AuthTarget, addrs: Vec<String>) -> CanonicalResult<Vec<CheetahString>> {
    let addrs: BTreeSet<_> = addrs.into_iter().map(|addr| CheetahString::from(addr.trim())).collect();
    if !addrs.is_empty() && (!matches!(target, AuthTarget::ClusterName(_)) || addrs.iter().any(|a| !valid_endpoint(a)))
    {
        return Err(errors::admin_validation_failed(
            "expect-broker",
            "expected cluster Broker addresses",
        ));
    }
    Ok(addrs.into_iter().collect())
}

// A cluster-wide credential write must not silently skip a group, cross a cluster boundary
// or send the same mutation twice when NameServer temporarily advertises two IDs.
fn cluster_targets(info: &ClusterInfo, cluster: &str) -> CanonicalResult<BTreeSet<CheetahString>> {
    let names = info
        .cluster_addr_table
        .as_ref()
        .ok_or_else(|| errors::cluster_metadata_unavailable("missing cluster table"))?
        .get(cluster)
        .ok_or_else(|| errors::cluster_not_found(cluster))?;
    let table = info
        .broker_addr_table
        .as_ref()
        .ok_or_else(|| errors::broker_metadata_unavailable("missing Broker table"))?;
    if table
        .iter()
        .any(|(name, data)| data.cluster() == cluster && !names.contains(name))
    {
        return Err(errors::broker_metadata_unavailable("incomplete cluster registration"));
    }
    let mut addrs = BTreeSet::new();
    let mut owners = std::collections::HashMap::new();
    for (name, data) in table {
        for addr in data.broker_addrs().values() {
            if let Some(previous) = owners.insert(addr, name) {
                if previous != name && (names.contains(name) || names.contains(previous)) {
                    return Err(errors::broker_metadata_unavailable("ambiguous Broker address"));
                }
            }
        }
    }
    for name in names {
        let data = table.get(name).ok_or_else(|| errors::broker_not_found(name.as_str()))?;
        if data.cluster() != cluster
            || data.broker_name() != name
            || data.broker_addrs().is_empty()
            || data.broker_addrs().values().any(|addr| !valid_endpoint(addr))
        {
            return Err(errors::broker_metadata_unavailable("inconsistent Broker registration"));
        }
        addrs.extend(data.broker_addrs().values().cloned());
    }
    if addrs.is_empty() {
        return Err(errors::broker_metadata_unavailable("no registered Brokers"));
    }
    Ok(addrs)
}

pub(super) async fn execute(
    builder: AdminBuilder,
    target: &AuthTarget,
    expected: &[CheetahString],
    mutation: Mutation<'_>,
) -> CanonicalResult<AuthWriteReport> {
    let builder = match target {
        AuthTarget::BrokerAddr(_) => scope::direct(builder),
        AuthTarget::ClusterName(_) => builder,
    };
    let mut admin = builder
        .build_and_start()
        .await
        .map_err(crate::IntoCanonicalError::into_canonical_error)?;
    let result = dispatch(&admin, target, expected, &mutation).await;
    admin.shutdown().await;
    result
}

async fn dispatch(
    admin: &DefaultMQAdminExt,
    target: &AuthTarget,
    expected: &[CheetahString],
    mutation: &Mutation<'_>,
) -> CanonicalResult<AuthWriteReport> {
    let cluster = match target {
        AuthTarget::BrokerAddr(addr) => {
            if !expected.is_empty() {
                return Err(errors::admin_validation_failed(
                    "expect-broker",
                    "cluster target required",
                ));
            }
            // Direct writes never use local readback. Preserve the original RPC
            // error unless an HA member reports an uncertain outcome.
            let status = match mutation.write(admin, addr.clone()).await {
                Ok(()) => AuthWriteStatus::Applied,
                Err(error)
                    if classify(&error) == AuthWriteStatus::Unconfirmed
                        && matches!(scope::advertised_scope(admin, addr).await, Ok(Some(_))) =>
                {
                    AuthWriteStatus::ReplicationUnconfirmed
                }
                Err(error) => return Err(errors::mutation_error("auth write", error)),
            };
            return Ok(AuthWriteReport {
                outcomes: vec![AuthWriteOutcome {
                    broker_addr: addr.clone(),
                    status,
                }],
            });
        }
        AuthTarget::ClusterName(cluster) => cluster,
    };
    if expected.iter().any(|a| !valid_endpoint(a)) {
        return Err(errors::admin_validation_failed(
            "expect-broker",
            "expected cluster Broker addresses",
        ));
    }
    let info = admin
        .examine_broker_cluster_info()
        .await
        .map_err(crate::IntoCanonicalError::into_canonical_error)?;
    let targets = cluster_targets(&info, cluster)?;
    let mut outcomes = Vec::with_capacity(targets.len());
    for addr in &targets {
        let status = match mutation.write(admin, addr.clone()).await {
            Ok(()) => AuthWriteStatus::Applied,
            Err(error) => match classify(&error) {
                // A read on the current master cannot prove that any replica
                // persisted the change. Treat an unknown scope conservatively.
                AuthWriteStatus::Unconfirmed => match scope::advertised_scope(admin, addr).await {
                    Ok(Some(_)) => AuthWriteStatus::ReplicationUnconfirmed,
                    Ok(None) if mutation.observed(admin, addr).await => AuthWriteStatus::Verified,
                    Ok(None) | Err(_) => AuthWriteStatus::Unconfirmed,
                },
                status => status,
            },
        };
        outcomes.push(AuthWriteOutcome {
            broker_addr: addr.clone(),
            status,
        });
    }
    for addr in expected.iter().collect::<BTreeSet<_>>() {
        if !targets.contains(addr) {
            outcomes.push(AuthWriteOutcome {
                broker_addr: addr.clone(),
                status: AuthWriteStatus::Missing,
            });
        }
    }
    Ok(AuthWriteReport { outcomes })
}

pub(super) fn classify(error: &ClientError) -> AuthWriteStatus {
    match errors::mutation_response_code(error) {
        Some(ResponseCode::NoPermission) => AuthWriteStatus::Denied,
        Some(ResponseCode::RpcTimeOut | ResponseCode::RpcSendToChannelFailed | ResponseCode::RpcUnknown) | None => {
            AuthWriteStatus::Unconfirmed
        }
        Some(_) => AuthWriteStatus::Failed,
    }
}
