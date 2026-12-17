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

use std::collections::BTreeSet;
use std::sync::Arc;

use rocketmq_client_rust::ClientRuntime;
use rocketmq_error::{fields, Error, ErrorContext, Result as CanonicalResult, ViewValueRef};
use rocketmq_protocol::protocol::body::broker_body::cluster_info::ClusterInfo;

use super::{admin_builder_with_credentials, AdminBuilder, ClusterListQueryRequest, ClusterListQueryResult};
use super::{ClusterListSnapshot, ClusterListTarget, ClusterService};
use crate::client_adapter::services::admin::ServiceAdminSession;
use crate::core::broker::{canonical_remoting_endpoint, MAX_EXACT_BROKER_INSTANCES};
use crate::core::security::AdminCredentials;
use crate::read_client_adapter::DoctorRequest;

const OUT_OF_SCOPE: &str = "OUT_OF_SCOPE";

impl ClusterService {
    /// Distinguish a local target-scope rejection from ordinary ACL denials
    /// without examining error messages or remote remarks.
    #[must_use]
    pub fn is_out_of_scope(error: &Error) -> bool {
        error.code() == rocketmq_error::AUTH_PERMISSION_DENIED.code()
            && error.public_view().is_ok_and(|view| {
                view.fields().any(|field| {
                    field.name() == fields::OPERATION.schema().name()
                        && matches!(field.value(), ViewValueRef::Text(OUT_OF_SCOPE))
                })
            })
    }

    /// The local target-scope rejection recognised by [`Self::is_out_of_scope`].
    ///
    /// Callers that refuse a target before any request use it so that every
    /// surface reports the refusal the same way.
    #[must_use]
    pub fn out_of_scope_error() -> Error {
        out_of_scope()
    }

    /// Query only the configured cluster using a single discovery snapshot.
    /// An omitted cluster selects the scope's cluster. Runtime statistics are
    /// read from the verified masters and their replicas without rediscovery.
    ///
    /// # Errors
    /// An explicit target mismatch or ambiguous discovery returns permission
    /// denied with the public operation `OUT_OF_SCOPE` before any Broker reads.
    /// Session and NameServer errors are propagated. When verified TLS is
    /// required, failure to connect to any Broker also fails the query.
    pub async fn query_scoped_cluster_list(
        request: ClusterListQueryRequest,
        scope: &DoctorRequest,
        credentials: Option<AdminCredentials>,
        client_runtime: Arc<ClientRuntime>,
    ) -> CanonicalResult<ClusterListQueryResult> {
        Self::query_scoped_cluster_list_snapshot(request, scope, credentials, client_runtime)
            .await
            .map(|snapshot| snapshot.result)
    }

    /// Query the selected cluster once and retain the outcome of each base
    /// row's runtime statistics read alongside the display result.
    ///
    /// # Errors
    /// Returns the same scope, discovery and transport errors as
    /// [`Self::query_scoped_cluster_list`].
    pub async fn query_scoped_cluster_list_snapshot(
        request: ClusterListQueryRequest,
        scope: &DoctorRequest,
        credentials: Option<AdminCredentials>,
        client_runtime: Arc<ClientRuntime>,
    ) -> CanonicalResult<ClusterListSnapshot> {
        let target = scoped_target(&request, scope)?;
        let builder = scoped_builder(scope, credentials, client_runtime);
        Self::query_cluster_list(builder, request.mode(), target).await
    }
}

fn scoped_builder(
    scope: &DoctorRequest,
    credentials: Option<AdminCredentials>,
    client_runtime: Arc<ClientRuntime>,
) -> AdminBuilder {
    // VIP routing would rewrite an endpoint after it has been checked.
    let builder = AdminBuilder::new()
        .namesrv_addr(scope.nameserver())
        .vip_channel_enabled(false);
    admin_builder_with_credentials(builder, credentials, client_runtime)
}

pub(crate) async fn scoped_session(
    scope: &DoctorRequest,
    credentials: Option<AdminCredentials>,
    client_runtime: Arc<ClientRuntime>,
) -> CanonicalResult<ServiceAdminSession> {
    scoped_builder(scope, credentials, client_runtime)
        .build_and_start()
        .await
}

pub(crate) fn out_of_scope() -> Error {
    Error::new(&rocketmq_error::AUTH_PERMISSION_DENIED)
        .with_context(ErrorContext::new().with_text(fields::OPERATION, OUT_OF_SCOPE))
}

fn scoped_target<'a>(
    request: &ClusterListQueryRequest,
    scope: &'a DoctorRequest,
) -> CanonicalResult<ClusterListTarget<'a>> {
    if request
        .cluster_name()
        .is_some_and(|name| name.as_str() != scope.cluster())
        || request
            .namesrv_addr()
            .is_some_and(|addr| canonical_remoting_endpoint(addr).as_deref() != Some(scope.nameserver()))
    {
        return Err(out_of_scope());
    }
    Ok(ClusterListTarget::Scoped(scope))
}

// A dual-stack server can advertise the same socket as IPv4 and IPv4-mapped IPv6.
// Compare ownership without changing the actual address used for the TLS handshake.
pub(crate) fn endpoint_key(address: &str) -> Option<String> {
    let canonical = canonical_remoting_endpoint(address)?;
    match canonical.parse::<std::net::SocketAddr>() {
        Ok(socket) => Some(std::net::SocketAddr::new(socket.ip().to_canonical(), socket.port()).to_string()),
        Err(_) => Some(canonical),
    }
}

pub(crate) fn verify_cluster(scope: &DoctorRequest, info: &ClusterInfo) -> CanonicalResult<()> {
    // Doctor verifies exact membership, master pins, and endpoint uniqueness
    // within this cluster. It contacts only masters. Cluster List also reads
    // replicas, so their endpoints must be exclusive to this cluster too.
    if !scope.matches_discovery(info) {
        return Err(out_of_scope());
    }
    let brokers = info.broker_addr_table.as_ref().ok_or_else(out_of_scope)?;
    let mut endpoints = BTreeSet::from([endpoint_key(scope.nameserver()).ok_or_else(out_of_scope)?]);
    for name in scope.pins().keys() {
        let broker = brokers.get(name.as_str()).ok_or_else(out_of_scope)?;
        if broker.broker_addrs().len() > MAX_EXACT_BROKER_INSTANCES {
            return Err(out_of_scope());
        }
        for addr in broker.broker_addrs().values() {
            if !endpoints.insert(endpoint_key(addr).ok_or_else(out_of_scope)?) {
                return Err(out_of_scope());
            }
        }
    }

    for (name, broker) in brokers {
        if scope.pins().contains_key(name.as_str()) {
            continue;
        }
        if scope.pins().contains_key(broker.broker_name().as_str())
            || broker
                .broker_addrs()
                .values()
                .filter_map(|addr| endpoint_key(addr))
                .any(|addr| endpoints.contains(&addr))
        {
            return Err(out_of_scope());
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests;
