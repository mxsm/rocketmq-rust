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

//! Passive cluster checks. A route may confirm a configured address, never
//! introduce a new broker target or establish permission to write.
use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::ops::ControlFlow;
use std::time::Duration;

use rocketmq_client_rust::{ClientError, MQAdminReadExt, MQClientException};
use rocketmq_model::common::broker::broker_role::BrokerRole;
use rocketmq_protocol::code::response_code::ResponseCode;
use rocketmq_protocol::protocol::body::broker_body::cluster_info::ClusterInfo;
use rocketmq_protocol::protocol::body::kv_table::KVTable;
use rocketmq_protocol::protocol::route::route_data_view::BrokerData;
use rocketmq_protocol::protocol::route::topic_route_data::TopicRouteData;
use serde::Serialize;
use tokio::time::{timeout_at, Instant};

use super::ReadAdminSession;
use crate::core::broker::canonical_remoting_endpoint;
use crate::core::{AdminError, AdminResult};

const MAX_MASTERS: usize = 64;
const REQUEST_TIMEOUT: Duration = Duration::from_secs(2);
const DEADLINE: Duration = Duration::from_secs(8);

/// A bounded, explicit allowlist for one passive check.
#[derive(Clone)]
pub struct DoctorRequest {
    nameserver: String,
    cluster: String,
    topic: String,
    masters: BTreeMap<String, String>,
}

impl DoctorRequest {
    #[cfg(feature = "named-context")]
    pub(crate) const CHECK_BUDGET: Duration = DEADLINE;

    /// Each entry pins a logical broker name to its expected ID-zero endpoint.
    ///
    /// # Errors
    /// Rejects malformed identifiers, invalid or shared endpoints, and lists
    /// outside 1..=64 masters.
    pub fn try_new(
        nameserver: String,
        cluster: String,
        topic: String,
        masters: BTreeMap<String, String>,
    ) -> AdminResult<Self> {
        let valid = |s: &str| {
            !s.is_empty() && s.len() <= 127 && s.bytes().all(|b| b.is_ascii_alphanumeric() || b"._-%".contains(&b))
        };
        let invalid = || AdminError::invalid_argument("context", "invalid identity or endpoint");
        if !valid(&cluster) || !valid(&topic) || !(1..=MAX_MASTERS).contains(&masters.len()) {
            return Err(invalid());
        }
        let nameserver = canonical_remoting_endpoint(&nameserver).ok_or_else(invalid)?;
        let mut endpoints = BTreeSet::from([nameserver.clone()]);
        let mut approved = BTreeMap::new();
        for (name, address) in masters {
            let endpoint = canonical_remoting_endpoint(&address).ok_or_else(invalid)?;
            if !valid(&name) || !endpoints.insert(endpoint.clone()) {
                return Err(invalid());
            }
            approved.insert(name, endpoint);
        }
        Ok(Self {
            nameserver,
            cluster,
            topic,
            masters: approved,
        })
    }

    pub fn nameserver(&self) -> &str {
        &self.nameserver
    }
    pub fn cluster(&self) -> &str {
        &self.cluster
    }
    pub fn topic(&self) -> &str {
        &self.topic
    }
    pub fn masters(&self) -> impl ExactSizeIterator<Item = &str> {
        self.masters.keys().map(String::as_str)
    }

    /// Resolve one logical name without consulting discovery or falling back to a replica.
    pub fn master_address(&self, name: &str) -> Option<&str> {
        self.masters.get(name).map(String::as_str)
    }

    /// Return a pinned name only for an exact canonical master endpoint.
    pub fn master_name(&self, address: &str) -> Option<&str> {
        let endpoint = canonical_remoting_endpoint(address)?;
        self.masters
            .iter()
            .find_map(|(name, pin)| (pin == &endpoint).then_some(name.as_str()))
    }

    pub(crate) fn pins(&self) -> &BTreeMap<String, String> {
        &self.masters
    }

    pub(crate) fn matches_discovery(&self, info: &ClusterInfo) -> bool {
        let mut members = self
            .masters()
            .map(|name| (name.to_owned(), DoctorStatus::NotChecked))
            .collect();
        verify_identity(self, info, &mut members).is_ok()
    }

    /// Exact maximum number of RPC attempts, including both NameServer reads.
    pub fn request_limit(&self) -> usize {
        self.masters.len() + 2
    }
}

/// Evidence about reads only. No variant grants write permission.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum DoctorStatus {
    NotChecked,
    /// The read started but had no result when cancellation was observed.
    Interrupted,
    Passed,
    ClusterMismatch,
    MasterMissing,
    UnexpectedMaster,
    Duplicate,
    InvalidEvidence,
    RouteMissing,
    RouteMismatch,
    Denied,
    Timeout,
    DeadlineSkipped,
    Unavailable,
    BudgetExhausted,
}

impl DoctorStatus {
    /// Stable machine-readable spelling used in diagnostic reports.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::NotChecked => "not_checked",
            Self::Interrupted => "interrupted",
            Self::Passed => "passed",
            Self::ClusterMismatch => "cluster_mismatch",
            Self::MasterMissing => "master_missing",
            Self::UnexpectedMaster => "unexpected_master",
            Self::Duplicate => "duplicate",
            Self::InvalidEvidence => "invalid_evidence",
            Self::RouteMissing => "route_missing",
            Self::RouteMismatch => "route_mismatch",
            Self::Denied => "denied",
            Self::Timeout => "timeout",
            Self::DeadlineSkipped => "deadline_skipped",
            Self::Unavailable => "unavailable",
            Self::BudgetExhausted => "budget_exhausted",
        }
    }
}

/// Only configured broker names and closed outcomes cross the read boundary.
/// Successful requests count decoded replies, including contradictory evidence.
#[derive(Debug, Serialize)]
pub struct DoctorReport {
    pub identity: DoctorStatus,
    pub route: DoctorStatus,
    pub masters: BTreeMap<String, DoctorStatus>,
    pub attempted: usize,
    pub succeeded: usize,
    pub request_limit: usize,
    pub deadline_ms: u64,
}

impl DoctorReport {
    fn new(request: &DoctorRequest) -> Self {
        Self {
            identity: DoctorStatus::NotChecked,
            route: DoctorStatus::NotChecked,
            masters: request
                .masters()
                .map(|name| (name.to_owned(), DoctorStatus::NotChecked))
                .collect(),
            attempted: 0,
            succeeded: 0,
            request_limit: request.request_limit(),
            deadline_ms: DEADLINE.as_millis() as u64,
        }
    }

    /// True only for complete matching observations of every requested target.
    pub fn complete(&self) -> bool {
        self.identity == DoctorStatus::Passed
            && self.route == DoctorStatus::Passed
            && !self.masters.is_empty()
            && self.masters.values().all(|s| *s == DoctorStatus::Passed)
    }

    async fn read<T>(&mut self, deadline: Instant, operation: impl Future<Output = Check<T>>) -> Check<T> {
        if self.attempted >= self.request_limit {
            return Err(DoctorStatus::BudgetExhausted);
        }
        let now = Instant::now();
        if now >= deadline {
            return Err(DoctorStatus::DeadlineSkipped);
        }
        self.attempted += 1;
        let response = timeout_at(deadline.min(now + REQUEST_TIMEOUT), operation)
            .await
            .map_err(|_| DoctorStatus::Timeout)??;
        self.succeeded += 1;
        Ok(response)
    }
}

impl ReadAdminSession {
    /// Read cluster identity, a topic route and one runtime table per trusted
    /// master. Never inspect replicas or follow an address supplied by a reply.
    /// Callers must shut the session down after success, failure or timeout.
    ///
    /// # Errors
    /// A closed session or a different NameServer selection is rejected before
    /// dispatch. RPC and evidence failures are reported as typed check outcomes.
    pub async fn doctor(&mut self, request: &DoctorRequest) -> AdminResult<DoctorReport> {
        let result = self.doctor_until(request, std::future::pending()).await?;
        let (ControlFlow::Continue(report) | ControlFlow::Break(report)) = result;
        Ok(report)
    }

    /// Perform the same passive checks as [`Self::doctor`], retaining evidence
    /// when interrupted. [`ControlFlow::Continue`] carries a finished report,
    /// [`ControlFlow::Break`] a cancelled one. The pending read is dropped before
    /// returning. Its attempt counts, but no result is attributed to it.
    /// Always shut down the session after either outcome.
    ///
    /// # Errors
    /// Rejects closed sessions and mismatched NameServer selections before dispatch.
    pub async fn doctor_until(
        &mut self,
        request: &DoctorRequest,
        cancelled: impl Future<Output = ()>,
    ) -> AdminResult<ControlFlow<DoctorReport, DoctorReport>> {
        self.check_discovery_target(request)?;
        Ok(check(self, request, Instant::now() + DEADLINE, cancelled).await)
    }

    /// Check the configured cluster and ID-zero master endpoints with just one
    /// bounded NameServer read. Does not contact a broker or check a topic route.
    /// Callers must shut down the session regardless of the result.
    ///
    /// # Errors
    /// Rejects a closed session or mismatched NameServer before dispatch.
    /// Discovery failures and contradictory evidence are typed status values.
    #[cfg(feature = "named-context")]
    pub async fn check_context_identity(&mut self, request: &DoctorRequest) -> AdminResult<DoctorStatus> {
        self.check_discovery_target(request)?;
        let mut report = DoctorReport::new(request);
        collect_identity(self, request, Instant::now() + REQUEST_TIMEOUT, &mut report).await;
        Ok(report.identity)
    }

    /// Name the pinned masters that the NameServer does not list, and verify
    /// every other pin exactly as [`Self::check_context_identity`] does. It
    /// uses the same single read, and contacts no Broker.
    ///
    /// # Errors
    /// Rejects a closed session or mismatched NameServer before dispatch. The
    /// inner status reports failed discovery and contradictory evidence.
    #[cfg(feature = "named-context")]
    pub async fn missing_context_masters(
        &mut self,
        request: &DoctorRequest,
    ) -> AdminResult<Result<BTreeSet<String>, DoctorStatus>> {
        self.check_discovery_target(request)?;
        let mut report = DoctorReport::new(request);
        let discovery = report.read(Instant::now() + REQUEST_TIMEOUT, self.discovery()).await;
        Ok(discovery.and_then(|info| registered_masters(request, &info, &mut report.masters)))
    }

    fn check_discovery_target(&self, request: &DoctorRequest) -> AdminResult<()> {
        self.ensure_open()?;
        if self.nameserver_endpoints.len() != 1 || self.nameserver_endpoints[0].as_str() != request.nameserver() {
            return Err(AdminError::invalid_argument(
                "nameserver",
                "session endpoint does not match context",
            ));
        }
        Ok(())
    }
}

type Check<T> = Result<T, DoctorStatus>;

trait PassiveReads {
    async fn discovery(&mut self) -> Check<ClusterInfo>;
    async fn route(&mut self, topic: &str) -> Check<Option<TopicRouteData>>;
    async fn runtime(&mut self, address: &str) -> Check<KVTable>;
}

impl PassiveReads for ReadAdminSession {
    async fn discovery(&mut self) -> Check<ClusterInfo> {
        self.inner.examine_broker_cluster_info().await.map_err(failure)
    }
    async fn route(&mut self, topic: &str) -> Check<Option<TopicRouteData>> {
        self.inner.examine_topic_route_info(topic.into()).await.map_err(failure)
    }
    async fn runtime(&mut self, address: &str) -> Check<KVTable> {
        self.inner
            .fetch_broker_runtime_stats(address.into())
            .await
            .map_err(failure)
    }
}

fn failure(error: ClientError) -> DoctorStatus {
    let code = error.broker_response_code().or_else(|| {
        error
            .source_ref::<MQClientException>()
            .map(MQClientException::response_code)
    });
    if error.is(&rocketmq_error::AUTH_PERMISSION_DENIED)
        || code.map(ResponseCode::from) == Some(ResponseCode::NoPermission)
    {
        DoctorStatus::Denied
    } else if error.descriptor().class() == rocketmq_error::ErrorClass::TIMEOUT {
        DoctorStatus::Timeout
    } else {
        DoctorStatus::Unavailable
    }
}

async fn check(
    source: &mut impl PassiveReads,
    request: &DoctorRequest,
    deadline: Instant,
    cancelled: impl Future<Output = ()>,
) -> ControlFlow<DoctorReport, DoctorReport> {
    // Own the report outside the cancellable future. Completed steps survive
    // a dropped read, while a cancellation before dispatch leaves all unstarted.
    let mut report = DoctorReport::new(request);
    tokio::select! {
        biased;
        _ = cancelled => ControlFlow::Break(report),
        _ = collect(source, request, deadline, &mut report) => ControlFlow::Continue(report),
    }
}

async fn collect_identity(
    source: &mut impl PassiveReads,
    request: &DoctorRequest,
    deadline: Instant,
    report: &mut DoctorReport,
) {
    // Each in-flight marker is replaced synchronously when its read returns.
    report.identity = DoctorStatus::Interrupted;
    let discovery = report.read(deadline, source.discovery()).await;
    report.identity = match discovery.and_then(|info| verify_identity(request, &info, &mut report.masters)) {
        Ok(()) => DoctorStatus::Passed,
        Err(status) => status,
    };
}

async fn collect(
    source: &mut impl PassiveReads,
    request: &DoctorRequest,
    deadline: Instant,
    report: &mut DoctorReport,
) {
    collect_identity(source, request, deadline, report).await;
    if report.identity != DoctorStatus::Passed {
        return;
    }

    // TopicNotExist is returned as Ok(None) by the SDK. It is not a
    // successful RPC, unlike a decoded route with mismatched membership.
    report.route = DoctorStatus::Interrupted;
    let route = report
        .read(deadline, async {
            source.route(&request.topic).await?.ok_or(DoctorStatus::RouteMissing)
        })
        .await;
    report.route = match route.and_then(|route| verify_route(request, route)) {
        Ok(()) => DoctorStatus::Passed,
        Err(status) => status,
    };
    if report.route != DoctorStatus::Passed {
        return;
    }

    for (name, address) in &request.masters {
        report.masters.insert(name.clone(), DoctorStatus::Interrupted);
        let status = match report.read(deadline, source.runtime(address)).await {
            Ok(stats) => verify_runtime(&stats),
            Err(status) => status,
        };
        report.masters.insert(name.clone(), status);
    }
}

fn verify_runtime(stats: &KVTable) -> DoctorStatus {
    if stats.table.is_empty() {
        return DoctorStatus::InvalidEvidence;
    }
    // Some versions omit this field. An explicit role must agree with the
    // ID-zero master verified in both NameServer replies.
    let Some(role) = stats.table.get("brokerRole") else {
        return DoctorStatus::Passed;
    };
    if role.as_str() == BrokerRole::AsyncMaster.get_broker_role()
        || role.as_str() == BrokerRole::SyncMaster.get_broker_role()
    {
        DoctorStatus::Passed
    } else if role.as_str() == BrokerRole::Slave.get_broker_role() {
        DoctorStatus::MasterMissing
    } else {
        DoctorStatus::InvalidEvidence
    }
}

fn verify_identity(
    request: &DoctorRequest,
    info: &ClusterInfo,
    results: &mut BTreeMap<String, DoctorStatus>,
) -> Check<()> {
    let registered = registered_masters(request, info, results);
    // A missing master outranks a mismatch among the remaining pins.
    if results.values().any(|status| *status == DoctorStatus::MasterMissing) {
        return Err(DoctorStatus::MasterMissing);
    }
    registered.map(drop)
}

/// Return the pins without a registered master after verifying all the others.
fn registered_masters(
    request: &DoctorRequest,
    info: &ClusterInfo,
    results: &mut BTreeMap<String, DoctorStatus>,
) -> Check<BTreeSet<String>> {
    let clusters = info.cluster_addr_table.as_ref().ok_or(DoctorStatus::InvalidEvidence)?;
    if clusters.is_empty() {
        return Err(DoctorStatus::InvalidEvidence);
    }
    let names = clusters.get(request.cluster()).ok_or(DoctorStatus::ClusterMismatch)?;
    let brokers = info.broker_addr_table.as_ref().ok_or(DoctorStatus::InvalidEvidence)?;
    if clusters
        .iter()
        .any(|(cluster, other)| cluster.as_str() != request.cluster() && !names.is_disjoint(other))
    {
        return Err(DoctorStatus::Duplicate);
    }
    if names.iter().any(|name| !request.masters.contains_key(name.as_str()))
        || brokers
            .iter()
            .any(|(name, data)| data.cluster() == request.cluster() && !names.contains(name))
    {
        return Err(DoctorStatus::UnexpectedMaster);
    }
    let mut missing = BTreeSet::new();
    for (name, status) in results {
        if !names.contains(name.as_str())
            || brokers
                .get(name.as_str())
                .is_none_or(|data| !data.broker_addrs().contains_key(&0))
        {
            *status = DoctorStatus::MasterMissing;
            missing.insert(name.clone());
        }
    }
    let mut present = request.clone();
    present.masters.retain(|name, _| !missing.contains(name));
    if present
        .masters()
        .any(|name| brokers.get(name).is_none_or(|data| data.broker_name() != name))
    {
        return Err(DoctorStatus::InvalidEvidence);
    }
    verify_masters(
        &present,
        present.masters().filter_map(|name| brokers.get(name)),
        DoctorStatus::UnexpectedMaster,
    )?;

    // The selected brokers are internally consistent. No other Broker may
    // claim a pinned endpoint, even under a replica ID.
    let pinned: BTreeSet<_> = present.masters.values().map(String::as_str).collect();
    for (name, broker) in brokers {
        if !present.masters.contains_key(name.as_str())
            && broker
                .broker_addrs()
                .values()
                .filter_map(|address| canonical_remoting_endpoint(address))
                .any(|address| pinned.contains(address.as_str()))
        {
            return Err(DoctorStatus::Duplicate);
        }
    }
    Ok(missing)
}

fn verify_route(request: &DoctorRequest, route: TopicRouteData) -> Check<()> {
    let mut queues = BTreeSet::new();
    for queue in &route.queue_datas {
        if !queues.insert(queue.broker_name().as_str()) {
            return Err(DoctorStatus::Duplicate);
        }
        if queue.read_queue_nums() == 0 && queue.write_queue_nums() == 0 {
            return Err(DoctorStatus::RouteMismatch);
        }
    }
    if queues.into_iter().ne(request.masters()) {
        return Err(DoctorStatus::RouteMismatch);
    }
    verify_masters(request, route.broker_datas.iter(), DoctorStatus::RouteMismatch)
}

fn verify_masters<'a>(
    request: &DoctorRequest,
    brokers: impl Iterator<Item = &'a BrokerData>,
    mismatch: DoctorStatus,
) -> Check<()> {
    let mut names = BTreeSet::new();
    let mut endpoints = BTreeSet::new();
    let mut mismatched = false;
    for data in brokers {
        let name = data.broker_name().as_str();
        if !names.insert(name) {
            return Err(DoctorStatus::Duplicate);
        }
        mismatched |= data.cluster() != request.cluster();
        for endpoint in data.broker_addrs().values() {
            if !endpoints.insert(canonical_remoting_endpoint(endpoint).ok_or(mismatch)?) {
                return Err(DoctorStatus::Duplicate);
            }
        }
        let master = data
            .broker_addrs()
            .get(&0)
            .and_then(|address| canonical_remoting_endpoint(address))
            .ok_or(mismatch)?;
        mismatched |= request.masters.get(name) != Some(&master);
    }
    if mismatched || names.into_iter().ne(request.masters()) {
        return Err(mismatch);
    }
    Ok(())
}

#[cfg(test)]
#[path = "doctor_tests.rs"]
mod tests;
