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

//! Complete, exact-target rewind evidence. This module has no mutation client.

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

use rocketmq_client_rust::DefaultMQAdminExt;
use rocketmq_model::common::constant::PermName;
use rocketmq_model::message::MessageQueue;
use rocketmq_protocol::protocol::body::broker_body::cluster_info::ClusterInfo;
use rocketmq_protocol::protocol::route::topic_route_data::TopicRouteData;
use tokio::time::Instant;

use super::{DoctorRequest, ReadAdminSession};
use crate::consumer_observation::sample::{
    routing,
    source::{classify, Read, Source},
};
use crate::core::broker::canonical_remoting_endpoint;
use crate::core::consumer_observation::{QueueSampleRequest, SampleFailureKind as Failure};
use crate::core::supervised_mutation::{OffsetResetPreviewRequest, MAX_OFFSET_RESET_TARGETS};

#[path = "offset_plan/evidence.rs"]
mod evidence;
#[cfg(feature = "named-context")]
#[path = "offset_plan/review.rs"]
mod review;
use evidence::{digest, Baseline};
pub use evidence::{Blocker, OffsetPositions, OffsetPreview, QueuePreview, Review};

/// Failure of a read or of an invariant required before admitting any review.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PlanError {
    Invalid,
    MissingTopic,
    Denied,
    Cancelled,
    Timeout,
    StaticTopic,
    TargetLimit,
    Budget { required: usize },
    RouteMismatch,
    MasterMismatch,
    Changed,
    Unavailable,
    Malformed,
}

impl From<Failure> for PlanError {
    fn from(value: Failure) -> Self {
        match value {
            Failure::Denied => Self::Denied,
            Failure::Timeout => Self::Timeout,
            Failure::Cancelled => Self::Cancelled,
            Failure::StaticTopic => Self::StaticTopic,
            Failure::Mismatch => Self::RouteMismatch,
            Failure::Malformed | Failure::InvalidOffset | Failure::RowLimit => Self::Malformed,
            Failure::MissingRoute
            | Failure::GroupMissing
            | Failure::Unavailable
            | Failure::Unsupported
            | Failure::Uncommitted
            | Failure::OutsideRetryRoute
            | Failure::OffsetChanged
            | Failure::VerificationLimit => Self::Unavailable,
        }
    }
}

type Result<T> = std::result::Result<T, PlanError>;

/// Check the observation scope and the stricter requirements for a future
/// conditional reset. Call before loading credentials and again on preview.
///
/// # Errors
/// Returns [PlanError::Invalid] for reserved or invalid business targets.
pub fn validate_rewind_scope(cluster: &str, group: &str, topic: &str) -> Result<QueueSampleRequest> {
    use rocketmq_protocol::protocol::header::query_consumer_offset_response_header::OffsetPlanProof;

    if !OffsetPlanProof::valid_target(topic, group) {
        return Err(PlanError::Invalid);
    }
    QueueSampleRequest::try_new(cluster, group, topic, 1).map_err(|_| PlanError::Invalid)
}

// Keep the raw instance identifiers inside the observation layer. A review
// may collect queue evidence one master at a time, but identity ownership
// must be unique across the entire selection.
#[derive(Default)]
pub(crate) struct MasterInstances(BTreeMap<String, String>);

#[derive(Clone, Copy)]
enum Observation {
    Rewind(i64),
    Position,
}

fn check_budget(queues: usize, max_calls: usize) -> Result<()> {
    // The layout caps the total at MAX_OFFSET_RESET_TARGETS. Reserve
    // discovery and route checks twice, two proofs per queue, and one
    // timestamp lookup or pending reset check per queue.
    let required = 4 + 3 * queues;
    if required > max_calls {
        return Err(PlanError::Budget { required });
    }
    Ok(())
}

struct Reads<'a, F> {
    client: &'a DefaultMQAdminExt,
    pins: &'a DoctorRequest,
    stop: Pin<&'a mut F>,
    deadline: Instant,
}

impl<F: Future<Output = ()>> Reads<'_, F> {
    async fn read<T>(&mut self, future: impl Future<Output = Read<T>>) -> Result<T> {
        let now = Instant::now();
        if now >= self.deadline {
            return Err(PlanError::Timeout);
        }
        let until = self.deadline.min(now + Duration::from_secs(2));
        let result = tokio::select! {
            biased;
            () = self.stop.as_mut() => return Err(PlanError::Cancelled),
            reply = tokio::time::timeout_at(until, future) => reply.map_err(|_| PlanError::Timeout)?,
        };
        if Instant::now() >= until {
            return Err(PlanError::Timeout);
        }
        result.map_err(Into::into)
    }

    async fn route(&mut self, topic: &str) -> Result<Layout> {
        let client = self.client;
        let pins = self.pins;
        let info = self.read(client.cluster(pins.nameserver())).await?;
        if !pins.matches_discovery(&info) {
            return Err(PlanError::MasterMismatch);
        }
        let data = self
            .read(async {
                match client.route(pins.nameserver(), topic).await {
                    Err(Failure::MissingRoute) => Ok(None),
                    other => other.map(Some),
                }
            })
            .await?
            .ok_or(PlanError::MissingTopic)?;
        layout(pins, &info, data)
    }

    // Always verify the full set twice, bracketing timestamp lookups or
    // the ordinary queue reads needed to disambiguate pending resets.
    async fn queues(
        &mut self,
        queues: &BTreeMap<String, u32>,
        instances: &mut MasterInstances,
        topic: &str,
        group: &str,
        observation: Observation,
    ) -> Result<Vec<QueuePreview>> {
        let pins = self.pins;
        let client = self.client;
        let mut targets = Vec::new();
        for (broker, &count) in queues {
            let endpoint = pins.pins().get(broker).ok_or(PlanError::MasterMismatch)?;
            let mut identity = None;
            for queue_id in 0..count {
                let target = Target {
                    queue: MessageQueue::from_parts(topic, broker.as_str(), queue_id as i32),
                    count,
                    endpoint,
                };
                let baseline = self.baseline(group, &target).await?;
                let master = baseline.master.clone();
                if identity.get_or_insert_with(|| master.clone()) != &master {
                    return Err(PlanError::Changed);
                }
                if let Some(instance) = &baseline.instance {
                    let owner = instances.0.entry(instance.clone()).or_insert_with(|| broker.clone());
                    if owner != broker {
                        return Err(PlanError::MasterMismatch);
                    }
                }
                targets.push((target, baseline));
            }
        }
        let Observation::Rewind(timestamp) = observation else {
            let mut rows = Vec::with_capacity(targets.len());
            for (target, before) in targets {
                let visible = if before.pending_commit().is_some() {
                    self.read(async {
                        client
                            .queue_commit_at(target.endpoint, group, &target.queue)
                            .await
                            .map_err(classify)
                    })
                    .await?
                } else {
                    None
                };
                let after = self.baseline(group, &target).await?;
                rows.push(before.position(after, target.queue, visible)?);
            }
            return Ok(rows);
        };
        let mut candidates = Vec::with_capacity(targets.len());
        for (target, _) in &targets {
            let value = self
                .read(async {
                    client
                        .rewind_candidate_at(target.endpoint, &target.queue, timestamp)
                        .await
                        .map_err(classify)
                })
                .await?;
            candidates.push(value);
        }
        let mut rows = Vec::with_capacity(targets.len());
        for ((target, before), raw) in targets.into_iter().zip(candidates) {
            let after = self.baseline(group, &target).await?;
            rows.push(before.finish(after, target.queue, raw, timestamp)?);
        }
        Ok(rows)
    }

    async fn baseline(&mut self, group: &str, target: &Target<'_>) -> Result<Baseline> {
        let client = self.client;
        let observation = self
            .read(async {
                client
                    .offset_plan_probe_at(target.endpoint, group, &target.queue)
                    .await
                    .map_err(classify)
            })
            .await?;
        Baseline::verify(self.pins.cluster(), group, target, observation)
    }
}

#[derive(PartialEq, Eq)]
struct Layout {
    queues: BTreeMap<String, u32>,
    fingerprint: String,
}

fn layout(pins: &DoctorRequest, info: &ClusterInfo, route: TopicRouteData) -> Result<Layout> {
    // A shared Topic with other clusters, a subset of the pins or a
    // different replica set is not a complete, unambiguous reset target.
    let brokers = info.broker_addr_table.as_ref().ok_or(PlanError::MasterMismatch)?;
    if route.broker_datas.len() != pins.pins().len()
        || route.queue_datas.len() != pins.pins().len()
        || route.queue_datas.iter().any(|q| !PermName::is_readable(q.perm()))
    {
        return Err(PlanError::RouteMismatch);
    }
    let mut members = BTreeMap::new();
    for broker in &route.broker_datas {
        let name = broker.broker_name().as_str();
        if !pins.pins().contains_key(name)
            || broker.enable_acting_master()
            || brokers
                .get(name)
                .is_none_or(|b| b.enable_acting_master() || b.broker_addrs().len() != broker.broker_addrs().len())
        {
            return Err(PlanError::RouteMismatch);
        }
        for (id, address) in broker.broker_addrs() {
            let address = canonical_remoting_endpoint(address).ok_or(PlanError::RouteMismatch)?;
            members.insert((name.to_owned(), *id), address);
        }
    }
    let mut queues: Vec<_> = route
        .queue_datas
        .iter()
        .map(|q| {
            (
                q.broker_name().to_string(),
                q.read_queue_nums(),
                q.write_queue_nums(),
                q.perm(),
                q.topic_sys_flag(),
            )
        })
        .collect();
    queues.sort();
    let verified = routing::verify(pins, info, route)?;
    if verified.keys().ne(pins.pins().keys()) {
        return Err(PlanError::RouteMismatch);
    }
    let count: u64 = verified.values().map(|q| u64::from(q.read)).sum();
    if count == 0 || count > MAX_OFFSET_RESET_TARGETS as u64 {
        return Err(PlanError::TargetLimit);
    }
    let fingerprint = digest(&(
        "offset-route/v1",
        pins.cluster(),
        pins.nameserver(),
        members.into_iter().collect::<Vec<_>>(),
        queues,
    ))?;
    Ok(Layout {
        queues: verified.into_iter().map(|(name, q)| (name, q.read)).collect(),
        fingerprint,
    })
}

/// Compare both NameServer replies with the registered identity using the
/// same complete route checks as the read-only preview. The mutation adapter
/// must also match these counts against the reviewed queues before contacting
/// any Broker.
#[cfg(feature = "client-adapter")]
pub(crate) fn verify_offset_route(
    pins: &DoctorRequest,
    info: &ClusterInfo,
    route: TopicRouteData,
) -> Result<BTreeMap<String, u32>> {
    if !pins.matches_discovery(info) {
        return Err(PlanError::MasterMismatch);
    }
    Ok(layout(pins, info, route)?.queues)
}

struct Target<'a> {
    queue: MessageQueue,
    count: u32,
    endpoint: &'a str,
}

// A mutation session already resolved this master and queue. Match the
// exact conditional-table proof, including a pending reset marker. A single
// read does not establish stability, so the caller compares the fingerprint
// and committed position against the evidence it obtained before dispatch.
#[cfg(feature = "client-adapter")]
pub(crate) fn verify_offset_position(
    cluster: &str,
    endpoint: &str,
    group: &str,
    queue: MessageQueue,
    read_queues: u32,
    observation: rocketmq_protocol::protocol::header::query_consumer_offset_response_header::OffsetPlanObservation,
) -> Result<QueuePreview> {
    validate_rewind_scope(cluster, group, queue.topic_str())?;
    if queue.queue_id() < 0 || queue.queue_id() as u32 >= read_queues || read_queues as usize > MAX_OFFSET_RESET_TARGETS
    {
        return Err(PlanError::Invalid);
    }
    let target = Target {
        queue,
        count: read_queues,
        endpoint,
    };
    let evidence = Baseline::verify(cluster, group, &target, observation)?;
    Ok(evidence.table_position(target.queue, None))
}

// The full adapter also needs exact evidence for a single validated master.
// Keep this read-only. A caller can discard the result or compare it to an
// earlier observation but no capability is attached to these rows.
#[cfg(feature = "client-adapter")]
pub(crate) async fn preview_master(
    client: &DefaultMQAdminExt,
    pins: &DoctorRequest,
    request: &OffsetResetPreviewRequest,
    broker: &str,
    count: u32,
    instances: &mut MasterInstances,
) -> Result<Vec<QueuePreview>> {
    validate_rewind_scope(&request.cluster, &request.consumer_group, &request.topic)?;
    if request.cluster != pins.cluster()
        || request.timestamp < 0
        || count == 0
        || count as usize > MAX_OFFSET_RESET_TARGETS
    {
        return Err(PlanError::Invalid);
    }
    let mut reads = Reads {
        client,
        pins,
        stop: std::pin::pin!(std::future::pending()),
        deadline: Instant::now() + Duration::from_secs(60),
    };
    reads
        .queues(
            &BTreeMap::from([(broker.to_owned(), count)]),
            instances,
            &request.topic,
            &request.consumer_group,
            Observation::Rewind(request.timestamp),
        )
        .await
}

impl ReadAdminSession {
    /// Preview a rewind without constructing a live reset plan. At most
    /// 3N + 4 sequential requests are sent in 60 seconds. Missing proof is
    /// visible in the preview and blocks review of the entire batch.
    ///
    /// # Errors
    /// Rejects force, invalid input, incomplete discovery, invalid master
    /// identities, changed evidence, failed reads and cancellation.
    pub async fn preview_rewind(
        &self,
        pins: &DoctorRequest,
        request: &OffsetResetPreviewRequest,
        cancel: impl Future<Output = ()>,
    ) -> Result<OffsetPreview> {
        self.preview_rewind_budgeted(pins, request, usize::MAX, cancel).await
    }

    /// Preview the same rewind within an explicit remote call budget.
    ///
    /// # Errors
    /// In addition to [Self::preview_rewind] failures, rejects an insufficient
    /// budget before reading any queue.
    pub async fn preview_rewind_budgeted(
        &self,
        pins: &DoctorRequest,
        request: &OffsetResetPreviewRequest,
        max_calls: usize,
        cancel: impl Future<Output = ()>,
    ) -> Result<OffsetPreview> {
        if request.force || request.timestamp < 0 {
            return Err(PlanError::Invalid);
        }
        let scope = validate_rewind_scope(&request.cluster, &request.consumer_group, &request.topic)?;
        let (route, rows) = self
            .observe_offsets(pins, &scope, Observation::Rewind(request.timestamp), max_calls, cancel)
            .await?;
        Ok(OffsetPreview {
            intent: request.clone(),
            route,
            rows,
        })
    }

    /// Read stable committed positions and retention bounds without searching
    /// by timestamp. At most 3N + 4 requests are made in 60 seconds. Each
    /// row must be checked for blockers before using its current offset.
    /// For an offline restore, a pending marker requires one additional
    /// read between the two proofs. The offset visible to consumers must
    /// agree with the committed table. The marker is bound to the comparison.
    ///
    /// # Errors
    /// Rejects invalid scopes, incomplete discovery, inconsistent masters,
    /// changed evidence, failed reads and cancellation.
    pub async fn observe_offset_positions(
        &self,
        pins: &DoctorRequest,
        group: &str,
        topic: &str,
        max_calls: usize,
        cancel: impl Future<Output = ()>,
    ) -> Result<OffsetPositions> {
        let scope = validate_rewind_scope(pins.cluster(), group, topic)?;
        let (route, rows) = self
            .observe_offsets(pins, &scope, Observation::Position, max_calls, cancel)
            .await?;
        Ok(OffsetPositions { scope, route, rows })
    }

    async fn observe_offsets(
        &self,
        pins: &DoctorRequest,
        scope: &QueueSampleRequest,
        observation: Observation,
        max_calls: usize,
        cancel: impl Future<Output = ()>,
    ) -> Result<(String, Vec<QueuePreview>)> {
        self.check_queue_targets(pins, scope).map_err(|_| PlanError::Invalid)?;
        check_budget(0, max_calls)?;
        let mut reads = Reads {
            client: &self.inner,
            pins,
            stop: std::pin::pin!(cancel),
            deadline: Instant::now() + Duration::from_secs(60),
        };
        let initial = reads.route(scope.topic()).await?;
        check_budget(initial.queues.values().map(|n| *n as usize).sum(), max_calls)?;
        let rows = reads
            .queues(
                &initial.queues,
                &mut MasterInstances::default(),
                scope.topic(),
                scope.consumer_group(),
                observation,
            )
            .await?;
        match reads.route(scope.topic()).await {
            Ok(final_route) if final_route == initial => {}
            Ok(_) | Err(PlanError::MissingTopic) => return Err(PlanError::Changed),
            Err(reason) => return Err(reason),
        }
        Ok((initial.fingerprint, rows))
    }
}

#[cfg(test)]
#[path = "offset_plan/tests.rs"]
mod tests;
