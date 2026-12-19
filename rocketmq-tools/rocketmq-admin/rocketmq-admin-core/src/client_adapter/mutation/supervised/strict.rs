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

//! Session-bound execution with exact offset-table evidence. Reading the
//! ordinary reset marker or a synthesized zero would not verify the CAS.

use super::*;
use crate::core::broker::canonical_remoting_endpoint;
use crate::read_client_adapter::offset_plan::{
    validate_rewind_scope, verify_offset_position, verify_offset_route, QueuePreview,
};
use crate::read_client_adapter::DoctorRequest;
use rocketmq_client_rust::DefaultMQAdminExt;
use rocketmq_model::message::MessageQueue;

impl MutationAdminSession {
    /// Rebuild a rewind in this session using only the registered masters
    /// and the reviewed queue counts. Callers must compare the resulting
    /// rows to the original preview and bind each reviewed master.
    ///
    /// # Errors
    /// Rejects a closed session, invalid scope, forced resets or a different
    /// cluster, master set, endpoint or queue layout before any Broker call.
    pub async fn preview_offset_reset_pinned(
        &mut self,
        request: &OffsetResetPreviewRequest,
        pins: &DoctorRequest,
        counts: &BTreeMap<String, u32>,
    ) -> AdminResult<OffsetResetPlan> {
        self.inner.ensure_open()?;
        preview_pinned_reset(&self.inner.inner, Arc::clone(&self.plan_seal), request, pins, counts).await
    }

    /// Resolve an exact, potentially partial restore against the current
    /// Topic route. The caller must separately verify that the group is
    /// offline and compare the plan with the reviewed targets and pins.
    ///
    /// # Errors
    /// Rejects invalid or duplicate queues, missing evidence, drift, expired
    /// offsets, inconsistent masters and closed sessions before any writes.
    pub async fn preview_offset_restore(
        &mut self,
        request: &OffsetRestoreRequest,
        pins: &DoctorRequest,
        counts: &BTreeMap<String, u32>,
    ) -> AdminResult<OffsetResetPlan> {
        self.inner.ensure_open()?;
        validate_restore(request)?;
        let admin = &self.inner.inner;
        let layout = pinned_route(admin, &request.cluster, &request.topic, pins, counts).await?;
        let mut plan = resolve_restore(request, Arc::clone(&self.plan_seal), &layout)?;
        for target in &plan.targets {
            let read_queues = layout[&target.row.broker_name].read_queues;
            let position = probe(admin, &plan, target, read_queues).await.map_err(|_| {
                AdminError::operation_failed("offset_restore", "committed position could not be verified")
            })?;
            check_restore(&mut plan.masters, target, read_queues, position)?;
        }
        Ok(plan)
    }

    /// Write at most once per changed queue. A stop request is sampled
    /// immediately before dispatch. A dispatched request always finishes
    /// its observation, even if the caller requests a stop in the interim.
    /// Use [OffsetResetPlan::bind_master] for every selected Broker first.
    ///
    /// # Errors
    /// Rejects an incomplete, unbound or foreign plan or a closed session.
    /// After dispatch starts, all per-queue failures are in the report.
    pub async fn execute_offset_reset_until(
        &mut self,
        plan: &OffsetResetPlan,
        mut stop: impl FnMut() -> bool + Send,
    ) -> AdminResult<OffsetResetReport> {
        self.inner.ensure_open()?;
        require_bound(&self.plan_seal, plan)?;
        let admin = &self.inner.inner;
        Ok(dispatch(admin, plan, Some(&mut stop), |target| async move {
            let master = &plan.masters[&target.row.broker_name];
            let value = probe(admin, plan, target, master.read_queues).await?;
            if value.master_fingerprint.as_ref() != Some(&master.fingerprint) {
                return Err(ReadFailure::InvalidProof);
            }
            value.current.ok_or(ReadFailure::InvalidProof)
        })
        .await)
    }
}

async fn preview_pinned_reset<A: MQAdminMutationExt + ?Sized>(
    admin: &A,
    seal: Arc<MutationPlanSeal>,
    request: &OffsetResetPreviewRequest,
    pins: &DoctorRequest,
    counts: &BTreeMap<String, u32>,
) -> AdminResult<OffsetResetPlan> {
    if request.force
        || request.timestamp < 0
        || validate_rewind_scope(&request.cluster, &request.consumer_group, &request.topic).is_err()
    {
        return Err(AdminError::invalid_argument("offsetReset", "invalid rewind request"));
    }
    let layout = pinned_route(admin, &request.cluster, &request.topic, pins, counts).await?;
    let selection = OffsetSelection::PinnedRewind {
        timestamp: request.timestamp,
    };
    preview_offset_reset(admin, seal, request.clone(), layout, selection).await
}

// Read discovery only from the NameServer. Validate *all* targets, including
// those outside a partial restore, before sending any Broker request. The
// dispatch addresses always come from the pins, never from discovery.
async fn pinned_route<A: MQAdminMutationExt + ?Sized>(
    admin: &A,
    cluster: &str,
    topic: &str,
    pins: &DoctorRequest,
    counts: &BTreeMap<String, u32>,
) -> AdminResult<BTreeMap<String, Master>> {
    let invalid =
        || AdminError::operation_failed("offset_route", "could not verify the reviewed cluster and queue layout");
    if cluster != pins.cluster() || counts.keys().ne(pins.pins().keys()) || counts.values().any(|&count| count == 0) {
        return Err(invalid());
    }
    checked_offset_target_budget(counts.values().copied())?;
    let info = admin.mutation_cluster_info().await.map_err(|_| invalid())?;
    let route = admin
        .mutation_topic_route(topic.into())
        .await
        .map_err(|_| invalid())?
        .ok_or_else(invalid)?;
    let queues = verify_offset_route(pins, &info, route).map_err(|_| invalid())?;
    if &queues != counts {
        return Err(invalid());
    }
    Ok(pins
        .pins()
        .iter()
        .map(|(name, address)| {
            (
                name.clone(),
                Master {
                    address: address.as_str().into(),
                    read_queues: counts[name],
                },
            )
        })
        .collect())
}

fn require_bound(seal: &Arc<MutationPlanSeal>, plan: &OffsetResetPlan) -> AdminResult<()> {
    ensure_same_plan_seal(seal, &plan.seal)?;
    if plan.targets.is_empty()
        || !plan.failures().is_empty()
        || plan.targets.iter().any(|target| {
            let row = &target.row;
            row.current_offset < 0
                || row.planned_offset < 0
                || !plan
                    .masters
                    .get(&row.broker_name)
                    .is_some_and(|master| master.bound && (0..master.read_queues as i32).contains(&row.queue_id))
        })
    {
        return Err(AdminError::invalid_argument(
            "plan",
            "incomplete offset review or unbound master",
        ));
    }
    Ok(())
}

fn validate_restore(request: &OffsetRestoreRequest) -> AdminResult<()> {
    validate_rewind_scope(&request.cluster, &request.consumer_group, &request.topic)
        .map_err(|_| AdminError::invalid_argument("offsetRestore", "invalid restore scope"))?;
    if request.targets.is_empty() || request.targets.len() > MAX_OFFSET_RESET_TARGETS {
        return Err(AdminError::invalid_argument(
            "offsetTargets",
            "expected 1 to 1000 queues",
        ));
    }
    let mut selected = HashSet::with_capacity(request.targets.len());
    for target in &request.targets {
        if target.broker_name.trim().is_empty()
            || target.broker_name.trim() != target.broker_name
            || !(0..MAX_OFFSET_RESET_TARGETS as i32).contains(&target.queue_id)
            || target.expected_offset < 0
            || target.target_offset < 0
            || !selected.insert((&target.broker_name, target.queue_id))
        {
            return Err(AdminError::invalid_argument(
                "offsetTargets",
                "invalid or duplicate restore queue",
            ));
        }
    }
    Ok(())
}

fn resolve_restore(
    request: &OffsetRestoreRequest,
    seal: Arc<MutationPlanSeal>,
    layout: &BTreeMap<String, Master>,
) -> AdminResult<OffsetResetPlan> {
    let mut targets = Vec::with_capacity(request.targets.len());
    for item in &request.targets {
        let address = layout
            .get(&item.broker_name)
            .filter(|master| item.queue_id < master.read_queues as i32)
            .and_then(|master| canonical_remoting_endpoint(&master.address))
            .ok_or_else(|| AdminError::invalid_argument("offsetTargets", "queue is outside the selected route"))?;
        targets.push(ResolvedOffsetResetTarget {
            broker_addr: address,
            row: OffsetResetPreviewRow {
                broker_name: item.broker_name.clone(),
                queue_id: item.queue_id,
                current_offset: item.expected_offset,
                planned_offset: item.target_offset,
                delta: item.target_offset - item.expected_offset,
                changed: item.target_offset != item.expected_offset,
            },
        });
    }
    OffsetResetPlan::try_new(
        seal,
        request.cluster.clone(),
        request.topic.clone(),
        request.consumer_group.clone(),
        OffsetSelection::Restore,
        targets,
        Vec::new(),
    )
}

fn check_restore(
    masters: &mut BTreeMap<String, OffsetMaster>,
    target: &ResolvedOffsetResetTarget,
    read_queues: u32,
    position: QueuePreview,
) -> AdminResult<()> {
    let row = &target.row;
    let invalid = || AdminError::operation_failed("offset_restore", "offset, retained range or master changed");
    let Some((minimum, maximum)) = position.minimum.zip(position.maximum) else {
        return Err(invalid());
    };
    if position.current != Some(row.current_offset) || !(minimum..=maximum).contains(&row.planned_offset) {
        return Err(invalid());
    }
    let fingerprint = position.master_fingerprint.ok_or_else(invalid)?;
    let master = masters.entry(row.broker_name.clone()).or_insert_with(|| OffsetMaster {
        read_queues,
        fingerprint: fingerprint.clone(),
        bound: false,
    });
    if master.read_queues != read_queues || master.fingerprint != fingerprint {
        return Err(invalid());
    }
    Ok(())
}

async fn probe(
    admin: &DefaultMQAdminExt,
    plan: &OffsetResetPlan,
    target: &ResolvedOffsetResetTarget,
    read_queues: u32,
) -> Result<QueuePreview, ReadFailure> {
    let queue = MessageQueue::from_parts(
        plan.topic.as_str(),
        target.row.broker_name.as_str(),
        target.row.queue_id,
    );
    let address = canonical_remoting_endpoint(&target.broker_addr).ok_or(ReadFailure::InvalidProof)?;
    let observation = admin
        .offset_plan_probe_at(&address, &plan.consumer_group, &queue)
        .await
        .map_err(|error| ReadFailure::Transport(crate::canonical_is_retryable(&error)))?;
    let value = verify_offset_position(
        &plan.cluster,
        &address,
        &plan.consumer_group,
        queue,
        read_queues,
        observation,
    )
    .map_err(|_| ReadFailure::InvalidProof)?;
    if value.blocker.is_some() || value.current.is_none() {
        return Err(ReadFailure::InvalidProof);
    }
    Ok(value)
}

#[cfg(test)]
#[path = "strict_tests.rs"]
mod tests;
