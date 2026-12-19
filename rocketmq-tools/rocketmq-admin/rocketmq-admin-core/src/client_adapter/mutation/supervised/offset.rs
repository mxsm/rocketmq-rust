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

//! Resolve and execute the exact conditional queue writes used by both
//! timestamp resets and per-queue restores.

use super::*;

#[cfg(feature = "client-adapter")]
#[path = "strict.rs"]
mod strict;

struct Master {
    address: CheetahString,
    read_queues: u32,
}

async fn route<A: MQAdminMutationExt + ?Sized>(
    admin: &A,
    cluster: &str,
    topic: &str,
) -> AdminResult<BTreeMap<String, Master>> {
    let cluster_info = admin
        .mutation_cluster_info()
        .await
        .map_err(|source| promote_to_admin_error("mutation_cluster_info", source))?;
    let selected_masters = master_targets_by_cluster_name(&cluster_info, cluster)?;
    let route = require_topic_route(admin, topic).await?;
    let selected_names = selected_masters
        .iter()
        .map(|(broker_name, _)| broker_name.as_str())
        .collect::<HashSet<_>>();
    let mut route_masters = HashMap::with_capacity(selected_masters.len());
    for broker in &route.broker_datas {
        if !selected_names.contains(broker.broker_name().as_str()) {
            continue;
        }
        if broker.cluster() != cluster || route_masters.contains_key(broker.broker_name().as_str()) {
            return Err(AdminError::operation_failed(
                "mutation_topic_route",
                "selected Topic route has inconsistent broker identity",
            ));
        }
        let master = broker.broker_addrs().get(&MASTER_ID).ok_or_else(|| {
            AdminError::operation_failed("mutation_topic_route", "selected Topic route broker has no master")
        })?;
        route_masters.insert(broker.broker_name().to_string(), master.clone());
    }
    let mut queue_data = HashMap::with_capacity(selected_masters.len());
    for queue in &route.queue_datas {
        let broker_name = queue.broker_name().to_string();
        if !selected_names.contains(broker_name.as_str()) {
            continue;
        }
        if queue_data.insert(broker_name, queue.read_queue_nums()).is_some() {
            return Err(AdminError::operation_failed(
                "mutation_topic_route",
                "selected Topic route has duplicate queue ownership",
            ));
        }
    }
    let mut masters = BTreeMap::new();
    for (broker_name, address) in selected_masters {
        if route_masters.get(&broker_name) != Some(&address) {
            return Err(AdminError::operation_failed(
                "mutation_topic_route",
                "selected Topic route does not match cluster topology",
            ));
        }
        let read_queues = queue_data.get(&broker_name).copied().ok_or_else(|| {
            AdminError::operation_failed("mutation_topic_route", "selected Topic route has no queue ownership")
        })?;
        masters.insert(broker_name, Master { address, read_queues });
    }
    checked_offset_target_budget(queue_data.values().copied())?;
    Ok(masters)
}

pub(super) async fn preview_offset_reset_with_admin<A: MQAdminMutationExt + ?Sized>(
    admin: &A,
    seal: Arc<MutationPlanSeal>,
    request: &OffsetResetPreviewRequest,
) -> AdminResult<OffsetResetPlan> {
    let cluster = require_non_empty("cluster", &request.cluster)?.to_owned();
    let topic = validate_supervised_topic(&request.topic)?;
    let group = validate_supervised_group(&request.consumer_group)?;
    if request.timestamp < 0 {
        return Err(AdminError::invalid_argument(
            "timestamp",
            "must be a non-negative RocketMQ timestamp",
        ));
    }
    let masters = route(admin, &cluster, &topic).await?;
    let normalized = OffsetResetPreviewRequest {
        cluster,
        topic,
        consumer_group: group,
        timestamp: request.timestamp,
        force: request.force,
    };
    preview_offset_reset(admin, seal, normalized, masters, OffsetSelection::from(request)).await
}

// Both callers supply an already validated route. Never resolve it again
// after the pinned caller has compared its reviewed targets.
async fn preview_offset_reset<A: MQAdminMutationExt + ?Sized>(
    admin: &A,
    seal: Arc<MutationPlanSeal>,
    request: OffsetResetPreviewRequest,
    masters: BTreeMap<String, Master>,
    selection: OffsetSelection,
) -> AdminResult<OffsetResetPlan> {
    let target_budget = masters.values().map(|master| master.read_queues as usize).sum();
    let mut targets = Vec::with_capacity(target_budget);
    let mut failures = Vec::new();
    for (
        broker_name,
        Master {
            address: master_addr,
            read_queues: read_queue_nums,
        },
    ) in masters
    {
        match admin
            .preview_consumer_offset_reset_on_broker(
                master_addr.clone(),
                broker_name.clone().into(),
                read_queue_nums,
                request.consumer_group.as_str().into(),
                request.topic.as_str().into(),
                request.timestamp,
            )
            .await
        {
            Ok(rows) => {
                let mut queue_ids = rows.iter().map(|row| row.queue_id).collect::<Vec<_>>();
                queue_ids.sort_unstable();
                if rows.len() != read_queue_nums as usize
                    || rows.iter().any(|row| {
                        row.broker_name != broker_name || row.queue_id < 0 || row.queue_id >= read_queue_nums as i32
                    })
                    || queue_ids
                        .iter()
                        .enumerate()
                        .any(|(expected, actual)| *actual != expected as i32)
                {
                    return Err(AdminError::operation_failed(
                        "preview_consumer_offset_reset_on_broker",
                        "Broker returned rows outside the selected Topic queue range",
                    ));
                }
                if targets.len().saturating_add(rows.len()) > target_budget {
                    return Err(AdminError::invalid_argument(
                        "offsetTargets",
                        "Broker returned more queue targets than the selected Topic route",
                    ));
                }
                for row in rows {
                    let planned_offset =
                        planned_offset_for_force(row.current_offset, row.planned_offset, request.force);
                    let delta = planned_offset
                        .checked_sub(row.current_offset)
                        .ok_or_else(|| AdminError::invalid_argument("offset", "planned offset delta overflowed"))?;
                    targets.push(ResolvedOffsetResetTarget {
                        broker_addr: master_addr.to_string(),
                        row: OffsetResetPreviewRow {
                            broker_name: row.broker_name,
                            queue_id: row.queue_id,
                            current_offset: row.current_offset,
                            planned_offset,
                            delta,
                            changed: planned_offset != row.current_offset,
                        },
                    });
                }
            }
            Err(error) => failures.push(client_failure(broker_name, None, &error)),
        }
    }
    OffsetResetPlan::try_new(
        seal,
        request.cluster,
        request.topic,
        request.consumer_group,
        selection,
        targets,
        failures,
    )
}

enum ReadFailure {
    Transport(bool),
    #[cfg(feature = "client-adapter")]
    InvalidProof,
}

pub(super) async fn execute_offset_reset_checked<A: MQAdminMutationExt + ?Sized>(
    admin: &A,
    session_seal: &Arc<MutationPlanSeal>,
    plan: &OffsetResetPlan,
) -> AdminResult<OffsetResetReport> {
    ensure_same_plan_seal(session_seal, &plan.seal)?;
    #[cfg(feature = "client-adapter")]
    if !matches!(plan.selection, OffsetSelection::Timestamp { .. }) {
        return Err(AdminError::invalid_argument(
            "plan",
            "a pinned rewind or restore requires reviewed execution",
        ));
    }

    // Existing mutation-only clients keep their single verification read and
    // independent per-target outcomes, including a successful unchanged row.
    Ok(dispatch(admin, plan, None, |target| async move {
        admin
            .mutation_consumer_offset(
                target.broker_addr.as_str().into(),
                plan.consumer_group.as_str().into(),
                plan.topic.as_str().into(),
                target.row.queue_id,
            )
            .await
            .map_err(|error| ReadFailure::Transport(crate::canonical_is_retryable(&error)))
    })
    .await)
}

/// A supervised caller supplies a stop check between conditional requests.
/// Never cancel a dispatched write or its verification to advance the loop.
async fn dispatch<'a, A: MQAdminMutationExt + ?Sized, F>(
    admin: &'a A,
    plan: &'a OffsetResetPlan,
    mut stop: Option<&mut (dyn FnMut() -> bool + Send)>,
    read: impl Fn(&'a ResolvedOffsetResetTarget) -> F,
) -> OffsetResetReport
where
    F: std::future::Future<Output = Result<i64, ReadFailure>>,
{
    let strict = stop.is_some();
    let mut halted = false;
    let mut outcome = OffsetResetReport {
        failures: plan.failures().to_vec(),
        targets: Vec::with_capacity(plan.targets.len()),
    };
    for target in &plan.targets {
        let row = &target.row;
        let mut receipt = OffsetResetTargetReport {
            broker_name: row.broker_name.clone(),
            queue_id: row.queue_id,
            expected_offset: row.current_offset,
            planned_offset: row.planned_offset,
            observed_offset: None,
            applied: Some(false),
            changed: row.changed,
            failure: None,
            retryable: false,
        };
        if !row.changed {
            receipt.observed_offset = Some(row.current_offset);
            receipt.applied = Some(!strict);
            outcome.targets.push(receipt);
            continue;
        }
        if halted || stop.as_mut().is_some_and(|check| check()) {
            halted = true;
            outcome.targets.push(receipt);
            continue;
        }
        let result = admin
            .reset_consumer_offset_if_current(
                target.broker_addr.as_str().into(),
                plan.consumer_group.as_str().into(),
                plan.topic.as_str().into(),
                row.queue_id,
                row.current_offset,
                row.planned_offset,
            )
            .await;
        match result {
            Ok(result) if result.applied => {
                receipt.applied = Some(true);
                let mut verified = read(target).await;
                // Only a failed read can be retried. A different offset or
                // a mismatched identity is evidence, never a transient error.
                if strict && matches!(verified, Err(ReadFailure::Transport(_))) {
                    verified = read(target).await;
                }
                match verified {
                    Ok(offset) => receipt.observed_offset = Some(offset),
                    Err(ReadFailure::Transport(retryable)) => receipt.retryable = retryable,
                    #[cfg(feature = "client-adapter")]
                    Err(ReadFailure::InvalidProof) => {}
                }
                if receipt.observed_offset != Some(row.planned_offset) {
                    receipt.failure = Some(MutationFailureCode::VerificationFailed);
                }
            }
            Ok(result) => {
                receipt.changed = false;
                receipt.observed_offset = Some(result.actual_offset);
                receipt.failure = Some(MutationFailureCode::Conflict);
            }
            Err(error) => {
                receipt.changed = false;
                receipt.applied = None;
                receipt.failure = Some(MutationFailureCode::Unavailable);
                if strict {
                    // Even a matching read cannot prove who wrote the value.
                    receipt.observed_offset = read(target).await.ok();
                } else {
                    receipt.retryable = crate::canonical_is_retryable(&error);
                }
            }
        }
        halted = strict && receipt.failure.is_some();
        outcome.targets.push(receipt);
    }
    outcome
}

#[cfg(test)]
#[path = "offset_tests.rs"]
mod tests;
