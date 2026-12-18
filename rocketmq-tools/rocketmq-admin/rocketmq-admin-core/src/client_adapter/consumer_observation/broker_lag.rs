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

//! One scoped future per Broker. No spawned tasks, route lookups or implicit retries.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::sync::atomic::{AtomicUsize, Ordering};

use futures::{stream, StreamExt};
use rocketmq_client_rust::{ClientError, ConsumerProgressRead, DefaultMQAdminExt, MQAdminConsumerObservationReadExt};
use rocketmq_protocol::code::response_code::ResponseCode;
use rocketmq_protocol::protocol::admin::consume_stats::ConsumeStats;
use rocketmq_protocol::protocol::admin::consume_stats_list::ConsumeStatsList;

use super::{invalid_response_failure, safe_topic_name, source_failure};
use crate::core::broker_lag::{GroupLag, GroupLagRow, QueryBrokerLagRequest, BROKER_LAG_BUDGET_WARNING};
use crate::core::query::{AdminQueryFailureCode, AdminQueryResult, AdminQuerySource, AdminSourceFailure};
use crate::core::{AdminError, AdminResult};

const CONCURRENCY: usize = 8;
const SOURCE: AdminQuerySource = AdminQuerySource::ConsumerStatistics;

// Keep one initial call for every Broker, including those still waiting for a
// slot. Reserve a whole fallback before starting it, but charge only the RPCs
// actually attempted, including when the caller drops the query.
struct Calls<'a> {
    remaining: &'a mut usize,
    spare: AtomicUsize,
    attempted: AtomicUsize,
}

impl Calls<'_> {
    fn reserve_fallback(&self, groups: usize) -> Option<Fallback<'_>> {
        self.spare
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_sub(groups))
            .ok()?;
        Some(Fallback {
            unstarted: groups,
            calls: self,
        })
    }
}

struct Fallback<'a> {
    unstarted: usize,
    calls: &'a Calls<'a>,
}

impl Fallback<'_> {
    fn start_group(&mut self) {
        self.unstarted -= 1;
        self.calls.attempted.fetch_add(1, Ordering::Relaxed);
    }
}

impl Drop for Fallback<'_> {
    fn drop(&mut self) {
        // A Broker timeout can interrupt a fallback between groups. Later
        // Brokers may still need those unused slots.
        self.calls.spare.fetch_add(self.unstarted, Ordering::Relaxed);
    }
}

impl Drop for Calls<'_> {
    fn drop(&mut self) {
        *self.remaining -= *self.attempted.get_mut();
    }
}

pub(crate) async fn query(
    client: &DefaultMQAdminExt,
    request: &QueryBrokerLagRequest,
    remaining: &mut usize,
) -> AdminResult<AdminQueryResult<Vec<GroupLagRow>>> {
    if client.client_config().is_vip_channel_enabled() {
        return Err(AdminError::invalid_argument(
            "vip_channel_enabled",
            "lag requires exact Broker targets",
        ));
    }
    let spare = remaining
        .checked_sub(request.brokers().len())
        .ok_or_else(|| AdminError::invalid_argument("remaining_calls", "insufficient budget for Broker queries"))?;
    let calls = Calls {
        remaining,
        spare: AtomicUsize::new(spare),
        attempted: AtomicUsize::new(0),
    };
    let jobs = request
        .brokers()
        .iter()
        .map(|(broker, endpoint)| observe(client, request, broker, endpoint, &calls))
        .collect::<Vec<_>>();
    let mut jobs = stream::iter(jobs).buffer_unordered(CONCURRENCY);
    let mut rows = Vec::new();
    let mut failures = Vec::new();
    let mut exhausted = false;
    let mut observed = 0;
    while let Some(observation) = jobs.next().await {
        exhausted |= observation.budget_exhausted;
        if observation.rows.iter().any(|row| row.lag != GroupLag::Unknown) {
            observed += 1;
        }
        rows.extend(observation.rows);
        failures.extend(observation.failures);
    }
    // Groups are already in inventory order within each Broker.
    rows.sort_by(|a, b| a.broker_name.cmp(&b.broker_name));
    if observed == 0 && exhausted {
        return Err(AdminError::invalid_argument(
            "remaining_calls",
            "insufficient budget for per-group reads",
        ));
    }
    let mut result = AdminQueryResult::from_sources(rows, observed, failures)?;
    if exhausted {
        result.warnings.push(BROKER_LAG_BUDGET_WARNING.to_owned());
    }
    Ok(result)
}

struct Observation {
    rows: Vec<GroupLagRow>,
    failures: BTreeSet<AdminSourceFailure>,
    budget_exhausted: bool,
}

async fn observe(
    client: &DefaultMQAdminExt,
    request: &QueryBrokerLagRequest,
    broker: &str,
    endpoint: &str,
    calls: &Calls<'_>,
) -> Observation {
    let mut result = Observation {
        rows: request
            .groups()
            .iter()
            .map(|group| GroupLagRow {
                broker_name: broker.to_owned(),
                consumer_group: group.clone(),
                lag: GroupLag::Unknown,
            })
            .collect(),
        failures: BTreeSet::new(),
        budget_exhausted: false,
    };
    let timeout = || AdminSourceFailure::new(SOURCE, AdminQueryFailureCode::Timeout, true, broker);
    let started = tokio::time::Instant::now();
    let read = async {
        calls.attempted.fetch_add(1, Ordering::Relaxed);
        match client.fetch_consume_stats_in_broker_at(endpoint).await {
            Err(error) => {
                result.failures.insert(failure(broker, &error));
            }
            Ok(Some(batch)) => {
                apply_batch(&mut result.rows, batch);
                if result.rows.iter().any(|row| row.lag == GroupLag::Unknown) {
                    result.failures.insert(invalid_response_failure(SOURCE, broker));
                }
            }
            Ok(None) => {
                let Some(mut fallback) = calls.reserve_fallback(result.rows.len()) else {
                    result.budget_exhausted = true;
                    result.failures.insert(AdminSourceFailure::new(
                        SOURCE,
                        AdminQueryFailureCode::RateLimited,
                        false,
                        broker,
                    ));
                    return;
                };
                for row in &mut result.rows {
                    if started.elapsed() >= request.timeout() {
                        result.failures.insert(timeout());
                        return;
                    }
                    fallback.start_group();
                    match client
                        .consumer_progress_at(endpoint.into(), row.consumer_group.as_str().into())
                        .await
                    {
                        Ok(ConsumerProgressRead::Absent) => row.lag = GroupLag::NoOffsets,
                        Ok(ConsumerProgressRead::Observed(stats)) => {
                            row.lag = lag(broker, &[stats]);
                            if row.lag == GroupLag::Unknown {
                                result.failures.insert(invalid_response_failure(SOURCE, broker));
                            }
                        }
                        Err(error) => {
                            result.failures.insert(failure(broker, &error));
                        }
                    }
                }
            }
        }
    };
    if tokio::time::timeout(request.timeout(), read).await.is_err() {
        result.failures.insert(timeout());
    }
    result
}

fn failure(broker: &str, error: &ClientError) -> AdminSourceFailure {
    if error.is(&rocketmq_error::CORE_SERIALIZATION_FAILED)
        || error.broker_response_code() == Some(ResponseCode::Success.to_i32())
    {
        return invalid_response_failure(SOURCE, broker);
    }
    if error.broker_response_code() == Some(ResponseCode::NoPermission.to_i32()) {
        return AdminSourceFailure::new(SOURCE, AdminQueryFailureCode::PermissionDenied, false, broker);
    }
    source_failure(SOURCE, broker, error.shared_error())
}

fn apply_batch(rows: &mut [GroupLagRow], batch: ConsumeStatsList) {
    let mut groups = BTreeMap::new();
    for (group, stats) in batch.consume_stats_list.into_iter().flatten() {
        // Multiple entries for one group are ambiguous. Never choose an
        // arbitrary winner or double count its offsets.
        groups
            .entry(group)
            .and_modify(|value| *value = None)
            .or_insert(Some(stats));
    }
    for row in rows {
        row.lag = match groups.remove(row.consumer_group.as_str()) {
            None => GroupLag::NoOffsets,
            Some(None) => GroupLag::Unknown,
            Some(Some(stats)) => lag(&row.broker_name, &stats),
        };
    }
}

fn lag(broker: &str, stats: &[ConsumeStats]) -> GroupLag {
    let mut queues = HashSet::new();
    let mut total = 0u64;
    for (queue, offset) in stats.iter().flat_map(|s| &s.offset_table) {
        let high = offset.get_broker_offset();
        let committed = offset.get_consumer_offset();
        if queue.broker_name().as_str() != broker
            || !safe_topic_name(queue.topic_str())
            || queue.queue_id() < 0
            || !queues.insert(queue)
            || committed < 0
            || high < committed
        {
            return GroupLag::Unknown;
        }
        let Some(sum) = total.checked_add((high - committed) as u64) else {
            return GroupLag::Unknown;
        };
        total = sum;
    }
    if queues.is_empty() {
        GroupLag::NoOffsets
    } else {
        GroupLag::Known(total)
    }
}

#[cfg(test)]
mod tests {
    use rocketmq_model::message::MessageQueue;
    use rocketmq_protocol::protocol::admin::offset_wrapper::OffsetWrapper;

    use super::*;

    fn topic(broker: &str, topic: &str, end: i64, commit: i64) -> ConsumeStats {
        let mut offset = OffsetWrapper::default();
        offset.set_broker_offset(end);
        offset.set_consumer_offset(commit);
        let mut stats = ConsumeStats::new();
        stats
            .offset_table
            .insert(MessageQueue::from_parts(topic, broker, 0), offset);
        stats
    }

    #[test]
    fn interrupted_fallback_returns_only_unstarted_calls_to_the_next_broker() {
        let mut remaining = 3;
        {
            let calls = Calls {
                remaining: &mut remaining,
                spare: AtomicUsize::new(3),
                attempted: AtomicUsize::new(0),
            };
            let mut first = calls.reserve_fallback(2).unwrap();
            first.start_group();
            assert!(calls.reserve_fallback(2).is_none());
            drop(first);
            let mut second = calls.reserve_fallback(2).unwrap();
            second.start_group();
            second.start_group();
        }
        assert_eq!(remaining, 0);
    }

    #[test]
    fn malformed_or_duplicate_queues_cannot_produce_a_plausible_total() {
        for rows in [
            vec![topic("other", "Orders", 4, 0)],
            vec![topic("a", "Orders", 3, 4)],
            vec![topic("a", "Orders", 4, -1)],
            vec![topic("a", "Orders", 4, 1), topic("a", "Orders", 4, 1)],
            vec![
                topic("a", "A", i64::MAX, 0),
                topic("a", "B", i64::MAX, 0),
                topic("a", "C", 2, 0),
            ],
        ] {
            assert_eq!(lag("a", &rows), GroupLag::Unknown);
        }
    }
}
