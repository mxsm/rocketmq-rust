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

//! Progress samples for a single known group on the selected master set.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use rocketmq_admin_core::core::consumer_observation::{
    ConsumerProgressQueueRow, MAX_CONSUMER_PROGRESS_ROWS, QueryConsumerProgressRequest, QueryConsumerProgressResult,
};
use rocketmq_admin_core::core::query::AdminQueryResult;
use rocketmq_admin_core::core::queue::QueueRef;

use super::{clients, groups};
use crate::next::columns::Read;
use crate::next::filter::Plan;
use crate::next::reads::{self, Error, Reads, Scope};
use crate::next::render::{Cell, Record, Report};

type Sample = AdminQueryResult<QueryConsumerProgressResult>;

/// The caller has checked the group inventory. Progress itself only requests
/// statistics, never a single group's configuration.
pub(super) async fn progress(reads: &mut dyn Reads, scope: &mut Scope, group: &str) -> Result<Sample, Error> {
    scope.charge(scope.masters.len())?;
    let sample = read_progress(reads, &scope.cluster, &scope.masters, group).await?;
    scope.truncated |= sample.data.truncated;
    Ok(sample)
}

async fn read_progress(
    reads: &mut dyn Reads,
    cluster: &str,
    masters: &BTreeMap<String, String>,
    group: &str,
) -> Result<Sample, Error> {
    let request = QueryConsumerProgressRequest::try_new(cluster, group, MAX_CONSUMER_PROGRESS_ROWS)
        .map_err(|_| Error::Usage("Invalid group or cluster for queue progress."))?;
    reads
        .query_pinned_consumer_progress(&request, masters)
        .await
        .map_err(|_| Error::Unavailable("Queue progress unavailable."))
}

pub(in crate::next) async fn list(
    reads: &mut dyn Reads,
    scope: &mut Scope,
    plan: &Plan,
    group: &str,
) -> Result<Report, Error> {
    scope.ensure(1 + scope.masters.len())?;
    reads::require_group(reads, scope, group).await?;
    let first = progress(reads, scope, group).await?;
    let mut report = Report::default();
    note_missing(&first, &mut report);
    let mut rows = BTreeMap::new();
    for queue in first.data.queues {
        let key = identity(&queue);
        let mut row = Record::new(format!("queue/{}@{}:{}", key.topic, key.broker_name, key.queue_id));
        row.set("lag", queue.lag);
        row.set("offset", queue.consumer_offset);
        if plan.references("idle") {
            row.set("idle", idle_seconds(scope.now_millis, queue.last_timestamp));
        }
        rows.insert(key, (row, queue));
    }
    if plan.needs(Read::QueueGrowth) {
        add_growth(reads, scope, group, plan, &mut rows, &mut report).await?;
    }
    let mut pending = BTreeSet::new();
    if plan.needs(Read::ClientRuntime) {
        for (key, (row, _)) in &rows {
            if plan.pending(row)? {
                pending.insert(key.clone());
            }
        }
    }
    if !pending.is_empty() {
        let connections = clients::connections(reads, scope, group).await?;
        let mut owners = BTreeMap::new();
        let complete = groups::visit_owners(reads, scope, group, &connections, |client, queues| {
            for held in queues {
                let key = QueueRef {
                    topic: held.topic,
                    broker_name: held.broker_name,
                    queue_id: held.queue_id,
                };
                if pending.contains(&key) {
                    record_owner(&mut owners, key, client);
                }
            }
        })
        .await?;
        for (key, (row, _)) in &mut rows {
            if pending.contains(key) {
                let owner = match (complete, owners.remove(key)) {
                    (false, _) | (true, Some(None)) => Cell::Unknown,
                    (true, None) => Cell::Null,
                    (true, Some(Some(id))) => Cell::from(id),
                };
                row.set("owner", owner);
            }
        }
    }
    for (row, _) in rows.into_values() {
        report.push(row);
    }
    Ok(report)
}

// Two modes on one client still identify one owner. Two distinct clients
// claiming one queue during a rebalance cannot establish a unique owner.
fn record_owner(owners: &mut BTreeMap<QueueRef, Option<String>>, key: QueueRef, client: &str) {
    owners
        .entry(key)
        .and_modify(|owner| {
            if owner.as_deref() != Some(client) {
                *owner = None;
            }
        })
        .or_insert_with(|| Some(client.to_owned()));
}

fn note_missing(sample: &Sample, report: &mut Report) {
    for failure in &sample.source_failures {
        report.unknown(format!("Queue progress unavailable on {}", failure.logical_target()));
    }
    if sample.data.truncated {
        report.unknown("Queue rows exceeded the observation limit");
    } else if sample.partial && sample.source_failures.is_empty() {
        report.unknown("Incomplete queue progress");
    }
}

fn identity(queue: &ConsumerProgressQueueRow) -> QueueRef {
    QueueRef {
        topic: queue.topic.clone(),
        broker_name: queue.broker_name.clone(),
        queue_id: queue.queue_id,
    }
}

fn idle_seconds(now: i64, last_timestamp: i64) -> Option<i64> {
    (last_timestamp > 0 && now >= last_timestamp).then(|| (now - last_timestamp) / 1_000)
}

fn growth(before: &ConsumerProgressQueueRow, after: &ConsumerProgressQueueRow) -> Option<i64> {
    // A reset or truncation breaks comparability across samples.
    if after.broker_offset < before.broker_offset || after.consumer_offset < before.consumer_offset {
        return None;
    }
    i64::try_from(i128::from(after.lag) - i128::from(before.lag)).ok()
}

async fn add_growth(
    reads: &mut dyn Reads,
    scope: &mut Scope,
    group: &str,
    plan: &Plan,
    rows: &mut BTreeMap<QueueRef, (Record, ConsumerProgressQueueRow)>,
    report: &mut Report,
) -> Result<(), Error> {
    let mut selected = BTreeMap::new();
    for (key, (row, _)) in rows.iter() {
        if plan.pending(row)? {
            let endpoint = scope
                .masters
                .get(&key.broker_name)
                .ok_or(Error::Unavailable("Unknown progress source."))?;
            selected.insert(key.broker_name.clone(), endpoint.clone());
        }
    }
    if selected.is_empty() {
        return Ok(());
    }
    scope.charge(selected.len())?;
    if scope.source == reads::Source::Live {
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    let second = match read_progress(reads, &scope.cluster, &selected, group).await {
        Ok(sample) => {
            scope.truncated |= sample.data.truncated;
            note_missing(&sample, report);
            sample.data.queues.into_iter().map(|q| (identity(&q), q)).collect()
        }
        Err(Error::Unavailable(_)) => {
            report.unknown("Second queue sample unavailable");
            BTreeMap::new()
        }
        Err(error) => return Err(error),
    };
    for (key, (row, before)) in rows {
        if plan.pending(row)? {
            row.set("growth", second.get(key).and_then(|after| growth(before, after)));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn queue_growth_is_signed_and_rejects_resets_or_truncation() {
        let mut queue = ConsumerProgressQueueRow {
            topic: "orders".into(),
            broker_name: "broker-a".into(),
            queue_id: 0,
            broker_offset: 20,
            consumer_offset: 10,
            pull_offset: 10,
            lag: 10,
            inflight: 0,
            last_timestamp: 1,
        };
        let first = queue.clone();
        queue.consumer_offset = 16;
        queue.lag = 4;
        assert_eq!(growth(&first, &queue), Some(-6));
        assert_eq!(growth(&queue, &first), None);
        queue.broker_offset = 19;
        assert_eq!(growth(&first, &queue), None);
    }

    #[test]
    fn idle_never_invents_an_elapsed_time_for_a_missing_or_future_timestamp() {
        assert_eq!(idle_seconds(10_000, 0), None);
        assert_eq!(idle_seconds(10_000, 10_001), None);
        assert_eq!(idle_seconds(10_000, 7_000), Some(3));
    }

    #[test]
    fn a_conflicting_assignment_is_distinct_from_a_queue_with_no_owner() {
        let key = QueueRef {
            topic: "orders".into(),
            broker_name: "broker-a".into(),
            queue_id: 1,
        };
        let mut owners = BTreeMap::new();
        for _ in 0..2 {
            record_owner(&mut owners, key.clone(), "client-a");
        }
        assert_eq!(owners[&key].as_deref(), Some("client-a"));
        record_owner(&mut owners, key.clone(), "client-b");
        record_owner(&mut owners, key.clone(), "client-a");
        assert_eq!(owners.get(&key), Some(&None));
    }
}
