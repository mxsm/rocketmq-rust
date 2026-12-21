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

//! Prove the queues that would stop being readable have drained. A missing
//! subscriber sample or offset must never look like a fully consumed queue.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Range;

use rocketmq_admin_core::core::consumer_observation::{
    ConsumerProgressState, MAX_CONSUMER_PROGRESS_ROWS, QueryConsumerProgressRequest, QueryConsumerProgressResult,
};
use rocketmq_admin_core::core::query::AdminQueryResult;
use rocketmq_admin_core::core::topic_observation::{
    MAX_TOPIC_STATS_ROWS, QueryTopicStatsRequest, QueryTopicStatsResult, QueryTopicSubscribersRequest,
};
use rocketmq_protocol::protocol::subscription::subscription_group_config::validate_subscription_group_name;

use crate::next::reads::{Error, HealthInventory, Reads, Scope, Source};

type Ranges = BTreeMap<String, Range<u32>>;
type Pins = BTreeMap<String, String>;
type Queues = BTreeMap<String, BTreeMap<u32, Queue>>;

struct Queue {
    first: i64,
    end: i64,
    slowest: Option<i64>,
}

/// Return distinct unread messages per primary, or unknown if evidence was
/// incomplete. Only Some(0) permits reducing a read queue count.
pub(super) async fn inspect(
    reads: &mut dyn Reads,
    scope: &mut Scope,
    topic: &str,
    ranges: &Ranges,
) -> Result<BTreeMap<String, Option<u64>>, Error> {
    let mut result = ranges
        .keys()
        .map(|name| (name.clone(), None))
        .collect::<BTreeMap<_, _>>();
    if ranges.is_empty() {
        return Ok(result);
    }
    if !matches!(scope.health, HealthInventory::Registered)
        || scope.source != Source::Live
        || ranges
            .iter()
            .any(|(name, range)| range.is_empty() || !scope.masters.contains_key(name))
    {
        return Err(Error::InventoryChanged);
    }
    let mut pins = scope.masters.clone();
    pins.retain(|name, _| ranges.contains_key(name));
    let request = QueryTopicStatsRequest::try_new(&scope.cluster, topic, MAX_TOPIC_STATS_ROWS)
        .map_err(|_| Error::Usage("Invalid Topic selector."))?;
    scope.charge(pins.len())?;
    let Ok(stats) = reads.query_topic_stats_pinned(&request, &pins).await else {
        return Ok(result);
    };
    scope.truncated |= stats.data.truncated;
    let Some(mut queues) = windows(topic, ranges, stats) else {
        return Ok(result);
    };
    for (name, rows) in &queues {
        if rows.values().all(|q| q.first == q.end) {
            result.insert(name.clone(), Some(0));
            pins.remove(name);
        }
    }
    if pins.is_empty() {
        return Ok(result);
    }

    let Some(groups) = subscribers(reads, scope, topic, &pins).await? else {
        return Ok(result);
    };
    scope.ensure(groups.len().saturating_mul(pins.len()))?;
    for group in groups {
        let Ok(request) = QueryConsumerProgressRequest::try_new(&scope.cluster, &group, MAX_CONSUMER_PROGRESS_ROWS)
        else {
            return Ok(result);
        };
        scope.charge(pins.len())?;
        let Ok(progress) = reads.query_pinned_consumer_progress(&request, &pins).await else {
            return Ok(result);
        };
        scope.truncated |= progress.data.truncated;
        if !observe(&mut queues, topic, &group, progress) {
            return Ok(result);
        }
    }

    for (name, rows) in queues {
        result.insert(name, unread(&rows));
    }
    Ok(result)
}

// With no known subscriber, every retained message is at risk.
// A message pending for several groups counts only once.
fn unread(rows: &BTreeMap<u32, Queue>) -> Option<u64> {
    rows.values().try_fold(0_u64, |n, q| {
        let start = q.slowest.unwrap_or(q.first).max(q.first);
        n.checked_add((q.end - start) as u64)
    })
}

fn complete<T>(answer: &AdminQueryResult<T>) -> bool {
    !answer.partial && answer.source_failures.is_empty()
}

fn windows(topic: &str, ranges: &Ranges, stats: AdminQueryResult<QueryTopicStatsResult>) -> Option<Queues> {
    if !complete(&stats)
        || stats.data.truncated
        || stats.data.topic != topic
        || stats.data.queue_count != stats.data.queues.len()
    {
        return None;
    }
    let mut queues = Queues::new();
    for row in stats.data.queues {
        let id = u32::try_from(row.queue_id).ok()?;
        if !ranges.get(&row.broker_name)?.contains(&id) {
            continue;
        }
        let queue = Queue {
            first: row.min_offset,
            end: row.max_offset,
            slowest: None,
        };
        if queue.first < 0
            || queue.end < queue.first
            || (queue.end - queue.first) as u64 != row.message_count
            || queues.entry(row.broker_name).or_default().insert(id, queue).is_some()
        {
            return None;
        }
    }
    // A missing Topic can be reported as a successful empty table.
    for (name, range) in ranges {
        if queues.get(name)?.len() != range.len() {
            return None;
        }
    }
    Some(queues)
}

// Each Broker reports active subscriptions and groups with stored offsets.
// Include configured subscriptions even for a group that has never connected.
// Only use bulk configuration reads, as individual lookups can create groups.
async fn subscribers(
    reads: &mut dyn Reads,
    scope: &mut Scope,
    topic: &str,
    pins: &Pins,
) -> Result<Option<BTreeSet<String>>, Error> {
    let request = QueryTopicSubscribersRequest::try_new(&scope.cluster, topic)
        .map_err(|_| Error::Usage("Invalid Topic selector."))?;
    scope.charge(scope.masters.len())?;
    let Ok(subscribers) = reads.query_topic_subscribers_pinned(&request, &scope.masters).await else {
        return Ok(None);
    };
    scope.truncated |= subscribers.data.truncated;
    if !complete(&subscribers) || subscribers.data.truncated || subscribers.data.topic != topic {
        return Ok(None);
    }
    scope.charge(scope.masters.len())?;
    let Ok(tables) = reads.get_all_subscription_group(&scope.masters).await else {
        return Ok(None);
    };
    if !complete(&tables) || tables.data.keys().ne(scope.masters.keys()) {
        return Ok(None);
    }
    let mut groups = subscribers.data.consumer_groups.into_iter().collect::<BTreeSet<_>>();
    for (name, config) in tables.data.values().flatten() {
        if config.topics.as_ref().is_some_and(|topics| topics.contains(topic)) {
            groups.insert(name.clone());
        }
    }
    if groups.iter().any(|group| {
        validate_subscription_group_name(group).is_err()
            || pins
                .keys()
                .any(|broker| tables.data.get(broker).is_none_or(|t| !t.contains_key(group)))
    }) {
        return Ok(None);
    }
    Ok(Some(groups))
}

fn observe(
    queues: &mut Queues,
    topic: &str,
    group: &str,
    progress: AdminQueryResult<QueryConsumerProgressResult>,
) -> bool {
    if !complete(&progress)
        || progress.data.truncated
        || progress.data.consumer_group != group
        || progress.data.state != ConsumerProgressState::Observed
        || progress.data.queue_count != progress.data.queues.len()
    {
        return false;
    }
    let mut seen = BTreeSet::new();
    for row in progress.data.queues.iter().filter(|row| row.topic == topic) {
        let (Some(rows), Ok(id)) = (queues.get_mut(&row.broker_name), u32::try_from(row.queue_id)) else {
            return false;
        };
        let Some(queue) = rows.get_mut(&id) else { continue };
        if !seen.insert((&row.broker_name, id))
            || row.broker_offset != queue.end
            || row.consumer_offset < 0
            || row.consumer_offset > queue.end
            || (queue.end - row.consumer_offset) as u64 != row.lag
        {
            return false;
        }
        // An in-flight pull can reach the end before the consumer commits.
        queue.slowest = Some(
            queue
                .slowest
                .map_or(row.consumer_offset, |n| n.min(row.consumer_offset)),
        );
    }
    queues.iter().all(|(name, rows)| {
        rows.iter()
            .all(|(&id, q)| q.first == q.end || seen.contains(&(name, id)))
    })
}

#[cfg(test)]
mod tests {
    use rocketmq_admin_core::core::consumer_observation::ConsumerProgressQueueRow;
    use rocketmq_admin_core::core::topic_observation::TopicStatsQueueRow;

    use super::*;

    type Stats = AdminQueryResult<QueryTopicStatsResult>;
    type Progress = AdminQueryResult<QueryConsumerProgressResult>;

    fn ranges() -> Ranges {
        Ranges::from([("a".into(), 1..3), ("b".into(), 2..3)])
    }

    fn stats() -> Stats {
        let row = |broker: &str, queue_id, min_offset, max_offset| TopicStatsQueueRow {
            broker_name: broker.into(),
            queue_id,
            min_offset,
            max_offset,
            message_count: (max_offset - min_offset) as u64,
            last_update_timestamp: 1,
        };
        AdminQueryResult::complete(QueryTopicStatsResult {
            topic: "Orders".into(),
            total_message_count: 119,
            queue_count: 4,
            queues: vec![
                row("a", 0, 0, 100),
                row("a", 1, 4, 4),
                row("a", 2, 1, 10),
                row("b", 2, 0, 10),
            ],
            truncated: false,
        })
    }

    fn progress(group: &str, a: i64, b: i64) -> Progress {
        let row = |broker: &str, offset: i64| ConsumerProgressQueueRow {
            topic: "Orders".into(),
            broker_name: broker.into(),
            queue_id: 2,
            broker_offset: 10,
            consumer_offset: offset,
            pull_offset: 10,
            lag: (10 - offset) as u64,
            inflight: (10 - offset) as u64,
            last_timestamp: 1,
        };
        AdminQueryResult::complete(QueryConsumerProgressResult {
            consumer_group: group.into(),
            state: ConsumerProgressState::Observed,
            topic_count: 1,
            queue_count: 2,
            total_lag: (20 - a - b) as u64,
            max_queue_lag: (10 - a.min(b)) as u64,
            total_inflight: (20 - a - b) as u64,
            consume_tps: 0.0,
            queues: vec![row("a", a), row("b", b)],
            truncated: false,
        })
    }

    #[test]
    fn count_retained_messages_once_per_queue_using_the_slowest_commit() {
        let mut queues = windows("Orders", &ranges(), stats()).unwrap();
        // No subscriber can prove that retained records are safe to hide.
        assert_eq!(unread(&queues["a"]), Some(9));
        assert_eq!(unread(&queues["b"]), Some(10));
        assert!(observe(&mut queues, "Orders", "fast", progress("fast", 10, 10)));
        assert_eq!(unread(&queues["a"]), Some(0));
        assert_eq!(unread(&queues["b"]), Some(0));
        assert!(observe(&mut queues, "Orders", "offline", progress("offline", 5, 8)));
        assert!(observe(&mut queues, "Orders", "slow", progress("slow", 7, 3)));
        assert_eq!(unread(&queues["a"]), Some(5));
        assert_eq!(unread(&queues["b"]), Some(7));
        assert!(observe(&mut queues, "Orders", "new", progress("new", 0, 10)));
        assert_eq!(unread(&queues["a"]), Some(9));
    }

    #[test]
    fn partial_missing_or_misattributed_queue_bounds_are_never_empty() {
        let cases: [fn(&mut Stats); 8] = [
            |s| s.partial = true,
            |s| s.data.truncated = true,
            |s| s.data.topic = "Other".into(),
            |s| s.data.queues[1].min_offset = -1,
            |s| s.data.queues[2].message_count = 0,
            |s| s.data.queues[3].broker_name = "a".into(),
            |s| s.data.queues[3].queue_id = 1,
            |s| {
                s.data.queues.pop();
                s.data.queue_count -= 1;
            },
        ];
        for change in cases {
            let mut sample = stats();
            change(&mut sample);
            assert!(windows("Orders", &ranges(), sample).is_none());
        }
    }

    #[test]
    fn every_group_must_prove_every_nonempty_queue_at_the_same_high_watermark() {
        let cases: [fn(&mut Progress); 10] = [
            |p| p.partial = true,
            |p| p.data.truncated = true,
            |p| p.data.consumer_group = "other".into(),
            |p| p.data.state = ConsumerProgressState::NoConsumption,
            |p| p.data.queues[1].topic = "Other".into(),
            |p| p.data.queues[1].broker_name = "a".into(),
            |p| p.data.queues[1].consumer_offset = 11,
            |p| p.data.queues[1].broker_offset = 11,
            |p| p.data.queues[1].queue_id = 0,
            |p| {
                p.data.queues.pop();
                p.data.queue_count -= 1;
            },
        ];
        for change in cases {
            let mut queues = windows("Orders", &ranges(), stats()).unwrap();
            assert!(observe(&mut queues, "Orders", "first", progress("first", 10, 10)));
            let mut sample = progress("next", 10, 10);
            change(&mut sample);
            assert!(!observe(&mut queues, "Orders", "next", sample));
        }
    }
}
