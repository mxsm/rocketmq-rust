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

//! Resolve Topic and Queue details from the selected masters. A Topic's
//! hosts are determined by their own complete configuration tables.

use std::collections::{BTreeMap, BTreeSet};

use rocketmq_admin_core::core::queue::QueueRef;
use rocketmq_admin_core::core::topic::GetTopicRouteRequest;
use rocketmq_admin_core::core::topic_observation::{MAX_TOPIC_STATS_ROWS, QueryTopicStatsRequest, TopicStatsQueueRow};

use crate::next::reads::{Error, Reads, Scope};
use crate::next::render::{Cell, Record, Report};

fn stats_request(scope: &Scope, topic: &str) -> Result<QueryTopicStatsRequest, Error> {
    QueryTopicStatsRequest::try_new(&scope.cluster, topic, MAX_TOPIC_STATS_ROWS)
        .map_err(|_| Error::Usage("Invalid topic selector."))
}

pub(super) async fn get(
    reads: &mut dyn Reads,
    scope: &mut Scope,
    topic: &str,
    fields: Option<&BTreeSet<String>>,
) -> Result<Report, Error> {
    let (mut report, rows) = observe(reads, scope, topic, fields).await?;
    report.merge(rows);
    report.next(vec!["refs".into(), format!("topic/{topic}")]);
    Ok(report)
}

pub(super) async fn observe(
    reads: &mut dyn Reads,
    scope: &mut Scope,
    topic: &str,
    fields: Option<&BTreeSet<String>>,
) -> Result<(Report, Vec<Record>), Error> {
    let with_messages = fields.is_none_or(|fields| fields.contains("messages"));
    let request = stats_request(scope, topic)?;
    scope.charge(scope.masters.len())?;
    let configs = reads
        .get_all_topic_config(&scope.masters)
        .await
        .map_err(|_| Error::Unavailable("Topic configuration unavailable."))?;
    let mut report = Report::default();
    let mut rows = Vec::new();
    let mut targets = BTreeMap::new();
    for (name, endpoint) in &scope.masters {
        let mut row = Record::new(format!("topic/{topic}")).broker(name);
        let Some(table) = configs.data.get(name) else {
            report.unknown(format!("Topic configuration unavailable on {name}"));
            row.set("configured", None::<bool>);
            rows.push(row);
            continue;
        };
        if table.contains_key(topic) {
            targets.insert(name.clone(), endpoint.clone());
        }
    }
    if targets.is_empty() && rows.is_empty() {
        return Err(Error::Missing("Topic not found."));
    }
    if !targets.is_empty() {
        let stats = if with_messages {
            scope.charge(targets.len())?;
            reads.query_topic_stats_pinned(&request, &targets).await.ok()
        } else {
            None
        };
        scope.truncated |= stats.as_ref().is_some_and(|s| s.data.truncated);
        let samples = stats.as_ref().filter(|s| !s.data.truncated && s.data.topic == topic);
        for name in targets.keys() {
            let Some(config) = configs.data.get(name).and_then(|table| table.get(topic)) else {
                continue;
            };
            let messages = samples.and_then(|s| message_count(&s.data.queues, name));
            let mut row = Record::new(format!("topic/{topic}")).broker(name);
            row.set("configured", true);
            row.set("read_queues", config.read_queue_nums);
            row.set("write_queues", config.write_queue_nums);
            row.set("perm", config.perm);
            row.set(
                "type",
                (!config.message_type.is_empty()).then_some(config.message_type.as_str()),
            );
            row.set("order", config.order);
            if with_messages {
                row.set("messages", messages);
            }
            rows.push(row);
        }
    }
    if let Some(fields) = fields {
        for row in &mut rows {
            row.retain_fields(|field| fields.contains(field));
        }
    }
    Ok((report, rows))
}

// Distinguish an empty or missing sample from an observed zero-length queue.
fn message_count(queues: &[TopicStatsQueueRow], broker: &str) -> Option<u64> {
    let mut counts = queues
        .iter()
        .filter(|q| q.broker_name == broker)
        .map(|q| q.message_count);
    let first = counts.next()?;
    counts.try_fold(first, u64::checked_add)
}

pub(super) async fn queue(reads: &mut dyn Reads, scope: &mut Scope, queue: &QueueRef) -> Result<Report, Error> {
    let name = &queue.broker_name;
    let endpoint = scope.masters.get(name).ok_or(Error::Missing("Broker not found."))?;
    let master = BTreeMap::from([(name.clone(), endpoint.clone())]);
    let request = stats_request(scope, &queue.topic)?;
    scope.charge(1)?;
    let stats = reads.query_topic_stats_pinned(&request, &master).await.ok();
    scope.truncated |= stats.as_ref().is_some_and(|s| s.data.truncated);
    let sample = stats.as_ref().filter(|s| s.data.topic == queue.topic).and_then(|s| {
        s.data
            .queues
            .iter()
            .find(|q| q.broker_name == *name && q.queue_id == queue.queue_id)
    });
    // A new queue may already be routed but have no offset sample. Confirm
    // absence only after both a complete observation and a matching route read.
    if sample.is_none()
        && stats
            .as_ref()
            .is_some_and(|s| !s.partial && !s.data.truncated && s.data.topic == queue.topic)
    {
        confirm_route(reads, scope, queue).await?;
    }
    let mut row = Record::new(format!("queue/{}@{name}:{}", queue.topic, queue.queue_id));
    row.set("min_offset", sample.map(|q| q.min_offset));
    row.set("max_offset", sample.map(|q| q.max_offset));
    row.set("messages", sample.map(|q| q.message_count));
    row.set(
        "updated_at",
        match sample {
            Some(q) if q.max_offset == 0 => Cell::Null,
            Some(q) if q.last_update_timestamp > 0 => Cell::from(q.last_update_timestamp),
            _ => Cell::Unknown,
        },
    );
    let mut report = Report::default();
    report.push(row);
    report.next(vec!["get".into(), format!("topic/{}", queue.topic)]);
    Ok(report)
}

async fn confirm_route(reads: &mut dyn Reads, scope: &mut Scope, queue: &QueueRef) -> Result<(), Error> {
    let request = GetTopicRouteRequest::try_new(&queue.topic).map_err(|_| Error::Usage("Invalid queue topic."))?;
    scope.charge(1)?;
    let route = reads
        .get_topic_route(&request)
        .await
        .map_err(|_| Error::Unavailable("Topic route unavailable."))?
        .ok_or(Error::Missing("Queue not found."))?;
    let registered = route
        .brokers
        .iter()
        .any(|b| b.cluster == scope.cluster && b.broker_name == queue.broker_name);
    let routed = route.queues.iter().any(|q| {
        q.broker_name == queue.broker_name && (queue.queue_id as u32) < q.read_queue_nums.max(q.write_queue_nums)
    });
    if !registered || !routed {
        return Err(Error::Missing("Queue not found."));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn message_totals_do_not_overflow_or_turn_absent_brokers_into_zeroes() {
        let queue = |id, count| TopicStatsQueueRow {
            broker_name: "a".into(),
            queue_id: id,
            min_offset: 0,
            max_offset: 0,
            message_count: count,
            last_update_timestamp: 0,
        };
        assert_eq!(message_count(&[queue(0, 0)], "b"), None);
        assert_eq!(message_count(&[queue(0, 0)], "a"), Some(0));
        assert_eq!(message_count(&[queue(0, 10), queue(1, 5)], "a"), Some(15));
        assert_eq!(message_count(&[queue(0, u64::MAX), queue(1, 1)], "a"), None);
    }
}
