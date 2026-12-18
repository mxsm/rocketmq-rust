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

//! Topic inventory is cheap. Share a configuration snapshot across Topics,
//! then query only the Topics whose condition still needs more evidence.

use std::collections::BTreeMap;
use std::time::Duration;

use rocketmq_admin_core::core::topic::{TopicConfigSummary, TopicConfigTables, TopicInventoryRequest};
use rocketmq_admin_core::core::topic_observation::{
    MAX_TOPIC_STATS_ROWS, QueryTopicStatsRequest, QueryTopicSubscribersRequest, TopicStatsQueueRow,
};
use rocketmq_model::common::topic::TopicValidator;
use tokio::time::Instant;

use crate::next::columns::Read;
use crate::next::filter::Plan;
use crate::next::reads::{Error, Reads, Scope, Source};
use crate::next::render::{Record, Report};

pub(super) async fn inventory(reads: &mut dyn Reads, scope: &mut Scope) -> Result<Vec<String>, Error> {
    let request = TopicInventoryRequest::new(Some(scope.cluster.clone()));
    scope.charge(1)?;
    let inventory = reads
        .get_topic_inventory(&request)
        .await
        .map_err(|_| Error::Unavailable("Topic inventory unavailable."))?;
    Ok(inventory.topics)
}

pub(in crate::next) async fn list(reads: &mut dyn Reads, scope: &mut Scope, plan: &Plan) -> Result<Report, Error> {
    let topics = inventory(reads, scope).await?;
    let mut report = Report::default();
    if topics.is_empty() {
        return Ok(report);
    }
    plan.check_inventory(scope.masters.len(), topics.len())?;
    let configs = if plan.needs(Read::TopicConfig) {
        scope.charge(scope.masters.len())?;
        match reads.get_all_topic_config(&scope.masters).await {
            Ok(result) => {
                for failure in &result.source_failures {
                    report.unknown(format!(
                        "Topic configuration unavailable on {}",
                        failure.logical_target()
                    ));
                }
                result.data
            }
            Err(_) => {
                report.unknown("Topic configuration unavailable");
                TopicConfigTables::new()
            }
        }
    } else {
        TopicConfigTables::new()
    };

    let mut resample = Vec::new();
    for topic in topics {
        if !TopicValidator::validate_topic(&topic).valid() {
            report.unknown("Unaddressable Topic in inventory");
            continue;
        }
        let mut rows = topic_rows(&topic, &scope.masters, &configs, plan);
        if plan.needs(Read::TopicSubscribers) && plan.any_pending(&rows)? {
            let groups = subscribers(reads, scope, &topic).await?;
            for row in &mut rows {
                row.set("groups", groups);
            }
        }
        if plan.needs(Read::TopicStats) && plan.any_pending(&rows)? {
            let first = sample(reads, scope, &topic).await?;
            if plan.references("idle_days") {
                let idle = first
                    .as_ref()
                    .and_then(|stats| idle_days(&stats.queues, scope.now_millis));
                for row in &mut rows {
                    row.set("idle_days", idle);
                }
            }
            if plan.needs(Read::TopicRate) && plan.any_pending(&rows)? {
                if let Some(first) = first {
                    resample.push((topic, rows, first));
                    continue;
                }
                for row in &mut rows {
                    row.set("rate", None::<f64>);
                }
            }
        }
        report.merge(rows);
    }

    // One shared interval. Each Topic's rate uses its own measured duration.
    if !resample.is_empty() {
        // v1 never captures a timed pair of Topic statistics. A single
        // get/why result would otherwise be reused as a fabricated zero rate.
        if scope.source == Source::Recording {
            return Err(Error::NotRecorded(vec!["query_topic_stats_pinned"]));
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
        for (topic, mut rows, first) in resample {
            let rate = sample(reads, scope, &topic)
                .await?
                .and_then(|second| first.rate(&second));
            for row in &mut rows {
                row.set("rate", rate);
            }
            report.merge(rows);
        }
    }
    Ok(report)
}

fn topic_rows(
    topic: &str,
    masters: &BTreeMap<String, String>,
    configs: &TopicConfigTables,
    plan: &Plan,
) -> Vec<Record> {
    let address = format!("topic/{topic}");
    if !plan.needs(Read::TopicConfig) {
        return vec![Record::new(address)];
    }
    let mut rows = Vec::new();
    for master in masters.keys() {
        // A complete table with no such Topic means that this Broker does
        // not host it. A missing table leaves its configuration unknown.
        let config = match configs.get(master) {
            Some(table) if !table.contains_key(topic) => continue,
            Some(table) => table.get(topic),
            None => None,
        };
        let row = Record::new(address.clone()).broker(master.clone());
        rows.push(configured(row, config, plan));
    }
    if rows.is_empty() {
        // The Topic was listed, but its configuration has disappeared.
        rows.push(configured(Record::new(address), None, plan));
    }
    rows
}

fn configured(mut row: Record, config: Option<&TopicConfigSummary>, plan: &Plan) -> Record {
    if plan.references("queues") {
        row.set("queues", config.map(|c| c.write_queue_nums));
    }
    if plan.references("perm") {
        row.set("perm", config.map(|c| c.perm));
    }
    if plan.references("type") {
        row.set(
            "type",
            config.map(|c| c.message_type.as_str()).filter(|ty| !ty.is_empty()),
        );
    }
    row
}

async fn subscribers(reads: &mut dyn Reads, scope: &mut Scope, topic: &str) -> Result<Option<u64>, Error> {
    let request = QueryTopicSubscribersRequest::try_new(&scope.cluster, topic)
        .map_err(|_| Error::Usage("Invalid Topic selector."))?;
    scope.charge(scope.masters.len())?;
    Ok(reads
        .query_topic_subscribers_pinned(&request, &scope.masters)
        .await
        .ok()
        .inspect(|result| scope.truncated |= result.data.truncated)
        .filter(|result| !result.partial && !result.data.truncated)
        .map(|result| result.data.consumer_groups.len() as u64))
}

struct Sample {
    at: Instant,
    queues: Vec<TopicStatsQueueRow>,
}

async fn sample(reads: &mut dyn Reads, scope: &mut Scope, topic: &str) -> Result<Option<Sample>, Error> {
    let request = QueryTopicStatsRequest::try_new(&scope.cluster, topic, MAX_TOPIC_STATS_ROWS)
        .map_err(|_| Error::Usage("Invalid Topic selector."))?;
    scope.charge(scope.masters.len())?;
    Ok(reads
        .query_topic_stats_pinned(&request, &scope.masters)
        .await
        .ok()
        .inspect(|result| scope.truncated |= result.data.truncated)
        .filter(|result| !result.partial && !result.data.truncated && !result.data.queues.is_empty())
        .map(|result| Sample {
            at: Instant::now(),
            queues: result.data.queues,
        }))
}

fn idle_days(queues: &[TopicStatsQueueRow], now_millis: i64) -> Option<i64> {
    if queues
        .iter()
        .any(|row| row.max_offset > 0 && row.last_update_timestamp <= 0)
    {
        return None;
    }
    let latest = queues.iter().map(|row| row.last_update_timestamp).max()?;
    (latest > 0 && latest <= now_millis).then(|| (now_millis - latest) / 86_400_000)
}

impl Sample {
    fn rate(&self, next: &Self) -> Option<f64> {
        let seconds = next.at.checked_duration_since(self.at)?.as_secs_f64();
        if seconds <= 0.0 || self.queues.len() != next.queues.len() || self.queues.is_empty() {
            return None;
        }
        // Offsets count arrivals even when retention deletes old messages.
        // A reset or a change of queue identity invalidates the measurement.
        let mut delta = 0_u64;
        for (before, after) in self.queues.iter().zip(&next.queues) {
            if before.broker_name != after.broker_name || before.queue_id != after.queue_id {
                return None;
            }
            delta = delta.checked_add(u64::try_from(after.max_offset.checked_sub(before.max_offset)?).ok()?)?;
        }
        Some(delta as f64 / seconds)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::next::columns::Kind;
    use crate::next::render::Cell;

    #[test]
    fn a_disappearing_topic_retains_unknown_requested_columns() {
        let masters = BTreeMap::from([("a".to_owned(), "127.0.0.1:10911".to_owned())]);
        let configs = TopicConfigTables::from([("a".to_owned(), BTreeMap::new())]);
        let plan = Plan::compile(Kind::Topics, Some("queues = 1 AND perm = 0"), 10).unwrap();
        let rows = topic_rows("orders", &masters, &configs, &plan);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].fields.get("queues"), Some(&Cell::Unknown));
        assert_eq!(rows[0].fields.get("perm"), Some(&Cell::Unknown));
        assert!(!rows[0].fields.contains_key("type"));
        assert!(plan.pending(&rows[0]).unwrap());
    }

    fn queue(max_offset: i64, last_update_timestamp: i64) -> TopicStatsQueueRow {
        TopicStatsQueueRow {
            broker_name: "broker-a".into(),
            queue_id: 0,
            min_offset: 0,
            max_offset,
            message_count: max_offset as u64,
            last_update_timestamp,
        }
    }

    #[test]
    fn idle_time_needs_a_valid_last_update() {
        assert_eq!(idle_days(&[queue(1, 1), queue(2, 86_400_001)], 172_800_001), Some(1));
        assert_eq!(idle_days(&[queue(1, 0)], 86_400_001), None);
        assert_eq!(idle_days(&[queue(1, 101)], 100), None);
        assert_eq!(idle_days(&[], 100), None);
    }

    #[test]
    fn rate_is_unknown_when_offsets_reset_or_queue_identity_changes() {
        let first = Sample {
            at: Instant::now(),
            queues: vec![queue(3, 100)],
        };
        let mut next = Sample {
            at: first.at + Duration::from_secs(2),
            queues: vec![queue(8, 200)],
        };
        assert_eq!(first.rate(&next), Some(2.5));
        next.queues[0].queue_id = 1;
        assert_eq!(first.rate(&next), None);
        next.queues[0] = queue(2, 300);
        assert_eq!(first.rate(&next), None);
    }
}
