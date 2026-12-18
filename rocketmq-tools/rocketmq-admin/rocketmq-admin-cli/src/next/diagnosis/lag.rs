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

//! Rank on one group progress pass. Only a topic-specific read can supply
//! the consume rate used by the diagnosis rules.

use std::collections::{BTreeMap, BTreeSet};

use rocketmq_admin_core::core::consumer::QueryConsumerLagResult;
use rocketmq_admin_core::core::diagnosis::{
    ConsumeDelay, ConsumerLagSummary, QueueLag, QueueLagBreakdown, Thresholds, elapsed_millis,
};

use super::{Scope, timestamp};

pub(super) fn summarize(
    scope: &Scope,
    group: &str,
    topic: &str,
    parts: BTreeMap<String, QueryConsumerLagResult>,
) -> Option<(ConsumerLagSummary, BTreeSet<String>)> {
    let mut total_lag = 0_i64;
    let mut inflight_total = 0_i64;
    let mut consume_tps = Some(0.0_f64);
    let mut delayed = BTreeSet::new();
    let mut queues = Vec::new();
    let mut samples = Vec::new();
    for (name, part) in parts {
        total_lag = total_lag.checked_add(part.total_lag)?;
        inflight_total = inflight_total.checked_add(part.inflight_total)?;
        consume_tps = consume_tps
            .filter(|_| part.consume_tps >= 0.0)
            .map(|value| value + part.consume_tps)
            .filter(|value| value.is_finite());
        for row in part.rows {
            if row.topic != topic || row.broker_name != name {
                return None;
            }
            let last_observed_at = timestamp(row.last_timestamp);
            let consumed = last_observed_at.as_ref().map(|_| row.last_timestamp);
            if row.lag > 0
                && consumed.is_some_and(|at| {
                    at > 0 && elapsed_millis(at, scope.now_millis) >= Thresholds::DEFAULT.consume_delay_ms
                })
            {
                delayed.insert(name.clone());
            }
            samples.push((row.lag, consumed));
            queues.push(QueueLag {
                topic: row.topic,
                broker_name: row.broker_name,
                queue_id: row.queue_id,
                broker_offset: row.broker_offset,
                consumer_offset: row.consumer_offset,
                lag: row.lag,
                inflight: row.inflight,
                last_observed_at,
            });
        }
    }

    let summary = ConsumerLagSummary {
        cluster: scope.cluster.clone(),
        topic: topic.to_owned(),
        consumer_group: group.to_owned(),
        total_lag,
        // assess_rules treats negative rates as unmeasured, never as a stalled consumer.
        consume_tps: consume_tps.unwrap_or(-1.0),
        inflight_total,
        delay: ConsumeDelay::measure(samples, scope.now_millis),
        queues: QueueLagBreakdown::from_queues(queues),
        generated_at: timestamp(scope.now_millis).unwrap_or_default(),
    };
    Some((summary, delayed))
}
