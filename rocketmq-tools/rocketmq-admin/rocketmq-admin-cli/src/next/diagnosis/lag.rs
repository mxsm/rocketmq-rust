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

use rocketmq_admin_core::core::consumer::{QueryConsumerLagRequest, QueryConsumerLagResult};
use rocketmq_admin_core::core::diagnosis::{
    ConsumeDelay, ConsumerLagSummary, EvidenceSource, QueueLag, QueueLagBreakdown, Thresholds, elapsed_millis,
};

use super::coverage::{self, Observation};
use super::{Error, Reads, Scope, timestamp};

pub(super) type Parts = BTreeMap<String, QueryConsumerLagResult>;

pub(super) async fn read(
    reads: &mut dyn Reads,
    scope: &mut Scope,
    group: &str,
    topic: &str,
) -> Result<Observation<Parts>, Error> {
    let request = QueryConsumerLagRequest::try_new(topic, group, false)
        .map_err(|_| Error::Usage("Invalid consumer group or topic."))?;
    scope.charge(scope.masters.len())?;
    Ok(coverage::batch(
        &scope.masters,
        EvidenceSource::ConsumerLag,
        reads.query_consumer_lag_pinned(&request, &scope.masters).await,
    ))
}

pub(super) fn summarize(
    scope: &Scope,
    group: &str,
    topic: &str,
    parts: Parts,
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
        // Live adapters validate the wire tables. Replay must also reject
        // conflicting offsets and totals before they can prove delivery.
        let mut seen = BTreeSet::new();
        let mut lag = 0_i64;
        let mut inflight = 0_i64;
        for row in part.rows {
            if row.topic != topic
                || row.broker_name != name
                || row.queue_id < 0
                || !seen.insert(row.queue_id)
                || row.consumer_offset < 0
                || row.lag < 0
                || row.broker_offset.checked_sub(row.consumer_offset)? != row.lag
                || row.inflight < 0
                || row.last_timestamp < 0
            {
                return None;
            }
            lag = lag.checked_add(row.lag)?;
            inflight = inflight.checked_add(row.inflight)?;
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
        if (lag, inflight) != (part.total_lag, part.inflight_total) {
            return None;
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
