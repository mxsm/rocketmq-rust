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

//! Consumer lag measurements shared by single-Topic and group-wide diagnoses.

use serde::Serialize;

use crate::core::topic::TopicQueue;

use super::elapsed_millis;

/// How many of the most lagging queues consumer lag evidence lists.
const WORST_QUEUE_LIMIT: usize = 10;

/// Lag of one Consumer Group on one Topic, measured over every queue.
#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct ConsumerLagSummary {
    pub cluster: String,
    pub topic: String,
    pub consumer_group: String,
    pub total_lag: i64,
    pub consume_tps: f64,
    pub inflight_total: i64,
    #[serde(flatten)]
    pub delay: ConsumeDelay,
    #[serde(flatten)]
    pub queues: QueueLagBreakdown,
    pub generated_at: String,
}

impl ConsumerLagSummary {
    /// The Broker that holds the most lag, or `None` when no queue was observed.
    pub fn top_lag_broker(&self) -> Option<&str> {
        self.queues.brokers.first().map(|broker| broker.broker_name.as_str())
    }

    pub fn figures(&self) -> LagFigures<'_> {
        LagFigures {
            total_lag: self.total_lag,
            consume_tps: self.consume_tps,
            inflight_total: self.inflight_total,
            delay: self.delay,
            queues: &self.queues,
        }
    }
}

/// The figures of a backlog that the rules and the severity grade read. They are the same whether
/// the backlog is that of one Topic or of every Topic a group consumes.
#[derive(Debug, Clone, Copy)]
pub struct LagFigures<'a> {
    pub total_lag: i64,
    pub consume_tps: f64,
    pub inflight_total: i64,
    pub delay: ConsumeDelay,
    pub queues: &'a QueueLagBreakdown,
}

impl LagFigures<'static> {
    /// Placeholder figures when a backlog could not be observed.
    pub const UNOBSERVED: Self = Self {
        total_lag: 0,
        consume_tps: 0.0,
        inflight_total: 0,
        delay: ConsumeDelay {
            consume_delay_ms: None,
            estimated_produce_tps: None,
        },
        queues: &QueueLagBreakdown::EMPTY,
    };
}

/// How far behind production a Consumer Group is.
///
/// A queue reports the store time of the last message the group consumed from it. On a queue with
/// lag, everything stored since then is waiting, so the time since then bounds how long the oldest
/// waiting message has waited, and the lag divided by it is the rate at which the backlog built up.
#[derive(Debug, Clone, Copy, Default, Serialize, PartialEq)]
pub struct ConsumeDelay {
    /// At least half of the measured backlog sits on queues that are this far behind, or further.
    /// `None` when the queues that hold most of the backlog report no consumed message.
    pub consume_delay_ms: Option<u64>,
    /// Messages per second that arrived on the lagging queues while the backlog built up.
    pub estimated_produce_tps: Option<f64>,
}

impl ConsumeDelay {
    /// Measures the delay of a complete queue set at `now_millis`.
    ///
    /// Each input is the queue's lag in messages and the last consumed message's store
    /// time in Unix milliseconds, if known. Include queues without a timestamp so their
    /// share of the backlog counts towards the coverage check.
    ///
    /// The delay is weighted by lag: one quiet queue that holds a single fresh message must not
    /// make a busy Topic look hours behind.
    pub fn measure(queues: impl IntoIterator<Item = (i64, Option<i64>)>, now_millis: i64) -> Self {
        let mut backlog = 0_i64;
        let mut measured = Vec::new();
        for (lag, consumed_at) in queues {
            if lag <= 0 {
                continue;
            }
            backlog = backlog.saturating_add(lag);
            // A queue the group never consumed from reports the Unix epoch.
            if let Some(at) = consumed_at.filter(|at| *at > 0) {
                measured.push((elapsed_millis(at, now_millis), lag));
            }
        }
        let measured_backlog = measured
            .iter()
            .fold(0_i64, |total, (_, lag)| total.saturating_add(*lag));
        if measured_backlog == 0 || measured_backlog.saturating_mul(2) < backlog {
            return Self::default();
        }
        let estimated_produce_tps = measured
            .iter()
            .map(|(delay_ms, lag)| *lag as f64 * 1_000.0 / (*delay_ms).max(1) as f64)
            .sum::<f64>();
        measured.sort_by_key(|(delay_ms, _)| std::cmp::Reverse(*delay_ms));
        let mut covered = 0_i64;
        let consume_delay_ms = measured.iter().find_map(|(delay_ms, lag)| {
            covered = covered.saturating_add(*lag);
            (covered.saturating_mul(2) >= measured_backlog).then_some(*delay_ms)
        });
        Self {
            consume_delay_ms,
            // Six decimals keep the rate of a Topic that receives one message an hour visible.
            estimated_produce_tps: Some((estimated_produce_tps * 1_000_000.0).round() / 1_000_000.0),
        }
    }
}

/// An observed queue and its offsets, without a consumer endpoint.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct QueueLag {
    pub topic: String,
    pub broker_name: String,
    pub queue_id: i32,
    pub broker_offset: i64,
    pub consumer_offset: i64,
    pub lag: i64,
    pub inflight: i64,
    pub last_observed_at: Option<String>,
}

/// Where the lag of a complete queue set sits.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct QueueLagBreakdown {
    pub queue_count: usize,
    pub max_queue_lag: i64,
    /// Lag per Broker, largest first.
    pub brokers: Vec<BrokerLag>,
    /// The most lagging queues, largest first, at most ten.
    pub worst_queues: Vec<QueueLag>,
}

impl QueueLagBreakdown {
    pub const EMPTY: Self = Self {
        queue_count: 0,
        max_queue_lag: 0,
        brokers: Vec::new(),
        worst_queues: Vec::new(),
    };

    /// Aggregates a complete queue set in any input order.
    ///
    /// Equal lag is ordered by Broker name and then queue id, so the same queue set always
    /// yields the same breakdown.
    pub fn from_queues(mut queues: Vec<QueueLag>) -> Self {
        let mut brokers = Vec::<BrokerLag>::new();
        queues.sort_by(|left, right| {
            left.broker_name
                .cmp(&right.broker_name)
                .then(left.queue_id.cmp(&right.queue_id))
        });
        for queue in &queues {
            match brokers.last_mut() {
                Some(broker) if broker.broker_name == queue.broker_name => {
                    broker.queue_count += 1;
                    broker.lag = broker.lag.saturating_add(queue.lag);
                    broker.max_queue_lag = broker.max_queue_lag.max(queue.lag);
                }
                _ => brokers.push(BrokerLag {
                    broker_name: queue.broker_name.clone(),
                    queue_count: 1,
                    lag: queue.lag,
                    max_queue_lag: queue.lag,
                }),
            }
        }
        // Both sorts are stable, so the name and queue order above breaks ties.
        brokers.sort_by_key(|broker| std::cmp::Reverse(broker.lag));
        let queue_count = queues.len();
        let max_queue_lag = queues.iter().map(|queue| queue.lag).max().unwrap_or_default();
        queues.sort_by_key(|queue| std::cmp::Reverse(queue.lag));
        queues.truncate(WORST_QUEUE_LIMIT);
        Self {
            queue_count,
            max_queue_lag,
            brokers,
            worst_queues: queues,
        }
    }
}

/// Lag of the queues one Broker hosts.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct BrokerLag {
    pub broker_name: String,
    pub queue_count: usize,
    pub lag: i64,
    pub max_queue_lag: i64,
}

/// A logical Broker in a Topic route, without network addresses.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct TopicRouteBroker {
    pub cluster: String,
    pub broker_name: String,
    pub zone_name: Option<String>,
    pub enable_acting_master: bool,
}

/// Every route row of a Topic, one per Broker that hosts it.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct TopicRouteSummary {
    pub cluster: String,
    pub topic: String,
    pub brokers: Vec<TopicRouteBroker>,
    pub read_queue_count: u32,
    pub write_queue_count: u32,
    pub queues: Vec<TopicQueue>,
    pub generated_at: String,
}
