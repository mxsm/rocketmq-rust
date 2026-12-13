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

//! Single, bounded sample. The retry route chooses eligible readers. The
//! independent business route supplies the expected queue set.

#[path = "routing.rs"]
pub(crate) mod routing;
#[path = "source.rs"]
pub(crate) mod source;

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

use rocketmq_model::common::mix_all;
use rocketmq_model::message::MessageQueue;
use rocketmq_protocol::protocol::admin::consume_stats::ConsumeStats;
use tokio::time::{timeout_at, Instant};

pub use self::routing::{SnapshotField, SnapshotMapping};
use self::source::{Read, Source};
use super::MAX_CONSUMER_PROGRESS_QUERY_ROWS;
use crate::core::consumer_observation::*;
use crate::core::consumer_observation::{SampleFailureKind as Failure, SampleStage as Stage};
use crate::core::query::MAX_ADMIN_SOURCE_FAILURES;
use crate::read_client_adapter::DoctorRequest;

const DEADLINE: Duration = QUEUE_SAMPLE_BUDGET;
const TIMEOUT: Duration = Duration::from_secs(2);

pub(crate) async fn run(
    source: &impl Source,
    pins: &DoctorRequest,
    request: &QueueSampleRequest,
    observed_at_millis: u64,
    cancelled: impl Future<Output = ()>,
) -> QueueSample {
    let mut cancelled = std::pin::pin!(cancelled);
    let mut collector = Collector::new(request, observed_at_millis, cancelled.as_mut(), Instant::now);
    collector.collect(source, pins, request).await;
    collector.finish()
}

pub(crate) async fn snapshot(
    source: &impl Source,
    pins: &DoctorRequest,
    request: &QueueSampleRequest,
    observed_at_millis: u64,
    mapping: &SnapshotMapping,
    cancelled: impl Future<Output = ()>,
) -> (QueueSample, Option<String>) {
    let mut cancelled = std::pin::pin!(cancelled);
    let mut collector = Collector::new(request, observed_at_millis, cancelled.as_mut(), Instant::now);
    collector.mapping = Some(mapping);
    collector.collect(source, pins, request).await;
    let fingerprint = collector.fingerprint.take();
    (collector.finish(), fingerprint)
}

pub(crate) async fn watch(
    source: &impl Source,
    pins: &DoctorRequest,
    request: &QueueSampleRequest,
    observed_at_millis: u64,
    deadline: std::time::Instant,
    cancelled: impl Future<Output = ()>,
) -> QueueSample {
    let mut cancelled = std::pin::pin!(cancelled);
    let mut collector = Collector::new(request, observed_at_millis, cancelled.as_mut(), Instant::now);
    collector.deadline = collector.deadline.min(deadline.into());
    collector.policy = ReadPolicy::Watch;
    collector.collect(source, pins, request).await;
    collector.finish()
}

enum ReadPolicy {
    Immediate,
    Watch,
}

enum VerifyZero {
    Commit,
    Maximum,
}

struct Collector<'a, F, Now> {
    now: Now,
    pending: Vec<(usize, VerifyZero)>,
    sample: QueueSample,
    cancelled: Pin<&'a mut F>,
    deadline: Instant,
    policy: ReadPolicy,
    mapping: Option<&'a SnapshotMapping>,
    fingerprint: Option<String>,
    stopped: bool,
}

impl<'a, F: Future<Output = ()>, Now: Fn() -> Instant> Collector<'a, F, Now> {
    fn new(request: &QueueSampleRequest, observed_at_millis: u64, cancelled: Pin<&'a mut F>, now: Now) -> Self {
        let started = now();
        let sample = QueueSample {
            selection: request.clone(),
            state: SampleState::Failed,
            route: None,
            observed_at_millis,
            started_at: started.into_std(),
            elapsed: Duration::ZERO,
            source_skew: None,
            reads: BTreeMap::new(),
            brokers: BTreeMap::new(),
            queues: Vec::new(),
            truncated: false,
            failure_count: 0,
            failures: Vec::new(),
        };
        Self {
            now,
            sample,
            pending: Vec::new(),
            cancelled,
            deadline: started + DEADLINE,
            policy: ReadPolicy::Immediate,
            mapping: None,
            fingerprint: None,
            stopped: false,
        }
    }

    async fn read<T>(&mut self, stage: Stage, request: impl Future<Output = Read<T>>) -> Read<T> {
        let now = (self.now)();
        if now >= self.deadline {
            self.stopped = true;
            return Err(Failure::Timeout);
        }
        let cutoff = self.deadline.min(now + TIMEOUT);
        let counts = self.sample.reads.entry(stage).or_default();
        let dispatch = async {
            counts.attempted += 1;
            timeout_at(cutoff, request).await
        };
        let result = match self.policy {
            ReadPolicy::Immediate => tokio::select! {
                biased;
                _ = &mut self.cancelled => None,
                response = dispatch => Some(response),
            },
            ReadPolicy::Watch => {
                // The watch checks cancellation before each dispatch. Once
                // admitted, this single read owns its original bounded cutoff.
                let stopped =
                    std::future::poll_fn(|cx| std::task::Poll::Ready(self.cancelled.as_mut().poll(cx).is_ready()))
                        .await;
                if stopped {
                    None
                } else {
                    Some(dispatch.await)
                }
            }
        };
        let Some(result) = result else {
            self.stopped = true;
            self.sample.state = SampleState::Cancelled;
            return Err(Failure::Cancelled);
        };
        // A synchronous decode can finish in one poll after timeout_at's
        // deadline. Discard late replies before crediting their RPCs.
        let finished = (self.now)();
        match result {
            Ok(response) if finished < cutoff => {
                let output = response?;
                counts.succeeded += 1;
                Ok(output)
            }
            _ => {
                self.stopped = finished >= self.deadline;
                Err(Failure::Timeout)
            }
        }
    }

    fn failure(&mut self, stage: Stage, broker: Option<&str>, queue_id: Option<i32>, kind: Failure) {
        self.sample.truncated |= kind == Failure::RowLimit;
        self.sample.failure_count += 1;
        if matches!(self.policy, ReadPolicy::Watch)
            && (matches!(kind, Failure::Denied | Failure::Mismatch)
                || self.sample.failure_count > MAX_ADMIN_SOURCE_FAILURES)
        {
            self.stopped = true;
        }
        if self.sample.failures.len() < MAX_ADMIN_SOURCE_FAILURES {
            self.sample.failures.push(SampleFailure {
                stage,
                broker_name: broker.map(str::to_owned),
                queue_id,
                kind,
            });
        }
    }

    async fn collect(&mut self, source: &impl Source, pins: &DoctorRequest, request: &QueueSampleRequest) {
        let ns = pins.nameserver();
        let cluster = match self.read(Stage::Identity, source.cluster(ns)).await {
            Ok(info) if pins.matches_discovery(&info) => info,
            Ok(_) => return self.failure(Stage::Identity, None, None, Failure::Mismatch),
            Err(kind) => return self.failure(Stage::Identity, None, None, kind),
        };
        let retry_topic = mix_all::get_retry_topic(request.consumer_group());
        let retry = match self
            .read(Stage::RetryRoute, source.route(ns, &retry_topic))
            .await
            .and_then(|r| routing::verify(pins, &cluster, r))
        {
            Ok(route) => Some(route),
            Err(kind) => {
                self.failure(Stage::RetryRoute, None, None, kind);
                if self.stopped {
                    return;
                }
                None
            }
        };
        let business = match self
            .read(Stage::TopicRoute, source.route(ns, request.topic()))
            .await
            .and_then(|r| routing::verify(pins, &cluster, r))
        {
            Ok(route) => route,
            Err(kind) => return self.failure(Stage::TopicRoute, None, None, kind),
        };

        for (name, queues) in &business {
            let source = if retry.as_ref().is_some_and(|r| !r.contains_key(name)) {
                self.failure(Stage::RetryRoute, Some(name), None, Failure::OutsideRetryRoute);
                StatsSource::OutsideRetryRoute
            } else {
                StatsSource::NotChecked
            };
            self.sample.brokers.insert(
                name.clone(),
                BrokerQueueCoverage {
                    expected: queues.read,
                    observed: 0,
                    source,
                },
            );
        }
        let Some(retry) = retry else { return };
        self.sample.route = Some(routing::identity(pins, &retry, &business));
        self.fingerprint = self.mapping.map(|map| map.route(pins, &retry, &business));
        let mut remaining = MAX_CONSUMER_PROGRESS_QUERY_ROWS;
        for (name, endpoint) in pins.pins() {
            if self.stopped {
                return;
            }
            let Some(queues) = business.get(name).filter(|_| retry.contains_key(name)) else {
                continue;
            };
            if remaining == 0 {
                self.failure(Stage::Statistics, Some(name), None, Failure::RowLimit);
                break;
            }
            let before = self.sample.reads_at(Stage::Statistics).attempted;
            let stats = self
                .read(
                    Stage::Statistics,
                    source.stats(endpoint, request.consumer_group(), request.topic(), &mut remaining),
                )
                .await;
            let result = stats.and_then(|stats| self.accept(request, name, queues.read, stats));
            if let Err(kind) = result {
                if self.sample.reads_at(Stage::Statistics).attempted > before {
                    if let Some(broker) = self.sample.brokers.get_mut(name) {
                        broker.source = StatsSource::Failed;
                    }
                }
                self.failure(Stage::Statistics, Some(name), None, kind);
            }
        }
        if !self.stopped {
            self.verify_zeros(source, pins, request).await;
        }
    }

    fn accept(&mut self, request: &QueueSampleRequest, name: &str, expected: u32, stats: ConsumeStats) -> Read<()> {
        // Reject a contaminated response as a unit. Strict wire decoding
        // already guarantees unique queue keys, irrespective of key order.
        if stats.offset_table.keys().any(|queue| {
            queue.topic_str() != request.topic()
                || queue.broker_name() != name
                || queue.queue_id() < 0
                || queue.queue_id() as u32 >= expected
        }) {
            return Err(Failure::Mismatch);
        }
        let broker = self.sample.brokers.get_mut(name).ok_or(Failure::Mismatch)?;
        broker.observed = stats.offset_table.len();
        broker.source = StatsSource::Observed {
            elapsed: (self.now)().into_std().duration_since(self.sample.started_at),
        };
        let slots = request.max_rows().saturating_sub(self.sample.queues.len());
        self.sample.truncated |= broker.observed > slots;
        if slots == 0 {
            return Ok(());
        }
        let mut sorted: Vec<_> = stats.offset_table.into_iter().collect();
        sorted.sort_unstable_by_key(|(queue, _)| queue.queue_id());
        for (queue, offsets) in sorted.into_iter().take(slots) {
            let maximum = offsets.get_broker_offset();
            let commit = offsets.get_consumer_offset();
            if maximum < 0 || commit < 0 || commit > maximum {
                self.failure(
                    Stage::Statistics,
                    Some(name),
                    Some(queue.queue_id()),
                    Failure::InvalidOffset,
                );
            }
            // Never expose a provisional zero, even if cancellation or
            // deadline expiry prevents the second phase from running.
            let index = self.sample.queues.len();
            for (offset, check, stage) in [
                (commit, VerifyZero::Commit, Stage::Commit),
                (maximum, VerifyZero::Maximum, Stage::Maximum),
            ] {
                if offset == 0 {
                    if self.pending.len() < MAX_QUEUE_VERIFICATIONS {
                        self.pending.push((index, check));
                    } else {
                        self.failure(stage, Some(name), Some(queue.queue_id()), Failure::VerificationLimit);
                    }
                }
            }
            self.sample.queues.push(QueueEvidence {
                broker_name: name.into(),
                queue_id: queue.queue_id(),
                broker_offset: u64::try_from(maximum).ok().filter(|n| *n > 0),
                commit: u64::try_from(commit)
                    .ok()
                    .filter(|n| *n > 0)
                    .map_or(CommitEvidence::Unknown, CommitEvidence::Recorded),
                inflight: None,
            });
        }
        Ok(())
    }

    async fn verify_zeros(&mut self, source: &impl Source, pins: &DoctorRequest, request: &QueueSampleRequest) {
        for (index, check) in std::mem::take(&mut self.pending) {
            if self.stopped {
                break;
            }
            let row = &self.sample.queues[index];
            let queue = MessageQueue::from_parts(request.topic(), row.broker_name.as_str(), row.queue_id);
            let name = queue.broker_name().as_str();
            let Some(endpoint) = pins.pins().get(name) else {
                continue;
            };
            let (stage, result) = match check {
                VerifyZero::Commit => (
                    Stage::Commit,
                    self.read(Stage::Commit, source.commit(endpoint, request.consumer_group(), &queue))
                        .await,
                ),
                VerifyZero::Maximum => (
                    Stage::Maximum,
                    self.read(Stage::Maximum, source.maximum(endpoint, &queue)).await,
                ),
            };
            let row = &mut self.sample.queues[index];
            let failure = match (check, result) {
                (VerifyZero::Commit, Ok(0)) => {
                    row.commit = CommitEvidence::Recorded(0);
                    continue;
                }
                (VerifyZero::Commit, Err(Failure::Uncommitted)) => {
                    row.commit = CommitEvidence::Uncommitted;
                    continue;
                }
                (VerifyZero::Maximum, Ok(0)) => {
                    row.broker_offset = Some(0);
                    continue;
                }
                (_, Ok(offset)) if offset < 0 => Failure::InvalidOffset,
                (_, Ok(_)) => Failure::OffsetChanged,
                (_, Err(kind)) => kind,
            };
            self.failure(stage, Some(name), Some(queue.queue_id()), failure);
        }
    }

    fn finish(mut self) -> QueueSample {
        let report = &mut self.sample;
        let mut times = report.brokers.values().filter_map(|b| match b.source {
            StatsSource::Observed { elapsed } => Some(elapsed),
            _ => None,
        });
        if let Some(first) = times.next() {
            report.source_skew = Some(times.next_back().unwrap_or(first).saturating_sub(first));
        }
        if report.state != SampleState::Cancelled {
            report.state = if report.source_skew.is_none() {
                SampleState::Failed
            } else if report.failure_count == 0 && !report.truncated && report.queues.is_empty() {
                SampleState::Empty
            } else if report.failure_count == 0
                && !report.truncated
                && report.missing_queues() == Some(0)
                && report.queues.iter().all(|row| row.lag().is_some())
            {
                SampleState::Complete
            } else {
                SampleState::Partial
            };
        }
        // Account for the final validation and sort even when no further
        // RPC needs to consult the sample deadline. Keep timely evidence.
        let finished = (self.now)();
        report.elapsed = finished.into_std().duration_since(report.started_at);
        if !self.stopped && finished >= self.deadline {
            if matches!(report.state, SampleState::Complete | SampleState::Empty) {
                report.state = SampleState::Partial;
            }
            self.failure(Stage::Statistics, None, None, Failure::Timeout);
        }
        self.sample
    }
}

#[cfg(test)]
#[path = "sample_tests.rs"]
mod tests;
