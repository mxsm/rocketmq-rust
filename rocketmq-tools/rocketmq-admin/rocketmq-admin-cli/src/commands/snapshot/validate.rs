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

//! Restore observations from bounded facts. The file cannot supply a
//! conclusion, a trusted state label or an arbitrary display identifier.
use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, Instant};

use super::wire::*;
use rocketmq_admin_core::core::consumer_observation::*;
use rocketmq_admin_core::core::query::MAX_ADMIN_SOURCE_FAILURES;

pub(super) struct Evidence {
    pub id: String,
    pub mapping: String,
    pub scope: Scope,
    pub routes: [Option<String>; 2],
    pub samples: [QueueSample; 2],
}

fn tag(text: &str, prefix: &str, digits: usize) -> bool {
    text.strip_prefix(prefix)
        .is_some_and(|s| s.len() == digits && s.bytes().all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c)))
}

fn valid(condition: bool) -> Option<()> {
    condition.then_some(())
}

impl Window {
    pub(super) fn restore(self) -> Option<Evidence> {
        valid(self.schema == SCHEMA && self.kind == KIND && self.rules == RULES)?;
        valid(
            tag(&self.mapping_id, "map-", 64)
                && tag(&self.scope.cluster, "cluster-", 64)
                && tag(&self.scope.group, "group-", 64)
                && tag(&self.scope.topic, "topic-", 64),
        )?;
        valid(
            tag(&self.window_id, "window-", 32)
                || self
                    .window_id
                    .strip_prefix("sample-")
                    .is_some_and(|s| s.len() == 2 && s.bytes().all(|b| b.is_ascii_digit())),
        )?;
        let selection = QueueSampleRequest::try_new(
            &self.scope.cluster,
            &self.scope.group,
            &self.scope.topic,
            MAX_CONSUMER_PROGRESS_ROWS,
        )
        .ok()?;
        let [first, latest] = self.samples;
        // The live diagnosis schedules round two at least one second
        // after the first start and never overlaps the previous read.
        valid(first.start_ns.0 == 0 && latest.start_ns.0 >= first.elapsed_ns.0.max(1_000_000_000))?;
        let routes = [first.route_id.clone(), latest.route_id.clone()];
        let base = Instant::now();
        let first = first.restore(selection.clone(), base)?;
        let latest = latest.restore(selection, base)?;
        valid(crate::commands::diagnose::terminal_status(&first).is_none())?;
        valid(first.queues.iter().chain(&latest.queues).any(|q| q.lag().is_some()))?;
        if routes[0].is_some() && routes[0] == routes[1] {
            valid(same_layout(&first, &latest))?;
        }
        Some(Evidence {
            id: self.window_id,
            mapping: self.mapping_id,
            scope: self.scope,
            routes,
            samples: [first, latest],
        })
    }
}

pub(super) fn same_layout(a: &QueueSample, b: &QueueSample) -> bool {
    fn layout(sample: &QueueSample) -> impl Iterator<Item = (&str, u32, bool)> {
        sample.brokers.iter().map(|(name, data)| {
            (
                name.as_str(),
                data.expected,
                data.source == StatsSource::OutsideRetryRoute,
            )
        })
    }
    layout(a).eq(layout(b))
}

impl Reads {
    fn checked(self) -> Option<BTreeMap<SampleStage, SampleReads>> {
        let mut result = BTreeMap::new();
        for (stage, read, limit) in [
            (SampleStage::Identity, self.identity, 1),
            (SampleStage::RetryRoute, self.retry_route, 1),
            (SampleStage::TopicRoute, self.topic_route, 1),
            (
                SampleStage::Statistics,
                self.statistics,
                MAX_CONSUMER_OBSERVATION_TARGETS,
            ),
            (SampleStage::Commit, self.commit, MAX_QUEUE_VERIFICATIONS),
            (SampleStage::Maximum, self.maximum, MAX_QUEUE_VERIFICATIONS),
        ] {
            valid(read.attempted <= limit && read.succeeded <= read.attempted)?;
            result.insert(stage, read);
        }
        valid(
            self.retry_route.attempted <= self.identity.succeeded
                && self.topic_route.attempted <= self.retry_route.attempted
                && self.commit.attempted + self.maximum.attempted <= MAX_QUEUE_VERIFICATIONS,
        )?;
        Some(result)
    }
}

// A 22 on the commit read becomes queue evidence, never a failure.
// Keep stage-specific outcomes separate from common transport failures.
fn possible_failure(stage: SampleStage, kind: SampleFailureKind) -> bool {
    use SampleFailureKind as Kind;
    use SampleStage as Stage;
    match kind {
        Kind::Uncommitted | Kind::Cancelled => false,
        Kind::StaticTopic => matches!(stage, Stage::RetryRoute | Stage::TopicRoute),
        Kind::MissingRoute => matches!(stage, Stage::Identity | Stage::RetryRoute | Stage::TopicRoute),
        Kind::OutsideRetryRoute => stage == Stage::RetryRoute,
        Kind::Mismatch | Kind::RowLimit => !matches!(stage, Stage::Commit | Stage::Maximum),
        Kind::GroupMissing => !matches!(stage, Stage::RetryRoute | Stage::TopicRoute),
        Kind::InvalidOffset => matches!(stage, Stage::Statistics | Stage::Commit | Stage::Maximum),
        Kind::OffsetChanged | Kind::VerificationLimit => matches!(stage, Stage::Commit | Stage::Maximum),
        Kind::Denied | Kind::Timeout | Kind::Unavailable | Kind::Unsupported | Kind::Malformed => true,
    }
}

impl Sample {
    fn restore(self, selection: QueueSampleRequest, base: Instant) -> Option<QueueSample> {
        valid(self.start_ns.0.checked_add(self.elapsed_ns.0)? <= 76_000_000_000)?;
        valid(
            self.failure_count <= 3 * MAX_CONSUMER_PROGRESS_ROWS + 3 * MAX_CONSUMER_OBSERVATION_TARGETS + 4
                && self.failures.0.len() == self.failure_count.min(MAX_ADMIN_SOURCE_FAILURES),
        )?;
        let route = self.route_id.as_deref();
        valid(route.is_none_or(|s| tag(s, "route-", 64)))?;
        let verified = route.is_some();
        let elapsed = Duration::from_nanos(self.elapsed_ns.0);
        let mut report = QueueSample {
            selection,
            state: SampleState::Failed,
            route: route.map(QueueRouteId::from_snapshot),
            started_at: base.checked_add(Duration::from_nanos(self.start_ns.0))?,
            elapsed,
            observed_at_millis: self.observed_at_ms.0,
            source_skew: self.source_skew_ns.map(|n| Duration::from_nanos(n.0)),
            reads: self.reads.checked()?,
            brokers: BTreeMap::new(),
            queues: Vec::new(),
            truncated: self.truncated,
            failure_count: self.failure_count,
            failures: Vec::new(),
        };
        for b in self.brokers.0 {
            valid(
                tag(&b.broker, "brk-", 64)
                    && (1..=i32::MAX as u32).contains(&b.expected)
                    && b.observed <= b.expected as usize
                    && b.observed <= 50_000,
            )?;
            let source = match (b.source, b.elapsed_ns) {
                (Source::Observed, Some(time)) if verified && time.0 <= self.elapsed_ns.0 => StatsSource::Observed {
                    elapsed: Duration::from_nanos(time.0),
                },
                (Source::OutsideRetryRoute, None) if verified => StatsSource::OutsideRetryRoute,
                (Source::Failed, None) if verified => StatsSource::Failed,
                (Source::NotChecked, None) => StatsSource::NotChecked,
                _ => return None,
            };
            valid(matches!(source, StatsSource::Observed { .. }) || b.observed == 0)?;
            valid(
                report
                    .brokers
                    .insert(
                        b.broker,
                        BrokerQueueCoverage {
                            source,
                            observed: b.observed,
                            expected: b.expected,
                        },
                    )
                    .is_none(),
            )?;
        }
        let mut keys = BTreeSet::new();
        let mut retained = BTreeMap::new();
        for row in self.queues.0 {
            let source = report.brokers.get(&row.broker)?;
            valid(
                row.queue_id >= 0
                    && (row.queue_id as u32) < source.expected
                    && keys.insert((row.broker.clone(), row.queue_id)),
            )?;
            let count = retained.entry(row.broker.clone()).or_insert(0);
            *count += 1;
            valid(*count <= source.observed)?;
            let commit = match row.commit.as_str() {
                "uncommitted" => CommitEvidence::Uncommitted,
                "unknown" => CommitEvidence::Unknown,
                s => {
                    let n = Number::parse(s)?.0;
                    valid(n <= i64::MAX as u64)?;
                    CommitEvidence::Recorded(n)
                }
            };
            // Ordinary 208 cannot establish a trusted in-flight position.
            valid(row.inflight.is_none() && row.broker_offset.is_none_or(|n| n.0 <= i64::MAX as u64))?;
            report.queues.push(QueueEvidence {
                broker_name: row.broker,
                queue_id: row.queue_id,
                commit,
                broker_offset: row.broker_offset.map(|n| n.0),
                inflight: None,
            });
        }
        let mut reasons = BTreeSet::new();
        for item in self.failures.0 {
            use SampleFailureKind as Kind;
            use SampleStage as Stage;
            valid(reasons.insert((item.stage, item.broker.clone(), item.queue_id)))?;
            valid(possible_failure(item.stage, item.kind))?;
            match (&item.broker, item.queue_id, item.stage) {
                (None, None, Stage::Identity) => {
                    valid(!verified && report.brokers.is_empty() && report.reads_at(Stage::RetryRoute).attempted == 0)?
                }
                (None, None, Stage::RetryRoute | Stage::TopicRoute) => {
                    valid(!verified && item.kind != Kind::OutsideRetryRoute)?
                }
                (None, None, Stage::Statistics) => valid(item.kind == Kind::Timeout && elapsed >= QUEUE_SAMPLE_BUDGET)?,
                (Some(name), None, Stage::RetryRoute) => valid(
                    item.kind == Kind::OutsideRetryRoute
                        && report.brokers.get(name)?.source == StatsSource::OutsideRetryRoute,
                )?,
                (Some(name), None, Stage::Statistics) => valid(match report.brokers.get(name)?.source {
                    StatsSource::Failed => item.kind != Kind::InvalidOffset,
                    StatsSource::NotChecked => {
                        item.kind == Kind::RowLimit || (item.kind == Kind::Timeout && elapsed >= QUEUE_SAMPLE_BUDGET)
                    }
                    _ => false,
                })?,
                (Some(name), Some(id), Stage::Statistics | Stage::Commit | Stage::Maximum) => {
                    let q = report
                        .queues
                        .iter()
                        .find(|q| q.broker_name == *name && q.queue_id == id)?;
                    valid(match item.stage {
                        Stage::Statistics => {
                            item.kind == Kind::InvalidOffset
                                && (q.commit == CommitEvidence::Unknown
                                    || q.broker_offset.is_none()
                                    || matches!((q.commit, q.broker_offset), (CommitEvidence::Recorded(c), Some(b)) if c > b))
                        }
                        Stage::Commit => q.commit == CommitEvidence::Unknown,
                        Stage::Maximum => q.broker_offset.is_none(),
                        _ => false,
                    })?;
                }
                _ => return None,
            }
            report.failures.push(SampleFailure {
                stage: item.stage,
                broker_name: item.broker,
                queue_id: item.queue_id,
                kind: item.kind,
            });
        }
        check_counts(&report)?;
        report.state = if report.observed_sources() == 0 {
            SampleState::Failed
        } else if report.failure_count > 0 || report.truncated {
            SampleState::Partial
        } else if report.queues.is_empty() {
            SampleState::Empty
        } else if report.missing_queues() == Some(0) && report.queues.iter().all(|q| q.lag().is_some()) {
            SampleState::Complete
        } else {
            SampleState::Partial
        };
        Some(report)
    }
}

// Before a verified route there are at most three discovery reads.
// A failed retry route still allows a business-route read unless the
// sample ran out of time. A decoded reply can fail identity validation.
fn check_discovery(sample: &QueueSample) -> Option<()> {
    use SampleFailureKind as Kind;
    use SampleStage as Stage;
    let reason = |stage| {
        sample
            .failures
            .iter()
            .find(|f| f.stage == stage && f.broker_name.is_none())
            .map(|f| f.kind)
    };
    let expired = sample.elapsed >= QUEUE_SAMPLE_BUDGET;
    let identity_failed = reason(Stage::Identity).is_some();
    let retry = reason(Stage::RetryRoute);
    let topic = reason(Stage::TopicRoute);
    valid(sample.failure_count == sample.failures.len() && (identity_failed || retry.is_some() || topic.is_some()))?;
    for stage in [Stage::Identity, Stage::RetryRoute, Stage::TopicRoute] {
        let reads = sample.reads_at(stage);
        let failure = reason(stage);
        let skipped = (stage != Stage::Identity && identity_failed)
            || (stage == Stage::TopicRoute
                && retry == Some(Kind::Timeout)
                && expired
                && (sample.reads_at(Stage::RetryRoute).attempted == 0 || failure.is_none() && reads.attempted == 0));
        if skipped {
            valid(reads.attempted == 0 && failure.is_none())?;
            continue;
        }
        if reads.attempted == 0 {
            valid(expired && failure == Some(Kind::Timeout))?;
            continue;
        }
        valid(match failure {
            None | Some(Kind::Mismatch | Kind::StaticTopic) => reads.succeeded == 1,
            // Decoding and subsequent endpoint validation can both
            // produce Malformed on 105.
            Some(Kind::Malformed) if stage != Stage::Identity => true,
            Some(_) => reads.succeeded == 0,
        })?;
    }
    let business = topic.is_none() && sample.reads_at(Stage::TopicRoute).succeeded == 1;
    valid(business != sample.brokers.is_empty())
}

// With all details present, every unmeasured position needs a matching
// reason. Only a whole-round timeout can leave pending zero checks unrun.
fn check_offsets(sample: &QueueSample, zeros: usize, absent: usize, zero_max: usize) -> Option<()> {
    use SampleFailureKind as Kind;
    use SampleStage as Stage;
    let expired = sample.elapsed >= QUEUE_SAMPLE_BUDGET;
    let interrupted = expired
        && sample
            .failures
            .iter()
            .any(|f| f.kind == Kind::Timeout && f.broker_name.is_some());
    for q in &sample.queues {
        let failed = |stage| {
            sample.failures.iter().any(|f| {
                f.stage == stage && f.broker_name.as_ref() == Some(&q.broker_name) && f.queue_id == Some(q.queue_id)
            })
        };
        // A missing high water mark came from a negative or provisional
        // zero value. Both contradict an already positive commit on 208.
        if let CommitEvidence::Recorded(commit) = q.commit
            && commit > q.broker_offset.unwrap_or_default()
        {
            valid(failed(Stage::Statistics))?;
        }
        if !interrupted {
            if q.commit == CommitEvidence::Unknown {
                valid(failed(Stage::Statistics) || failed(Stage::Commit))?;
            }
            if q.broker_offset.is_none() {
                valid(failed(Stage::Statistics) || failed(Stage::Maximum))?;
            }
        }
    }
    // Invalid or changed verification replies are successful RPCs. A
    // timeout discovered just before dispatch contributes no attempt.
    for (stage, verified, missing) in [(Stage::Commit, zeros, absent), (Stage::Maximum, zero_max, 0)] {
        let read = sample.reads_at(stage);
        let mut attempts = verified + missing;
        let mut successes = verified;
        let mut timed_out = false;
        for failure in sample.failures.iter().filter(|f| f.stage == stage) {
            if failure.kind == Kind::VerificationLimit {
                continue;
            }
            attempts += 1;
            timed_out |= failure.kind == Kind::Timeout;
            successes += usize::from(matches!(failure.kind, Kind::OffsetChanged | Kind::InvalidOffset));
        }
        valid(
            read.succeeded == successes
                && (read.attempted == attempts || (expired && timed_out && read.attempted + 1 == attempts)),
        )?;
    }
    Some(())
}

fn check_counts(sample: &QueueSample) -> Option<()> {
    use SampleStage as Stage;
    let stats = sample.reads_at(Stage::Statistics);
    let observed = sample.observed_sources();
    let failed = sample
        .brokers
        .values()
        .filter(|b| b.source == StatsSource::Failed)
        .count();
    valid(stats.attempted == observed + failed && stats.succeeded >= observed)?;
    if sample.failure_count == sample.failures.len() {
        // Only an identity mismatch after successful 208 decoding can
        // count a response as successful yet reject it as a data source.
        let mismatches = sample
            .failures
            .iter()
            .filter(|f| f.stage == Stage::Statistics && f.kind == SampleFailureKind::Mismatch)
            .count();
        valid(stats.succeeded == observed + mismatches)?;
        for (name, broker) in &sample.brokers {
            if matches!(broker.source, StatsSource::OutsideRetryRoute | StatsSource::Failed) {
                valid(
                    sample
                        .failures
                        .iter()
                        .any(|f| f.broker_name.as_ref() == Some(name) && f.queue_id.is_none()),
                )?;
            }
        }
    }
    let times = sample.brokers.values().filter_map(|b| match b.source {
        StatsSource::Observed { elapsed } => Some(elapsed),
        _ => None,
    });
    let skew = times.clone().min().zip(times.max()).map(|(lo, hi)| hi - lo);
    valid(skew == sample.source_skew)?;
    let received = sample.observed_queues();
    valid(received <= 50_000 && sample.queues.len() == received.min(MAX_CONSUMER_PROGRESS_ROWS))?;
    let limited = sample.failures.iter().any(|f| f.kind == SampleFailureKind::RowLimit);
    valid(if sample.truncated {
        received > MAX_CONSUMER_PROGRESS_ROWS || limited || sample.failure_count > sample.failures.len()
    } else {
        received <= MAX_CONSUMER_PROGRESS_ROWS && !limited
    })?;
    if sample.route.is_some() {
        valid(
            !sample.brokers.is_empty()
                && sample.reads_at(Stage::TopicRoute).succeeded == 1
                && sample.reads_at(Stage::RetryRoute).succeeded == 1,
        )?;
    } else {
        valid(stats.attempted == 0)?;
        check_discovery(sample)?;
    }
    let commit = sample.reads_at(Stage::Commit);
    let maximum = sample.reads_at(Stage::Maximum);
    let count = |predicate: fn(&QueueEvidence) -> bool| sample.queues.iter().filter(|q| predicate(q)).count();
    let zeros = count(|q| q.commit == CommitEvidence::Recorded(0));
    let absent = count(|q| q.commit == CommitEvidence::Uncommitted);
    let unknown = count(|q| q.commit == CommitEvidence::Unknown);
    let zero_max = count(|q| q.broker_offset == Some(0));
    let unknown_max = count(|q| q.broker_offset.is_none());
    valid(
        zeros <= commit.succeeded
            && absent <= commit.attempted - commit.succeeded
            && commit.attempted <= zeros + absent + unknown
            && zero_max <= maximum.succeeded
            && maximum.attempted <= zero_max + unknown_max,
    )?;
    let limited_checks = sample
        .failures
        .iter()
        .filter(|f| f.kind == SampleFailureKind::VerificationLimit)
        .count();
    if limited_checks > 0 {
        // The collector fills the pending list before it dispatches any
        // verification. A deadline can interrupt those reads, but cannot
        // explain fewer than 128 eligible positions in the retained rows.
        let eligible = zeros + absent + unknown + zero_max + unknown_max;
        let interrupted = sample.elapsed >= QUEUE_SAMPLE_BUDGET
            && (sample.failure_count > sample.failures.len()
                || sample
                    .failures
                    .iter()
                    .any(|f| f.kind == SampleFailureKind::Timeout && f.broker_name.is_some()));
        valid(
            eligible >= MAX_QUEUE_VERIFICATIONS + limited_checks
                && (interrupted || commit.attempted + maximum.attempted == MAX_QUEUE_VERIFICATIONS),
        )?;
    }
    if sample.failure_count == sample.failures.len() {
        check_offsets(sample, zeros, absent, zero_max)?;
    }
    if sample.failure_count == 0 {
        valid(
            sample.elapsed < QUEUE_SAMPLE_BUDGET
                && observed == sample.brokers.len()
                && unknown == 0
                && unknown_max == 0
                && sample
                    .queues
                    .iter()
                    .all(|q| q.commit == CommitEvidence::Uncommitted || q.lag().is_some()),
        )?;
    }
    Some(())
}
