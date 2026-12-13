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

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use super::*;

pub(super) fn sample(started_at: Instant, latest: bool) -> QueueSample {
    let mut queues = Vec::new();
    let mut brokers = BTreeMap::new();
    for name in ["broker-a", "broker-b"] {
        let broker = BrokerQueueCoverage {
            expected: 5,
            observed: 5,
            source: StatsSource::Observed {
                elapsed: Duration::from_millis(2),
            },
        };
        brokers.insert(name.into(), broker);
        for queue_id in 0..5 {
            let (maximum, commit) = match (name, queue_id, latest) {
                ("broker-a", 4, false) => (12_000, 11_100),
                ("broker-a", 4, true) => (12_100, 11_800),
                ("broker-b", 4, false) => (3_300, 3_200),
                ("broker-b", 4, true) => (3_840, 3_240),
                _ => (42, 42),
            };
            queues.push(QueueEvidence {
                broker_name: name.into(),
                queue_id,
                broker_offset: Some(maximum),
                commit: CommitEvidence::Recorded(commit),
                inflight: None,
            });
        }
    }
    let reads = |count| SampleReads {
        attempted: count,
        succeeded: count,
    };
    QueueSample {
        selection: QueueSampleRequest::try_new("east", "order-service", "OrderCreated", 10_000).unwrap(),
        state: SampleState::Complete,
        route: Some(QueueRouteId(7)),
        // Deliberately reverse the wall clock. Only the monotonic starts matter.
        observed_at_millis: if latest { 1 } else { 10_000 },
        started_at,
        elapsed: Duration::from_millis(if latest { 40 } else { 20 }),
        source_skew: Some(Duration::ZERO),
        reads: BTreeMap::from([
            (SampleStage::Identity, reads(1)),
            (SampleStage::RetryRoute, reads(1)),
            (SampleStage::TopicRoute, reads(1)),
            (SampleStage::Statistics, reads(2)),
        ]),
        brokers,
        queues,
        truncated: false,
        failure_count: 0,
        failures: Vec::new(),
    }
}

fn pair() -> (QueueSample, QueueSample) {
    let start = Instant::now();
    (sample(start, false), sample(start + Duration::from_secs(10), true))
}

fn row<'a>(result: &'a QueueLagComparison, name: &str, queue: i32) -> &'a QueueLagRow {
    result
        .rows
        .iter()
        .find(|(key, _)| key.broker_name == name && key.queue_id == queue)
        .unwrap()
        .1
}

fn no_global(result: &QueueLagComparison) {
    assert!(result.trend.is_none());
    assert!(result.ranking.is_none());
    assert!(result.rows.values().all(|r| r.share.is_none()));
}

fn no_changes(result: &QueueLagComparison) {
    no_global(result);
    assert!(result.rows.values().all(|r| r.trend.is_none()));
}

#[test]
fn falling_total_does_not_hide_a_growing_queue_at_the_end() {
    let (first, mut latest) = pair();
    latest.selection = QueueSampleRequest::try_new("east", "order-service", "OrderCreated", 10).unwrap();
    let result = compare_queue_samples(&first, &latest);
    assert!(result.reasons.is_empty());
    assert_eq!(result.interval, Some(Duration::from_secs(10)));
    assert_eq!(result.rows.len(), 10);
    assert_eq!(result.first.total_lag, Some(1_000));
    assert_eq!(result.latest.total_lag, Some(900));
    assert_eq!(result.latest.total_inflight, None);
    let group = result.trend.unwrap();
    assert_eq!((group.lag_delta, group.lag_per_second), (-100, -10.0));
    assert_eq!(group.change_ratio, Some(-0.1));
    let ranked = result.ranking.as_ref().unwrap();
    assert_eq!(ranked.len(), 10);
    assert_eq!((ranked[0].broker_name.as_str(), ranked[0].queue_id), ("broker-b", 4));
    let hot = &result.rows[&ranked[0]];
    assert_eq!(hot.first.unwrap().lag, Some(100));
    assert_eq!(hot.latest.unwrap().lag, Some(600));
    assert_eq!(hot.share, Some(2.0 / 3.0));
    let growth = hot.trend.unwrap();
    assert_eq!((growth.broker_delta, growth.commit_delta), (540, 40));
    assert_eq!((growth.lag_delta, growth.lag_per_second), (500, 50.0));
    assert_eq!(row(&result, "broker-a", 4).trend.unwrap().lag_per_second, -60.0);
    assert_eq!(row(&result, "broker-a", 0).latest.unwrap().lag, Some(0));
    latest.queues.reverse();
    assert_eq!(result, compare_queue_samples(&first, &latest));
}

#[test]
fn missing_broker_retains_local_change_and_baseline_only() {
    let (first, mut latest) = pair();
    latest.state = SampleState::Partial;
    latest.queues.truncate(5);
    let b = latest.brokers.get_mut("broker-b").unwrap();
    b.source = StatsSource::Failed;
    b.observed = 0;
    latest.reads.get_mut(&SampleStage::Statistics).unwrap().succeeded = 1;
    latest.failure_count = 1;
    latest.failures.push(SampleFailure {
        stage: SampleStage::Statistics,
        broker_name: Some("broker-b".into()),
        queue_id: None,
        kind: SampleFailureKind::Timeout,
    });
    let result = compare_queue_samples(&first, &latest);
    assert_eq!(result.first.total_lag, Some(1_000));
    assert_eq!(result.latest.observed_lag, Some(300));
    assert_eq!(result.latest.total_lag, None);
    assert_eq!(result.latest.observed_sources, 1);
    assert_eq!(result.rows.len(), 10);
    assert_eq!(row(&result, "broker-a", 4).trend.unwrap().lag_per_second, -60.0);
    let b = row(&result, "broker-b", 4);
    assert_eq!(b.first.unwrap().lag, Some(100));
    assert!(b.latest.is_none() && b.trend.is_none());
    assert!(b.reasons.contains(&LagBlocker::MissingQueue));
    no_global(&result);
}

#[test]
fn a_commit_rewind_preserves_the_current_snapshot_and_stops_all_changes() {
    let (first, mut latest) = pair();
    latest.queues[9].commit = CommitEvidence::Recorded(3_100);
    let result = compare_queue_samples(&first, &latest);
    assert_eq!(result.latest.total_lag, Some(1_040));
    let b = row(&result, "broker-b", 4);
    assert_eq!(b.latest.unwrap().lag, Some(740));
    assert!(b.reasons.contains(&LagBlocker::CommitRewind));
    assert!(result.reasons.contains(&LagBlocker::CommitRewind));
    no_changes(&result);
}

#[test]
fn different_selections_cannot_join_even_when_all_local_keys_match() {
    let (first, mut latest) = pair();
    for (cluster, group, topic) in [
        ("west", "order-service", "OrderCreated"),
        ("east", "billing", "OrderCreated"),
        ("east", "order-service", "Invoices"),
    ] {
        latest.selection = QueueSampleRequest::try_new(cluster, group, topic, 10).unwrap();
        let result = compare_queue_samples(&first, &latest);
        assert!(result.reasons.contains(&LagBlocker::SelectionChanged));
        assert_eq!(result.rows.len(), 20);
        assert!(result
            .rows
            .values()
            .all(|row| row.first.is_some() != row.latest.is_some()));
        assert_eq!(result.latest.total_lag, Some(900));
        no_changes(&result);
    }
}

#[test]
fn a_route_change_or_an_unknown_route_breaks_the_window() {
    let (first, mut latest) = pair();
    latest.route = Some(QueueRouteId(8));
    let changed = compare_queue_samples(&first, &latest);
    assert_eq!(changed.latest.total_lag, Some(900));
    assert!(changed.reasons.contains(&LagBlocker::RouteChanged));
    no_changes(&changed);

    latest.route = None;
    let mut first_unknown = first.clone();
    first_unknown.route = None;
    let missing = compare_queue_samples(&first_unknown, &latest);
    assert!(missing.reasons.contains(&LagBlocker::MissingRoute));
    no_changes(&missing);

    latest.route = first.route;
    latest.brokers.get_mut("broker-a").unwrap().expected = 6;
    let changed = compare_queue_samples(&first, &latest);
    assert!(changed.reasons.contains(&LagBlocker::QueueLayoutChanged));
    assert_eq!(changed.latest.total_lag, None);
    no_changes(&changed);
}

#[test]
fn only_positive_nonoverlapping_monotonic_windows_produce_changes() {
    let (first, mut latest) = pair();
    for (start, reason) in [
        (first.started_at, LagBlocker::InvalidInterval),
        (first.started_at - Duration::from_nanos(1), LagBlocker::InvalidInterval),
        (first.started_at + first.elapsed / 2, LagBlocker::OverlappingSamples),
    ] {
        latest.started_at = start;
        let result = compare_queue_samples(&first, &latest);
        assert!(result.reasons.contains(&reason));
        assert!(result.interval.is_none());
        assert_eq!(result.latest.total_lag, Some(900));
        no_changes(&result);
    }
    latest.started_at = first.started_at + first.elapsed;
    let result = compare_queue_samples(&first, &latest);
    assert_eq!(result.interval, Some(Duration::from_millis(20)));
    assert_eq!(result.trend.unwrap().lag_per_second, -5_000.0);
    latest.elapsed = Duration::MAX;
    no_changes(&compare_queue_samples(&first, &latest));
}

#[test]
fn a_broker_rewind_also_invalidates_the_entire_window() {
    let (first, mut latest) = pair();
    latest.queues[9].broker_offset = Some(3_250);
    let result = compare_queue_samples(&first, &latest);
    assert!(row(&result, "broker-b", 4).reasons.contains(&LagBlocker::BrokerRewind));
    assert_eq!(result.latest.total_lag, Some(310));
    no_changes(&result);
}

#[test]
fn truncated_input_never_authorizes_ranking_or_shares() {
    let (first, mut latest) = pair();
    latest.truncated = true;
    // Contradict a Complete label even before removing a row.
    no_global(&compare_queue_samples(&first, &latest));
    latest.queues.pop();
    let result = compare_queue_samples(&first, &latest);
    assert!(result.latest.reasons.contains(&LagBlocker::Truncated));
    assert_eq!(result.latest.measured_queues, 9);
    assert_eq!(result.latest.observed_queues, Some(10));
    assert_eq!(result.latest.observed_lag, Some(300));
    assert_eq!(result.latest.total_lag, None);
    no_global(&result);
    let mut baseline = first;
    baseline.truncated = true;
    let mut later = latest;
    later.truncated = false;
    later.queues.push(QueueEvidence {
        broker_name: "broker-b".into(),
        queue_id: 4,
        broker_offset: Some(3_840),
        commit: CommitEvidence::Recorded(3_240),
        inflight: None,
    });
    let result = compare_queue_samples(&baseline, &later);
    assert_eq!(result.first.total_lag, None);
    assert_eq!(result.latest.total_lag, Some(900));
    no_global(&result);
}

#[test]
fn missing_invalid_or_duplicate_rows_never_contribute_a_false_zero() {
    let (first, latest) = pair();
    for (commit, maximum, blocker) in [
        (CommitEvidence::Unknown, Some(3_840), LagBlocker::UnknownOffset),
        (CommitEvidence::Uncommitted, Some(3_840), LagBlocker::Uncommitted),
        (CommitEvidence::Recorded(3_240), None, LagBlocker::UnknownOffset),
        (CommitEvidence::Recorded(4_000), Some(3_840), LagBlocker::InvalidOffset),
    ] {
        let mut sample = latest.clone();
        sample.queues[9].commit = commit;
        sample.queues[9].broker_offset = maximum;
        let result = compare_queue_samples(&first, &sample);
        let b = row(&result, "broker-b", 4);
        assert!(b.reasons.contains(&blocker));
        assert_eq!(b.latest.unwrap().lag, None);
        assert_eq!(result.latest.observed_lag, Some(300));
        assert_eq!(result.latest.total_lag, None);
        no_global(&result);
    }
    for bad in [-1, 5] {
        let mut sample = latest.clone();
        sample.queues[9].queue_id = bad;
        let result = compare_queue_samples(&first, &sample);
        assert!(result.reasons.contains(&LagBlocker::InvalidQueue));
        assert_eq!(result.latest.observed_lag, Some(300));
        no_global(&result);
    }
    let mut duplicate = latest;
    duplicate.queues[8].queue_id = 4;
    let result = compare_queue_samples(&first, &duplicate);
    assert!(result.reasons.contains(&LagBlocker::DuplicateQueue));
    assert_eq!(result.latest.measured_queues, 8);
    assert_eq!(result.latest.observed_lag, Some(300));
    no_global(&result);
    duplicate.queues.reverse();
    assert_eq!(result, compare_queue_samples(&first, &duplicate));
}

#[test]
fn zero_lag_is_distinct_from_no_observation_and_has_no_denominator() {
    let (mut first, mut latest) = pair();
    for sample in [&mut first, &mut latest] {
        for point in &mut sample.queues {
            point.commit = CommitEvidence::Recorded(point.broker_offset.unwrap());
            point.inflight = Some(0);
        }
    }
    let zero = compare_queue_samples(&first, &latest);
    assert_eq!(zero.latest.total_lag, Some(0));
    assert_eq!(zero.latest.total_inflight, Some(0));
    assert_eq!(zero.trend.unwrap().lag_delta, 0);
    assert_eq!(zero.trend.unwrap().change_ratio, None);
    assert!(zero.rows.values().all(|row| row.share.is_none()));
    assert!(zero.ranking.as_ref().unwrap().is_sorted());

    latest.state = SampleState::Empty;
    latest.queues.clear();
    for broker in latest.brokers.values_mut() {
        broker.observed = 0;
    }
    let result = compare_queue_samples(&first, &latest);
    assert_eq!(result.latest.observed_sources, 2);
    assert_eq!(result.latest.observed_queues, Some(0));
    assert_eq!(result.latest.observed_lag, None);
    assert_eq!(result.latest.total_lag, None);
    assert!(result.latest.reasons.contains(&LagBlocker::Empty));
    no_global(&result);
}

#[test]
fn optional_inflight_is_aggregated_separately_from_lag() {
    let (first, mut latest) = pair();
    latest.queues[9].inflight = Some(7);
    let result = compare_queue_samples(&first, &latest);
    assert_eq!(result.latest.observed_inflight, Some(7));
    assert_eq!(result.latest.total_inflight, None);
    assert_eq!(result.latest.total_lag, Some(900));
    assert_eq!(result.trend.unwrap().lag_delta, -100);
    for point in &mut latest.queues {
        point.inflight.get_or_insert(0);
    }
    latest.queues[4].inflight = Some(3);
    let result = compare_queue_samples(&first, &latest);
    assert_eq!(result.first.observed_inflight, None);
    assert_eq!(result.latest.total_inflight, Some(10));
    assert_eq!(result.latest.total_lag, Some(900));
    assert_eq!(result.trend.unwrap().lag_delta, -100);
}

#[test]
fn completeness_requires_sources_counts_and_untruncated_failure_evidence() {
    let (first, latest) = pair();
    // Failure details can be capped. Neither the details nor the total alone
    // can erase the other signal.
    for (count, details) in [(23, 16), (1, 0), (0, 1)] {
        let mut sample = latest.clone();
        sample.failure_count = count;
        sample.failures = vec![
            SampleFailure {
                stage: SampleStage::Statistics,
                broker_name: None,
                queue_id: None,
                kind: SampleFailureKind::Denied,
            };
            details
        ];
        let result = compare_queue_samples(&first, &sample);
        assert_eq!(result.latest.total_lag, None);
        assert_eq!(result.latest.observed_sources, 2);
        assert!(result.latest.reasons.contains(&LagBlocker::ReadFailure));
        no_global(&result);
    }
    for alter in [
        (|s: &mut QueueSample| s.reads.clear()) as fn(&mut QueueSample),
        |s| s.reads.get_mut(&SampleStage::Statistics).unwrap().succeeded = 1,
        |s| s.reads.get_mut(&SampleStage::Identity).unwrap().attempted = 0,
        |s| s.brokers.get_mut("broker-a").unwrap().source = StatsSource::OutsideRetryRoute,
        |s| s.brokers.get_mut("broker-b").unwrap().observed = 4,
        |s| s.brokers.get_mut("broker-b").unwrap().observed = usize::MAX,
        |s| s.source_skew = Some(Duration::MAX),
        |s| s.brokers.get_mut("broker-a").unwrap().source = StatsSource::Observed { elapsed: Duration::MAX },
        |s| {
            s.queues.pop();
        },
        |s| s.state = SampleState::Partial,
        |s| s.state = SampleState::Cancelled,
        |s| s.state = SampleState::Failed,
    ] {
        let mut sample = latest.clone();
        alter(&mut sample);
        let result = compare_queue_samples(&first, &sample);
        assert_eq!(result.latest.total_lag, None);
        no_global(&result);
        if matches!(sample.state, SampleState::Cancelled | SampleState::Failed) {
            no_changes(&result);
        }
    }
}

#[test]
fn huge_expected_ranges_and_untrusted_counters_do_not_expand_or_overflow() {
    let (mut first, mut latest) = pair();
    for sample in [&mut first, &mut latest] {
        for broker in sample.brokers.values_mut() {
            broker.expected = i32::MAX as u32;
        }
    }
    let result = compare_queue_samples(&first, &latest);
    assert_eq!(result.rows.len(), 10);
    assert_eq!(result.latest.expected_queues, Some(2 * i32::MAX as u64));
    assert_eq!(result.latest.total_lag, None);
    no_global(&result);

    for broker in latest.brokers.values_mut() {
        broker.observed = usize::MAX;
    }
    let result = compare_queue_samples(&first, &latest);
    assert_eq!(result.latest.observed_queues, None);
    assert!(result.reasons.contains(&LagBlocker::InvalidCoverage));
    no_global(&result);

    latest
        .queues
        .resize(MAX_CONSUMER_PROGRESS_ROWS + 1, first.queues[0].clone());
    let result = compare_queue_samples(&first, &latest);
    assert!(result.reasons.contains(&LagBlocker::LimitExceeded));
    no_global(&result);
}

#[test]
fn last_of_ten_thousand_queues_is_ranked_with_exact_wide_totals() {
    let (mut first, mut latest) = pair();
    first.elapsed = Duration::ZERO;
    latest.started_at = first.started_at + Duration::from_nanos(1);
    for sample in [&mut first, &mut latest] {
        sample.queues.clear();
        for (name, broker) in &mut sample.brokers {
            broker.source = StatsSource::Observed {
                elapsed: Duration::ZERO,
            };
            broker.expected = 5_000;
            broker.observed = 5_000;
            for queue_id in 0..5_000 {
                sample.queues.push(QueueEvidence {
                    broker_name: name.clone(),
                    queue_id,
                    broker_offset: Some(1),
                    commit: CommitEvidence::Recorded(1),
                    inflight: None,
                });
            }
        }
    }
    for point in &mut latest.queues {
        point.broker_offset = Some(u64::MAX - 1);
    }
    latest.queues.last_mut().unwrap().broker_offset = Some(u64::MAX);
    let result = compare_queue_samples(&first, &latest);
    let expected = 10_000 * (u128::from(u64::MAX) - 2) + 1;
    assert_eq!(result.latest.total_lag, Some(expected));
    assert_eq!(result.trend.unwrap().lag_delta, expected as i128);
    assert!(result.trend.unwrap().lag_per_second.is_finite());
    assert_eq!(result.trend.unwrap().change_ratio, None);
    let ranking = result.ranking.unwrap();
    assert_eq!(ranking.len(), 10_000);
    assert_eq!(ranking[0].broker_name, "broker-b");
    assert_eq!(ranking[0].queue_id, 4_999);
    assert!(ranking[1..].is_sorted());
}

#[test]
fn an_identity_change_is_not_evidence_of_a_reset() {
    let (first, mut latest) = pair();
    latest.route = Some(QueueRouteId(8));
    latest.queues[9].commit = CommitEvidence::Recorded(10);
    latest.queues[9].broker_offset = Some(11);
    let changed = compare_queue_samples(&first, &latest);
    assert!(changed.reasons.contains(&LagBlocker::RouteChanged));
    assert!(!changed.reasons.contains(&LagBlocker::BrokerRewind));
    assert!(!changed.reasons.contains(&LagBlocker::CommitRewind));
    assert_eq!(changed.latest.total_lag, Some(301));
    no_changes(&changed);
}

#[test]
fn impossible_read_counters_do_not_establish_coverage() {
    let (first, mut latest) = pair();
    latest.reads.insert(
        SampleStage::Commit,
        SampleReads {
            attempted: usize::MAX,
            succeeded: usize::MAX,
        },
    );
    latest.reads.insert(
        SampleStage::Maximum,
        SampleReads {
            attempted: 1,
            succeeded: 1,
        },
    );
    let result = compare_queue_samples(&first, &latest);
    assert!(result.reasons.contains(&LagBlocker::InvalidCoverage));
    assert_eq!(result.latest.total_lag, None);
    no_global(&result);
}

#[test]
fn falling_from_a_large_baseline_keeps_the_exact_negative_delta() {
    let (mut first, mut latest) = pair();
    for row in &mut first.queues {
        row.broker_offset = Some(u64::MAX);
        row.commit = CommitEvidence::Recorded(0);
    }
    first.reads.insert(
        SampleStage::Commit,
        SampleReads {
            attempted: 10,
            succeeded: 10,
        },
    );
    for row in &mut latest.queues {
        row.broker_offset = Some(u64::MAX);
        row.commit = CommitEvidence::Recorded(u64::MAX);
    }
    let result = compare_queue_samples(&first, &latest);
    assert_eq!(result.first.total_lag, Some(10 * u128::from(u64::MAX)));
    assert_eq!(result.latest.total_lag, Some(0));
    assert_eq!(result.trend.unwrap().lag_delta, -10 * i128::from(u64::MAX));
    assert_eq!(result.trend.unwrap().change_ratio, Some(-1.0));
    assert!(result.rows.values().all(|row| row.share.is_none()));
}

#[test]
fn failed_sources_do_not_create_zero_totals_or_synthetic_rows() {
    let (first, mut latest) = pair();
    latest.state = SampleState::Failed;
    latest.queues.clear();
    latest.source_skew = None;
    latest.failure_count = 2;
    latest.reads.get_mut(&SampleStage::Statistics).unwrap().succeeded = 0;
    for b in latest.brokers.values_mut() {
        b.source = StatsSource::Failed;
        b.observed = 0;
    }
    let result = compare_queue_samples(&first, &latest);
    assert_eq!(result.latest.observed_sources, 0);
    assert_eq!(result.latest.observed_lag, None);
    assert_eq!(result.latest.total_lag, None);
    assert!(result.latest.reasons.contains(&LagBlocker::Failed));
    assert!(result.rows.values().all(|r| r.latest.is_none()));
    no_changes(&result);

    let coverage = latest.brokers["broker-a"].clone();
    for index in 0..MAX_CONSUMER_OBSERVATION_TARGETS {
        latest.brokers.insert(format!("extra-{index}"), coverage.clone());
    }
    let result = compare_queue_samples(&first, &latest);
    assert!(result.reasons.contains(&LagBlocker::LimitExceeded));
    assert_eq!(result.rows.len(), 10);
    no_changes(&result);
}

#[test]
fn invalid_offset_details_survive_cleared_values_on_the_matching_queue() {
    let (first, latest) = pair();
    for (stage, maximum, commit) in [
        (SampleStage::Statistics, None, CommitEvidence::Recorded(3_240)),
        (SampleStage::Statistics, Some(3_840), CommitEvidence::Unknown),
        (SampleStage::Commit, Some(3_840), CommitEvidence::Unknown),
        (SampleStage::Maximum, None, CommitEvidence::Uncommitted),
    ] {
        let mut sample = latest.clone();
        sample.state = SampleState::Partial;
        sample.queues[9].broker_offset = maximum;
        sample.queues[9].commit = commit;
        sample.failure_count = 1;
        sample.failures.push(SampleFailure {
            stage,
            broker_name: Some("broker-b".into()),
            queue_id: Some(4),
            kind: SampleFailureKind::InvalidOffset,
        });
        let result = compare_queue_samples(&first, &sample);
        let b = row(&result, "broker-b", 4);
        assert!(b.reasons.contains(&LagBlocker::InvalidOffset));
        assert!(!b.reasons.contains(&LagBlocker::UnknownOffset));
        assert_eq!(
            b.reasons.contains(&LagBlocker::Uncommitted),
            commit == CommitEvidence::Uncommitted
        );
        assert!(result.latest.reasons.contains(&LagBlocker::InvalidOffset));
        assert!(!result.first.reasons.contains(&LagBlocker::InvalidOffset));
        assert_eq!(result.latest.observed_lag, Some(300));
        assert_eq!(row(&result, "broker-a", 4).trend.unwrap().lag_per_second, -60.0);
        no_global(&result);
    }
}

#[test]
fn invalid_offset_requires_retained_evidence_for_the_exact_broker_and_queue() {
    use crate::core::query::MAX_ADMIN_SOURCE_FAILURES;
    let (first, mut latest) = pair();
    latest.state = SampleState::Partial;
    latest.queues[4].broker_offset = None;
    latest.queues[9].broker_offset = None;
    let invalid = SampleFailure {
        stage: SampleStage::Statistics,
        broker_name: Some("broker-b".into()),
        queue_id: Some(4),
        kind: SampleFailureKind::InvalidOffset,
    };
    latest.failures = vec![
        SampleFailure {
            queue_id: None,
            ..invalid.clone()
        },
        SampleFailure {
            queue_id: Some(3),
            ..invalid.clone()
        },
        SampleFailure {
            broker_name: None,
            ..invalid.clone()
        },
        SampleFailure {
            kind: SampleFailureKind::Timeout,
            ..invalid.clone()
        },
        SampleFailure {
            stage: SampleStage::Commit,
            ..invalid.clone()
        },
        SampleFailure {
            stage: SampleStage::Identity,
            ..invalid.clone()
        },
    ];
    latest
        .failures
        .resize(MAX_ADMIN_SOURCE_FAILURES, latest.failures[0].clone());
    latest.failure_count = MAX_ADMIN_SOURCE_FAILURES + 1;
    let capped = compare_queue_samples(&first, &latest);
    assert!(!capped.latest.reasons.contains(&LagBlocker::InvalidOffset));
    assert!(row(&capped, "broker-b", 4).reasons.contains(&LagBlocker::UnknownOffset));
    latest.failures.push(invalid);
    assert_eq!(compare_queue_samples(&first, &latest), capped);
    latest.failures.swap(0, MAX_ADMIN_SOURCE_FAILURES);
    let matched = compare_queue_samples(&first, &latest);
    let a = row(&matched, "broker-a", 4);
    assert!(a.reasons.contains(&LagBlocker::UnknownOffset));
    assert!(!a.reasons.contains(&LagBlocker::InvalidOffset));
    assert!(row(&matched, "broker-b", 4)
        .reasons
        .contains(&LagBlocker::InvalidOffset));
}

#[test]
fn offline_snapshot_alignment_never_infers_a_monotonic_clock() {
    let (first, mut latest) = pair();
    latest.started_at = first.started_at;
    let result = align_queue_snapshots(&first, &latest);
    assert!(result.allows_deltas() && result.interval.is_none() && result.trend.is_none());
    assert!(result.rows.values().all(|r| r.trend.is_none()));
    assert_eq!(result.latest.total_lag, Some(900));
    latest.queues[9].commit = CommitEvidence::Recorded(3100);
    assert!(!align_queue_snapshots(&first, &latest).allows_deltas());
}
