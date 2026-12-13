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

//! Virtual clock schedules and full-window trend evidence.
use super::queue_lag_tests::sample;
use super::*;
use std::time::{Duration, Instant};

fn plan(rounds: usize) -> LagWatchPlan {
    LagWatchPlan::try_new(rounds, Duration::from_secs(10)).unwrap()
}

#[test]
fn watch_virtual_slots_are_absolute_and_all_costs_are_bounded() {
    let plan = plan(6);
    assert_eq!(
        (0..=6)
            .filter_map(|i| plan.scheduled(i).map(|t| t.as_secs()))
            .collect::<Vec<_>>(),
        [0, 10, 20, 30, 40, 50]
    );
    assert_eq!(plan.budget(), Duration::from_secs(58));
    assert!(plan.missed(1, Duration::from_secs(11)));
    assert!(!plan.missed(2, Duration::from_secs(11)));
    assert!(!plan.missed(1, Duration::from_secs(10)));
    for (rounds, seconds) in [(1, 1), (61, 1), (2, 0), (2, 61), (11, 60), (60, 11)] {
        assert!(LagWatchPlan::try_new(rounds, Duration::from_secs(seconds)).is_err());
    }
    for (rounds, seconds) in [(2, 1), (60, 10), (10, 60)] {
        assert!(LagWatchPlan::try_new(rounds, Duration::from_secs(seconds)).is_ok());
    }
    assert!(LagWatchPlan::try_new(2, Duration::from_millis(1500)).is_err());
}

fn reading(start: Instant, i: usize) -> QueueSample {
    let mut point = sample(start + Duration::from_secs(i as u64 * 10), false);
    for row in &mut point.queues {
        if row.queue_id != 4 {
            continue;
        }
        let lag = if row.broker_name == "broker-a" {
            [900, 300, 260, 220, 160, 120][i]
        } else {
            [100, 600, 650, 700, 770, 820][i]
        };
        let commit = 10_000 + i as u64 * 1000;
        row.broker_offset = Some(commit + lag);
        row.commit = CommitEvidence::Recorded(commit);
    }
    point
}

#[test]
fn watch_scene_eight_compares_every_queue_and_each_actual_interval() {
    let start = Instant::now();
    let mut watch = LagWatch::new(plan(6), reading(start, 0).selection);
    for (i, total) in [1000, 900, 910, 920, 930, 940].into_iter().enumerate() {
        let point = watch.push(Some(reading(start, i))).unwrap();
        assert_eq!(point.total_lag, Some(total));
        assert!(point.gap.is_none());
    }
    assert!(watch.push(None).is_err());
    let result = watch.summary();
    assert_eq!(result.trend, Some(WatchTrend::Mixed));
    assert_eq!(result.lag_delta, Some(-60));
    assert_eq!(result.rows.len(), 2);
    let a = &result.rows[0];
    let b = &result.rows[1];
    assert_eq!(
        (a.key.broker_name.as_str(), a.key.queue_id, a.lag_delta, a.trend),
        ("broker-a", 4, Some(-780), Some(WatchTrend::Recovering))
    );
    assert_eq!(
        (b.key.broker_name.as_str(), b.key.queue_id, b.lag_delta, b.trend),
        ("broker-b", 4, Some(720), Some(WatchTrend::Rising))
    );
    assert_eq!(b.values, [100, 600, 650, 700, 770, 820].map(Some));
    assert!(b.grew_every_interval && !a.grew_every_interval);
}

#[test]
fn watch_never_bridges_gaps_rewinds_or_identity_changes() {
    let start = Instant::now();
    for expected in [
        WatchGap::MissedSlot,
        WatchGap::OffsetRewind,
        WatchGap::RouteChanged,
        WatchGap::Incomplete,
        WatchGap::InvalidTiming,
    ] {
        let mut watch = LagWatch::new(plan(3), reading(start, 0).selection);
        watch.push(Some(reading(start, 0))).unwrap();
        let mut next = reading(start, 1);
        match expected {
            WatchGap::OffsetRewind => next.queues[9].commit = CommitEvidence::Recorded(9000),
            WatchGap::RouteChanged => next.route = Some(QueueRouteId(9)),
            WatchGap::Incomplete => next.truncated = true,
            WatchGap::InvalidTiming => next.started_at = start,
            _ => {}
        }
        let point = watch.push((expected != WatchGap::MissedSlot).then_some(next)).unwrap();
        assert_eq!(point.gap, Some(expected));
        assert!(point.lag_delta.is_none());
        let last = watch.push(Some(reading(start, 2))).unwrap();
        if expected == WatchGap::MissedSlot {
            assert_eq!(last.gap, Some(WatchGap::MissingBaseline));
        }
        let result = watch.summary();
        assert!(result.lag_delta.is_none() && result.trend.is_none());
        assert!(result
            .rows
            .iter()
            .all(|row| row.trend.is_none() && !row.grew_every_interval));
    }
}

#[test]
fn watch_flat_interval_prevents_a_persistent_growth_claim() {
    let start = Instant::now();
    let baseline = reading(start, 0);
    let mut watch = LagWatch::new(plan(3), baseline.selection.clone());
    let mut other = baseline.clone();
    other.selection = QueueSampleRequest::try_new("other", "order-service", "OrderCreated", 10_000).unwrap();
    assert!(watch.push(Some(other)).is_err());
    watch.push(Some(baseline.clone())).unwrap();
    watch
        .push(Some(QueueSample {
            started_at: start + Duration::from_secs(10),
            ..baseline
        }))
        .unwrap();
    watch.push(Some(reading(start, 2))).unwrap();
    let result = watch.summary();
    assert!(result.rows.iter().all(|r| !r.grew_every_interval));
}

#[test]
fn watch_recovers_queues_absent_from_the_first_snapshot_without_filling_a_gap() {
    let start = Instant::now();
    let mut first = reading(start, 0);
    first.state = SampleState::Partial;
    first.queues.pop();
    first.brokers.get_mut("broker-b").unwrap().observed -= 1;
    let mut watch = LagWatch::new(plan(3), first.selection.clone());
    assert_eq!(watch.push(Some(first)).unwrap().observed_lag, Some(900));
    assert!(watch.push(Some(reading(start, 1))).unwrap().lag_delta.is_none());
    assert_eq!(watch.push(Some(reading(start, 2))).unwrap().lag_delta, Some(10));
    let summary = watch.summary();
    let b = summary
        .rows
        .iter()
        .find(|row| row.key.broker_name == "broker-b")
        .unwrap();
    assert_eq!(b.values, [None, Some(600), Some(650)]);
    assert!(b.trend.is_none() && !b.grew_every_interval);
}
