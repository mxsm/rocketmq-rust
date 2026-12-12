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

use super::*;
use crate::test_support;

fn options() -> MonitorOptions {
    MonitorOptions {
        rounds: 90,
        interval_millis: 5000,
        max_events: 1024,
        lag: true,
        running_info: true,
    }
}

fn lag<'a>(round: u32, group: &'a str, topic: &'a str, total: i64) -> MonitoringProgress<'a> {
    MonitoringProgress::UndoneMsgs {
        round,
        consumer_group: group,
        topic,
        undone_msgs_total: total,
        undone_msgs_single_mq: total / 2,
        undone_msgs_delay_time_millis: None,
    }
}

fn info(round: u32, group: &str) -> MonitoringProgress<'_> {
    MonitoringProgress::ConsumerRunningInfo {
        round,
        consumer_group: group,
        client_count: 3,
        subscription_consistent: Some(false),
    }
}

fn end(round: u32) -> MonitoringProgress<'static> {
    MonitoringProgress::EndRound {
        round,
        elapsed_millis: 12,
        groups_scanned: 1,
        events_emitted: 2,
    }
}

#[test]
fn joins_both_orders_and_replaces_duplicate_samples_without_inventing_deltas() {
    let mut history = History::new(options());
    history.record(info(1, "a"));
    history.record(lag(1, "a", "orders", 9000));
    history.record(lag(1, "a", "orders", 1344));
    history.record(lag(1, "a", "other", 0));
    history.record(end(1));
    history.record(lag(2, "a", "orders", 1248));
    history.record(info(2, "a"));
    history.record(end(2));
    history.record(end(2));
    let snap = history.snapshot();
    assert_eq!(snap.rounds.len(), 2);
    assert_eq!(snap.series.len(), 2);
    assert_eq!(snap.series[0].peak, Some(1344));
    assert_eq!(snap.series[0].delta, Some(-96));
    assert_eq!(snap.series[1].peak, Some(0));
    assert_eq!(snap.series[1].delta, None);
    assert_eq!(snap.series[1].lag, Reading::Missing);
    assert_eq!(
        snap.series[0].lag,
        Reading::Value(Lag {
            total: 1248,
            single: 624,
            delay_millis: None
        })
    );
    for series in &snap.series {
        assert_eq!(
            series.clients,
            Reading::Value(Clients {
                count: 3,
                consistent: Some(false)
            })
        );
    }
    history.record(lag(4, "a", "orders", 0));
    history.record(end(4));
    assert_eq!(history.snapshot().series[0].delta, None);
    history.record(lag(3, "a", "orders", i64::MAX));
    history.record(lag(4, "a", "orders", i64::MIN));
    let series = &history.snapshot().series[0];
    assert_eq!(series.delta, Some(i128::from(i64::MIN) - i128::from(i64::MAX)));
}

#[test]
fn errors_and_sampling_switches_keep_distinct_scopes() {
    let mut history = History::new(options());
    history.record(lag(1, "a", "t", 0));
    history.record(lag(1, "b", "t", 3));
    history.record(MonitoringProgress::Error {
        round: 1,
        consumer_group: Some("a"),
        operation: "consumerRunningInfo",
    });
    history.record(end(1));
    let snap = history.snapshot();
    assert_eq!(snap.series[0].clients, Reading::Failed);
    assert_eq!(snap.series[0].peak, Some(0));
    assert_eq!(snap.series[1].clients, Reading::Missing);
    history.record(MonitoringProgress::Error {
        round: 2,
        consumer_group: Some("a"),
        operation: "examineConsumeStats",
    });
    history.record(end(2));
    let snap = history.snapshot();
    assert_eq!(snap.series[0].lag, Reading::Failed);
    assert_eq!(snap.series[1].lag, Reading::Missing);
    history.record(MonitoringProgress::Error {
        round: 3,
        consumer_group: None,
        operation: "fetchAllTopicList",
    });
    history.record(end(3));
    assert!(history
        .snapshot()
        .series
        .iter()
        .all(|series| series.lag == Reading::Failed && series.clients == Reading::Failed));
    let mut disabled = History::new(MonitorOptions {
        running_info: false,
        ..options()
    });
    disabled.record(lag(1, "a", "t", 0));
    assert_eq!(disabled.snapshot().series[0].clients, Reading::Disabled);
    let mut no_lag = History::new(MonitorOptions {
        lag: false,
        ..options()
    });
    no_lag.record(info(1, "a"));
    no_lag.record(end(1));
    assert!(no_lag.series.is_empty());
    assert_eq!(no_lag.confirmed, 1);
}

#[test]
fn first_64_series_and_only_last_60_rounds_survive_even_a_huge_jump() {
    let mut history = History::new(options());
    for round in 1..=61 {
        for i in 0..70 {
            let group = format!("g{i}");
            history.record(info(round, &group));
            history.record(lag(round, &group, "orders", 100 - i64::from(round)));
        }
        history.record(end(round));
    }
    let snap = history.snapshot();
    assert!(snap.limited);
    assert_eq!(snap.series.len(), 64);
    assert_eq!(snap.series[0].group.as_ref(), "g0");
    assert_eq!(snap.series[63].group.as_ref(), "g63");
    assert_eq!(snap.series[0].peak, Some(98));
    assert_eq!(snap.rounds.len(), 60);
    assert!(snap.rounds.iter().all(|r| r.groups.len() <= 64));
    assert_eq!(snap.rounds.iter().map(|r| r.samples.len()).sum::<usize>(), 3840);
    history.record(end(u32::MAX));
    history.record(lag(1, "g0", "orders", 7));
    let snap = history.snapshot();
    assert!(snap.rounds.len() <= 60);
    assert_eq!(snap.confirmed, u32::MAX);
    assert_eq!(snap.series[0].peak, None);
}

#[test]
fn group_staging_is_bounded_and_gives_known_series_priority() {
    let mut history = History::new(options());
    history.record(lag(1, "tracked", "t", 9));
    for i in 0..80 {
        history.record(info(1, &format!("other-{i}")));
    }
    history.record(info(1, "tracked"));
    history.record(end(1));
    let snap = history.snapshot();
    assert_eq!(snap.rounds[0].groups.len(), 64);
    assert_eq!(snap.series.len(), 1);
    assert!(matches!(snap.series[0].clients, Reading::Value(_)));
    assert!(snap.status().contains("64-group limit"));
    assert!(!snap.status().contains("64-series limit"));
}

#[test]
fn completion_bytes_include_the_window_and_spare_vector_capacity() {
    use crate::view_model::CommandResultViewModel;
    use crate::view_model::TableMetrics;

    let mut result = CommandResultViewModel::consumer_monitoring("Monitor", &test_support::monitoring(), options());
    let CommandResultViewModel::Table(table) = &mut result else {
        panic!("expected table")
    };
    let Some(TableMetrics::Monitoring(history)) = &mut table.metrics else {
        panic!("expected monitoring data")
    };
    let history = Arc::make_mut(history);
    history.series.reserve(12);
    let names = history.series[0].group.len() + history.series[0].topic.len();
    let mut bytes = size_of_val(history)
        + names
        + history.series.capacity() * size_of::<Series>()
        + history.rounds.capacity() * size_of::<Arc<Round>>();
    for round in &history.rounds {
        bytes += size_of::<Round>() + round.samples.capacity() * size_of::<Option<Lag>>();
    }
    let metrics = table.metrics.take().unwrap();
    let plain = CommandResultViewModel::Table(table.clone()).retained_bytes();
    table.metrics = Some(metrics);
    assert_eq!(result.retained_bytes() - plain, bytes);
}

#[test]
fn terminal_replay_uses_core_totals_and_distinguishes_exact_capacity_from_truncation() {
    let mut result = test_support::monitoring();
    let options = MonitorOptions {
        rounds: 2,
        max_events: result.events.len(),
        ..options()
    };
    let full = History::from_result(options, &result);
    assert_eq!(full.rounds.len(), 2);
    assert_eq!(full.series[0].delta, Some(-96));
    assert_eq!(full.status(), "2/2 rounds completed");
    result.events.truncate(3);
    result.truncated = true;
    let cut = History::from_result(options, &result);
    assert_eq!(cut.confirmed, 1);
    assert_eq!(cut.series[0].lag, Reading::Truncated);
    assert_eq!(cut.series[0].delta, None);
    assert_eq!(cut.status(), "2/2 rounds completed · truncated");
    result.rounds_completed = u32::MAX;
    let jump = History::from_result(options, &result);
    assert_eq!(jump.series[0].peak, None);
    assert!(jump.rounds.len() <= 60);
}
