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
use rocketmq_admin_core::core::consumer::{ConsumerLagRow, QueryConsumerLagResult};
use rocketmq_admin_core::core::query::{AdminQueryFailureCode, AdminQueryResult, AdminQuerySource, AdminSourceFailure};

pub(super) fn fixture() -> Scope {
    Scope {
        cluster: "east".to_owned(),
        masters: [("a", "only-a"), ("b", "only-b")]
            .into_iter()
            .map(|(n, v)| (n.to_owned(), v.to_owned()))
            .collect(),
        without_master: Default::default(),
        remaining: 100,
        now_millis: 1_700_000_000_000,
        health: crate::next::reads::HealthInventory::Registered,
        source: crate::next::reads::Source::Live,
        truncated: false,
    }
}

#[test]
fn ranks_whole_topics_descending_and_breaks_ties_by_name() {
    let rows = [
        ("z", 4),
        ("b", 3),
        ("b", 4),
        ("a", 4),
        ("c", 0),
        ("d", 5),
        ("%RETRY%g", 9),
    ];
    let (selected, skipped) = rank(rows).unwrap();
    assert_eq!(selected, ["b", "d", "a"]);
    assert_eq!(skipped, ["z", "c"]);
    assert!(rank([("a", u64::MAX), ("a", 1)]).is_none());
}

#[test]
fn coverage_uses_reply_keys_even_when_failure_details_are_capped() {
    let scope = fixture();
    let read = AdminQueryResult::complete(BTreeMap::from([("a".to_owned(), false)]));
    let c = coverage::keyed(&scope.masters, &read);
    assert_eq!(c.expected, Some(2));
    assert_eq!(c.answered, 1);
    assert_eq!(c.unanswered().get("b"), Some(&GapReason::Unreachable));
    let mut partial = read;
    partial.partial = true;
    partial.source_failures.push(AdminSourceFailure::new(
        AdminQuerySource::ConsumerConnection,
        AdminQueryFailureCode::PermissionDenied,
        false,
        "b",
    ));
    let c = coverage::keyed(&scope.masters, &partial);
    assert_eq!(c.unanswered().get("b"), Some(&GapReason::PermissionDenied));
    assert!(!c.is_complete());
}

#[test]
fn a_wholly_failed_read_lists_all_affected_brokers_without_endpoints() {
    let scope = fixture();
    let c = coverage::failed(&scope.masters, GapReason::Timeout);
    assert_eq!(c.expected, Some(2));
    assert_eq!(c.answered, 0);
    assert_eq!(
        c.unanswered().keys().map(String::as_str).collect::<Vec<_>>(),
        ["a", "b"]
    );
    assert!(!format!("{c:?}").contains("only-"));
}

pub(super) fn sample(broker: &str, count: i32, lag: i64, last: i64) -> QueryConsumerLagResult {
    let rows = (0..count)
        .map(|queue_id| ConsumerLagRow {
            topic: "Orders".to_owned(),
            broker_name: broker.to_owned(),
            queue_id,
            broker_offset: lag,
            consumer_offset: 0,
            lag,
            inflight: 0,
            last_timestamp: last,
            client_ip: None,
        })
        .collect();
    QueryConsumerLagResult {
        rows,
        total_lag: lag * i64::from(count),
        consume_tps: 0.5,
        inflight_total: 0,
    }
}

#[test]
fn per_topic_rates_and_delay_use_every_queue_before_display_limits() {
    let scope = fixture();
    let parts = BTreeMap::from([
        ("a".into(), sample("a", 11, 250, scope.now_millis - 10)),
        ("b".into(), sample("b", 1, 5, scope.now_millis - 600_000)),
    ]);
    let (lag, delayed) = lag::summarize(&scope, "g", "Orders", parts).unwrap();
    assert_eq!(lag.queues.worst_queues.len(), 10);
    assert_eq!(lag.queues.queue_count, 12);
    assert_eq!(lag.total_lag, 2_755);
    assert_eq!(lag.delay.consume_delay_ms, Some(10));
    assert_eq!(lag.consume_tps, 1.0);
    assert_eq!(delayed, BTreeSet::from(["b".to_owned()]));
}

#[test]
fn incomplete_or_invalid_rates_do_not_turn_into_zero_throughput() {
    let scope = fixture();
    let mut part = sample("a", 1, 2_000, 0);
    part.consume_tps = -1.0;
    let (lag, delayed) = lag::summarize(&scope, "g", "Orders", BTreeMap::from([("a".into(), part)])).unwrap();
    assert!(lag.consume_tps < 0.0);
    assert!(lag.delay.consume_delay_ms.is_none());
    assert!(delayed.is_empty());
    assert!(
        lag::summarize(
            &scope,
            "g",
            "Orders",
            BTreeMap::from([
                ("a".into(), sample("a", 1, i64::MAX, 0)),
                ("b".into(), sample("b", 1, 1, 0)),
            ])
        )
        .is_none()
    );
}

#[test]
fn large_inventories_keep_every_missing_name_without_repeating_calls() {
    use rocketmq_admin_core::core::AdminError;
    use rocketmq_admin_core::core::query::MAX_ADMIN_SOURCE_FAILURES;
    let n = MAX_ADMIN_SOURCE_FAILURES * 2 + 1;
    let masters = (0..n)
        .map(|i| (format!("broker-{i:02}"), format!("address-{i}")))
        .collect();
    let mut sources = coverage::Aggregate::default();
    let mut visited = BTreeSet::new();
    for (index, pins) in coverage::batches(&masters).enumerate() {
        assert!(pins.len() <= MAX_ADMIN_SOURCE_FAILURES);
        for name in pins.keys() {
            assert!(visited.insert(name.clone()));
        }
        let reply = if index < 2 {
            Err(AdminError::unavailable("stats", "endpoint must not be published"))
        } else {
            Ok(AdminQueryResult::complete(()))
        };
        sources.note(&pins, reply);
    }
    let coverage = sources.finish(false);
    assert_eq!(visited.len(), n);
    assert_eq!((coverage.expected, coverage.answered), (Some(n), 1));
    assert_eq!(coverage.unanswered().len(), n - 1);
    assert!(!coverage.is_complete());
}

#[test]
fn invalid_and_over_budget_requests_fail_before_any_collection() {
    let mut scope = fixture();
    scope.masters = BTreeMap::from([
        ("broker-a".into(), "broker-a.example:10911".into()),
        ("broker-b".into(), "broker-b.example:10911".into()),
    ]);
    assert!(validate(&scope, "readers", Some("Orders")).is_ok());
    assert!(matches!(
        validate(&scope, "readers", Some("Orders/stats")),
        Err(Error::Usage(_))
    ));
    assert!(matches!(validate(&scope, "readers/x", None), Err(Error::Usage(_))));
    scope.remaining = 11;
    assert!(matches!(
        validate(&scope, "readers", Some("Orders")),
        Err(Error::Budget)
    ));
    assert!(validate(&scope, "readers", None).is_ok());
    scope.masters.insert("broker-b".into(), "broker-a.example:10911".into());
    assert!(matches!(validate(&scope, "readers", None), Err(Error::Unavailable(_))));
}
