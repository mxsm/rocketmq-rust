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

use rocketmq_admin_core::core::consumer::GroupConfigSummary;
use rocketmq_admin_core::core::consumer_observation::{ConsumerProgressQueueRow, ConsumerProgressState};
use rocketmq_admin_core::core::query::{AdminQueryFailureCode, AdminQuerySource, AdminSourceFailure};

use super::*;
use crate::next::diagnosis::loopback::with_group;
use crate::next::reads::Source;

fn scope() -> Scope {
    Scope {
        cluster: "East".into(),
        masters: [("a".into(), "a:1000".into()), ("b".into(), "b:1000".into())].into(),
        without_master: Default::default(),
        remaining: 6,
        now_millis: 1,
        health: crate::next::reads::HealthInventory::Registered,
        source: Source::Live,
        truncated: false,
    }
}

fn topics(names: &[&str]) -> GroupConfigSummary {
    GroupConfigSummary {
        topics: Some(names.iter().map(|s| s.to_string()).collect()),
        ..GroupConfigSummary::default()
    }
}

#[test]
fn live_sets_override_configuration_and_partial_sets_are_never_treated_as_empty() {
    let mut links = clients::Connections::default();
    links.clients.insert("two".into(), "a".into());
    links.clients.insert("one".into(), "b".into());
    links.subscriptions = ["Sales", "Audit", "%RETRY%orders", "%DLQ%orders"]
        .map(String::from)
        .into();
    let row = membership(&scope(), "orders", &GroupConfigTables::new(), links);
    assert_eq!(row.fields["clients"], Cell::List(vec!["one".into(), "two".into()]));
    assert_eq!(
        row.fields["subscriptions"],
        Cell::List(vec!["Audit".into(), "Sales".into()])
    );

    let mut missing = clients::Connections::default();
    missing.clients.insert("one".into(), "b".into());
    missing.subscriptions.insert("Audit".into());
    missing.partial = true;
    let row = membership(&scope(), "orders", &GroupConfigTables::new(), missing);
    assert_eq!(row.fields["clients"], Cell::Unknown);
    assert_eq!(row.fields["subscriptions"], Cell::Unknown);
}

#[test]
fn idle_subscriptions_require_complete_tables_and_distinguish_absence_from_missing_data() {
    fn idle(tables: &GroupConfigTables) -> Record {
        membership(&scope(), "orders", tables, clients::Connections::default())
    }
    let mut tables = GroupConfigTables::new();
    tables.insert(
        "a".into(),
        [("orders".into(), topics(&["Orders", "%DLQ%orders"]))].into(),
    );
    assert_eq!(idle(&tables).fields["subscriptions"], Cell::Unknown);
    assert_eq!(
        configuration("orders", "b", &tables).fields["configured"],
        Cell::Unknown
    );
    tables.insert("b".into(), BTreeMap::new());
    assert_eq!(
        configuration("orders", "b", &tables).fields["configured"],
        Cell::Bool(false)
    );
    assert_eq!(idle(&tables).fields["subscriptions"], Cell::List(vec!["Orders".into()]));
    let b = tables.get_mut("b").unwrap();
    b.insert("orders".into(), GroupConfigSummary::default());
    assert_eq!(idle(&tables).fields["subscriptions"], Cell::Unknown);
    tables
        .get_mut("b")
        .unwrap()
        .insert("orders".into(), topics(&["Audit", "Orders"]));
    assert_eq!(
        idle(&tables).fields["subscriptions"],
        Cell::List(vec!["Audit".into(), "Orders".into()])
    );
    tables.get_mut("a").unwrap().insert("orders".into(), topics(&[]));
    tables.get_mut("b").unwrap().insert("orders".into(), topics(&[]));
    let row = idle(&tables);
    assert_eq!(row.fields["clients"], Cell::List(vec![]));
    assert_eq!(row.fields["subscriptions"], Cell::List(vec![]));
}

fn progress() -> AdminQueryResult<QueryConsumerProgressResult> {
    let queue = |name: &str, queue_id, lag: u64| ConsumerProgressQueueRow {
        topic: "Orders".into(),
        broker_name: name.into(),
        queue_id,
        broker_offset: i64::try_from(lag).unwrap(),
        consumer_offset: 0,
        pull_offset: 0,
        lag,
        inflight: 0,
        last_timestamp: 1,
    };
    AdminQueryResult::complete(QueryConsumerProgressResult {
        consumer_group: "orders".into(),
        state: ConsumerProgressState::Observed,
        topic_count: 1,
        queue_count: 3,
        total_lag: 10,
        max_queue_lag: 7,
        total_inflight: 0,
        consume_tps: 1.0,
        queues: vec![queue("a", 0, 3), queue("a", 1, 7), queue("b", 0, 0)],
        truncated: false,
    })
}

#[test]
fn lag_needs_complete_nonoverflowing_queue_evidence_per_broker() {
    let lag = |sample| lag_by_broker(&scope(), "orders", sample);
    let all = lag(progress());
    assert_eq!(all["a"], Some(10));
    assert_eq!(all["b"], Some(0));

    let mut data = progress();
    data.data.queues[0].lag = u64::MAX;
    let overflow = lag(data);
    assert_eq!(overflow["a"], None);
    assert_eq!(overflow["b"], Some(0));

    let mut data = progress();
    data.data.queues.pop();
    data.data.queue_count -= 1;
    assert!(!lag(data.clone()).contains_key("b"));
    data.data.truncated = true;
    assert!(lag(data).is_empty());

    let mut data = progress();
    data.partial = true;
    assert!(lag(data.clone()).is_empty());
    data.source_failures.push(AdminSourceFailure::new(
        AdminQuerySource::ConsumerStatistics,
        AdminQueryFailureCode::Timeout,
        true,
        "b",
    ));
    assert_eq!(lag(data.clone()), BTreeMap::from([("a".into(), Some(10))]));
    data.warnings.push(SOURCE_FAILURE_OVERFLOW_WARNING.into());
    assert!(lag(data).is_empty());
}

#[tokio::test]
async fn config_facet_reads_only_tables_and_full_diff_reserves_all_three_batches() {
    with_group(async |session, scope| {
        scope.remaining = 2;
        assert!(matches!(
            observe(session, scope, "order-service", false).await,
            Err(Error::Budget)
        ));
        assert_eq!(scope.remaining, 2);
        let rows = observe(session, scope, "order-service", true).await.unwrap();
        assert_eq!(scope.remaining, 0);
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].fields["consume_enabled"], Cell::Bool(true));
        assert_eq!(rows[1].fields["consume_enabled"], Cell::Bool(false));
        assert!(rows.iter().all(|row| !row.fields.contains_key("lag")));

        scope.remaining = 6;
        let rows = observe(session, scope, "order-service", false).await.unwrap();
        assert_eq!(scope.remaining, 0);
        assert_eq!(rows.len(), 3);
        assert_eq!(rows[0].fields["lag"], Cell::Unsigned(500));
        assert_eq!(rows[1].fields["lag"], Cell::Unsigned(44_000));
        assert_eq!(rows[2].fields["clients"], Cell::List(vec!["consumer-0".into()]));

        scope.remaining = 6;
        assert!(matches!(
            observe(session, scope, "absent", false).await,
            Err(Error::Missing(_))
        ));
        assert_eq!(scope.remaining, 4);
    })
    .await;
}
