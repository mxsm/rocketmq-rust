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

fn rows(values: &[(&'static str, Cell)]) -> Fields {
    let mut row = Record::new("group/check").broker("a");
    for (name, value) in values {
        row.set(name, value.clone());
    }
    Fields::from_rows(vec![row])
}

#[test]
fn field_by_field_preserves_numeric_precision_and_known_nulls() {
    let left = rows(&[
        ("consume_enabled", true.into()),
        ("offset", (u64::MAX - 1).into()),
        ("owner", Cell::Null),
    ]);
    let right = rows(&[
        ("owner", Cell::Null),
        ("offset", u64::MAX.into()),
        ("consume_enabled", false.into()),
    ]);
    let result = Comparison::new(&left, &right);
    assert_eq!(result.exit(), 1);
    assert_eq!(result.rows.len(), 3);
    let row = &result.rows[1];
    assert_eq!(row.key.field, "offset");
    assert_eq!(row.key.broker.as_deref(), Some("a"));
    assert_eq!(row.before, Cell::Unsigned(u64::MAX - 1));
    assert_eq!(row.after, Cell::Unsigned(u64::MAX));
    assert_eq!(row.status, Status::Changed);
    assert_eq!(result.rows[2].status, Status::Same);
}

#[test]
fn physical_message_ids_are_replaced_by_verified_logical_addresses() {
    let id = "msg/7F00000100002A9F0000000000000001".parse().unwrap();
    let logical = "msg/Orders@a:2#42";
    let result = Fields::from_rows(vec![Record::new(logical)]);
    assert_eq!(result.display_address(&id), logical);
    assert!(!Fields::default().display_address(&id).contains("7F000001"));
}

#[test]
fn clients_and_subscriptions_are_sets_not_connection_counts_or_reply_order() {
    let list = |s: &str| Cell::List(s.split_whitespace().map(str::to_owned).collect());
    let left = rows(&[("clients", list("b a b")), ("subscriptions", list("T2 T1"))]);
    let reordered = rows(&[("clients", list("a b")), ("subscriptions", list("T1 T2"))]);
    assert_eq!(Comparison::new(&left, &reordered).exit(), 0);
    let right = rows(&[("clients", list("b c")), ("subscriptions", list("T3 T2"))]);
    let result = Comparison::new(&left, &right);
    assert_eq!(result.exit(), 1);
    assert_eq!(result.rows[0].added, ["c"]);
    assert_eq!(result.rows[0].removed, ["a"]);
    assert_eq!(result.rows[1].added, ["T3"]);
    assert_eq!(result.rows[1].removed, ["T1"]);
}

#[test]
fn unknown_or_missing_beats_differences_and_never_equals_unknown() {
    let left = rows(&[("lag", 1.into()), ("clients", Cell::Unknown), ("offset", 0.into())]);
    let right = rows(&[("lag", 2.into()), ("clients", Cell::Unknown)]);
    for result in [Comparison::new(&left, &right), Comparison::new(&right, &left)] {
        assert_eq!(result.exit(), 70);
        assert_eq!(result.rows.iter().filter(|r| r.status == Status::Unknown).count(), 2);
        assert_eq!(result.rows[1].status, Status::Changed);
    }
    assert_eq!(Comparison::new(&left, &left).exit(), 70);
}

#[test]
fn a_confirmed_absence_is_a_difference_but_a_failed_read_still_proves_nothing() {
    let mut row = Record::new("group/check").broker("a");
    row.set("configured", true);
    row.set("retry_max_times", 16);
    row.set("lag", 5);
    let present = Fields::from_rows(vec![row]);
    let absent = Fields::absent("Consumer group not found.");
    for (left, right, before, after) in [(&present, &absent, true, false), (&absent, &present, false, true)] {
        let result = Comparison::new(left, right);
        assert_eq!(result.exit(), 1);
        assert_eq!(result.rows[0].key.field, "exists");
        assert_eq!(result.rows[0].before, Cell::Bool(before));
        assert_eq!(result.rows[0].after, Cell::Bool(after));
        assert_eq!(result.rows[1].key.field, "configured");
        assert!(result.rows.iter().all(|row| row.status == Status::Changed));
        assert!(
            result.rows[2..]
                .iter()
                .all(|row| { *(if after { &row.before } else { &row.after }) == Cell::Null })
        );
    }
    let unknown = rows(&[("lag", Cell::Unknown)]);
    assert_eq!(Comparison::new(&unknown, &absent).exit(), 70);
    let failed = Comparison::new(&Fields::default(), &absent);
    assert_eq!((failed.exit(), &failed.rows[0].before), (70, &Cell::Unknown));

    // The deletion happened between the last two rounds that could be read.
    let mut changes = Comparison::new(&present, &absent);
    changes.step((1000, &present), (2000, &Fields::default())).unwrap();
    assert!(changes.pending());
    changes.step((3000, &present), (4000, &absent)).unwrap();
    assert!(!changes.pending());
    assert_eq!(changes.rows[0].between.as_ref().unwrap().to, stamp(4000).unwrap());
}

#[test]
fn time_windows_track_each_field_separately_and_skip_missing_history() {
    let point = |lag: i64, flag: Cell| rows(&[("lag", lag.into()), ("consume_enabled", flag)]);
    let first = point(12, true.into());
    let second = point(15, true.into());
    let third = point(16, false.into());
    let last = point(20, false.into());
    let mut changes = Comparison::new(&first, &last);
    changes.step((1000, &first), (2000, &second)).unwrap();
    changes.step((2000, &second), (3000, &third)).unwrap();
    changes.step((3000, &third), (4000, &last)).unwrap();
    let stamps = |row: &Row| {
        let range = row.between.as_ref().unwrap();
        (range.from.clone(), range.to.clone())
    };
    assert_eq!(stamps(&changes.rows[0]), (stamp(2000).unwrap(), stamp(3000).unwrap()));
    assert_eq!(stamps(&changes.rows[1]), (stamp(1000).unwrap(), stamp(2000).unwrap()));
    let missing = point(15, Cell::Unknown);
    let mut partial = Comparison::new(&first, &last);
    partial.step((1000, &first), (2000, &missing)).unwrap();
    partial.step((2000, &missing), (4000, &last)).unwrap();
    assert!(partial.rows[0].between.is_none());
    assert!(partial.rows[1].between.is_some());
}

#[test]
fn separate_brokers_are_never_coalesced_even_when_they_start_equal() {
    let both = |b| {
        Fields::from_rows(
            [("a", true), ("b", b)]
                .into_iter()
                .map(|(broker, value)| {
                    let mut row = Record::new("group/check").broker(broker);
                    row.set("consume_enabled", value);
                    row
                })
                .collect(),
        )
    };
    let diff = Comparison::new(&both(true), &both(false));
    assert_eq!(diff.rows[0].status, Status::Same);
    assert_eq!(diff.rows[1].key.broker.as_deref(), Some("b"));
    assert_eq!(diff.rows[1].status, Status::Changed);
}
