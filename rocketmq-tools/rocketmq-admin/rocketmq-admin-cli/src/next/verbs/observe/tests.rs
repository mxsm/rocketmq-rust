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
use crate::next::columns::Read;
use crate::next::render::{Cell, Record};

#[test]
fn fields_are_bound_to_the_selected_address_before_connecting() {
    for (input, condition) in [
        ("prod:group/orders", "lag < 100 AND clients > 0"),
        ("group/orders/config", "configured = TRUE AND retry_queues > 0"),
        ("topic/Orders", "read_queues = write_queues"),
        ("queue/Orders@b:4", "messages = 0 AND updated_at IS NULL"),
        ("broker/b", "disk < 0.9"),
        ("client/app", "online = TRUE"),
        ("msg/Orders@b:4#2", "size > 0"),
    ] {
        let address = input.parse().unwrap();
        Observation::new(&address, Some(condition), 20).unwrap();
        Observation::new(&address, None, 20).unwrap();
    }
    for (input, condition) in [
        ("prod:", "lag < 100"),
        ("group/orders", "secret_column > 0"),
        ("group/orders", "lag < 'secret"),
        ("group/orders/config", "lag < 100"),
        ("topic/Orders", "clients > 0"),
        ("client/app", "topics = 'secret'"),
        ("msg/secret", "size > 0"),
        ("broker/b/replicas", "disk < 0.9"),
    ] {
        let address = input.parse().unwrap();
        let Some(error) = Observation::new(&address, Some(condition), 20).err() else {
            panic!("accepted {input} {condition}");
        };
        assert!(matches!(error, Error::Usage(_)));
        let message = error.to_string();
        assert!(!message.contains("secret") && !message.contains("--where"), "{message}");
    }
}

#[test]
fn lag_only_uses_one_batch_for_the_addressed_group() {
    let address = "group/orders".parse().unwrap();
    for until in [Some("lag < 100"), None] {
        let observation = Observation::new(&address, until, 2).unwrap();
        let Projection::Group(plan) = observation.projection else {
            panic!("missing group projection");
        };
        assert!(plan.needs(Read::GroupLag));
        assert!(!plan.needs(Read::GroupInventory));
        assert!(!plan.needs(Read::GroupConfig));
        assert!(!plan.needs(Read::GroupConnections));
    }
    let observation = Observation::new(&address, Some("clients = 0"), 4).unwrap();
    let Projection::Group(plan) = observation.projection else {
        panic!("missing group projection");
    };
    assert!(plan.needs(Read::GroupConfig));
    assert!(plan.needs(Read::GroupConnections));
    assert!(!plan.needs(Read::GroupInventory));
    assert!(!plan.needs(Read::GroupLag));
}

#[test]
fn only_requested_detail_fields_can_block_a_hold() {
    let address = "broker/b".parse().unwrap();
    let condition = Observation::new(&address, Some("disk < 0.9"), 1).unwrap();
    let mut report = Report::default();
    let mut row = Record::new("broker/b");
    row.set("version", Cell::Unknown);
    row.set("disk", 0.3);
    report.push(row);
    let watch = Observation::new(&address, None, 1).unwrap();
    watch.project(&mut report);
    assert_eq!(watch.decision(&report).unwrap(), StrictMatch::Unknown);
    condition.project(&mut report);
    assert!(!report.rows[0].fields.contains_key("version"));
    assert_eq!(condition.decision(&report).unwrap(), StrictMatch::Match);
    report.unknown("Incomplete source");
    assert_eq!(condition.decision(&report).unwrap(), StrictMatch::Unknown);
}

#[test]
fn a_constant_or_combined_predicate_cannot_hide_a_dropped_source() {
    let address = "group/orders".parse().unwrap();
    let mut report = Report::default();
    let mut row = Record::new("group/orders");
    row.set("lag", Cell::Unknown);
    row.set("consume_enabled", true);
    report.push(row);
    for until in ["1 = 1", "lag < 100 OR consume_enabled = TRUE"] {
        let condition = Observation::new(&address, Some(until), 4).unwrap();
        assert_eq!(condition.decision(&report).unwrap(), StrictMatch::Unknown);
    }
    report.rows[0].set("lag", 120_u64);
    let condition = Observation::new(&address, Some("lag < 100 OR consume_enabled = TRUE"), 4).unwrap();
    assert_eq!(condition.decision(&report).unwrap(), StrictMatch::Match);
}

#[test]
fn incomplete_samples_cannot_prove_recovery_or_failure() {
    let address = "group/orders".parse().unwrap();
    let condition = Observation::new(&address, Some("lag < 100"), 2).unwrap();
    let watch = Observation::new(&address, None, 2).unwrap();
    let mut report = Report::default();
    assert_eq!(condition.decision(&report).unwrap(), StrictMatch::Unknown);
    report.push(Record::new("group/orders"));
    report.rows[0].set("lag", 100_u64);
    assert_eq!(condition.decision(&report).unwrap(), StrictMatch::NoMatch);
    assert_eq!(report.rows[0].fields["lag"], Cell::Unsigned(100));
    report.rows[0].set("lag", 99_u64);
    assert_eq!(condition.decision(&report).unwrap(), StrictMatch::Match);
    assert_eq!(watch.decision(&report).unwrap(), StrictMatch::Match);
    report.unknown("Lost a Broker");
    assert_eq!(condition.decision(&report).unwrap(), StrictMatch::Unknown);
    assert_eq!(watch.decision(&report).unwrap(), StrictMatch::Unknown);
}

#[test]
fn each_broker_must_match_and_null_is_distinct_from_unread() {
    let address = "topic/Orders".parse().unwrap();
    let condition = Observation::new(&address, Some("messages = 0"), 4).unwrap();
    let mut report = Report::default();
    for broker in ["a", "b"] {
        let mut row = Record::new("topic/Orders").broker(broker);
        row.set("messages", 0_u64);
        report.push(row);
    }
    assert_eq!(condition.decision(&report).unwrap(), StrictMatch::Match);
    report.rows[1].set("messages", 10_u64);
    assert_eq!(condition.decision(&report).unwrap(), StrictMatch::NoMatch);
    report.rows[0].set("messages", Cell::Unknown);
    assert_eq!(condition.decision(&report).unwrap(), StrictMatch::Unknown);

    let address = "queue/Orders@a:0".parse().unwrap();
    let condition = Observation::new(&address, Some("updated_at IS NULL"), 2).unwrap();
    let mut report = Report::default();
    report.push(Record::new("queue/Orders@a:0"));
    assert_eq!(condition.decision(&report).unwrap(), StrictMatch::Unknown);
    report.rows[0].set("updated_at", Cell::Null);
    assert_eq!(condition.decision(&report).unwrap(), StrictMatch::Match);
    report.truncated = true;
    assert_eq!(condition.decision(&report).unwrap(), StrictMatch::Unknown);
}
