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

use rocketmq_admin_core::core::topic::{TopicBrokerResult, TopicUpdateStep};
use rocketmq_admin_core::read_client_adapter::DoctorRequest;

use super::request::Request;
use super::*;

fn pins() -> DoctorRequest {
    DoctorRequest::try_new(
        "127.0.0.1:9876".into(),
        "Lab".into(),
        "Orders".into(),
        BTreeMap::from([
            ("a".into(), "127.0.0.1:10911".into()),
            ("b".into(), "127.0.0.1:10921".into()),
        ]),
    )
    .unwrap()
}

fn send(body: &str, keys: &str, tags: &str, queue: Option<i32>) -> Call {
    Call::Send {
        topic: "Orders".into(),
        body: body.into(),
        keys: Some(keys.into()),
        tags: Some(tags.into()),
        queue,
    }
}

#[test]
fn preparation_binds_the_requested_broker_and_discovery_without_a_runtime() {
    let pins = pins();
    let target = ["b".into()];
    let cleanup = Call::CleanCq {
        topic: Some("Orders".into()),
    };
    let Request::CleanCq(req) = cleanup.prepare(&pins, &target).unwrap() else {
        panic!()
    };
    assert_eq!(req.namesrv_addr(), Some(pins.nameserver()));
    assert_eq!(req.broker_addr().unwrap().as_str(), pins.master_address("b").unwrap());
    assert!(!req.is_global_mode() && !req.dry_run());
    let msg = send("one two", "key1 key2", "tag", Some(3));
    let Request::Send(req) = msg.prepare(&pins, &target).unwrap() else {
        panic!()
    };
    assert_eq!(req.namesrv_addr(), Some(pins.nameserver()));
    assert_eq!(req.broker_name().unwrap().as_str(), "b");
    assert_eq!(req.queue_id(), Some(3));
    assert_eq!(req.body(), "one two");
    assert_eq!(req.keys(), Some("key1 key2"));
    assert!(!req.msg_trace_enable());
    for names in [
        vec![],
        vec!["other".into()],
        vec!["a".into(), "a".into()],
        vec!["a".into(), "b".into()],
    ] {
        assert!(msg.prepare(&pins, &names).is_err());
        assert!(cleanup.prepare(&pins, &names).is_err());
    }
}

#[test]
fn reject_message_normalization_before_confirmation_without_echoing_input() {
    for call in [
        send(" private", "key", "tag", None),
        send("private", "key\n", "tag", None),
        send("private", "key", "  tag", None),
        send("private", "key", "", None),
        send("private", "key", "tag", Some(-1)),
        Call::Deliver {
            topic: "Orders".into(),
            message_id: "private".into(),
            group: "stock".into(),
            client_id: "".into(),
        },
        Call::LiteDispatch {
            topic: "Orders".into(),
            group: "private bad".into(),
            client_id: "".into(),
        },
        Call::SwitchTimer { role: "private".into() },
    ] {
        let Err(error) = call.prepare(&pins(), &["a".into()]) else {
            panic!()
        };
        assert!(!error.to_string().contains("private"));
    }
}

#[test]
fn reset_flush_offset_requires_a_non_master_and_nonnegative_offset() {
    let request = |replica_id, endpoint: &str, offset| {
        Call::ResetFlushOffset {
            replica_id,
            endpoint: endpoint.to_owned(),
            offset,
        }
        .prepare(&pins(), &["a".into()])
    };
    let replica = "127.0.0.1:10912";
    assert!(request(1, replica, 0).is_ok());
    assert!(request(0, replica, 0).is_err());
    assert!(request(1, replica, -1).is_err());
    assert!(request(1, pins().nameserver(), 0).is_err());
    assert!(request(1, pins().master_address("a").unwrap(), 0).is_err());
}

#[test]
fn diagnostic_counts_and_targets_are_bounded_before_allocating_messages() {
    let selected = ["a".into()];
    let both = ["a".into(), "b".into()];
    let topic = |count| Call::CheckTopic {
        topic: "Orders".into(),
        count,
        size: 128,
    };
    let cluster = Call::CheckCluster { count: 1, size: 128 };
    assert!(cluster.prepare(&pins(), &selected).is_err());
    assert!(cluster.prepare(&pins(), &both).is_ok());
    assert!(topic(1).prepare(&pins(), &both).is_err());
    assert!(topic(2).prepare(&pins(), &both).is_ok());
    for (count, size) in [(0, 1), (1001, 1), (1, 0), (1, 1_048_577)] {
        assert!(Call::CheckBroker { count, size }.prepare(&pins(), &selected).is_err());
    }
    assert!(matches!(
        Call::CheckBroker { count: 1, size: 1 }.guard().1,
        OperatorMode::Multiple
    ));
    assert!(matches!(cluster.guard().1, OperatorMode::Multiple));
    assert!(matches!(
        topic(2).guard(),
        (
            "producer.check_message_send_rt",
            OperatorMode::RoutedSend,
            Some("Orders")
        )
    ));
}

#[test]
fn per_broker_acknowledgement_and_service_result_are_both_required() {
    use TopicUpdateOutcome::{Applied, Failed, Unchanged, Unknown};
    let report = |rows: &[(&str, TopicUpdateOutcome)]| TopicUpdateReport {
        topic: "operation".into(),
        brokers: rows
            .iter()
            .map(|&(name, outcome)| TopicBrokerResult {
                broker: name.into(),
                result: TopicUpdateStep {
                    outcome,
                    detail: "local",
                },
            })
            .collect(),
        order: None,
    };
    let names = ["a".into(), "b".into()];
    let first = Evidence::Peers(BTreeMap::from([("a".into(), true)]));
    let routed = results(&names, report(&[("a", Applied), ("b", Unchanged)]), Some(&first));
    assert!(routed["a"].outcome == Outcome::Verified && routed["b"].outcome == Outcome::Unchanged);
    let local_failure = Evidence::Peers(BTreeMap::from([("a".into(), true), ("b".into(), false)]));
    let partial = results(
        &names,
        report(&[("a", Applied), ("b", Unchanged)]),
        Some(&local_failure),
    );
    assert!(partial["a"].outcome == Outcome::Verified && partial["b"].outcome == Outcome::Failed);
    let unexpected = Evidence::Peers(BTreeMap::from([("a".into(), true), ("other".into(), true)]));
    let mismatched = results(&names, report(&[("a", Applied), ("b", Unchanged)]), Some(&unexpected));
    assert!(mismatched["a"].outcome == Outcome::Unknown);
    let missing = results(&names, report(&[("a", Applied), ("b", Applied)]), Some(&first));
    assert!(missing["b"].outcome == Outcome::Unknown);
    let failed = results(&names, report(&[("a", Failed), ("b", Unknown)]), Some(&first));
    assert!(failed["a"].outcome == Outcome::Failed && failed["b"].outcome == Outcome::Unknown);
    let partial = results(
        &names,
        report(&[("a", Failed), ("a", Applied), ("extra", Applied)]),
        Some(&first),
    );
    assert!(partial.keys().eq(names.iter()));
    assert!(
        partial
            .values()
            .all(|r| r.outcome == Outcome::Unknown && r.version.is_none())
    );
}
