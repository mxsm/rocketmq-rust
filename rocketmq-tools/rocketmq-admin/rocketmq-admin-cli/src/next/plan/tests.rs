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

use rocketmq_admin_core::core::supervised_mutation::{
    BrokerMutationConfigState, RequestMode, RequestModeValue, SubscriptionGroupReplacement, TopicMessageType,
    TopicReplacement,
};
use rocketmq_runtime::RuntimeConfig;

use super::*;
use crate::rocketmq_cli::with_preview_client;

fn topic(perm: u32, version: u64) -> ConditionalState {
    ConditionalState::Topic {
        version,
        config: TopicReplacement {
            perm,
            read_queue_nums: 4,
            write_queue_nums: 4,
            order: false,
            message_type: TopicMessageType::Normal,
        },
    }
}

fn request(address: &str, fields: &[(&str, &str)]) -> Request {
    Request::new(&address.parse().unwrap(), None, &[], fields).unwrap()
}

fn one(request: &Request, state: ConditionalState) -> Plan {
    Plan::from_reads(
        "prod",
        "East",
        request,
        BTreeMap::from([("broker-a".into(), Ok(state))]),
    )
    .unwrap()
}

#[test]
fn broker_selection_accepts_64_names_and_rejects_the_next_one() {
    let address = "topic/Orders".parse().unwrap();
    let brokers: Vec<_> = (0..65).map(|n| format!("broker-{n}")).collect();
    let build = |names: &[String]| Request::new(&address, None, names, &[("perm", "4")]);
    assert_eq!(build(&brokers[..64]).unwrap().brokers.len(), 64);
    assert!(matches!(build(&brokers), Err(Error::Usage(message)) if message.contains("--broker")));
}

#[test]
fn canonical_digest_uses_selected_fields_not_order_versions_or_unrelated_properties() {
    let a = request("prod:topic/Orders", &[("order", "true"), ("perm", "4")]);
    let b = request("topic/Orders", &[("perm", "04"), ("order", "true")]);
    let before = Plan::from_reads(
        "prod",
        "East",
        &a,
        BTreeMap::from([
            ("broker-a".into(), Ok(topic(6, 0))),
            ("broker-b".into(), Ok(topic(2, 7))),
        ]),
    )
    .unwrap();
    let mut unrelated = topic(6, u64::MAX);
    if let ConditionalState::Topic { config, .. } = &mut unrelated {
        config.write_queue_nums = 32;
    }
    let refreshed = Plan::from_reads(
        "prod",
        "East",
        &b,
        BTreeMap::from([("broker-b".into(), Ok(topic(2, 9))), ("broker-a".into(), Ok(unrelated))]),
    )
    .unwrap();
    assert_ne!(before.versions, refreshed.versions);
    assert_eq!(before.digest(), refreshed.digest());
    // Independent vector from compact UTF-8 JSON with lexicographically sorted keys.
    assert_eq!(
        before.digest().full(),
        "53d61020859376607455d6963e5791720472aa0454736ee10a97237a86aaf382"
    );
    assert_eq!(before.digest().short(), "53d610");
    assert!(before.to_string().contains("PLAN  53d610 "));
    assert!(!before.to_string().contains(before.digest().full()));
    for expected in ["53d610", "53D6102085", before.digest().full()] {
        refreshed.verify(before.digest(), expected).unwrap();
    }
    for invalid in ["", "53d61", "abcd#?", "ffffff", &"a".repeat(65)] {
        assert!(refreshed.verify(before.digest(), invalid).is_err());
    }
    let other = Digest(format!("{}{}", before.digest().short(), "a".repeat(58)));
    assert!(refreshed.verify(&other, other.short()).is_err());
}

#[test]
fn scope_object_environment_and_either_side_of_a_change_bind_the_digest() {
    let base = request("topic/Orders", &[("perm", "4")]);
    let plan = one(&base, topic(6, 1));
    let changed = request("topic/Orders", &[("perm", "2")]);
    let other = request("topic/Returns", &[("perm", "4")]);
    let states = || BTreeMap::from([("broker-a".into(), Ok(topic(6, 1)))]);
    for fresh in [
        one(&base, topic(2, 1)),
        one(&changed, topic(6, 1)),
        one(&other, topic(6, 1)),
        Plan::from_reads("prod", "West", &base, states()).unwrap(),
        Plan::from_reads("staging", "East", &base, states()).unwrap(),
        Plan::from_reads(
            "prod",
            "East",
            &base,
            BTreeMap::from([("broker-b".into(), Ok(topic(6, 1)))]),
        )
        .unwrap(),
    ] {
        assert!(fresh.verify(plan.digest(), plan.digest().short()).is_err());
    }
    let larger = one(&request("topic/Orders", &[("read-queues", "8")]), topic(6, 1));
    assert_eq!(larger.review.undo, Undo::Conditional);
}

#[test]
fn unsupported_values_and_fields_never_become_executable_or_echo_untrusted_input() {
    for field in [
        ("message-type", "mixed"),
        ("message-type", "priority"),
        ("message-type", "lite"),
        ("password-marker", "secret-marker"),
        ("consume-enable", "false"),
    ] {
        let plan = one(&request("topic/Orders", &[("perm", "4"), field]), topic(6, 0));
        assert!(!plan.is_executable());
        assert!(plan.verify(plan.digest(), plan.digest().short()).is_err());
        assert_eq!(plan.legacy, Some("updateTopic"));
        assert!(!format!("{plan:?}{plan}").contains("marker"));
    }
    let permission = request("topic/Orders", &[("perm", "4")]);
    for reason in [
        ConditionalState::UnsupportedTopicType,
        ConditionalState::Absent,
        ConditionalState::Unsupported,
    ] {
        let plan = one(&permission, reason);
        assert!(!plan.is_executable());
        assert_eq!(plan.review.undo, Undo::Unavailable);
    }
    let group = request("group/orders", &[("retry-policy", "secret-marker")]);
    let plan = one(&group, ConditionalState::Unsupported);
    assert_eq!(plan.legacy, Some("updateSubGroup"));
    assert!(!format!("{plan:?}").contains("secret-marker"));
}

#[test]
fn group_projection_preserves_signed_sentinels_and_the_full_broker_id() {
    let state = ConditionalState::Group {
        version: 47,
        config: SubscriptionGroupReplacement {
            consume_enable: true,
            consume_from_min_enable: true,
            consume_broadcast_enable: false,
            consume_message_orderly: false,
            retry_queue_nums: 0,
            retry_max_times: -1,
            broker_id: u64::MAX,
            which_broker_when_consume_slowly: 1,
            notify_consumer_ids_changed_enable: true,
            group_sys_flag: -3,
            consume_timeout_minute: 15,
        },
    };
    let group = request(
        "group/orders",
        &[
            ("consume-enable", "false"),
            ("consume-from-min-enable", "false"),
            ("consume-broadcast-enable", "true"),
            ("consume-message-orderly", "true"),
            ("retry-queues", "1"),
            ("retry-max-times", "5"),
            ("broker-id", "3"),
            ("which-broker-when-consume-slowly", "2"),
            ("notify-consumer-ids-changed-enable", "false"),
            ("group-sys-flag", "-1"),
            ("consume-timeout-minutes", "7"),
        ],
    );
    let plan = one(&group, state);
    assert!(plan.is_executable());
    let row = &plan.review.brokers["broker-a"];
    assert_eq!(row.fields.len(), 11);
    assert_eq!(row.fields["retry-max-times"].current, Some(Value::Negative(-1)));
    assert_eq!(row.fields["broker-id"].current, Some(Value::Number(u64::MAX)));
    assert_eq!(row.fields["group-sys-flag"].current, Some(Value::Negative(-3)));
    assert_eq!(plan.versions["broker-a"], 47);
}

#[test]
fn broker_generation_is_separate_and_absent_mode_is_not_explicit_pull() {
    let broker = request(
        "broker/broker-a",
        &[
            ("auto-create-topic-enable", "false"),
            ("auto-create-subscription-group", "false"),
            ("broker-permission", "4"),
            ("default-topic-queues", "32"),
            ("message-index-enable", "true"),
            ("trace-topic-enable", "true"),
        ],
    );
    let current = |generation| {
        ConditionalState::Broker(BrokerMutationConfigState {
            generation,
            auto_create_topic_enable: true,
            auto_create_subscription_group: true,
            broker_permission: 6,
            default_topic_queue_nums: 4,
            message_index_enable: false,
            trace_topic_enable: false,
        })
    };
    let plan = one(&broker, current(1));
    assert!(plan.is_executable());
    assert_eq!(plan.review.brokers["broker-a"].fields.len(), 6);
    assert_eq!(plan.digest(), one(&broker, current(2)).digest());
    assert_eq!(plan.review.object, "broker/broker-a/config");
    let without = request("broker/broker-a", &[("default-topic-queues", "32")]);
    let with = request("prod:broker/broker-a:0/config", &[("default-topic-queues", "32")]);
    assert_eq!(one(&without, current(1)).digest(), one(&with, current(2)).digest());
    let mode = Request::new(
        &"group/orders".parse().unwrap(),
        Some("Orders"),
        &[],
        &[("mode", "pop"), ("pop-share-queue-num", "1")],
    )
    .unwrap();
    let unset = one(&mode, ConditionalState::RequestMode(None));
    let pull = one(
        &mode,
        ConditionalState::RequestMode(Some(RequestModeValue {
            mode: RequestMode::Pull,
            pop_share_queue_num: 0,
        })),
    );
    assert!(unset.is_executable() && pull.is_executable());
    assert_ne!(unset.digest(), pull.digest());
    assert_eq!(unset.review.undo, Undo::Unavailable);
    assert_eq!(pull.review.undo, Undo::Reversible);
    assert_eq!(pull.review.mode_topic.as_deref(), Some("Orders"));
}

#[test]
fn a_new_override_never_changes_an_unreviewed_value() {
    let address = "group/orders".parse().unwrap();
    let mode = Request::new(&address, Some("Orders"), &[], &[("mode", "pop")]).unwrap();
    let without = one(&mode, ConditionalState::RequestMode(None));
    let previous = one(
        &mode,
        ConditionalState::RequestMode(Some(RequestModeValue {
            mode: RequestMode::Pull,
            pop_share_queue_num: 3,
        })),
    );
    assert!(without.to_string().contains("pop-share-queue-num  unset -> 0"));
    assert!(!previous.to_string().contains("pop-share-queue-num"));
    let share = Request::new(&address, Some("Orders"), &[], &[("pop-share-queue-num", "2")]).unwrap();
    let missing = one(&share, ConditionalState::RequestMode(None));
    assert!(!missing.is_executable());
    assert!(missing.to_string().contains("pop-share-queue-num  unset -> 2"));
}

#[test]
fn reject_adhoc_targets_before_opening_a_session_and_reject_ambiguous_intents() {
    for (address, field, value) in [
        ("topic/Orders", "perm", "0"),
        ("topic/Orders", "read-queues", "129"),
        ("topic/Orders", "write-queues", "0"),
        ("topic/Orders", "order", "0"),
        ("group/orders", "retry-queues", "-1"),
        ("group/orders", "retry-max-times", "-2"),
        ("group/orders", "consume-timeout-minutes", "0"),
        ("broker/broker-a:1", "broker-permission", "4"),
        ("broker/broker-a/epoch", "broker-permission", "4"),
        ("topic/Orders/route", "perm", "4"),
        ("broker/broker-a", "broker-permission", "1"),
        ("topic/TBW102", "perm", "4"),
    ] {
        assert!(
            Request::new(&address.parse().unwrap(), None, &[], &[(field, value)]).is_err(),
            "{address} {field}"
        );
    }
    let orders = "topic/Orders".parse().unwrap();
    assert!(Request::new(&orders, None, &[], &[("perm", "4"), ("perm", "2")]).is_err());
    assert!(Request::new(&orders, None, &["a".into(), "a".into()], &[("perm", "4")]).is_err());
    assert!(Request::new(&orders, None, &[], &[]).is_err());
    let valid = request("topic/Orders", &[("perm", "4")]);
    let error = with_preview_client(RuntimeConfig::server_default("plan-target"), |client| async move {
        Plan::preview(client, &Target::AdHoc("unused".into()), &valid, 10)
            .await
            .unwrap_err()
    })
    .unwrap();
    assert!(matches!(error, Error::Usage(_)));
}

// The recovery read needs the union of fields for all selected masters,
// even if only one of them acquired the implicit zero in the original plan.
#[test]
fn recorded_modes_recover_each_brokers_explicit_and_implicit_fields() {
    let address = "group/orders".parse().unwrap();
    let request = Request::new(&address, Some("Orders"), &[], &[("mode", "pop")]).unwrap();
    let mut plan = Plan::from_reads(
        "prod",
        "East",
        &request,
        BTreeMap::from([
            (
                "broker-a".into(),
                Ok(ConditionalState::RequestMode(Some(RequestModeValue {
                    mode: RequestMode::Pull,
                    pop_share_queue_num: 3,
                }))),
            ),
            ("broker-b".into(), Ok(ConditionalState::RequestMode(None))),
        ]),
    )
    .unwrap();
    plan.pins = Some("0".repeat(64));
    let saved = RecordedPlan::capture(&plan).unwrap();
    let encoded = serde_json::to_vec(&saved).unwrap();
    let decoded: RecordedPlan = serde_json::from_slice(&encoded).unwrap();
    let recovery = decoded.request().unwrap();
    assert_eq!(recovery.targets.len(), 2);
    assert_eq!(recovery.targets["pop-share-queue-num"], Value::Number(0));
    assert_eq!(decoded.review.brokers["broker-a"].fields.len(), 1);
    assert_eq!(decoded.review.brokers["broker-b"].fields.len(), 2);

    use crate::next::ops::{BrokerResult, Outcome};
    let result = |outcome| BrokerResult { outcome, version: None };
    let mut rows = BTreeMap::from([
        ("broker-a".to_owned(), result(Outcome::Verified)),
        ("broker-b".to_owned(), result(Outcome::Verified)),
    ]);
    assert_eq!(decoded.review.undo_after(&rows), Undo::Unavailable);
    rows.insert("broker-b".to_owned(), result(Outcome::Failed));
    assert_eq!(decoded.review.undo_after(&rows), Undo::Reversible);
    let initial = restore::Baseline::new("27182818".into(), decoded, rows).unwrap();
    assert_eq!(initial.request.brokers, BTreeSet::from(["broker-a".into()]));
    let share = Request::new(&address, Some("Orders"), &[], &[("pop-share-queue-num", "2")]).unwrap();
    let removed = one(&share, ConditionalState::RequestMode(None));
    assert!(!removed.is_executable());
    assert_eq!(
        removed.observed("broker-a").unwrap().0.fields["pop-share-queue-num"].current,
        None
    );
    assert!(RecordedPlan::capture(&removed).is_none());
}

#[test]
fn recorded_targets_must_still_be_allowlisted_even_with_a_consistent_digest() {
    let mut plan = one(&request("topic/Orders", &[("perm", "4")]), topic(6, 1));
    plan.pins = Some("a".repeat(64));
    let mut saved = RecordedPlan::capture(&plan).unwrap();
    assert!(saved.request().is_some());
    saved.versions.clear();
    assert!(saved.request().is_none());
    let fields = &mut plan.review.brokers.get_mut("broker-a").unwrap().fields;
    let change = fields.remove("perm").unwrap();
    fields.insert("password".to_owned(), change);
    plan.digest = Digest::of(&plan.review).unwrap();
    assert!(RecordedPlan::capture(&plan).is_none());
}

fn expansion() -> restore::Baseline {
    use crate::next::ops::{BrokerResult, Outcome};

    let request = request(
        "topic/Orders",
        &[("read-queues", "8"), ("write-queues", "8"), ("perm", "4")],
    );
    let mut plan = one(&request, topic(6, 1));
    plan.pins = Some("d".repeat(64));
    restore::Baseline::new(
        "c001beef".into(),
        RecordedPlan::capture(&plan).unwrap(),
        BTreeMap::from([(
            "broker-a".into(),
            BrokerResult {
                outcome: Outcome::Verified,
                version: Some(2),
            },
        )]),
    )
    .unwrap()
}

fn expanded(writes: u32) -> ConditionalState {
    let mut state = topic(4, 97);
    let ConditionalState::Topic { config, .. } = &mut state else {
        unreachable!()
    };
    config.read_queue_nums = 8;
    config.write_queue_nums = writes;
    state
}

#[test]
fn staged_shrink_separates_write_count_from_read_count_and_unrelated_fields() {
    let source = expansion();
    let first = one(&source.request, expanded(8)).inverse(&source, Some(1)).unwrap();
    assert_eq!(first.ranges["broker-a"], 4..8);
    assert!(!first.writes_stopped);
    let fields = &first.plan.review.brokers["broker-a"].fields;
    assert_eq!(fields.len(), 1);
    assert_eq!(fields["write-queues"].target, Value::Number(4));

    let mut last = one(&source.request, expanded(4)).inverse(&source, Some(3)).unwrap();
    assert!(last.writes_stopped && last.need_step_three);
    let fields = &last.plan.review.brokers["broker-a"].fields;
    assert_eq!(fields.len(), 2);
    assert_eq!(fields["read-queues"].target, Value::Number(4));
    assert_eq!(fields["perm"].target, Value::Number(6));
    assert_ne!(first.plan.digest(), last.plan.digest());

    let approved = last.plan.digest().clone();
    last.block("Unread", &1).unwrap();
    assert_ne!(last.plan.digest(), &approved);
    assert!(!last.plan.is_executable());
    assert!(last.plan.verify(&approved, approved.short()).is_err());
}

#[test]
fn inverse_respects_a_third_write_limit_and_binds_the_source_id() {
    let mut source = expansion();
    let mut state = expanded(8);
    let ConditionalState::Topic { config, .. } = &mut state else {
        unreachable!()
    };
    config.write_queue_nums = 7;
    let inverse = one(&source.request, state).inverse(&source, Some(1)).unwrap();
    assert!(inverse.plan.review.brokers.is_empty());
    assert_eq!(
        inverse.comparisons["broker-a"]["write-queues"].decision,
        restore::Decision::Conflict
    );
    assert!(!inverse.stop_writes);
    source.id = "deca0001".into();
    let recovery = one(&source.request, expanded(8)).inverse(&source, None).unwrap();
    let mut fresh = expansion();
    fresh.id = "deca0002".into();
    let same = one(&fresh.request, expanded(8)).inverse(&fresh, None).unwrap();
    assert_ne!(recovery.plan.digest(), same.plan.digest());
}
