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

use chrono::TimeDelta;

use super::*;

mod migration;
mod shadow;

const TIME: Generation = Generation {
    id: 1,
    mode: Mode::EventTime,
};
const STRICT: Generation = Generation {
    id: 2,
    mode: Mode::StrictSequence,
};

fn at(minute: i64) -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 12, 1, 0, 0, 0).unwrap() + TimeDelta::minutes(minute)
}

fn webhook(start: i64, end: Option<i64>) -> AlertmanagerWebhook {
    let status = if end.is_some() { "resolved" } else { "firing" };
    let webhook: AlertmanagerWebhook = serde_json::from_value(json!({
        "version": "4",
        "clusterId": Uuid::from_u128(2),
        "status": status,
        "commonLabels": { "symptom_family": "consumer_lag", "topic": "orders" },
        "alerts": [{
            "labels": { "alertname": "ConsumerLag", "consumer_group": "billing" },
            "status": status,
            "startsAt": at(start),
            "endsAt": end.map(at),
            "fingerprint": "one-stream"
        }]
    }))
    .unwrap();
    webhook.validate().unwrap();
    webhook
}

fn try_normalize(input: &AlertmanagerWebhook, received: i64) -> Result<AlertEvent, ControlPlaneRequestFailure> {
    let auth = AuthContext {
        tenant_id: TenantId::from_uuid(Uuid::from_u128(1)),
        subject: "fixture".into(),
        clusters: [input.cluster_id].into(),
        roles: Default::default(),
    };
    normalize_alertmanager(&auth, input, &input.alerts[0], at(received))
}

fn normalized(input: &AlertmanagerWebhook, received: i64) -> AlertEvent {
    try_normalize(input, received).unwrap()
}

fn observe(input: &AlertmanagerWebhook, generation: Generation) -> Result<Observation, Review> {
    let event = try_normalize(input, 20).map_err(|_| Review::InvalidTarget)?;
    Observation::alertmanager(&event, input, &input.alerts[0], Some(generation))
}

#[test]
fn firing_expiry_is_part_of_legacy_identity_but_not_a_newer_observation_time() {
    let mut first = webhook(0, None);
    first.alerts[0].ends_at = Some(at(10));
    let mut second = first.clone();
    second.alerts[0].ends_at = Some(at(15));
    let a = observe(&first, TIME).unwrap();
    let b = observe(&second, TIME).unwrap();
    assert_eq!(a.key.id, Identifier::Derived(normalized(&first, 1).sequence));
    assert_eq!(b.key.id, Identifier::Derived(normalized(&second, 2).sequence));
    assert_ne!(a.key, b.key);
    assert_eq!(b.occurred_at, at(0));
    assert_eq!(b.decide(Some(&a), None, None), Ok(Decision::HistoryOnly));
    assert_eq!(a.decide(Some(&b), None, None), Ok(Decision::HistoryOnly));
}

#[test]
fn consumer_labels_do_not_replace_a_broker_target() {
    let mut input = webhook(0, None);
    input.alerts[0].fingerprint.clear();
    input.alerts[0].labels.insert("alertname".into(), "BrokerDown".into());
    input.common_labels.remove("symptom_family");
    input.common_labels.insert("broker".into(), "broker-a".into());
    let a = observe(&input, TIME).unwrap();
    input.common_labels.insert("broker".into(), "broker-b".into());
    let b = observe(&input, TIME).unwrap();
    assert_ne!(a.key.cycle.stream, b.key.cycle.stream);
    input
        .common_labels
        .insert("symptom_family".into(), "consumer_lag".into());
    assert_eq!(observe(&input, TIME), Err(Review::InvalidTarget));
}

#[test]
fn event_time_converges_for_both_arrival_orders_and_preserves_outcomes() {
    let firing = webhook(0, None);
    let a = observe(&firing, TIME).unwrap();
    let b = observe(&webhook(0, Some(5)), TIME).unwrap();
    let incident = IncidentId::from_uuid(Uuid::from_u128(3));
    // These real legacy IDs have the opposite numeric order from the event times.
    assert_eq!(a.key.id, Identifier::Derived(7_606_981_514_402_215_883));
    assert_eq!(b.key.id, Identifier::Derived(6_719_037_203_356_261_147));
    assert_eq!(a.decide(None, None, None), Ok(Decision::Advance));
    for resolved in [b, observe(&webhook(0, Some(0)), TIME).unwrap()] {
        assert_eq!(resolved.decide(Some(&a), None, Some(incident)), Ok(Decision::Advance));
        assert_eq!(resolved.decide(None, None, None), Ok(Decision::Unmatched));
        assert_eq!(a.decide(Some(&resolved), None, None), Ok(Decision::HistoryOnly));
        let retry =
            Observation::alertmanager(&normalized(&firing, 90), &firing, &firing.alerts[0], Some(TIME)).unwrap();
        for outcome in [Outcome::Linked(incident), Outcome::Historical] {
            assert_eq!(
                retry.decide(Some(&resolved), Some((&a, outcome)), None),
                Ok(Decision::Replay(outcome))
            );
        }
        assert_eq!(
            resolved.decide(Some(&resolved), Some((&resolved, Outcome::Unmatched)), None),
            Ok(Decision::Replay(Outcome::Unmatched))
        );
    }
}

#[test]
fn cycle_start_precedes_event_time_and_source_sequence() {
    let mut old = webhook(0, Some(15));
    let mut new = webhook(10, None);
    old.common_labels.insert("rocketmq_sequence".into(), "98".into());
    new.common_labels.insert("rocketmq_sequence".into(), "1".into());
    for generation in [TIME, STRICT] {
        let late = observe(&old, generation).unwrap();
        let current = observe(&new, generation).unwrap();
        assert_ne!(current.key.cycle, late.key.cycle);
        assert_eq!(late.decide(Some(&current), None, None), Ok(Decision::HistoryOnly));
        assert_eq!(current.decide(Some(&late), None, None), Ok(Decision::Advance));
    }
}

fn numbered(raw: &str) -> Result<Observation, Review> {
    let mut input = webhook(0, None);
    input.alerts[0].labels.insert("rocketmq_sequence".into(), raw.into());
    observe(&input, STRICT)
}

#[test]
fn strict_sequences_never_fall_back_to_a_hash_or_overwrite_conflicts() {
    let eight = numbered("8").unwrap();
    let seven = numbered("7").unwrap();
    assert_eq!(seven.decide(Some(&eight), None, None), Ok(Decision::HistoryOnly));
    assert_eq!(eight.decide(Some(&seven), None, None), Ok(Decision::Advance));
    let mut changed = numbered("8").unwrap();
    changed.severity = AlertSeverity::Critical;
    assert_eq!(
        changed.decide(Some(&eight), Some((&eight, Outcome::Historical)), None),
        Err(Review::ConflictingContent)
    );
    assert_eq!(eight.decide(Some(&eight), None, None), Err(Review::MissingContext));
    assert_eq!(numbered("0").unwrap().key.id, Identifier::Explicit(0));
    assert_eq!(
        numbered("9223372036854775807").unwrap().key.id,
        Identifier::Explicit(i64::MAX)
    );
    for raw in ["", "-1", "8x", "9223372036854775808", "18446744073709551616"] {
        assert_eq!(numbered(raw), Err(Review::InvalidSequence));
    }
    assert_eq!(observe(&webhook(0, None), STRICT), Err(Review::InvalidSequence));
}

#[test]
fn missing_or_mixed_context_never_starts_a_cycle() {
    let mut input = webhook(0, None);
    let event = normalized(&input, 30);
    let a = observe(&input, TIME).unwrap();
    let id = a.key.cycle.stream.id.clone();
    let target = a.key.cycle.stream.target.clone();
    assert_eq!(
        Observation::new(&event, id, target, Some(TIME), SourceFacts::default()),
        Err(Review::MissingContext)
    );
    assert_eq!(
        Observation::alertmanager(&event, &input, &input.alerts[0], None),
        Err(Review::MissingContext)
    );
    let other = observe(
        &input,
        Generation {
            id: 3,
            mode: Mode::EventTime,
        },
    )
    .unwrap();
    assert_eq!(a.decide(Some(&other), None, None), Err(Review::IncompatibleStream));
    assert_eq!(
        a.decide(Some(&numbered("1").unwrap()), None, None),
        Err(Review::IncompatibleStream)
    );
    input.alerts[0].status = "resolved".into();
    assert_eq!(observe(&input, TIME), Err(Review::MissingContext));
}

#[test]
fn stream_key_isolates_scope_and_ambiguous_legacy_aliases() {
    let mut input = webhook(0, None);
    input.alerts[0].fingerprint.clear();
    let event = normalized(&input, 10);
    let a = observe(&input, TIME).unwrap();
    let mut foreign = event.clone();
    foreign.tenant_id = TenantId::from_uuid(Uuid::from_u128(88));
    let mut other = event.clone();
    other.cluster_id = ClusterId::from_uuid(Uuid::from_u128(99));
    for candidate in [foreign, other] {
        let b = Observation::alertmanager(&candidate, &input, &input.alerts[0], Some(TIME)).unwrap();
        assert_ne!(a.key, b.key);
        assert_eq!(b.decide(Some(&a), None, None), Err(Review::IncompatibleStream));
    }
    input.alerts[0].labels.insert("consumer_group".into(), "search".into());
    assert_ne!(event.source_event_id, normalized(&input, 11).source_event_id);
    let b = observe(&input, TIME).unwrap();
    assert_ne!(a.key, b.key);
    let candidates = [a.key.cycle.stream, b.key.cycle.stream];
    assert_eq!(unique_alias(&candidates[..1]), Ok(&candidates[0]));
    assert_eq!(unique_alias(&candidates), Err(Review::AmbiguousAlias));
    assert_eq!(unique_alias(&[]), Err(Review::MissingContext));
    input
        .common_labels
        .insert("resource_key".into(), "billing/orders".into());
    assert_eq!(observe(&input, TIME), Err(Review::InvalidTarget));
    input.common_labels.remove("resource_key");
    input.alerts[0]
        .labels
        .insert("consumer_group".into(), "bad/group".into());
    assert_eq!(observe(&input, TIME), Err(Review::InvalidTarget));
    input.alerts[0].labels.remove("consumer_group");
    assert_eq!(observe(&input, TIME), Err(Review::InvalidTarget));
}

#[test]
fn lag_binding_preserves_legacy_replay_without_retaining_raw_labels() {
    let mut input = webhook(0, None);
    input.alerts[0].fingerprint.clear();
    input.alerts[0].labels.insert("private".into(), "ignore".into());
    let pair = normalized(&input, 10);
    assert_eq!(pair.affected_resource.kind, ResourceKind::ConsumerGroup);
    assert_eq!(pair.affected_resource.key, "billing/orders");
    assert_eq!(pair.correlation_key.resource_key, "billing/orders");
    assert!(pair.labels.is_empty());
    input.common_labels.remove("topic");
    input.alerts[0].labels.remove("consumer_group");
    input.alerts[0]
        .labels
        .insert("resource_kind".into(), "consumer_group".into());
    input.alerts[0]
        .labels
        .insert("resource_key".into(), "billing/orders".into());
    let legacy = normalized(&input, 11);
    assert_eq!(legacy.id, pair.id);
    assert_eq!(legacy.fingerprint, pair.fingerprint);
    assert_eq!(legacy.source_event_id, pair.source_event_id);
    for (name, value) in [
        ("topic", "other"),
        ("consumer_group", "search"),
        ("rocketmq_resource_key", "search/orders"),
        ("resource_key", "billing/orders/extra"),
        ("resource_kind", "broker"),
    ] {
        let mut conflicting = input.clone();
        conflicting.alerts[0].labels.insert(name.into(), value.into());
        assert!(try_normalize(&conflicting, 12).is_err(), "{name}");
    }
    let mut repeated = webhook(0, None);
    repeated.common_labels.insert("consumer_group".into(), "search".into());
    assert!(try_normalize(&repeated, 12).is_err());
}

#[test]
fn unrelated_resource_labels_preserve_topic_and_runtime_alerts() {
    let mut input = webhook(0, None);
    input.common_labels.remove("symptom_family");
    input.alerts[0].labels.insert("alertname".into(), "TopicRoute".into());
    let topic = normalized(&input, 1).affected_resource;
    assert_eq!(topic.kind, ResourceKind::Topic);
    assert_eq!(topic.key, "orders");
    input.alerts[0]
        .labels
        .insert("alertname".into(), "ConsumerRuntime".into());
    input.alerts[0]
        .labels
        .insert("resource_kind".into(), "consumer_group".into());
    input.alerts[0].labels.insert("resource_key".into(), "billing".into());
    let runtime = normalized(&input, 1).affected_resource;
    assert_eq!(runtime.kind, ResourceKind::ConsumerGroup);
    assert_eq!(runtime.key, "billing");
}
