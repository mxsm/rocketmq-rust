// Copyright 2023 The RocketMQ Rust Authors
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

fn policies() -> [TieredDataScopePolicy; 3] {
    let java = TieredDataScopePolicy::new("east", "broker-a");
    let all = java.with_scope(DataScope::AllMessages, ScopeRules::new()).unwrap();
    let rules = ScopeRules::from([("*".into(), ScopeAction::Include)]);
    let selected = java.with_scope(DataScope::RuleBased, rules).unwrap();
    [java, all, selected]
}

#[test]
fn known_topic_classes_in_each_scope() {
    use ScopeDecision::{ArchiveOnly, Exclude, Include};
    use ScopeReason::*;
    let [java, all, selected] = policies();
    assert_eq!(java.descriptor().data_scope, DataScope::JavaCompatible);
    for (topic, reason, code) in [
        ("orders", User, "USER"),
        ("orders_fifo", User, "USER"),
        ("orders_batch", User, "USER"),
        ("%RETRY%group", Retry, "RETRY"),
        ("%DLQ%group", DeadLetter, "DLQ"),
    ] {
        for policy in [&java, &all] {
            let decision = policy.decide(topic);
            assert_eq!(decision, Include { reason });
            assert_eq!(decision.reason().code(), code);
            assert!(decision.uploads() && decision.allows_read());
        }
        assert_eq!(selected.decide(topic), Include { reason: RuleInclude });
    }

    for (topic, reason, code) in [
        ("RMQ_SYS_TRANS_HALF_TOPIC", Transaction, "TRANSACTION"),
        ("RMQ_SYS_TRANS_OP_HALF_TOPIC", Transaction, "TRANSACTION"),
        ("RMQ_SYS_ROCKSDB_TRANS_HALF_TOPIC", Transaction, "TRANSACTION"),
        ("RMQ_SYS_ROCKSDB_TRANS_OP_HALF_TOPIC", Transaction, "TRANSACTION"),
        ("TRANS_CHECK_MAX_TIME_TOPIC", Transaction, "TRANSACTION"),
        ("SCHEDULE_TOPIC_XXXX", Timer, "TIMER"),
        ("rmq_sys_wheel_timer", Timer, "TIMER"),
        ("rmq_sys_REVIVE_LOG_east", Pop, "POP"),
        ("broker-a", Broker, "BROKER"),
        ("east", Cluster, "CLUSTER"),
        ("%LMQ%orders", Lmq, "LMQ"),
        ("rmq_sys_future_internal", System, "SYSTEM"),
        ("CHECKPOINT_TOPIC", System, "SYSTEM"),
    ] {
        let excluded = java.decide(topic);
        assert_eq!(excluded, Exclude { reason }, "{topic}");
        assert!(!excluded.uploads() && !excluded.allows_read());
        for policy in [&all, &selected] {
            let decision = policy.decide(topic);
            assert_eq!(decision, ArchiveOnly { reason }, "{topic}");
            assert_eq!(decision.reason().code(), code);
            assert!(decision.uploads() && !decision.allows_read());
        }
    }

    for policy in [&java, &all, &selected] {
        for topic in ["", " \t"] {
            assert_eq!(policy.decide(topic), Exclude { reason: BlankTopic });
        }
    }
}

#[test]
fn java_scope_matches_the_live_filter_including_runtime_registrations() {
    let [java, all, selected] = policies();
    let filter = TieredTopicFilter::new("east", "broker-a");
    let dynamic = "Obj03DynamicInternalTopic";
    assert!(java.decide(dynamic).allows_read());
    TopicValidator::add_system_topic(dynamic);
    for topic in rocketmq_model::topic::SYSTEM_TOPICS.iter().copied().chain([
        dynamic,
        "",
        " ",
        "buyer",
        "%RETRY%orders",
        "%DLQ%orders",
        "east",
        "East",
        "broker-a",
        "broker-ab",
        "SELF_TEST_TOPIC_v2",
        "RMQ_SYS_custom",
        "rmq_sys_custom",
        "%LMQ%foo",
        "orders%LMQ%",
        "user_rmq_sys_REVIVE_LOG_east",
        "rmq_sys_REVIVE_LOG_east",
    ]) {
        let skip = filter.should_skip(topic);
        let decision = java.decide(topic);
        assert_eq!(decision.uploads(), !skip, "{topic}");
        assert_eq!(decision.allows_read(), !skip, "{topic}");
        if skip && !topic.trim().is_empty() {
            assert!(matches!(all.decide(topic), ScopeDecision::ArchiveOnly { .. }));
            assert!(matches!(selected.decide(topic), ScopeDecision::ArchiveOnly { .. }));
        }
    }
}

#[test]
fn exact_rules_override_the_fallback_but_cannot_publish_internal_messages() {
    let rules = ScopeRules::from([
        ("*".into(), ScopeAction::ArchiveOnly),
        ("orders".into(), ScopeAction::Include),
        ("%RETRY%orders".into(), ScopeAction::Exclude),
        ("rmq_sys_future".into(), ScopeAction::Include),
        ("broker-a".into(), ScopeAction::Exclude),
    ]);
    let policy = TieredDataScopePolicy::from_scope("east", "broker-a", DataScope::RuleBased, rules).unwrap();
    for (topic, uploads, readable, code) in [
        ("orders", true, true, "RULE_INCLUDE"),
        ("Orders", true, false, "RULE_ARCHIVE"),
        ("%RETRY%orders", false, false, "RULE_EXCLUDE"),
        ("rmq_sys_future", true, false, "SYSTEM"),
        ("broker-a", false, false, "RULE_EXCLUDE"),
    ] {
        let decision = policy.decide(topic);
        assert_eq!(decision.uploads(), uploads, "{topic}");
        assert_eq!(decision.allows_read(), readable, "{topic}");
        assert_eq!(decision.reason().code(), code, "{topic}");
    }
    let empty = policy.with_scope(DataScope::RuleBased, ScopeRules::new()).unwrap();
    assert_eq!(empty.decide("orders").reason().code(), "NO_RULE");
    assert!(!empty.decide("orders").uploads());
}

#[test]
fn policy_digest_has_a_versioned_canonical_encoding() {
    let mut rules = ScopeRules::new();
    rules.insert("z".into(), ScopeAction::Exclude);
    rules.insert("a".into(), ScopeAction::Include);
    rules.insert("*".into(), ScopeAction::ArchiveOnly);
    let policy = TieredDataScopePolicy::from_scope("a", "bc", DataScope::RuleBased, rules.clone()).unwrap();
    let digest = policy.descriptor().policy_sha256;
    assert_eq!(
        digest,
        Digest::of(
            b"rocketmq-tiered-policy-v1\0\
          \0\0\0\0\0\0\0\x01a\0\0\0\0\0\0\0\x02bc\x03\
          \0\0\0\0\0\0\0\x03\
          \0\0\0\0\0\0\0\x01*\x02\
          \0\0\0\0\0\0\0\x01a\x01\
          \0\0\0\0\0\0\0\x01z\x03"
        )
    );
    let other = TieredDataScopePolicy::from_scope("ab", "c", DataScope::RuleBased, rules).unwrap();
    assert_ne!(other.descriptor().policy_sha256, digest);
}

#[test]
fn changes_advance_the_epoch_even_when_reverting_to_old_rules() {
    let java = TieredDataScopePolicy::new("east", "broker-a");
    let all = java.with_scope(DataScope::AllMessages, ScopeRules::new()).unwrap();
    let restored_java = all.with_scope(DataScope::JavaCompatible, ScopeRules::new()).unwrap();
    assert_eq!(java.descriptor().policy_epoch, 1);
    assert_eq!(all.descriptor().policy_epoch, 2);
    assert_eq!(restored_java.descriptor().policy_epoch, 3);
    assert_eq!(
        restored_java.descriptor().policy_sha256,
        java.descriptor().policy_sha256
    );
    assert_ne!(all.descriptor().policy_sha256, java.descriptor().policy_sha256);

    let mut rules = ScopeRules::from([
        ("orders".into(), ScopeAction::Include),
        ("audit".into(), ScopeAction::ArchiveOnly),
    ]);
    let first = restored_java.with_scope(DataScope::RuleBased, rules.clone()).unwrap();
    let reordered = rules.clone().into_iter().rev().collect();
    let same = first.with_scope(DataScope::RuleBased, reordered).unwrap();
    assert_eq!(first.descriptor().policy_epoch, 4);
    assert_eq!(same.descriptor(), first.descriptor());
    rules.insert("orders".into(), ScopeAction::Exclude);
    let changed = same.with_scope(DataScope::RuleBased, rules).unwrap();
    assert_eq!(changed.descriptor().policy_epoch, 5);
    assert_ne!(same.descriptor().policy_sha256, changed.descriptor().policy_sha256);
    assert!(first.decide("orders").allows_read());
    assert!(!changed.decide("orders").uploads());
}

#[test]
fn restart_checks_the_checkpoint_and_never_wraps_the_epoch() {
    let [_, _, policy] = policies();
    let mut published = policy.descriptor();
    let rules = ScopeRules::from([("*".into(), ScopeAction::Include)]);
    let restore =
        |published: &PolicyDescriptor| TieredDataScopePolicy::restore("east", "broker-a", rules.clone(), published);
    assert_eq!(restore(&published).unwrap().descriptor(), published);
    assert!(matches!(
        TieredDataScopePolicy::restore("east", "broker-a", ScopeRules::new(), &published),
        Err(PolicyError::DigestMismatch)
    ));
    let mut changed = published.clone();
    changed.policy_sha256 = Digest::of(b"corrupt");
    assert!(matches!(restore(&changed), Err(PolicyError::DigestMismatch)));
    published.policy_epoch = 0;
    assert!(matches!(restore(&published), Err(PolicyError::InvalidEpoch)));
    published.policy_epoch = u64::MAX;
    let last = restore(&published).unwrap();
    assert_eq!(
        last.with_scope(DataScope::RuleBased, rules).unwrap().descriptor(),
        published
    );
    assert!(matches!(
        last.with_scope(DataScope::AllMessages, ScopeRules::new()),
        Err(PolicyError::EpochExhausted)
    ));
}

#[test]
fn reject_ambiguous_rules_instead_of_silently_broadening_coverage() {
    let java = TieredDataScopePolicy::new("east", "broker-a");
    for scope in [DataScope::AllMessages, DataScope::JavaCompatible] {
        let rules = ScopeRules::from([("orders".into(), ScopeAction::Exclude)]);
        assert!(matches!(
            java.with_scope(scope, rules),
            Err(PolicyError::UnexpectedRules)
        ));
    }
    for name in ["", "  ", "orders*", "a/b", "bad\0topic"] {
        let rules = ScopeRules::from([(name.into(), ScopeAction::Include)]);
        assert!(matches!(
            java.with_scope(DataScope::RuleBased, rules),
            Err(PolicyError::InvalidSelector)
        ));
    }
}
