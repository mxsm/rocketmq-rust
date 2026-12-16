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

use std::collections::BTreeSet;

use super::{classify, query_class, ApprovalRequired, DirectRead, PendingRedaction, UserOnly, CLASSIFICATIONS};
use crate::agent::EXPOSED_QUERIES;
use crate::commands::{command_catalog, CommandSpec, RiskLevel};

fn command(id: &str) -> CommandSpec {
    command_catalog().into_iter().find(|spec| spec.id == id).unwrap()
}

#[test]
fn every_catalog_command_has_exactly_one_classification_and_no_rule_is_orphaned() {
    let mut catalog_ids = BTreeSet::new();
    for spec in command_catalog() {
        assert!(catalog_ids.insert(spec.id), "duplicate catalog ID {}", spec.id);
    }

    let mut policy_ids = BTreeSet::new();
    let (mut direct, mut approval, mut pending, mut user_only) = (0, 0, 0, 0);
    for &(id, class) in CLASSIFICATIONS {
        assert!(policy_ids.insert(id), "duplicate agent policy for {id}");
        match class {
            DirectRead => direct += 1,
            ApprovalRequired => approval += 1,
            PendingRedaction => pending += 1,
            UserOnly => user_only += 1,
        }
    }
    let missing: Vec<_> = catalog_ids.difference(&policy_ids).collect();
    let stale: Vec<_> = policy_ids.difference(&catalog_ids).collect();
    assert!(
        missing.is_empty() && stale.is_empty(),
        "unclassified {missing:?}, orphaned {stale:?}"
    );
    assert_eq!((direct, approval, pending, user_only), (29, 2, 19, 55));
}

#[test]
fn only_the_scoped_queries_are_exposed_with_their_required_policy() {
    for spec in command_catalog() {
        let expected = match spec.id {
            "cluster.list" | "consumer.progress" | "doctor" | "diagnose.lag" | "watch.lag" | "plan.offset"
            | "inspect.message" | "topic.route" | "topic.cluster" => Some(DirectRead),
            "consumer.start_monitoring" => Some(ApprovalRequired),
            _ => None,
        }
        .filter(|_| cfg!(feature = "agent-control"));
        assert_eq!(query_class(&spec, EXPOSED_QUERIES), expected, "{}", spec.id);
        #[cfg(feature = "agent-control")]
        assert_eq!(crate::agent::exposed_query(&spec, None).is_some(), expected.is_some());
    }

    let enabled = ["cluster.list", "consumer.start_monitoring", "stats.all"];
    assert_eq!(query_class(&command("cluster.list"), &enabled), Some(DirectRead));
    assert_eq!(query_class(&command("consumer.progress"), &enabled), None);
    for id in ["consumer.start_monitoring", "stats.all"] {
        assert_eq!(query_class(&command(id), &enabled), Some(ApprovalRequired));
    }
}

#[test]
fn unsafe_or_unredacted_commands_cannot_be_enabled_as_queries() {
    let mut safe_user_only = BTreeSet::new();
    for spec in command_catalog() {
        let class = classify(spec.id, CLASSIFICATIONS).unwrap();
        if spec.risk_level != RiskLevel::Safe {
            assert_eq!(class, UserOnly, "{}", spec.id);
        } else if class == UserOnly {
            safe_user_only.insert(spec.id);
        }
        if matches!(class, PendingRedaction | UserOnly) {
            assert_eq!(query_class(&spec, &[spec.id]), None, "{}", spec.id);
        }
    }
    assert_eq!(
        safe_user_only,
        BTreeSet::from([
            "export.configs",
            "export.metadata",
            "export.metadata_rocksdb",
            "export.metrics",
            "message.consume",
            "message.dump_compaction_log",
            "message.print",
            "message.print_by_queue",
        ])
    );
    for id in ["cluster.send_message_rt", "producer.check_message_send_rt"] {
        assert_eq!(command(id).risk_level, RiskLevel::Mutating);
        assert_eq!(classify(id, CLASSIFICATIONS), Some(UserOnly));
    }
    let mut changed = command("cluster.list");
    for risk in [RiskLevel::Mutating, RiskLevel::Dangerous] {
        changed.risk_level = risk;
        assert_eq!(query_class(&changed, &[changed.id]), None);
    }
}

#[test]
fn unknown_safe_commands_and_duplicate_rules_are_denied() {
    let mut spec = command("cluster.list");
    for id in ["new.safe", "Cluster.List", "cluster.list ", "cluster.*", ""] {
        spec.id = id;
        assert_eq!(classify(id, CLASSIFICATIONS), None);
        assert_eq!(query_class(&spec, &[id]), None);
    }
    for second in [DirectRead, UserOnly] {
        let duplicate = [("cluster.list", DirectRead), ("cluster.list", second)];
        assert_eq!(classify("cluster.list", &duplicate), None);
    }
}
