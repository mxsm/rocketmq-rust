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
use crate::core::topic::TopicConfigFieldsTarget;
use TopicUpdateOutcome::*;

fn report(outcomes: &[TopicUpdateOutcome]) -> TopicUpdateReport {
    TopicUpdateReport {
        topic: "Orders".into(),
        brokers: outcomes
            .iter()
            .enumerate()
            .map(|(n, outcome)| TopicBrokerResult {
                broker: format!("node-{n}"),
                result: TopicUpdateStep {
                    outcome: *outcome,
                    detail: "",
                },
            })
            .collect(),
        order: None,
    }
}

#[test]
fn topic_update_summary_requires_acknowledged_progress_and_prioritizes_unknown() {
    use TopicUpdateStatus as Status;
    for (outcomes, expected) in [
        (vec![Applied, Unchanged], Status::Succeeded),
        (vec![Unchanged], Status::Succeeded),
        (vec![Applied, Failed, Applied], Status::Partial),
        (vec![Failed, Conflict, Unchanged], Status::Failed),
        (vec![Unchanged, Conflict, Applied], Status::Partial),
        (vec![Applied, Failed, Unknown], Status::Unknown),
        (vec![Unknown, Applied, Conflict], Status::Unknown),
        (vec![Conflict, Conflict], Status::Failed),
        (vec![], Status::Failed),
    ] {
        let report = report(&outcomes);
        assert_eq!(report.status(), expected, "{outcomes:?}");
        assert_eq!(report.all_conflicted(), outcomes == [Conflict, Conflict]);
    }
}

#[test]
fn topic_update_order_failure_cannot_replace_confirmed_broker_rows() {
    let mut result = report(&[Applied, Applied]);
    let brokers = result.brokers.clone();
    for (outcome, status) in [(Applied, "succeeded"), (Failed, "partial"), (Unknown, "unknown")] {
        result.order = Some(TopicUpdateStep { outcome, detail: "" });
        assert_eq!(result.status().as_str(), status);
        assert_eq!(result.brokers, brokers);
    }
}

#[test]
fn topic_update_keeps_version_conflicts_and_uncertain_persistence_distinct() {
    let mut row = TopicConfigFieldsTargetReport {
        target: TopicConfigFieldsTarget {
            broker_name: "broker-a".into(),
            broker_address: "private.example:10911".into(),
            cluster_name: "east".into(),
            expected_version: 2,
        },
        applied: false,
        failure: Some(MutationFailureCode::Conflict),
        retryable: false,
        outcome_unknown: false,
        latest: None,
    };
    let broker = TopicBrokerResult::from(&row);
    assert_eq!(broker.broker, "broker-a");
    assert_eq!(broker.result.outcome, Conflict);
    assert!(!format!("{broker:?}").contains("private.example"));
    row.failure = Some(MutationFailureCode::PersistenceFailed);
    for applied in [false, true] {
        row.applied = applied;
        row.outcome_unknown = true;
        assert_eq!(TopicBrokerResult::from(&row).result.outcome, Unknown);
        row.outcome_unknown = false;
        let result = TopicBrokerResult::from(&row).result;
        assert_eq!(result.outcome, Failed);
        assert_eq!(result.detail.contains("in memory"), applied);
    }
}
