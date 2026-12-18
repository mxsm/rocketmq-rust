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

use rocketmq_admin_core::core::diagnosis::{
    Advice, BrokerCoverage, Condition, EvidenceGap, EvidenceSource, GapReason, MissingEvidence, RuleAssessment,
};
use serde_json::json;

use super::*;
use crate::next::diagnosis::TopicDiagnosis;

fn assessed(rule_id: &'static str, outcome: RuleOutcome) -> RuleAssessment {
    RuleAssessment { rule_id, outcome }
}

fn found(advice: Advice, confidence: f32) -> RuleOutcome {
    RuleOutcome::Holds(Finding {
        cause: "cause".into(),
        confidence,
        reasoning: "measured evidence".into(),
        evidence_refs: vec!["consumer_lag"],
        stops_consumption: false,
        advice,
    })
}

fn diagnosis(rules: Vec<RuleAssessment>) -> Diagnosis {
    Diagnosis {
        topics: vec![TopicDiagnosis {
            topic: Some("Orders".into()),
            lag: None,
            rules,
            explains: Vec::new(),
            coverage: Default::default(),
            gaps: Vec::new(),
        }],
        skipped: Vec::new(),
        selection: None,
        auto_disabled: Default::default(),
        protection_unknown: Default::default(),
    }
}

#[test]
fn explanations_are_local_to_the_topic_and_never_hide_an_independent_cause() {
    let mut result = diagnosis(vec![
        assessed("consume_delay", found(Advice::CompareOffsets, 0.6)),
        assessed("retry_queue_growing", found(Advice::InspectRetries, 0.6)),
        assessed(
            "consumption_disabled",
            found(
                Advice::EnableConsumption {
                    brokers: vec!["b".into()],
                },
                0.92,
            ),
        ),
    ]);
    result.topics[0]
        .explains
        .push(("consumption_disabled", "consume_delay"));
    result.topics.push(TopicDiagnosis {
        topic: Some("Returns".into()),
        lag: None,
        rules: vec![assessed("consume_delay", found(Advice::CompareOffsets, 0.6))],
        explains: Vec::new(),
        coverage: Default::default(),
        gaps: Vec::new(),
    });
    result.skipped = vec!["Audit".into()];
    let report = report("orders", result, false, true);
    let why = report.diagnosis.unwrap();
    assert!(why.fail);
    assert_eq!(why.causes.len(), 3);
    let data = serde_json::to_value(why).unwrap();
    assert_eq!(data["topics"], json!(["Orders", "Returns"]));
    assert_eq!(data["skipped"], json!(["Audit"]));
    assert_eq!(data["causes"][0]["rule"], "consumption_disabled");
    assert_eq!(data["causes"][0]["explains"][0]["rule"], "consume_delay");
    assert_eq!(data["causes"][1]["rule"], "retry_queue_growing");
    assert_eq!(data["causes"][2]["topic"], "Returns");
    assert_eq!(data["causes"][2]["rule"], "consume_delay");
}

#[test]
fn inapplicable_rules_do_not_count_and_the_display_limit_is_global() {
    let ruled = |rule| {
        assessed(
            rule,
            RuleOutcome::RuledOut(Comparison {
                metric: "max_queue_share",
                actual: RuleValue::Share(0.2),
                condition: Condition::AtLeast,
                threshold: RuleValue::Share(0.7),
            }),
        )
    };
    for (all, shown) in [(false, 2), (true, 3)] {
        let mut result = diagnosis(vec![
            assessed("inactive", RuleOutcome::NotApplicable),
            ruled("a"),
            ruled("b"),
        ]);
        result.topics.push(TopicDiagnosis {
            topic: Some("Audit".into()),
            lag: None,
            rules: vec![ruled("c")],
            explains: vec![],
            coverage: Default::default(),
            gaps: vec![],
        });
        let why = report("group", result, all, true).diagnosis.unwrap();
        assert!(!why.fail);
        assert_eq!(why.ruled_out_total, 3);
        assert_eq!(why.ruled_out.len(), shown);
        let data = serde_json::to_value(why).unwrap();
        assert_eq!(
            data["ruledOut"][0],
            json!({"rule":"a","topic":"Orders","metric":"max_queue_share",
            "actual":0.2,"unit":"share","condition":">=","threshold":0.7})
        );
    }
}

#[test]
fn incomplete_selection_and_gaps_outside_the_rule_table_stay_visible() {
    let mut result = diagnosis(vec![]);
    result.selection = Some(BrokerCoverage::new(Some(2), 1, [("a", GapReason::Timeout)]));
    result.protection_unknown.insert("b".into());
    result.topics[0].gaps.push(EvidenceGap {
        source: EvidenceSource::TopicRoute,
        reason: GapReason::PermissionDenied,
    });
    let report = report("group", result, false, false);
    assert_eq!(report.exit_code(false), 70);
    assert_eq!(report.exit_code(true), 0);
    let table = report.table(&crate::next::render::Identity {
        context: None,
        cluster: "east".into(),
        registered: false,
    });
    for part in [
        "topic_selection",
        "timed out",
        "disableConsumeIfConsumerReadSlowly",
        "topic_route",
        "permission denied",
    ] {
        assert!(table.contains(part), "{part} in {table}");
    }
}

#[test]
fn a_target_that_cannot_be_copied_never_falls_back_to_another_cluster() {
    let mut output = report("readers", diagnosis(vec![]), false, false);
    output.finish(None).unwrap();
    let text = output.table(&crate::next::render::Identity {
        context: Some("east".into()),
        cluster: "east".into(),
        registered: true,
    });
    assert!(text.contains("cannot be copied safely"));
    assert!(text.ends_with("Next  rocketmq-rs get --help\n"));
}

#[test]
fn rounding_does_not_turn_an_excluded_share_into_the_threshold() {
    assert_eq!(display(RuleValue::Share(0.6999)), "69.99%");
    assert_eq!(display(RuleValue::Share(0.7)), "70.0%");
    assert_eq!(display(RuleValue::Share(0.9999)), "99.99%");
}

#[test]
fn missing_measurements_keep_their_source_and_a_safe_read_hint() {
    let result = diagnosis(vec![assessed(
        "consume_delay",
        RuleOutcome::Unknown(vec![MissingEvidence::Measurement {
            source: EvidenceSource::ConsumerLag,
            metric: "consume_delay_ms",
        }]),
    )]);
    let mut report = report("Orders|EU", result, false, true);
    report.finish(Some(vec!["--context".into(), "east".into()])).unwrap();
    let table = report.table(&crate::next::render::Identity {
        context: Some("east".into()),
        cluster: "east".into(),
        registered: true,
    });
    assert!(table.contains("consumer_lag"));
    assert!(table.contains("consume_delay_ms"));
    assert!(
        table.contains("ls queues --on 'group/Orders|EU' --where 'idle >= 0' --context east"),
        "{table}"
    );
    assert_eq!(report.exit_code(false), 70);
}
