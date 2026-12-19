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

//! Check the CLI projection against the message observations pinned before
//! the MCP rules moved. No other path measurements are inferred from a
//! message, and the recorded alias is never needed for the comparison.

use std::fs;
use std::path::Path;

use rocketmq_admin_core::core::diagnosis::delivery::Message;
use rocketmq_admin_core::core::diagnosis::health::Gap;
use rocketmq_admin_core::core::diagnosis::{BrokerCoverage, GapReason, MissingTarget, conclusion};
use serde_json::Value;

use super::{CONSUMER_GROUP, Evidence, MessageRead, Request, Source, TOPIC_ROUTE, Target, report};

#[test]
fn a_missing_group_has_priority_over_its_unavailable_offsets() {
    let target = Target {
        topic: Some("orders"),
        consumer_group: "missing",
    };
    let missing = [super::CONSUMER_LAG].into();
    let advice = Some(&super::Advice::GroupNotFound);
    let next = super::follow(&target, Source::Live, &missing, advice);
    assert_eq!(next.args, ["ls", "groups"]);
    let offline = super::follow(&target, Source::Recording, &missing, advice);
    assert_eq!(offline.args, ["ls", "brokers"]);
}

#[test]
fn the_same_message_produces_the_saved_mcp_conclusion_and_evidence() {
    let query = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../rocketmq-ai/rocketmq-mcp-query");
    if !query.join("Cargo.toml").exists() {
        return; // The published CLI crate stands alone.
    }
    let mut checked = 0;
    for file in fs::read_dir(query.join("tests/fixtures/message_delivery")).unwrap() {
        let path = file.unwrap().path();
        let mcp: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
        let items = mcp["evidence_snapshot"]["items"].as_array().unwrap();
        let Some(item) = items
            .iter()
            .find(|i| i["id"] == "message_metadata" && i["status"] == "present")
        else {
            continue;
        };
        let row = &item["payload"]["data"];
        let mut evidence = Evidence {
            message: MessageRead::Found(Message {
                topic: row["topic"].as_str().unwrap().into(),
                queue_id: serde_json::from_value(row["queue_id"].clone()).unwrap(),
                queue_offset: row["queue_offset"].as_i64().unwrap(),
                stored_age_ms: row["stored_age_ms"].as_u64(),
                reconsume_times: serde_json::from_value(row["reconsume_times"].clone()).unwrap(),
                position: serde_json::from_value(row["position"].clone()).unwrap(),
            }),
            ..Evidence::default()
        };
        // Preserve confirmed target absences, including their priority
        // over a separately confirmed message on a different topic.
        let absent = |source: &'static str, target| {
            items
                .iter()
                .any(|i| i["id"] == source && i["status"] == "missing")
                .then(|| Gap {
                    source,
                    reason: GapReason::ObjectMissing(Some(target)),
                    coverage: BrokerCoverage::default(),
                })
        };
        evidence.gaps.route = absent(TOPIC_ROUTE, MissingTarget::Topic);
        evidence.gaps.group = absent(CONSUMER_GROUP, MissingTarget::ConsumerGroup);
        let group = mcp["target"]["consumer_group"].as_str().unwrap();
        let target = Target {
            topic: mcp["target"]["topic"].as_str(),
            consumer_group: group,
        };
        let address = "msg/orders@a:0#42".parse().unwrap();
        let request = Request::new(&address, None, Some(group), true, true).unwrap();
        let result = report(&target, &evidence, Source::Live, &request);
        let data = serde_json::to_value(result.diagnosis.unwrap()).unwrap();
        assert_eq!(data["group"], group);
        assert_eq!(data["message"]["topic"], row["topic"]);
        assert_eq!(data["message"]["queueId"], row["queue_id"]);
        assert_eq!(data["message"]["offset"], row["queue_offset"]);
        let causes = data["causes"].as_array().unwrap();
        let expected: Vec<_> = mcp["root_causes"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|cause| {
                let id = cause["rule_id"].as_str().unwrap();
                id.starts_with("message_") || id == conclusion::TARGET_NOT_FOUND
            })
            .collect();
        assert_eq!(causes.len(), expected.len(), "{path:?}");
        for (actual, original) in causes.iter().zip(expected) {
            assert_eq!(actual["rule"], original["rule_id"], "{path:?}");
            assert_eq!(actual["evidence"], original["evidence_refs"], "{path:?}");
            if actual["rule"] != conclusion::TARGET_NOT_FOUND {
                assert_eq!(actual["reason"], original["reasoning"], "{path:?}");
            }
        }
        checked += 1;
    }
    assert!(checked >= 19);
}
