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

//! Feed the same saved observations into the CLI and MCP presentations.
//! A checkout contains both workspaces. A published CLI crate stands alone.

use std::fs;
use std::path::Path;

use rocketmq_admin_core::core::diagnosis::broker::{Diagnostics, Evidence, Instance};
use rocketmq_admin_core::core::diagnosis::health::Rows;
use rocketmq_admin_core::core::diagnosis::{GapReason, conclusion};
use serde_json::Value;

use super::{Request, report};

fn evidence(report: &Value) -> Evidence {
    let items = report["evidence_snapshot"]["items"].as_array().unwrap();
    let item = |id: &str| items.iter().find(|item| item["id"] == id).unwrap();
    let rows = |id: &str| item(id)["payload"]["data"]["brokers"].as_array();
    let summary = match rows("broker_summary") {
        Some(values) => Rows::complete(
            values
                .iter()
                .map(|row| Instance {
                    broker_id: row["broker_id"].as_u64().unwrap(),
                    broker_active: row["broker_active"].as_bool(),
                })
                .collect(),
        ),
        None if item("broker_summary")["error_code"] == "not_found" => Rows::missing(GapReason::ObjectMissing(None)),
        None => Rows::missing(GapReason::Unreachable),
    };
    let diagnostics = match rows("broker_diagnostics") {
        Some(values) => Rows::complete(
            values
                .iter()
                .map(|row| Diagnostics {
                    broker_id: row["broker_id"].as_u64().unwrap(),
                    readiness: serde_json::from_value(row["readiness"].clone()).unwrap(),
                    store_health: serde_json::from_value(row["store_health"].clone()).unwrap(),
                    failed_phase_count: row["recovery"]["failed_phase_count"].as_u64(),
                    index_rebuild_failed: row["background_index_rebuild"]["state"]
                        .as_str()
                        .map(|state| state == "failed"),
                })
                .collect(),
        ),
        None => Rows::missing(GapReason::Unreachable),
    };
    Evidence {
        summary,
        diagnostics,
        config: match rows("broker_config") {
            Some(values) => Rows::complete(serde_json::from_value(Value::Array(values.clone())).unwrap()),
            None => Rows::missing(GapReason::Unreachable),
        },
        ha: match rows("ha_status") {
            Some(values) => Rows::complete(serde_json::from_value(Value::Array(values.clone())).unwrap()),
            None => Rows::missing(GapReason::Unreachable),
        },
    }
}

#[test]
fn broker_causes_including_ties_match_the_saved_mcp_reports() {
    let query = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../rocketmq-ai/rocketmq-mcp-query");
    if !query.join("Cargo.toml").exists() {
        return;
    }
    let mut checked = 0;
    for file in fs::read_dir(query.join("tests/fixtures/broker_health")).unwrap() {
        let path = file.unwrap().path();
        let mcp: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
        let name = mcp["target"]["broker_name"].as_str().unwrap();
        let address = format!("broker/{name}").parse().unwrap();
        let request = Request::new(&address, None, None, true, true).unwrap();
        let result = report(name, &evidence(&mcp), None, &request);
        let expected = mcp["root_causes"].as_array().unwrap();
        assert_eq!(result.exit_code(false) == 1, !expected.is_empty(), "{path:?}");
        let data = serde_json::to_value(result.diagnosis.unwrap()).unwrap();
        assert_eq!(data["broker"], name);
        let causes = data["causes"].as_array().unwrap();
        assert_eq!(causes.len(), expected.len(), "{path:?}");
        for (actual, original) in causes.iter().zip(expected) {
            assert_eq!(actual["rule"], original["rule_id"], "{path:?}");
            assert_eq!(actual["evidence"], original["evidence_refs"], "{path:?}");
            // The MCP absent-target explanation names the tool used there.
            if original["rule_id"] != conclusion::TARGET_NOT_FOUND {
                assert_eq!(actual["reason"], original["reasoning"], "{path:?}");
            } else {
                assert!(actual["reason"].as_str().unwrap().contains(name));
            }
        }
        checked += 1;
    }
    assert!(checked >= 25);
}
