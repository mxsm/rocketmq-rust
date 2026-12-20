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

//! The CLI must present the same findings, including ties, for every
//! complete report captured by the standalone MCP workspace.

use std::fs;
use std::path::Path;

use rocketmq_admin_core::core::diagnosis::cluster::{BrokerInventory, Evidence, Gaps, ReplicationSummary};
use serde_json::Value;

use super::{Request, Source, report};

#[test]
fn cluster_causes_match_the_saved_mcp_reports() {
    let query = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../rocketmq-ai/rocketmq-mcp-query");
    if !query.join("Cargo.toml").exists() {
        return; // The published CLI crate stands alone.
    }
    let mut checked = 0;
    for file in fs::read_dir(query.join("tests/fixtures/cluster_health")).unwrap() {
        let path = file.unwrap().path();
        let mcp: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
        let items = mcp["evidence_snapshot"]["items"].as_array().unwrap();
        let payload = |id: &str| {
            let item = items.iter().find(|item| item["id"] == id).unwrap();
            item["payload"]["data"].clone()
        };
        let inventory: Option<BrokerInventory> = serde_json::from_value(payload("broker_inventory")).unwrap();
        let replication: Option<ReplicationSummary> = serde_json::from_value(payload("ha_status")).unwrap();
        let evidence = Evidence {
            inventory: inventory.as_ref(),
            replication: replication.as_ref(),
            gaps: Gaps::default(),
        };
        let name = mcp["cluster"].as_str().unwrap();
        let address = format!("cluster/{name}").parse().unwrap();
        let request = Request::new(&address, None, None, true, true).unwrap();
        let result = report(name, &evidence, None, Source::Live, None, &request);
        let expected = mcp["root_causes"].as_array().unwrap();
        assert_eq!(result.exit_code(false) == 1, !expected.is_empty(), "{path:?}");
        let data = serde_json::to_value(result.diagnosis.unwrap()).unwrap();
        assert_eq!(data["cluster"], name);
        let causes = data["causes"].as_array().unwrap();
        assert_eq!(causes.len(), expected.len(), "{path:?}");
        for (actual, original) in causes.iter().zip(expected) {
            assert_eq!(actual["rule"], original["rule_id"], "{path:?}");
            assert_eq!(actual["evidence"], original["evidence_refs"], "{path:?}");
            assert_eq!(actual["reason"], original["reasoning"], "{path:?}");
        }
        checked += 1;
    }
    assert!(checked >= 25);
}
