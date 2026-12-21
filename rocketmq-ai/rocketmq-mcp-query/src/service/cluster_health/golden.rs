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

//! Full MCP cluster health reports captured before moving the rules.
//! Keep both collection and report timestamps fixed.

use super::broker_inventory;
use super::evaluate;
use super::replication_summary;
use super::tests::{args, in_sync, instance, replication, rows};
use super::ClusterHealthEvidence;
use crate::model::contract::with_observed_at;
use crate::model::diagnosis::DiagnosisReport;
use crate::tools::cluster_tools::BrokerSummary;
use crate::tools::executor::{NotFoundEntity, ToolExecutionError, ToolFailure, ToolRejection};
use crate::tools::infrastructure_tools::GetHaStatusOutput;

const NOW: &str = "2026-10-10T12:00:00.000Z";

fn check_report(case: &str, report: DiagnosisReport) {
    let actual = serde_json::to_string(&report).unwrap();
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/cluster_health")
        .join(format!("{case}.json"));
    let expected = std::fs::read_to_string(&path).unwrap_or_else(|error| panic!("{}: {error}", path.display()));
    assert_eq!(actual, expected, "MCP diagnosis changed for {case}");
}

fn check(case: &str, rows: Result<Vec<BrokerSummary>, ToolFailure>, ha: Result<GetHaStatusOutput, ToolFailure>) {
    with_observed_at(NOW, || {
        let args = args();
        let inventory = rows.map(|rows| broker_inventory(&args.cluster, rows, NOW.to_string()));
        let replication = ha.map(|ha| replication_summary(&args.cluster, ha, inventory.as_ref().ok(), NOW.to_string()));
        let evidence = ClusterHealthEvidence { inventory, replication };
        check_report(case, evaluate(&args, evidence, "production-default"));
    });
}

fn unavailable<T>() -> Result<T, ToolFailure> {
    Err(ToolFailure::Operational(ToolExecutionError::SourceUnavailable(None)))
}

fn empty_ha() -> GetHaStatusOutput {
    GetHaStatusOutput {
        cluster: args().cluster,
        brokers: Vec::new(),
        controller_sync_states: Vec::new(),
    }
}

#[test]
fn inventory_and_availability() {
    check("healthy", Ok(rows()), Ok(in_sync()));
    check("no_broker_registered", Ok(Vec::new()), Ok(empty_ha()));
    let mut brokers = rows();
    brokers.remove(2);
    let mut ha = in_sync();
    ha.brokers.truncate(1);
    check("master_missing", Ok(brokers), Ok(ha));

    for (case, index) in [("inactive_master", 0), ("inactive_replica", 3)] {
        let mut brokers = rows();
        brokers[index].broker_active = false;
        check(case, Ok(brokers), Ok(in_sync()));
    }
    let mut brokers = rows();
    brokers[0].broker_active = false;
    brokers[1].broker_active = false;
    check("multiple_inactive_same_name", Ok(brokers), Ok(in_sync()));

    check(
        "master_without_replica",
        Ok(vec![instance("broker-a", 0), instance("broker-b", 0)]),
        Ok(replication(&[], &[])),
    );
}

#[test]
fn replication_and_priority() {
    check(
        "no_in_sync_replica",
        Ok(rows()),
        Ok(replication(&[(1, false, 4096)], &[(1, true, 0)])),
    );
    check(
        "disconnected_replica",
        Ok(rows()),
        Ok(replication(&[], &[(1, true, 0)])),
    );
    let mut brokers = rows();
    brokers.push(instance("broker-a", 2));
    check(
        "replica_not_in_sync",
        Ok(brokers),
        Ok(replication(&[(1, true, 0), (2, false, 65_536)], &[(1, true, 0)])),
    );
    let mut ha = in_sync();
    let mut replica = replication(&[(1, false, 4096)], &[]).brokers.remove(0);
    replica.broker_id = 1;
    ha.brokers.push(replica);
    check("ignore_non_master_ha", Ok(rows()), Ok(ha));

    // A high finding outranks the earlier medium finding with the same recommended action.
    let mut brokers = rows();
    brokers[3].broker_active = false;
    check(
        "replication_priority",
        Ok(brokers),
        Ok(replication(&[], &[(1, true, 0)])),
    );

    // Two critical findings, both replication rules, and two low findings.
    let mut brokers = rows();
    brokers[0].broker_active = false;
    brokers[3].version = "V5_2_0".to_string();
    brokers.push(instance("broker-b", 2));
    brokers.push(instance("broker-c", 1));
    brokers.push(instance("broker-d", 0));
    check(
        "ordered_findings",
        Ok(brokers),
        Ok(replication(&[(1, false, 131_072)], &[(1, true, 0), (2, false, 2048)])),
    );
}

#[test]
fn versions_and_bounded_names() {
    let mut brokers = rows();
    brokers[2].version = "V5_2_0".to_string();
    brokers[3].version = "V5_2_0".to_string();
    check("version_tie", Ok(brokers), Ok(in_sync()));
    let mut brokers = rows();
    brokers[0].version = "V5_2_0".to_string();
    brokers[1].version = "V5_1_0".to_string();
    check("version_frequency", Ok(brokers), Ok(in_sync()));

    // Reverse order makes the sorted prefix distinguishable from the first ten inputs.
    let mut brokers = Vec::new();
    for i in (0..12).rev() {
        let mut replica = instance(&format!("replica-only-{i:02}"), 1);
        replica.broker_active = false;
        replica.version = format!("V5_2_{i:02}");
        brokers.push(replica);
        brokers.push(instance(&format!("master-only-{i:02}"), 0));
    }
    check("capped_inventory_and_versions", Ok(brokers), Ok(empty_ha()));

    let mut brokers = Vec::new();
    let mut ha = empty_ha();
    for i in (0..12).rev() {
        let pair = replication(&[(1, false, 4096)], &[(1, true, 0), (2, false, 8192 + i)]);
        for mut master in pair.brokers {
            master.broker_name.push_str(&format!("-{i:02}"));
            brokers.push(instance(&master.broker_name, 0));
            for connection in &mut master.connections {
                connection.replica.broker_name.clone_from(&master.broker_name);
                brokers.push(instance(&master.broker_name, connection.replica.broker_id));
            }
            ha.brokers.push(master);
        }
    }
    check("capped_replication", Ok(brokers), Ok(ha));
}

#[test]
fn missing_and_partial_reads() {
    check("both_unavailable", unavailable(), unavailable());
    check(
        "inventory_unavailable",
        unavailable(),
        Ok(replication(&[(1, false, 4096)], &[])),
    );
    check(
        "cluster_not_found",
        Err(ToolFailure::not_found(NotFoundEntity::Cluster)),
        Ok(empty_ha()),
    );
    check("ha_unavailable", Ok(rows()), unavailable());
    check("empty_inventory_ha_unavailable", Ok(Vec::new()), unavailable());
    let mut brokers = rows();
    brokers[1].broker_active = false;
    check(
        "ha_timeout_with_finding",
        Ok(brokers),
        Err(ToolFailure::Rejected(ToolRejection::TimedOut { timeout_ms: 5000 })),
    );
    let mut ha = in_sync();
    ha.brokers.truncate(1);
    check("partial_ha", Ok(rows()), Ok(ha));
    let mut ha = replication(&[(1, false, 4096)], &[]);
    ha.brokers.truncate(1);
    check("partial_ha_with_finding", Ok(rows()), Ok(ha));
}
