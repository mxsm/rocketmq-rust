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

//! Project MCP observations into the shared cluster health rules and
//! render their findings alongside the original evidence summaries.

use rocketmq_admin_core::core::diagnosis::cluster::evidence_id::{BROKER_INVENTORY, HA_STATUS};
use rocketmq_admin_core::core::diagnosis::cluster::{
    self, Advice, BrokerInventory, Instance, ReplicationSummary, CLUSTER_HEALTH_RULES_VERSION,
};
use rocketmq_admin_core::core::diagnosis::health::{Outcome, Rows};
use rocketmq_admin_core::core::infrastructure_observation::BrokerHaObservation;
use serde_json::json;

use crate::model::diagnosis::DiagnosisReport;
use crate::model::diagnosis::EvidenceKind;
use crate::model::diagnosis::EvidenceSnapshot;
use crate::model::diagnosis::MetricWatchItem;
use crate::model::diagnosis::Recommendation;
use crate::service::diagnosis_service;
use crate::service::diagnosis_service::HealthFinding;
use crate::service::diagnosis_service::HealthReport;
use crate::service::diagnosis_snapshot;
use crate::tools::cluster_tools::BrokerSummary;
use crate::tools::diagnosis_tools::GetClusterHealthArgs;
use crate::tools::executor::ToolFailure;
use crate::tools::infrastructure_tools::GetHaStatusOutput;

pub(crate) const CLUSTER_HEALTH_EVIDENCE_VERSION: &str = "rocketmq-mcp.evidence.cluster-health.v1";

/// What the replication evidence adds to the confidence of a report, in thousandths.
const CONFIDENCE_WEIGHTS: &[(&str, u16)] = &[(HA_STATUS, 350)];

/// MCP always supplies activity and version, including an empty version string.
pub(crate) fn broker_inventory(cluster: &str, rows: Vec<BrokerSummary>, generated_at: String) -> BrokerInventory {
    let instances = rows
        .into_iter()
        .map(|row| Instance {
            broker_name: row.broker_name,
            broker_id: row.broker_id,
            broker_active: Some(row.broker_active),
            version: Some(row.version),
        })
        .collect::<Vec<_>>();
    BrokerInventory::from_rows(cluster, &instances, generated_at)
}

/// The report names the configured cluster even if the HA response uses a physical name.
pub(crate) fn replication_summary(
    cluster: &str,
    ha: GetHaStatusOutput,
    inventory: Option<&BrokerInventory>,
    generated_at: String,
) -> ReplicationSummary {
    let observations: Rows<BrokerHaObservation> = ha.into();
    ReplicationSummary::from_ha(cluster, &observations.rows, inventory, generated_at)
}

/// The evidence one cluster health check is evaluated on. Without the inventory the health is
/// unknown; without the replication summary its rules stay silent.
pub(crate) struct ClusterHealthEvidence {
    pub inventory: Result<BrokerInventory, ToolFailure>,
    pub replication: Result<ReplicationSummary, ToolFailure>,
}

impl ClusterHealthEvidence {
    fn snapshot(&self, args: &GetClusterHealthArgs) -> EvidenceSnapshot {
        let query_hash = diagnosis_snapshot::query_hash(&[&args.cluster]);
        let items = vec![
            diagnosis_snapshot::item(
                BROKER_INVENTORY,
                "rocketmq_list_brokers",
                EvidenceKind::BrokerInventory,
                &query_hash,
                &self.inventory,
            ),
            diagnosis_snapshot::item(
                HA_STATUS,
                "rocketmq_get_ha_status",
                EvidenceKind::HaStatus,
                &query_hash,
                &self.replication,
            ),
        ];
        diagnosis_snapshot::snapshot(
            CLUSTER_HEALTH_EVIDENCE_VERSION,
            query_hash,
            &args.cluster,
            json!({}),
            items,
        )
    }
}

/// Evaluates the rules on `evidence` and writes the report.
pub(crate) fn evaluate(
    args: &GetClusterHealthArgs,
    evidence: ClusterHealthEvidence,
    policy_profile: &str,
) -> DiagnosisReport {
    let snapshot = evidence.snapshot(args);
    let observations = cluster::Evidence {
        inventory: evidence.inventory.as_ref().ok(),
        replication: evidence.replication.as_ref().ok(),
        gaps: cluster::Gaps::default(),
    };
    // MCP v1 reports positive findings. The snapshot retains the original source failures.
    let findings = cluster::assess(&observations)
        .into_iter()
        .filter_map(|assessment| {
            let Outcome::Holds(result) = assessment.outcome else {
                return None;
            };
            Some(HealthFinding::from_core(assessment.rule_id, result))
        })
        .collect();
    let healthy_summary = evidence
        .inventory
        .as_ref()
        .map(|inventory| {
            format!(
                "{} instances of {} Brokers answer and no rule found a problem.",
                inventory.instance_count, inventory.broker_count
            )
        })
        .unwrap_or_default();
    diagnosis_service::build_health_report(HealthReport {
        report_type: "cluster_health",
        rules_version: CLUSTER_HEALTH_RULES_VERSION,
        target: json!({}),
        subject: format!("Cluster {}", args.cluster),
        policy_profile,
        missing_primary: evidence.inventory.is_err().then_some("Broker inventory"),
        healthy_summary,
        confidence: match &evidence.inventory {
            Ok(_) => diagnosis_service::weighted_confidence(&snapshot, 600, CONFIDENCE_WEIGHTS),
            Err(_) => 0.20,
        },
        findings,
        risks: vec![
            "This check does not look inside a Broker: an instance that answers can still be unhealthy.".to_string(),
        ],
        follow_up_metrics: vec![
            MetricWatchItem {
                name: "inactive_instance_count".to_string(),
                target: "cluster".to_string(),
                reason: "Shows whether every registered instance answers.".to_string(),
            },
            MetricWatchItem {
                name: "masters_without_in_sync_replica_count".to_string(),
                target: "cluster".to_string(),
                reason: "Shows whether every master can be lost without losing messages.".to_string(),
            },
        ],
        snapshot,
    })
}

/// Recommends the Broker health diagnosis for the Brokers a finding names.
fn diagnose_brokers(priority: &str, rationale: &str) -> Recommendation {
    Recommendation {
        action: "Run rocketmq_diagnose_broker_health for each Broker the finding names.".to_string(),
        priority: priority.to_string(),
        rationale: rationale.to_string(),
        risk: "None. The diagnosis is read-only.".to_string(),
        verification: "The next cluster health check no longer names the Broker.".to_string(),
    }
}

impl From<Advice> for Recommendation {
    fn from(advice: Advice) -> Self {
        match advice {
            Advice::NoBrokerRegistered => Recommendation {
                action: "Check that the Brokers run and register with the NameServer this server is configured for."
                    .to_string(),
                priority: "high".to_string(),
                rationale: "Without a Broker the cluster accepts and delivers no message.".to_string(),
                risk: "None. Checking is read-only.".to_string(),
                verification: "rocketmq_list_brokers lists the Brokers.".to_string(),
            },
            Advice::MasterMissing => diagnose_brokers(
                "high",
                "Producers write to the master only, so the queues of such a Broker accept no messages.",
            ),
            Advice::BrokerInstanceInactive => diagnose_brokers(
                "high",
                "An instance that does not answer serves no client, or this server cannot reach it.",
            ),
            Advice::NoInSyncReplica => diagnose_brokers(
                "high",
                "Losing such a master loses the messages that were not replicated.",
            ),
            Advice::ReplicaNotInSync => diagnose_brokers(
                "medium",
                "A replica that is behind cannot take over without losing what it has not received.",
            ),
            Advice::MasterWithoutReplica => Recommendation {
                action: "Decide whether those Brokers are meant to run without a replica.".to_string(),
                priority: "low".to_string(),
                rationale: "Losing a master without a replica makes its queues unavailable and can lose their \
                            messages."
                    .to_string(),
                risk: "A development cluster often runs without replicas on purpose.".to_string(),
                verification: "rocketmq_list_brokers lists a replica for each master that needs one.".to_string(),
            },
            Advice::VersionSkew => Recommendation {
                action: "Check whether an upgrade is in progress; if not, plan to bring the Brokers to one version."
                    .to_string(),
                priority: "low".to_string(),
                rationale: "Instances of different versions can behave differently for the same request.".to_string(),
                risk: "A rolling upgrade passes through this state on purpose.".to_string(),
                verification: "rocketmq_list_brokers reports one version.".to_string(),
            },
        }
    }
}

#[cfg(test)]
mod golden;

#[cfg(test)]
mod tests {
    use rocketmq_admin_core::core::diagnosis::cluster::VersionCount;

    use super::*;
    use crate::model::diagnosis::EvidenceStatus;
    use crate::model::diagnosis::Severity;
    use crate::service::broker_health_diagnosis::fixtures::ha;
    use crate::service::diagnosis_evidence::LISTED_BROKER_LIMIT;
    use crate::tools::executor::ToolExecutionError;
    use crate::tools::infrastructure_tools::BrokerHaObservation;

    const NOW: &str = "2026-10-10T12:00:00.000Z";

    pub(super) fn args() -> GetClusterHealthArgs {
        GetClusterHealthArgs {
            cluster: "local-dev".to_string(),
        }
    }

    pub(super) fn instance(broker_name: &str, broker_id: u64) -> BrokerSummary {
        BrokerSummary {
            cluster: "local-dev".to_string(),
            broker_name: broker_name.to_string(),
            broker_id,
            broker_addr: "127.0.0.1:10911".to_string(),
            version: "V5_3_0".to_string(),
            in_tps: "10.0".to_string(),
            out_tps: "10.0".to_string(),
            timer_progress: "0".to_string(),
            page_cache_lock_time_millis: "0".to_string(),
            hour: "0".to_string(),
            space: "0".to_string(),
            broker_active: true,
        }
    }

    /// Two Brokers, each a master with one replica.
    pub(super) fn rows() -> Vec<BrokerSummary> {
        vec![
            instance("broker-a", 0),
            instance("broker-a", 1),
            instance("broker-b", 0),
            instance("broker-b", 1),
        ]
    }

    /// The replication view of `broker-a` and `broker-b`: one connection per entry of each,
    /// `(replica id, in sync, bytes behind)`.
    pub(super) fn replication(broker_a: &[(u64, bool, i64)], broker_b: &[(u64, bool, i64)]) -> GetHaStatusOutput {
        let master = |broker_name: &str, replicas: &[(u64, bool, i64)]| BrokerHaObservation {
            broker_name: broker_name.to_string(),
            ..ha(replicas).brokers.remove(0)
        };
        GetHaStatusOutput {
            cluster: "local-dev".to_string(),
            brokers: vec![master("broker-a", broker_a), master("broker-b", broker_b)],
            controller_sync_states: Vec::new(),
        }
    }

    fn diagnose(rows: &[BrokerSummary], ha: Option<&GetHaStatusOutput>) -> DiagnosisReport {
        let inventory = broker_inventory("local-dev", rows.to_vec(), NOW.to_string());
        let replication = match ha {
            Some(ha) => Ok(replication_summary(
                "local-dev",
                ha.clone(),
                Some(&inventory),
                NOW.to_string(),
            )),
            None => Err(ToolFailure::Operational(ToolExecutionError::SourceUnavailable(None))),
        };
        evaluate(
            &args(),
            ClusterHealthEvidence {
                inventory: Ok(inventory),
                replication,
            },
            "production-default",
        )
    }

    fn rule_ids(report: &DiagnosisReport) -> Vec<&str> {
        report.root_causes.iter().map(|cause| cause.rule_id.as_str()).collect()
    }

    pub(super) fn in_sync() -> GetHaStatusOutput {
        replication(&[(1, true, 0)], &[(1, true, 0)])
    }

    #[test]
    fn a_cluster_whose_instances_answer_and_replicate_is_healthy() {
        let report = diagnose(&rows(), Some(&in_sync()));

        assert_eq!(report.report_type, "cluster_health");
        assert_eq!(report.rules_version, CLUSTER_HEALTH_RULES_VERSION);
        assert_eq!(report.evidence_version, CLUSTER_HEALTH_EVIDENCE_VERSION);
        assert_eq!(report.severity, Severity::Healthy);
        assert!(!report.partial);
        assert_eq!(report.confidence, 0.95);
        assert_eq!(
            report.summary,
            "Cluster local-dev is Healthy: 4 instances of 2 Brokers answer and no rule found a problem."
        );
        assert_eq!(report.evidence_refs, ["broker_inventory", "ha_status"]);
    }

    #[test]
    fn the_inventory_counts_instances_and_lists_a_bounded_number_of_names() {
        let mut rows = (0..25)
            .map(|index| instance(&format!("broker-{index:02}"), 0))
            .collect::<Vec<_>>();
        rows.push(instance("broker-00", 1));
        rows[3].broker_active = false;
        rows[4].version = "V5_2_0".to_string();

        let inventory = broker_inventory("local-dev", rows, NOW.to_string());

        assert_eq!(inventory.broker_count, 25);
        assert_eq!(inventory.instance_count, 26);
        assert_eq!(inventory.master_count, 25);
        assert_eq!(inventory.replica_count, 1);
        assert_eq!(inventory.inactive_instance_count, 1);
        assert_eq!(inventory.inactive_master_count, 1);
        assert_eq!(inventory.inactive_brokers, ["broker-03"]);
        assert_eq!(inventory.masters_without_replica_count, 24);
        assert_eq!(inventory.masters_without_replica.len(), LISTED_BROKER_LIMIT);
        assert_eq!(inventory.masters_without_replica[0], "broker-01");
        assert_eq!(
            inventory.versions,
            [
                VersionCount {
                    version: "V5_3_0".to_string(),
                    instance_count: 25
                },
                VersionCount {
                    version: "V5_2_0".to_string(),
                    instance_count: 1
                },
            ]
        );
        let serialized = serde_json::to_value(&inventory).unwrap();
        assert!(
            serialized.get("replicas").is_none(),
            "the per-Broker map is not published"
        );
    }

    #[test]
    fn projection_keeps_empty_versions_and_uses_the_configured_cluster() {
        let mut brokers = rows();
        brokers[0].version.clear();
        let inventory = broker_inventory("configured", brokers, NOW.to_string());
        assert_eq!(inventory.versions.len(), 2);
        assert_eq!(inventory.versions[1].version, "");
        assert_eq!(inventory.versions[1].instance_count, 1);

        let summary = replication_summary("configured", in_sync(), Some(&inventory), NOW.to_string());
        assert_eq!(inventory.cluster, "configured");
        assert_eq!(summary.cluster, "configured");
    }

    #[test]
    fn no_broker_registered_fires_for_an_empty_cluster() {
        let report = diagnose(&[], None);

        assert_eq!(rule_ids(&report), ["no_broker_registered"]);
        assert_eq!(report.severity, Severity::Critical);
    }

    #[test]
    fn master_missing_names_the_brokers_without_a_master() {
        let rows = vec![
            instance("broker-a", 0),
            instance("broker-b", 1),
            instance("broker-b", 2),
        ];

        let report = diagnose(&rows, None);

        assert_eq!(rule_ids(&report)[0], "master_missing");
        assert_eq!(report.severity, Severity::Critical);
        assert_eq!(
            report.root_causes[0].reasoning,
            "1 of 2 Brokers have no instance registered with id 0: broker-b."
        );
        assert!(report.recommendations[0]
            .action
            .contains("rocketmq_diagnose_broker_health"));
    }

    #[test]
    fn broker_instance_inactive_is_critical_for_a_master_and_medium_for_a_replica() {
        let with_inactive = |index: usize| {
            let mut rows = rows();
            rows[index].broker_active = false;
            diagnose(&rows, Some(&in_sync()))
        };

        let master = with_inactive(0);
        assert_eq!(rule_ids(&master), ["broker_instance_inactive"]);
        assert_eq!(master.severity, Severity::Critical);
        assert_eq!(master.root_causes[0].cause, "A master does not answer");

        let replica = with_inactive(3);
        assert_eq!(replica.severity, Severity::Medium);
        assert_eq!(
            replica.root_causes[0].reasoning,
            "1 of 4 instances are registered but did not answer, 0 of them masters. Brokers: broker-b."
        );
    }

    #[test]
    fn no_in_sync_replica_fires_for_a_master_whose_replicas_all_lag_or_are_not_connected() {
        // broker-a: its replica is connected and behind. broker-b: its replica is not connected.
        let report = diagnose(&rows(), Some(&replication(&[(1, false, 4_096)], &[])));

        assert_eq!(rule_ids(&report), ["no_in_sync_replica"]);
        assert_eq!(report.severity, Severity::High);
        assert_eq!(
            report.root_causes[0].reasoning,
            "2 of 2 masters have replicas and none of them in sync: broker-a, broker-b."
        );
        assert_eq!(report.root_causes[0].evidence_refs, ["ha_status"]);
    }

    #[test]
    fn replica_not_in_sync_fires_for_a_master_with_one_replica_in_sync_and_one_behind() {
        let mut rows = rows();
        rows.push(instance("broker-a", 2));

        let report = diagnose(
            &rows,
            Some(&replication(&[(1, true, 0), (2, false, 65_536)], &[(1, true, 0)])),
        );

        assert_eq!(rule_ids(&report), ["replica_not_in_sync"]);
        assert_eq!(report.severity, Severity::Medium);
        assert_eq!(
            report.root_causes[0].reasoning,
            "1 of 2 masters have a replica that is not in sync, the furthest 65536 bytes behind: broker-a."
        );
    }

    #[test]
    fn master_without_replica_and_version_skew_are_low_findings() {
        let mut rows = vec![instance("broker-a", 0), instance("broker-b", 0)];
        rows[1].version = "V5_2_0".to_string();

        let report = diagnose(&rows, Some(&replication(&[], &[])));

        assert_eq!(rule_ids(&report), ["master_without_replica", "version_skew"]);
        assert_eq!(report.severity, Severity::Low);
        assert_eq!(
            report.root_causes[1].reasoning,
            "2 versions are in use: V5_2_0 on 1 instances, V5_3_0 on 1 instances."
        );
    }

    #[test]
    fn a_failed_replication_read_silences_its_rules_and_leaves_a_partial_report() {
        let report = diagnose(&rows(), None);

        assert!(report.partial);
        assert_eq!(report.missing_evidence, ["ha_status"]);
        assert_eq!(report.severity, Severity::Healthy);
        assert_eq!(report.confidence, 0.6);
        assert_eq!(
            report
                .evidence_snapshot
                .items
                .iter()
                .find(|item| item.id == "ha_status")
                .unwrap()
                .status,
            EvidenceStatus::Unavailable
        );
    }

    #[test]
    fn the_health_is_unknown_without_the_inventory() {
        let report = evaluate(
            &args(),
            ClusterHealthEvidence {
                inventory: Err(ToolFailure::Operational(ToolExecutionError::SourceUnavailable(None))),
                replication: Err(ToolFailure::Operational(ToolExecutionError::SourceUnavailable(None))),
            },
            "production-default",
        );

        assert_eq!(report.severity, Severity::Unknown);
        assert_eq!(
            report.summary,
            "Cluster local-dev health is Unknown because Broker inventory evidence is missing."
        );
        assert!(report.root_causes.is_empty());
        assert_eq!(report.confidence, 0.20);
    }
}
