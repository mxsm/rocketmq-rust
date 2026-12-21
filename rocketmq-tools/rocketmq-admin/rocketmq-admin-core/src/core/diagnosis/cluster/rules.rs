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

//! Rules run in report order. An observed failure can establish a cause
//! despite a gap. Inferring absence from registration requires full coverage.

use super::evidence_id::{BROKER_ACTIVITY, BROKER_INVENTORY, BROKER_VERSION, HA_STATUS};
use super::{Advice, BrokerInventory, Evidence, ReplicationSummary};
use crate::core::diagnosis::health::{Assessment, Finding, Gap, Outcome};
use crate::core::diagnosis::{
    BrokerCoverage, Comparison, Condition, GapReason, RuleValue, Severity, LISTED_BROKER_LIMIT,
};

type Decision = Outcome<Advice>;
type Rule = fn(&BrokerInventory, &Evidence<'_>) -> Decision;

const RULES: &[(&str, Rule)] = &[
    ("no_broker_registered", no_broker_registered),
    ("master_missing", master_missing),
    ("broker_instance_inactive", broker_instance_inactive),
    ("no_in_sync_replica", no_in_sync_replica),
    ("replica_not_in_sync", replica_not_in_sync),
    ("master_without_replica", master_without_replica),
    ("version_skew", version_skew),
];

/// Evaluate the seven cluster checks. No finding is possible without a
/// registration inventory, even when a replication report was supplied.
pub fn assess(evidence: &Evidence<'_>) -> Vec<Assessment<Advice>> {
    RULES
        .iter()
        .map(|&(rule_id, evaluate)| Assessment {
            rule_id,
            outcome: match evidence.inventory {
                Some(inventory) => evaluate(inventory, evidence),
                None => Outcome::Unknown(vec![unavailable(&evidence.gaps.inventory, BROKER_INVENTORY)]),
            },
        })
        .collect()
}

fn unavailable(gap: &Option<Gap>, source: &'static str) -> Gap {
    gap.clone().unwrap_or_else(|| Gap {
        source,
        reason: GapReason::Unreachable,
        coverage: BrokerCoverage::default(),
    })
}

fn holds(
    advice: Advice,
    severity: Severity,
    area: &str,
    source: &'static str,
    cause: &str,
    reasoning: String,
) -> Decision {
    Outcome::Holds(Finding {
        advice,
        severity,
        area: area.to_owned(),
        cause: cause.to_owned(),
        confidence: 0.90,
        reasoning,
        evidence_refs: vec![source],
    })
}

fn excluded(metric: &'static str, actual: usize, condition: Condition, threshold: u64) -> Decision {
    Outcome::RuledOut(Comparison {
        metric,
        actual: RuleValue::Count(actual as u64),
        condition,
        threshold: RuleValue::Count(threshold),
    })
}

/// Use the observed rows only if both membership and this measurement
/// were fully covered. Explicit collector failures take precedence over
/// missing fields inferred from the counts.
fn measured(
    inventory: &Option<Gap>,
    measurement: &Option<Gap>,
    source: &'static str,
    expected: usize,
    answered: usize,
    negative: Decision,
) -> Decision {
    let mut gaps: Vec<_> = inventory.iter().chain(measurement).cloned().collect();
    if measurement.is_none() && answered != expected {
        gaps.push(Gap {
            source,
            reason: GapReason::NotSupported,
            coverage: BrokerCoverage::new(Some(expected), answered, []),
        });
    }
    if gaps.is_empty() {
        negative
    } else {
        Outcome::Unknown(gaps)
    }
}

fn names(listed: &[String], total: usize) -> String {
    let omitted = total.saturating_sub(listed.len());
    if omitted == 0 {
        listed.join(", ")
    } else {
        format!("{} and {omitted} more", listed.join(", "))
    }
}

fn no_broker_registered(inventory: &BrokerInventory, evidence: &Evidence<'_>) -> Decision {
    if inventory.instance_count > 0 {
        return excluded("instance_count", inventory.instance_count, Condition::Equal, 0);
    }
    if let Some(gap) = &evidence.gaps.inventory {
        return Outcome::Unknown(vec![gap.clone()]);
    }
    holds(
        Advice::NoBrokerRegistered,
        Severity::Critical,
        "availability",
        BROKER_INVENTORY,
        "No Broker is registered in the cluster",
        "The NameServer lists no Broker instance for the cluster.".to_owned(),
    )
}

fn master_missing(inventory: &BrokerInventory, evidence: &Evidence<'_>) -> Decision {
    if let Some(gap) = &evidence.gaps.inventory {
        return Outcome::Unknown(vec![gap.clone()]);
    }
    let missing = inventory.brokers_without_master_count;
    if missing > 0 {
        return holds(
            Advice::MasterMissing,
            Severity::Critical,
            "availability",
            BROKER_INVENTORY,
            "A Broker has no master",
            format!(
                "{} of {} Brokers have no instance registered with id 0: {}.",
                missing,
                inventory.broker_count,
                names(&inventory.brokers_without_master, missing)
            ),
        );
    }
    if inventory.broker_count == 0 {
        return Outcome::NotApplicable;
    }
    excluded("brokers_without_master_count", missing, Condition::AtLeast, 1)
}

fn broker_instance_inactive(inventory: &BrokerInventory, evidence: &Evidence<'_>) -> Decision {
    if inventory.inactive_instance_count > 0 {
        let down = inventory.inactive_master_count > 0;
        return holds(
            Advice::BrokerInstanceInactive,
            if down { Severity::Critical } else { Severity::Medium },
            "availability",
            BROKER_INVENTORY,
            if down {
                "A master does not answer"
            } else {
                "A replica does not answer"
            },
            format!(
                "{} of {} instances are registered but did not answer, {} of them masters. Brokers: {}.",
                inventory.inactive_instance_count,
                inventory.instance_count,
                inventory.inactive_master_count,
                inventory.inactive_brokers.join(", ")
            ),
        );
    }
    if inventory.instance_count == 0 && evidence.gaps.inventory.is_none() {
        return Outcome::NotApplicable;
    }
    measured(
        &evidence.gaps.inventory,
        &evidence.gaps.activity,
        BROKER_ACTIVITY,
        inventory.instance_count,
        inventory.instance_count.saturating_sub(inventory.missing_activity),
        excluded(
            "inactive_instance_count",
            inventory.inactive_instance_count,
            Condition::AtLeast,
            1,
        ),
    )
}

fn replication(
    inventory: &BrokerInventory,
    evidence: &Evidence<'_>,
    metric: &'static str,
    finding: impl FnOnce(&ReplicationSummary) -> Option<Decision>,
) -> Decision {
    // A master can report a connected replica that the NameServer has
    // not yet listed. Keep that positive independently of coverage.
    if let Some(decision) = evidence.replication.and_then(finding) {
        return decision;
    }
    if inventory.master_count == 0 && evidence.gaps.inventory.is_none() {
        return Outcome::NotApplicable;
    }
    let Some(summary) = evidence.replication else {
        let mut gaps: Vec<_> = evidence.gaps.inventory.iter().cloned().collect();
        gaps.push(unavailable(&evidence.gaps.replication, HA_STATUS));
        return Outcome::Unknown(gaps);
    };
    measured(
        &evidence.gaps.inventory,
        &evidence.gaps.replication,
        HA_STATUS,
        inventory.master_count,
        summary.master_count,
        excluded(metric, 0, Condition::AtLeast, 1),
    )
}

fn no_in_sync_replica(inventory: &BrokerInventory, evidence: &Evidence<'_>) -> Decision {
    replication(inventory, evidence, "masters_without_in_sync_replica_count", |ha| {
        let unsynced = ha.masters_without_in_sync_replica_count;
        (unsynced > 0).then(|| {
            holds(
                Advice::NoInSyncReplica,
                Severity::High,
                "replication",
                HA_STATUS,
                "A master has no replica in sync",
                format!(
                    "{} of {} masters have replicas and none of them in sync: {}.",
                    unsynced,
                    ha.master_count,
                    names(&ha.masters_without_in_sync_replica, unsynced)
                ),
            )
        })
    })
}

fn replica_not_in_sync(inventory: &BrokerInventory, evidence: &Evidence<'_>) -> Decision {
    replication(inventory, evidence, "masters_with_lagging_replica_count", |ha| {
        let lagging = ha.masters_with_lagging_replica_count;
        (lagging > 0).then(|| {
            holds(
                Advice::ReplicaNotInSync,
                Severity::Medium,
                "replication",
                HA_STATUS,
                "A replica is behind its master",
                format!(
                    "{} of {} masters have a replica that is not in sync, the furthest {} bytes behind: {}.",
                    lagging,
                    ha.master_count,
                    ha.max_replica_lag_bytes,
                    names(&ha.masters_with_lagging_replica, lagging)
                ),
            )
        })
    })
}

fn master_without_replica(inventory: &BrokerInventory, evidence: &Evidence<'_>) -> Decision {
    if let Some(gap) = &evidence.gaps.inventory {
        return Outcome::Unknown(vec![gap.clone()]);
    }
    let single = inventory.masters_without_replica_count;
    if single > 0 {
        return holds(
            Advice::MasterWithoutReplica,
            Severity::Low,
            "redundancy",
            BROKER_INVENTORY,
            "A master has no replica",
            format!(
                "{} of {} masters have no replica registered: {}.",
                single,
                inventory.master_count,
                names(&inventory.masters_without_replica, single)
            ),
        );
    }
    if inventory.master_count == 0 {
        return Outcome::NotApplicable;
    }
    excluded("masters_without_replica_count", single, Condition::AtLeast, 1)
}

fn version_skew(inventory: &BrokerInventory, evidence: &Evidence<'_>) -> Decision {
    let versions = &inventory.versions;
    if versions.len() > 1 {
        return holds(
            Advice::VersionSkew,
            Severity::Low,
            "configuration",
            BROKER_INVENTORY,
            "The Brokers run different versions",
            format!(
                "{} versions are in use: {}.",
                versions.len(),
                versions
                    .iter()
                    .take(LISTED_BROKER_LIMIT)
                    .map(|version| format!("{} on {} instances", version.version, version.instance_count))
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
        );
    }
    if inventory.instance_count < 2 && evidence.gaps.inventory.is_none() {
        return Outcome::NotApplicable;
    }
    measured(
        &evidence.gaps.inventory,
        &evidence.gaps.version,
        BROKER_VERSION,
        inventory.instance_count,
        versions.first().map_or(0, |v| v.instance_count),
        excluded("version_count", versions.len(), Condition::AtLeast, 2),
    )
}
