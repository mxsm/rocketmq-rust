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

use super::evidence_id::{BROKER_ACTIVITY, BROKER_INVENTORY, BROKER_VERSION, HA_STATUS};
use super::{assess, Advice, BrokerInventory, Evidence, Gaps, Instance, ReplicationSummary};
use crate::core::diagnosis::health::{Finding, Gap, Outcome};
use crate::core::diagnosis::{BrokerCoverage, GapReason, Severity, LISTED_BROKER_LIMIT};
use crate::core::infrastructure_observation::{BrokerHaObservation, HaConnectionObservation, LogicalBrokerInstance};

const EMPTY: &str = "no_broker_registered";
const MISSING: &str = "master_missing";
const INACTIVE: &str = "broker_instance_inactive";
const UNSYNCED: &str = "no_in_sync_replica";
const LAGGING: &str = "replica_not_in_sync";
const SINGLE: &str = "master_without_replica";
const SKEW: &str = "version_skew";
const RULES: [&str; 7] = [EMPTY, MISSING, INACTIVE, UNSYNCED, LAGGING, SINGLE, SKEW];
const NOW: &str = "2026-10-10T12:00:00.000Z";

fn instance(name: &str, broker_id: u64) -> Instance {
    Instance {
        broker_name: name.into(),
        broker_id,
        broker_active: Some(true),
        version: Some("V5_3_0".into()),
    }
}

fn pair() -> [Instance; 2] {
    [instance("a", 0), instance("a", 1)]
}

fn inventory(rows: &[Instance]) -> BrokerInventory {
    BrokerInventory::from_rows("east", rows, NOW.into())
}

fn master(name: &str, replicas: &[(u64, bool, i64)]) -> BrokerHaObservation {
    BrokerHaObservation {
        broker_name: name.into(),
        broker_id: 0,
        master_commit_log_max_offset: 100_000,
        in_sync_slave_count: replicas.iter().filter(|(_, synced, _)| *synced).count() as u32,
        pending_group_transfer_request_count: 0,
        pending_group_transfer_oldest_wait_millis: 0,
        group_transfer_ack_notify_count: 0,
        connections: replicas
            .iter()
            .map(|&(broker_id, in_sync, diff)| HaConnectionObservation {
                replica: LogicalBrokerInstance {
                    broker_name: name.into(),
                    broker_id,
                },
                slave_ack_offset: 100_000 - u64::try_from(diff).unwrap(),
                diff,
                in_sync,
                transferred_bytes_per_second: 0,
                transfer_from_where: 0,
            })
            .collect(),
    }
}

fn replication(inventory: &BrokerInventory, rows: &[BrokerHaObservation]) -> ReplicationSummary {
    ReplicationSummary::from_ha("east", rows, Some(inventory), NOW.into())
}

fn evidence(inventory: &BrokerInventory) -> Evidence<'_> {
    Evidence {
        inventory: Some(inventory),
        replication: None,
        gaps: Gaps::default(),
    }
}

fn gap(source: &'static str, answers: usize) -> Gap {
    Gap {
        source,
        reason: GapReason::Timeout,
        coverage: BrokerCoverage::new(Some(answers + 1), answers, [("unanswered", GapReason::Timeout)]),
    }
}

fn outcome(e: &Evidence<'_>, id: &str) -> Outcome<Advice> {
    assess(e)
        .into_iter()
        .find(|rule| rule.rule_id == id)
        .unwrap_or_else(|| panic!("missing rule {id}"))
        .outcome
}

fn unknown(e: &Evidence<'_>, id: &str, source: &str, reason: GapReason) {
    let result = outcome(e, id);
    assert!(
        matches!(&result, Outcome::Unknown(gaps) if gaps.iter().any(|g| g.source == source && g.reason == reason)),
        "{id} should report {source} as {reason:?}, got {result:?}"
    );
}

fn negative(e: &Evidence<'_>, id: &str) {
    let result = outcome(e, id);
    assert!(
        matches!(result, Outcome::RuledOut(_)),
        "{id} should be ruled out, got {result:?}"
    );
}

fn holds(e: &Evidence<'_>, id: &str, advice: Advice, severity: Severity) -> Finding<Advice> {
    let result = outcome(e, id);
    let Outcome::Holds(finding) = result else {
        panic!("{id} should hold, got {result:?}")
    };
    assert_eq!(finding.advice, advice);
    assert_eq!(finding.severity, severity);
    assert_eq!(
        finding.evidence_refs,
        [if matches!(id, UNSYNCED | LAGGING) {
            HA_STATUS
        } else {
            BROKER_INVENTORY
        }]
    );
    finding
}

#[test]
fn complete_observations_exclude_every_rule_in_contract_order() {
    let inventory = inventory(&pair());
    let ha = replication(&inventory, &[master("a", &[(1, true, 0)])]);
    let mut e = evidence(&inventory);
    e.replication = Some(&ha);
    let rules = assess(&e);
    assert_eq!(rules.iter().map(|r| r.rule_id).collect::<Vec<_>>(), RULES);
    for rule in rules {
        assert!(matches!(rule.outcome, Outcome::RuledOut(_)), "{rule:?}");
    }
}

#[test]
fn unavailable_inventory_cannot_prove_a_finding_even_with_lagging_connections() {
    let ha = ReplicationSummary::from_ha("east", &[master("a", &[(1, false, 20)])], None, NOW.into());
    assert_eq!(ha.masters_without_in_sync_replica_count, 1);
    let mut e = Evidence {
        inventory: None,
        replication: Some(&ha),
        gaps: Gaps::default(),
    };
    for rule in RULES {
        unknown(&e, rule, BROKER_INVENTORY, GapReason::Unreachable);
    }
    e.gaps.inventory = Some(gap(BROKER_INVENTORY, 0));
    for rule in RULES {
        unknown(&e, rule, BROKER_INVENTORY, GapReason::Timeout);
    }
}

#[test]
fn only_a_confirmed_empty_inventory_proves_no_broker_registered() {
    let empty = inventory(&[]);
    let mut e = evidence(&empty);
    holds(&e, EMPTY, Advice::NoBrokerRegistered, Severity::Critical);
    for id in [UNSYNCED, LAGGING] {
        assert_eq!(outcome(&e, id), Outcome::NotApplicable);
    }
    e.gaps.inventory = Some(gap(BROKER_INVENTORY, 0));
    unknown(&e, EMPTY, BROKER_INVENTORY, GapReason::Timeout);

    let present = inventory(&pair());
    e.inventory = Some(&present);
    e.gaps.inventory = Some(gap(BROKER_INVENTORY, 2));
    negative(&e, EMPTY);
    for id in [MISSING, SINGLE] {
        unknown(&e, id, BROKER_INVENTORY, GapReason::Timeout);
    }
}

#[test]
fn membership_is_per_logical_name_and_independent_of_runtime_and_ha() {
    let rows = [instance("a", 0), instance("b", 2), instance("b", 1)];
    let mixed = inventory(&rows);
    let mut e = evidence(&mixed);
    e.gaps.activity = Some(gap(BROKER_ACTIVITY, 2));
    e.gaps.version = Some(gap(BROKER_VERSION, 2));
    let missing = holds(&e, MISSING, Advice::MasterMissing, Severity::Critical);
    assert_eq!(
        missing.reasoning,
        "1 of 2 Brokers have no instance registered with id 0: b."
    );
    let single = holds(&e, SINGLE, Advice::MasterWithoutReplica, Severity::Low);
    assert_eq!(single.reasoning, "1 of 1 masters have no replica registered: a.");

    let orphan = inventory(&rows[1..]);
    let e = evidence(&orphan);
    holds(&e, MISSING, Advice::MasterMissing, Severity::Critical);
    for id in [UNSYNCED, LAGGING] {
        assert_eq!(outcome(&e, id), Outcome::NotApplicable);
    }
}

#[test]
fn missing_activity_is_not_inactivity_and_an_observed_failure_sets_severity() {
    let mut rows = pair();
    for row in &mut rows {
        row.broker_active = None;
    }
    let absent = inventory(&rows);
    assert_eq!(absent.inactive_instance_count, 0);
    let mut e = evidence(&absent);
    unknown(&e, INACTIVE, BROKER_ACTIVITY, GapReason::NotSupported);
    e.gaps.activity = Some(Gap {
        source: BROKER_ACTIVITY,
        reason: GapReason::PermissionDenied,
        coverage: BrokerCoverage::default(),
    });
    unknown(&e, INACTIVE, BROKER_ACTIVITY, GapReason::PermissionDenied);
    for rule in [EMPTY, MISSING, SINGLE, SKEW] {
        negative(&e, rule);
    }

    rows[1].broker_active = Some(true);
    let partial = inventory(&rows);
    e.inventory = Some(&partial);
    e.gaps.activity = Some(gap(BROKER_ACTIVITY, 1));
    unknown(&e, INACTIVE, BROKER_ACTIVITY, GapReason::Timeout);
    rows[1].broker_active = Some(false);
    let replica_down = inventory(&rows);
    e.inventory = Some(&replica_down);
    holds(&e, INACTIVE, Advice::BrokerInstanceInactive, Severity::Medium);
    rows[0].broker_active = Some(false);
    let both_down = inventory(&rows);
    assert_eq!(both_down.inactive_brokers, ["a"]);
    assert_eq!(both_down.inactive_instance_count, 2);
    assert_eq!(both_down.inactive_master_count, 1);
    holds(
        &evidence(&both_down),
        INACTIVE,
        Advice::BrokerInstanceInactive,
        Severity::Critical,
    );
}

#[test]
fn version_comparison_needs_two_instances_and_counts_observed_versions_only() {
    let one = inventory(&[instance("a", 0)]);
    assert_eq!(outcome(&evidence(&one), SKEW), Outcome::NotApplicable);
    let mut rows = [instance("a", 0), instance("a", 1), instance("b", 0)];
    for row in &mut rows {
        row.version = None;
    }
    let absent = inventory(&rows);
    assert!(absent.versions.is_empty());
    let mut e = evidence(&absent);
    unknown(&e, SKEW, BROKER_VERSION, GapReason::NotSupported);
    e.gaps.version = Some(Gap {
        source: BROKER_VERSION,
        reason: GapReason::NotSupported,
        coverage: BrokerCoverage::complete(3),
    });
    unknown(&e, SKEW, BROKER_VERSION, GapReason::NotSupported);
    negative(&e, INACTIVE);

    rows[0].version = Some("V5_3_0".into());
    rows[1].version = Some("V5_3_0".into());
    let partial = inventory(&rows);
    e.inventory = Some(&partial);
    e.gaps.version = Some(gap(BROKER_VERSION, 2));
    unknown(&e, SKEW, BROKER_VERSION, GapReason::Timeout);
    rows[1].version = Some("V5_2_0".into());
    let skew = inventory(&rows);
    e.inventory = Some(&skew);
    let finding = holds(&e, SKEW, Advice::VersionSkew, Severity::Low);
    assert_eq!(
        finding.reasoning,
        "2 versions are in use: V5_2_0 on 1 instances, V5_3_0 on 1 instances."
    );
    rows[2].version = Some("V5_3_0".into());
    let complete = inventory(&rows);
    assert_eq!(complete.versions[0].version, "V5_3_0");
    assert_eq!(complete.versions[0].instance_count, 2);
    holds(&evidence(&complete), SKEW, Advice::VersionSkew, Severity::Low);
}

#[test]
fn incomplete_ha_does_not_exclude_cluster_wide_replication_problems() {
    let inventory = inventory(&[
        instance("a", 0),
        instance("a", 1),
        instance("a", 2),
        instance("b", 0),
        instance("b", 1),
    ]);
    let mut e = evidence(&inventory);
    for id in [UNSYNCED, LAGGING] {
        unknown(&e, id, HA_STATUS, GapReason::Unreachable);
    }
    let partial = replication(&inventory, &[master("a", &[(1, true, 0), (2, true, 0)])]);
    e.replication = Some(&partial);
    e.gaps.replication = Some(gap(HA_STATUS, 1));
    for id in [UNSYNCED, LAGGING] {
        unknown(&e, id, HA_STATUS, GapReason::Timeout);
    }
    for id in [EMPTY, MISSING, INACTIVE, SINGLE, SKEW] {
        negative(&e, id);
    }

    let disconnected = replication(&inventory, &[master("a", &[])]);
    e.replication = Some(&disconnected);
    holds(&e, UNSYNCED, Advice::NoInSyncReplica, Severity::High);
    let lag = replication(&inventory, &[master("a", &[(1, true, 0), (2, false, 8)])]);
    e.replication = Some(&lag);
    holds(&e, LAGGING, Advice::ReplicaNotInSync, Severity::Medium);
}

#[test]
fn only_masters_count_and_a_lagging_connection_without_any_sync_is_a_separate_cause() {
    let inventory = inventory(&[
        instance("a", 0),
        instance("a", 1),
        instance("b", 0),
        instance("b", 1),
        instance("b", 2),
    ]);
    let mut replica = master("a", &[(1, false, 90_000)]);
    replica.broker_id = 1;
    let ha = replication(
        &inventory,
        &[
            master("a", &[(1, false, 512)]),
            master("b", &[(1, true, 0), (2, false, 128)]),
            replica,
        ],
    );
    assert_eq!(ha.master_count, 2);
    assert_eq!(ha.masters_without_in_sync_replica, ["a"]);
    assert_eq!(ha.masters_with_lagging_replica, ["b"]);
    assert_eq!(ha.max_replica_lag_bytes, 512);
    let mut e = evidence(&inventory);
    e.replication = Some(&ha);
    holds(&e, UNSYNCED, Advice::NoInSyncReplica, Severity::High);
    let lag = holds(&e, LAGGING, Advice::ReplicaNotInSync, Severity::Medium);
    assert_eq!(
        lag.reasoning,
        "1 of 2 masters have a replica that is not in sync, the furthest 512 bytes behind: b."
    );
}

#[test]
fn bounded_names_do_not_limit_counts_or_the_replication_lookup() {
    let mut rows = (0..LISTED_BROKER_LIMIT + 3)
        .rev()
        .map(|i| instance(&format!("broker-{i:02}"), 0))
        .collect::<Vec<_>>();
    rows.push(instance("z", 0));
    rows.push(instance("z", 1));
    let inventory = inventory(&rows);
    assert_eq!(inventory.masters_without_replica_count, LISTED_BROKER_LIMIT + 3);
    assert_eq!(inventory.masters_without_replica.len(), LISTED_BROKER_LIMIT);
    assert_eq!(inventory.masters_without_replica[0], "broker-00");
    let single = holds(
        &evidence(&inventory),
        SINGLE,
        Advice::MasterWithoutReplica,
        Severity::Low,
    );
    assert!(single.reasoning.ends_with("and 3 more."));
    let ha = replication(&inventory, &[master("z", &[])]);
    assert_eq!(ha.masters_without_in_sync_replica, ["z"]);
    assert!(serde_json::to_value(inventory).unwrap().get("replicas").is_none());
}
