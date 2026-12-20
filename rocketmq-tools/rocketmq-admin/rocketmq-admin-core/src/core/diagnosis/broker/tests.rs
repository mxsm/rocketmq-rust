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

use super::evidence_id::{BROKER_CONFIG, BROKER_DIAGNOSTICS, BROKER_SUMMARY, HA_STATUS};
use super::*;
use crate::core::broker::SyncFlushDiagnostics;
use crate::core::diagnosis::health::{Finding, Outcome};
use crate::core::diagnosis::{BrokerCoverage, Comparison, Condition, GapReason, RuleValue, Severity};
use crate::core::infrastructure_observation::{HaConnectionObservation, LogicalBrokerInstance};

const NAME: &str = "east";
const STALLED: &str = "sync_replication_stalled";
const NONE_IN_SYNC: &str = "no_in_sync_replica";
const LAGGING: &str = "replica_not_in_sync";

fn healthy() -> Evidence {
    let diagnostics = |broker_id| Diagnostics {
        broker_id,
        readiness: Some(BrokerReadinessDiagnostics {
            ready: true,
            active: true,
            shutdown: false,
            registration_accepting: true,
            registration_configured: true,
        }),
        store_health: Some(StoreHealthDiagnostics {
            writeable: true,
            last_flush_error: false,
            os_page_cache_busy: false,
            transient_store_pool_deficient: false,
            dispatch_behind_bytes: 256 * 1024 * 1024 - 1,
            shutdown: false,
            ha_pending_request_count: 0,
            ha_pending_oldest_wait_millis: 0,
            sync_flush: SyncFlushDiagnostics {
                queue_depth: 0,
                timeout_total: 0,
                oldest_wait_millis: 0,
            },
        }),
        failed_phase_count: Some(0),
        index_rebuild_failed: Some(false),
    };
    let connection = |broker_id| HaConnectionObservation {
        replica: LogicalBrokerInstance {
            broker_name: NAME.into(),
            broker_id,
        },
        slave_ack_offset: 100,
        diff: 0,
        in_sync: true,
        transferred_bytes_per_second: 5,
        transfer_from_where: 0,
    };
    let config = |broker_id| Config {
        broker_id,
        send_message_thread_pool_nums: Some(16),
        pull_message_thread_pool_nums: Some(32),
        flush_delay_offset_interval_ms: Some(10_000),
        max_client_event_count: Some(100),
    };
    Evidence {
        summary: Rows::complete(
            (0..3)
                .map(|broker_id| Instance {
                    broker_id,
                    broker_active: Some(true),
                })
                .collect(),
        ),
        diagnostics: Rows::complete((0..3).map(diagnostics).collect()),
        ha: Rows::complete(vec![BrokerHaObservation {
            broker_name: NAME.into(),
            broker_id: 0,
            master_commit_log_max_offset: 100,
            in_sync_slave_count: 2,
            pending_group_transfer_request_count: 1,
            pending_group_transfer_oldest_wait_millis: 4_999,
            group_transfer_ack_notify_count: 0,
            connections: vec![connection(1), connection(2)],
        }]),
        config: Rows::complete((0..3).map(config).collect()),
    }
}

fn partial<T>(source: &mut Rows<T>) {
    let n = source.rows.len();
    source.coverage = BrokerCoverage::new(Some(n + 1), n, [("unanswered", GapReason::Timeout)]);
}

fn outcome(e: &Evidence, id: &str) -> Outcome<Advice> {
    assess(NAME, e)
        .into_iter()
        .find(|item| item.rule_id == id)
        .unwrap_or_else(|| panic!("missing rule {id}"))
        .outcome
}

fn holds(e: &Evidence, id: &str, advice: Advice) -> Finding<Advice> {
    let result = outcome(e, id);
    let Outcome::Holds(finding) = result else {
        panic!("{id} should hold, got {result:?}")
    };
    assert_eq!(finding.advice, advice);
    finding
}

fn negative(e: &Evidence, id: &str) -> Comparison {
    let result = outcome(e, id);
    let Outcome::RuledOut(comparison) = result else {
        panic!("{id} should be ruled out, got {result:?}")
    };
    comparison
}

fn unknown(e: &Evidence, id: &str, source: &str, reason: GapReason) {
    let result = outcome(e, id);
    assert!(
        matches!(&result, Outcome::Unknown(gaps) if gaps.iter().any(|g| g.source == source && g.reason == reason)),
        "{id} should report {source} as {reason:?}, got {result:?}"
    );
}

// For existential rules, one observed problem suffices even with failed
// reads. A healthy subset can never establish the complete negative.
fn check<T>(
    id: &str,
    advice: Advice,
    source: &str,
    rows: fn(&mut Evidence) -> &mut Rows<T>,
    trigger: impl Fn(&mut Evidence),
) -> Comparison {
    let mut e = healthy();
    let comparison = negative(&e, id);
    *rows(&mut e) = Rows::missing(GapReason::PermissionDenied);
    unknown(&e, id, source, GapReason::PermissionDenied);
    for incomplete in [false, true] {
        let mut e = healthy();
        if incomplete {
            partial(rows(&mut e));
            unknown(&e, id, source, GapReason::Timeout);
        }
        trigger(&mut e);
        let finding = holds(&e, id, advice);
        assert!(finding.evidence_refs.contains(&source), "{id}");
    }
    comparison
}

#[test]
fn an_absent_broker_is_distinct_from_a_failed_inventory() {
    let mut e = healthy();
    e.diagnostics.rows[0].failed_phase_count = Some(1);
    e.summary = Rows::missing(GapReason::Unreachable);
    let report = assess(NAME, &e);
    assert_eq!(report.len(), 12);
    let gap = e.summary.gap(BROKER_SUMMARY);
    for rule in report {
        assert_eq!(rule.outcome, Outcome::Unknown(vec![gap.clone()]), "{}", rule.rule_id);
    }
    e.summary = Rows::missing(GapReason::ObjectMissing(None));
    assert_eq!(assess(NAME, &e).len(), 1);
    let finding = holds(&e, "target_not_found", Advice::TargetNotFound);
    assert_eq!(finding.evidence_refs, [BROKER_SUMMARY]);
}

#[test]
fn master_absence_requires_a_complete_inventory_but_presence_needs_one_row() {
    let mut e = healthy();
    let id = "master_missing";
    let registered = negative(&e, id);
    assert_eq!(registered.actual, RuleValue::Flag(true));
    partial(&mut e.summary);
    assert_eq!(negative(&e, id), registered);
    e.summary = Rows::complete(e.summary.rows.split_off(1));
    assert_eq!(holds(&e, id, Advice::MasterMissing).severity, Severity::Critical);
    e.ha = Rows::complete(vec![]);
    for rule in [NONE_IN_SYNC, LAGGING] {
        assert_eq!(outcome(&e, rule), Outcome::NotApplicable);
    }
    partial(&mut e.summary);
    unknown(&e, id, BROKER_SUMMARY, GapReason::Timeout);
    e.summary = Rows::missing(GapReason::PermissionDenied);
    unknown(&e, id, BROKER_SUMMARY, GapReason::PermissionDenied);
}

#[test]
fn only_confirmed_inactivity_counts_and_the_master_sets_severity() {
    let id = "broker_instance_inactive";
    let advice = Advice::BrokerInstanceInactive;
    check(
        id,
        advice,
        BROKER_SUMMARY,
        |e| &mut e.summary,
        |e| e.summary.rows[0].broker_active = Some(false),
    );
    let mut e = healthy();
    e.summary.rows[0].broker_active = None;
    unknown(&e, id, BROKER_SUMMARY, GapReason::NotSupported);
    e.summary.rows[1].broker_active = Some(false);
    assert_eq!(holds(&e, id, advice).severity, Severity::Medium);
    e.summary.rows[0].broker_active = Some(false);
    assert_eq!(holds(&e, id, advice).severity, Severity::Critical);
}

#[test]
fn diagnostic_rules_use_only_the_measurements_they_need() {
    let diagnose = |id, advice, trigger: fn(&mut Diagnostics)| {
        check(
            id,
            advice,
            BROKER_DIAGNOSTICS,
            |e| &mut e.diagnostics,
            |e| trigger(&mut e.diagnostics.rows[0]),
        )
    };
    diagnose("broker_not_ready", Advice::BrokerNotReady, |row| {
        row.readiness.as_mut().unwrap().shutdown = true
    });
    diagnose("store_not_writeable", Advice::StoreNotWriteable, |row| {
        row.store_health.as_mut().unwrap().last_flush_error = true
    });
    diagnose("store_under_pressure", Advice::StoreUnderPressure, |row| {
        row.store_health.as_mut().unwrap().transient_store_pool_deficient = true
    });
    diagnose("recovery_failed", Advice::RecoveryFailed, |row| {
        row.failed_phase_count = Some(1)
    });
    diagnose("index_rebuild_failed", Advice::IndexRebuildFailed, |row| {
        row.index_rebuild_failed = Some(true)
    });
    let dispatch = diagnose("dispatch_behind", Advice::DispatchBehind, |row| {
        row.store_health.as_mut().unwrap().dispatch_behind_bytes = 256 * 1024 * 1024
    });
    assert_eq!(dispatch.actual, RuleValue::Bytes(268_435_455));
    assert_eq!(dispatch.condition, Condition::AtLeast);
    assert_eq!(dispatch.threshold, RuleValue::Bytes(268_435_456));

    let mut e = healthy();
    e.diagnostics.rows[0].readiness = None;
    unknown(&e, "broker_not_ready", BROKER_DIAGNOSTICS, GapReason::NotSupported);
    negative(&e, "store_not_writeable");
    e.diagnostics.rows[1].store_health = None;
    e.diagnostics.rows[2].failed_phase_count = None;
    e.diagnostics.rows[2].index_rebuild_failed = None;
    for id in [
        "dispatch_behind",
        "store_not_writeable",
        "store_under_pressure",
        STALLED,
        "recovery_failed",
        "index_rebuild_failed",
    ] {
        unknown(&e, id, BROKER_DIAGNOSTICS, GapReason::NotSupported);
    }
}

#[test]
fn sync_needs_a_pending_write_and_accepts_proof_from_either_source() {
    let advice = Advice::SyncReplicationStalled;
    let wait = check(
        STALLED,
        advice,
        HA_STATUS,
        |e| &mut e.ha,
        |e| {
            e.ha.rows[0].pending_group_transfer_oldest_wait_millis = 5_000;
        },
    );
    assert_eq!(wait.actual, RuleValue::Millis(4_999));
    assert_eq!(wait.condition, Condition::AtLeast);
    assert_eq!(wait.threshold, RuleValue::Millis(5_000));
    let mut e = healthy();
    e.ha.rows[0].pending_group_transfer_request_count = 0;
    e.ha.rows[0].pending_group_transfer_oldest_wait_millis = 20_000;
    assert_eq!(outcome(&e, STALLED), Outcome::NotApplicable);
    e.ha = Rows::missing(GapReason::Timeout);
    unknown(&e, STALLED, HA_STATUS, GapReason::Timeout);
    let store = e.diagnostics.rows[0].store_health.as_mut().unwrap();
    store.ha_pending_request_count = 1;
    store.ha_pending_oldest_wait_millis = 5_000;
    assert_eq!(holds(&e, STALLED, advice).evidence_refs, [BROKER_DIAGNOSTICS]);
    e.ha = healthy().ha;
    e.ha.rows[0].pending_group_transfer_oldest_wait_millis = 7_000;
    let both = holds(&e, STALLED, advice);
    assert_eq!(both.evidence_refs, [BROKER_DIAGNOSTICS, HA_STATUS]);
    assert!(both.reasoning.contains("7000"));
    e.diagnostics = Rows::missing(GapReason::Timeout);
    assert_eq!(holds(&e, STALLED, advice).evidence_refs, [HA_STATUS]);
}

#[test]
fn replication_rules_distinguish_no_replica_none_in_sync_and_one_lagging() {
    check(
        LAGGING,
        Advice::ReplicaNotInSync,
        HA_STATUS,
        |e| &mut e.ha,
        |e| {
            e.ha.rows[0].in_sync_slave_count = 1;
            e.ha.rows[0].connections[0].in_sync = false;
            e.ha.rows[0].connections[0].diff = 42;
        },
    );
    let mut e = healthy();
    let synced = negative(&e, NONE_IN_SYNC);
    partial(&mut e.ha);
    assert_eq!(negative(&e, NONE_IN_SYNC), synced);
    e.ha = Rows::missing(GapReason::Timeout);
    unknown(&e, NONE_IN_SYNC, HA_STATUS, GapReason::Timeout);
    e.ha = Rows::complete(vec![]);
    partial(&mut e.ha);
    unknown(&e, NONE_IN_SYNC, HA_STATUS, GapReason::Timeout);
    e.ha = healthy().ha;
    e.ha.rows[0].in_sync_slave_count = 0;
    e.ha.rows[0].connections.clear();
    holds(&e, NONE_IN_SYNC, Advice::NoInSyncReplica);
    assert_eq!(outcome(&e, LAGGING), Outcome::NotApplicable);
    partial(&mut e.ha);
    holds(&e, NONE_IN_SYNC, Advice::NoInSyncReplica);
    e.ha = Rows::complete(e.ha.rows);
    e.summary = Rows::complete(vec![e.summary.rows[0]]);
    e.config = Rows::complete(vec![e.config.rows.remove(0)]);
    for id in [NONE_IN_SYNC, LAGGING, "config_inconsistent"] {
        assert_eq!(outcome(&e, id), Outcome::NotApplicable);
    }
    let mut connection = healthy().ha.rows[0].connections.remove(0);
    connection.in_sync = false;
    e.ha.rows[0].connections.push(connection);
    holds(&e, NONE_IN_SYNC, Advice::NoInSyncReplica);
}

#[test]
fn a_complete_reply_for_the_wrong_instance_cannot_prove_health() {
    let mut e = healthy();
    e.config.rows[1].broker_id = 7;
    e.diagnostics.rows[1].broker_id = 7;
    e.ha.rows[0].broker_name = "west".into();
    unknown(&e, "config_inconsistent", BROKER_CONFIG, GapReason::NotSupported);
    unknown(&e, "recovery_failed", BROKER_DIAGNOSTICS, GapReason::NotSupported);
    for id in [NONE_IN_SYNC, LAGGING] {
        unknown(&e, id, HA_STATUS, GapReason::NotSupported);
    }
}

#[test]
fn config_compares_optional_values_without_claiming_unmeasured_agreement() {
    let id = "config_inconsistent";
    check(
        id,
        Advice::ConfigInconsistent,
        BROKER_CONFIG,
        |e| &mut e.config,
        |e| {
            e.config.rows[1].pull_message_thread_pool_nums = Some(8);
        },
    );
    // Compare what the Broker version has. Only an empty set proves nothing.
    let mut e = healthy();
    for row in &mut e.config.rows {
        row.send_message_thread_pool_nums = None;
        row.pull_message_thread_pool_nums = None;
        row.max_client_event_count = None;
    }
    assert_eq!(negative(&e, id).actual, RuleValue::Count(0));
    let mut empty = e.clone();
    for row in &mut empty.config.rows {
        row.flush_delay_offset_interval_ms = None;
    }
    unknown(&empty, id, BROKER_CONFIG, GapReason::NotSupported);
    e.config.rows[1].max_client_event_count = Some(100);
    let finding = holds(&e, id, Advice::ConfigInconsistent);
    assert!(finding.reasoning.contains("max_client_event_count"));
    assert!(!finding.reasoning.contains("send_message_thread_pool_nums"));
}
