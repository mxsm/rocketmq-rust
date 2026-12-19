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

//! Evaluate one logical Broker. A positive observation can survive a
//! partial response. Excluding a cause requires the relevant measurements.

use std::collections::BTreeSet;

use super::evidence_id::{BROKER_CONFIG, BROKER_DIAGNOSTICS, BROKER_SUMMARY, HA_STATUS};
use super::{Advice, Diagnostics, Evidence, DISPATCH_BEHIND_BYTES_LIMIT, SYNC_REPLICATION_WAIT_LIMIT_MILLIS};
use crate::core::diagnosis::health::{Assessment, Finding, Gap, Outcome};
use crate::core::diagnosis::Condition::{AtLeast, Equal};
use crate::core::diagnosis::RuleValue::{Bytes, Count, Flag, Millis};
use crate::core::diagnosis::{conclusion, Comparison, Condition, GapReason, RuleValue, Severity};
use crate::core::infrastructure_observation::BrokerHaObservation;

const MASTER_ID: u64 = 0;

type Decision = Outcome<Advice>;
type Rule = fn(&Input<'_>) -> Decision;

// Keep the order stable for findings with equal severity.
const RULES: &[(&str, Rule)] = &[
    ("master_missing", master_missing),
    ("broker_instance_inactive", broker_instance_inactive),
    ("broker_not_ready", broker_not_ready),
    ("store_not_writeable", store_not_writeable),
    ("store_under_pressure", store_under_pressure),
    ("dispatch_behind", dispatch_behind),
    ("sync_replication_stalled", sync_replication_stalled),
    ("no_in_sync_replica", no_in_sync_replica),
    ("replica_not_in_sync", replica_not_in_sync),
    ("recovery_failed", recovery_failed),
    ("index_rebuild_failed", index_rebuild_failed),
    ("config_inconsistent", config_inconsistent),
];

/// Assess all Broker rules in declaration order. A confirmed missing Broker
/// produces just the target finding. A failed lookup cannot establish absence.
pub fn assess(name: &str, evidence: &Evidence) -> Vec<Assessment<Advice>> {
    let summary = &evidence.summary;
    if summary.rows.is_empty() && summary.gap == Some(GapReason::ObjectMissing(None)) {
        return vec![Assessment {
            rule_id: conclusion::TARGET_NOT_FOUND,
            outcome: holds(
                Advice::TargetNotFound,
                Severity::Unknown,
                "availability",
                &[BROKER_SUMMARY],
                "The broker does not exist in the selected cluster",
                format!("Broker {name} was not found in the selected cluster."),
            ),
        }];
    }

    let input = Input::new(name, evidence);
    RULES
        .iter()
        .map(|&(rule_id, rule)| Assessment {
            rule_id,
            outcome: if summary.rows.is_empty() && !summary.is_complete() {
                Outcome::Unknown(vec![summary.gap(BROKER_SUMMARY)])
            } else {
                rule(&input)
            },
        })
        .collect()
}

struct Input<'a> {
    name: &'a str,
    evidence: &'a Evidence,
    diagnostics_complete: bool,
    master: Option<&'a BrokerHaObservation>,
}

impl<'a> Input<'a> {
    fn new(name: &'a str, evidence: &'a Evidence) -> Self {
        let diagnostics = &evidence.diagnostics;
        let diagnostics_complete =
            diagnostics.is_complete() && covers_instances(evidence, diagnostics.rows.iter().map(|r| r.broker_id));
        let master = evidence
            .ha
            .rows
            .iter()
            .find(|r| r.broker_name == name && r.broker_id == MASTER_ID);
        Self {
            name,
            evidence,
            diagnostics_complete,
            master,
        }
    }

    fn master_registered(&self) -> bool {
        self.evidence.summary.rows.iter().any(|row| row.broker_id == MASTER_ID)
    }

    fn diagnostics_gaps(&self, measured: bool) -> Vec<Gap> {
        let mut gaps = Vec::new();
        if !self.evidence.summary.is_complete() {
            gaps.push(self.evidence.summary.gap(BROKER_SUMMARY));
        }
        if !self.diagnostics_complete || !measured {
            gaps.push(self.evidence.diagnostics.gap(BROKER_DIAGNOSTICS));
        }
        gaps
    }

    fn missing_master_view(&self) -> Decision {
        if self.evidence.summary.is_complete() && !self.master_registered() {
            Outcome::NotApplicable
        } else {
            Outcome::Unknown(vec![self.evidence.ha.gap(HA_STATUS)])
        }
    }
}

// A complete response covering the wrong instances cannot rule out a fault.
fn covers_instances(evidence: &Evidence, observed: impl Iterator<Item = u64>) -> bool {
    let ids: BTreeSet<_> = observed.collect();
    !ids.is_empty() && evidence.summary.rows.iter().all(|row| ids.contains(&row.broker_id))
}

fn holds(
    advice: Advice,
    severity: Severity,
    area: &str,
    evidence_refs: &[&'static str],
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
        evidence_refs: evidence_refs.to_vec(),
    })
}

fn excluded(metric: &'static str, actual: RuleValue, condition: Condition, threshold: RuleValue) -> Decision {
    Outcome::RuledOut(Comparison {
        metric,
        actual,
        condition,
        threshold,
    })
}

fn ids(ids: impl Iterator<Item = u64>) -> String {
    ids.map(|id| id.to_string()).collect::<Vec<_>>().join(", ")
}

fn master_missing(input: &Input<'_>) -> Decision {
    let summary = &input.evidence.summary;
    if input.master_registered() {
        return excluded("master_registered", Flag(true), Equal, Flag(false));
    }
    if !summary.is_complete() {
        return Outcome::Unknown(vec![summary.gap(BROKER_SUMMARY)]);
    }
    holds(
        Advice::MasterMissing,
        Severity::Critical,
        "availability",
        &[BROKER_SUMMARY],
        "The Broker has no master",
        format!(
            "No instance of {} is registered with id 0; the registered ids are {}.",
            input.name,
            ids(summary.rows.iter().map(|row| row.broker_id))
        ),
    )
}

fn broker_instance_inactive(input: &Input<'_>) -> Decision {
    let summary = &input.evidence.summary;
    let inactive: Vec<_> = summary
        .rows
        .iter()
        .filter(|row| row.broker_active == Some(false))
        .map(|row| row.broker_id)
        .collect();
    if inactive.is_empty() {
        if !summary.is_complete()
            || summary.rows.is_empty()
            || summary.rows.iter().any(|row| row.broker_active.is_none())
        {
            return Outcome::Unknown(vec![summary.gap(BROKER_SUMMARY)]);
        }
        return excluded("inactive_instance_count", Count(0), AtLeast, Count(1));
    }
    let master_down = inactive.contains(&MASTER_ID);
    holds(
        Advice::BrokerInstanceInactive,
        if master_down {
            Severity::Critical
        } else {
            Severity::Medium
        },
        "availability",
        &[BROKER_SUMMARY],
        if master_down {
            "The master does not answer"
        } else {
            "A replica does not answer"
        },
        format!(
            "{} of {} instances of {} are registered but did not answer: id {}.",
            inactive.len(),
            summary.rows.len(),
            input.name,
            ids(inactive.into_iter())
        ),
    )
}

// Use a single field projection for both the positive instance list and
// the observed maximum in a negative comparison.
fn diagnostic<T: Ord + Copy>(
    input: &Input<'_>,
    metric: &'static str,
    measure: fn(&Diagnostics) -> Option<T>,
    threshold: T,
    unit: fn(T) -> RuleValue,
    finding: impl FnOnce(Vec<u64>, T) -> Decision,
) -> Decision {
    let mut affected = Vec::new();
    let mut worst = None;
    let mut measured = true;
    for row in &input.evidence.diagnostics.rows {
        if let Some(value) = measure(row) {
            worst = worst.max(Some(value));
            if value >= threshold {
                affected.push(row.broker_id);
            }
        } else {
            measured = false;
        }
    }
    if let Some(actual) = worst {
        if !affected.is_empty() {
            return finding(affected, actual);
        }
        if input.diagnostics_complete && measured && input.evidence.summary.is_complete() {
            let threshold = unit(threshold);
            let condition = if matches!(threshold, Flag(_)) { Equal } else { AtLeast };
            return excluded(metric, unit(actual), condition, threshold);
        }
    }
    Outcome::Unknown(input.diagnostics_gaps(measured))
}

fn broker_not_ready(input: &Input<'_>) -> Decision {
    diagnostic(
        input,
        "broker_not_ready",
        |row| {
            row.readiness
                .as_ref()
                .map(|state| !state.ready || !state.active || state.shutdown)
        },
        true,
        Flag,
        |affected, _| {
            holds(
                Advice::BrokerNotReady,
                if affected.contains(&MASTER_ID) {
                    Severity::Critical
                } else {
                    Severity::High
                },
                "readiness",
                &[BROKER_DIAGNOSTICS],
                "A Broker instance is not ready to serve",
                format!(
                    "Instance id {} of {} reports that it is not ready, not active, or shutting down.",
                    ids(affected.into_iter()),
                    input.name
                ),
            )
        },
    )
}

fn store_not_writeable(input: &Input<'_>) -> Decision {
    diagnostic(
        input,
        "store_not_writeable",
        |row| {
            row.store_health
                .as_ref()
                .map(|s| !s.writeable || s.last_flush_error || s.shutdown)
        },
        true,
        Flag,
        |affected, _| {
            holds(
                Advice::StoreNotWriteable,
                Severity::Critical,
                "store",
                &[BROKER_DIAGNOSTICS],
                "The message store does not accept writes",
                format!(
                    "Instance id {} of {} reports a store that is not writeable, failed its last flush, or is shut \
                     down.",
                    ids(affected.into_iter()),
                    input.name
                ),
            )
        },
    )
}

fn store_under_pressure(input: &Input<'_>) -> Decision {
    diagnostic(
        input,
        "store_under_pressure",
        |row| {
            row.store_health
                .as_ref()
                .map(|s| s.os_page_cache_busy || s.transient_store_pool_deficient)
        },
        true,
        Flag,
        |affected, _| {
            holds(
                Advice::StoreUnderPressure,
                Severity::Medium,
                "store",
                &[BROKER_DIAGNOSTICS],
                "The message store is under write pressure",
                format!(
                    "Instance id {} of {} reports a busy page cache or a transient store pool that ran out of buffers.",
                    ids(affected.into_iter()),
                    input.name
                ),
            )
        },
    )
}

fn dispatch_behind(input: &Input<'_>) -> Decision {
    diagnostic(
        input,
        "dispatch_behind_bytes",
        |row| {
            row.store_health
                .as_ref()
                .map(|s| s.dispatch_behind_bytes)
                .filter(|bytes| *bytes >= 0)
        },
        DISPATCH_BEHIND_BYTES_LIMIT,
        Bytes,
        |affected, worst| {
            holds(
                Advice::DispatchBehind,
                Severity::Medium,
                "store",
                &[BROKER_DIAGNOSTICS],
                "The store is behind in building its consume queues",
                format!(
                    "Instance id {} of {} has up to {worst} bytes of commit log that are not dispatched yet; the \
                     limit is {DISPATCH_BEHIND_BYTES_LIMIT}.",
                    ids(affected.into_iter()),
                    input.name
                ),
            )
        },
    )
}

fn sync_replication_stalled(input: &Input<'_>) -> Decision {
    let diagnostics = &input.evidence.diagnostics;
    let ha = &input.evidence.ha;
    let from_store = diagnostics
        .rows
        .iter()
        .filter_map(|row| row.store_health.as_ref())
        .filter(|store| store.ha_pending_request_count > 0)
        .map(|store| store.ha_pending_oldest_wait_millis)
        .max();
    let from_ha = ha
        .rows
        .iter()
        .filter(|row| row.pending_group_transfer_request_count > 0)
        .map(|row| row.pending_group_transfer_oldest_wait_millis)
        .max();
    let mut sources = Vec::new();
    for (source, wait) in [(BROKER_DIAGNOSTICS, from_store), (HA_STATUS, from_ha)] {
        if wait.is_some_and(|millis| millis >= SYNC_REPLICATION_WAIT_LIMIT_MILLIS) {
            sources.push(source);
        }
    }
    let longest = from_store.max(from_ha);
    if let Some(waited) = longest.filter(|_| !sources.is_empty()) {
        return holds(
            Advice::SyncReplicationStalled,
            Severity::High,
            "replication",
            &sources,
            "Writes wait for replicas that do not acknowledge",
            format!(
                "The oldest write of {} has waited {waited} ms for a replica; a synchronous master gives up after \
                 {SYNC_REPLICATION_WAIT_LIMIT_MILLIS} ms.",
                input.name
            ),
        );
    }
    let mut gaps = input.diagnostics_gaps(diagnostics.rows.iter().all(|row| row.store_health.is_some()));
    if !ha.is_complete() || input.master.is_none() {
        gaps.push(ha.gap(HA_STATUS));
    }
    if !gaps.is_empty() {
        return Outcome::Unknown(gaps);
    }
    match longest {
        Some(ms) => excluded(
            "oldest_replication_wait_millis",
            Millis(ms),
            AtLeast,
            Millis(SYNC_REPLICATION_WAIT_LIMIT_MILLIS),
        ),
        None => Outcome::NotApplicable,
    }
}

fn no_in_sync_replica(input: &Input<'_>) -> Decision {
    let Some(master) = input.master else {
        return input.missing_master_view();
    };
    if master.in_sync_slave_count > 0 {
        return excluded(
            "in_sync_slave_count",
            Count(u64::from(master.in_sync_slave_count)),
            Equal,
            Count(0),
        );
    }
    let summary = &input.evidence.summary;
    let registered = summary.rows.iter().filter(|row| row.broker_id != MASTER_ID).count();
    let replicas = registered.max(master.connections.len());
    if replicas == 0 {
        let mut gaps = Vec::new();
        if !summary.is_complete() {
            gaps.push(summary.gap(BROKER_SUMMARY));
        }
        if !input.evidence.ha.is_complete() {
            gaps.push(input.evidence.ha.gap(HA_STATUS));
        }
        return if gaps.is_empty() {
            Outcome::NotApplicable
        } else {
            Outcome::Unknown(gaps)
        };
    }
    holds(
        Advice::NoInSyncReplica,
        Severity::High,
        "replication",
        &[HA_STATUS, BROKER_SUMMARY],
        "No replica is in sync with the master",
        format!(
            "Replicas of {}: {replicas} known, {} connected to the master, 0 in sync.",
            input.name,
            master.connections.len()
        ),
    )
}

fn replica_not_in_sync(input: &Input<'_>) -> Decision {
    let Some(master) = input.master else {
        return input.missing_master_view();
    };
    // With no replica in sync at all, only no_in_sync_replica can hold.
    if master.in_sync_slave_count == 0 {
        return Outcome::NotApplicable;
    }
    let lagging: Vec<_> = master.connections.iter().filter(|c| !c.in_sync).collect();
    if let Some(furthest) = lagging.iter().map(|c| c.diff).max() {
        return holds(
            Advice::ReplicaNotInSync,
            Severity::Medium,
            "replication",
            &[HA_STATUS],
            "A replica is behind the master",
            format!(
                "Replica id {} of {} is not in sync; the furthest is {furthest} bytes behind.",
                ids(lagging.iter().map(|c| c.replica.broker_id)),
                input.name
            ),
        );
    }
    if !input.evidence.ha.is_complete() || master.connections.len() != master.in_sync_slave_count as usize {
        return Outcome::Unknown(vec![input.evidence.ha.gap(HA_STATUS)]);
    }
    excluded("lagging_replica_count", Count(0), AtLeast, Count(1))
}

fn recovery_failed(input: &Input<'_>) -> Decision {
    diagnostic(
        input,
        "failed_phase_count",
        |row| row.failed_phase_count,
        1,
        Count,
        |affected, _| {
            holds(
                Advice::RecoveryFailed,
                Severity::High,
                "recovery",
                &[BROKER_DIAGNOSTICS],
                "The last store recovery did not complete",
                format!(
                    "Instance id {} of {} reports failed phases in its last recovery.",
                    ids(affected.into_iter()),
                    input.name
                ),
            )
        },
    )
}

fn index_rebuild_failed(input: &Input<'_>) -> Decision {
    diagnostic(
        input,
        "index_rebuild_failed",
        |row| row.index_rebuild_failed,
        true,
        Flag,
        |affected, _| {
            holds(
                Advice::IndexRebuildFailed,
                Severity::Medium,
                "recovery",
                &[BROKER_DIAGNOSTICS],
                "The background index rebuild failed",
                format!(
                    "Instance id {} of {} reports its background index rebuild as failed.",
                    ids(affected.into_iter()),
                    input.name
                ),
            )
        },
    )
}

fn config_inconsistent(input: &Input<'_>) -> Decision {
    let summary = &input.evidence.summary;
    let config = &input.evidence.config;
    let rows = &config.rows;
    if summary.is_complete() && summary.rows.len() == 1 && rows.len() < 2 {
        return Outcome::NotApplicable;
    }
    if let Some(first) = rows.first() {
        // An absent setting and an explicit value differ. If every instance
        // omits a setting, we have no basis for asserting the values agree.
        let mut fields = Vec::new();
        if rows
            .iter()
            .any(|r| r.send_message_thread_pool_nums != first.send_message_thread_pool_nums)
        {
            fields.push("send_message_thread_pool_nums");
        }
        if rows
            .iter()
            .any(|r| r.pull_message_thread_pool_nums != first.pull_message_thread_pool_nums)
        {
            fields.push("pull_message_thread_pool_nums");
        }
        if rows
            .iter()
            .any(|r| r.flush_delay_offset_interval_ms != first.flush_delay_offset_interval_ms)
        {
            fields.push("flush_delay_offset_interval_ms");
        }
        if rows
            .iter()
            .any(|r| r.max_client_event_count != first.max_client_event_count)
        {
            fields.push("max_client_event_count");
        }
        if !fields.is_empty() {
            return holds(
                Advice::ConfigInconsistent,
                Severity::Low,
                "configuration",
                &[BROKER_CONFIG],
                "The instances of the Broker are configured differently",
                format!(
                    "The {} instances of {} differ in {}.",
                    rows.len(),
                    input.name,
                    fields.join(", ")
                ),
            );
        }
    }
    let mut gaps = Vec::new();
    if !summary.is_complete() {
        gaps.push(summary.gap(BROKER_SUMMARY));
    }
    if !config.is_complete()
        || rows.len() < 2
        || !covers_instances(input.evidence, rows.iter().map(|row| row.broker_id))
        || rows.iter().any(|r| {
            r.send_message_thread_pool_nums.is_none()
                || r.pull_message_thread_pool_nums.is_none()
                || r.flush_delay_offset_interval_ms.is_none()
                || r.max_client_event_count.is_none()
        })
    {
        gaps.push(config.gap(BROKER_CONFIG));
    }
    if !gaps.is_empty() {
        return Outcome::Unknown(gaps);
    }
    excluded("different_setting_count", Count(0), AtLeast, Count(1))
}
