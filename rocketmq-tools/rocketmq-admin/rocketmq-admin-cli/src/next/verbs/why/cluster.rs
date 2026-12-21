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

//! Diagnose exactly one advertised cluster. Topology, activity, version
//! and replication have separate coverage. A silent replica is never
//! removed from the inventory or assumed inactive.

#[cfg(test)]
mod tests;

use std::collections::BTreeSet;

use rocketmq_admin_core::core::diagnosis::cluster::evidence_id::{BROKER_ACTIVITY, BROKER_VERSION, HA_STATUS};
use rocketmq_admin_core::core::diagnosis::cluster::{
    self, Advice, BrokerInventory, Evidence, Gaps, Instance, ReplicationSummary,
};
use rocketmq_admin_core::core::diagnosis::health::Gap;
use rocketmq_admin_core::core::diagnosis::{BrokerCoverage, GapReason};

use super::{Error, Next, Reads, Report, Request, Scope, Subject, health};
use crate::next::reads::Source;

pub(super) async fn run(reads: &mut dyn Reads, scope: &mut Scope, request: &Request<'_>) -> Result<Report, Error> {
    let brokers = health::inventory(reads, scope).await?;
    health::require_pinned(scope, &brokers)?;
    let cost = brokers
        .iter()
        .map(|broker| health::runtime_calls(scope, broker) + health::ha_calls(scope, broker))
        .sum();
    scope.charge(cost)?;

    let mut instances = Vec::new();
    let mut masters = Vec::new();
    let mut activity_missing = Vec::new();
    let mut version_missing = Vec::new();
    let mut ha_missing = Vec::new();
    let mut unread = BTreeSet::new();
    for broker in &brokers {
        for probe in health::probes(scope, broker) {
            if !probe.permitted() {
                unread.insert(probe.label());
            }
            let (broker_active, version, missing) = match probe.runtime(reads).await {
                Ok(row) => (row.broker_active, row.version, GapReason::NotSupported),
                Err(reason) => (None, None, reason),
            };
            if broker_active.is_none() {
                activity_missing.push((probe.label(), missing));
            }
            if version.is_none() {
                version_missing.push((probe.label(), missing));
            }
            instances.push(Instance {
                broker_name: broker.broker_name.clone(),
                broker_id: probe.broker_id(),
                broker_active,
                version,
            });
        }
        if broker.broker_addrs.contains_key(&0) {
            match health::master_ha(reads, scope, broker).await {
                Ok(row) => masters.push(row),
                Err(reason) => ha_missing.push((broker.broker_name.clone(), reason)),
            }
        }
    }

    let observed = chrono::DateTime::from_timestamp_millis(scope.now_millis)
        .ok_or(Error::Unavailable("The observation time is invalid."))?
        .to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
    let inventory = BrokerInventory::from_rows(&scope.cluster, &instances, observed.clone());
    let replication = ReplicationSummary::from_ha(&scope.cluster, &masters, Some(&inventory), observed);
    let gaps = |count: usize, activity: &[(String, GapReason)], version: &[(String, GapReason)]| Gaps {
        inventory: None,
        activity: gap(BROKER_ACTIVITY, count, activity),
        version: if count > 1 {
            gap(BROKER_VERSION, count, version)
        } else {
            None
        },
        replication: gap(HA_STATUS, inventory.master_count, &ha_missing),
    };
    let evidence = Evidence {
        inventory: Some(&inventory),
        replication: Some(&replication),
        gaps: gaps(instances.len(), &activity_missing, &version_missing),
    };
    // The replication view comes from the masters, so it is the same for both.
    let masters_only = (!unread.is_empty()).then(|| {
        let rows: Vec<_> = instances.iter().filter(|row| row.broker_id == 0).cloned().collect();
        BrokerInventory::from_rows(&scope.cluster, &rows, inventory.generated_at.clone())
    });
    let pinned = masters_only.as_ref().map(|masters| {
        let answered = |missing: &[(String, GapReason)]| {
            let on_masters = missing.iter().filter(|(label, _)| !unread.contains(label));
            on_masters.cloned().collect::<Vec<_>>()
        };
        Evidence {
            inventory: Some(masters),
            replication: Some(&replication),
            gaps: gaps(
                masters.instance_count,
                &answered(&activity_missing),
                &answered(&version_missing),
            ),
        }
    });
    let inactive_master = instances
        .iter()
        .find(|row| row.broker_id == 0 && row.broker_active == Some(false))
        .map(|row| row.broker_name.as_str());
    Ok(report(
        &scope.cluster,
        &evidence,
        pinned.as_ref(),
        scope.source,
        inactive_master,
        request,
    ))
}

fn gap(source: &'static str, expected: usize, missing: &[(String, GapReason)]) -> Option<Gap> {
    let (_, reason) = missing.first()?;
    Some(Gap {
        source,
        reason: *reason,
        coverage: BrokerCoverage::new(
            Some(expected),
            expected - missing.len(),
            missing.iter().map(|(id, reason)| (id.as_str(), *reason)),
        ),
    })
}

fn incomplete(gaps: &Gaps) -> Vec<Gap> {
    [&gaps.inventory, &gaps.activity, &gaps.version, &gaps.replication]
        .into_iter()
        .flatten()
        .cloned()
        .collect()
}

fn report(
    name: &str,
    evidence: &Evidence<'_>,
    pinned: Option<&Evidence<'_>>,
    source: Source,
    inactive_master: Option<&str>,
    request: &Request<'_>,
) -> Report {
    health::report(
        Subject::Cluster {
            cluster: name.to_owned(),
        },
        cluster::assess(evidence),
        incomplete(&evidence.gaps),
        pinned.map(|evidence| health::Pinned {
            rules: cluster::assess(evidence),
            incomplete: incomplete(&evidence.gaps),
        }),
        |_, advice| follow(name, evidence, source, inactive_master, advice),
        request,
    )
}

fn follow(
    name: &str,
    evidence: &Evidence<'_>,
    source: Source,
    inactive_master: Option<&str>,
    advice: Option<&Advice>,
) -> Next {
    // A cluster recording captures the Broker list, not per-Broker
    // configuration. Keep its next read on evidence the archive can supply.
    if matches!(advice, Some(Advice::VersionSkew)) {
        return Next {
            args: vec![
                "ls".into(),
                "brokers".into(),
                "--where".into(),
                "version IS NOT NULL".into(),
            ],
            reason: "Compare the reported versions of the masters.",
        };
    }
    if source == Source::Live {
        if matches!(advice, Some(Advice::NoBrokerRegistered)) {
            return Next {
                args: vec!["why".into(), format!("cluster/{name}"), "--all".into()],
                reason: "Check the cluster again after the Brokers register.",
            };
        }
        let broker = match advice {
            Some(Advice::MasterMissing) => evidence
                .inventory
                .and_then(|i| i.brokers_without_master.first())
                .map(String::as_str),
            Some(Advice::BrokerInstanceInactive) => inactive_master.or_else(|| {
                evidence
                    .inventory
                    .and_then(|i| i.inactive_brokers.first())
                    .map(String::as_str)
            }),
            Some(Advice::MasterWithoutReplica) => evidence
                .inventory
                .and_then(|i| i.masters_without_replica.first())
                .map(String::as_str),
            Some(Advice::NoInSyncReplica) => evidence
                .replication
                .and_then(|r| r.masters_without_in_sync_replica.first())
                .map(String::as_str),
            Some(Advice::ReplicaNotInSync) => evidence
                .replication
                .and_then(|r| r.masters_with_lagging_replica.first())
                .map(String::as_str),
            Some(Advice::NoBrokerRegistered | Advice::VersionSkew) | None => None,
        };
        if let Some(address) = broker.and_then(Next::broker_address) {
            return Next {
                args: vec!["why".into(), address],
                reason: "Inspect the named Broker and its replicas.",
            };
        }
    }
    Next {
        args: vec!["ls".into(), "brokers".into()],
        reason: "List the registered masters.",
    }
}
