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

//! A Broker name includes every registration id. Charge only the selected
//! endpoints. The same runtime reply supplies activity and diagnostics.

#[cfg(test)]
mod tests;

use std::collections::BTreeSet;

use rocketmq_admin_core::core::broker::HealthBroker;
use rocketmq_admin_core::core::diagnosis::GapReason;
use rocketmq_admin_core::core::diagnosis::broker::evidence_id::{BROKER_CONFIG, BROKER_DIAGNOSTICS, HA_STATUS};
use rocketmq_admin_core::core::diagnosis::broker::{self, Advice, Evidence, Instance};
use rocketmq_admin_core::core::diagnosis::health::{Gap, Rows};

use super::{Error, Next, Reads, Report, Request, Scope, Subject, health};

pub(super) async fn run(
    reads: &mut dyn Reads,
    scope: &mut Scope,
    name: &str,
    request: &Request<'_>,
) -> Result<Report, Error> {
    let inventory = health::inventory(reads, scope).await?;
    let selected = inventory.iter().find(|broker| broker.broker_name == name);
    let (evidence, pinned) = match selected {
        Some(target) => observe(reads, scope, target).await?,
        None => (
            Evidence {
                summary: Rows::missing(GapReason::ObjectMissing(None)),
                diagnostics: Rows::complete(Vec::new()),
                ha: Rows::complete(Vec::new()),
                config: Rows::complete(Vec::new()),
            },
            None,
        ),
    };
    Ok(report(name, &evidence, pinned.as_ref(), request))
}

fn incomplete(evidence: &Evidence) -> Vec<Gap> {
    let mut gaps = Vec::new();
    if !evidence.diagnostics.is_complete() {
        gaps.push(evidence.diagnostics.gap(BROKER_DIAGNOSTICS));
    }
    if !evidence.config.is_complete() {
        gaps.push(evidence.config.gap(BROKER_CONFIG));
    }
    if !evidence.ha.is_complete() {
        gaps.push(evidence.ha.gap(HA_STATUS));
    }
    gaps
}

fn report(name: &str, evidence: &Evidence, pinned: Option<&Evidence>, request: &Request<'_>) -> Report {
    health::report(
        Subject::Broker {
            broker: name.to_owned(),
        },
        broker::assess(name, evidence),
        incomplete(evidence),
        pinned.map(|evidence| health::Pinned {
            rules: broker::assess(name, evidence),
            incomplete: incomplete(evidence),
        }),
        |missing, advice| follow(name, missing, advice),
        request,
    )
}

fn follow(name: &str, missing: &BTreeSet<&'static str>, advice: Option<&Advice>) -> Next {
    // Prioritize a read that can fill a gap. With no master, "get"
    // cannot provide any runtime data for this name.
    let replication = || Next {
        args: vec![
            "ls".into(),
            "brokers".into(),
            "--where".into(),
            "in_sync IS NULL OR in_sync = FALSE".into(),
        ],
        reason: "Check replication status across masters.",
    };
    match advice {
        Some(Advice::MasterMissing) => Next {
            args: vec!["why".into(), format!("broker/{name}"), "--all".into()],
            reason: "Check registration again after the master returns.",
        },
        Some(Advice::TargetNotFound) => Next {
            args: vec!["ls".into(), "brokers".into()],
            reason: "Check the registered Broker names and masters.",
        },
        _ if missing.contains(HA_STATUS) => replication(),
        _ if !missing.is_empty() => Next {
            args: vec!["get".into(), format!("broker/{name}")],
            reason: "Check that the master responds before retrying the missing measurements.",
        },
        Some(Advice::NoInSyncReplica | Advice::ReplicaNotInSync | Advice::SyncReplicationStalled) => replication(),
        Some(
            Advice::BrokerInstanceInactive
            | Advice::BrokerNotReady
            | Advice::ConfigInconsistent
            | Advice::DispatchBehind
            | Advice::IndexRebuildFailed
            | Advice::RecoveryFailed
            | Advice::StoreNotWriteable
            | Advice::StoreUnderPressure,
        )
        | None => Next {
            args: vec!["get".into(), format!("broker/{name}")],
            reason: "Inspect the master runtime and disk usage.",
        },
    }
}

/// Return the evidence about every registered instance, and about the pinned
/// master alone if the context may not read the replicas.
async fn observe(
    reads: &mut dyn Reads,
    scope: &mut Scope,
    target: &HealthBroker,
) -> Result<(Evidence, Option<Evidence>), Error> {
    let has_master = target.broker_addrs.contains_key(&0);
    let count = health::runtime_calls(scope, target);
    // One readable configuration has nothing to be compared with.
    let compare = count > 1;
    scope.charge(count * (1 + usize::from(compare)) + usize::from(has_master))?;

    let mut summary = Vec::new();
    let mut diagnostics = Vec::new();
    let mut configs = Vec::new();
    let mut runtime_gaps = Vec::new();
    let mut config_gaps = Vec::new();
    let mut unread = BTreeSet::new();
    for probe in health::probes(scope, target) {
        if !probe.permitted() {
            unread.insert(probe.broker_id());
        }
        let active = match probe.runtime(reads).await {
            Ok(row) => {
                diagnostics.push(row.diagnostics);
                row.broker_active
            }
            Err(reason) => {
                runtime_gaps.push((probe.broker_id(), probe.label(), reason));
                None
            }
        };
        summary.push(Instance {
            broker_id: probe.broker_id(),
            broker_active: active,
        });
        if compare {
            match probe.config(reads).await {
                Ok(row) => configs.push(row),
                Err(reason) => config_gaps.push((probe.broker_id(), probe.label(), reason)),
            }
        }
    }
    let ha = if has_master {
        match health::master_ha(reads, scope, target).await {
            Ok(row) => Rows::complete(vec![row]),
            Err(reason) => Rows::missing(reason),
        }
    } else {
        Rows::complete(Vec::new())
    };
    // Rows exist only for instances that were read, so only the registrations
    // and the gaps depend on which instances are in view.
    let evidence = |hidden: &BTreeSet<u64>| {
        let gaps = |all: &[(u64, String, GapReason)]| {
            all.iter()
                .filter(|(id, ..)| !hidden.contains(id))
                .map(|(_, label, reason)| (label.clone(), *reason))
                .collect::<Vec<_>>()
        };
        Evidence {
            summary: Rows::complete(
                summary
                    .iter()
                    .filter(|row: &&Instance| !hidden.contains(&row.broker_id))
                    .copied()
                    .collect(),
            ),
            diagnostics: health::observed(diagnostics.clone(), &gaps(&runtime_gaps)),
            config: health::observed(configs.clone(), &gaps(&config_gaps)),
            ha: ha.clone(),
        }
    };
    let pinned = (has_master && !unread.is_empty()).then(|| evidence(&unread));
    Ok((evidence(&BTreeSet::new()), pinned))
}
