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
use rocketmq_admin_core::core::diagnosis::health::Rows;

use super::{Error, Next, Reads, Report, Request, Scope, Subject, health};

pub(super) async fn run(
    reads: &mut dyn Reads,
    scope: &mut Scope,
    name: &str,
    request: &Request<'_>,
) -> Result<Report, Error> {
    let inventory = health::inventory(reads, scope).await?;
    let selected = inventory.iter().find(|broker| broker.broker_name == name);
    let evidence = match selected {
        Some(target) => observe(reads, scope, target).await?,
        None => Evidence {
            summary: Rows::missing(GapReason::ObjectMissing(None)),
            diagnostics: Rows::complete(Vec::new()),
            ha: Rows::complete(Vec::new()),
            config: Rows::complete(Vec::new()),
        },
    };
    Ok(report(name, &evidence, request))
}

fn report(name: &str, evidence: &Evidence, request: &Request<'_>) -> Report {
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
    health::report(
        Subject::Broker {
            broker: name.to_owned(),
        },
        broker::assess(name, evidence),
        gaps,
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

async fn observe(reads: &mut dyn Reads, scope: &mut Scope, target: &HealthBroker) -> Result<Evidence, Error> {
    let has_master = target.broker_addrs.contains_key(&0);
    let compare = target.broker_addrs.len() > 1;
    let count = health::runtime_calls(scope, target);
    scope.charge(count * (1 + usize::from(compare)) + usize::from(has_master))?;

    let mut summary = Vec::new();
    let mut diagnostics = Vec::new();
    let mut configs = Vec::new();
    let mut runtime_gaps = Vec::new();
    let mut config_gaps = Vec::new();
    for probe in health::probes(scope, target) {
        let active = match probe.runtime(reads).await {
            Ok(row) => {
                diagnostics.push(row.diagnostics);
                row.broker_active
            }
            Err(reason) => {
                runtime_gaps.push((probe.label(), reason));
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
                Err(reason) => config_gaps.push((probe.label(), reason)),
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
    Ok(Evidence {
        summary: Rows::complete(summary),
        diagnostics: health::observed(diagnostics, &runtime_gaps),
        config: health::observed(configs, &config_gaps),
        ha,
    })
}
