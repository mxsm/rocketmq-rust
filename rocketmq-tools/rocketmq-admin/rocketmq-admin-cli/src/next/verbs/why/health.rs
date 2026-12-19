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

//! Health checks share a topology, a call budget and the same rendering of
//! missing observations. No endpoint is carried into a finding.

use std::collections::{BTreeMap, BTreeSet};

use rocketmq_admin_core::core::broker::{HealthBroker, canonical_remoting_endpoint};
use rocketmq_admin_core::core::diagnosis::health::{Assessment, Gap, Outcome, Rows};
use rocketmq_admin_core::core::diagnosis::{BrokerCoverage, GapReason, Severity};

use super::{Cause, Conclusion, Exclusion, Next, Report, Request, Subject, explain, gaps};
use crate::next::reads::{Error, HealthInventory, Reads, Scope};

pub(in crate::next) fn masters(inventory: &[HealthBroker]) -> BTreeMap<String, String> {
    inventory
        .iter()
        .filter_map(|broker| {
            broker
                .broker_addrs
                .get(&0)
                .map(|addr| (broker.broker_name.clone(), addr.clone()))
        })
        .collect()
}

fn verify(scope: &Scope, inventory: &[HealthBroker]) -> Result<(), Error> {
    let current = masters(inventory);
    if current.len() != scope.masters.len()
        || scope.masters.iter().any(|(name, original)| {
            let Some(expected) = canonical_remoting_endpoint(original) else {
                return true;
            };
            current
                .get(name)
                .and_then(|addr| canonical_remoting_endpoint(addr))
                .as_ref()
                != Some(&expected)
        })
    {
        return Err(Error::InventoryChanged);
    }
    Ok(())
}

/// For a direct ad hoc read, selection and discovery are the same operation.
/// An archive needs a typed observation under the Why verb for each round.
/// Neither a new master nor a changed replica can redirect subsequent reads.
pub(super) async fn inventory(reads: &mut dyn Reads, scope: &mut Scope) -> Result<Vec<HealthBroker>, Error> {
    if let HealthInventory::Discovered(rows) = &scope.health {
        return Ok(rows.clone());
    }
    scope.charge(1)?;
    let rows = reads
        .query_health_inventory(&scope.cluster)
        .await
        .map_err(|_| Error::Unavailable("Could not read the Broker inventory."))?;
    verify(scope, &rows)?;
    if let HealthInventory::Observed(previous) = &mut scope.health {
        if let Some(pins) = previous {
            if *pins != rows {
                return Err(Error::InventoryChanged);
            }
        } else {
            *previous = Some(rows.clone());
        }
    }
    Ok(rows)
}

/// Missing replies retain their logical instance ids, even when the same
/// rule already holds on a different instance.
pub(super) fn observed<T>(rows: Vec<T>, missing: &[(String, GapReason)]) -> Rows<T> {
    Rows {
        coverage: BrokerCoverage::new(
            Some(rows.len() + missing.len()),
            rows.len(),
            missing.iter().map(|(name, gap)| (name.as_str(), *gap)),
        ),
        rows,
        gap: None,
    }
}

fn rank(severity: Severity) -> u8 {
    match severity {
        Severity::Unknown | Severity::Healthy => 0,
        Severity::Low => 1,
        Severity::Medium => 2,
        Severity::High => 3,
        Severity::Critical => 4,
    }
}

fn detail(gap: &Gap) -> String {
    let reason = if gap.coverage.expected.is_some() && !gap.coverage.is_complete() {
        gaps::coverage(&gap.coverage)
    } else if gap.reason == GapReason::NotSupported {
        "measurement unavailable".into()
    } else {
        gaps::reason(gap.reason).into()
    };
    format!("{} {reason}", gap.source)
}

/// Keep the stable severity and confidence ordering used by the health
/// reports. Inapplicable checks do not count as exclusions.
pub(super) fn report<A>(
    subject: Subject,
    rules: Vec<Assessment<A>>,
    incomplete: Vec<Gap>,
    follow: impl FnOnce(&BTreeSet<&'static str>, Option<&A>) -> Next,
    request: &Request<'_>,
) -> Report {
    let mut output = Report::default();
    let mut missing = BTreeSet::new();
    let mut findings = Vec::new();
    let mut ruled_out = Vec::new();
    for rule in rules {
        match rule.outcome {
            Outcome::NotApplicable => {}
            Outcome::Holds(finding) => findings.push((rule.rule_id, finding)),
            Outcome::Unknown(absent) => {
                missing.extend(absent.iter().map(|gap| gap.source));
                output.unresolved(rule.rule_id, absent.iter().map(detail).collect::<Vec<_>>().join(", "));
            }
            Outcome::RuledOut(test) => ruled_out.push(Exclusion::new(&None, rule.rule_id, test)),
        }
    }
    for gap in incomplete {
        if missing.insert(gap.source) {
            output.unresolved(gap.source, detail(&gap));
        }
    }
    findings.sort_by(|(_, a), (_, b)| {
        rank(b.severity)
            .cmp(&rank(a.severity))
            .then_with(|| b.confidence.total_cmp(&a.confidence))
    });
    let next = follow(&missing, findings.first().map(|(_, finding)| &finding.advice));
    let causes = findings
        .into_iter()
        .map(|(rule, finding)| Cause {
            topic: None,
            finding: Conclusion {
                rule,
                reason: finding.reasoning,
                evidence: finding.evidence_refs,
                display: None,
            },
            explains: Vec::new(),
        })
        .collect();
    explain(
        output,
        subject,
        causes,
        ruled_out,
        next,
        request.all,
        request.fail_on_cause,
    )
}
