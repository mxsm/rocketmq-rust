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

use rocketmq_admin_core::core::broker::{
    HealthBroker, HealthInstance, HealthRuntime, MAX_EXACT_BROKER_INSTANCES, canonical_remoting_endpoint,
    is_logical_broker_name,
};
use rocketmq_admin_core::core::diagnosis::broker::Config;
use rocketmq_admin_core::core::diagnosis::cluster::evidence_id::{BROKER_ACTIVITY, BROKER_VERSION};
use rocketmq_admin_core::core::diagnosis::health::{Assessment, Gap, Outcome, Rows};
use rocketmq_admin_core::core::diagnosis::{BrokerCoverage, GapReason, Severity, conclusion};
use rocketmq_admin_core::core::infrastructure_observation::BrokerHaObservation;

use super::{Cause, Conclusion, Exclusion, Next, Report, Request, Subject, explain, gaps};
use crate::next::diagnosis::gap_reason;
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

// A recording supplies rows directly, without the live topology parser.
// Reject duplicate logical names before reducing the rows to master pins
// so that counts and read budgets refer to the same set of instances.
fn validate_membership(inventory: &[HealthBroker]) -> Result<(), Error> {
    let mut names = BTreeSet::new();
    let mut endpoints = BTreeSet::new();
    for broker in inventory {
        if !is_logical_broker_name(&broker.broker_name)
            || !names.insert(&broker.broker_name)
            || !(1..=MAX_EXACT_BROKER_INSTANCES).contains(&broker.broker_addrs.len())
        {
            return Err(Error::InventoryChanged);
        }
        for (&id, address) in &broker.broker_addrs {
            let endpoint = canonical_remoting_endpoint(address).ok_or(Error::InventoryChanged)?;
            if id > i64::MAX as u64 || !endpoints.insert(endpoint) {
                return Err(Error::InventoryChanged);
            }
        }
    }
    Ok(())
}

fn same_endpoint(pin: Option<&String>, current: Option<&String>) -> bool {
    let endpoint = |address: Option<&String>| address.and_then(|addr| canonical_remoting_endpoint(addr));
    endpoint(pin).is_some_and(|pin| Some(pin) == endpoint(current))
}

/// Names whose registered master differs from the pins, in either direction.
/// An ambiguous inventory has no reliable names.
pub(in crate::next) fn moved(pins: &BTreeMap<String, String>, inventory: &[HealthBroker]) -> BTreeSet<String> {
    if validate_membership(inventory).is_err() {
        return BTreeSet::new();
    }
    let current = masters(inventory);
    pins.keys()
        .chain(current.keys())
        .filter(|name| !same_endpoint(pins.get(*name), current.get(*name)))
        .cloned()
        .collect()
}

fn registered(scope: &Scope) -> bool {
    matches!(scope.health, HealthInventory::Registered)
}

/// For a direct ad hoc read, selection and discovery are the same operation.
/// An archive needs a typed observation under the Why verb for each round.
/// A named context never accepts a different master. An ad hoc recording keeps
/// the changed inventory as evidence, and `master_pinned` bounds its reads.
pub(super) async fn inventory(reads: &mut dyn Reads, scope: &mut Scope) -> Result<Vec<HealthBroker>, Error> {
    if let HealthInventory::Discovered(rows) = &scope.health {
        return Ok(rows.clone());
    }
    scope.charge(1)?;
    let rows = reads
        .query_health_inventory(&scope.cluster)
        .await
        .map_err(|_| Error::Unavailable("Could not read the Broker inventory."))?;
    validate_membership(&rows)?;
    if registered(scope) && !moved(&scope.masters, &rows).is_empty() {
        return Err(Error::InventoryChanged);
    }
    Ok(rows)
}

/// A cluster report must not present the remaining Brokers as the whole
/// cluster after one of the original Brokers has left the inventory.
pub(super) fn require_pinned(scope: &Scope, inventory: &[HealthBroker]) -> Result<(), Error> {
    let present = |name: &String| inventory.iter().any(|broker| broker.broker_name == *name);
    if scope.masters.keys().all(present) {
        Ok(())
    } else {
        Err(Error::InventoryChanged)
    }
}

/// Never send a read to a master that was not selected when the command started.
fn master_pinned(scope: &Scope, broker: &HealthBroker) -> bool {
    same_endpoint(scope.masters.get(&broker.broker_name), broker.broker_addrs.get(&0))
}

/// A named context authorizes its pinned masters only. Keep the same
/// restriction for budgeting, runtime observations and configuration.
pub(super) fn runtime_calls(scope: &Scope, broker: &HealthBroker) -> usize {
    probes(scope, broker).filter(|probe| probe.refused.is_none()).count()
}

/// Replication status comes from the master alone.
pub(super) fn ha_calls(scope: &Scope, broker: &HealthBroker) -> usize {
    usize::from(master_pinned(scope, broker))
}

/// Comparing configurations needs two instances that this command may read.
/// A master that moved still counts, so its absence stays visible as a gap.
pub(super) fn compares_config(scope: &Scope, broker: &HealthBroker) -> bool {
    !registered(scope) && broker.broker_addrs.len() > 1
}

pub(super) struct Probe {
    instance: HealthInstance,
    refused: Option<GapReason>,
}

pub(super) fn probes<'a>(scope: &Scope, broker: &'a HealthBroker) -> impl Iterator<Item = Probe> + 'a {
    let registered = registered(scope);
    let master_pinned = master_pinned(scope, broker);
    broker.broker_addrs.iter().map(move |(&broker_id, endpoint)| Probe {
        instance: HealthInstance {
            broker_name: broker.broker_name.clone(),
            broker_id,
            broker_addr: endpoint.clone(),
        },
        refused: match broker_id {
            0 if master_pinned => None,
            0 => Some(GapReason::Unreachable),
            _ => registered.then_some(GapReason::PermissionDenied),
        },
    })
}

impl Probe {
    /// A registered replica of a named context is outside its authorization.
    pub(super) fn permitted(&self) -> bool {
        self.refused != Some(GapReason::PermissionDenied)
    }

    pub(super) fn broker_id(&self) -> u64 {
        self.instance.broker_id
    }

    pub(super) fn label(&self) -> String {
        format!("{}.{}", self.instance.broker_name, self.broker_id())
    }

    pub(super) async fn runtime(&self, reads: &mut dyn Reads) -> Result<HealthRuntime, GapReason> {
        if let Some(reason) = self.refused {
            return Err(reason);
        }
        let row = reads
            .query_health_runtime(&self.instance)
            .await
            .map_err(|e| gap_reason(&e))?;
        if row.diagnostics.broker_id != self.broker_id() {
            return Err(GapReason::Unreachable);
        }
        Ok(row)
    }

    pub(super) async fn config(&self, reads: &mut dyn Reads) -> Result<Config, GapReason> {
        if let Some(reason) = self.refused {
            return Err(reason);
        }
        let row = reads
            .query_health_config(&self.instance)
            .await
            .map_err(|e| gap_reason(&e))?;
        if row.broker_id != self.broker_id() {
            return Err(GapReason::Unreachable);
        }
        Ok(row)
    }
}

pub(super) async fn master_ha(
    reads: &mut dyn Reads,
    scope: &Scope,
    broker: &HealthBroker,
) -> Result<BrokerHaObservation, GapReason> {
    if !master_pinned(scope, broker) {
        return Err(GapReason::Unreachable);
    }
    let row = reads
        .query_health_ha(&scope.cluster, broker)
        .await
        .map_err(|e| gap_reason(&e))?;
    if row.broker_id != 0 || row.broker_name != broker.broker_name {
        return Err(GapReason::Unreachable);
    }
    Ok(row)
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
        match gap.source {
            BROKER_ACTIVITY | BROKER_VERSION => gaps::coverage_text(&gap.coverage, "instances measured"),
            _ => gaps::coverage(&gap.coverage),
        }
    } else if gap.reason == GapReason::NotSupported {
        "measurement unavailable".into()
    } else {
        gaps::reason(gap.reason).into()
    };
    format!("{} {reason}", gap.source)
}

/// The same rules over the instances that a named context may read.
pub(super) struct Pinned<A> {
    pub(super) rules: Vec<Assessment<A>>,
    pub(super) incomplete: Vec<Gap>,
}

/// Decide from every registered instance first. An unread replica leaves a rule
/// open, and its absence is by design rather than a failed read. If the pinned
/// masters answered the rule, report that the replicas were not checked. Any
/// gap on the masters themselves stays unknown.
fn settle<A>(
    rules: Vec<Assessment<A>>,
    pinned: Vec<Assessment<A>>,
    replicas_not_checked: &mut Vec<&'static str>,
) -> Vec<Assessment<A>> {
    let mut pinned: BTreeMap<_, _> = pinned.into_iter().map(|rule| (rule.rule_id, rule.outcome)).collect();
    let mut settled = Vec::with_capacity(rules.len());
    for mut rule in rules {
        if matches!(rule.outcome, Outcome::Unknown(_)) {
            match pinned.remove(rule.rule_id) {
                Some(Outcome::RuledOut(_) | Outcome::NotApplicable) => {
                    replicas_not_checked.push(rule.rule_id);
                    continue;
                }
                Some(gaps @ Outcome::Unknown(_)) => rule.outcome = gaps,
                Some(Outcome::Holds(_)) | None => {}
            }
        }
        settled.push(rule);
    }
    settled
}

/// Keep the stable severity and confidence ordering used by the health
/// reports. Inapplicable checks do not count as exclusions.
pub(super) fn report<A>(
    subject: Subject,
    rules: Vec<Assessment<A>>,
    incomplete: Vec<Gap>,
    pinned: Option<Pinned<A>>,
    follow: impl FnOnce(&BTreeSet<&'static str>, Option<&A>) -> Next,
    request: &Request<'_>,
) -> Report {
    let mut output = Report::default();
    let mut replicas_not_checked = Vec::new();
    let (rules, incomplete) = match pinned {
        Some(pinned) => (
            settle(rules, pinned.rules, &mut replicas_not_checked),
            pinned.incomplete,
        ),
        None => (rules, incomplete),
    };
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
    // A confirmed missing target leads even a severe finding on the
    // other half of the path. Keep Topic before Group when both are absent.
    findings.sort_by(|(left, a), (right, b)| {
        (*right == conclusion::TARGET_NOT_FOUND)
            .cmp(&(*left == conclusion::TARGET_NOT_FOUND))
            .then_with(|| rank(b.severity).cmp(&rank(a.severity)))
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
    let mut output = explain(
        output,
        subject,
        causes,
        ruled_out,
        next,
        request.all,
        request.fail_on_cause,
    );
    if let Some(view) = &mut output.diagnosis {
        view.replicas_not_checked = replicas_not_checked;
    }
    output
}

#[cfg(test)]
mod tests {
    use rocketmq_admin_core::core::diagnosis::{Comparison, Condition, RuleValue};

    use super::*;

    #[test]
    fn an_unread_replica_is_not_a_failed_read_but_a_silent_master_is() {
        let unknown = |source| {
            Outcome::Unknown(vec![Gap {
                source,
                reason: GapReason::Timeout,
                coverage: BrokerCoverage::default(),
            }])
        };
        let excluded = || {
            Outcome::RuledOut(Comparison {
                metric: "count",
                actual: RuleValue::Count(0),
                condition: Condition::AtLeast,
                threshold: RuleValue::Count(1),
            })
        };
        let rules = |outcomes: Vec<(&'static str, Outcome<()>)>| {
            let outcomes = outcomes.into_iter();
            outcomes
                .map(|(rule_id, outcome)| Assessment { rule_id, outcome })
                .collect::<Vec<_>>()
        };
        let mut not_checked = Vec::new();
        let settled = settle(
            rules(vec![
                ("master_only", excluded()),
                ("inactive", unknown("all")),
                ("config", unknown("all")),
                ("store", unknown("all")),
            ]),
            rules(vec![
                ("master_only", unknown("ignored")),
                ("inactive", excluded()),
                ("config", Outcome::NotApplicable),
                ("store", unknown("master")),
            ]),
            &mut not_checked,
        );
        assert_eq!(not_checked, ["inactive", "config"]);
        assert_eq!(
            settled,
            rules(vec![("master_only", excluded()), ("store", unknown("master"))])
        );
    }

    #[test]
    fn reject_ambiguous_or_empty_registration_sets_on_replay() {
        let master = HealthBroker {
            broker_name: "a".into(),
            broker_addrs: BTreeMap::from([(0, "127.0.0.1:10911".into())]),
        };
        let mut other = HealthBroker {
            broker_name: "b".into(),
            broker_addrs: BTreeMap::new(),
        };
        assert!(validate_membership(&[master.clone(), other.clone()]).is_err());
        other.broker_addrs.insert(1, "127.0.0.1:10911".into());
        assert!(validate_membership(&[master.clone(), other.clone()]).is_err());
        other.broker_addrs.insert(1, "127.0.0.1:10912".into());
        assert!(validate_membership(&[master.clone(), other.clone()]).is_ok());
        other.broker_name = master.broker_name.clone();
        assert!(validate_membership(&[master, other]).is_err());
    }
}
