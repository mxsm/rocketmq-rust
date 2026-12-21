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

//! Inventory first. Lag is a group total, while configuration belongs to each master.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use rocketmq_admin_core::core::broker_lag::{BROKER_LAG_BUDGET_WARNING, GroupLag, QueryBrokerLagRequest};
use rocketmq_admin_core::core::consumer::GroupConfigTables;
use rocketmq_admin_core::core::consumer_observation::QueryConsumerGroupDetailsRequest;
use rocketmq_admin_core::core::consumer_runtime::ConsumerClientQueueRuntime;
use rocketmq_protocol::protocol::subscription::subscription_group_config::validate_subscription_group_name;

use super::clients;
use crate::next::columns::Read;
use crate::next::filter::Plan;
use crate::next::reads::{self, Error, Reads, Scope};
use crate::next::render::{Cell, Record, Report};

type LagByBroker = BTreeMap<String, GroupLag>;
type LagByGroup = BTreeMap<String, LagByBroker>;
type Enablement = BTreeMap<String, Option<bool>>;

pub(in crate::next) async fn list(reads: &mut dyn Reads, scope: &mut Scope, plan: &Plan) -> Result<Report, Error> {
    let mut report = Report::default();
    let brokers = scope.masters.len();
    scope.charge(brokers)?;
    let configs = match reads.get_all_subscription_group(&scope.masters).await {
        Ok(result) => {
            for failure in &result.source_failures {
                report.unknown(format!(
                    "Group configuration unavailable on {}",
                    failure.logical_target()
                ));
            }
            result.data
        }
        Err(_) => {
            report.unknown("Group configuration unavailable");
            BTreeMap::new()
        }
    };
    let mut groups: BTreeSet<_> = configs.values().flat_map(|table| table.keys().cloned()).collect();
    let count = groups.len();
    groups.retain(|group| validate_subscription_group_name(group).is_ok());
    if groups.len() != count {
        report.unknown("Unaddressable consumer group in inventory");
    }
    if groups.is_empty() {
        return Ok(report);
    }
    plan.check_inventory(brokers, groups.len())?;
    project(reads, scope, plan, groups, configs, None, report).await
}

// The full configuration decoder supplies defaults for omitted fields. A
// hold on consume_enabled needs an explicit value from the Broker. When a
// second projection is required, a changed answer is inconclusive.
pub(super) async fn enablement(
    reads: &mut dyn Reads,
    scope: &mut Scope,
    group: &str,
    tables: Option<&GroupConfigTables>,
) -> Result<Enablement, Error> {
    let request = QueryConsumerGroupDetailsRequest::try_new(&scope.cluster, group)
        .map_err(|_| Error::Usage("Invalid consumer group or cluster."))?;
    scope.charge(scope.masters.len())?;
    let result = reads
        .query_group_enablement_pinned(&request, &scope.masters)
        .await
        .map_err(|_| Error::Unavailable("Cannot check consumer group enablement."))?;
    if result.partial || !scope.masters.keys().eq(result.data.keys()) {
        return Err(Error::Unavailable("Incomplete consumer group enablement."));
    }
    if tables.is_some_and(|tables| !agrees(group, tables, &result.data)) {
        return Err(Error::Unavailable(
            "Cannot verify a consistent consumer group configuration.",
        ));
    }
    if result.data.values().all(Option::is_none) {
        return Err(Error::Missing("Consumer group not found."));
    }
    Ok(result.data)
}

fn agrees(group: &str, tables: &GroupConfigTables, flags: &Enablement) -> bool {
    flags.iter().all(|(name, enabled)| {
        tables
            .get(name)
            .is_some_and(|table| table.get(group).map(|config| config.consume_enabled) == *enabled)
    })
}

pub(super) async fn observe(
    reads: &mut dyn Reads,
    scope: &mut Scope,
    group: &str,
    plan: &Plan,
) -> Result<Report, Error> {
    // The first sample may already have spent a call on discovery. Reserve
    // every known batch before issuing any reads for this one group.
    let strict = plan.references("consume_enabled");
    let details = plan.needs(Read::GroupConfig) && (!strict || plan.references("topics"));
    let batches = [Read::GroupLag, Read::GroupConnections]
        .into_iter()
        .filter(|batch| plan.needs(*batch))
        .count()
        + usize::from(strict)
        + usize::from(details);
    scope.ensure(scope.masters.len().checked_mul(batches).ok_or(Error::Budget)?)?;
    let mut report = Report::default();
    let configs = if details {
        let tables = reads::group_tables(reads, scope, group).await?;
        if !scope.masters.keys().all(|broker| tables.contains_key(broker)) {
            report.unknown("Incomplete consumer group inventory");
        }
        tables
    } else {
        BTreeMap::new()
    };
    let enabled = if strict {
        Some(enablement(reads, scope, group, details.then_some(&configs)).await?)
    } else {
        None
    };
    let groups = BTreeSet::from([group.to_owned()]);
    project(reads, scope, plan, groups, configs, enabled, report).await
}

async fn project(
    reads: &mut dyn Reads,
    scope: &mut Scope,
    plan: &Plan,
    groups: BTreeSet<String>,
    configs: GroupConfigTables,
    enabled: Option<Enablement>,
    mut report: Report,
) -> Result<Report, Error> {
    let brokers = scope.masters.len();
    let lag = if plan.needs(Read::GroupLag) {
        // No per-group fallback may spend the slots reserved for later reads.
        let batches = if plan.needs(Read::GroupConnections) {
            groups.len()
        } else {
            0
        };
        let reserved = batches.checked_mul(brokers).ok_or(Error::Budget)?;
        group_lag(reads, scope, &groups, reserved, &mut report).await?
    } else {
        BTreeMap::new()
    };
    for group in groups {
        let mut rows = group_rows(
            &group,
            &scope.masters,
            &configs,
            enabled.as_ref(),
            lag.get(&group),
            plan,
        );
        if plan.needs(Read::GroupConnections) && plan.any_pending(&rows)? {
            let connections = clients::connections(reads, scope, &group).await?;
            if connections.partial {
                report.unknown(format!("Incomplete connections for group/{group}"));
            }
            if plan.references("clients") {
                for row in &mut rows {
                    row.set(
                        "clients",
                        (!connections.partial).then_some(connections.clients.len() as u64),
                    );
                }
            }
            if plan.needs(Read::ClientRuntime) && plan.any_pending(&rows)? {
                let mut ids = BTreeSet::new();
                let complete = visit_owners(reads, scope, &group, &connections, |client, _| {
                    ids.insert(client.to_owned());
                })
                .await?;
                push_group_owners(&mut report, rows, complete.then_some(ids));
                continue;
            }
        }
        report.merge(rows);
    }
    Ok(report)
}

async fn group_lag(
    reads: &mut dyn Reads,
    scope: &mut Scope,
    groups: &BTreeSet<String>,
    reserved: usize,
    report: &mut Report,
) -> Result<LagByGroup, Error> {
    let request = QueryBrokerLagRequest::try_new(scope.masters.clone(), groups.clone(), Duration::from_secs(5))
        .map_err(|_| Error::Usage("Invalid or oversized Broker or group inventory for lag."))?;
    let available = scope.remaining.checked_sub(reserved).ok_or(Error::Budget)?;
    if available < scope.masters.len() {
        return Err(Error::Budget);
    }
    let mut left = available;
    let reply = reads.query_broker_lag(&request, &mut left).await;
    scope.charge(available.checked_sub(left).ok_or(Error::Budget)?)?;
    let mut observations = LagByGroup::new();
    let result = match reply {
        Ok(result) => result,
        Err(error) if error.field() == Some("remaining_calls") => return Err(Error::Budget),
        Err(_) => {
            report.unknown("Lag unavailable on all Brokers");
            return Ok(observations);
        }
    };
    if result
        .warnings
        .iter()
        .any(|warning| warning == BROKER_LAG_BUDGET_WARNING)
    {
        report.unknown("Insufficient --max-calls for per-group lag fallback");
    }
    for failure in &result.source_failures {
        report.unknown(format!("Lag unavailable on {}", failure.logical_target()));
    }
    for row in result.data {
        observations
            .entry(row.consumer_group)
            .or_default()
            .entry(row.broker_name)
            .and_modify(|lag| *lag = GroupLag::Unknown)
            .or_insert(row.lag);
    }
    Ok(observations)
}

/// Sum the committed queues. A Broker that reports no offsets for the group has
/// nothing to add. Without offsets on any Broker the lag is NULL, never zero.
/// A Broker that did not answer leaves the total unknown.
fn total_lag(masters: &BTreeMap<String, String>, lag: &LagByBroker) -> Cell {
    let mut total = None;
    for master in masters.keys() {
        match lag.get(master) {
            Some(GroupLag::Known(value)) => match total.unwrap_or(0u64).checked_add(*value) {
                Some(sum) => total = Some(sum),
                None => return Cell::Unknown,
            },
            Some(GroupLag::NoOffsets) => {}
            Some(GroupLag::Unknown) | None => return Cell::Unknown,
        }
    }
    total.map_or(Cell::Null, Cell::from)
}

fn group_rows(
    group: &str,
    masters: &BTreeMap<String, String>,
    configs: &GroupConfigTables,
    enabled: Option<&Enablement>,
    lag: Option<&LagByBroker>,
    plan: &Plan,
) -> Vec<Record> {
    let mut record = Record::new(format!("group/{group}"));
    if plan.needs(Read::GroupLag) {
        record.set(
            "lag",
            lag.map_or(Cell::Unknown, |observed| total_lag(masters, observed)),
        );
    }
    if !plan.references("consume_enabled") && !plan.references("topics") {
        return vec![record];
    }
    masters
        .keys()
        .map(|broker| {
            let config = configs.get(broker).and_then(|entries| entries.get(group));
            let mut row = record.clone().broker(broker.clone());
            if plan.references("consume_enabled") {
                let flag = match enabled {
                    Some(flags) => flags.get(broker).copied().flatten(),
                    None => config.map(|value| value.consume_enabled),
                };
                row.set("consume_enabled", flag);
            }
            if plan.references("topics") {
                row.set(
                    "topics",
                    config
                        .and_then(|value| value.topics.as_ref())
                        .map(|topics| topics.len() as u64),
                );
            }
            row
        })
        .collect()
}

/// Only a complete set of client reports can prove a queue has no owner.
/// Retain at most one client's queue table while collecting the evidence.
pub(super) async fn visit_owners(
    reads: &mut dyn Reads,
    scope: &mut Scope,
    group: &str,
    connections: &clients::Connections,
    mut visit: impl FnMut(&str, Vec<ConsumerClientQueueRuntime>),
) -> Result<bool, Error> {
    if connections.partial {
        return Ok(false);
    }
    scope.ensure(connections.clients.len())?;
    for (client, broker) in &connections.clients {
        let Some(mut runtime) = clients::runtime(reads, scope, group, broker, client).await? else {
            return Ok(false);
        };
        if runtime.truncated {
            return Ok(false);
        }
        runtime
            .queues
            .retain(|queue| !queue.dropped && scope.masters.contains_key(&queue.broker_name));
        if !runtime.queues.is_empty() {
            visit(client, runtime.queues);
        }
    }
    Ok(true)
}

fn push_group_owners(report: &mut Report, mut rows: Vec<Record>, owners: Option<BTreeSet<String>>) {
    if let Some(names) = &owners
        && !names.is_empty()
    {
        for id in names {
            let mut owned = rows.clone();
            for row in &mut owned {
                row.set("owner", id.as_str());
            }
            report.merge(owned);
        }
        return;
    }
    for row in &mut rows {
        row.set("owner", if owners.is_some() { Cell::Null } else { Cell::Unknown });
    }
    report.merge(rows);
}

#[cfg(test)]
mod tests {
    use rocketmq_admin_core::core::consumer::GroupConfigSummary;
    use rocketmq_filter::filter::StrictMatch;

    use super::*;
    use crate::next::columns::Kind;

    #[test]
    fn group_lag_needs_all_masters_and_a_representable_total() {
        let masters = BTreeMap::from([("a".into(), "a:1000".into()), ("b".into(), "b:1000".into())]);
        let mut observed = LagByBroker::from([("a".into(), GroupLag::Known(1))]);
        assert_eq!(total_lag(&masters, &observed), Cell::Unknown);
        for unavailable in [GroupLag::Unknown, GroupLag::Known(u64::MAX)] {
            observed.insert("b".into(), unavailable);
            assert_eq!(total_lag(&masters, &observed), Cell::Unknown);
        }
        observed.insert("b".into(), GroupLag::Known(9));
        assert_eq!(total_lag(&masters, &observed), Cell::Unsigned(10));
    }

    #[test]
    fn a_broker_without_offsets_is_neither_unread_nor_a_zero_total() {
        let masters = BTreeMap::from([("a".into(), "a:1000".into()), ("b".into(), "b:1000".into())]);
        let lag = |a, b| total_lag(&masters, &LagByBroker::from([("a".into(), a), ("b".into(), b)]));
        assert_eq!(lag(GroupLag::Known(7), GroupLag::NoOffsets), Cell::Unsigned(7));
        assert_eq!(lag(GroupLag::NoOffsets, GroupLag::Known(0)), Cell::Unsigned(0));
        assert_eq!(lag(GroupLag::NoOffsets, GroupLag::NoOffsets), Cell::Null);
        assert_eq!(lag(GroupLag::NoOffsets, GroupLag::Unknown), Cell::Unknown);
        let silent = LagByBroker::from([("a".into(), GroupLag::NoOffsets)]);
        assert_eq!(total_lag(&masters, &silent), Cell::Unknown);
    }

    #[test]
    fn strict_filter_joins_total_lag_with_each_brokers_own_configuration() {
        let plan = Plan::compile(
            Kind::Groups,
            Some("lag > 10 AND topics = 0 AND consume_enabled = TRUE"),
            20,
        )
        .unwrap();
        let masters = BTreeMap::from([("a".into(), "a:1000".into()), ("b".into(), "b:1000".into())]);
        let lag = LagByBroker::from([("a".into(), GroupLag::Known(6)), ("b".into(), GroupLag::Known(5))]);
        let config = GroupConfigSummary {
            consume_enabled: true,
            topics: Some(BTreeSet::new()),
            ..Default::default()
        };
        let configs = GroupConfigTables::from([("a".into(), BTreeMap::from([("orders".into(), config)]))]);
        let rows = group_rows("orders", &masters, &configs, None, Some(&lag), &plan);
        assert_eq!(plan.match_record(&rows[0]).unwrap(), StrictMatch::Match);
        assert_eq!(plan.match_record(&rows[1]).unwrap(), StrictMatch::Unknown);
        assert_eq!(rows[1].fields["topics"], Cell::Unknown);
        assert_eq!(rows[1].fields["consume_enabled"], Cell::Unknown);
    }

    #[test]
    fn explicit_enablement_requires_a_consistent_complete_configuration() {
        let masters = BTreeMap::from([("a".into(), "a:1000".into()), ("b".into(), "b:1000".into())]);
        let flags = Enablement::from([("a".into(), Some(true)), ("b".into(), None)]);
        let config = GroupConfigSummary {
            consume_enabled: true,
            ..Default::default()
        };
        let mut tables = GroupConfigTables::from([("a".into(), BTreeMap::from([("orders".into(), config)]))]);
        assert!(!agrees("orders", &tables, &flags));
        tables.insert("b".into(), BTreeMap::new());
        assert!(agrees("orders", &tables, &flags));
        tables.get_mut("a").unwrap().get_mut("orders").unwrap().consume_enabled = false;
        assert!(!agrees("orders", &tables, &flags));

        let plan = Plan::for_group_observation(Some("consume_enabled = TRUE"), 2).unwrap();
        let rows = group_rows("orders", &masters, &GroupConfigTables::new(), Some(&flags), None, &plan);
        assert_eq!(plan.match_record(&rows[0]).unwrap(), StrictMatch::Match);
        assert_eq!(plan.match_record(&rows[1]).unwrap(), StrictMatch::Unknown);
    }

    #[test]
    fn owner_is_null_requires_confirmed_absence() {
        let plan = Plan::compile(Kind::Groups, Some("owner IS NULL"), 20).unwrap();
        let mut report = Report::default();
        for owners in [None, Some(BTreeSet::new()), Some(BTreeSet::from(["client".into()]))] {
            push_group_owners(&mut report, vec![Record::new("group/orders")], owners);
        }
        assert_eq!(plan.match_record(&report.rows[0]).unwrap(), StrictMatch::Unknown);
        assert_eq!(plan.match_record(&report.rows[1]).unwrap(), StrictMatch::Match);
        assert_eq!(plan.match_record(&report.rows[2]).unwrap(), StrictMatch::NoMatch);
    }
}
