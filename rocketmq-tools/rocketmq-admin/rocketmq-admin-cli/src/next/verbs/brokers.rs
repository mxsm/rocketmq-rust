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

//! Master addresses come from the same pinned inventory as the read plan.

use std::collections::BTreeMap;

use rocketmq_admin_core::core::broker::BrokerRuntimeRow;

use crate::next::columns::Read;
use crate::next::filter::Plan;
use crate::next::reads::{Error, Reads, Scope};
use crate::next::render::{Cell, Record, Report};

pub(in crate::next) async fn list(reads: &mut dyn Reads, scope: &mut Scope, plan: &Plan) -> Result<Report, Error> {
    let mut report = Report::default();
    let mut rows = BTreeMap::new();
    let mut remaining = BTreeMap::new();
    let mut observations = if plan.needs(Read::BrokerRuntime) {
        scope.charge(scope.masters.len())?;
        runtime(reads, &scope.masters).await
    } else {
        BTreeMap::new()
    };
    for (name, endpoint) in &scope.masters {
        let mut row = Record::new(format!("broker/{name}"));
        if plan.needs(Read::BrokerRuntime) {
            let observation = observations.remove(name);
            if observation.is_none() {
                report.unknown(format!("Runtime unavailable on {name}"));
            }
            set_runtime(&mut row, observation, |column| plan.references(column));
        }
        if plan.needs(Read::BrokerHa) && plan.pending(&row)? {
            remaining.insert(name.clone(), endpoint.clone());
        }
        rows.insert(name.clone(), row);
    }

    if !remaining.is_empty() {
        scope.charge(remaining.len())?;
        let observed = reads.query_ha_pinned(&remaining).await.ok();
        for (name, row) in &mut rows {
            if remaining.contains_key(name) {
                let in_sync = observed.as_ref().and_then(|result| result.data.get(name)).copied();
                row.set("in_sync", in_sync);
            }
        }
    }
    // Only the NameServer can confirm these Brokers. Nothing was read from them.
    for name in &scope.without_master {
        let mut row = Record::new(format!("broker/{name}")).unread("No master is registered");
        set_runtime(&mut row, None, |column| plan.references(column));
        if plan.references("in_sync") {
            row.set("in_sync", Cell::Unknown);
        }
        rows.insert(name.clone(), row);
    }
    for row in rows.into_values() {
        report.push(row);
    }
    Ok(report)
}

pub(super) async fn get_broker(
    reads: &mut dyn Reads,
    scope: &mut Scope,
    name: &str,
    id: Option<u64>,
) -> Result<Report, Error> {
    if id.is_some_and(|id| id != 0) {
        return Err(Error::Missing("The requested replica is outside the master inventory."));
    }
    let endpoint = scope
        .masters
        .get(name)
        .ok_or(Error::Missing("Broker not found."))?
        .clone();
    scope.charge(1)?;
    let pins = BTreeMap::from([(name.to_owned(), endpoint)]);
    let mut report = Report::default();
    let mut row = Record::new(format!("broker/{name}"));
    let observed = runtime(reads, &pins).await.remove(name);
    if observed.is_none() {
        report.unknown(format!("Runtime unavailable on {name}"));
    }
    set_runtime(&mut row, observed, |_| true);
    report.push(row);
    Ok(report)
}

async fn runtime(reads: &mut dyn Reads, masters: &BTreeMap<String, String>) -> BTreeMap<String, BrokerRuntimeRow> {
    reads
        .query_broker_runtime_pinned(masters)
        .await
        .into_iter()
        .flat_map(|result| result.data)
        .map(|row| (row.broker_name.clone(), row))
        .collect()
}

fn set_runtime(row: &mut Record, observed: Option<BrokerRuntimeRow>, requested: impl Fn(&str) -> bool) {
    if requested("disk") {
        row.set(
            "disk",
            observed.as_ref().and_then(|r| r.disk).map(|usage| usage.value()),
        );
    }
    if requested("version") {
        row.set("version", observed.as_ref().and_then(|r| r.version.as_deref()));
    }
    if requested("role") {
        row.set("role", observed.and_then(|r| r.role));
    }
}
