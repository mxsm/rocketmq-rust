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

//! Group configuration and lag belong to individual Brokers. Connections
//! and subscriptions are sets across the whole group.

#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, BTreeSet};

use rocketmq_admin_core::core::consumer::GroupConfigTables;
use rocketmq_admin_core::core::consumer_observation::QueryConsumerProgressResult;
use rocketmq_admin_core::core::query::{AdminQueryResult, SOURCE_FAILURE_OVERFLOW_WARNING};
use rocketmq_model::common::mix_all::{get_dlq_topic, get_retry_topic};
use rocketmq_model::common::topic::TopicValidator;

use super::super::{clients, get, queues};
use crate::next::reads::{self, Error, Reads, Scope};
use crate::next::render::{Cell, Record};

pub(in crate::next) async fn observe(
    reads: &mut dyn Reads,
    scope: &mut Scope,
    name: &str,
    config_only: bool,
) -> Result<Vec<Record>, Error> {
    let batches = if config_only { 1 } else { 3 };
    scope.ensure(scope.masters.len().checked_mul(batches).ok_or(Error::Budget)?)?;
    let tables = reads::group_tables(reads, scope, name).await?;
    let mut rows: Vec<_> = scope
        .masters
        .keys()
        .map(|broker| configuration(name, broker, &tables))
        .collect();
    if config_only {
        return Ok(rows);
    }

    let lag = match queues::progress(reads, scope, name).await {
        Ok(sample) => lag_by_broker(scope, name, sample),
        Err(Error::Unavailable(_)) => BTreeMap::new(),
        Err(error) => return Err(error),
    };
    for (broker, row) in scope.masters.keys().zip(&mut rows) {
        row.set("lag", lag.get(broker).copied().flatten());
    }
    let links = clients::connections(reads, scope, name).await?;
    rows.push(membership(scope, name, &tables, links));
    Ok(rows)
}

fn configuration(name: &str, broker: &str, tables: &GroupConfigTables) -> Record {
    let mut row = Record::new(format!("group/{name}")).broker(broker);
    let table = tables.get(broker);
    row.set("configured", table.map(|groups| groups.contains_key(name)));
    if let Some(config) = table.and_then(|groups| groups.get(name)) {
        get::group_config(&mut row, config);
    }
    row
}

fn membership(scope: &Scope, name: &str, tables: &GroupConfigTables, links: clients::Connections) -> Record {
    let mut row = Record::new(format!("group/{name}"));
    if links.partial {
        row.set("clients", Cell::Unknown);
        row.set("subscriptions", Cell::Unknown);
    } else {
        row.set("clients", links.clients.into_keys().collect::<Vec<_>>());
        row.set("subscriptions", subscriptions(scope, name, tables, links.subscriptions));
    }
    row
}

fn subscriptions(
    scope: &Scope,
    name: &str,
    tables: &GroupConfigTables,
    mut topics: BTreeSet<String>,
) -> Option<Vec<String>> {
    // Like refs, use configured topics only if there is no live subscription table.
    // An absent Broker table or an omitted topic set cannot establish an empty set.
    if topics.is_empty() {
        for broker in scope.masters.keys() {
            if let Some(config) = tables.get(broker)?.get(name) {
                topics.extend(config.topics.as_ref()?.iter().cloned());
            }
        }
    }
    topics.remove(&get_retry_topic(name));
    topics.remove(&get_dlq_topic(name));
    topics
        .iter()
        .all(|topic| TopicValidator::validate_topic(topic).valid())
        .then(|| topics.into_iter().collect())
}

fn lag_by_broker(
    scope: &Scope,
    name: &str,
    sample: AdminQueryResult<QueryConsumerProgressResult>,
) -> BTreeMap<String, Option<u64>> {
    let mut totals = BTreeMap::new();
    let data = sample.data;
    if data.consumer_group != name
        || data.truncated
        || data.queue_count != data.queues.len()
        || (sample.partial && sample.source_failures.is_empty())
        || sample
            .warnings
            .iter()
            .any(|warning| warning == SOURCE_FAILURE_OVERFLOW_WARNING)
    {
        return totals;
    }
    // Only an observed queue can establish a zero. Keep an overflow unknown
    // for the remainder of the batch, even if later queues would fit.
    for queue in data.queues {
        let total = totals.entry(queue.broker_name).or_insert(Some(0_u64));
        *total = total.and_then(|sum| sum.checked_add(queue.lag));
    }
    for failure in sample.source_failures {
        let broker = failure.logical_target();
        if !scope.masters.contains_key(broker) {
            return BTreeMap::new();
        }
        totals.remove(broker);
    }
    totals
}
