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

//! Shared connection and runtime evidence for group, queue and client reads.

use std::collections::{BTreeMap, BTreeSet};

use rocketmq_admin_core::core::client_connection::{MAX_CLIENT_CONNECTION_ROWS, QueryConsumerConnectionsRequest};
use rocketmq_admin_core::core::consumer_runtime::{ConsumerClientRuntime, QueryConsumerClientRuntimeRequest};

use crate::next::address::{Address, Object};
use crate::next::reads::{self, Error, Reads, Scope};
use crate::next::render::{Record, Report};

#[derive(Default)]
pub(super) struct Connections {
    /// One relay per client. Distinct clients, not TCP connections, own queues.
    pub(super) clients: BTreeMap<String, String>,
    pub(super) partial: bool,
    pub(super) subscriptions: BTreeSet<String>,
    brokers: BTreeMap<String, BTreeSet<String>>,
}

impl Connections {
    pub(super) fn records(&self, group: &str) -> Vec<Record> {
        let mut rows = Vec::with_capacity(self.clients.len());
        for (id, brokers) in &self.brokers {
            let mut row = Record::new(format!("client/{id}"));
            row.set("client_id", id.clone());
            row.set("group", group);
            row.set("online", true);
            row.set("brokers", brokers.iter().cloned().collect::<Vec<_>>());
            rows.push(row);
        }
        rows
    }
}

fn addressable(id: &str) -> bool {
    format!("client/{id}")
        .parse::<Address>()
        .is_ok_and(|address| matches!(address.object(), Object::Client(parsed) if parsed == id))
}

/// The caller first checks the full group inventory. An unavailable response
/// cannot establish an empty connection set, even if no Broker answers.
pub(super) async fn connections(reads: &mut dyn Reads, scope: &mut Scope, group: &str) -> Result<Connections, Error> {
    let request = QueryConsumerConnectionsRequest::try_new(&scope.cluster, group, MAX_CLIENT_CONNECTION_ROWS)
        .map_err(|_| Error::Usage("Invalid consumer group."))?;
    scope.charge(scope.masters.len())?;
    let Ok(observed) = reads.query_consumer_connections_pinned(&request, &scope.masters).await else {
        return Ok(Connections {
            partial: true,
            ..Connections::default()
        });
    };
    scope.truncated |= observed.data.truncated;
    let mut result = Connections {
        partial: observed.partial || observed.data.truncated,
        subscriptions: observed.data.subscriptions,
        ..Connections::default()
    };
    for (id, brokers) in observed.data.brokers_by_client {
        let Some(relay) = brokers.first() else {
            result.partial = true;
            continue;
        };
        if !addressable(&id) || !brokers.iter().all(|broker| scope.masters.contains_key(broker)) {
            result.partial = true;
            continue;
        }
        result.clients.insert(id.clone(), relay.clone());
        result.brokers.insert(id, brokers);
    }
    Ok(result)
}

pub(super) async fn runtime(
    reads: &mut dyn Reads,
    scope: &mut Scope,
    group: &str,
    broker: &str,
    id: &str,
) -> Result<Option<ConsumerClientRuntime>, Error> {
    let request = QueryConsumerClientRuntimeRequest::try_new(&scope.cluster, group, broker, id)
        .map_err(|_| Error::Usage("Invalid client selection."))?;
    scope.charge(1)?;
    Ok(reads
        .query_consumer_client_runtime_pinned(&request, &scope.masters)
        .await
        .ok()
        .inspect(|runtime| scope.truncated |= runtime.truncated))
}

pub(in crate::next) async fn list(reads: &mut dyn Reads, scope: &mut Scope, group: &str) -> Result<Report, Error> {
    scope.ensure(1 + scope.masters.len())?;
    reads::require_group(reads, scope, group).await?;
    let evidence = connections(reads, scope, group).await?;
    let mut report = Report::default();
    for row in evidence.records(group) {
        report.push(row);
    }
    if evidence.partial {
        report.unknown(format!("Incomplete connections for group/{group}"));
    }
    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn client_ids_must_round_trip_without_becoming_a_facet() {
        assert!(addressable("orders@host#1"));
        assert!(addressable("opaque/path"));
        assert!(!addressable("opaque/offsets"));
        assert!(!addressable("bad\nname"));
        assert!(!addressable(""));
    }
}
