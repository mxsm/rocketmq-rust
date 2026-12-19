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

//! Group configuration is read from each master's complete table. A
//! single-group lookup may create a group on a Java Broker.

use std::collections::BTreeMap;

use rocketmq_admin_core::core::consumer_observation::{
    ConsumerConnectionSummary, ConsumerGroupConfigState, ConsumerGroupDetailsBrokerRow,
    QueryConsumerGroupDetailsRequest, QueryConsumerGroupDetailsResult,
};
use rocketmq_admin_core::core::diagnosis::{
    BrokerCoverage, ConsumerGroupState, EvidenceGap, EvidenceSource, GapReason, MissingTarget,
};

use super::coverage::{self, Observation};
use super::{Error, Reads, Scope, timestamp};

pub(super) struct GroupRead {
    pub(super) state: Observation<ConsumerGroupState>,
    /// No connection lookup is needed when every returned table omits the group.
    pub(super) connections: Option<BrokerCoverage>,
}

pub(super) async fn observe(reads: &mut dyn Reads, scope: &mut Scope, group: &str) -> Result<GroupRead, Error> {
    let request = QueryConsumerGroupDetailsRequest::try_new(&scope.cluster, group)
        .map_err(|_| Error::Usage("Invalid consumer group or cluster."))?;
    scope.charge(scope.masters.len())?;
    let tables = coverage::batch(
        &scope.masters,
        EvidenceSource::ConsumerGroup,
        reads.query_group_enablement_pinned(&request, &scope.masters).await,
    );
    // Skip only a confirmed local absence. A failed configuration read
    // cannot establish that a connection lookup would be irrelevant.
    let pins = scope
        .masters
        .iter()
        .filter(|(name, _)| !matches!(tables.borrowed().ok().and_then(|rows| rows.get(*name)), Some(None)))
        .map(|(name, endpoint)| (name.clone(), endpoint.clone()))
        .collect::<BTreeMap<_, _>>();
    if pins.is_empty() {
        let reason = if tables.coverage.is_complete() {
            GapReason::ObjectMissing(Some(MissingTarget::ConsumerGroup))
        } else {
            GapReason::Unreachable
        };
        return Ok(GroupRead {
            state: Observation {
                result: Err(EvidenceGap {
                    source: EvidenceSource::ConsumerGroup,
                    reason,
                }),
                coverage: tables.coverage,
            },
            connections: None,
        });
    }
    scope.charge(pins.len())?;
    let connections = coverage::batch(
        &pins,
        EvidenceSource::ConsumerConnections,
        reads.query_group_connections_pinned(&request, &pins).await,
    );
    Ok(GroupRead {
        state: Observation {
            result: details(scope, group, &tables, &connections),
            coverage: tables.coverage,
        },
        connections: Some(connections.coverage),
    })
}

fn details(
    scope: &Scope,
    group: &str,
    tables: &Observation<BTreeMap<String, Option<bool>>>,
    connections: &Observation<BTreeMap<String, ConsumerConnectionSummary>>,
) -> Result<ConsumerGroupState, EvidenceGap> {
    let mut details = QueryConsumerGroupDetailsResult {
        consumer_group: group.to_owned(),
        ..Default::default()
    };
    for (name, enabled) in tables.borrowed()? {
        let Some(enabled) = *enabled else { continue };
        let client = connections.borrowed().ok().and_then(|rows| rows.get(name));
        let connection_count = client.map_or(0, |row| row.connection_count);
        details.total_connection_count = details.total_connection_count.saturating_add(connection_count);
        details.brokers.push(ConsumerGroupDetailsBrokerRow {
            broker_name: name.clone(),
            config_state: ConsumerGroupConfigState::Present,
            config_version: None,
            consume_enable: Some(enabled),
            consume_from_min_enable: None,
            consume_broadcast_enable: None,
            consume_message_orderly: None,
            retry_queue_nums: None,
            retry_max_times: None,
            notify_consumer_ids_changed_enable: None,
            consume_timeout_minutes: None,
            connection_state: client.map(|row| row.state),
            connection_count,
            consume_type: client.and_then(|row| row.consume_type),
            message_model: client.and_then(|row| row.message_model),
            consume_from_where: client.and_then(|row| row.consume_from_where),
        });
    }
    Ok(ConsumerGroupState::from_observation(
        scope.cluster.clone(),
        timestamp(scope.now_millis).unwrap_or_default(),
        details,
        tables.coverage.is_complete() && connections.coverage.is_complete(),
    ))
}
