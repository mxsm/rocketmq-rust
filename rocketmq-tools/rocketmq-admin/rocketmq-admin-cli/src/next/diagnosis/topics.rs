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

//! Topic evidence never uses an endpoint returned by a route to initiate
//! a Broker request. All Broker reads use the selected master inventory.

use chrono::{DateTime, Utc};
use std::collections::BTreeSet;

use rocketmq_admin_core::core::diagnosis::{
    BrokerCoverage, EvidenceGap, EvidenceSource, GapReason, MissingTarget, TopicActivity, TopicConfigSummary,
    TopicRouteBroker, TopicRouteSummary, elapsed_millis,
};
use rocketmq_admin_core::core::topic::{GetTopicRouteRequest, TopicConfigTables, TopicRoute};
use rocketmq_admin_core::core::topic_observation::{
    MAX_TOPIC_STATS_ROWS, QueryTopicConfigResult, QueryTopicStatsRequest, TopicConfigObservationRow,
};

use super::coverage::{self, Observation};
use super::{Error, Reads, Scope, timestamp};

pub(super) async fn activity(
    reads: &mut dyn Reads,
    scope: &mut Scope,
    source: EvidenceSource,
    topic: String,
) -> Result<Observation<TopicActivity>, Error> {
    let (activity, coverage) = stats(reads, scope, topic).await?;
    let result = activity.ok_or_else(|| EvidenceGap {
        source,
        reason: coverage
            .unanswered()
            .values()
            .next()
            .copied()
            .unwrap_or(GapReason::Unreachable),
    });
    Ok(Observation { result, coverage })
}

/// Counts come from all pinned masters, including successful empty replies
/// from those that do not host this Topic.
pub(super) async fn stats(
    reads: &mut dyn Reads,
    scope: &mut Scope,
    topic: String,
) -> Result<(Option<TopicActivity>, BrokerCoverage), Error> {
    let request = QueryTopicStatsRequest::try_new(&scope.cluster, &topic, MAX_TOPIC_STATS_ROWS)
        .map_err(|_| Error::Usage("Invalid system topic or cluster."))?;
    scope.charge(scope.masters.len())?;
    let mut sources = coverage::Aggregate::default();
    let mut newest = None;
    let mut queue_count = 0_usize;
    let mut message_count = 0_u64;
    let mut truncated = false;
    for pins in coverage::batches(&scope.masters) {
        let response = reads.query_topic_stats_pinned(&request, &pins).await;
        let Some(stats) = sources.note(&pins, response) else {
            continue;
        };
        if stats.topic != topic {
            truncated = true;
            continue;
        }
        truncated |= stats.truncated || message_count.checked_add(stats.total_message_count).is_none();
        queue_count = queue_count.saturating_add(stats.queue_count);
        message_count = message_count.saturating_add(stats.total_message_count);
        let latest = stats
            .queues
            .iter()
            .map(|row| row.last_update_timestamp)
            .filter(|at| *at > 0 && DateTime::<Utc>::from_timestamp_millis(*at).is_some())
            .max();
        newest = newest.max(latest);
    }
    scope.truncated |= truncated;
    let coverage = sources.finish(truncated);
    let activity = (coverage.answered > 0).then(|| TopicActivity {
        cluster: scope.cluster.clone(),
        topic,
        exists: queue_count > 0 || message_count > 0,
        queue_count,
        message_count,
        last_message_at: newest.and_then(timestamp),
        last_message_age_ms: newest.map(|at| elapsed_millis(at, scope.now_millis)),
        generated_at: timestamp(scope.now_millis).unwrap_or_default(),
    });
    Ok((activity, coverage))
}

pub(super) fn config(
    scope: &Scope,
    topic: &str,
    tables: &Observation<TopicConfigTables>,
    route: Option<&TopicRouteSummary>,
) -> Result<TopicConfigSummary, EvidenceGap> {
    let brokers = tables
        .borrowed()?
        .iter()
        .filter_map(|(name, table)| {
            // Only the selected route can establish that this Broker hosts
            // the Topic. Old table entries may outlive their route.
            if route.is_some_and(|r| !r.brokers.iter().any(|b| &b.broker_name == name)) {
                return None;
            }
            let config = table.get(topic)?;
            Some(TopicConfigObservationRow {
                broker_name: name.clone(),
                // A complete table has no per-topic version. The rule projection
                // retains only permissions and differences between settings.
                version: 0,
                read_queue_nums: config.read_queue_nums,
                write_queue_nums: config.write_queue_nums,
                perm: config.perm,
                order: config.order,
                message_type: config.message_type.clone(),
            })
        })
        .collect();
    Ok(TopicConfigSummary::from_observation(
        scope.cluster.clone(),
        timestamp(scope.now_millis).unwrap_or_default(),
        QueryTopicConfigResult::from_brokers(topic.to_owned(), brokers),
    ))
}

pub(super) async fn route(
    reads: &mut dyn Reads,
    scope: &mut Scope,
    topic: &str,
) -> Result<Observation<TopicRouteSummary>, Error> {
    let request = GetTopicRouteRequest::try_new(topic).map_err(|_| Error::Usage("Invalid topic."))?;
    scope.charge(1)?;
    let result = match reads.get_topic_route(&request).await {
        Ok(Some(route)) => project_route(scope, topic, route),
        Ok(None) => Err(GapReason::ObjectMissing(Some(MissingTarget::Topic))),
        Err(error) => Err(coverage::reason(&error)),
    };
    Ok(result.unwrap_or_else(|reason| Observation {
        result: Err(EvidenceGap {
            source: EvidenceSource::TopicRoute,
            reason,
        }),
        coverage: BrokerCoverage::default(),
    }))
}

fn project_route(scope: &Scope, topic: &str, route: TopicRoute) -> Result<Observation<TopicRouteSummary>, GapReason> {
    let mut brokers = Vec::new();
    let mut expected = BTreeSet::new();
    for broker in route.brokers.into_iter().filter(|b| b.cluster == scope.cluster) {
        if !scope.masters.contains_key(&broker.broker_name) || !expected.insert(broker.broker_name.clone()) {
            return Err(GapReason::Unreachable);
        }
        brokers.push(TopicRouteBroker {
            cluster: broker.cluster,
            broker_name: broker.broker_name,
            zone_name: broker.zone_name,
            enable_acting_master: broker.enable_acting_master,
        });
    }
    if expected.is_empty() {
        return Err(GapReason::ObjectMissing(Some(MissingTarget::Topic)));
    }
    let mut queues = Vec::new();
    let mut answered = BTreeSet::new();
    let (mut read_queue_count, mut write_queue_count) = (0_u32, 0_u32);
    for queue in route
        .queues
        .into_iter()
        .filter(|q| scope.masters.contains_key(&q.broker_name))
    {
        if !expected.contains(&queue.broker_name) || !answered.insert(queue.broker_name.clone()) {
            return Err(GapReason::Unreachable);
        }
        read_queue_count = read_queue_count
            .checked_add(queue.read_queue_nums)
            .ok_or(GapReason::Unreachable)?;
        write_queue_count = write_queue_count
            .checked_add(queue.write_queue_nums)
            .ok_or(GapReason::Unreachable)?;
        queues.push(queue);
    }
    let coverage = BrokerCoverage::new(
        Some(expected.len()),
        answered.len(),
        expected
            .difference(&answered)
            .map(|name| (name.as_str(), GapReason::Unreachable)),
    );
    brokers.sort_by(|a, b| a.broker_name.cmp(&b.broker_name));
    queues.sort_by(|a, b| a.broker_name.cmp(&b.broker_name));
    Ok(Observation {
        result: Ok(TopicRouteSummary {
            cluster: scope.cluster.clone(),
            topic: topic.to_owned(),
            brokers,
            queues,
            read_queue_count,
            write_queue_count,
            generated_at: timestamp(scope.now_millis).unwrap_or_default(),
        }),
        coverage,
    })
}
