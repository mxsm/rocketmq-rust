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

//! Read-only consumer group and message delivery diagnoses share pinned
//! group, route, lag and activity reads.

mod coverage;
pub(super) mod delivery;
pub(super) use coverage::reason as gap_reason;
mod group;
mod lag;
#[cfg(test)]
pub(in crate::next) mod loopback;
mod relations;
#[cfg(test)]
mod tests;
mod topics;

use std::collections::{BTreeMap, BTreeSet};

use chrono::{DateTime, SecondsFormat, Utc};
use rocketmq_admin_core::core::broker::validate_pinned_masters;
use rocketmq_admin_core::core::consumer_observation::{MAX_CONSUMER_PROGRESS_ROWS, QueryConsumerProgressRequest};
use rocketmq_admin_core::core::diagnosis::{
    BrokerCoverage, ConsumerGroupState, ConsumerLagEvidence, EvidenceCoverage, EvidenceGap, EvidenceSource, GapReason,
    RuleAssessment, Thresholds, TopicActivity, assess_rules,
};
use rocketmq_admin_core::core::topic::TopicConfigTables;
use rocketmq_model::topic::{DLQ_GROUP_TOPIC_PREFIX, RETRY_GROUP_TOPIC_PREFIX};

use super::address::{Address, Object};
use super::reads::{Error, Reads, Scope};
use coverage::Observation;

const MAX_DIAGNOSED_TOPICS: usize = 3;

#[derive(Debug)]
pub(super) struct Diagnosis {
    pub(super) topics: Vec<TopicDiagnosis>,
    pub(super) skipped: Vec<String>,
    /// Present only when progress was used to select Topics. Incomplete
    /// coverage means that only the observed Topics could be ranked.
    pub(super) selection: Option<BrokerCoverage>,
    /// Brokers where automatic disabling is possible. A setting alone
    /// cannot establish who actually changed the configuration.
    pub(super) auto_disabled: BTreeSet<String>,
    pub(super) protection_unknown: BTreeSet<String>,
}

#[derive(Debug)]
pub(super) struct LagTotals {
    pub(super) total: i64,
    pub(super) top_broker: i64,
}

#[derive(Debug)]
pub(super) struct TopicDiagnosis {
    /// No Topic could be selected. Group-only findings are still useful.
    pub(super) topic: Option<String>,
    /// Keep exact counts for a more precise CLI share than the whole percentage in the MCP text.
    pub(super) lag: Option<LagTotals>,
    pub(super) rules: Vec<RuleAssessment>,
    pub(super) explains: Vec<(&'static str, &'static str)>,
    pub(super) coverage: EvidenceCoverage,
    pub(super) gaps: Vec<EvidenceGap>,
}

struct Shared {
    state: Result<ConsumerGroupState, EvidenceGap>,
    configs: Observation<TopicConfigTables>,
    retry: Observation<TopicActivity>,
    dead_letter: Observation<TopicActivity>,
    coverage: EvidenceCoverage,
}

fn timestamp(millis: i64) -> Option<String> {
    DateTime::<Utc>::from_timestamp_millis(millis).map(|time| time.to_rfc3339_opts(SecondsFormat::Millis, true))
}

pub(super) fn valid_topic(topic: &str) -> bool {
    format!("topic/{topic}")
        .parse::<Address>()
        .is_ok_and(|addr| !addr.has_facet() && matches!(addr.object(), Object::Topic(name) if name == topic))
}

fn rank<'a>(rows: impl IntoIterator<Item = (&'a str, u64)>) -> Option<(Vec<String>, Vec<String>)> {
    let mut totals = BTreeMap::new();
    for (topic, lag) in rows {
        if topic.starts_with(RETRY_GROUP_TOPIC_PREFIX) || topic.starts_with(DLQ_GROUP_TOPIC_PREFIX) {
            continue;
        }
        if !valid_topic(topic) {
            return None;
        }
        let total = totals.entry(topic).or_insert(0_u64);
        *total = total.checked_add(lag)?;
    }
    let mut ordered = totals.into_iter().collect::<Vec<_>>();
    // Stable ties retain the lexical order of the map.
    ordered.sort_by_key(|(_, lag)| std::cmp::Reverse(*lag));
    let mut topics = ordered
        .into_iter()
        .map(|(topic, _)| topic.to_owned())
        .collect::<Vec<_>>();
    let skipped = topics.split_off(topics.len().min(MAX_DIAGNOSED_TOPICS));
    Some((topics, skipped))
}

struct Selection {
    topics: Vec<String>,
    skipped: Vec<String>,
    coverage: Option<BrokerCoverage>,
}

async fn select(
    reads: &mut dyn Reads,
    scope: &mut Scope,
    group: &str,
    topic: Option<&str>,
) -> Result<Selection, Error> {
    if let Some(topic) = topic {
        return Ok(Selection {
            topics: vec![topic.to_owned()],
            skipped: Vec::new(),
            coverage: None,
        });
    }
    let request = QueryConsumerProgressRequest::try_new(&scope.cluster, group, MAX_CONSUMER_PROGRESS_ROWS)
        .map_err(|_| Error::Usage("Invalid consumer group or cluster."))?;
    scope.charge(scope.masters.len())?;
    let mut sources = coverage::Aggregate::default();
    let mut rows = Vec::new();
    let mut truncated = false;
    for pins in coverage::batches(&scope.masters) {
        let response = reads.query_pinned_consumer_progress(&request, &pins).await;
        if let Some(data) = sources.note(&pins, response) {
            let remaining = MAX_CONSUMER_PROGRESS_ROWS - rows.len();
            truncated |= data.truncated || data.queues.len() > remaining;
            rows.extend(data.queues.into_iter().take(remaining));
        }
    }
    scope.truncated |= truncated;
    let ranked = rank(rows.iter().map(|q| (q.topic.as_str(), q.lag)));
    let coverage = sources.finish(truncated || ranked.is_none());
    let (topics, skipped) = ranked.unwrap_or_default();
    Ok(Selection {
        topics,
        skipped,
        coverage: Some(coverage),
    })
}

fn validate(scope: &Scope, group: &str, topic: Option<&str>) -> Result<(), Error> {
    if !format!("group/{group}")
        .parse::<Address>()
        .is_ok_and(|a| !a.has_facet() && matches!(a.object(), Object::Group(name) if name == group))
        || topic.is_some_and(|name| !valid_topic(name))
    {
        return Err(Error::Usage("Invalid group or topic selector."));
    }
    // Validate the whole inventory before splitting any batch. A duplicate
    // endpoint cannot be hidden in a different chunk.
    validate_pinned_masters(&scope.masters)
        .map_err(|_| Error::Unavailable("Invalid or incomplete master inventory."))?;
    // Group and Topic tables, retry, DLQ and either group progress or
    // the selected Topic's lag. Connections cost at least one additional
    // read, but a confirmed absence removes a master from that set.
    scope.ensure(5 * scope.masters.len() + 1 + usize::from(topic.is_some()))
}

/// Remote failures are evidence gaps. Only a local usage error, a proven
/// missing target or a call budget violation stops the collection.
pub(super) async fn collect(
    reads: &mut dyn Reads,
    scope: &mut Scope,
    group: &str,
    topic: Option<&str>,
) -> Result<Diagnosis, Error> {
    validate(scope, group, topic)?;
    let observed = group::observe(reads, scope, group).await?;
    // A missing group ends a group diagnosis. Delivery still needs any
    // independent findings about the message and its Topic.
    let connections = observed
        .connections
        .ok_or(Error::Missing("Consumer group not found."))?;
    let state = observed.state.result;
    let mut coverage = EvidenceCoverage::from([
        (EvidenceSource::ConsumerGroup, observed.state.coverage),
        (EvidenceSource::ConsumerConnections, connections),
    ]);
    let selection = select(reads, scope, group, topic).await?;
    scope.charge(scope.masters.len())?;
    let configs = coverage::batch(
        &scope.masters,
        EvidenceSource::TopicConfig,
        reads.get_all_topic_config(&scope.masters).await,
    );
    let retry = topics::activity(
        reads,
        scope,
        EvidenceSource::RetryTopicStats,
        format!("{RETRY_GROUP_TOPIC_PREFIX}{group}"),
    )
    .await?;
    let dead_letter = topics::activity(
        reads,
        scope,
        EvidenceSource::DeadLetterTopicStats,
        format!("{DLQ_GROUP_TOPIC_PREFIX}{group}"),
    )
    .await?;
    coverage.insert(EvidenceSource::TopicConfig, configs.coverage.clone());
    coverage.insert(EvidenceSource::RetryTopicStats, retry.coverage.clone());
    coverage.insert(EvidenceSource::DeadLetterTopicStats, dead_letter.coverage.clone());
    let shared = Shared {
        state,
        configs,
        retry,
        dead_letter,
        coverage,
    };

    let mut topics = Vec::new();
    for name in selection.topics {
        topics.push(diagnose(reads, scope, group, &name, &shared).await?);
    }
    if topics.is_empty() {
        topics.push(shared.without_topic(selection.coverage.clone().unwrap_or_default()));
    }

    let mut diagnosis = Diagnosis {
        topics,
        skipped: selection.skipped,
        selection: selection.coverage,
        auto_disabled: BTreeSet::new(),
        protection_unknown: BTreeSet::new(),
    };
    if let Ok(state) = &shared.state
        && !state.disabled_brokers().is_empty()
    {
        diagnosis.protection(reads, scope, state.disabled_brokers()).await?;
    }
    Ok(diagnosis)
}

impl Diagnosis {
    async fn protection(
        &mut self,
        reads: &mut dyn Reads,
        scope: &mut Scope,
        disabled: &BTreeSet<String>,
    ) -> Result<(), Error> {
        let pins = scope
            .masters
            .iter()
            .filter(|(name, _)| disabled.contains(*name))
            .map(|(name, addr)| (name.clone(), addr.clone()))
            .collect::<BTreeMap<_, _>>();
        scope.charge(pins.len())?;
        let result = coverage::batch(
            &pins,
            EvidenceSource::BrokerSummary,
            reads.query_slow_consumer_protection_pinned(&pins).await,
        );
        for name in pins.keys() {
            match result.borrowed().ok().and_then(|map| map.get(name)).copied().flatten() {
                Some(true) => {
                    self.auto_disabled.insert(name.clone());
                }
                Some(false) => {}
                None => {
                    self.protection_unknown.insert(name.clone());
                }
            }
        }
        for topic in &mut self.topics {
            topic
                .coverage
                .insert(EvidenceSource::BrokerSummary, result.coverage.clone());
            if let Err(gap) = result.result {
                topic.gaps.push(gap);
            }
        }
        Ok(())
    }
}

impl Shared {
    fn without_topic(&self, progress: BrokerCoverage) -> TopicDiagnosis {
        let mut coverage = self.coverage.clone();
        let reason = if progress.is_complete() {
            GapReason::ObjectMissing(None)
        } else {
            GapReason::Unreachable
        };
        coverage.insert(EvidenceSource::ConsumerLag, progress);
        let gap = |source| EvidenceGap { source, reason };
        let evidence = ConsumerLagEvidence {
            group: self.state.as_ref().map_err(|gap| *gap),
            broker: None,
            lag: Err(gap(EvidenceSource::ConsumerLag)),
            route: Err(gap(EvidenceSource::TopicRoute)),
            topic_config: Err(gap(EvidenceSource::TopicConfig)),
            retry: self.retry.borrowed(),
            dead_letter: self.dead_letter.borrowed(),
        };
        decide(None, evidence, coverage, &BTreeSet::new())
    }
}

async fn diagnose(
    reads: &mut dyn Reads,
    scope: &mut Scope,
    group: &str,
    topic: &str,
    shared: &Shared,
) -> Result<TopicDiagnosis, Error> {
    let parts = lag::read(reads, scope, group, topic).await?;
    let sample = parts.result.and_then(|parts| {
        lag::summarize(scope, group, topic, parts).ok_or(EvidenceGap {
            source: EvidenceSource::ConsumerLag,
            reason: GapReason::Unreachable,
        })
    });
    let route = topics::route(reads, scope, topic).await?;
    let config = topics::config(scope, topic, &shared.configs, route.borrowed().ok());
    let mut coverage = shared.coverage.clone();
    coverage.insert(EvidenceSource::ConsumerLag, parts.coverage);
    coverage.insert(EvidenceSource::TopicRoute, route.coverage.clone());
    let evidence = ConsumerLagEvidence {
        lag: sample.as_ref().map(|(summary, _)| summary).map_err(|gap| *gap),
        route: route.borrowed(),
        group: shared.state.as_ref().map_err(|gap| *gap),
        broker: None,
        topic_config: config.as_ref().map_err(|gap| *gap),
        retry: shared.retry.borrowed(),
        dead_letter: shared.dead_letter.borrowed(),
    };
    let empty = BTreeSet::new();
    let delayed = sample.as_ref().map_or(&empty, |(_, delayed)| delayed);
    Ok(decide(Some(topic.to_owned()), evidence, coverage, delayed))
}

fn decide(
    topic: Option<String>,
    evidence: ConsumerLagEvidence<'_>,
    coverage: EvidenceCoverage,
    delayed: &BTreeSet<String>,
) -> TopicDiagnosis {
    let rules = assess_rules(&evidence, &coverage, &Thresholds::DEFAULT);
    let explains = relations::explain(&rules, evidence.lag.ok(), delayed);
    let gaps = [
        evidence.group.err(),
        evidence.lag.err(),
        evidence.route.err(),
        evidence.topic_config.err(),
        evidence.retry.err(),
        evidence.dead_letter.err(),
    ]
    .into_iter()
    .flatten()
    .collect();
    TopicDiagnosis {
        topic,
        lag: evidence.lag.ok().and_then(|sample| {
            Some(LagTotals {
                total: sample.total_lag,
                top_broker: sample.queues.brokers.first()?.lag,
            })
        }),
        rules,
        explains,
        coverage,
        gaps,
    }
}
