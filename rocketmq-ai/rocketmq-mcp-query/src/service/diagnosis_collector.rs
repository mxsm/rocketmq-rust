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

use rocketmq_admin_core::core::diagnosis::QueueLag as LagQueue;
use rocketmq_admin_core::core::diagnosis::{self, EvidenceGap, EvidenceSource, GapReason, MissingTarget};
pub(crate) use rocketmq_admin_core::core::diagnosis::{
    ConsumeDelay, ConsumerLagSummary, LagFigures, QueueLagBreakdown, TopicRouteSummary,
};
use serde_json::json;

use crate::model::contract::millis_from_observed_at;
use crate::model::diagnosis::EvidenceKind;
use crate::model::diagnosis::EvidenceSnapshot;
use crate::service::diagnosis_evidence::ConsumerGroupState;
use crate::service::diagnosis_evidence::TopicActivity;
use crate::service::diagnosis_evidence::TopicConfigSummary;
use crate::service::diagnosis_snapshot;
use crate::tools::broker_tools::DescribeBrokerOutput;
use crate::tools::consumer_tools::QueueLag;
use crate::tools::diagnosis_tools::DiagnoseConsumerLagArgs;
use crate::tools::executor::ToolFailure;

pub(crate) const CONSUMER_LAG_EVIDENCE_VERSION: &str = "rocketmq-mcp.evidence.consumer-lag.v3";

pub(crate) use rocketmq_admin_core::core::diagnosis::evidence_id;

/// Complete MCP source results for a lag report. Keep the original failures for
/// the snapshot, including the error codes and details that a rule never sees.
///
/// Every part summarizes its complete source result. A report has no way to continue a cursor,
/// and a conclusion must not depend on which rows a first page happens to hold.
///
/// `lag` and `route` say whether there is a backlog and where; the other parts explain it. A part
/// that could not be read is an error here and missing evidence in the report, never a reason to
/// fail the diagnosis.
pub(crate) struct LagSources {
    pub lag: Result<ConsumerLagSummary, ToolFailure>,
    pub route: Result<TopicRouteSummary, ToolFailure>,
    /// The Broker that holds the most lag, or `None` when no lag was observed to pick it by.
    pub broker: Option<Result<DescribeBrokerOutput, ToolFailure>>,
    pub group: Result<ConsumerGroupState, ToolFailure>,
    pub topic_config: Result<TopicConfigSummary, ToolFailure>,
    pub retry: Result<TopicActivity, ToolFailure>,
    pub dead_letter: Result<TopicActivity, ToolFailure>,
}

pub(crate) fn measure_delay(queues: &[QueueLag], now_millis: i64) -> ConsumeDelay {
    let samples = queues.iter().map(|queue| {
        let consumed_at = queue.last_observed_at.as_deref().and_then(millis_from_observed_at);
        (queue.lag, consumed_at)
    });
    ConsumeDelay::measure(samples, now_millis)
}

pub(crate) fn lag_breakdown(queues: Vec<QueueLag>) -> QueueLagBreakdown {
    let rows = queues
        .into_iter()
        .map(|queue| LagQueue {
            topic: queue.topic,
            broker_name: queue.broker_name,
            queue_id: queue.queue_id,
            broker_offset: queue.broker_offset,
            consumer_offset: queue.consumer_offset,
            lag: queue.lag,
            inflight: queue.inflight,
            last_observed_at: queue.last_observed_at,
        })
        .collect();
    QueueLagBreakdown::from_queues(rows)
}

fn observation<T>(source: EvidenceSource, result: &Result<T, ToolFailure>) -> Result<&T, EvidenceGap> {
    result.as_ref().map_err(|error| EvidenceGap {
        source,
        reason: gap_reason(error),
    })
}

/// Classify a failed source without carrying transport details into the shared rules.
pub(crate) fn gap_reason(error: &ToolFailure) -> GapReason {
    use crate::tools::executor::{NotFoundEntity, ToolRejection as Rejection};

    match error {
        ToolFailure::Operational(_) => GapReason::Unreachable,
        ToolFailure::Rejected(rejection) => match rejection {
            Rejection::TimedOut { .. } => GapReason::Timeout,
            Rejection::PermissionDenied
            | Rejection::UnauthorizedScope
            | Rejection::TenantMismatch
            | Rejection::ClusterNotAllowed => GapReason::PermissionDenied,
            Rejection::NotFound { entity } => GapReason::ObjectMissing(match entity {
                NotFoundEntity::Topic => Some(MissingTarget::Topic),
                NotFoundEntity::ConsumerGroup => Some(MissingTarget::ConsumerGroup),
                NotFoundEntity::Cluster
                | NotFoundEntity::Broker
                | NotFoundEntity::Message
                | NotFoundEntity::Proxy
                | NotFoundEntity::Controller
                | NotFoundEntity::Client => None,
            }),
            Rejection::RateLimited { .. } | Rejection::ConcurrencyLimited | Rejection::Cancelled => {
                GapReason::Unreachable
            }
            // The query server cannot serve this form or size of request.
            Rejection::InvalidArguments { .. }
            | Rejection::ChangePlanningDisabled
            | Rejection::OutputTooLarge { .. }
            | Rejection::CursorExpired
            | Rejection::CursorInvalid
            | Rejection::ResultTooLarge
            | Rejection::AliasInputBoundExceeded => GapReason::NotSupported,
        },
    }
}

impl LagSources {
    pub(crate) fn evidence(&self) -> diagnosis::ConsumerLagEvidence<'_> {
        diagnosis::ConsumerLagEvidence {
            lag: observation(EvidenceSource::ConsumerLag, &self.lag),
            route: observation(EvidenceSource::TopicRoute, &self.route),
            broker: self.broker.as_ref().map(|result| {
                observation(EvidenceSource::BrokerSummary, result).map(|broker| broker.broker_name.as_str())
            }),
            group: observation(EvidenceSource::ConsumerGroup, &self.group),
            topic_config: observation(EvidenceSource::TopicConfig, &self.topic_config),
            retry: observation(EvidenceSource::RetryTopicStats, &self.retry),
            dead_letter: observation(EvidenceSource::DeadLetterTopicStats, &self.dead_letter),
        }
    }

    pub(crate) fn snapshot(&self, args: &DiagnoseConsumerLagArgs) -> EvidenceSnapshot {
        let query_hash = diagnosis_snapshot::query_hash(&[&args.cluster, &args.topic, &args.consumer_group]);
        let items = vec![
            diagnosis_snapshot::item(
                evidence_id::CONSUMER_LAG,
                "rocketmq_get_consumer_lag",
                EvidenceKind::ConsumerLag,
                &query_hash,
                &self.lag,
            ),
            diagnosis_snapshot::item(
                evidence_id::TOPIC_ROUTE,
                "rocketmq_get_topic_route",
                EvidenceKind::TopicRoute,
                &query_hash,
                &self.route,
            ),
            match &self.broker {
                Some(result) => diagnosis_snapshot::item(
                    evidence_id::BROKER_SUMMARY,
                    "rocketmq_describe_broker",
                    EvidenceKind::BrokerSummary,
                    &query_hash,
                    result,
                ),
                None => diagnosis_snapshot::not_collected(
                    evidence_id::BROKER_SUMMARY,
                    "rocketmq_describe_broker",
                    EvidenceKind::BrokerSummary,
                    &query_hash,
                    "No Broker was selected because no lag was observed to select it by.",
                ),
            },
            diagnosis_snapshot::item(
                evidence_id::CONSUMER_GROUP,
                "rocketmq_get_consumer_group_details",
                EvidenceKind::ConsumerGroup,
                &query_hash,
                &self.group,
            ),
            diagnosis_snapshot::item(
                evidence_id::TOPIC_CONFIG,
                "rocketmq_get_topic_config",
                EvidenceKind::TopicConfig,
                &query_hash,
                &self.topic_config,
            ),
            diagnosis_snapshot::system_topic_item(evidence_id::RETRY_TOPIC_STATS, &query_hash, &self.retry),
            diagnosis_snapshot::system_topic_item(evidence_id::DEAD_LETTER_TOPIC_STATS, &query_hash, &self.dead_letter),
        ];
        diagnosis_snapshot::snapshot(
            CONSUMER_LAG_EVIDENCE_VERSION,
            query_hash,
            &args.cluster,
            json!({ "topic": args.topic, "consumer_group": args.consumer_group }),
            items,
        )
    }
}

#[cfg(test)]
pub(crate) mod fixtures {
    //! Evidence fixtures shared by the collector, rule and report tests.

    use super::*;
    use crate::service::diagnosis_evidence::{ConsumerGroupStateExt, TopicActivityExt, TopicConfigSummaryExt};
    use crate::tools::cluster_tools::BrokerSummary;
    use crate::tools::config_tools::GetTopicConfigOutput;
    use crate::tools::config_tools::TopicConfigObservationRow;
    use crate::tools::consumer_tools::ConsumerConnectionState;
    use crate::tools::consumer_tools::ConsumerConsumeType;
    use crate::tools::consumer_tools::ConsumerGroupConfigPresence;
    use crate::tools::consumer_tools::ConsumerGroupDetailsBrokerRow;
    use crate::tools::consumer_tools::ConsumerMessageModel;
    use crate::tools::consumer_tools::GetConsumerGroupDetailsOutput;
    use crate::tools::executor::ToolExecutionError;
    use rocketmq_admin_core::core::topic::TopicQueue;

    /// The instant every fixture is observed at.
    pub(crate) const NOW: &str = "2026-10-10T12:00:00.000Z";

    pub(crate) fn now_millis() -> i64 {
        millis_from_observed_at(NOW).unwrap()
    }

    /// The timestamp `seconds` before [`NOW`].
    pub(crate) fn seconds_ago(seconds: i64) -> Option<String> {
        crate::model::contract::observed_at_from_millis(now_millis() - seconds * 1_000)
    }

    pub(crate) fn args() -> DiagnoseConsumerLagArgs {
        DiagnoseConsumerLagArgs {
            cluster: "local-dev".to_string(),
            topic: "orders".to_string(),
            consumer_group: "order-service".to_string(),
        }
    }

    pub(crate) fn queue(broker_name: &str, queue_id: i32, lag: i64) -> QueueLag {
        QueueLag {
            topic: "orders".to_string(),
            broker_name: broker_name.to_string(),
            queue_id,
            broker_offset: lag,
            consumer_offset: 0,
            lag,
            inflight: 0,
            last_observed_at: None,
            client_ip: None,
        }
    }

    /// A queue whose last consumed message was stored `seconds` before [`NOW`].
    pub(crate) fn queue_behind(broker_name: &str, queue_id: i32, lag: i64, seconds: i64) -> QueueLag {
        QueueLag {
            last_observed_at: seconds_ago(seconds),
            ..queue(broker_name, queue_id, lag)
        }
    }

    pub(crate) fn lag_summary(queues: Vec<QueueLag>, consume_tps: f64) -> ConsumerLagSummary {
        ConsumerLagSummary {
            cluster: "local-dev".to_string(),
            topic: "orders".to_string(),
            consumer_group: "order-service".to_string(),
            total_lag: queues.iter().map(|queue| queue.lag).sum(),
            consume_tps,
            inflight_total: queues.iter().map(|queue| queue.inflight).sum(),
            delay: measure_delay(&queues, now_millis()),
            queues: lag_breakdown(queues),
            generated_at: NOW.to_string(),
        }
    }

    pub(crate) fn route(rows: &[(&str, u32)]) -> TopicRouteSummary {
        TopicRouteSummary {
            cluster: "local-dev".to_string(),
            topic: "orders".to_string(),
            brokers: Vec::new(),
            read_queue_count: 4 * rows.len() as u32,
            write_queue_count: 4 * rows.len() as u32,
            queues: rows
                .iter()
                .map(|(broker_name, perm)| TopicQueue {
                    broker_name: broker_name.to_string(),
                    read_queue_nums: 4,
                    write_queue_nums: 4,
                    perm: *perm,
                    topic_sys_flag: 0,
                })
                .collect(),
            generated_at: NOW.to_string(),
        }
    }

    /// A group with one Broker row per entry: the Broker name and whether a consumer is connected.
    pub(crate) fn group(rows: &[(&str, bool)]) -> ConsumerGroupState {
        group_with(rows, |_| {})
    }

    pub(crate) fn group_with(
        rows: &[(&str, bool)],
        adjust: impl Fn(&mut ConsumerGroupDetailsBrokerRow),
    ) -> ConsumerGroupState {
        let brokers = rows
            .iter()
            .map(|(broker_name, online)| {
                let mut row = ConsumerGroupDetailsBrokerRow {
                    broker_name: broker_name.to_string(),
                    config_state: ConsumerGroupConfigPresence::Present,
                    config_version: Some(1),
                    consume_enable: Some(true),
                    consume_from_min_enable: Some(true),
                    consume_broadcast_enable: Some(false),
                    consume_message_orderly: Some(false),
                    retry_queue_nums: Some(1),
                    retry_max_times: Some(16),
                    notify_consumer_ids_changed_enable: Some(true),
                    consume_timeout_minutes: Some(15),
                    connection_state: Some(if *online {
                        ConsumerConnectionState::Online
                    } else {
                        ConsumerConnectionState::Offline
                    }),
                    connection_count: u64::from(*online) * 2,
                    consume_type: online.then_some(ConsumerConsumeType::Push),
                    message_model: online.then_some(ConsumerMessageModel::Clustering),
                    consume_from_where: None,
                };
                adjust(&mut row);
                row
            })
            .collect::<Vec<_>>();
        ConsumerGroupState::from_details(
            GetConsumerGroupDetailsOutput {
                cluster: "local-dev".to_string(),
                consumer_group: "order-service".to_string(),
                total_connection_count: brokers.iter().map(|row| row.connection_count).sum(),
                brokers,
                generated_at: NOW.to_string(),
            },
            true,
        )
    }

    pub(crate) fn topic_config(rows: &[(&str, u32)]) -> TopicConfigSummary {
        TopicConfigSummary::from_config(GetTopicConfigOutput {
            cluster: "local-dev".to_string(),
            topic: "orders".to_string(),
            brokers: rows
                .iter()
                .map(|(broker_name, perm)| TopicConfigObservationRow {
                    broker_name: broker_name.to_string(),
                    version: 1,
                    read_queue_nums: 4,
                    write_queue_nums: 4,
                    perm: *perm,
                    order: false,
                    message_type: "NORMAL".to_string(),
                })
                .collect(),
            inconsistent_fields: Vec::new(),
            generated_at: NOW.to_string(),
        })
    }

    /// A system Topic that holds `message_count` messages, the newest stored `seconds` ago.
    pub(crate) fn system_topic(topic: &str, message_count: u64, seconds: i64) -> TopicActivity {
        TopicActivity {
            cluster: "local-dev".to_string(),
            topic: topic.to_string(),
            exists: true,
            queue_count: 1,
            message_count,
            last_message_at: seconds_ago(seconds),
            last_message_age_ms: Some(u64::try_from(seconds).unwrap() * 1_000),
            generated_at: NOW.to_string(),
        }
    }

    pub(crate) fn unavailable<T>() -> Result<T, ToolFailure> {
        Err(ToolFailure::Operational(ToolExecutionError::SourceUnavailable(None)))
    }

    /// The description of the Broker that holds the most lag, as the workflow selects it.
    fn top_lag_broker(lag: &ConsumerLagSummary) -> Option<Result<DescribeBrokerOutput, ToolFailure>> {
        let broker_name = lag.top_lag_broker()?.to_string();
        Some(Ok(DescribeBrokerOutput {
            cluster: "local-dev".to_string(),
            namesrv_addr: "127.0.0.1:9876".to_string(),
            brokers: vec![BrokerSummary {
                cluster: "local-dev".to_string(),
                broker_name: broker_name.clone(),
                broker_id: 0,
                broker_addr: "127.0.0.1:10911".to_string(),
                version: "V5_3_0".to_string(),
                in_tps: "10.0".to_string(),
                out_tps: "10.0".to_string(),
                timer_progress: "0".to_string(),
                page_cache_lock_time_millis: "0".to_string(),
                hour: "0".to_string(),
                space: "0".to_string(),
                broker_active: true,
            }],
            broker_name,
            generated_at: NOW.to_string(),
        }))
    }

    /// Complete evidence of a healthy group around `lag`: consumers online on every Broker that
    /// holds lag, reads allowed, and no retry or dead-letter Topic.
    pub(crate) fn evidence(lag: ConsumerLagSummary) -> LagSources {
        let brokers = lag
            .queues
            .brokers
            .iter()
            .map(|broker| broker.broker_name.clone())
            .collect::<Vec<_>>();
        let online = brokers.iter().map(|name| (name.as_str(), true)).collect::<Vec<_>>();
        let readable = brokers.iter().map(|name| (name.as_str(), 6)).collect::<Vec<_>>();
        LagSources {
            route: Ok(route(&readable)),
            broker: top_lag_broker(&lag),
            group: Ok(group(&online)),
            topic_config: Ok(topic_config(&readable)),
            retry: Ok(TopicActivity::absent("local-dev", "%RETRY%order-service".to_string())),
            dead_letter: Ok(TopicActivity::absent("local-dev", "%DLQ%order-service".to_string())),
            lag: Ok(lag),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::fixtures::queue;
    use super::fixtures::queue_behind;
    use super::*;
    use crate::model::diagnosis::EvidenceStatus;
    use crate::service::diagnosis_evidence::TopicActivityExt;
    use crate::tools::executor::ToolRejection;

    #[test]
    fn snapshot_is_replayable_and_marks_missing_evidence() {
        let args = fixtures::args();
        let evidence = LagSources {
            lag: fixtures::unavailable(),
            route: Err(ToolFailure::Rejected(ToolRejection::TimedOut { timeout_ms: 5_000 })),
            broker: None,
            group: fixtures::unavailable(),
            topic_config: fixtures::unavailable(),
            retry: Ok(TopicActivity::absent("local-dev", "%RETRY%order-service".to_string())),
            dead_letter: fixtures::unavailable(),
        };

        let first = evidence.snapshot(&args);
        let second = evidence.snapshot(&args);

        assert_eq!(first.query_hash, second.query_hash);
        assert_eq!(first.evidence_version, CONSUMER_LAG_EVIDENCE_VERSION);
        let status = |id: &str| first.items.iter().find(|item| item.id == id).unwrap().status;
        assert_eq!(status(evidence_id::CONSUMER_LAG), EvidenceStatus::Unavailable);
        assert_eq!(status(evidence_id::TOPIC_ROUTE), EvidenceStatus::Timeout);
        assert_eq!(status(evidence_id::BROKER_SUMMARY), EvidenceStatus::Missing);
        assert_eq!(
            status(evidence_id::DEAD_LETTER_TOPIC_STATS),
            EvidenceStatus::Unavailable
        );
        // A retry Topic that does not exist is a completed observation.
        assert_eq!(status(evidence_id::RETRY_TOPIC_STATS), EvidenceStatus::Present);
    }

    #[test]
    fn every_evidence_item_has_a_distinct_identifier() {
        let snapshot =
            fixtures::evidence(fixtures::lag_summary(vec![queue("broker-a", 0, 1)], 1.0)).snapshot(&fixtures::args());

        let mut ids = snapshot.items.iter().map(|item| item.id.as_str()).collect::<Vec<_>>();
        assert_eq!(ids.len(), 7);
        ids.sort_unstable();
        ids.dedup();
        assert_eq!(ids.len(), 7, "an identifier names exactly one piece of evidence");
    }

    #[test]
    fn breakdown_aggregates_every_queue_and_orders_ties_deterministically() {
        let breakdown = lag_breakdown(vec![
            queue("broker-b", 1, 40),
            queue("broker-a", 1, 30),
            queue("broker-c", 0, 70),
            queue("broker-b", 0, 40),
            queue("broker-a", 0, 40),
        ]);

        assert_eq!(breakdown.queue_count, 5);
        assert_eq!(breakdown.max_queue_lag, 70);
        let brokers = breakdown
            .brokers
            .iter()
            .map(|broker| {
                (
                    broker.broker_name.as_str(),
                    broker.queue_count,
                    broker.lag,
                    broker.max_queue_lag,
                )
            })
            .collect::<Vec<_>>();
        // broker-a and broker-c both hold 70; the name decides.
        assert_eq!(
            brokers,
            [
                ("broker-b", 2, 80, 40),
                ("broker-a", 2, 70, 40),
                ("broker-c", 1, 70, 70)
            ]
        );
        let worst = breakdown
            .worst_queues
            .iter()
            .map(|queue| (queue.broker_name.as_str(), queue.queue_id, queue.lag))
            .collect::<Vec<_>>();
        assert_eq!(
            worst,
            [
                ("broker-c", 0, 70),
                ("broker-a", 0, 40),
                ("broker-b", 0, 40),
                ("broker-b", 1, 40),
                ("broker-a", 1, 30),
            ]
        );
    }

    #[test]
    fn breakdown_lists_only_the_worst_queues_and_tolerates_an_empty_set() {
        let breakdown = lag_breakdown((0..25).map(|id| queue("broker-a", id, i64::from(id))).collect());
        assert_eq!(breakdown.queue_count, 25);
        assert_eq!(breakdown.worst_queues.len(), 10);
        assert_eq!(breakdown.worst_queues[0].lag, 24);
        assert_eq!(breakdown.worst_queues[9].lag, 15);
        assert_eq!(breakdown.brokers[0].lag, (0..25).sum::<i64>());

        let empty = lag_breakdown(Vec::new());
        assert_eq!(empty.queue_count, 0);
        assert_eq!(empty.max_queue_lag, 0);
        assert!(empty.brokers.is_empty());
        assert!(empty.worst_queues.is_empty());
    }

    #[test]
    fn consume_delay_is_the_delay_of_most_of_the_backlog() {
        let now = fixtures::now_millis();
        // 900 of 1,000 lagging messages are ten minutes behind; one quiet queue is a day behind.
        let delay = measure_delay(
            &[
                queue_behind("broker-a", 0, 500, 600),
                queue_behind("broker-a", 1, 400, 600),
                queue_behind("broker-b", 0, 100, 86_400),
                queue_behind("broker-b", 1, 0, 172_800),
            ],
            now,
        );

        assert_eq!(delay.consume_delay_ms, Some(600_000));
        // 900 messages in ten minutes plus 100 in a day.
        assert_eq!(delay.estimated_produce_tps, Some(1.501157));
    }

    #[test]
    fn consume_delay_needs_a_consumed_message_on_most_of_the_backlog() {
        let now = fixtures::now_millis();
        let never_consumed = QueueLag {
            last_observed_at: Some("1970-01-01T00:00:00.000Z".to_string()),
            ..queue("broker-a", 0, 600)
        };

        assert_eq!(
            measure_delay(&[never_consumed.clone(), queue_behind("broker-a", 1, 400, 60)], now),
            ConsumeDelay::default(),
            "the measured queues hold less than half of the backlog"
        );
        assert_eq!(
            measure_delay(&[never_consumed, queue_behind("broker-a", 1, 600, 60)], now).consume_delay_ms,
            Some(60_000)
        );
        assert_eq!(measure_delay(&[queue("broker-a", 0, 0)], now), ConsumeDelay::default());
        assert_eq!(measure_delay(&[], now), ConsumeDelay::default());
    }

    #[test]
    fn consume_delay_tolerates_a_broker_clock_ahead_of_this_server() {
        let delay = measure_delay(&[queue_behind("broker-a", 0, 10, -30)], fixtures::now_millis());

        assert_eq!(delay.consume_delay_ms, Some(0));
        assert_eq!(delay.estimated_produce_tps, Some(10_000.0));
    }

    #[test]
    fn a_gap_identifies_the_original_mcp_error_in_the_snapshot() {
        use crate::tools::executor::{NotFoundEntity, ToolExecutionError, ToolRejection};
        let source = EvidenceSource::ConsumerLag;
        for (error, reason, status) in [
            (
                ToolFailure::Rejected(ToolRejection::TimedOut { timeout_ms: 5_000 }),
                GapReason::Timeout,
                EvidenceStatus::Timeout,
            ),
            (
                ToolFailure::Operational(ToolExecutionError::SourceUnavailable(None)),
                GapReason::Unreachable,
                EvidenceStatus::Unavailable,
            ),
            (
                ToolFailure::Rejected(ToolRejection::PermissionDenied),
                GapReason::PermissionDenied,
                EvidenceStatus::Unauthorized,
            ),
            (
                ToolFailure::Rejected(ToolRejection::UnauthorizedScope),
                GapReason::PermissionDenied,
                EvidenceStatus::Unavailable,
            ),
            (
                ToolFailure::Rejected(ToolRejection::NotFound {
                    entity: NotFoundEntity::ConsumerGroup,
                }),
                GapReason::ObjectMissing(Some(MissingTarget::ConsumerGroup)),
                EvidenceStatus::Missing,
            ),
            (
                ToolFailure::Rejected(ToolRejection::NotFound {
                    entity: NotFoundEntity::Broker,
                }),
                GapReason::ObjectMissing(None),
                EvidenceStatus::Missing,
            ),
            (
                ToolFailure::Rejected(ToolRejection::ResultTooLarge),
                GapReason::NotSupported,
                EvidenceStatus::Unavailable,
            ),
            (
                ToolFailure::Rejected(ToolRejection::InvalidArguments { _source: None }),
                GapReason::NotSupported,
                EvidenceStatus::Invalid,
            ),
        ] {
            let mut sources = fixtures::evidence(fixtures::lag_summary(vec![], 0.0));
            let code = error.code();
            let summary = error.to_string();
            sources.lag = Err(error);
            let gap = sources.evidence().lag.unwrap_err();
            assert_eq!(gap, EvidenceGap { source, reason });
            let snapshot = sources.snapshot(&fixtures::args());
            let item = snapshot.items.iter().find(|item| item.id == gap.source.id()).unwrap();
            assert_eq!(item.status, status);
            assert_eq!(item.error_code.as_deref(), Some(code));
            assert_eq!(item.summary, summary);
        }
    }
}
