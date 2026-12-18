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

//! One Topic's lag on each selected master, without retry-route discovery.

use std::collections::BTreeMap;

use rocketmq_client_rust::DefaultMQAdminExt;
use rocketmq_model::common::topic::TopicValidator;
use rocketmq_protocol::protocol::admin::consume_stats::ConsumeStats;
use rocketmq_protocol::protocol::subscription::subscription_group_config::validate_subscription_group_name;

use super::{map_consumer_lag_result, pinned, source_failure_from_error};
use crate::core::consumer::{QueryConsumerLagRequest, QueryConsumerLagResult};
use crate::core::consumer_observation::MAX_CONSUMER_PROGRESS_ROWS;
use crate::core::query::{AdminQueryFailureCode, AdminQueryResult, AdminQuerySource, AdminSourceFailure};
use crate::core::{AdminError, AdminResult};
use crate::IntoCanonicalError;

pub(super) async fn sample(
    client: &DefaultMQAdminExt,
    request: &QueryConsumerLagRequest,
    masters: &BTreeMap<String, String>,
) -> AdminResult<AdminQueryResult<BTreeMap<String, QueryConsumerLagResult>>> {
    validate(request)?;
    pinned::collect(client, masters, |client, name, endpoint| async move {
        // The strict decoder rejects repeated queue keys and discards a
        // whole oversized reply. Its row budget is local to this master.
        let mut remaining = MAX_CONSUMER_PROGRESS_ROWS;
        let source = AdminQuerySource::ConsumerStatistics;
        client
            .queue_stats_at(&endpoint, &request.consumer_group, &request.topic, &mut remaining)
            .await
            .map_err(|error| source_failure_from_error(source, &name, &error.into_canonical_error()))?
            .and_then(|stats| observation(&name, &request.topic, stats))
            .ok_or_else(|| AdminSourceFailure::new(source, AdminQueryFailureCode::InvalidResponse, false, &name))
    })
    .await
}

fn validate(request: &QueryConsumerLagRequest) -> AdminResult<()> {
    if request.include_client_ip {
        return Err(AdminError::invalid_argument(
            "include_client_ip",
            "pinned lag excludes client addresses",
        ));
    }
    if !TopicValidator::validate_topic(&request.topic).valid() {
        return Err(AdminError::invalid_argument("topic", "invalid Topic name"));
    }
    validate_subscription_group_name(&request.consumer_group)
        .map_err(|error| AdminError::invalid_argument_source("consumer_group", error))
}

fn observation(broker: &str, topic: &str, stats: ConsumeStats) -> Option<QueryConsumerLagResult> {
    // Preflight the shared mapper. Nonnegative differences with checked
    // totals are safe in every order, including its deterministic queue sort.
    let mut total = 0_i64;
    let mut inflight = 0_i64;
    for (queue, offset) in &stats.offset_table {
        let committed = offset.get_consumer_offset();
        let lag = offset.get_broker_offset().checked_sub(committed)?;
        let pending = offset.get_pull_offset().checked_sub(committed)?;
        if queue.broker_name().as_str() != broker
            || queue.topic_str() != topic
            || queue.queue_id() < 0
            || committed < 0
            || lag < 0
            || pending < 0
            || offset.get_last_timestamp() < 0
        {
            return None;
        }
        total = total.checked_add(lag)?;
        inflight = inflight.checked_add(pending)?;
    }
    let mut result = map_consumer_lag_result(stats);
    if !result.consume_tps.is_finite() || result.consume_tps < 0.0 {
        result.consume_tps = -1.0;
    }
    Some(result)
}

#[cfg(test)]
mod tests {
    use rocketmq_model::message::MessageQueue;
    use rocketmq_protocol::protocol::admin::offset_wrapper::OffsetWrapper;

    use super::*;

    fn queue(id: i32) -> MessageQueue {
        MessageQueue::from_parts("Orders", "east", id)
    }

    fn offsets(maximum: i64, commit: i64, pull: i64) -> OffsetWrapper {
        let mut row = OffsetWrapper::new();
        row.set_broker_offset(maximum);
        row.set_consumer_offset(commit);
        row.set_pull_offset(pull);
        row.set_last_timestamp(123);
        row
    }

    #[test]
    fn rejects_unsafe_selectors_and_client_lookups_before_the_read() {
        for (topic, group, client_ip) in [
            ("bad topic", "reader", false),
            ("Orders", "bad group", false),
            ("Orders", "reader", true),
        ] {
            let request = QueryConsumerLagRequest::try_new(topic, group, client_ip).unwrap();
            assert!(validate(&request).is_err());
        }
        assert!(validate(&QueryConsumerLagRequest::try_new("Orders", "reader", false).unwrap()).is_ok());
    }

    #[test]
    fn a_complete_reply_preserves_the_shared_lag_mapping_and_an_empty_reply_is_observed() {
        let reply = || {
            let mut stats = ConsumeStats::new();
            stats.set_consume_tps(2.5);
            stats.offset_table.insert(queue(3), offsets(16, 7, 10));
            stats.offset_table.insert(queue(1), offsets(12, 4, 5));
            stats
        };
        let observed = observation("east", "Orders", reply()).unwrap();
        assert_eq!(observed, map_consumer_lag_result(reply()));
        assert_eq!((observed.total_lag, observed.inflight_total), (17, 4));
        assert_eq!(observed.rows[0].queue_id, 1);
        assert_eq!(observed.rows[0].last_timestamp, 123);
        assert!(observed.rows.iter().all(|row| row.client_ip.is_none()));
        assert!(observation("east", "Orders", ConsumeStats::new())
            .unwrap()
            .rows
            .is_empty());
    }

    #[test]
    fn invalid_rates_preserve_offsets_without_reporting_zero_throughput() {
        for rate in [f64::NAN, f64::INFINITY, -2.0] {
            let mut stats = ConsumeStats::new();
            stats.offset_table.insert(queue(0), offsets(20, 10, 12));
            stats.set_consume_tps(rate);
            let sample = observation("east", "Orders", stats).unwrap();
            assert_eq!(sample.consume_tps, -1.0);
            assert_eq!(sample.total_lag, 10);
        }
    }

    #[test]
    fn a_mismatched_queue_invalidates_the_whole_master() {
        for wrong in [
            MessageQueue::from_parts("Other", "east", 0),
            MessageQueue::from_parts("Orders", "west", 0),
            queue(-1),
        ] {
            let mut stats = ConsumeStats::new();
            stats.offset_table.insert(queue(0), offsets(10, 5, 5));
            stats.offset_table.insert(wrong, offsets(1, 0, 1));
            assert!(observation("east", "Orders", stats).is_none());
        }
    }

    #[test]
    fn invalid_differences_and_overflow_in_either_sum_reject_the_sample() {
        for bad in [
            offsets(i64::MIN, 1, 1),
            offsets(1, -1, 0),
            offsets(1, 2, 2),
            offsets(2, 1, 0),
            offsets(i64::MAX, 0, 0),
            offsets(1, 0, i64::MAX),
        ] {
            let mut stats = ConsumeStats::new();
            stats.offset_table.insert(queue(0), offsets(1, 0, 1));
            stats.offset_table.insert(queue(1), bad);
            assert!(observation("east", "Orders", stats).is_none());
        }
    }
}
