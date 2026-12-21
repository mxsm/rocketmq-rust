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

//! Reads on an already validated cluster inventory. A failed source carries a
//! logical name only. No retry, discovery, or detached work is performed here.

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;

use cheetah_string::CheetahString;
use futures::{stream, StreamExt};
use rocketmq_client_rust::{
    ClientError, DefaultMQAdminExt, MQAdminInfrastructureObservationReadExt, MQAdminReadExt, MQAdminTopicStatsReadExt,
    MQAdminTopicSubscriberReadExt, MQClientException,
};
use rocketmq_model::common::topic::TopicValidator;
use rocketmq_protocol::code::response_code::ResponseCode;
use rocketmq_protocol::protocol::body::ha_runtime_info::HARuntimeInfo;
use rocketmq_protocol::protocol::body::kv_table::KVTable;
use rocketmq_protocol::protocol::subscription::subscription_group_config::validate_subscription_group_name;

use super::source_failure_from_error;
use crate::core::broker::{valid_broker_version, validate_pinned_masters, BrokerRuntimeRow, StoreUsageRatio};
use crate::core::infrastructure_observation::MAX_HA_CONNECTIONS_PER_BROKER;
use crate::core::query::{AdminQueryFailureCode, AdminQueryResult, AdminQuerySource, AdminSourceFailure};
use crate::core::topic_observation::{
    QueryTopicStatsRequest, QueryTopicStatsResult, QueryTopicSubscribersRequest, QueryTopicSubscribersResult,
    MAX_TOPIC_SUBSCRIBER_GROUPS, TOPIC_STATS_TOTAL_SATURATED_WARNING, TOPIC_STATS_TRUNCATED_WARNING,
    TOPIC_SUBSCRIBERS_TRUNCATED_WARNING,
};
use crate::core::{AdminError, AdminResult};
use crate::IntoCanonicalError;

/// One bounded batch. Sorting by logical name makes partial results stable
/// regardless of response order. Dropping the stream cancels all pending reads.
pub(crate) async fn collect<'a, T, F, Fut>(
    client: &'a DefaultMQAdminExt,
    masters: &BTreeMap<String, String>,
    fetch: F,
) -> AdminResult<AdminQueryResult<BTreeMap<String, T>>>
where
    F: Fn(&'a DefaultMQAdminExt, String, CheetahString) -> Fut,
    Fut: Future<Output = Result<T, AdminSourceFailure>>,
{
    validate_pinned_masters(masters)?;
    if client.client_config().is_vip_channel_enabled() {
        return Err(AdminError::invalid_argument(
            "vip_channel_enabled",
            "pinned reads require exact Broker targets",
        ));
    }
    let requests = masters
        .iter()
        .map(|(name, endpoint)| {
            let future = fetch(client, name.clone(), endpoint.as_str().into());
            let name = name.clone();
            async move { (name, future.await) }
        })
        .collect::<Vec<_>>();
    let mut pending = stream::iter(requests).buffer_unordered(8);
    let mut rows = BTreeMap::new();
    let mut failures = Vec::new();
    while let Some((name, result)) = pending.next().await {
        match result {
            Ok(row) => {
                rows.insert(name, row);
            }
            Err(failure) => failures.push(failure),
        }
    }
    let successful_sources = rows.len();
    AdminQueryResult::from_sources(rows, successful_sources, failures)
}

fn invalid(source: AdminQuerySource, name: &str) -> AdminSourceFailure {
    AdminSourceFailure::new(source, AdminQueryFailureCode::InvalidResponse, false, name)
}

fn checked_topic(topic: &str) -> AdminResult<&str> {
    if !TopicValidator::validate_topic(topic).valid() {
        return Err(AdminError::invalid_argument("topic", "invalid Topic name"));
    }
    Ok(topic)
}

pub(super) async fn group_enablement(
    client: &DefaultMQAdminExt,
    request: &crate::core::consumer_observation::QueryConsumerGroupDetailsRequest,
    masters: &BTreeMap<String, String>,
) -> AdminResult<AdminQueryResult<BTreeMap<String, Option<bool>>>> {
    validate_subscription_group_name(&request.consumer_group)
        .map_err(|error| AdminError::invalid_argument_source("consumer_group", error))?;
    collect(client, masters, |client, name, endpoint| async move {
        client
            .group_enablement_at(&endpoint, &request.consumer_group)
            .await
            .map_err(|err| {
                source_failure_from_error(
                    AdminQuerySource::ConsumerGroupConfig,
                    &name,
                    &err.into_canonical_error(),
                )
            })
    })
    .await
}

pub(super) async fn slow_consumer_protection(
    client: &DefaultMQAdminExt,
    masters: &BTreeMap<String, String>,
) -> AdminResult<AdminQueryResult<BTreeMap<String, Option<bool>>>> {
    collect(client, masters, |client, name, endpoint| async move {
        client.slow_consumer_protection_at(&endpoint).await.map_err(|err| {
            source_failure_from_error(AdminQuerySource::BrokerConfig, &name, &err.into_canonical_error())
        })
    })
    .await
}

pub(super) async fn runtime(
    client: &DefaultMQAdminExt,
    masters: &BTreeMap<String, String>,
) -> AdminResult<AdminQueryResult<Vec<BrokerRuntimeRow>>> {
    let results = collect(client, masters, |client, name, endpoint| async move {
        let stats = client.fetch_broker_runtime_stats(endpoint).await.map_err(|err| {
            source_failure_from_error(AdminQuerySource::BrokerRuntime, &name, &err.into_canonical_error())
        })?;
        Ok(project_runtime(name, &stats))
    })
    .await?;
    Ok(results.map(|rows| rows.into_values().collect()))
}

pub(super) fn project_version(value: &CheetahString) -> Option<String> {
    valid_broker_version(value).then(|| value.to_string())
}

fn project_runtime(broker_name: String, stats: &KVTable) -> BrokerRuntimeRow {
    let disk = stats
        .table
        .get("commitLogDiskRatio")
        .and_then(|value| value.parse().ok())
        .and_then(|value| StoreUsageRatio::try_new(value).ok());
    let version = stats
        .table
        .get("brokerVersionDesc")
        .or_else(|| stats.table.get("brokerVersion"))
        .and_then(project_version);
    let role = stats
        .table
        .get("brokerRole")
        .filter(|value| matches!(value.as_str(), "ASYNC_MASTER" | "SYNC_MASTER" | "SLAVE"))
        .map(ToString::to_string);
    BrokerRuntimeRow {
        broker_name,
        disk,
        version,
        role,
    }
}

pub(super) async fn ha(
    client: &DefaultMQAdminExt,
    masters: &BTreeMap<String, String>,
) -> AdminResult<AdminQueryResult<BTreeMap<String, bool>>> {
    const SOURCE: AdminQuerySource = AdminQuerySource::BrokerHaRuntime;
    collect(client, masters, |client, name, endpoint| async move {
        let info = client
            .broker_ha_runtime_at(endpoint)
            .await
            .map_err(|err| crate::infrastructure_observation::observation_failure(SOURCE, &name, err))?;
        sync_status(&info).ok_or_else(|| invalid(SOURCE, &name))
    })
    .await
}

// A master is in sync if it reports a synchronized replica and no reported
// connection is behind. An absent or inconsistent report cannot prove this.
fn sync_status(info: &HARuntimeInfo) -> Option<bool> {
    let count = usize::try_from(info.in_sync_slave_nums).ok()?;
    let peers = &info.ha_connection_info;
    if !info.master
        || count > MAX_HA_CONNECTIONS_PER_BROKER
        || peers.len() > MAX_HA_CONNECTIONS_PER_BROKER
        || peers.iter().filter(|peer| peer.in_sync).count() > count
    {
        return None;
    }
    Some(count > 0 && peers.iter().all(|peer| peer.in_sync))
}

pub(super) async fn subscribers(
    client: &DefaultMQAdminExt,
    request: &QueryTopicSubscribersRequest,
    masters: &BTreeMap<String, String>,
) -> AdminResult<AdminQueryResult<QueryTopicSubscribersResult>> {
    let request = QueryTopicSubscribersRequest::try_new(&request.cluster, &request.topic)?;
    let topic = checked_topic(&request.topic)?;
    let results = collect(client, masters, |client, name, endpoint| async move {
        let groups = client
            .topic_consumer_groups_at(endpoint, topic.into())
            .await
            .map_err(|err| {
                source_failure_from_error(AdminQuerySource::SubscriptionGroups, &name, &err.into_canonical_error())
            })?;
        let mut names = BTreeSet::new();
        for group in groups.group_list {
            if validate_subscription_group_name(group.as_str()).is_err() {
                return Err(invalid(AdminQuerySource::SubscriptionGroups, &name));
            }
            names.insert(group.to_string());
            // Keep one overflow sentinel to preserve truncation through the union.
            if names.len() > MAX_TOPIC_SUBSCRIBER_GROUPS + 1 {
                names.pop_last();
            }
        }
        Ok(names)
    })
    .await?;
    let mut result = results.map(|observed| {
        let mut groups = BTreeSet::new();
        for name in observed.into_values().flatten() {
            groups.insert(name);
            if groups.len() > MAX_TOPIC_SUBSCRIBER_GROUPS + 1 {
                groups.pop_last();
            }
        }
        QueryTopicSubscribersResult {
            topic: request.topic,
            truncated: groups.len() > MAX_TOPIC_SUBSCRIBER_GROUPS,
            consumer_groups: groups.into_iter().take(MAX_TOPIC_SUBSCRIBER_GROUPS).collect(),
        }
    });
    if result.data.truncated {
        result.partial = true;
        result.warnings.push(TOPIC_SUBSCRIBERS_TRUNCATED_WARNING.to_owned());
    }
    Ok(result)
}

pub(super) fn response_code(error: &ClientError) -> Option<i32> {
    error.broker_response_code().or_else(|| {
        error
            .source_ref::<MQClientException>()
            .map(MQClientException::response_code)
    })
}

fn topic_absent(error: &ClientError) -> bool {
    !error.is(&rocketmq_error::AUTH_PERMISSION_DENIED)
        && response_code(error) == Some(ResponseCode::TopicNotExist.to_i32())
}

// The read client also carries wire codes inside MQClientException.
// Classify them before promotion loses this distinction in a recording.
// SystemError can mean a failed store read. Never interpret a remote remark.
pub(super) fn metadata_error(operation: &'static str, error: ClientError) -> AdminError {
    let code = response_code(&error);
    if error.is(&rocketmq_error::AUTH_PERMISSION_DENIED) || code == Some(ResponseCode::NoPermission.to_i32()) {
        return AdminError::from_error(
            operation,
            rocketmq_error::Error::new(&rocketmq_error::AUTH_PERMISSION_DENIED),
        );
    }
    if code == Some(ResponseCode::QueryNotFound.to_i32()) {
        return AdminError::not_found("message", "requested message");
    }
    super::promote_to_admin_error(operation, error)
}

pub(super) async fn stats(
    client: &DefaultMQAdminExt,
    request: &QueryTopicStatsRequest,
    masters: &BTreeMap<String, String>,
) -> AdminResult<AdminQueryResult<QueryTopicStatsResult>> {
    let request = QueryTopicStatsRequest::try_new(&request.cluster, &request.topic, request.max_rows)?;
    let topic = checked_topic(&request.topic)?;
    let results = collect(client, masters, |client, name, endpoint| async move {
        let table = match client.topic_stats_at(endpoint, topic.into()).await {
            Ok(table) => table,
            // An inventory covers every master, even those not hosting this
            // Topic. Only explicit absence can contribute an empty queue set.
            Err(err) if topic_absent(&err) => return Ok((0, 0, Vec::new())),
            Err(err) => {
                return Err(source_failure_from_error(
                    AdminQuerySource::TopicStats,
                    &name,
                    &err.into_canonical_error(),
                ))
            }
        };
        let (mut rows, malformed) = crate::topic_observation::normalize_topic_stats(&name, topic, table);
        if malformed {
            return Err(invalid(AdminQuerySource::TopicStats, &name));
        }
        let count = rows.len();
        let messages = rows.iter().map(|row| u128::from(row.message_count)).sum::<u128>();
        rows.truncate(request.max_rows);
        Ok((count, messages, rows))
    })
    .await?;
    let mut total = 0_u128;
    let mut result = results.map(|observed| {
        let mut data = QueryTopicStatsResult {
            topic: request.topic,
            ..Default::default()
        };
        for (count, messages, rows) in observed.into_values() {
            data.queue_count = data.queue_count.saturating_add(count);
            total = total.saturating_add(messages);
            data.queues
                .extend(rows.into_iter().take(request.max_rows - data.queues.len()));
        }
        data.total_message_count = u64::try_from(total).unwrap_or(u64::MAX);
        data.truncated = data.queue_count > data.queues.len();
        data
    });
    if result.data.truncated {
        result.partial = true;
        result.warnings.push(TOPIC_STATS_TRUNCATED_WARNING.to_owned());
    }
    if total > u128::from(u64::MAX) {
        result.partial = true;
        result.warnings.push(TOPIC_STATS_TOTAL_SATURATED_WARNING.to_owned());
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_typed_absence_means_a_broker_has_no_topic_queues() {
        let missing = ClientError::from(MQClientException::new_with_code(17, "irrelevant"));
        let denied = ClientError::from(MQClientException::new_with_code(16, "TopicNotExist 17"));
        assert!(topic_absent(&missing));
        assert!(!topic_absent(&denied));
    }

    #[test]
    fn pinned_metadata_requires_an_explicit_query_miss() {
        let classify = |code: ResponseCode| {
            let error = ClientError::from(MQClientException::new_with_code(
                code.to_i32(),
                "QueryNotFound: can not find message by offset",
            ));
            metadata_error("query_message_metadata_pinned", error)
        };
        let missing = classify(ResponseCode::QueryNotFound);
        assert_eq!(missing.code(), rocketmq_error::BROKER_QUERY_NOT_FOUND.code());
        assert_eq!(missing.resource(), Some("message"));
        assert_eq!(
            classify(ResponseCode::NoPermission).code(),
            rocketmq_error::AUTH_PERMISSION_DENIED.code()
        );
        for code in [ResponseCode::SystemError, ResponseCode::TopicNotExist] {
            assert_ne!(classify(code).code(), rocketmq_error::BROKER_QUERY_NOT_FOUND.code());
        }
    }

    #[test]
    fn missing_and_invalid_runtime_values_do_not_become_healthy_defaults() {
        let mut stats = KVTable::default();
        let empty = project_runtime("alpha".into(), &stats);
        assert_eq!(empty.disk, None);
        assert_eq!(empty.version, None);
        assert_eq!(empty.role, None);
        stats.table.insert("brokerVersion".into(), "512".into());
        assert_eq!(project_runtime("alpha".into(), &stats).version.as_deref(), Some("512"));
        stats.table.insert("commitLogDiskRatio".into(), "NaN".into());
        stats
            .table
            .insert("brokerVersionDesc".into(), "private\nversion".into());
        stats.table.insert("brokerRole".into(), "private-role".into());
        stats.table.insert("accessKey".into(), "private-key".into());
        assert_eq!(project_runtime("alpha".into(), &stats), empty);

        stats.table.insert("commitLogDiskRatio".into(), "0.0".into());
        stats.table.insert("brokerVersionDesc".into(), "V5_3_1".into());
        stats.table.insert("brokerRole".into(), "ASYNC_MASTER".into());
        let valid = project_runtime("alpha".into(), &stats);
        assert_eq!(valid.disk.unwrap().value(), 0.0);
        assert_eq!(valid.role.as_deref(), Some("ASYNC_MASTER"));
        assert_eq!(valid.version.as_deref(), Some("V5_3_1"));
        assert!(!serde_json::to_string(&valid).unwrap().contains("private"));
    }

    #[test]
    fn a_sync_count_requires_master_evidence() {
        let mut info = HARuntimeInfo::default();
        assert_eq!(sync_status(&info), None);
        info.master = true;
        assert_eq!(sync_status(&info), Some(false));
        info.in_sync_slave_nums = 1;
        assert_eq!(sync_status(&info), Some(true));
        info.in_sync_slave_nums = -1;
        assert_eq!(sync_status(&info), None);
    }
}
