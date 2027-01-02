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

//! Direct implementation of the explicit mutation capability.
//!
//! This module deliberately talks to the concrete client APIs instead of
//! routing mutation-only builds through the scoped administration traits.

mod log_filter;

use std::collections::HashMap;
use std::collections::HashSet;

use crate::utils::java_long_to_u64_field;
use crate::utils::timestamp_to_java_long;
use crate::ClientError;
use cheetah_string::CheetahString;
use rocketmq_model::common::config::TopicConfig;
use rocketmq_model::common::message::message_enum::MessageRequestMode;
use rocketmq_model::common::message::message_queue::MessageQueue;
use rocketmq_model::common::mix_all;
use rocketmq_model::common::topic::TopicValidator;
use rocketmq_model::message::StoredMessage;
use rocketmq_protocol::code::response_code::ResponseCode;
use rocketmq_protocol::common::message::message_decoder as MessageDecoder;
use rocketmq_protocol::protocol::admin::consume_stats::ConsumeStats;
use rocketmq_protocol::protocol::admin::offset_wrapper::OffsetWrapper;
use rocketmq_protocol::protocol::admin::rollback_stats::RollbackStats;
use rocketmq_protocol::protocol::admin::topic_offset::TopicOffset;
use rocketmq_protocol::protocol::body::broker_body::cluster_info::ClusterInfo;
use rocketmq_protocol::protocol::body::consume_message_directly_result::ConsumeMessageDirectlyResult;
use rocketmq_protocol::protocol::body::consumer_connection::ConsumerConnection;
use rocketmq_protocol::protocol::body::proxy_drain::ProxyDrainStateResponseBody;
use rocketmq_protocol::protocol::header::consume_message_directly_result_request_header::ConsumeMessageDirectlyResultRequestHeader;
use rocketmq_protocol::protocol::header::create_topic_request_header::CreateTopicRequestHeader;
use rocketmq_protocol::protocol::header::delete_topic_request_header::DeleteTopicRequestHeader;
use rocketmq_protocol::protocol::header::get_consume_stats_request_header::GetConsumeStatsRequestHeader;
use rocketmq_protocol::protocol::header::get_topic_stats_info_request_header::GetTopicStatsInfoRequestHeader;
use rocketmq_protocol::protocol::header::namesrv::topic_operation_header::DeleteTopicFromNamesrvRequestHeader;
use rocketmq_protocol::protocol::header::query_consumer_offset_request_header::QueryConsumerOffsetRequestHeader;
use rocketmq_protocol::protocol::header::reset_offset_request_header::ResetOffsetRequestHeader;
use rocketmq_protocol::protocol::header::update_consumer_offset_header::UpdateConsumerOffsetRequestHeader;
use rocketmq_protocol::protocol::header::view_message_request_header::ViewMessageRequestHeader;
use rocketmq_protocol::protocol::route::route_data_view::QueueData;
use rocketmq_protocol::protocol::route::topic_route_data::TopicRouteData;
use rocketmq_protocol::protocol::route_facade::BrokerDataExt;
use rocketmq_protocol::protocol::subscription::subscription_group_config::SubscriptionGroupConfig;

use crate::admin::mq_admin_mutation_ext::BrokerConfigPatchResult;
use crate::admin::mq_admin_mutation_ext::BrokerMutationConfigState;
use crate::admin::mq_admin_mutation_ext::ConsumerOffsetCasResult;
use crate::admin::mq_admin_mutation_ext::ConsumerOffsetMutationReport;
use crate::admin::mq_admin_mutation_ext::ConsumerOffsetResetError;
use crate::admin::mq_admin_mutation_ext::ConsumerOffsetTargetReport;
use crate::admin::mq_admin_mutation_ext::MQAdminMutationExt;
use crate::admin::mq_admin_mutation_ext::MessageRequestModeCasReport;
use crate::admin::mq_admin_mutation_ext::MetadataCasReport;
use crate::admin::mq_admin_mutation_ext::MutationBrokerLogFilterStatus;
use crate::admin::mq_admin_mutation_ext::MutationConsumerOffsetPreview;
use crate::admin::mq_admin_mutation_ext::MutationExpectedMessageRequestMode;
use crate::admin::mq_admin_mutation_ext::MutationExpectedState;
use crate::admin::mq_admin_mutation_ext::MutationMessageRequestMode;
use crate::admin::mq_admin_mutation_ext::MutationSubscriptionGroupConfig;
use crate::admin::mq_admin_mutation_ext::MutationSubscriptionGroupConfigState;
use crate::admin::mq_admin_mutation_ext::MutationTopicConfig;
use crate::admin::mq_admin_mutation_ext::MutationTopicConfigState;
use crate::admin::mq_admin_mutation_ext::SubscriptionGroupConfigPatch;
use crate::admin::mq_admin_mutation_ext::SubscriptionGroupConfigPatchResult;
use crate::admin::mq_admin_mutation_ext::TopicConfigPatch;
use crate::admin::mq_admin_mutation_ext::TopicConfigPatchResult;
use crate::admin::mq_admin_mutation_ext::TopicOffsetMutationFailureCode;
use crate::implementation::mq_client_api_impl::encode_topic_attributes;

use super::merge_order_conf_entries;
use super::DefaultMQAdminExtImpl;
use super::NAMESPACE_ORDER_TOPIC_CONFIG;

const MAX_SUPERVISED_OFFSET_TARGETS: usize = 1_000;

fn offset_failure(broker_name: &str, queue_id: Option<i32>, error: &ClientError) -> ConsumerOffsetTargetReport {
    ConsumerOffsetTargetReport {
        broker_name: broker_name.to_owned(),
        queue_id,
        applied: false,
        offset: None,
        failure: Some(TopicOffsetMutationFailureCode::Unavailable),
        retryable: matches!(
            error.descriptor().recovery_hint(),
            rocketmq_error::RecoveryHint::Backoff
                | rocketmq_error::RecoveryHint::RefreshRoute
                | rocketmq_error::RecoveryHint::RefreshLeader
                | rocketmq_error::RecoveryHint::SwitchBroker
        ),
    }
}

fn invalid_offset(broker_name: &str, queue_id: i32) -> ConsumerOffsetTargetReport {
    ConsumerOffsetTargetReport {
        broker_name: broker_name.to_owned(),
        queue_id: Some(queue_id),
        applied: false,
        offset: None,
        failure: Some(TopicOffsetMutationFailureCode::InvalidData),
        retryable: false,
    }
}

fn applied_offset(broker_name: &str, queue_id: i32, offset: u64) -> ConsumerOffsetTargetReport {
    ConsumerOffsetTargetReport {
        broker_name: broker_name.to_owned(),
        queue_id: Some(queue_id),
        applied: true,
        offset: Some(offset),
        failure: None,
        retryable: false,
    }
}

fn select_consumer_direct_client_id(
    consumer_group: &CheetahString,
    consumer_connection: &ConsumerConnection,
    requested_client_id: Option<&CheetahString>,
) -> crate::ClientResult<CheetahString> {
    let requested = requested_client_id.filter(|client_id| !client_id.is_empty());
    let connection = consumer_connection
        .get_connection_set()
        .iter()
        .find(|connection| {
            requested
                .map(|client_id| connection.get_client_id() == *client_id)
                .unwrap_or_else(|| !connection.get_client_id().is_empty())
        })
        .ok_or_else(|| {
            let message = requested
                .map(|client_id| {
                    format!(
                        "Client `{}` was not found in consumer group `{}`",
                        client_id, consumer_group
                    )
                })
                .unwrap_or_else(|| format!("NO CONSUMER for consumer group `{consumer_group}`"));
            ClientError::illegal_argument(message)
        })?;
    Ok(connection.get_client_id())
}

impl crate::admin::DefaultMQAdminExt {
    /// Reset offsets using one topic lookup. Before dispatch, require a unique
    /// queue owner and an unambiguous ID-zero endpoint for every broker.
    /// A broker may legitimately return an empty offset table.
    ///
    /// # Errors
    /// Missing topics, unusable routes and lookup failures return
    /// [`ConsumerOffsetResetError::Resolution`] before dispatch. A broker error
    /// may follow earlier successful writes. No automatic retry is performed.
    pub async fn reset_consumer_offset_checked(
        &self,
        topic: CheetahString,
        consumer_group: CheetahString,
        timestamp: u64,
        force: bool,
    ) -> Result<HashMap<MessageQueue, u64>, ConsumerOffsetResetError> {
        self.reset_consumer_offset_checked_in_cluster(None, topic, consumer_group, timestamp, force)
            .await
    }

    /// Validate the complete topic route and dispatch only to the selected cluster.
    /// Passing `None` selects every master, as in [`Self::reset_consumer_offset_checked`].
    ///
    /// # Errors
    /// A missing cluster, missing topic or inconsistent route fails resolution before
    /// dispatch. Broker errors may follow writes to earlier targets.
    pub async fn reset_consumer_offset_checked_in_cluster(
        &self,
        cluster: Option<&CheetahString>,
        topic: CheetahString,
        consumer_group: CheetahString,
        timestamp: u64,
        force: bool,
    ) -> Result<HashMap<MessageQueue, u64>, ConsumerOffsetResetError> {
        let admin = self.inner();
        let (header, targets) = admin
            .resolve_checked_reset(cluster, topic, consumer_group, timestamp, force)
            .await?;
        admin
            .dispatch_offset_reset(header, targets.iter().map(|(master, _)| master))
            .await
            .map_err(ConsumerOffsetResetError::Broker)
    }

    /// Refresh the route before a legacy reset and use only its ID-zero masters.
    ///
    /// # Errors
    /// Resolution fails before any broker I/O if the route is missing or does
    /// not pair every master with exactly one readable queue configuration.
    /// A broker failure can follow earlier successful writes.
    #[cfg(feature = "admin-full")]
    pub async fn reset_consumer_offset_legacy_checked(
        &self,
        topic: CheetahString,
        consumer_group: CheetahString,
        timestamp: u64,
        force: bool,
    ) -> Result<Vec<RollbackStats>, ConsumerOffsetResetError> {
        self.reset_consumer_offset_legacy_checked_in_cluster(None, topic, consumer_group, timestamp, force)
            .await
    }

    /// Refresh and validate the route, retaining the cluster restriction on a legacy reset.
    /// Passing `None` selects every master, as in [`Self::reset_consumer_offset_legacy_checked`].
    ///
    /// # Errors
    /// Resolution fails before dispatch for an absent cluster, a missing or invalid
    /// route, or a selected master with no readable queue. A broker error can occur
    /// after another master has already applied the reset.
    #[cfg(feature = "admin-full")]
    pub async fn reset_consumer_offset_legacy_checked_in_cluster(
        &self,
        cluster: Option<&CheetahString>,
        topic: CheetahString,
        consumer_group: CheetahString,
        timestamp: u64,
        force: bool,
    ) -> Result<Vec<RollbackStats>, ConsumerOffsetResetError> {
        let admin = self.inner();
        let (header, targets) = admin
            .resolve_checked_reset(cluster, topic, consumer_group, timestamp, force)
            .await?;
        if targets.iter().any(|(_, queue)| queue.read_queue_nums() == 0) {
            return Err(inconsistent_reset_route());
        }
        let mut results = Vec::new();
        for (master, queue) in targets {
            let offsets = admin
                .reset_offset_by_timestamp_old_on_broker(
                    master,
                    &queue,
                    header.group.clone(),
                    header.topic.clone(),
                    header.timestamp,
                    header.is_force,
                )
                .await
                .map_err(ConsumerOffsetResetError::Broker)?;
            results.extend(offsets);
        }
        Ok(results)
    }
}

fn inconsistent_reset_route() -> ConsumerOffsetResetError {
    ConsumerOffsetResetError::Resolution(ClientError::from_error(rocketmq_error::Error::new(
        &rocketmq_error::ROUTE_TOPIC_INCONSISTENT,
    )))
}

type ResetTargets = Vec<(CheetahString, QueueData)>;

// Compare authorities locally without resolving DNS or rewriting the dispatch address.
// Java routes may carry an unbracketed IPv6 literal.
fn reset_endpoint_key(address: &str) -> Option<String> {
    let (host, port) = address.rsplit_once(':')?;
    let host = host
        .strip_prefix('[')
        .and_then(|inner| inner.strip_suffix(']'))
        .unwrap_or(host);
    if let Ok(ip) = host.parse::<std::net::IpAddr>() {
        let port = port.parse::<std::num::NonZeroU16>().ok()?;
        return Some(std::net::SocketAddr::new(ip.to_canonical(), port.get()).to_string());
    }
    crate::config_support::name_server_target::normalize_authority(address).ok()
}

fn checked_reset_targets(route: TopicRouteData, cluster: Option<&CheetahString>) -> Option<ResetTargets> {
    if route.broker_datas.is_empty() || route.broker_datas.len() != route.queue_datas.len() {
        return None;
    }
    let mut masters = HashSet::new();
    for broker in &route.broker_datas {
        let master = broker.broker_addrs().get(&mix_all::MASTER_ID)?;
        if broker.broker_name().trim().is_empty() || !masters.insert(reset_endpoint_key(master)?) {
            return None;
        }
    }
    let mut queues: HashMap<_, _> = route
        .queue_datas
        .into_iter()
        .map(|queue| (queue.broker_name().clone(), queue))
        .collect();
    // Removing each owner once rejects repeated names and missing or extra
    // queue owners. Compare all replicas against the complete master set.
    let mut targets = Vec::with_capacity(route.broker_datas.len());
    for mut broker in route.broker_datas {
        let queue = queues.remove(broker.broker_name())?;
        let master = broker.broker_addrs_mut().remove(&mix_all::MASTER_ID)?;
        for replica in broker.broker_addrs().values() {
            if masters.contains(&reset_endpoint_key(replica)?) {
                return None;
            }
        }
        // Validate every owner and replica before filtering. A replica in a
        // different cluster must not alias the selected master's address.
        if cluster.is_some() && broker.cluster().trim().is_empty() {
            return None;
        }
        if cluster.is_none_or(|selected| broker.cluster() == selected) {
            targets.push((master, queue));
        }
    }
    Some(targets)
}

fn reset_masters<'a>(
    route: &'a TopicRouteData,
    cluster: Option<&'a CheetahString>,
) -> impl Iterator<Item = &'a CheetahString> {
    route
        .broker_datas
        .iter()
        .filter(move |broker| cluster.is_none_or(|name| broker.cluster() == name))
        .filter_map(|broker| broker.broker_addrs().get(&mix_all::MASTER_ID))
}

impl DefaultMQAdminExtImpl {
    async fn resolve_checked_reset(
        &self,
        cluster: Option<&CheetahString>,
        topic: CheetahString,
        group: CheetahString,
        timestamp: u64,
        force: bool,
    ) -> Result<(ResetOffsetRequestHeader, ResetTargets), ConsumerOffsetResetError> {
        let (header, route) = self
            .resolve_offset_reset(topic, group, timestamp, force)
            .await
            .map_err(ConsumerOffsetResetError::Resolution)?;
        let route =
            route.ok_or_else(|| ConsumerOffsetResetError::Resolution(ClientError::route_not_found(&header.topic)))?;
        let targets = checked_reset_targets(route, cluster).ok_or_else(inconsistent_reset_route)?;
        if targets.is_empty() {
            return Err(ConsumerOffsetResetError::Resolution(ClientError::from_error(
                rocketmq_error::Error::new(&rocketmq_error::ROUTE_CLUSTER_NOT_FOUND),
            )));
        }
        Ok((header, targets))
    }

    async fn resolve_offset_reset(
        &self,
        topic: CheetahString,
        group: CheetahString,
        timestamp: u64,
        force: bool,
    ) -> crate::ClientResult<(ResetOffsetRequestHeader, Option<TopicRouteData>)> {
        let timestamp = timestamp_to_java_long("resetOffsetByTimestamp", timestamp)?;
        let route = MQAdminMutationExt::mutation_topic_route(self, topic.clone()).await?;
        let header = ResetOffsetRequestHeader {
            topic,
            group,
            queue_id: -1,
            offset: Some(-1),
            timestamp,
            is_force: force,
            topic_request_header: None,
        };
        Ok((header, route))
    }

    async fn dispatch_offset_reset<'a>(
        &self,
        header: ResetOffsetRequestHeader,
        targets: impl Iterator<Item = &'a CheetahString>,
    ) -> crate::ClientResult<HashMap<MessageQueue, u64>> {
        let timeout = self.remoting_timeout_millis()?;
        let mut table = HashMap::new();
        for master in targets {
            let offsets = self
                .mq_client_api()?
                .invoke_broker_to_reset_offset(master, header.clone(), timeout)
                .await?;
            for (queue, offset) in offsets {
                table.insert(
                    queue,
                    java_long_to_u64_field("resetOffsetByTimestamp", "offset", offset)?,
                );
            }
        }
        Ok(table)
    }

    async fn view_message_with_broker(
        &self,
        topic: CheetahString,
        message_id: &CheetahString,
    ) -> crate::ClientResult<(CheetahString, StoredMessage)> {
        MessageDecoder::validate_message_id(message_id.as_str())
            .map_err(|error| crate::ClientError::illegal_argument(format!("Invalid message ID: {error}")))?;
        let decoded = MessageDecoder::decode_message_id(message_id.as_str())
            .map_err(|error| crate::ClientError::illegal_argument(format!("Failed to decode message ID: {error}")))?;
        let broker_addr = CheetahString::from_string(decoded.address.to_string());
        let message = self
            .mq_client_api()?
            .view_message(
                &broker_addr,
                ViewMessageRequestHeader {
                    topic: Some(topic),
                    offset: decoded.offset,
                },
                self.remoting_timeout_millis()?,
            )
            .await?;
        Ok((broker_addr, message))
    }

    async fn consume_at_broker(
        &self,
        broker_addr: &CheetahString,
        mut header: ConsumeMessageDirectlyResultRequestHeader,
    ) -> crate::ClientResult<ConsumeMessageDirectlyResult> {
        let timeout = self.remoting_timeout_millis()?;
        let connection = self
            .mq_client_api()?
            .get_consumer_connection_list(broker_addr.as_str(), header.consumer_group.clone(), timeout)
            .await?;
        if connection.get_connection_set().is_empty() {
            return Err(mq_client_err!(
                ResponseCode::ConsumerNotOnline,
                "Not found the consumer group connection"
            ));
        }
        header.client_id = Some(select_consumer_direct_client_id(
            &header.consumer_group,
            &connection,
            header.client_id.as_ref(),
        )?);
        // The Broker forwards Request309 over the registered Consumer channel.
        self.mq_client_api()?
            .consume_message_directly(broker_addr, header, timeout)
            .await
    }

    async fn mutation_reset_offset_on_broker(
        &self,
        broker_addr: CheetahString,
        queue_data: &QueueData,
        consumer_group: CheetahString,
        topic: CheetahString,
        timestamp: i64,
        force: bool,
    ) -> crate::ClientResult<Vec<RollbackStats>> {
        let consume_stats = self
            .mq_client_api()?
            .get_consume_stats_for_mutation(
                &broker_addr,
                GetConsumeStatsRequestHeader {
                    consumer_group: consumer_group.clone(),
                    topic: topic.clone(),
                    topic_list: None,
                    topic_request_header: None,
                },
                self.remoting_timeout_millis()?,
            )
            .await?;

        self.reset_legacy_queue_offsets(
            broker_addr,
            queue_data,
            consumer_group,
            topic,
            timestamp,
            force,
            consume_stats,
        )
        .await
    }

    pub(super) async fn reset_legacy_queue_offsets(
        &self,
        broker_addr: CheetahString,
        queue_data: &QueueData,
        consumer_group: CheetahString,
        topic: CheetahString,
        timestamp: i64,
        force: bool,
        consume_stats: ConsumeStats,
    ) -> crate::ClientResult<Vec<RollbackStats>> {
        let mut rollback_stats = Vec::new();
        for (queue, offset_wrapper) in &consume_stats.offset_table {
            if queue.topic() == &topic {
                rollback_stats.push(
                    self.reset_queue_offset(
                        broker_addr.clone(),
                        consumer_group.clone(),
                        queue.clone(),
                        offset_wrapper,
                        timestamp,
                        force,
                    )
                    .await?,
                );
            }
        }

        if rollback_stats.is_empty() {
            let topic_status = self
                .mq_client_api()?
                .get_topic_stats_info(
                    &broker_addr,
                    GetTopicStatsInfoRequestHeader {
                        topic: topic.clone(),
                        topic_request_header: None,
                    },
                    self.remoting_timeout_millis()?,
                )
                .await?;
            for queue_id in 0..queue_data.read_queue_nums() {
                let queue = MessageQueue::from_parts(topic.clone(), queue_data.broker_name().clone(), queue_id as i32);
                let mut offset_wrapper = OffsetWrapper::new();
                let topic_offset = topic_status
                    .get_offset_table()
                    .get(&queue)
                    .cloned()
                    .unwrap_or_else(TopicOffset::new);
                offset_wrapper.set_broker_offset(topic_offset.get_max_offset());
                offset_wrapper.set_consumer_offset(topic_offset.get_min_offset());
                rollback_stats.push(
                    self.reset_queue_offset(
                        broker_addr.clone(),
                        consumer_group.clone(),
                        queue,
                        &offset_wrapper,
                        timestamp,
                        force,
                    )
                    .await?,
                );
            }
        }
        Ok(rollback_stats)
    }

    async fn reset_queue_offset(
        &self,
        broker_addr: CheetahString,
        consumer_group: CheetahString,
        queue: MessageQueue,
        offset_wrapper: &OffsetWrapper,
        timestamp: i64,
        force: bool,
    ) -> crate::ClientResult<RollbackStats> {
        let reset_offset = if timestamp == -1 {
            self.mq_client_api()?
                .get_max_offset(broker_addr.as_str(), &queue, self.remoting_timeout_millis()?)
                .await?
        } else {
            self.mq_client_api()?
                .search_offset_by_timestamp(
                    broker_addr.as_str(),
                    &queue,
                    timestamp,
                    rocketmq_model::common::boundary_type::BoundaryType::Lower,
                    self.remoting_timeout_millis()?,
                )
                .await?
        };
        let mut rollback_stats = RollbackStats {
            broker_name: queue.broker_name().clone(),
            queue_id: queue.queue_id() as i64,
            broker_offset: offset_wrapper.get_broker_offset(),
            consumer_offset: offset_wrapper.get_consumer_offset(),
            timestamp_offset: reset_offset,
            rollback_offset: offset_wrapper.get_consumer_offset(),
        };
        if force || reset_offset <= offset_wrapper.get_consumer_offset() {
            rollback_stats.rollback_offset = reset_offset;
            self.mq_client_api()?
                .update_consumer_offset(
                    &broker_addr,
                    UpdateConsumerOffsetRequestHeader {
                        consumer_group,
                        topic: queue.topic().clone(),
                        queue_id: queue.queue_id(),
                        commit_offset: reset_offset,
                        topic_request_header: None,
                    },
                    self.remoting_timeout_millis()?,
                )
                .await?;
        }
        Ok(rollback_stats)
    }

    async fn mutation_reset_offset_on_broker_detailed(
        &self,
        broker_addr: CheetahString,
        queue_data: &QueueData,
        consumer_group: CheetahString,
        topic: CheetahString,
        timestamp: i64,
        force: bool,
    ) -> Vec<ConsumerOffsetTargetReport> {
        let broker_name = queue_data.broker_name().to_string();
        let api = match self.mq_client_api() {
            Ok(api) => api,
            Err(error) => return vec![offset_failure(&broker_name, None, &error)],
        };
        let timeout = match self.remoting_timeout_millis() {
            Ok(timeout) => timeout,
            Err(error) => return vec![offset_failure(&broker_name, None, &error)],
        };
        let consume_stats = match api
            .get_consume_stats_for_mutation(
                &broker_addr,
                GetConsumeStatsRequestHeader {
                    consumer_group: consumer_group.clone(),
                    topic: topic.clone(),
                    topic_list: None,
                    topic_request_header: None,
                },
                timeout,
            )
            .await
        {
            Ok(stats) => stats,
            Err(error) => return vec![offset_failure(&broker_name, None, &error)],
        };
        let consumed = consume_stats
            .offset_table
            .iter()
            .filter(|(queue, _)| queue.topic() == &topic)
            .map(|(queue, wrapper)| (queue.clone(), wrapper.clone()))
            .collect::<Vec<_>>();
        let queues = if consumed.is_empty() {
            let topic_status = match api
                .get_topic_stats_info(
                    &broker_addr,
                    GetTopicStatsInfoRequestHeader {
                        topic: topic.clone(),
                        topic_request_header: None,
                    },
                    timeout,
                )
                .await
            {
                Ok(status) => status,
                Err(error) => return vec![offset_failure(&broker_name, None, &error)],
            };
            (0..queue_data.read_queue_nums())
                .map(|queue_id| {
                    let queue =
                        MessageQueue::from_parts(topic.clone(), queue_data.broker_name().clone(), queue_id as i32);
                    let topic_offset = topic_status
                        .get_offset_table()
                        .get(&queue)
                        .cloned()
                        .unwrap_or_else(TopicOffset::new);
                    let mut wrapper = OffsetWrapper::new();
                    wrapper.set_broker_offset(topic_offset.get_max_offset());
                    wrapper.set_consumer_offset(topic_offset.get_min_offset());
                    (queue, wrapper)
                })
                .collect()
        } else {
            consumed
        };
        let mut outcomes = Vec::with_capacity(queues.len());
        for (queue, wrapper) in queues {
            let queue_id = queue.queue_id();
            match self
                .reset_queue_offset(
                    broker_addr.clone(),
                    consumer_group.clone(),
                    queue,
                    &wrapper,
                    timestamp,
                    force,
                )
                .await
            {
                Ok(stats) => match u64::try_from(stats.rollback_offset) {
                    Ok(offset) => outcomes.push(applied_offset(&broker_name, queue_id, offset)),
                    Err(_) => outcomes.push(invalid_offset(&broker_name, queue_id)),
                },
                Err(error) => outcomes.push(offset_failure(&broker_name, Some(queue_id), &error)),
            }
        }
        outcomes
    }

    async fn mutation_offset_detailed(
        &self,
        cluster_name: CheetahString,
        topic: CheetahString,
        consumer_group: CheetahString,
        timestamp: i64,
        force: bool,
    ) -> crate::ClientResult<ConsumerOffsetMutationReport> {
        let topic_route = MQAdminMutationExt::mutation_topic_route(self, topic.clone()).await?;
        let timeout = self.remoting_timeout_millis()?;
        let api = self.mq_client_api()?;
        let mut targets = Vec::new();
        if let Some(route_data) = topic_route {
            let queue_data = route_data
                .queue_datas
                .iter()
                .map(|queue| (queue.broker_name().to_string(), queue))
                .collect::<HashMap<_, _>>();
            for broker in &route_data.broker_datas {
                if broker.cluster() != cluster_name {
                    continue;
                }
                let broker_name = broker.broker_name().to_string();
                let Some(master_addr) = broker.broker_addrs().get(&mix_all::MASTER_ID) else {
                    targets.push(ConsumerOffsetTargetReport {
                        broker_name,
                        queue_id: None,
                        applied: false,
                        offset: None,
                        failure: Some(TopicOffsetMutationFailureCode::Unavailable),
                        retryable: true,
                    });
                    continue;
                };
                let current = api
                    .invoke_broker_to_reset_offset(
                        master_addr,
                        ResetOffsetRequestHeader {
                            topic: topic.clone(),
                            group: consumer_group.clone(),
                            queue_id: -1,
                            offset: Some(-1),
                            timestamp,
                            is_force: force,
                            topic_request_header: None,
                        },
                        timeout,
                    )
                    .await;
                match current {
                    Ok(offsets) => {
                        for (queue, offset) in offsets {
                            match u64::try_from(offset) {
                                Ok(offset) => {
                                    targets.push(applied_offset(queue.broker_name().as_str(), queue.queue_id(), offset))
                                }
                                Err(_) => targets.push(invalid_offset(queue.broker_name().as_str(), queue.queue_id())),
                            }
                        }
                    }
                    Err(error)
                        if error.broker_response_code().map(ResponseCode::from)
                            == Some(ResponseCode::ConsumerNotOnline) =>
                    {
                        if let (Some(addr), Some(queue)) = (broker.select_broker_addr(), queue_data.get(&broker_name)) {
                            targets.extend(
                                self.mutation_reset_offset_on_broker_detailed(
                                    addr,
                                    queue,
                                    consumer_group.clone(),
                                    topic.clone(),
                                    timestamp,
                                    force,
                                )
                                .await,
                            );
                        } else {
                            targets.push(ConsumerOffsetTargetReport {
                                broker_name,
                                queue_id: None,
                                applied: false,
                                offset: None,
                                failure: Some(TopicOffsetMutationFailureCode::Unavailable),
                                retryable: true,
                            });
                        }
                    }
                    Err(error) => targets.push(offset_failure(&broker_name, None, &error)),
                }
            }
        }
        Ok(ConsumerOffsetMutationReport { targets })
    }
}

impl MQAdminMutationExt for DefaultMQAdminExtImpl {
    async fn begin_proxy_drain(
        &self,
        proxy_addr: CheetahString,
        operation_id: CheetahString,
    ) -> crate::ClientResult<ProxyDrainStateResponseBody> {
        self.mq_client_api()?
            .begin_proxy_drain(&proxy_addr, operation_id, self.remoting_timeout_millis()?)
            .await
    }

    async fn cancel_proxy_drain(
        &self,
        proxy_addr: CheetahString,
        operation_id: CheetahString,
    ) -> crate::ClientResult<ProxyDrainStateResponseBody> {
        self.mq_client_api()?
            .cancel_proxy_drain(&proxy_addr, operation_id, self.remoting_timeout_millis()?)
            .await
    }

    async fn mutation_proxy_drain_state(
        &self,
        proxy_addr: CheetahString,
    ) -> crate::ClientResult<ProxyDrainStateResponseBody> {
        self.mq_client_api()?
            .get_proxy_drain_state(&proxy_addr, self.remoting_timeout_millis()?)
            .await
    }

    async fn broker_config_generation(&self, broker_addr: CheetahString) -> crate::ClientResult<u64> {
        let runtime = self
            .mq_client_api()?
            .get_broker_runtime_info(&broker_addr, self.remoting_timeout_millis()?)
            .await?;
        let generation = runtime.table.get("brokerConfigGeneration").ok_or_else(|| {
            crate::ClientError::response_process_failed(
                "broker_config_generation",
                "broker runtime info does not contain brokerConfigGeneration",
            )
        })?;
        generation
            .parse::<u64>()
            .ok()
            .filter(|generation| *generation > 0)
            .ok_or_else(|| {
                crate::ClientError::response_process_failed(
                    "broker_config_generation",
                    "brokerConfigGeneration is not a positive unsigned integer",
                )
            })
    }

    async fn patch_broker_config_if_generation(
        &self,
        broker_addr: CheetahString,
        expected_generation: u64,
        properties: HashMap<CheetahString, CheetahString>,
    ) -> crate::ClientResult<BrokerConfigPatchResult> {
        self.mq_client_api()?
            .update_broker_config_if_generation(
                &broker_addr,
                expected_generation,
                properties,
                self.remoting_timeout_millis()?,
            )
            .await
    }

    async fn patch_topic_config_if_version(
        &self,
        broker_addr: CheetahString,
        topic: CheetahString,
        expected_version: u64,
        patch: TopicConfigPatch,
    ) -> crate::ClientResult<TopicConfigPatchResult> {
        self.mq_client_api()?
            .update_topic_config_if_version(
                &broker_addr,
                topic,
                expected_version,
                patch,
                self.remoting_timeout_millis()?,
            )
            .await
    }

    async fn mutation_topic_config_with_version(
        &self,
        broker_addr: CheetahString,
        topic: CheetahString,
    ) -> crate::ClientResult<crate::admin::MutationTopicConfigVersioned> {
        self.mq_client_api()?
            .get_topic_config_with_version_for_mutation(&broker_addr, topic, self.remoting_timeout_millis()?)
            .await
    }

    async fn mutation_topic_config_state(
        &self,
        broker_addr: CheetahString,
        topic: CheetahString,
    ) -> crate::ClientResult<MutationTopicConfigState> {
        self.mq_client_api()?
            .get_topic_config_state_for_mutation(&broker_addr, topic, self.remoting_timeout_millis()?)
            .await
    }

    async fn replace_topic_config_if_state(
        &self,
        broker_addr: CheetahString,
        topic: CheetahString,
        expected_state: MutationExpectedState,
        replacement: MutationTopicConfig,
    ) -> crate::ClientResult<MetadataCasReport> {
        self.mq_client_api()?
            .replace_topic_config_if_state(
                &broker_addr,
                topic,
                expected_state,
                replacement,
                self.remoting_timeout_millis()?,
            )
            .await
    }

    async fn patch_subscription_group_config_if_version(
        &self,
        broker_addr: CheetahString,
        group: CheetahString,
        expected_version: u64,
        patch: SubscriptionGroupConfigPatch,
    ) -> crate::ClientResult<SubscriptionGroupConfigPatchResult> {
        self.mq_client_api()?
            .update_subscription_group_config_if_version(
                &broker_addr,
                group,
                expected_version,
                patch,
                self.remoting_timeout_millis()?,
            )
            .await
    }

    async fn mutation_subscription_group_config_state(
        &self,
        broker_addr: CheetahString,
        group: CheetahString,
    ) -> crate::ClientResult<MutationSubscriptionGroupConfigState> {
        self.mq_client_api()?
            .get_subscription_group_config_state_for_mutation(&broker_addr, group, self.remoting_timeout_millis()?)
            .await
    }

    async fn replace_subscription_group_config_if_state(
        &self,
        broker_addr: CheetahString,
        group: CheetahString,
        expected_state: MutationExpectedState,
        replacement: MutationSubscriptionGroupConfig,
    ) -> crate::ClientResult<MetadataCasReport> {
        self.mq_client_api()?
            .replace_subscription_group_config_if_state(
                &broker_addr,
                group,
                expected_state,
                replacement,
                self.remoting_timeout_millis()?,
            )
            .await
    }

    async fn broker_mutation_config_state(
        &self,
        broker_addr: CheetahString,
    ) -> crate::ClientResult<BrokerMutationConfigState> {
        self.mq_client_api()?
            .get_broker_mutation_config_state(&broker_addr, self.remoting_timeout_millis()?)
            .await
    }

    async fn reset_consumer_offset_if_current(
        &self,
        broker_addr: CheetahString,
        consumer_group: CheetahString,
        topic: CheetahString,
        queue_id: i32,
        expected_offset: i64,
        new_offset: i64,
    ) -> crate::ClientResult<ConsumerOffsetCasResult> {
        self.mq_client_api()?
            .reset_consumer_offset_if_current(
                &broker_addr,
                consumer_group,
                topic,
                queue_id,
                expected_offset,
                new_offset,
                self.remoting_timeout_millis()?,
            )
            .await
    }

    async fn preview_consumer_offset_reset_on_broker(
        &self,
        broker_addr: CheetahString,
        broker_name: CheetahString,
        read_queue_nums: u32,
        consumer_group: CheetahString,
        topic: CheetahString,
        timestamp: i64,
    ) -> crate::ClientResult<Vec<MutationConsumerOffsetPreview>> {
        if read_queue_nums as usize > MAX_SUPERVISED_OFFSET_TARGETS {
            return Err(ClientError::illegal_argument(
                "supervised offset preview exceeds 1000 queue targets",
            ));
        }
        let timeout = self.remoting_timeout_millis()?;
        let api = self.mq_client_api()?;
        let consume_stats = api
            .get_consume_stats_for_supervised_mutation(
                &broker_addr,
                &broker_name,
                read_queue_nums,
                GetConsumeStatsRequestHeader {
                    consumer_group: consumer_group.clone(),
                    topic: topic.clone(),
                    topic_list: None,
                    topic_request_header: None,
                },
                timeout,
            )
            .await?;
        if consume_stats.offset_table.values().any(|wrapper| {
            wrapper.get_consumer_offset() < -1 || wrapper.get_broker_offset() < 0 || wrapper.get_pull_offset() < -1
        }) || consume_stats.offset_table.keys().any(|queue| {
            queue.topic() != &topic
                || queue.broker_name() != &broker_name
                || queue.queue_id() < 0
                || queue.queue_id() >= read_queue_nums as i32
        }) {
            return Err(ClientError::response_process_failed(
                "preview_consumer_offset_reset_on_broker",
                "Broker returned consume-stats rows outside the exact Topic/Broker queue set",
            ));
        }
        let mut consumed = consume_stats
            .offset_table
            .into_iter()
            .map(|(queue, wrapper)| (queue, wrapper.get_consumer_offset()))
            .collect::<Vec<_>>();
        consumed.sort_by_key(|(queue, _)| queue.queue_id());
        if !consumed.is_empty()
            && (consumed.len() != read_queue_nums as usize
                || consumed
                    .iter()
                    .enumerate()
                    .any(|(queue_id, (queue, _))| queue.queue_id() != queue_id as i32))
        {
            return Err(ClientError::response_process_failed(
                "preview_consumer_offset_reset_on_broker",
                "Broker returned an incomplete consume-stats queue set",
            ));
        }
        let queues = if consumed.is_empty() {
            let stats = api
                .get_topic_stats_info(
                    &broker_addr,
                    GetTopicStatsInfoRequestHeader {
                        topic: topic.clone(),
                        topic_request_header: None,
                    },
                    timeout,
                )
                .await?;
            (0..read_queue_nums)
                .map(|queue_id| {
                    let queue = MessageQueue::from_parts(topic.clone(), broker_name.clone(), queue_id as i32);
                    let current = stats
                        .get_offset_table()
                        .get(&queue)
                        .map(TopicOffset::get_min_offset)
                        .unwrap_or(0);
                    (queue, current)
                })
                .collect()
        } else {
            consumed
        };
        let mut preview = Vec::with_capacity(queues.len());
        for (queue, current_offset) in queues {
            let planned_offset = if timestamp == -1 {
                api.get_max_offset(broker_addr.as_str(), &queue, timeout).await?
            } else {
                api.search_offset_by_timestamp(
                    broker_addr.as_str(),
                    &queue,
                    timestamp,
                    rocketmq_model::common::boundary_type::BoundaryType::Lower,
                    timeout,
                )
                .await?
            };
            if current_offset < -1 || planned_offset < 0 {
                return Err(ClientError::response_process_failed(
                    "preview_consumer_offset_reset_on_broker",
                    "Broker returned an invalid consumer offset",
                ));
            }
            preview.push(MutationConsumerOffsetPreview {
                broker_name: broker_name.to_string(),
                queue_id: queue.queue_id(),
                current_offset,
                planned_offset,
            });
        }
        preview.sort_by_key(|row| row.queue_id);
        Ok(preview)
    }

    async fn mutation_consumer_offset(
        &self,
        broker_addr: CheetahString,
        consumer_group: CheetahString,
        topic: CheetahString,
        queue_id: i32,
    ) -> crate::ClientResult<i64> {
        if queue_id < 0 {
            return Err(ClientError::illegal_argument("queueId must be non-negative"));
        }
        self.mq_client_api()?
            .query_consumer_offset(
                broker_addr.as_str(),
                QueryConsumerOffsetRequestHeader::new(consumer_group, topic, queue_id),
                self.remoting_timeout_millis()?,
            )
            .await
    }

    async fn mutation_message_request_mode(
        &self,
        broker_addr: CheetahString,
        topic: CheetahString,
        consumer_group: CheetahString,
    ) -> crate::ClientResult<Option<MutationMessageRequestMode>> {
        self.mq_client_api()?
            .get_message_request_mode_for_mutation(&broker_addr, topic, consumer_group, self.remoting_timeout_millis()?)
            .await
    }

    async fn replace_message_request_mode_if_current(
        &self,
        broker_addr: CheetahString,
        topic: CheetahString,
        consumer_group: CheetahString,
        expected: MutationExpectedMessageRequestMode,
        replacement: MutationMessageRequestMode,
    ) -> crate::ClientResult<MessageRequestModeCasReport> {
        self.mq_client_api()?
            .replace_message_request_mode_if_current(
                &broker_addr,
                topic,
                consumer_group,
                expected,
                replacement,
                self.remoting_timeout_millis()?,
            )
            .await
    }

    async fn replace_message_request_mode_if_current_with_timeout(
        &self,
        broker_addr: CheetahString,
        topic: CheetahString,
        consumer_group: CheetahString,
        expected: MutationExpectedMessageRequestMode,
        replacement: MutationMessageRequestMode,
        timeout_millis: u64,
    ) -> crate::ClientResult<MessageRequestModeCasReport> {
        if timeout_millis == 0 || timeout_millis > 24_000 {
            return Err(ClientError::illegal_argument(
                "request-mode timeoutMillis must be between 1 and 24000",
            ));
        }
        self.mq_client_api()?
            .replace_message_request_mode_if_current(
                &broker_addr,
                topic,
                consumer_group,
                expected,
                replacement,
                timeout_millis,
            )
            .await
    }

    async fn set_broker_log_filter_ttl(
        &self,
        broker_addr: CheetahString,
        logger: CheetahString,
        level: CheetahString,
        ttl_seconds: u32,
        operation_id: CheetahString,
    ) -> crate::ClientResult<()> {
        let properties = log_filter::set_properties(&broker_addr, &logger, &level, ttl_seconds, &operation_id)?;
        self.mq_client_api()?
            .update_broker_config(&broker_addr, properties, self.remoting_timeout_millis()?)
            .await
    }

    async fn restore_broker_log_filter(
        &self,
        broker_addr: CheetahString,
        operation_id: CheetahString,
    ) -> crate::ClientResult<()> {
        let properties = log_filter::restore_properties(&broker_addr, &operation_id)?;
        self.mq_client_api()?
            .update_broker_config(&broker_addr, properties, self.remoting_timeout_millis()?)
            .await
    }

    async fn mutation_broker_log_filter_status(
        &self,
        broker_addr: CheetahString,
    ) -> crate::ClientResult<MutationBrokerLogFilterStatus> {
        let runtime = self
            .mq_client_api()?
            .get_broker_runtime_info(&broker_addr, self.remoting_timeout_millis()?)
            .await?;
        Ok(log_filter::status_from_runtime(&runtime.table))
    }

    async fn upsert_topic_config(&self, broker_addr: CheetahString, config: TopicConfig) -> crate::ClientResult<()> {
        let topic = config
            .topic_name
            .clone()
            .ok_or_else(|| crate::ClientError::illegal_argument("Topic name is required"))?;
        let request_header = CreateTopicRequestHeader {
            topic,
            default_topic: CheetahString::from_static_str(TopicValidator::AUTO_CREATE_TOPIC_KEY_TOPIC),
            read_queue_nums: config.read_queue_nums as i32,
            write_queue_nums: config.write_queue_nums as i32,
            perm: config.perm as i32,
            topic_filter_type: CheetahString::from_static_str(config.topic_filter_type.as_str()),
            topic_sys_flag: Some(config.topic_sys_flag as i32),
            order: config.order,
            attributes: encode_topic_attributes(&config.attributes),
            force: Some(false),
            topic_request_header: None,
        };

        self.mq_client_api()?
            .update_or_create_topic(&broker_addr, request_header, self.remoting_timeout_millis()?)
            .await
    }

    async fn remove_topic(&self, topic_name: CheetahString, cluster_name: CheetahString) -> crate::ClientResult<()> {
        let cluster_info = MQAdminMutationExt::mutation_cluster_info(self).await?;
        let mut broker_addrs = HashSet::new();
        if let Some(cluster_addr_table) = cluster_info.cluster_addr_table.as_ref() {
            if let Some(broker_names) = cluster_addr_table.get(&cluster_name) {
                if let Some(broker_addr_table) = cluster_info.broker_addr_table.as_ref() {
                    for broker_name in broker_names {
                        if let Some(broker_data) = broker_addr_table.get(broker_name) {
                            broker_addrs.extend(broker_data.broker_addrs().values().cloned());
                        }
                    }
                }
            }
        }
        MQAdminMutationExt::remove_topic_from_brokers(self, broker_addrs, topic_name.clone()).await?;
        let namesrv_addrs = MQAdminMutationExt::mutation_name_server_addresses(self)
            .await?
            .into_iter()
            .collect();
        MQAdminMutationExt::remove_topic_from_name_servers(self, namesrv_addrs, Some(cluster_name), topic_name).await
    }

    async fn reset_consumer_offset(
        &self,
        cluster_name: Option<CheetahString>,
        topic: CheetahString,
        consumer_group: CheetahString,
        timestamp: u64,
        force: bool,
    ) -> crate::ClientResult<HashMap<MessageQueue, u64>> {
        let (header, route) = self
            .resolve_offset_reset(topic, consumer_group, timestamp, force)
            .await?;
        // Compatibility: the original mutation API treats absent and
        // masterless routes as successful empty tables.
        let targets = route.iter().flat_map(|data| reset_masters(data, cluster_name.as_ref()));
        self.dispatch_offset_reset(header, targets).await
    }

    async fn reset_consumer_offset_detailed(
        &self,
        cluster_name: CheetahString,
        topic: CheetahString,
        consumer_group: CheetahString,
        timestamp: u64,
        force: bool,
    ) -> crate::ClientResult<ConsumerOffsetMutationReport> {
        let timestamp = timestamp_to_java_long("resetOffsetByTimestampDetailed", timestamp)?;
        self.mutation_offset_detailed(cluster_name, topic, consumer_group, timestamp, force)
            .await
    }

    async fn skip_accumulated_message(
        &self,
        cluster_name: Option<CheetahString>,
        topic: CheetahString,
        consumer_group: CheetahString,
        force: bool,
    ) -> crate::ClientResult<usize> {
        let topic_route = MQAdminMutationExt::mutation_topic_route(self, topic.clone()).await?;
        let mut offset_table = HashMap::new();
        let timeout = self.remoting_timeout_millis()?;
        let current = async {
            if let Some(route_data) = &topic_route {
                for broker_data in &route_data.broker_datas {
                    if cluster_name
                        .as_ref()
                        .is_some_and(|expected| broker_data.cluster() != expected)
                    {
                        continue;
                    }
                    if let Some(master_addr) = broker_data.broker_addrs().get(&mix_all::MASTER_ID) {
                        let offsets = self
                            .mq_client_api()?
                            .invoke_broker_to_reset_offset(
                                master_addr,
                                ResetOffsetRequestHeader {
                                    topic: topic.clone(),
                                    group: consumer_group.clone(),
                                    queue_id: -1,
                                    offset: Some(-1),
                                    timestamp: -1,
                                    is_force: force,
                                    topic_request_header: None,
                                },
                                timeout,
                            )
                            .await?;
                        for (queue, offset) in offsets {
                            offset_table.insert(
                                queue,
                                java_long_to_u64_field("skipAccumulatedMessage", "offset", offset)?,
                            );
                        }
                    }
                }
            }
            Ok::<_, ClientError>(offset_table.len())
        }
        .await;
        match current {
            Ok(count) => Ok(count),
            Err(error)
                if error.broker_response_code().map(ResponseCode::from) == Some(ResponseCode::ConsumerNotOnline) =>
            {
                let mut rollback_count = 0usize;
                if let Some(route_data) = topic_route {
                    let mut topic_route_map = HashMap::new();
                    for queue_data in &route_data.queue_datas {
                        topic_route_map.insert(queue_data.broker_name().to_string(), queue_data.clone());
                    }
                    for broker_data in &route_data.broker_datas {
                        if cluster_name
                            .as_ref()
                            .is_some_and(|expected| broker_data.cluster() != expected)
                        {
                            continue;
                        }
                        if let Some(addr) = broker_data.select_broker_addr() {
                            if let Some(queue_data) = topic_route_map.get(broker_data.broker_name().as_str()) {
                                rollback_count += self
                                    .mutation_reset_offset_on_broker(
                                        addr,
                                        queue_data,
                                        consumer_group.clone(),
                                        topic.clone(),
                                        -1,
                                        force,
                                    )
                                    .await?
                                    .len();
                            }
                        }
                    }
                }
                Ok(rollback_count)
            }
            Err(error) => Err(error),
        }
    }

    async fn skip_accumulated_message_detailed(
        &self,
        cluster_name: CheetahString,
        topic: CheetahString,
        consumer_group: CheetahString,
        force: bool,
    ) -> crate::ClientResult<ConsumerOffsetMutationReport> {
        self.mutation_offset_detailed(cluster_name, topic, consumer_group, -1, force)
            .await
    }

    async fn upsert_subscription_group(
        &self,
        broker_addr: CheetahString,
        config: SubscriptionGroupConfig,
    ) -> crate::ClientResult<()> {
        self.mq_client_api()?
            .create_subscription_group(&broker_addr, &config, self.remoting_timeout_millis()?)
            .await
    }

    async fn remove_subscription_group(
        &self,
        broker_addr: CheetahString,
        group_name: CheetahString,
        remove_offset: Option<bool>,
    ) -> crate::ClientResult<()> {
        self.mq_client_api()?
            .delete_subscription_group(
                &broker_addr,
                group_name,
                remove_offset.unwrap_or(false),
                self.remoting_timeout_millis()?,
            )
            .await
    }

    async fn remove_subscription_groups(
        &self,
        broker_addr: CheetahString,
        group_names: Vec<CheetahString>,
        clean_offset: bool,
    ) -> crate::ClientResult<()> {
        self.mq_client_api()?
            .delete_subscription_group_list(&broker_addr, group_names, clean_offset, self.remoting_timeout_millis()?)
            .await
    }

    async fn configure_message_request_mode(
        &self,
        broker_addr: CheetahString,
        topic: CheetahString,
        consumer_group: CheetahString,
        mode: MessageRequestMode,
        pop_work_group_size: i32,
        timeout_millis: u64,
    ) -> crate::ClientResult<()> {
        self.mq_client_api()?
            .set_message_request_mode(
                &broker_addr,
                &topic,
                &consumer_group,
                mode,
                pop_work_group_size,
                timeout_millis,
            )
            .await
    }

    async fn consume_directly(
        &self,
        consumer_group: CheetahString,
        client_id: CheetahString,
        topic: CheetahString,
        message_id: CheetahString,
    ) -> crate::ClientResult<ConsumeMessageDirectlyResult> {
        let (broker_addr, _) = self.view_message_with_broker(topic.clone(), &message_id).await?;
        let header = ConsumeMessageDirectlyResultRequestHeader {
            consumer_group,
            client_id: Some(client_id),
            msg_id: Some(message_id),
            topic: Some(topic),
            ..Default::default()
        };
        self.consume_at_broker(&broker_addr, header).await
    }

    async fn clone_consumer_group_offset(
        &self,
        source_group: CheetahString,
        destination_group: CheetahString,
        topic: CheetahString,
        offline: bool,
    ) -> crate::ClientResult<()> {
        let retry_topic = CheetahString::from_string(mix_all::get_retry_topic(source_group.as_str()));
        let route = MQAdminMutationExt::mutation_topic_route(self, retry_topic.clone())
            .await?
            .ok_or_else(|| mq_client_err!(format!("Topic route not found for retry topic: {retry_topic}")))?;
        let timeout = self.remoting_timeout_millis()?;
        let api = self.mq_client_api()?;
        for broker_data in &route.broker_datas {
            if let Some(addr) = broker_data.select_broker_addr() {
                api.clone_group_offset(
                    &addr,
                    source_group.clone(),
                    destination_group.clone(),
                    topic.clone(),
                    offline,
                    timeout,
                )
                .await?;
            }
        }
        Ok(())
    }

    async fn mutation_cluster_info(&self) -> crate::ClientResult<ClusterInfo> {
        self.mq_client_api()?
            .get_broker_cluster_info(self.remoting_timeout_millis()?)
            .await
    }

    async fn mutation_topic_route(&self, topic: CheetahString) -> crate::ClientResult<Option<TopicRouteData>> {
        self.mq_client_api()?
            .get_topic_route_info_from_name_server(&topic, self.remoting_timeout_millis()?)
            .await
    }

    async fn mutation_topic_config(
        &self,
        broker_addr: CheetahString,
        topic: CheetahString,
    ) -> crate::ClientResult<TopicConfig> {
        self.client_instance
            .as_ref()
            .ok_or(crate::ClientError::not_started())?
            .get_topic_config(&broker_addr, topic, self.remoting_timeout_millis()?)
            .await
    }

    async fn remove_topic_from_brokers(
        &self,
        broker_addrs: HashSet<CheetahString>,
        topic: CheetahString,
    ) -> crate::ClientResult<()> {
        let api = self.mq_client_api()?;
        let timeout = self.remoting_timeout_millis()?;
        for broker_addr in broker_addrs {
            api.delete_topic_in_broker(
                &broker_addr,
                DeleteTopicRequestHeader {
                    topic: topic.clone(),
                    topic_request_header: None,
                },
                timeout,
            )
            .await?;
        }
        Ok(())
    }

    async fn remove_topics_from_broker(
        &self,
        broker_addr: CheetahString,
        topics: Vec<CheetahString>,
    ) -> crate::ClientResult<()> {
        self.mq_client_api()?
            .delete_topic_in_broker_list(&broker_addr, topics, self.remoting_timeout_millis()?)
            .await
    }

    async fn remove_topic_from_name_servers(
        &self,
        namesrv_addrs: HashSet<CheetahString>,
        cluster_name: Option<CheetahString>,
        topic: CheetahString,
    ) -> crate::ClientResult<()> {
        let request_header = DeleteTopicFromNamesrvRequestHeader::new(topic, cluster_name);
        let api = self.mq_client_api()?;
        let timeout = self.remoting_timeout_millis()?;
        for namesrv_addr in namesrv_addrs {
            api.delete_topic_in_nameserver(&namesrv_addr, request_header.clone(), timeout)
                .await?;
        }
        Ok(())
    }

    async fn mutation_name_server_addresses(&self) -> crate::ClientResult<Vec<CheetahString>> {
        Ok(self.mq_client_api()?.get_name_server_address_list().to_vec())
    }

    async fn upsert_order_topic_config(
        &self,
        topic: CheetahString,
        value: CheetahString,
        cluster_wide: bool,
    ) -> crate::ClientResult<()> {
        let api = self.mq_client_api()?;
        let timeout = self.remoting_timeout_millis()?;
        let namespace = CheetahString::from_static_str(NAMESPACE_ORDER_TOPIC_CONFIG);
        if cluster_wide {
            return api.put_kvconfig_value(namespace, topic, value, timeout).await;
        }

        let existing = api
            .get_kvconfig_value(namespace.clone(), topic.clone(), timeout)
            .await?
            .unwrap_or_default();
        api.put_kvconfig_value(
            namespace,
            topic,
            merge_order_conf_entries(existing.as_str(), value.as_str()).into(),
            timeout,
        )
        .await
    }

    async fn mutation_order_topic_config(&self, topic: CheetahString) -> crate::ClientResult<Option<CheetahString>> {
        self.mq_client_api()?
            .get_kvconfig_value(
                CheetahString::from_static_str(NAMESPACE_ORDER_TOPIC_CONFIG),
                topic,
                self.remoting_timeout_millis()?,
            )
            .await
    }

    async fn delete_order_topic_config(&self, topic: CheetahString) -> crate::ClientResult<()> {
        self.mq_client_api()?
            .delete_kvconfig_value(
                CheetahString::from_static_str(NAMESPACE_ORDER_TOPIC_CONFIG),
                topic,
                self.remoting_timeout_millis()?,
            )
            .await
    }

    async fn reset_consumer_offset_legacy(
        &self,
        cluster_name: Option<CheetahString>,
        consumer_group: CheetahString,
        topic: CheetahString,
        timestamp: u64,
        force: bool,
    ) -> crate::ClientResult<Vec<RollbackStats>> {
        let timestamp = timestamp_to_java_long("resetOffsetByTimestampOld", timestamp)?;
        let mut route_topic = topic.clone();
        if !topic.is_empty()
            && (mix_all::is_lmq(Some(topic.as_str()))
                || topic.as_str() == format!("{}wheel_timer", TopicValidator::SYSTEM_TOPIC_PREFIX))
            && cluster_name.as_ref().is_some_and(|name| !name.is_empty())
        {
            if let Some(cluster_name) = cluster_name {
                route_topic = cluster_name;
            }
        }
        let topic_route_data = MQAdminMutationExt::mutation_topic_route(self, route_topic).await?;
        let mut rollback_stats_list = Vec::new();

        if let Some(route_data) = topic_route_data {
            let mut topic_route_map = HashMap::new();
            for queue_data in &route_data.queue_datas {
                topic_route_map.insert(queue_data.broker_name().to_string(), queue_data.clone());
            }
            for broker_data in &route_data.broker_datas {
                if let Some(addr) = broker_data.select_broker_addr() {
                    if let Some(queue_data) = topic_route_map.get(broker_data.broker_name().as_str()) {
                        let mut rollback_stats = self
                            .mutation_reset_offset_on_broker(
                                addr,
                                queue_data,
                                consumer_group.clone(),
                                topic.clone(),
                                timestamp,
                                force,
                            )
                            .await?;
                        rollback_stats_list.append(&mut rollback_stats);
                    }
                }
            }
        }

        Ok(rollback_stats_list)
    }

    async fn view_message_for_mutation(
        &self,
        topic: CheetahString,
        message_id: CheetahString,
    ) -> crate::ClientResult<StoredMessage> {
        self.view_message_with_broker(topic, &message_id)
            .await
            .map(|(_, message)| message)
    }
}

impl crate::admin::MQAdminResolvedMessageMutationExt for DefaultMQAdminExtImpl {
    async fn consume_resolved_message(
        &self,
        request: crate::admin::ResolvedMessageConsumeRequest,
    ) -> crate::ClientResult<ConsumeMessageDirectlyResult> {
        let crate::admin::ResolvedMessageConsumeRequest {
            broker_addr,
            consumer_group,
            client_id,
            message,
        } = request;
        let header = ConsumeMessageDirectlyResultRequestHeader {
            consumer_group,
            client_id,
            msg_id: Some(CheetahString::from_slice(message.offset_msg_id().as_str())),
            topic: Some(message.topic().clone()),
            ..Default::default()
        };
        self.consume_at_broker(&broker_addr, header).await
    }
}

#[cfg(test)]
mod detailed_offset_tests {
    use std::collections::BTreeMap;
    use std::collections::VecDeque;
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::Arc;
    use std::sync::Mutex;
    use std::time::Duration;

    use rocketmq_protocol::code::request_code::RequestCode;
    use rocketmq_protocol::protocol::admin::consume_stats::ConsumeStats;
    use rocketmq_protocol::protocol::admin::offset_wrapper::OffsetWrapper;
    use rocketmq_protocol::protocol::body::connection::Connection;
    use rocketmq_protocol::protocol::body::supervised_mutation::MessageRequestModeMutationResultBody;
    use rocketmq_protocol::protocol::body::supervised_mutation::MutationPersistenceState;
    use rocketmq_protocol::protocol::body::supervised_mutation::SupervisedMessageRequestMode;
    #[cfg(feature = "admin-full")]
    use rocketmq_protocol::protocol::body::user_info::UserInfo;
    use rocketmq_protocol::protocol::header::get_max_offset_response_header::GetMaxOffsetResponseHeader;
    use rocketmq_protocol::protocol::header::namesrv::kv_config_header::GetKVConfigRequestHeader;
    use rocketmq_protocol::protocol::header::namesrv::kv_config_header::GetKVConfigResponseHeader;
    use rocketmq_protocol::protocol::header::query_consumer_offset_response_header::QueryConsumerOffsetResponseHeader;
    use rocketmq_protocol::protocol::header::search_offset_response_header::SearchOffsetResponseHeader;
    use rocketmq_protocol::protocol::RemotingSerializable;
    use rocketmq_protocol::RemotingCommand;
    use rocketmq_runtime::RuntimeContext;
    use rocketmq_runtime::ShutdownDeadline;
    use rocketmq_transport::api::AdmissionController;
    use rocketmq_transport::api::AdmissionLimits;
    use rocketmq_transport::test_support::SessionProcessor;
    use rocketmq_transport::test_support::SessionTransportServer;
    use rocketmq_transport::test_support::SessionTransportServerConfig;

    use crate::admin::default_mq_admin_ext::DefaultMQAdminExt;
    use crate::base::client_config::ClientConfig;
    use crate::factory::mq_client_instance::MQClientInstance;
    use crate::runtime::test_client_runtime;

    use super::*;

    #[derive(Default)]
    struct ScriptedRequestLedger {
        responses: Mutex<HashMap<i32, VecDeque<RemotingCommand>>>,
        delays: Mutex<HashMap<i32, VecDeque<Duration>>>,
        counts: Mutex<HashMap<i32, usize>>,
        kv_reads: Mutex<Vec<(String, String)>>,
        direct_consumes: Mutex<Vec<ConsumeMessageDirectlyResultRequestHeader>>,
        #[cfg(feature = "admin-full")]
        created_user_status: Mutex<Option<CheetahString>>,
    }

    impl ScriptedRequestLedger {
        fn push(&self, code: RequestCode, response: RemotingCommand) {
            self.responses
                .lock()
                .expect("scripted responses")
                .entry(code.to_i32())
                .or_default()
                .push_back(response);
        }

        fn push_delayed(&self, code: RequestCode, delay: Duration, response: RemotingCommand) {
            self.push(code, response);
            self.delays
                .lock()
                .expect("scripted delays")
                .entry(code.to_i32())
                .or_default()
                .push_back(delay);
        }

        fn snapshot(&self) -> HashMap<i32, usize> {
            self.counts.lock().expect("request counts").clone()
        }

        fn kv_reads(&self) -> Vec<(String, String)> {
            self.kv_reads.lock().expect("KV reads").clone()
        }
    }

    impl SessionProcessor for ScriptedRequestLedger {
        fn process(
            &self,
            request: RemotingCommand,
        ) -> Pin<Box<dyn Future<Output = Result<RemotingCommand, rocketmq_error::SharedError>> + Send + '_>> {
            Box::pin(async move {
                if request.code() == RequestCode::GetKvConfig.to_i32() {
                    let header = request.decode_command_custom_header::<GetKVConfigRequestHeader>()?;
                    self.kv_reads
                        .lock()
                        .expect("KV reads")
                        .push((header.namespace.to_string(), header.key.to_string()));
                }
                if request.code() == RequestCode::ConsumeMessageDirectly.to_i32() {
                    self.direct_consumes
                        .lock()
                        .expect("direct consumes")
                        .push(request.decode_command_custom_header()?);
                }
                #[cfg(feature = "admin-full")]
                if request.code() == RequestCode::AuthCreateUser.to_i32() {
                    use rocketmq_protocol::protocol::RemotingDeserializable;

                    let user = UserInfo::decode(request.body().expect("create user body"))?;
                    *self.created_user_status.lock().expect("user status") = user.user_status;
                }
                *self
                    .counts
                    .lock()
                    .expect("request counts")
                    .entry(request.code())
                    .or_default() += 1;
                let delay = self
                    .delays
                    .lock()
                    .expect("scripted delays")
                    .get_mut(&request.code())
                    .and_then(VecDeque::pop_front);
                if let Some(delay) = delay {
                    tokio::time::sleep(delay).await;
                }
                let response = self
                    .responses
                    .lock()
                    .expect("scripted responses")
                    .get_mut(&request.code())
                    .and_then(VecDeque::pop_front)
                    .ok_or_else(|| {
                        ClientError::illegal_argument(format!("unexpected request code {}", request.code()))
                    })?;
                Ok(response.set_opaque(request.opaque()))
            })
        }
    }

    struct ProductionAdminHarness {
        admin: DefaultMQAdminExtImpl,
        facade: DefaultMQAdminExt,
        broker_addr: CheetahString,
        client_instance: Arc<MQClientInstance>,
        client_runtime: Arc<crate::runtime::ClientRuntime>,
        ledger: Arc<ScriptedRequestLedger>,
        server: Arc<SessionTransportServer>,
        server_runtime: RuntimeContext,
    }

    impl ProductionAdminHarness {
        async fn new(scope: &'static str) -> Self {
            Self::with_server_config(scope, SessionTransportServerConfig::loopback()).await
        }

        async fn with_server_config(scope: &'static str, config: SessionTransportServerConfig) -> Self {
            let server_runtime = RuntimeContext::from_current(scope);
            let admission = Arc::new(AdmissionController::new(AdmissionLimits::default()));
            let ledger = Arc::new(ScriptedRequestLedger::default());
            let server = SessionTransportServer::bind(
                server_runtime.service_context("scripted-broker"),
                config,
                Arc::clone(&ledger) as Arc<dyn SessionProcessor>,
                admission,
            )
            .await
            .expect("bind scripted broker");
            let broker_addr = CheetahString::from_string(server.local_addr().to_string());
            server.start().expect("start scripted broker");

            let client_runtime = test_client_runtime(scope);
            let mut client_config = ClientConfig::default();
            client_config.set_vip_channel_enabled(false);
            let client_instance = MQClientInstance::new_arc(
                client_config.clone(),
                0,
                CheetahString::from_string(format!("{scope}-client")),
                None,
                client_runtime.component("instance"),
                client_runtime.telemetry_handle().clone(),
                client_runtime.pool().request_future_holder(),
            );
            client_instance
                .get_mq_client_api_impl()
                .expect("client API")
                .start()
                .await
                .expect("start client API transport");

            let mut admin = DefaultMQAdminExtImpl::new(
                Arc::clone(&client_runtime),
                None,
                Duration::from_secs(5),
                client_config,
                CheetahString::from_string(format!("{scope}-admin")),
            );
            admin.client_instance = Some(Arc::clone(&client_instance));
            let mut facade = DefaultMQAdminExt::with_admin_ext_group_and_timeout(
                Arc::clone(&client_runtime),
                format!("{scope}-facade"),
                Duration::from_secs(5),
            );
            facade.client_config_mut().set_vip_channel_enabled(false);
            facade.inner_mut().client_instance = Some(Arc::clone(&client_instance));

            Self {
                admin,
                facade,
                broker_addr,
                client_instance,
                client_runtime,
                ledger,
                server,
                server_runtime,
            }
        }

        async fn shutdown(self) {
            let Self {
                admin,
                facade,
                client_instance,
                client_runtime,
                server,
                server_runtime,
                ..
            } = self;
            drop((admin, facade));
            client_instance.shutdown().await;
            client_runtime
                .shutdown()
                .await
                .assert_no_task_leak()
                .expect("client runtime tasks drained");
            server
                .shutdown_until(ShutdownDeadline::after(Duration::from_secs(5)))
                .await
                .assert_no_task_leak()
                .expect("scripted broker tasks drained");
            server_runtime
                .shutdown_tasks(Duration::from_secs(5))
                .await
                .assert_no_task_leak()
                .expect("scripted broker runtime tasks drained");
        }
    }

    fn request_delta(before: &HashMap<i32, usize>, after: &HashMap<i32, usize>, code: RequestCode) -> usize {
        after.get(&code.to_i32()).copied().unwrap_or(0) - before.get(&code.to_i32()).copied().unwrap_or(0)
    }

    #[cfg(feature = "admin-full")]
    #[tokio::test]
    async fn admin_copy_user_preserves_disabled_status_on_wire() {
        let harness = ProductionAdminHarness::new("admin-copy-user").await;
        harness.ledger.push(
            RequestCode::AuthCreateUser,
            RemotingCommand::create_success_response_command(),
        );
        let user = UserInfo {
            username: Some("alice".into()),
            password: Some("fixture".into()),
            user_type: Some("Normal".into()),
            user_status: Some("disable".into()),
        };
        let result = harness
            .facade
            .create_user_with_user_info(harness.broker_addr.clone(), user)
            .await;
        let status = harness.ledger.created_user_status.lock().unwrap().clone();
        harness.shutdown().await;
        result.expect("create user");
        assert_eq!(status.as_deref(), Some("disable"));
    }

    #[test]
    fn reset_endpoint_identity_is_local_and_normalizes_authorities() {
        for (left, right) in [
            ("Broker_A.Test.:010911", "broker_a.test:10911"),
            ("[0:0:0:0:0:0:0:1]:10911", "::1:10911"),
            ("[::ffff:127.0.0.1]:10911", "127.0.0.1:10911"),
        ] {
            assert_eq!(reset_endpoint_key(left).unwrap(), reset_endpoint_key(right).unwrap());
        }
        assert_ne!(
            reset_endpoint_key("broker-a:10911"),
            reset_endpoint_key("broker-a:10912")
        );
    }

    #[tokio::test]
    async fn reset_offset_empty_routes_keep_the_existing_mutation_contract() {
        use rocketmq_protocol::protocol::route::route_data_view::BrokerData;

        let harness = ProductionAdminHarness::new("reset-empty-route").await;
        harness
            .client_instance
            .get_mq_client_api_impl()
            .unwrap()
            .update_name_server_address_list_sync(harness.broker_addr.as_str());
        let mut route = TopicRouteData::default();
        route.broker_datas.push(BrokerData::new(
            "east".into(),
            "broker-a".into(),
            HashMap::from([(1, harness.broker_addr.clone())]),
            None,
        ));
        for response in [
            RemotingCommand::create_response_command_with_code(ResponseCode::TopicNotExist),
            RemotingCommand::create_success_response_command().set_body(route.encode_standard_json().unwrap()),
        ] {
            harness.ledger.push(RequestCode::GetRouteinfoByTopic, response);
            let offsets = harness
                .facade
                .reset_consumer_offset(None, "Orders".into(), "billing".into(), 1234, false)
                .await
                .unwrap();
            assert!(offsets.is_empty());
        }
        assert_eq!(
            harness.ledger.snapshot(),
            HashMap::from([(RequestCode::GetRouteinfoByTopic.to_i32(), 2)])
        );
        harness.shutdown().await;
    }

    #[test]
    fn select_consumer_direct_client_id_uses_requested_client_when_present() {
        let consumer_group = CheetahString::from("group-a");
        let requested_client_id = CheetahString::from("client-b");
        let mut consumer_connection = ConsumerConnection::new();
        let mut first = Connection::new();
        first.set_client_id("client-a".into());
        let mut second = Connection::new();
        second.set_client_id(requested_client_id.clone());
        consumer_connection.insert_connection(first);
        consumer_connection.insert_connection(second);

        let client_id =
            select_consumer_direct_client_id(&consumer_group, &consumer_connection, Some(&requested_client_id))
                .expect("requested client should be selected");

        assert_eq!(client_id, requested_client_id);
    }

    #[test]
    fn select_consumer_direct_client_id_returns_first_available_client_when_unspecified() {
        let consumer_group = CheetahString::from("group-a");
        let mut consumer_connection = ConsumerConnection::new();
        let mut only = Connection::new();
        only.set_client_id("client-a".into());
        consumer_connection.insert_connection(only);

        let client_id =
            select_consumer_direct_client_id(&consumer_group, &consumer_connection, Some(&CheetahString::default()))
                .expect("single consumer should be selected");

        assert_eq!(client_id, CheetahString::from("client-a"));
    }

    #[test]
    fn select_consumer_direct_client_id_errors_when_group_is_offline() {
        let consumer_group = CheetahString::from("group-a");
        let consumer_connection = ConsumerConnection::new();

        let error = select_consumer_direct_client_id(&consumer_group, &consumer_connection, None)
            .expect_err("offline group should not resolve a client");

        assert!(error.is(&rocketmq_error::CORE_ARGUMENT_INVALID));
    }

    #[cfg(feature = "admin-full")]
    #[tokio::test]
    async fn physical_message_lookups_reuse_the_ipv6_broker_connection() {
        use crate::admin::{ConsumerAdmin, MQAdminMessageReadExt};

        use rocketmq_model::utils::message_utils::build_message_id_cheetah;

        let config = SessionTransportServerConfig {
            bind_address: "[::1]:0".parse().unwrap(),
            ..SessionTransportServerConfig::loopback()
        };
        let harness = ProductionAdminHarness::with_server_config("ipv6-message-lookup", config).await;
        let message = lookup_message(harness.server.local_addr());
        let message_id = build_message_id_cheetah(message.meta.store_host.into(), message.meta.commit_log_offset);
        let mut bytes = bytes::BytesMut::new();
        rocketmq_protocol::message::frame::encode_frame(&message, &mut bytes).unwrap();
        let body = bytes.freeze();
        for _ in 0..3 {
            harness.ledger.push(
                RequestCode::ViewMessageById,
                RemotingCommand::create_success_response_command().set_body(body.clone()),
            );
        }

        let client = harness
            .client_instance
            .get_mq_client_api_impl()
            .unwrap()
            .get_remoting_client();
        harness
            .facade
            .query_message_metadata_by_id(message_id.clone())
            .await
            .unwrap();
        assert_eq!(client.snapshot().connection_count, 1);
        ConsumerAdmin::query_message(&harness.facade, "cluster".into(), "orders".into(), message_id.clone())
            .await
            .unwrap();
        harness
            .client_instance
            .mq_admin_impl
            .view_message("orders", &message_id)
            .await
            .unwrap();
        assert_eq!(client.snapshot().connection_count, 1);
        harness.shutdown().await;
    }

    #[tokio::test]
    async fn consume_directly_by_id_uses_the_broker_that_served_the_message() {
        assert_direct_consume_by_id(async |admin, message_id| {
            admin
                .consume_directly("group".into(), "selected-client".into(), "orders".into(), message_id)
                .await
        })
        .await;
    }

    #[cfg(feature = "admin-full")]
    #[tokio::test]
    async fn full_admin_direct_consume_by_id_uses_the_broker_that_served_the_message() {
        assert_direct_consume_by_id(async |admin, message_id| {
            crate::admin::ConsumerAdmin::consume_message_directly(
                admin,
                "group".into(),
                "selected-client".into(),
                "orders".into(),
                message_id,
            )
            .await
        })
        .await;
    }

    fn lookup_message(store_host: std::net::SocketAddr) -> StoredMessage {
        StoredMessage {
            topic: "orders".into(),
            body: Some(bytes::Bytes::from_static(b"order")),
            meta: rocketmq_model::message::StoreMeta {
                store_host: store_host.into(),
                commit_log_offset: 7,
                ..Default::default()
            },
            ..Default::default()
        }
    }

    async fn assert_direct_consume_by_id(
        consume: impl AsyncFnOnce(&DefaultMQAdminExt, CheetahString) -> crate::ClientResult<ConsumeMessageDirectlyResult>,
    ) {
        use rocketmq_model::utils::message_utils::build_message_id_cheetah;
        use rocketmq_protocol::protocol::body::cm_result::CMResult;

        let harness = ProductionAdminHarness::new("consume-directly-by-id").await;
        let consumer_socket = tokio::net::TcpSocket::new_v4().unwrap();
        consumer_socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let mut client = Connection::new();
        client.set_client_id("selected-client".into());
        client.set_client_addr(consumer_socket.local_addr().unwrap().to_string().into());
        let mut connection = ConsumerConnection::new();
        connection.insert_connection(client);

        let message = lookup_message(consumer_socket.local_addr().unwrap());
        let message_id = build_message_id_cheetah(harness.server.local_addr(), message.meta.commit_log_offset);
        let mut body = bytes::BytesMut::new();
        rocketmq_protocol::message::frame::encode_frame(&message, &mut body).unwrap();
        harness.ledger.push(
            RequestCode::ViewMessageById,
            RemotingCommand::create_success_response_command().set_body(body.freeze()),
        );
        harness.ledger.push(
            RequestCode::GetConsumerConnectionList,
            RemotingCommand::create_success_response_command().set_body(connection.encode().unwrap()),
        );
        harness.ledger.push(
            RequestCode::ConsumeMessageDirectly,
            RemotingCommand::create_success_response_command().set_body(
                ConsumeMessageDirectlyResult::new(false, true, CMResult::CRSuccess, "processed".into(), 1)
                    .encode()
                    .unwrap(),
            ),
        );
        let before = harness.ledger.snapshot();
        let result = consume(&harness.facade, message_id.clone()).await.unwrap();
        assert_eq!(result.consume_result(), Some(&CMResult::CRSuccess));
        assert_request_delta(
            &before,
            &harness.ledger.snapshot(),
            &[
                (RequestCode::ViewMessageById, 1),
                (RequestCode::GetConsumerConnectionList, 1),
                (RequestCode::ConsumeMessageDirectly, 1),
            ],
        );
        {
            let requests = harness.ledger.direct_consumes.lock().unwrap();
            assert_eq!(requests[0].msg_id.as_ref(), Some(&message_id));
            assert_eq!(requests[0].client_id.as_deref(), Some("selected-client"));
            assert_eq!(requests[0].consumer_group.as_str(), "group");
            assert_eq!(requests[0].topic.as_deref(), Some("orders"));
        }
        harness.shutdown().await;
    }

    #[tokio::test]
    async fn production_resolved_consume_uses_the_verified_broker_and_not_the_consumer_socket() {
        use crate::admin::{MQAdminResolvedMessageMutationExt, ResolvedMessageConsumeRequest};
        use rocketmq_protocol::protocol::body::cm_result::CMResult;

        let harness = ProductionAdminHarness::new("resolved-consume-broker-test").await;
        // This bound, non-listening socket models the Consumer's outbound ephemeral address.
        // It is not an RPC server; attempting to invoke it cannot produce the scripted results.
        let consumer_socket = tokio::net::TcpSocket::new_v4().unwrap();
        consumer_socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let mut client = Connection::new();
        client.set_client_id("selected-client".into());
        client.set_client_addr(consumer_socket.local_addr().unwrap().to_string().into());
        let mut connection = ConsumerConnection::new();
        connection.insert_connection(client);
        let message = || StoredMessage {
            topic: "orders".into(),
            body: Some(bytes::Bytes::from_static(b"transient message")),
            meta: rocketmq_model::message::StoreMeta {
                store_host: rocketmq_model::message::HostAddr::V4([192, 0, 2, 1], 10911),
                commit_log_offset: 1,
                ..Default::default()
            },
            ..Default::default()
        };
        let before = harness.ledger.snapshot();
        for status in [CMResult::CRSuccess, CMResult::CRLater] {
            harness.ledger.push(
                RequestCode::GetConsumerConnectionList,
                RemotingCommand::create_success_response_command().set_body(connection.encode().unwrap()),
            );
            harness.ledger.push(
                RequestCode::ConsumeMessageDirectly,
                RemotingCommand::create_success_response_command().set_body(
                    ConsumeMessageDirectlyResult::new(false, true, status, "consumer result".into(), 1)
                        .encode()
                        .unwrap(),
                ),
            );
            let result = harness
                .facade
                .consume_resolved_message(ResolvedMessageConsumeRequest {
                    broker_addr: harness.broker_addr.clone(),
                    consumer_group: "orders-consumer".into(),
                    client_id: Some("selected-client".into()),
                    message: message(),
                })
                .await
                .unwrap();
            assert_eq!(result.consume_result(), Some(&status));
        }
        assert_request_delta(
            &before,
            &harness.ledger.snapshot(),
            &[
                (RequestCode::GetConsumerConnectionList, 2),
                (RequestCode::ConsumeMessageDirectly, 2),
            ],
        );
        {
            let requests = harness.ledger.direct_consumes.lock().unwrap();
            assert_eq!(requests.len(), 2);
            for request in requests.iter() {
                assert_eq!(request.consumer_group.as_str(), "orders-consumer");
                assert_eq!(request.client_id.as_deref(), Some("selected-client"));
                assert_eq!(request.topic.as_deref(), Some("orders"));
                assert_eq!(request.msg_id.as_deref(), Some("C000020100002A9F0000000000000001"));
            }
        }
        // A caller-selected client must exist at this same Broker before the mutation is sent.
        harness.ledger.push(
            RequestCode::GetConsumerConnectionList,
            RemotingCommand::create_success_response_command().set_body(connection.encode().unwrap()),
        );
        let before_missing = harness.ledger.snapshot();
        assert!(harness
            .facade
            .consume_resolved_message(ResolvedMessageConsumeRequest {
                broker_addr: harness.broker_addr.clone(),
                consumer_group: "orders-consumer".into(),
                client_id: Some("missing-client".into()),
                message: message(),
            })
            .await
            .is_err());
        assert_request_delta(
            &before_missing,
            &harness.ledger.snapshot(),
            &[(RequestCode::GetConsumerConnectionList, 1)],
        );
        harness.shutdown().await;
    }

    fn assert_request_delta(
        before: &HashMap<i32, usize>,
        after: &HashMap<i32, usize>,
        expected: &[(RequestCode, usize)],
    ) {
        let expected = expected
            .iter()
            .map(|(code, count)| (code.to_i32(), *count))
            .collect::<BTreeMap<_, _>>();
        let actual = after
            .iter()
            .filter_map(|(code, count)| {
                let delta = count - before.get(code).copied().unwrap_or(0);
                (delta != 0).then_some((*code, delta))
            })
            .collect::<BTreeMap<_, _>>();
        assert_eq!(actual, expected);
    }

    fn consume_stats_response(rows: Vec<MessageQueue>) -> RemotingCommand {
        let mut stats = ConsumeStats::new();
        for row in rows {
            stats.offset_table.insert(row, OffsetWrapper::new());
        }
        RemotingCommand::create_success_response_command()
            .set_body(stats.encode_java_compatible().expect("consume stats body"))
    }

    fn duplicate_consume_stats_response() -> RemotingCommand {
        let mut stats = ConsumeStats::new();
        stats
            .offset_table
            .insert(MessageQueue::from_parts("orders", "broker-a", 0), OffsetWrapper::new());
        let one = stats.to_java_compatible_json().expect("single row JSON");
        let body = one.strip_prefix("{\"offsetTable\":{").expect("offset table prefix");
        let (entry, suffix) = body.split_once("},\"consumeTps\":").expect("offset table suffix");
        RemotingCommand::create_success_response_command()
            .set_body(format!("{{\"offsetTable\":{{{entry},{entry}}},\"consumeTps\":{suffix}"))
    }

    fn response_with_offset_header(code: ResponseCode, offset: i64) -> RemotingCommand {
        let mut response = RemotingCommand::create_response_command_with_code_and_header(
            code,
            QueryConsumerOffsetResponseHeader { offset: Some(offset) },
        );
        response.make_custom_header_to_net();
        response
    }

    #[tokio::test]
    async fn legacy_offset_reset_only_moves_a_queue_forward_when_forced() {
        let harness = ProductionAdminHarness::new("legacy-queue-reset").await;
        let queue = MessageQueue::from_parts("orders", "broker-a", 0);
        let queue_data = QueueData::new("broker-a".into(), 1, 1, 6, 0);
        #[cfg(feature = "admin-full")]
        let reset_on_broker = DefaultMQAdminExtImpl::reset_offset_by_timestamp_old_on_broker;
        #[cfg(not(feature = "admin-full"))]
        let reset_on_broker = DefaultMQAdminExtImpl::mutation_reset_offset_on_broker;

        for (timestamp, force, lookup) in [
            (-1, false, RequestCode::GetMaxOffset),
            (100, true, RequestCode::SearchOffsetByTimestamp),
        ] {
            harness.ledger.push(
                RequestCode::GetConsumeStats,
                consume_stats_response(vec![queue.clone()]),
            );
            harness
                .ledger
                .push(lookup, response_with_offset_header(ResponseCode::Success, 5));
            if force {
                harness.ledger.push(
                    RequestCode::UpdateConsumerOffset,
                    RemotingCommand::create_success_response_command(),
                );
            }
            let before = harness.ledger.snapshot();
            let stats = reset_on_broker(
                &harness.admin,
                harness.broker_addr.clone(),
                &queue_data,
                "group".into(),
                "orders".into(),
                timestamp,
                force,
            )
            .await
            .unwrap();
            assert_eq!(stats.len(), 1);
            assert_eq!(stats[0].timestamp_offset, 5);
            assert_eq!(stats[0].rollback_offset, if force { 5 } else { 0 });
            assert_eq!(
                request_delta(&before, &harness.ledger.snapshot(), RequestCode::UpdateConsumerOffset),
                usize::from(force)
            );
        }
        harness.shutdown().await;
    }

    fn request_mode_success_response() -> RemotingCommand {
        RemotingCommand::create_success_response_command().set_body(
            MessageRequestModeMutationResultBody {
                applied: true,
                changed: true,
                current: Some(SupervisedMessageRequestMode {
                    mode: "POP".to_owned(),
                    pop_share_queue_num: 4,
                }),
                persistence: MutationPersistenceState::Persisted,
            }
            .encode()
            .expect("request-mode response body"),
        )
    }

    #[tokio::test]
    async fn production_request_mode_uses_the_exact_caller_timeout_on_loopback() {
        let harness = ProductionAdminHarness::new("request-mode-exact-timeout-test").await;
        harness.ledger.push_delayed(
            RequestCode::SetMessageRequestModeCas,
            Duration::from_millis(50),
            request_mode_success_response(),
        );
        let replacement = MutationMessageRequestMode {
            mode: MessageRequestMode::Pop,
            pop_share_queue_num: 4,
        };
        MQAdminMutationExt::replace_message_request_mode_if_current_with_timeout(
            &harness.admin,
            harness.broker_addr.clone(),
            CheetahString::from_static_str("orders"),
            CheetahString::from_static_str("orders-consumer"),
            MutationExpectedMessageRequestMode::Absent,
            replacement,
            1,
        )
        .await
        .expect_err("one millisecond caller timeout must reach remoting");
        tokio::time::sleep(Duration::from_millis(60)).await;

        harness
            .ledger
            .push(RequestCode::SetMessageRequestModeCas, request_mode_success_response());
        let outcome = MQAdminMutationExt::replace_message_request_mode_if_current_with_timeout(
            &harness.admin,
            harness.broker_addr.clone(),
            CheetahString::from_static_str("orders"),
            CheetahString::from_static_str("orders-consumer"),
            MutationExpectedMessageRequestMode::Absent,
            replacement,
            24_000,
        )
        .await
        .expect("bounded caller timeout should permit immediate response");
        assert!(outcome.applied);
        assert!(outcome.changed);
        assert_eq!(outcome.current, Some(replacement));
        harness.shutdown().await;
    }

    #[tokio::test]
    async fn public_admin_facade_delegates_the_exact_request_mode_timeout_on_loopback() {
        let harness = ProductionAdminHarness::new("request-mode-facade-timeout-test").await;
        harness.ledger.push_delayed(
            RequestCode::SetMessageRequestModeCas,
            Duration::from_millis(50),
            request_mode_success_response(),
        );
        let replacement = MutationMessageRequestMode {
            mode: MessageRequestMode::Pop,
            pop_share_queue_num: 4,
        };
        MQAdminMutationExt::replace_message_request_mode_if_current_with_timeout(
            &harness.facade,
            harness.broker_addr.clone(),
            CheetahString::from_static_str("orders"),
            CheetahString::from_static_str("orders-consumer"),
            MutationExpectedMessageRequestMode::Absent,
            replacement,
            1,
        )
        .await
        .expect_err("the public facade must forward the one millisecond timeout");
        tokio::time::sleep(Duration::from_millis(60)).await;

        harness
            .ledger
            .push(RequestCode::SetMessageRequestModeCas, request_mode_success_response());
        let outcome = MQAdminMutationExt::replace_message_request_mode_if_current_with_timeout(
            &harness.facade,
            harness.broker_addr.clone(),
            CheetahString::from_static_str("orders"),
            CheetahString::from_static_str("orders-consumer"),
            MutationExpectedMessageRequestMode::Absent,
            replacement,
            24_000,
        )
        .await
        .expect("the public facade must forward the bounded caller timeout");
        assert!(outcome.applied);
        assert!(outcome.changed);
        assert_eq!(outcome.current, Some(replacement));
        harness.shutdown().await;
    }

    #[cfg(feature = "admin-full")]
    #[tokio::test]
    async fn admin_key_queries_distinguish_total_failure_from_a_miss_or_partial_result() {
        use rocketmq_model::message::{StoredMessage, SystemKey};
        use rocketmq_protocol::message::frame::encode_frame;
        use rocketmq_protocol::protocol::header::query_message_response_header::QueryMessageResponseHeader;
        use rocketmq_protocol::protocol::route::route_data_view::BrokerData;
        use ResponseCode::{QueryNotFound, SystemBusy, SystemError};

        let harness = ProductionAdminHarness::new("admin-key-query").await;
        harness
            .client_instance
            .get_mq_client_api_impl()
            .unwrap()
            .update_name_server_address_list_sync(harness.broker_addr.as_str());
        let addrs = HashMap::from([(0, harness.broker_addr.clone())]);
        let route = TopicRouteData {
            broker_datas: ["east", "west"]
                .map(|name| BrokerData::new("cluster".into(), name.into(), addrs.clone(), None))
                .into(),
            ..Default::default()
        };
        let admin = &harness.facade;
        let ledger = &harness.ledger;
        let respond = |second| {
            ledger.push(
                RequestCode::GetRouteinfoByTopic,
                RemotingCommand::create_success_response_command().set_body(route.encode_standard_json().unwrap()),
            );
            ledger.push(
                RequestCode::QueryMessage,
                RemotingCommand::create_response_command_with_code(SystemError),
            );
            ledger.push(RequestCode::QueryMessage, second);
        };

        respond(RemotingCommand::create_response_command_with_code(SystemBusy));
        let error = admin
            .query_message_by_key(None, "orders".into(), "key".into(), 32, 0, 1000, "K".into(), None)
            .await
            .unwrap_err();
        assert_eq!(error.broker_response_code(), Some(SystemError.to_i32()));

        let query = || admin.query_message_by_unique_key(None, "orders".into(), "id".into(), 32, 1000, 1500);
        respond(RemotingCommand::create_response_command_with_code(QueryNotFound));
        assert!(query().await.unwrap().message_list().is_empty());

        let mut message = StoredMessage {
            topic: "orders".into(),
            body: Some(bytes::Bytes::from_static(b"order")),
            ..Default::default()
        };
        // Ordinary keys can share an index entry with a unique ID or a tag.
        let mut keyed = message.clone();
        keyed.properties.set(SystemKey::Keys, "other U#id T#paid").unwrap();
        keyed.meta.store_timestamp = 1000;
        message.meta.store_timestamp = 1500;
        message.meta.commit_log_offset = 128;
        message.properties.set(SystemKey::UniqueClientMsgId, "id").unwrap();
        message.properties.set(SystemKey::Tags, "paid").unwrap();
        let mut body = bytes::BytesMut::new();
        encode_frame(&keyed, &mut body).unwrap();
        encode_frame(&message, &mut body).unwrap();
        keyed.meta.commit_log_offset = 256;
        keyed.meta.store_timestamp = 999;
        message.meta.commit_log_offset = 384;
        message.meta.store_timestamp = 1501;
        encode_frame(&keyed, &mut body).unwrap();
        encode_frame(&message, &mut body).unwrap();
        let mut found = RemotingCommand::create_success_response_command_with_header(QueryMessageResponseHeader {
            index_last_update_timestamp: 29,
            index_last_update_phyoffset: 0,
        })
        .set_body(body.freeze());
        found.try_make_custom_header_to_net().unwrap();
        respond(found.clone());
        let result = query().await.unwrap();
        assert_eq!(result.index_last_update_timestamp(), 29);
        assert_eq!(result.message_list().len(), 1);
        assert_eq!(
            result.message_list()[0].properties.get(SystemKey::UniqueClientMsgId),
            Some("id")
        );

        for (kind, key, expected_offset) in [("K", "T#paid", 0), ("T", "paid", 128), ("U", "id", 128)] {
            respond(found.clone());
            let result = admin
                .query_message_by_key(None, "orders".into(), key.into(), 32, 1000, 1500, kind.into(), None)
                .await
                .unwrap();
            assert_eq!(result.message_list().len(), 1);
            assert_eq!(result.message_list()[0].meta.commit_log_offset, expected_offset);
        }
        assert_eq!(ledger.snapshot()[&RequestCode::QueryMessage.to_i32()], 12);
        harness.shutdown().await;
    }

    #[cfg(feature = "admin-full")]
    #[tokio::test]
    async fn lite_query_pairs_same_queue_offsets_with_the_broker_that_returned_each_record() {
        use rocketmq_model::message::{StoredMessage, SystemKey};
        use rocketmq_protocol::message::frame::encode_frame;
        use rocketmq_protocol::protocol::header::query_message_response_header::QueryMessageResponseHeader;
        use rocketmq_protocol::protocol::route::route_data_view::BrokerData;

        let east = ProductionAdminHarness::new("query-east").await;
        let west = ProductionAdminHarness::new("query-west").await;
        let consumer = crate::DefaultLitePullConsumer::builder(east.client_runtime.clone())
            .consumer_group("query-source-group")
            .namespace("tenant")
            .name_server_addr(east.broker_addr.clone())
            .build()
            .unwrap();
        consumer.start().await.unwrap();

        let mut route = TopicRouteData::default();
        for (name, harness, payload, timestamp) in [("east", &east, "one", 29), ("west", &west, "two", 17)] {
            route.broker_datas.push(BrokerData::new(
                "cluster".into(),
                name.into(),
                HashMap::from([(0, harness.broker_addr.clone())]),
                None,
            ));
            let mut body = bytes::BytesMut::new();
            for key in ["sought", "index-collision"] {
                let mut message = StoredMessage {
                    topic: "tenant%orders".into(),
                    body: Some(bytes::Bytes::from_static(payload.as_bytes())),
                    ..Default::default()
                };
                message.meta.queue_id = 3;
                message.meta.queue_offset = 7;
                message.properties.set(SystemKey::Keys, key).unwrap();
                encode_frame(&message, &mut body).unwrap();
            }
            let mut response =
                RemotingCommand::create_success_response_command_with_header(QueryMessageResponseHeader {
                    index_last_update_timestamp: timestamp,
                    index_last_update_phyoffset: 0,
                })
                .set_body(body.freeze());
            response.try_make_custom_header_to_net().unwrap();
            harness.ledger.push(RequestCode::QueryMessage, response);
        }
        east.ledger.push(
            RequestCode::GetRouteinfoByTopic,
            RemotingCommand::create_success_response_command().set_body(route.encode_standard_json().unwrap()),
        );
        let result = consumer
            .query_message_with_queues("orders", "sought", 16, 0, i64::MAX as u64)
            .await;
        consumer.shutdown().await;
        west.shutdown().await;
        east.shutdown().await;

        let result = result.unwrap();
        assert_eq!(result.index_last_update_timestamp(), 29);
        assert_eq!(result.message_list().len(), 2);
        let actual: HashSet<_> = result
            .message_list()
            .iter()
            .map(|(queue, message)| {
                assert_eq!(queue.topic().as_str(), "orders");
                assert_eq!(message.topic(), queue.topic());
                assert_eq!(queue.queue_id(), 3);
                assert_eq!(message.queue_offset(), 7);
                (queue.broker_name().as_str(), message.body.as_deref().unwrap())
            })
            .collect();
        assert_eq!(
            actual,
            HashSet::from([("east", b"one".as_slice()), ("west", b"two".as_slice())])
        );
    }

    #[cfg(feature = "admin-full")]
    #[tokio::test]
    async fn topic_stats_sum_put_tps_across_routed_brokers() {
        use crate::admin::TopicAdmin;
        use rocketmq_protocol::protocol::admin::topic_stats_table::TopicStatsTable;
        use rocketmq_protocol::protocol::route::route_data_view::BrokerData;

        let east = ProductionAdminHarness::new("stats-east").await;
        let west = ProductionAdminHarness::new("stats-west").await;
        east.client_instance
            .get_mq_client_api_impl()
            .unwrap()
            .update_name_server_address_list_sync(east.broker_addr.as_str());

        let mut route = TopicRouteData::default();
        for (name, harness, tps) in [("east", &east, 1.5), ("west", &west, 2.25)] {
            route.broker_datas.push(BrokerData::new(
                "cluster".into(),
                name.into(),
                HashMap::from([(0, harness.broker_addr.clone())]),
                None,
            ));
            let mut stats = TopicStatsTable::new();
            stats.set_topic_put_tps(tps);
            stats
                .get_offset_table_mut()
                .insert(MessageQueue::from_parts("orders", name, 0), TopicOffset::new());
            harness.ledger.push(
                RequestCode::GetTopicStatsInfo,
                RemotingCommand::create_success_response_command().set_body(stats.encode().unwrap()),
            );
        }
        east.ledger.push(
            RequestCode::GetRouteinfoByTopic,
            RemotingCommand::create_success_response_command().set_body(route.encode_standard_json().unwrap()),
        );

        let stats = east.facade.examine_topic_stats("orders".into(), None).await;
        west.shutdown().await;
        east.shutdown().await;

        let stats = stats.unwrap();
        assert_eq!(stats.get_offset_table().len(), 2);
        assert_eq!(stats.get_topic_put_tps(), 3.75);
    }

    #[cfg(feature = "admin-full")]
    #[tokio::test]
    async fn topic_cluster_list_includes_every_routed_cluster() {
        use crate::admin::TopicAdmin;
        use rocketmq_protocol::protocol::route::route_data_view::BrokerData;

        let harness = ProductionAdminHarness::new("topic-cluster-list").await;
        harness
            .client_instance
            .get_mq_client_api_impl()
            .unwrap()
            .update_name_server_address_list_sync(harness.broker_addr.as_str());
        let clusters = ClusterInfo::new(
            None,
            Some(HashMap::from([
                ("east".into(), HashSet::from(["broker-a".into()])),
                ("west".into(), HashSet::from(["broker-b".into()])),
                ("unrelated".into(), HashSet::from(["broker-c".into()])),
            ])),
        );
        let route = TopicRouteData {
            broker_datas: vec![
                BrokerData::new("east".into(), "broker-a".into(), HashMap::new(), None),
                BrokerData::new("west".into(), "broker-b".into(), HashMap::new(), None),
            ],
            ..Default::default()
        };
        harness.ledger.push(
            RequestCode::GetBrokerClusterInfo,
            RemotingCommand::create_success_response_command().set_body(clusters.encode().unwrap()),
        );
        harness.ledger.push(
            RequestCode::GetRouteinfoByTopic,
            RemotingCommand::create_success_response_command().set_body(route.encode_standard_json().unwrap()),
        );
        let clusters = harness.facade.get_topic_cluster_list("orders".into()).await.unwrap();
        assert_eq!(clusters, HashSet::from(["east".into(), "west".into()]));
        harness.shutdown().await;
    }

    #[tokio::test]
    async fn production_admin_reads_the_exact_order_topic_value_without_merging() {
        let harness = ProductionAdminHarness::new("order-topic-exact-read-test").await;
        harness
            .client_instance
            .get_mq_client_api_impl()
            .expect("client API")
            .update_name_server_address_list_sync(harness.broker_addr.as_str());
        let exact = "broker-a:8;broker-z:4";
        let mut found = RemotingCommand::create_response_command_with_code_and_header(
            ResponseCode::Success,
            GetKVConfigResponseHeader::new(Some(exact.into())),
        );
        found.make_custom_header_to_net();
        harness.ledger.push(RequestCode::GetKvConfig, found);
        let before = harness.ledger.snapshot();
        let value =
            MQAdminMutationExt::mutation_order_topic_config(&harness.admin, CheetahString::from_static_str("orders"))
                .await
                .expect("exact order Topic read");
        assert_eq!(value.as_deref(), Some(exact));
        let after = harness.ledger.snapshot();
        assert_request_delta(&before, &after, &[(RequestCode::GetKvConfig, 1)]);
        assert_eq!(
            harness.ledger.kv_reads(),
            vec![(NAMESPACE_ORDER_TOPIC_CONFIG.to_owned(), "orders".to_owned())]
        );

        harness.ledger.push(
            RequestCode::GetKvConfig,
            RemotingCommand::create_response_command_with_code(ResponseCode::QueryNotFound),
        );
        let missing =
            MQAdminMutationExt::mutation_order_topic_config(&harness.admin, CheetahString::from_static_str("missing"))
                .await
                .expect("missing exact order Topic read");
        assert_eq!(missing, None);
        assert_eq!(
            harness.ledger.kv_reads(),
            vec![
                (NAMESPACE_ORDER_TOPIC_CONFIG.to_owned(), "orders".to_owned()),
                (NAMESPACE_ORDER_TOPIC_CONFIG.to_owned(), "missing".to_owned()),
            ]
        );
        harness.shutdown().await;
    }

    #[tokio::test]
    async fn production_admin_preview_stops_after_real_remoting_rejects_consume_stats() {
        let harness = ProductionAdminHarness::new("supervised-preview-wire-test").await;
        let cases = [
            (
                "wrong topic",
                consume_stats_response(vec![MessageQueue::from_parts("wrong-topic", "broker-a", 0)]),
                1,
            ),
            (
                "wrong broker",
                consume_stats_response(vec![MessageQueue::from_parts("orders", "wrong-broker", 0)]),
                1,
            ),
            (
                "wrong queue id",
                consume_stats_response(vec![MessageQueue::from_parts("orders", "broker-a", 1)]),
                1,
            ),
            ("duplicate queue", duplicate_consume_stats_response(), 1),
            (
                "queue gap",
                consume_stats_response(vec![MessageQueue::from_parts("orders", "broker-a", 0)]),
                2,
            ),
            (
                "oversized body",
                RemotingCommand::create_success_response_command().set_body(vec![b' '; 1024 * 1024 + 1]),
                1,
            ),
        ];

        for (label, response, read_queue_nums) in cases {
            harness.ledger.push(RequestCode::GetConsumeStats, response);
            let before = harness.ledger.snapshot();
            let error = MQAdminMutationExt::preview_consumer_offset_reset_on_broker(
                &harness.admin,
                harness.broker_addr.clone(),
                CheetahString::from_static_str("broker-a"),
                read_queue_nums,
                CheetahString::from_static_str("orders-consumer"),
                CheetahString::from_static_str("orders"),
                123,
            )
            .await
            .expect_err(label);
            let rendered = error.to_string();
            assert!(!rendered.contains("wrong-topic"));
            assert!(!rendered.contains("wrong-broker"));
            let after = harness.ledger.snapshot();
            assert_request_delta(&before, &after, &[(RequestCode::GetConsumeStats, 1)]);
            assert_eq!(request_delta(&before, &after, RequestCode::GetTopicStatsInfo), 0);
            assert_eq!(request_delta(&before, &after, RequestCode::SearchOffsetByTimestamp), 0);
            assert_eq!(request_delta(&before, &after, RequestCode::GetMaxOffset), 0);
            assert_eq!(
                request_delta(&before, &after, RequestCode::UpdateConsumerOffsetConditional),
                0
            );
            assert_eq!(request_delta(&before, &after, RequestCode::QueryConsumerOffset), 0);
        }

        harness.ledger.push(
            RequestCode::GetConsumeStats,
            consume_stats_response(vec![MessageQueue::from_parts("orders", "broker-a", 0)]),
        );
        let mut search =
            RemotingCommand::create_success_response_command_with_header(SearchOffsetResponseHeader { offset: 5 });
        search.make_custom_header_to_net();
        harness.ledger.push(RequestCode::SearchOffsetByTimestamp, search);
        let before = harness.ledger.snapshot();
        let preview = MQAdminMutationExt::preview_consumer_offset_reset_on_broker(
            &harness.admin,
            harness.broker_addr.clone(),
            CheetahString::from_static_str("broker-a"),
            1,
            CheetahString::from_static_str("orders-consumer"),
            CheetahString::from_static_str("orders"),
            123,
        )
        .await
        .expect("valid search-offset preview");
        assert_eq!(preview.len(), 1);
        assert_eq!(preview[0].planned_offset, 5);
        let after = harness.ledger.snapshot();
        assert_request_delta(
            &before,
            &after,
            &[
                (RequestCode::GetConsumeStats, 1),
                (RequestCode::SearchOffsetByTimestamp, 1),
            ],
        );

        harness.ledger.push(
            RequestCode::GetConsumeStats,
            consume_stats_response(vec![MessageQueue::from_parts("orders", "broker-a", 0)]),
        );
        let mut maximum =
            RemotingCommand::create_success_response_command_with_header(GetMaxOffsetResponseHeader { offset: 9 });
        maximum.make_custom_header_to_net();
        harness.ledger.push(RequestCode::GetMaxOffset, maximum);
        let before = harness.ledger.snapshot();
        let preview = MQAdminMutationExt::preview_consumer_offset_reset_on_broker(
            &harness.admin,
            harness.broker_addr.clone(),
            CheetahString::from_static_str("broker-a"),
            1,
            CheetahString::from_static_str("orders-consumer"),
            CheetahString::from_static_str("orders"),
            -1,
        )
        .await
        .expect("valid max-offset preview");
        assert_eq!(preview[0].planned_offset, 9);
        let after = harness.ledger.snapshot();
        assert_request_delta(
            &before,
            &after,
            &[(RequestCode::GetConsumeStats, 1), (RequestCode::GetMaxOffset, 1)],
        );

        harness.shutdown().await;
    }

    #[tokio::test]
    async fn production_admin_conditional_offset_rejects_invalid_real_remoting_responses_before_verify() {
        let harness = ProductionAdminHarness::new("conditional-offset-wire-test").await;
        let invalid = [
            response_with_offset_header(ResponseCode::SystemError, 3).set_remark("accessKey=secret at 10.0.0.9:10911"),
            RemotingCommand::create_success_response_command(),
            response_with_offset_header(ResponseCode::Success, 4),
            response_with_offset_header(ResponseCode::InvalidParameter, 7),
            response_with_offset_header(ResponseCode::Success, -2),
        ];

        for response in invalid {
            harness
                .ledger
                .push(RequestCode::UpdateConsumerOffsetConditional, response);
            let before = harness.ledger.snapshot();
            let error = MQAdminMutationExt::reset_consumer_offset_if_current(
                &harness.admin,
                harness.broker_addr.clone(),
                CheetahString::from_static_str("orders-consumer"),
                CheetahString::from_static_str("orders"),
                0,
                7,
                3,
            )
            .await
            .expect_err("invalid conditional response");
            let rendered = error.to_string();
            assert!(!rendered.contains("secret"));
            assert!(!rendered.contains("10.0.0.9"));
            let after = harness.ledger.snapshot();
            assert_request_delta(&before, &after, &[(RequestCode::UpdateConsumerOffsetConditional, 1)]);
            assert_eq!(request_delta(&before, &after, RequestCode::QueryConsumerOffset), 0);
        }

        harness.ledger.push(
            RequestCode::UpdateConsumerOffsetConditional,
            response_with_offset_header(ResponseCode::Success, 3),
        );
        let before = harness.ledger.snapshot();
        let outcome = MQAdminMutationExt::reset_consumer_offset_if_current(
            &harness.admin,
            harness.broker_addr.clone(),
            CheetahString::from_static_str("orders-consumer"),
            CheetahString::from_static_str("orders"),
            0,
            7,
            3,
        )
        .await
        .expect("valid conditional response");
        assert!(outcome.applied);
        assert_eq!(outcome.actual_offset, 3);
        let after = harness.ledger.snapshot();
        assert_request_delta(&before, &after, &[(RequestCode::UpdateConsumerOffsetConditional, 1)]);

        harness.shutdown().await;
    }

    #[test]
    fn detailed_offset_outcomes_retain_applied_and_failed_queue_targets_in_order() {
        let unavailable = ClientError::illegal_argument("safe test failure");
        let outcomes = [
            applied_offset("broker-a", 0, 41),
            offset_failure("broker-a", Some(1), &unavailable),
            invalid_offset("broker-b", 2),
        ];

        assert!(outcomes[0].applied);
        assert_eq!(outcomes[0].offset, Some(41));
        assert_eq!(outcomes[0].queue_id, Some(0));
        assert!(!outcomes[1].applied);
        assert_eq!(outcomes[1].queue_id, Some(1));
        assert_eq!(outcomes[1].failure, Some(TopicOffsetMutationFailureCode::Unavailable));
        assert!(!outcomes[2].applied);
        assert_eq!(outcomes[2].queue_id, Some(2));
        assert_eq!(outcomes[2].failure, Some(TopicOffsetMutationFailureCode::InvalidData));
        assert!(!outcomes[2].retryable);
    }
}
