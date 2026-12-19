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

//! All immutable arguments form the lookup key. Include optional/default
//! methods too, so calls never fall back to the trait's stub implementation.
//! The batched lag read separately accounts for its mutable budget.

macro_rules! read_methods {
    ($implement:ident) => {
        $implement! {
            broker::BrokerQueryAdmin {
                query_health_inventory(cluster: &'a str) -> Vec<broker::HealthBroker>;
                query_health_runtime(instance: &'a broker::HealthInstance) -> broker::HealthRuntime;
                query_health_config(instance: &'a broker::HealthInstance) -> rocketmq_admin_core::core::diagnosis::broker::Config;
                query_health_ha(cluster: &'a str, broker: &'a broker::HealthBroker) -> infrastructure_observation::BrokerHaObservation;
                query_slow_consumer_protection_pinned(
                    masters: &'a Masters
                ) -> AdminQueryResult<BTreeMap<String, Option<bool>>>;
                query_broker_runtime_pinned(masters: &'a Masters) -> AdminQueryResult<Vec<broker::BrokerRuntimeRow>>;
                list_brokers(request: &'a broker::ListBrokersRequest) -> broker::ListBrokersResult;
                list_brokers_with_evidence(
                    request: &'a broker::ListBrokersRequest
                ) -> AdminQueryResult<broker::ListBrokersResult>;
                probe_broker_runtime(
                    request: &'a broker::ProbeBrokerRuntimeRequest
                ) -> AdminQueryResult<broker::ProbeBrokerRuntimeResult>;
                probe_broker_runtime_target(
                    request: &'a broker::ProbeBrokerRuntimeTargetRequest
                ) -> broker::BrokerRuntimeTargetStatus;
                query_broker_diagnostics(
                    request: &'a broker::QueryBrokerDiagnosticsRequest
                ) -> broker::QueryBrokerDiagnosticsResult;
                query_broker_diagnostics_target_with_evidence(
                    request: &'a broker::QueryBrokerDiagnosticsTargetRequest
                ) -> AdminQueryResult<broker::QueryBrokerDiagnosticsResult>;
                query_allowlisted_config(
                    request: &'a broker::QueryBrokerAllowlistedConfigRequest
                ) -> broker::BrokerAllowlistedConfig;
                query_allowlisted_config_target_with_evidence(
                    request: &'a broker::QueryBrokerAllowlistedConfigTargetRequest
                ) -> AdminQueryResult<Vec<broker::BrokerAllowlistedConfigTarget>>;
                query_log_filter_state(
                    request: &'a broker::QueryBrokerLogFilterStateRequest
                ) -> broker::BrokerLogFilterState;
                query_log_filter_state_target_with_evidence(
                    request: &'a broker::QueryBrokerLogFilterStateTargetRequest
                ) -> AdminQueryResult<Vec<broker::BrokerLogFilterStateTarget>>;
            }
            client_connection::ClientConnectionQueryAdmin {
                query_consumer_connections_pinned(
                    request: &'a client_connection::QueryConsumerConnectionsRequest,
                    masters: &'a Masters
                ) -> AdminQueryResult<client_connection::PinnedConsumerConnections>;
                query_consumer_connections(
                    request: &'a client_connection::QueryConsumerConnectionsRequest
                ) -> client_connection::QueryConsumerConnectionsResult;
                query_consumer_connections_with_evidence(
                    request: &'a client_connection::QueryConsumerConnectionsRequest
                ) -> AdminQueryResult<client_connection::QueryConsumerConnectionsResult>;
                list_producer_connections(
                    request: &'a client_connection::ListProducerConnectionsRequest
                ) -> client_connection::ListProducerConnectionsResult;
                list_producer_connections_with_evidence(
                    request: &'a client_connection::ListProducerConnectionsRequest
                ) -> AdminQueryResult<client_connection::ListProducerConnectionsResult>;
                query_topic_producer_connections(
                    request: &'a client_connection::QueryTopicProducerConnectionsRequest
                ) -> client_connection::QueryTopicProducerConnectionsResult;
                query_topic_producer_connections_with_evidence(
                    request: &'a client_connection::QueryTopicProducerConnectionsRequest
                ) -> AdminQueryResult<client_connection::QueryTopicProducerConnectionsResult>;
            }
            config_state::ConfigStateQueryAdmin {
                query_topic_config_state(
                    request: &'a config_state::TopicConfigStateRequest
                ) -> AdminQueryResult<config_state::TopicConfigStateResult>;
                query_consumer_group_config_state(
                    request: &'a config_state::ConsumerGroupConfigStateRequest
                ) -> AdminQueryResult<config_state::ConsumerGroupConfigStateResult>;
                get_all_subscription_group(masters: &'a Masters) -> AdminQueryResult<consumer::GroupConfigTables>;
            }
            consumer::ConsumerQueryAdmin {
                cluster_consumer_inventory(cluster: &'a str) -> consumer::ClusterConsumerInventory;
                query_config_cas_state(
                    request: &'a consumer::QuerySubscriptionGroupConfigCasRequest
                ) -> consumer::SubscriptionGroupConfigCasState;
                list_consumer_groups(
                    request: &'a consumer::ListConsumerGroupsRequest
                ) -> consumer::ListConsumerGroupsResult;
                query_consumer_lag(
                    request: &'a consumer::QueryConsumerLagRequest
                ) -> consumer::QueryConsumerLagResult;
                list_consumer_groups_with_evidence(
                    request: &'a consumer::ListConsumerGroupsRequest
                ) -> AdminQueryResult<consumer::ListConsumerGroupsResult>;
                list_consumer_group_inventory_with_evidence(
                    request: &'a consumer::ListConsumerGroupsRequest
                ) -> AdminQueryResult<consumer::ConsumerGroupInventoryResult>;
                enrich_consumer_groups_exact_with_evidence(
                    request: &'a consumer::ExactConsumerGroupEnrichmentRequest
                ) -> AdminQueryResult<consumer::ListConsumerGroupsResult>;
                query_consumer_lag_with_evidence(
                    request: &'a consumer::QueryConsumerLagRequest
                ) -> AdminQueryResult<consumer::QueryConsumerLagResult>;
                query_consumer_lag_pinned(
                    request: &'a consumer::QueryConsumerLagRequest,
                    masters: &'a Masters
                ) -> AdminQueryResult<BTreeMap<String, consumer::QueryConsumerLagResult>>;
                query_dashboard_consumer_groups(
                    request: &'a consumer::DashboardConsumerGroupListRequest
                ) -> consumer::DashboardConsumerGroupListResult;
                query_dashboard_consumer_connection(
                    request: &'a consumer::DashboardConsumerConnectionRequest
                ) -> consumer::DashboardConsumerConnection;
                query_dashboard_consumer_progress(
                    request: &'a consumer::DashboardConsumerProgressRequest
                ) -> consumer::DashboardConsumerProgress;
                query_dashboard_consumer_config(
                    request: &'a consumer::DashboardConsumerConfigRequest
                ) -> consumer::DashboardConsumerConfig;
            }
            consumer_observation::ConsumerObservationQueryAdmin {
                query_consumer_group_details(
                    request: &'a consumer_observation::QueryConsumerGroupDetailsRequest
                ) -> AdminQueryResult<consumer_observation::QueryConsumerGroupDetailsResult>;
                query_group_enablement_pinned(
                    request: &'a consumer_observation::QueryConsumerGroupDetailsRequest,
                    masters: &'a Masters
                ) -> AdminQueryResult<BTreeMap<String, Option<bool>>>;
                query_group_connections_pinned(
                    request: &'a consumer_observation::QueryConsumerGroupDetailsRequest,
                    masters: &'a Masters
                ) -> AdminQueryResult<BTreeMap<String, consumer_observation::ConsumerConnectionSummary>>;
                query_consumer_progress(
                    request: &'a consumer_observation::QueryConsumerProgressRequest
                ) -> AdminQueryResult<consumer_observation::QueryConsumerProgressResult>;
                query_pinned_consumer_progress(
                    request: &'a consumer_observation::QueryConsumerProgressRequest,
                    masters: &'a Masters
                ) -> AdminQueryResult<consumer_observation::QueryConsumerProgressResult>;
            }
            consumer_runtime::ConsumerRuntimeQueryAdmin {
                query_consumer_client_runtime_pinned(
                    request: &'a consumer_runtime::QueryConsumerClientRuntimeRequest,
                    masters: &'a Masters
                ) -> consumer_runtime::ConsumerClientRuntime;
                query_consumer_client_runtime(
                    request: &'a consumer_runtime::QueryConsumerClientRuntimeRequest
                ) -> consumer_runtime::ConsumerClientRuntime;
            }
            infrastructure_observation::InfrastructureObservationQueryAdmin {
                query_ha_pinned(masters: &'a Masters) -> AdminQueryResult<BTreeMap<String, bool>>;
                query_ha_status(
                    request: &'a infrastructure_observation::QueryHaStatusRequest
                ) -> AdminQueryResult<infrastructure_observation::QueryHaStatusResult>;
                query_controller_metadata(
                    request: &'a infrastructure_observation::QueryControllerMetadataRequest
                ) -> AdminQueryResult<infrastructure_observation::QueryControllerMetadataResult>;
                query_nameserver_config_summary(
                    request: &'a infrastructure_observation::QueryNameserverConfigSummaryRequest
                ) -> AdminQueryResult<infrastructure_observation::QueryNameserverConfigSummaryResult>;
            }
            lite::LiteBrokerQueryAdmin {
                query_lite_broker_info(request: &'a lite::LiteBrokerQueryRequest) -> lite::LiteBrokerObservation;
            }
            message::MessageMetadataQueryAdmin {
                query_message_metadata(request: &'a message::MessageMetadataRequest) -> message::MessageMetadata;
                query_message_metadata_pinned(
                    request: &'a message::MessageMetadataRequest,
                    masters: &'a Masters
                ) -> message::MessageMetadata;
                query_queue_message_metadata(
                    queue: &'a queue::QueueRef,
                    offset: i64,
                    masters: &'a Masters
                ) -> Option<message::MessageMetadata>;
            }
            message_index::MessageIndexQueryAdmin {
                find_messages_by_key(
                    request: &'a message_index::FindMessagesByKeyRequest
                ) -> message_index::FindMessagesByKeyResult;
                query_message_trace(
                    request: &'a message_index::QueryMessageTraceRequest
                ) -> message_index::MessageTraceResult;
            }
            proxy::ProxyQueryAdmin {
                query_drain_state(request: &'a proxy::QueryProxyDrainStateRequest) -> proxy::ProxyDrainState;
            }
            security::AclUserQueryAdmin {
                query_acl_users(request: &'a security::AclUserQueryRequest) -> security::AclUserQueryResult;
            }
            topic::TopicQueryAdmin {
                get_all_topic_config(masters: &'a Masters) -> AdminQueryResult<topic::TopicConfigTables>;
                list_topics(request: &'a topic::ListTopicsRequest) -> topic::ListTopicsResult;
                get_topic_route(request: &'a topic::GetTopicRouteRequest) -> Option<topic::TopicRoute>;
                get_topic_catalog(request: &'a topic::TopicCatalogRequest) -> topic::TopicCatalog;
                get_topic_current_stats() -> topic::TopicCurrentStats;
                get_topic_stats(topic: &'a str) -> topic::TopicStats;
                get_topic_config(request: &'a topic::GetTopicConfigRequest) -> topic::TopicConfigDetail;
                query_config_cas_state(request: &'a topic::QueryTopicConfigCasRequest) -> topic::TopicConfigCasState;
                get_topic_consumer_groups(topic: &'a str) -> topic::TopicConsumerGroups;
                get_topic_consumers(topic: &'a str) -> topic::TopicConsumers;
            }
            topic::TopicInventoryAdmin {
                get_topic_inventory(request: &'a topic::TopicInventoryRequest) -> topic::TopicInventoryResult;
            }
            topic_observation::TopicSubscriberQueryAdmin {
                query_topic_subscribers_pinned(
                    request: &'a topic_observation::QueryTopicSubscribersRequest,
                    masters: &'a Masters
                ) -> AdminQueryResult<topic_observation::QueryTopicSubscribersResult>;
                query_topic_subscribers(
                    request: &'a topic_observation::QueryTopicSubscribersRequest
                ) -> AdminQueryResult<topic_observation::QueryTopicSubscribersResult>;
            }
            topic_observation::TopicObservationQueryAdmin {
                query_topic_stats_pinned(
                    request: &'a topic_observation::QueryTopicStatsRequest,
                    masters: &'a Masters
                ) -> AdminQueryResult<topic_observation::QueryTopicStatsResult>;
                query_topic_stats(
                    request: &'a topic_observation::QueryTopicStatsRequest
                ) -> AdminQueryResult<topic_observation::QueryTopicStatsResult>;
                query_topic_config(
                    request: &'a topic_observation::QueryTopicConfigRequest
                ) -> AdminQueryResult<topic_observation::QueryTopicConfigResult>;
            }
        }
    };
}

pub(super) use read_methods;
