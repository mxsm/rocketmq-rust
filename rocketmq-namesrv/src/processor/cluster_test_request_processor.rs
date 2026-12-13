// Copyright 2023 The RocketMQ Rust Authors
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

use cheetah_string::CheetahString;
use rocketmq_protocol::code::request_code::RequestCode;
use rocketmq_protocol::code::response_code::ResponseCode;
use rocketmq_protocol::protocol::header::client_request_header::GetRouteInfoRequestHeader;
use rocketmq_protocol::protocol::remoting_command::RemotingCommand;
use rocketmq_protocol::protocol::remoting_command_defaults::RemotingCommandFactory;
use rocketmq_transport::api::RemotingRequest;
use rocketmq_transport::api::RequestProcessor;
use rocketmq_transport::api::ResponseAction;
use tracing::debug;
use tracing::info;

use crate::bootstrap::NameServerRuntimeHandle;
use crate::processor::client_request_processor::encode_topic_route_response_for_zone;
use crate::processor::client_request_processor::topic_route_not_found_response;
use crate::processor::NAMESPACE_ORDER_TOPIC_CONFIG;
use crate::route::route_info_manager::TopicRouteLookupStatus;
use crate::route::zone_filter::filter_route_by_zone;
use crate::route::zone_filter::ZoneRequest;
use crate::route::zone_filter::TYPED_ZONE_ROUTE_ENABLED;
use crate::route::zone_filter::TYPED_ZONE_ROUTE_MARKER;
use crate::route::zone_filter::TYPED_ZONE_ROUTE_SHADOW;

mod lookup_cache;
mod route_lookup;

pub(crate) use route_lookup::ClusterTestRouteLookup;
pub(crate) use route_lookup::ClusterTestTopicRouteResolution;
pub(crate) use route_lookup::TransportClusterTestRouteLookup;

pub struct ClusterTestRequestProcessor {
    name_server_runtime_handle: NameServerRuntimeHandle,
    command_factory: RemotingCommandFactory,
}

impl ClusterTestRequestProcessor {
    pub(crate) fn new(name_server_runtime_handle: NameServerRuntimeHandle) -> Self {
        let command_factory = name_server_runtime_handle.remoting_command_factory();
        Self {
            name_server_runtime_handle,
            command_factory,
        }
    }

    async fn get_route_info_by_topic(
        &self,
        request: &mut RemotingCommand,
    ) -> crate::NameServerResult<Option<RemotingCommand>> {
        let request_header = request
            .decode_command_custom_header::<GetRouteInfoRequestHeader>()
            .map_err(crate::namesrv_error::from_error)?;
        let route_config = self.name_server_runtime_handle.name_server_config();

        let mut topic_route_data = match self
            .name_server_runtime_handle
            .route_info_manager()
            .pickup_topic_route_data(request_header.topic.as_ref())
        {
            Ok(TopicRouteLookupStatus::Found(route_data)) => Some(route_data),
            Ok(TopicRouteLookupStatus::NotFound) => None,
            Err(error) => return Err(error),
        };

        if let Some(route_data) = topic_route_data.as_mut() {
            route_data.order_topic_conf = self.name_server_runtime_handle.kvconfig_manager().get_kvconfig(
                &CheetahString::from_static_str(NAMESPACE_ORDER_TOPIC_CONFIG),
                &request_header.topic,
            );
        } else if let Some(cluster_test_route_lookup) = self.name_server_runtime_handle.cluster_test_route_lookup() {
            match cluster_test_route_lookup
                .lookup_topic_route(&request_header.topic)
                .await
            {
                Ok(ClusterTestTopicRouteResolution::Found(route_data)) => {
                    topic_route_data = Some(route_data);
                }
                Ok(ClusterTestTopicRouteResolution::NotFound | ClusterTestTopicRouteResolution::Unavailable) => {}
                Err(error) => {
                    info!(
                        product_env = %route_config.product_env_name,
                        error_code = %error.descriptor().code(),
                        "product environment route lookup failed"
                    );
                }
            }
        }

        if let Some(topic_route_data) = topic_route_data {
            let zone_request = ZoneRequest::from_command(request);
            let zone_filtered = zone_request.is_enabled();
            let force_java_zone_legacy_json = route_config.namesrv_typed_zone_route_enable && zone_filtered;
            let filtered_route;
            let topic_route_data = if zone_filtered {
                request.add_ext_field(TYPED_ZONE_ROUTE_MARKER, TYPED_ZONE_ROUTE_ENABLED);
                filtered_route = filter_route_by_zone(&topic_route_data, &zone_request);
                filtered_route.as_ref()
            } else {
                if route_config.namesrv_typed_zone_route_shadow {
                    request.add_ext_field(TYPED_ZONE_ROUTE_MARKER, TYPED_ZONE_ROUTE_SHADOW);
                }
                &topic_route_data
            };
            let content = encode_topic_route_response_for_zone(
                topic_route_data,
                request.version(),
                request_header.accept_standard_json_only,
                force_java_zone_legacy_json,
            )?;
            return Ok(Some(
                self.command_factory
                    .create_response_command_with_code(ResponseCode::Success)
                    .set_body(content),
            ));
        }

        Ok(Some(topic_route_not_found_response(
            &self.command_factory,
            request_header.topic.as_str(),
        )))
    }

    pub(crate) async fn handle_request(
        &self,
        request: &mut RemotingCommand,
    ) -> crate::NameServerResult<Option<RemotingCommand>> {
        let _runtime_guard = self
            .name_server_runtime_handle
            .upgrade()
            .ok_or_else(|| crate::namesrv_error::not_initialized("namesrv-runtime"))?;
        debug!(
            "Name server ClusterTestRequestProcessor received request code: {:?}",
            RequestCode::from(request.code())
        );

        self.get_route_info_by_topic(request).await
    }
}

impl RequestProcessor for ClusterTestRequestProcessor {
    async fn process(&mut self, request: &mut RemotingRequest) -> crate::NameServerResult<ResponseAction> {
        let response = self.handle_request(request.command_mut()).await?;
        crate::processor::try_into_reply_action(response)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use super::*;
    use crate::bootstrap::Builder;
    use crate::bootstrap::NameServerRuntimeHandle;
    use crate::NamesrvConfig;
    use rocketmq_protocol::protocol::route::route_data_view::BrokerData;
    use rocketmq_protocol::protocol::route::route_data_view::QueueData;
    use rocketmq_protocol::protocol::route::topic_route_data::TopicRouteData;
    use rocketmq_protocol::protocol::RemotingSerializable;

    use super::route_lookup::ClusterTestLookupFuture;

    #[derive(Clone)]
    enum TestLookupResult {
        Resolution(ClusterTestTopicRouteResolution),
        Failure,
    }

    struct TestClusterTestRouteLookup {
        result: TestLookupResult,
    }

    impl ClusterTestRouteLookup for TestClusterTestRouteLookup {
        fn start(&self) -> ClusterTestLookupFuture<'_, ()> {
            Box::pin(async { Ok(()) })
        }

        fn lookup_topic_route(
            &self,
            _topic: &CheetahString,
        ) -> ClusterTestLookupFuture<'_, ClusterTestTopicRouteResolution> {
            let result = self.result.clone();
            Box::pin(async move {
                match result {
                    TestLookupResult::Resolution(resolution) => Ok(resolution),
                    TestLookupResult::Failure => Err(crate::namesrv_error::not_initialized("product-route-lookup")),
                }
            })
        }

        fn shutdown(&self) -> ClusterTestLookupFuture<'_, ()> {
            Box::pin(async { Ok(()) })
        }
    }

    fn sample_topic_route_data() -> TopicRouteData {
        let mut broker_addrs = HashMap::new();
        broker_addrs.insert(0, CheetahString::from("10.0.0.10:10911"));

        TopicRouteData {
            order_topic_conf: Some(CheetahString::from("broker-a:2")),
            queue_datas: vec![QueueData::new(CheetahString::from("broker-a"), 4, 4, 6, 0)],
            broker_datas: vec![BrokerData::new(
                CheetahString::from("cluster-a"),
                CheetahString::from("broker-a"),
                broker_addrs,
                Some(CheetahString::from("zone-a")),
            )],
            filter_server_table: HashMap::new(),
            topic_queue_mapping_by_broker: None,
        }
    }

    #[tokio::test]
    async fn cluster_test_processor_falls_back_to_product_env_lookup() {
        let namesrv_config = NamesrvConfig {
            cluster_test: true,
            ..NamesrvConfig::default()
        };
        let mock_lookup = Arc::new(TestClusterTestRouteLookup {
            result: TestLookupResult::Resolution(ClusterTestTopicRouteResolution::Found(sample_topic_route_data())),
        });

        let runtime = rocketmq_runtime::RuntimeContext::from_current("namesrv-cluster-test-processor");
        let command_factory = rocketmq_protocol::protocol::remoting_command_defaults::RemotingCommandFactory::new(
            rocketmq_protocol::protocol::remoting_command_defaults::RemotingCommandDefaults::new(
                657,
                rocketmq_protocol::protocol::SerializeType::ROCKETMQ,
            ),
        );
        let bootstrap = Builder::new(
            runtime.service_context("namesrv"),
            rocketmq_observability::TelemetryHandle::noop(),
        )
        .set_name_server_config(namesrv_config)
        .set_remoting_command_factory(command_factory)
        .set_cluster_test_route_lookup(mock_lookup)
        .build();

        let runtime = bootstrap.runtime_inner();
        let processor = ClusterTestRequestProcessor::new(NameServerRuntimeHandle::new(&runtime));
        let mut request = RemotingCommand::create_request_command(
            RequestCode::GetRouteinfoByTopic,
            GetRouteInfoRequestHeader::new(CheetahString::from("missing-topic"), Some(true)),
        );
        request.make_custom_header_to_net();

        let response = processor
            .handle_request(&mut request)
            .await
            .expect("request should succeed")
            .expect("processor should always return a response");

        assert_eq!(ResponseCode::from(response.code()), ResponseCode::Success);
        assert_eq!(response.version(), 657);
        assert_eq!(
            response.serialize_type(),
            rocketmq_protocol::protocol::SerializeType::ROCKETMQ
        );
        let body = response.body().expect("cluster test response should include a body");
        let route_data = TopicRouteData::decode(body).expect("route body should decode");
        assert_eq!(
            body.as_ref(),
            route_data.encode().expect("legacy encoding should succeed").as_slice()
        );
    }

    #[tokio::test]
    async fn cluster_test_lookup_misses_return_the_java_topic_remark() {
        for result in [
            TestLookupResult::Resolution(ClusterTestTopicRouteResolution::NotFound),
            TestLookupResult::Resolution(ClusterTestTopicRouteResolution::Unavailable),
            TestLookupResult::Failure,
        ] {
            let namesrv_config = NamesrvConfig {
                cluster_test: true,
                ..NamesrvConfig::default()
            };
            let runtime = rocketmq_runtime::RuntimeContext::from_current("namesrv-cluster-test-r17");
            let command_factory = rocketmq_protocol::protocol::remoting_command_defaults::RemotingCommandFactory::new(
                rocketmq_protocol::protocol::remoting_command_defaults::RemotingCommandDefaults::new(
                    657,
                    rocketmq_protocol::protocol::SerializeType::ROCKETMQ,
                ),
            );
            let bootstrap = Builder::new(
                runtime.service_context("namesrv"),
                rocketmq_observability::TelemetryHandle::noop(),
            )
            .set_name_server_config(namesrv_config)
            .set_remoting_command_factory(command_factory)
            .set_cluster_test_route_lookup(Arc::new(TestClusterTestRouteLookup { result }))
            .build();
            let runtime_inner = bootstrap.runtime_inner();
            let processor = ClusterTestRequestProcessor::new(NameServerRuntimeHandle::new(&runtime_inner));
            let mut request = RemotingCommand::create_request_command(
                RequestCode::GetRouteinfoByTopic,
                GetRouteInfoRequestHeader::new(CheetahString::from("missing-topic"), Some(true)),
            );
            request.make_custom_header_to_net();

            let response = processor
                .handle_request(&mut request)
                .await
                .expect("fallback should retain the owner response")
                .expect("cluster-test route lookup should respond");

            assert_eq!(ResponseCode::from(response.code()), ResponseCode::TopicNotExist);
            assert_eq!(
                response.remark().map(CheetahString::as_str),
                Some(concat!(
                    "No topic route info in name server for the topic: missing-topic\n",
                    "See https://rocketmq.apache.org/docs/bestPractice/06FAQ for further details."
                ))
            );
            assert_eq!(response.version(), 657);
            assert_eq!(
                response.serialize_type(),
                rocketmq_protocol::protocol::SerializeType::ROCKETMQ
            );
            assert!(response.is_response_type());
            assert!(response.body().is_none());
        }
    }
}
