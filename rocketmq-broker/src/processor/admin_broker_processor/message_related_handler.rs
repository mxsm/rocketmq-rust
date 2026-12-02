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
use rocketmq_filter::utils::bits_array::BitsArray;
use rocketmq_model::common::message::message_accessor::MessageAccessor;
use rocketmq_model::common::message::message_ext::MessageExt;
use rocketmq_model::common::message::message_ext_broker_inner::MessageExtBrokerInner;
use rocketmq_model::common::message::MessageConst;
use rocketmq_model::common::message::MessageTrait;
use rocketmq_protocol::code::request_code::RequestCode;
use rocketmq_protocol::code::response_code::ResponseCode;
use rocketmq_protocol::common::message::message_decoder as MessageDecoder;
use rocketmq_protocol::protocol::body::consume_queue_data::ConsumeQueueData;
use rocketmq_protocol::protocol::body::query_consume_queue_response_body::QueryConsumeQueueResponseBody;
use rocketmq_protocol::protocol::header::message_operation_header::TopicRequestHeaderTrait;
use rocketmq_protocol::protocol::header::query_consume_queue_request_header::QueryConsumeQueueRequestHeader;
use rocketmq_protocol::protocol::header::resume_check_half_message_request_header::ResumeCheckHalfMessageRequestHeader;
use rocketmq_protocol::protocol::header::search_offset_request_header::SearchOffsetRequestHeader;
use rocketmq_protocol::protocol::header::search_offset_response_header::SearchOffsetResponseHeader;
use rocketmq_protocol::protocol::remoting_command::RemotingCommand;
use rocketmq_protocol::protocol::static_topic::topic_queue_mapping_context::TopicQueueMappingContext;
use rocketmq_protocol::protocol::RemotingSerializable;
use rocketmq_store::BrokerAdminStore;
use rocketmq_store::MessageFilter;
use rocketmq_store::PutMessageStatus;
use rocketmq_transport::api::RpcClient;
use rocketmq_transport::api::RpcRequest;
use serde::Serialize;
use std::time::Duration;

use crate::broker::broker_admin_runtime::BrokerAdminRuntime;
use crate::filter::expression_message_filter::ExpressionMessageFilter;
use crate::transaction::queue::transactional_message_util::TransactionalMessageUtil;

pub(super) struct MessageRelatedHandler;

impl MessageRelatedHandler {
    pub const fn new() -> Self {
        Self
    }

    pub async fn search_offset_by_timestamp<MS: BrokerAdminStore>(
        &self,
        broker_runtime_inner: &BrokerAdminRuntime<MS>,
        _request_code: RequestCode,
        request: &mut RemotingCommand,
    ) -> crate::broker_error::BrokerResult<Option<RemotingCommand>> {
        let search_offset_request_header = request.decode_command_custom_header::<SearchOffsetRequestHeader>()?;
        let mapping_context = broker_runtime_inner
            .topic_queue_mapping_manager()
            .build_topic_queue_mapping_context(&search_offset_request_header, false);
        let rewrite_result = self
            .rewrite_request_for_static_topic(broker_runtime_inner, &search_offset_request_header, mapping_context)
            .await?;
        if rewrite_result.is_some() {
            return Ok(rewrite_result);
        }
        let response = RemotingCommand::create_java_default_error_response_command();
        let message_store = match broker_runtime_inner.message_store() {
            Some(store) => store,
            None => {
                return Ok(Some(
                    response
                        .set_code(ResponseCode::SystemError)
                        .set_remark("message store is none"),
                ));
            }
        };
        let offset = match message_store
            .get_offset_in_queue_by_time_with_boundary_async(
                &search_offset_request_header.topic,
                search_offset_request_header.queue_id,
                search_offset_request_header.timestamp,
                search_offset_request_header.boundary_type,
            )
            .await
        {
            Ok(offset) => offset,
            Err(error) => {
                return Ok(Some(
                    response
                        .set_code(ResponseCode::SystemError)
                        .set_remark(format!("search offset by timestamp failed: {error}")),
                ));
            }
        };
        let response_header = SearchOffsetResponseHeader { offset };

        Ok(Some(RemotingCommand::create_success_response_command_with_header(
            response_header,
        )))
    }

    pub async fn resume_check_half_message<MS: BrokerAdminStore>(
        &self,
        broker_runtime_inner: &BrokerAdminRuntime<MS>,
        _request_code: RequestCode,
        request: &mut RemotingCommand,
    ) -> crate::broker_error::BrokerResult<Option<RemotingCommand>> {
        let request_header = request.decode_command_custom_header::<ResumeCheckHalfMessageRequestHeader>()?;
        let response = RemotingCommand::create_java_default_error_response_command();

        let Some(msg_id) = request_header.msg_id.as_ref().filter(|msg_id| !msg_id.is_empty()) else {
            return Ok(Some(
                response
                    .set_code(ResponseCode::SystemError)
                    .set_remark("msgId is missing"),
            ));
        };

        let message_id = match MessageDecoder::decode_message_id(msg_id.as_str()) {
            Ok(message_id) => message_id,
            Err(error) => {
                return Ok(Some(
                    response
                        .set_code(ResponseCode::SystemError)
                        .set_remark(format!("invalid msgId: {error}")),
                ));
            }
        };

        let Some(mut message_ext) = broker_runtime_inner
            .message_store()
            .unwrap()
            .look_message_by_offset(message_id.offset)
        else {
            return Ok(Some(
                response
                    .set_code(ResponseCode::SystemError)
                    .set_remark("half message not found by msgId"),
            ));
        };

        MessageAccessor::put_property(
            &mut message_ext,
            CheetahString::from_static_str(MessageConst::PROPERTY_TRANSACTION_CHECK_TIMES),
            CheetahString::from_static_str("0"),
        );

        let put_message_result = match broker_runtime_inner
            .put_message(to_half_message_ext_broker_inner(&message_ext))
            .await
        {
            Ok(result) => result,
            Err(_) => {
                return Ok(Some(
                    response
                        .set_code(ResponseCode::SystemError)
                        .set_remark("message store is unavailable"),
                ));
            }
        };

        if put_message_result.put_message_status() == PutMessageStatus::PutOk || put_message_result.is_ok() {
            Ok(Some(RemotingCommand::create_success_response_command()))
        } else {
            Ok(Some(
                response
                    .set_code(ResponseCode::SystemError)
                    .set_remark("Put message back to RMQ_SYS_TRANS_HALF_TOPIC failed."),
            ))
        }
    }

    pub async fn query_consume_queue<MS: BrokerAdminStore>(
        &self,
        broker_runtime_inner: &BrokerAdminRuntime<MS>,
        _request_code: RequestCode,
        request: &mut RemotingCommand,
    ) -> crate::broker_error::BrokerResult<Option<RemotingCommand>> {
        let request_header = request.decode_command_custom_header::<QueryConsumeQueueRequestHeader>()?;
        let response = RemotingCommand::create_success_response_command();
        let Some(message_store) = broker_runtime_inner.message_store() else {
            return Ok(Some(
                response
                    .set_code(ResponseCode::SystemError)
                    .set_remark("message store is none"),
            ));
        };
        let Some(consume_queue) = message_store.get_consume_queue(&request_header.topic, request_header.queue_id)
        else {
            return Ok(Some(response.set_code(ResponseCode::SystemError).set_remark(format!(
                "{}@{} is not exist!",
                request_header.queue_id, request_header.topic
            ))));
        };

        let consume_queue = consume_queue.read();
        let mut body = QueryConsumeQueueResponseBody {
            max_queue_index: consume_queue.get_max_offset_in_queue(),
            min_queue_index: consume_queue.get_min_offset_in_queue(),
            ..Default::default()
        };

        let mut message_filter = None;
        if let Some(consumer_group) = request_header
            .consumer_group
            .as_ref()
            .filter(|consumer_group| !consumer_group.is_empty())
        {
            let subscription_data = broker_runtime_inner
                .consumer_manager()
                .find_subscription_data(consumer_group, &request_header.topic);
            body.subscription_data = subscription_data.clone();
            if let Some(subscription_data) = subscription_data {
                let consumer_filter_data = broker_runtime_inner
                    .consumer_filter_manager()
                    .get_consumer_filter_data(&request_header.topic, consumer_group);
                body.filter_data = Some(match consumer_filter_data.as_ref() {
                    Some(consumer_filter_data) => {
                        CheetahString::from_string(consumer_filter_data.serialize_json_pretty()?)
                    }
                    None => CheetahString::from_static_str("null"),
                });
                message_filter = Some(ExpressionMessageFilter::new(
                    Some(subscription_data),
                    consumer_filter_data,
                    std::sync::Arc::new(broker_runtime_inner.consumer_filter_manager().clone()),
                ));
            } else {
                body.filter_data = Some(CheetahString::from_string(format!(
                    "{}@{} is not online!",
                    consumer_group, request_header.topic
                )));
            }
        }

        // The count bounds the read: an unbounded one copies the rest of the active ConsumeQueue
        // file for a query of a few units.
        let Some(iter) = consume_queue.iterate_from_with_count(request_header.index, request_header.count) else {
            return Ok(Some(response.set_remark(format!(
                "Index {} of {}@{} is not exist!",
                request_header.index, request_header.queue_id, request_header.topic
            ))));
        };

        let mut queue_data = Vec::new();
        for cq_unit in iter {
            if cq_unit.queue_offset - request_header.index >= request_header.count as i64 {
                break;
            }

            let mut one = ConsumeQueueData {
                physic_offset: cq_unit.pos,
                physic_size: cq_unit.size,
                tags_code: cq_unit.tags_code,
                ..Default::default()
            };

            if cq_unit.cq_ext_unit.is_none() && cq_unit.is_tags_code_valid() {
                queue_data.push(one);
                continue;
            }

            if let Some(cq_ext_unit) = cq_unit.cq_ext_unit.as_ref() {
                one.extend_data_json = Some(CheetahString::from_string(serialize_cq_ext_unit(cq_ext_unit)?));
                if let Some(filter_bit_map) = cq_ext_unit.filter_bit_map() {
                    one.bit_map = Some(CheetahString::from_string(
                        BitsArray::from_bytes(filter_bit_map)?.to_string(),
                    ));
                }
                if let Some(message_filter) = message_filter.as_ref() {
                    one.eval =
                        message_filter.is_matched_by_consume_queue(Some(cq_ext_unit.tags_code()), Some(cq_ext_unit));
                }
            } else {
                one.msg = Some(CheetahString::from_string(format!(
                    "Cq extend not exist!addr: {}",
                    one.tags_code
                )));
            }

            queue_data.push(one);
        }

        body.queue_data = Some(queue_data);
        Ok(Some(response.set_body(body.encode()?)))
    }

    pub async fn pop_rollback<MS: BrokerAdminStore>(
        &self,
        broker_runtime_inner: &BrokerAdminRuntime<MS>,
        _request_code: RequestCode,
        _request: &mut RemotingCommand,
    ) -> crate::broker_error::BrokerResult<Option<RemotingCommand>> {
        let response = RemotingCommand::create_success_response_command();
        let Some(pop_message_processor) = broker_runtime_inner.pop_message_processor().cloned() else {
            return Ok(Some(response.set_code(ResponseCode::Success)));
        };

        let pop_buffer_merge_service = pop_message_processor.pop_buffer_merge_service().clone();
        pop_buffer_merge_service.shutdown();
        match pop_buffer_merge_service.wait_for_shutdown(Duration::from_secs(5)).await {
            Ok(()) => {
                crate::processor::processor_service::pop_buffer_merge_service::PopBufferMergeService::start(
                    pop_buffer_merge_service,
                );
                Ok(Some(response.set_code(ResponseCode::Success)))
            }
            Err(error) => Ok(Some(
                response
                    .set_code(ResponseCode::SystemError)
                    .set_remark(error.to_string()),
            )),
        }
    }

    async fn rewrite_request_for_static_topic<MS: BrokerAdminStore>(
        &self,
        broker_runtime_inner: &BrokerAdminRuntime<MS>,
        request_header: &SearchOffsetRequestHeader,
        mapping_context: TopicQueueMappingContext,
    ) -> crate::broker_error::BrokerResult<Option<RemotingCommand>> {
        if mapping_context.mapping_detail.is_none() {
            return Ok(None);
        }

        let mapping_detail = mapping_context.mapping_detail.as_ref().unwrap();
        let mapping_items = &mapping_context.mapping_item_list;

        if !mapping_context.is_leader() {
            return Ok(Some(
                RemotingCommand::create_response_command_with_code(ResponseCode::NotLeaderForQueue).set_remark(
                    format!(
                        "{}-{:?} does not exist in request process of current broker {:?}",
                        mapping_context.topic, mapping_context.global_id, mapping_detail.topic_queue_mapping_info.bname
                    ),
                ),
            ));
        }

        // TO DO should make sure the timestampOfOffset is equal or bigger than the searched
        // timestamp
        let timestamp = request_header.timestamp;
        let mut offset: i64 = -1;

        for item in mapping_items.iter() {
            // Check if logic offset is decided (logic_offset >= 0)
            if item.logic_offset < 0 {
                continue;
            }

            if mapping_detail.topic_queue_mapping_info.bname == item.bname {
                // Local broker - query directly from message store
                if let Some(message_store) = broker_runtime_inner.message_store() {
                    let local_offset = match message_store
                        .get_offset_in_queue_by_time_with_boundary_async(
                            &mapping_context.topic,
                            item.queue_id,
                            timestamp,
                            request_header.boundary_type,
                        )
                        .await
                    {
                        Ok(offset) => offset,
                        Err(error) => {
                            return Ok(Some(
                                RemotingCommand::create_response_command_with_code(ResponseCode::SystemError)
                                    .set_remark(format!("search offset by timestamp failed: {error}")),
                            ));
                        }
                    };
                    if local_offset > 0 {
                        offset = item.compute_static_queue_offset_strictly(local_offset);
                        break;
                    }
                }
            } else {
                // Remote broker - make RPC call
                let mut remote_request_header = SearchOffsetRequestHeader {
                    topic: mapping_context.topic.clone(),
                    lite_topic: None,
                    queue_id: item.queue_id,
                    timestamp,
                    boundary_type: request_header.boundary_type,
                    topic_request_header: request_header.topic_request_header.clone(),
                };
                remote_request_header.set_lo(Some(false));
                remote_request_header.set_broker_name(item.bname.clone().unwrap_or_default());

                let rpc_request = RpcRequest::new(
                    RequestCode::SearchOffsetByTimestamp.to_i32(),
                    remote_request_header,
                    None,
                );

                let rpc_response = broker_runtime_inner
                    .broker_outer_api()
                    .rpc_client()
                    .invoke(rpc_request, broker_runtime_inner.broker_config().forward_timeout)
                    .await;

                match rpc_response {
                    Err(e) => {
                        return Ok(Some(
                            RemotingCommand::create_response_command_with_code(ResponseCode::SystemError)
                                .set_remark(format!("{e}")),
                        ));
                    }
                    Ok(response) => {
                        match response.get_header::<SearchOffsetResponseHeader>() {
                            None => {
                                continue;
                            }
                            Some(offset_response_header) => {
                                let remote_offset = offset_response_header.offset;
                                // Check if offset is valid
                                if remote_offset < 0 {
                                    continue;
                                }
                                // Check if end offset is decided and offset exceeds it
                                if item.check_if_end_offset_decided() && remote_offset >= item.end_offset {
                                    continue;
                                }
                                offset = item.compute_static_queue_offset_strictly(remote_offset);
                                break;
                            }
                        }
                    }
                }
            }
        }

        Ok(Some(RemotingCommand::create_success_response_command_with_header(
            SearchOffsetResponseHeader { offset },
        )))
    }
}

fn to_half_message_ext_broker_inner(msg_ext: &MessageExt) -> MessageExtBrokerInner {
    let mut inner = MessageExtBrokerInner::default();
    inner.set_topic(CheetahString::from_static_str(
        TransactionalMessageUtil::build_half_topic(),
    ));
    if let Some(body) = msg_ext.get_body() {
        inner.set_body(body.clone());
    }
    inner.set_flag(msg_ext.get_flag());
    *inner.message_ext_inner.message.properties_mut() = msg_ext.message.properties().clone();
    inner.tags_code = MessageExtBrokerInner::tags_string_to_tags_code(msg_ext.tags().unwrap_or_default().as_str());
    inner.message_ext_inner.queue_id = 0;
    inner.message_ext_inner.sys_flag = msg_ext.sys_flag();
    inner.message_ext_inner.born_timestamp = msg_ext.born_timestamp;
    inner.message_ext_inner.born_host = msg_ext.born_host;
    inner.message_ext_inner.store_timestamp = msg_ext.store_timestamp;
    inner.message_ext_inner.store_host = msg_ext.store_host;
    inner.message_ext_inner.msg_id = msg_ext.msg_id().clone();
    inner.message_ext_inner.reconsume_times = msg_ext.reconsume_times();
    inner.set_wait_store_msg_ok(false);
    inner
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct SerializableCqExtUnit<'a> {
    size: i16,
    tags_code: i64,
    msg_store_time: i64,
    bit_map_size: i16,
    filter_bit_map: Option<&'a [u8]>,
}

fn serialize_cq_ext_unit(cq_ext_unit: &rocketmq_store::CqExtUnit) -> crate::broker_error::BrokerResult<String> {
    serde_json::to_string(&SerializableCqExtUnit {
        size: cq_ext_unit.size(),
        tags_code: cq_ext_unit.tags_code(),
        msg_store_time: cq_ext_unit.msg_store_time(),
        bit_map_size: cq_ext_unit.bit_map_size(),
        filter_bit_map: cq_ext_unit.filter_bit_map(),
    })
    .map_err(cq_ext_unit_response_serialize_error)
}

fn cq_ext_unit_response_serialize_error(error: serde_json::Error) -> rocketmq_error::SharedError {
    crate::broker_error::response_process_source("query_consume_queue.cq_ext_unit", error)
}

#[cfg(test)]
mod tests {
    use std::error::Error as StdError;
    use std::sync::Arc;
    use std::time::SystemTime;

    use crate::config::broker_config::BrokerConfig;
    use bytes::Bytes;
    use cheetah_string::CheetahString;
    use rocketmq_error::fields;
    use rocketmq_error::ViewValueRef;
    use rocketmq_model::common::config::TopicConfig;
    use rocketmq_model::common::message::message_ext_broker_inner::MessageExtBrokerInner;
    use rocketmq_model::common::message::MessageConst;
    use rocketmq_model::common::message::MessageTrait;
    use rocketmq_protocol::code::request_code::RequestCode;
    use rocketmq_protocol::code::response_code::ResponseCode;
    use rocketmq_protocol::protocol::body::query_consume_queue_response_body::QueryConsumeQueueResponseBody;
    use rocketmq_protocol::protocol::header::query_consume_queue_request_header::QueryConsumeQueueRequestHeader;
    use rocketmq_protocol::protocol::header::resume_check_half_message_request_header::ResumeCheckHalfMessageRequestHeader;
    use rocketmq_protocol::protocol::heartbeat::consume_type::ConsumeType;
    use rocketmq_protocol::protocol::heartbeat::message_model::MessageModel;
    use rocketmq_protocol::protocol::heartbeat::subscription_data::SubscriptionData;
    use rocketmq_protocol::protocol::remoting_command::RemotingCommand;
    use rocketmq_protocol::protocol::RemotingDeserializable;
    use rocketmq_store::BrokerReadStore;
    use rocketmq_store::DispatchRequest;
    use rocketmq_store::MessageStoreConfig;

    use super::cq_ext_unit_response_serialize_error;
    use super::MessageRelatedHandler;
    use crate::broker_runtime::BrokerRuntime;
    use crate::transaction::queue::transactional_message_util::TransactionalMessageUtil;

    fn temp_test_root(label: &str) -> std::path::PathBuf {
        let millis = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .expect("time should move forward")
            .as_millis();
        std::env::temp_dir().join(format!("rocketmq-rust-admin-message-related-{label}-{millis}"))
    }

    fn available_ha_port() -> usize {
        loop {
            let listener = std::net::TcpListener::bind(("127.0.0.1", 0)).expect("reserve an ephemeral HA port");
            let port = listener.local_addr().expect("read ephemeral HA port").port();
            if port != 10_909 && port != 10_911 {
                return usize::from(port);
            }
        }
    }

    async fn new_test_runtime(label: &str) -> BrokerRuntime {
        let temp_root = temp_test_root(label);
        let broker_config = Arc::new(BrokerConfig {
            store_path_root_dir: temp_root.to_string_lossy().into_owned().into(),
            auth_config_path: temp_root.join("auth.json").to_string_lossy().into_owned().into(),
            ..BrokerConfig::default()
        });
        let message_store_config = Arc::new(MessageStoreConfig {
            store_path_root_dir: temp_root.to_string_lossy().into_owned().into(),
            ha_listen_port: available_ha_port(),
            ..MessageStoreConfig::default()
        });
        let mut runtime = BrokerRuntime::new(broker_config, message_store_config);
        assert!(runtime.initialize().await.is_ok());
        runtime
    }

    #[test]
    fn cq_ext_unit_response_serialize_error_uses_response_process_kind() {
        let serde_error =
            serde_json::from_str::<serde_json::Value>("{").expect_err("invalid json should produce a serde error");
        let error = cq_ext_unit_response_serialize_error(serde_error);

        assert_eq!(error.descriptor(), &rocketmq_error::PROTOCOL_RESPONSE_FAILED);
        let diagnostic = error
            .diagnostic_view()
            .expect("response error context must match its descriptor");
        assert_eq!(
            diagnostic
                .fields()
                .find(|field| field.name() == fields::OPERATION_DIAGNOSTIC.schema().name())
                .map(|field| field.value()),
            Some(ViewValueRef::Text("query_consume_queue.cq_ext_unit"))
        );
        assert!(!error.to_string().contains("query_consume_queue.cq_ext_unit"));
        assert!(StdError::source(error.as_ref())
            .expect("response error must preserve the JSON source")
            .downcast_ref::<serde_json::Error>()
            .is_some());
    }

    #[tokio::test]
    async fn resume_check_half_message_requeues_half_message() {
        let runtime = new_test_runtime("resume-half").await;
        let admin = runtime.admin_runtime_for_test();
        let mut half_message = MessageExtBrokerInner::default();
        half_message.set_topic(CheetahString::from_static_str(
            TransactionalMessageUtil::build_half_topic(),
        ));
        half_message.message_ext_inner.set_queue_id(0);
        half_message.set_body(Bytes::from_static(b"half-message"));
        half_message.put_property("OrderId".into(), "A-17".into());
        half_message.put_property(MessageConst::PROPERTY_TRANSACTION_CHECK_TIMES.into(), "3".into());
        half_message.put_property(
            CheetahString::from_static_str(MessageConst::PROPERTY_REAL_TOPIC),
            CheetahString::from_static_str("real-topic"),
        );

        let put_message_result = admin
            .put_message(half_message)
            .await
            .expect("message store should exist");
        assert!(put_message_result.is_ok());
        let max_phy_offset_before_resume = admin.message_store().unwrap().get_max_phy_offset();
        let msg_id = put_message_result
            .append_message_result()
            .and_then(|result| result.get_message_id())
            .expect("put message should return msg id");

        let handler = MessageRelatedHandler::new();
        let mut request = RemotingCommand::create_request_command(
            RequestCode::ResumeCheckHalfMessage,
            ResumeCheckHalfMessageRequestHeader {
                topic: CheetahString::from_static_str(TransactionalMessageUtil::build_half_topic()),
                msg_id: Some(CheetahString::from_string(msg_id)),
            },
        );
        request.make_custom_header_to_net();

        let response = handler
            .resume_check_half_message(&admin, RequestCode::ResumeCheckHalfMessage, &mut request)
            .await
            .expect("resume check half message should succeed")
            .expect("resume check half message should return response");

        assert_eq!(ResponseCode::from(response.code()), ResponseCode::Success);
        assert!(admin.message_store().unwrap().get_max_phy_offset() > max_phy_offset_before_resume);
        let stored = admin
            .message_store()
            .unwrap()
            .look_message_by_offset(max_phy_offset_before_resume)
            .unwrap();
        for (name, expected) in [
            ("OrderId", "A-17"),
            (MessageConst::PROPERTY_REAL_TOPIC, "real-topic"),
            (MessageConst::PROPERTY_TRANSACTION_CHECK_TIMES, "0"),
            (MessageConst::PROPERTY_WAIT_STORE_MSG_OK, "false"),
        ] {
            assert_eq!(stored.property(&name.into()).as_deref(), Some(expected), "{name}");
        }

        let _ = std::fs::remove_dir_all(runtime.message_store_config().store_path_root_dir.as_str());
    }

    #[tokio::test]
    async fn query_consume_queue_returns_queue_data_and_subscription() {
        let mut runtime = new_test_runtime("query-consume-queue").await;
        runtime
            .start_message_store_for_test()
            .await
            .expect("start message store");
        let admin = runtime.admin_runtime_for_test();
        let _ = admin
            .topic_config_manager()
            .update_topic_config(TopicConfig::with_queues("topic-a", 1, 1), 0);
        let group = CheetahString::from_static_str("group-a");
        let topic = CheetahString::from_static_str("topic-a");
        let subscription = SubscriptionData {
            topic: topic.clone(),
            sub_string: CheetahString::from_static_str("*"),
            ..Default::default()
        };
        admin.consumer_manager().compensate_basic_consumer_info(
            &group,
            ConsumeType::ConsumePassively,
            MessageModel::Clustering,
        );
        admin
            .consumer_manager()
            .compensate_subscribe_data(&group, &topic, &subscription);

        let consume_queue = admin
            .message_store()
            .unwrap()
            .find_consume_queue(&CheetahString::from_static_str("topic-a"), 0)
            .expect("consume queue should exist");
        consume_queue
            .write()
            .put_message_position_info_wrapper(&DispatchRequest {
                topic: CheetahString::from_static_str("topic-a"),
                queue_id: 0,
                commit_log_offset: 128,
                msg_size: Bytes::from_static(b"message-a").len() as i32,
                store_timestamp: 1,
                consume_queue_offset: 0,
                success: true,
                ..Default::default()
            });

        let handler = MessageRelatedHandler::new();
        let mut request = RemotingCommand::create_request_command(
            RequestCode::QueryConsumeQueue,
            QueryConsumeQueueRequestHeader {
                topic: CheetahString::from_static_str("topic-a"),
                queue_id: 0,
                index: 0,
                count: 1,
                consumer_group: Some(CheetahString::from_static_str("group-a")),
                topic_request_header: None,
            },
        );
        request.make_custom_header_to_net();

        let mut response = handler
            .query_consume_queue(&admin, RequestCode::QueryConsumeQueue, &mut request)
            .await
            .expect("query consume queue should succeed")
            .expect("query consume queue should return response");

        assert_eq!(ResponseCode::from(response.code()), ResponseCode::Success);
        let body = QueryConsumeQueueResponseBody::decode(
            response
                .take_body()
                .expect("query consume queue response should contain body")
                .as_ref(),
        )
        .expect("decode query consume queue body");
        assert_eq!(body.max_queue_index, 1);
        assert_eq!(body.min_queue_index, 0);
        assert_eq!(body.filter_data, Some(CheetahString::from_static_str("null")));
        assert_eq!(body.subscription_data.expect("subscription data").topic, "topic-a");
        assert_eq!(body.queue_data.expect("queue data").len(), 1);

        let _ = std::fs::remove_dir_all(runtime.message_store_config().store_path_root_dir.as_str());
    }

    #[tokio::test]
    async fn query_consume_queue_returns_count_units_from_the_index() {
        let mut runtime = new_test_runtime("query-consume-queue-window").await;
        runtime
            .start_message_store_for_test()
            .await
            .expect("start message store");
        let admin = runtime.admin_runtime_for_test();
        let topic = CheetahString::from_static_str("topic-window");
        let _ = admin
            .topic_config_manager()
            .update_topic_config(TopicConfig::with_queues("topic-window", 1, 1), 0);
        let consume_queue = admin
            .message_store()
            .unwrap()
            .find_consume_queue(&topic, 0)
            .expect("consume queue should exist");
        for queue_offset in 0_i64..4 {
            consume_queue
                .write()
                .put_message_position_info_wrapper(&DispatchRequest {
                    topic: topic.clone(),
                    queue_id: 0,
                    commit_log_offset: 128 * (queue_offset + 1),
                    msg_size: 64,
                    store_timestamp: 1,
                    consume_queue_offset: queue_offset,
                    success: true,
                    ..Default::default()
                });
        }

        let handler = MessageRelatedHandler::new();
        let query = |index: i64, count: i32| {
            let mut request = RemotingCommand::create_request_command(
                RequestCode::QueryConsumeQueue,
                QueryConsumeQueueRequestHeader {
                    topic: topic.clone(),
                    queue_id: 0,
                    index,
                    count,
                    consumer_group: None,
                    topic_request_header: None,
                },
            );
            request.make_custom_header_to_net();
            request
        };
        let mut physic_offsets = Vec::new();
        for (index, count) in [(1, 2), (2, 10), (0, 0)] {
            let mut request = query(index, count);
            let mut response = handler
                .query_consume_queue(&admin, RequestCode::QueryConsumeQueue, &mut request)
                .await
                .expect("query consume queue should succeed")
                .expect("query consume queue should return response");
            assert_eq!(ResponseCode::from(response.code()), ResponseCode::Success);
            let body = QueryConsumeQueueResponseBody::decode(
                response
                    .take_body()
                    .expect("query consume queue response should contain body")
                    .as_ref(),
            )
            .expect("decode query consume queue body");
            physic_offsets.push(
                body.queue_data
                    .expect("queue data")
                    .iter()
                    .map(|data| data.physic_offset)
                    .collect::<Vec<_>>(),
            );
        }
        assert_eq!(physic_offsets, vec![vec![256, 384], vec![384, 512], vec![]]);

        let _ = std::fs::remove_dir_all(runtime.message_store_config().store_path_root_dir.as_str());
    }
}
