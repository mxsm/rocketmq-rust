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

use std::sync::Arc;
use std::sync::Weak;

use cheetah_string::CheetahString;
use rocketmq_auth::AuthRuntime;
use rocketmq_auth::RemotingAuthContext;
use rocketmq_error::PublicErrorView;
use rocketmq_model::common::message::MessageConst;
use rocketmq_model::common::mix_all;
use rocketmq_model::common::mix_all::UNIQUE_MSG_QUERY_FLAG;
use rocketmq_model::common::topic::TopicValidator;
use rocketmq_model::message::StoredMessage;
use rocketmq_protocol::code::request_code::RequestCode;
use rocketmq_protocol::code::response_code::ResponseCode;
use rocketmq_protocol::message::frame::FrameView;
use rocketmq_protocol::message::frame::ReadPolicy;
use rocketmq_protocol::protocol::header::query_message_request_header::QueryMessageRequestHeader;
use rocketmq_protocol::protocol::header::query_message_response_header::QueryMessageResponseHeader;
use rocketmq_protocol::protocol::header::view_message_request_header::ViewMessageRequestHeader;
use rocketmq_protocol::protocol::remoting_command::RemotingCommand;
use rocketmq_protocol::protocol::remoting_command_defaults::application_remoting_command_factory;
use rocketmq_protocol::protocol::remoting_command_defaults::RemotingCommandFactory;
use rocketmq_store::BrokerReadStore;
use rocketmq_store::QueryMessageRequest;
use rocketmq_store::QueryMessageResult;
use rocketmq_store::SelectMappedBufferResult;
use rocketmq_store::TIMER_TOPIC;
use rocketmq_store_api::StoreError;
use rocketmq_store_api::StoreOperation;
use rocketmq_transport::api::error_response as remoting_error_response;
use rocketmq_transport::api::RemotingErrorTarget;
use rocketmq_transport::api::RemotingRequest;
use rocketmq_transport::api::RequestProcessor;
use rocketmq_transport::api::ResponseAction;
use tracing::debug;
use tracing::warn;

use crate::failover::escape_bridge::EscapeBridge;
use crate::failover::escape_bridge::MessageStoreUnavailable;
use crate::processor::response_assembly::BrokerResponseParts;

pub(crate) struct QueryMessageStoreCapability<MS: BrokerReadStore> {
    escape_bridge: Weak<EscapeBridge<MS>>,
}

impl<MS: BrokerReadStore> QueryMessageStoreCapability<MS> {
    pub(crate) fn new(escape_bridge: &Arc<EscapeBridge<MS>>) -> Self {
        Self {
            escape_bridge: Arc::downgrade(escape_bridge),
        }
    }

    fn provider(&self) -> Result<Arc<EscapeBridge<MS>>, StoreError> {
        self.escape_bridge.upgrade().ok_or_else(query_store_unavailable)
    }
}

fn query_store_unavailable() -> StoreError {
    StoreError::new(&rocketmq_error::STORAGE_LIFECYCLE_NOT_STARTED, StoreOperation::Read)
}

/// Narrow storage operations required by [`QueryMessageProcessor`].
#[trait_variant::make(Send)]
pub trait QueryMessageStore: Sync {
    async fn query_message(&self, request: &QueryMessageRequest) -> Result<Option<QueryMessageResult>, StoreError>;

    fn select_message_by_offset(&self, offset: i64) -> Result<Option<SelectMappedBufferResult>, StoreError>;
}

impl<MS: BrokerReadStore> QueryMessageStore for QueryMessageStoreCapability<MS> {
    async fn query_message(&self, request: &QueryMessageRequest) -> Result<Option<QueryMessageResult>, StoreError> {
        self.provider()?
            .query_message_from_store(request)
            .await
            .map_err(|MessageStoreUnavailable| query_store_unavailable())
    }

    fn select_message_by_offset(&self, offset: i64) -> Result<Option<SelectMappedBufferResult>, StoreError> {
        self.provider()?
            .select_message_from_store(offset)
            .map_err(|MessageStoreUnavailable| query_store_unavailable())
    }
}

impl<MS: BrokerReadStore> Clone for QueryMessageStoreCapability<MS> {
    fn clone(&self) -> Self {
        Self {
            escape_bridge: Weak::clone(&self.escape_bridge),
        }
    }
}

pub struct QueryMessageProcessor<S: QueryMessageStore> {
    command_factory: RemotingCommandFactory,
    default_query_max_num: i32,
    query_store: S,
    auth_runtime: Option<Arc<AuthRuntime>>,
}

fn query_index_type(request_header: &QueryMessageRequestHeader, is_unique_key: bool) -> Option<&str> {
    request_header
        .index_type
        .as_deref()
        .filter(|idx_type| {
            matches!(
                *idx_type,
                MessageConst::INDEX_KEY_TYPE | MessageConst::INDEX_UNIQUE_TYPE | MessageConst::INDEX_TAG_TYPE
            )
        })
        .or_else(|| is_unique_key.then_some(MessageConst::INDEX_UNIQUE_TYPE))
}

fn unsafe_index_query_remark(query_message_result: &QueryMessageResult) -> Option<String> {
    (!query_message_result.index_query_safe).then(|| {
        format!(
            "index query is unsafe because index history is incomplete or index safe offset {} is behind confirm \
             offset {}; background Index rebuild may still be in progress",
            query_message_result.index_safe_phyoffset, query_message_result.index_confirm_phyoffset
        )
    })
}

/// Internal topics whose messages keep the topic they were sent to in `REAL_TOPIC`.
const REAL_TOPIC_STORAGE_TOPICS: [&str; 5] = [
    TopicValidator::RMQ_SYS_SCHEDULE_TOPIC,
    TIMER_TOPIC,
    TopicValidator::RMQ_SYS_TRANS_HALF_TOPIC,
    TopicValidator::RMQ_SYS_ROCKSDB_TRANS_HALF_TOPIC,
    TopicValidator::RMQ_SYS_TRANS_CHECK_MAX_TIME_TOPIC,
];

/// Decodes a stored frame without its body.
fn decode_without_body(frame: &bytes::Bytes) -> Option<StoredMessage> {
    let policy = ReadPolicy {
        read_body: false,
        ..ReadPolicy::default()
    };
    FrameView::parse(frame).and_then(|frame| frame.materialize(policy)).ok()
}

/// Returns the topic a stored message was sent to, if it can be established.
fn logical_topic(message: &StoredMessage) -> Option<&str> {
    if REAL_TOPIC_STORAGE_TOPICS.contains(&message.topic().as_str()) {
        message.properties.get(MessageConst::PROPERTY_REAL_TOPIC)
    } else {
        Some(message.topic().as_str())
    }
}

/// Returns whether a stored message belongs to the topic a client asked for.
fn matches_request_topic(request_topic: &str, message: &StoredMessage) -> bool {
    let Some(logical_topic) = logical_topic(message) else {
        return false;
    };
    if logical_topic == request_topic {
        return true;
    }
    mix_all::is_lmq(Some(request_topic))
        && topic_allows_lmq(logical_topic)
        && message
            .properties
            .get(MessageConst::PROPERTY_INNER_MULTI_DISPATCH)
            .is_some_and(|queues| {
                queues
                    .split(mix_all::MULTI_DISPATCH_QUEUE_SPLITTER)
                    .any(|queue| queue == request_topic)
            })
}

fn topic_allows_lmq(topic: &str) -> bool {
    !topic.trim().is_empty()
        && !topic.starts_with(mix_all::RETRY_GROUP_TOPIC_PREFIX)
        && !topic.starts_with(mix_all::DLQ_GROUP_TOPIC_PREFIX)
        && !topic.starts_with(TopicValidator::SYSTEM_TOPIC_PREFIX)
        && topic != TopicValidator::RMQ_SYS_SCHEDULE_TOPIC
}

struct QueryResponseParts {
    head: RemotingCommand,
    body: Option<bytes::Bytes>,
}

impl QueryResponseParts {
    fn command(head: RemotingCommand) -> Self {
        Self { head, body: None }
    }

    fn bytes(head: RemotingCommand, body: bytes::Bytes) -> Self {
        Self { head, body: Some(body) }
    }

    fn into_broker_response_parts(self) -> crate::broker_error::BrokerResult<BrokerResponseParts> {
        let parts = match self.body {
            Some(body) => BrokerResponseParts::bytes(self.head, body)?,
            None => BrokerResponseParts::command(self.head)?,
        };
        Ok(parts)
    }

    fn into_response_action(self) -> crate::broker_error::BrokerResult<ResponseAction> {
        self.into_broker_response_parts()?.into_response_action()
    }
}

impl<S> RequestProcessor for QueryMessageProcessor<S>
where
    S: QueryMessageStore + Clone + 'static,
{
    async fn process(&mut self, request: &mut RemotingRequest) -> crate::broker_error::BrokerResult<ResponseAction> {
        self.process_shared(request).await
    }
}

impl<S> QueryMessageProcessor<S>
where
    S: QueryMessageStore + Clone,
{
    pub(crate) async fn process_shared(
        &self,
        request: &mut RemotingRequest,
    ) -> crate::broker_error::BrokerResult<ResponseAction> {
        let original = request.original_identity();
        // Only a runtime that authorizes needs the context; without one the view is denied below.
        let auth_context = match self.authorizing_runtime() {
            Some(_) => RemotingAuthContext::from_request(request).ok(),
            None => None,
        };
        match self
            .process_command(
                request.command_mut(),
                auth_context.as_ref(),
                original.original_code(),
                original.original_opaque(),
            )
            .await
        {
            Ok(outcome) => Ok(outcome),
            Err(error) if error.descriptor() == &rocketmq_error::PROTOCOL_HEADER_INVALID => {
                let context = error.context();
                let view = PublicErrorView::try_new(error.descriptor(), context)
                    .unwrap_or_else(|_| PublicErrorView::descriptor_only(error.descriptor()));
                BrokerResponseParts::from_command(remoting_error_response(
                    view,
                    RemotingErrorTarget::Reply {
                        factory: &self.command_factory,
                        opaque: original.original_opaque(),
                    },
                ))?
                .into_response_action()
            }
            Err(error) => Err(error),
        }
    }
}

impl<S: QueryMessageStore> QueryMessageProcessor<S> {
    /// Sets the runtime that authorizes a `ViewMessageById` request which names no topic.
    pub(crate) fn with_auth_runtime(mut self, auth_runtime: Option<Arc<AuthRuntime>>) -> Self {
        self.auth_runtime = auth_runtime;
        self
    }

    fn authorizing_runtime(&self) -> Option<&AuthRuntime> {
        self.auth_runtime
            .as_deref()
            .filter(|auth_runtime| auth_runtime.config().authorization_enabled)
    }

    /// Returns whether the client may read a message when its request named no topic, so the
    /// router had nothing to authorize. The request is authorized again as if it named the topic
    /// of the stored message. The router has already authenticated it.
    async fn may_view_unnamed_topic(
        &self,
        request: &RemotingCommand,
        auth_context: Option<&RemotingAuthContext>,
        frame: &bytes::Bytes,
    ) -> bool {
        let Some(auth_runtime) = self.authorizing_runtime() else {
            return true;
        };
        // A message whose topic cannot be established is denied to every caller, also one whose
        // address is allow-listed.
        let Some(message) = decode_without_body(frame) else {
            return false;
        };
        let Some(topic) = logical_topic(&message).filter(|topic| !topic.trim().is_empty()) else {
            return false;
        };
        let Some(auth_context) = auth_context else {
            return false;
        };
        let access_key = request
            .ext_fields()
            .and_then(|fields| fields.get("AccessKey"))
            .map(|value| value.as_str().trim())
            .filter(|value| !value.is_empty());
        match auth_runtime.is_acl_white_remote_address(access_key, auth_context.source_ip()) {
            Ok(true) => return true,
            Ok(false) => {}
            Err(_) => return false,
        }
        let mut view = request.clone();
        view.set_code_mut(RequestCode::ViewMessageById.to_i32());
        view.add_ext_field("topic", topic.to_owned());
        auth_runtime
            .authorization_service()
            .authorize_remoting(auth_context, &view)
            .await
            .is_ok()
    }

    pub fn new(default_query_max_num: usize, query_store: S) -> Self {
        Self::new_with_factory(
            default_query_max_num,
            query_store,
            application_remoting_command_factory(),
        )
    }

    pub(crate) fn new_with_factory(
        default_query_max_num: usize,
        query_store: S,
        command_factory: RemotingCommandFactory,
    ) -> Self {
        Self {
            command_factory,
            default_query_max_num: default_query_max_num as i32,
            query_store,
            auth_runtime: None,
        }
    }
}

impl<S: QueryMessageStore + Clone> Clone for QueryMessageProcessor<S> {
    fn clone(&self) -> Self {
        Self {
            command_factory: self.command_factory,
            default_query_max_num: self.default_query_max_num,
            query_store: self.query_store.clone(),
            auth_runtime: self.auth_runtime.clone(),
        }
    }
}

impl<S> QueryMessageProcessor<S>
where
    S: QueryMessageStore + Clone,
{
    async fn process_command(
        &self,
        request: &mut RemotingCommand,
        auth_context: Option<&RemotingAuthContext>,
        original_code: i32,
        original_opaque: i32,
    ) -> crate::broker_error::BrokerResult<ResponseAction> {
        let request_code = RequestCode::from(original_code);
        debug!("QueryMessageProcessor received request code: {:?}", request_code);
        let parts = match request_code {
            RequestCode::QueryMessage => self.query_message_parts(request).await?,
            RequestCode::ViewMessageById => self.view_message_by_id_parts(request, auth_context).await?,
            _ => {
                warn!(
                    "QueryMessageProcessor received unknown request code: {:?}",
                    request_code
                );
                QueryResponseParts::command(remoting_error_response(
                    PublicErrorView::descriptor_only(&rocketmq_error::PROTOCOL_REQUEST_UNSUPPORTED),
                    RemotingErrorTarget::Reply {
                        factory: &self.command_factory,
                        opaque: original_opaque,
                    },
                ))
            }
        };
        parts.into_response_action()
    }

    async fn query_message_parts(
        &self,
        request: &mut RemotingCommand,
    ) -> crate::broker_error::BrokerResult<QueryResponseParts> {
        let mut response = self
            .command_factory
            .create_success_response_command_with_header(QueryMessageResponseHeader::default());
        let mut request_header = request.decode_command_custom_header::<QueryMessageRequestHeader>()?;
        let Some(ext_fields) = request.ext_fields() else {
            return Ok(QueryResponseParts::command(
                response
                    .set_code(ResponseCode::SystemError)
                    .set_remark("ext fields is none"),
            ));
        };
        let is_unique_key = ext_fields
            .get(UNIQUE_MSG_QUERY_FLAG)
            .is_some_and(|value| value == "true");
        if request_header.index_type.as_deref().is_some_and(|index_type| {
            !matches!(
                index_type,
                MessageConst::INDEX_KEY_TYPE | MessageConst::INDEX_UNIQUE_TYPE | MessageConst::INDEX_TAG_TYPE
            )
        }) {
            return Ok(QueryResponseParts::command(
                response
                    .set_code(ResponseCode::SystemError)
                    .set_remark("indexType must be K, U, or T"),
            ));
        }
        let query_index_type = query_index_type(&request_header, is_unique_key).map(CheetahString::from_slice);
        if is_unique_key
            || query_index_type
                .as_deref()
                .is_some_and(|idx_type| idx_type == MessageConst::INDEX_UNIQUE_TYPE)
        {
            request_header.max_num = self.default_query_max_num;
        }
        let store_request = QueryMessageRequest {
            topic: request_header.topic.clone(),
            key: request_header.key.clone(),
            index_type: query_index_type,
            max_num: request_header.max_num,
            begin: request_header.begin_timestamp,
            end: request_header.end_timestamp,
            last_key: request_header.last_key.clone(),
        };
        let query_message_result = self.query_store.query_message(&store_request).await;
        let query_message_result = match query_message_result {
            Ok(Some(query_message_result)) => query_message_result,
            Ok(None) => {
                return Ok(QueryResponseParts::command(
                    response
                        .set_code(ResponseCode::QueryNotFound)
                        .set_remark("query message failed, no result returned"),
                ));
            }
            Err(_) => {
                return Ok(QueryResponseParts::command(
                    response
                        .set_code(ResponseCode::SystemError)
                        .set_remark("message store is none"),
                ));
            }
        };

        let Some(response_header) = response.read_custom_header_mut::<QueryMessageResponseHeader>() else {
            return Err(crate::broker_error::invariant_violated(
                "query response lost its required response header",
            ));
        };
        response_header.index_last_update_phyoffset = query_message_result.index_last_update_phyoffset;
        response_header.index_last_update_timestamp = query_message_result.index_last_update_timestamp;

        if let Some(remark) = unsafe_index_query_remark(&query_message_result) {
            return Ok(QueryResponseParts::command(
                response.set_code(ResponseCode::SystemError).set_remark(remark),
            ));
        }
        if query_message_result.buffer_total_size > 0 {
            if let Some(body) = query_message_result.get_message_data() {
                return Ok(QueryResponseParts::bytes(response, body));
            }
            return Ok(QueryResponseParts::command(response));
        }
        Ok(QueryResponseParts::command(
            response
                .set_code(ResponseCode::QueryNotFound)
                .set_remark("can not find message, maybe time range not correct"),
        ))
    }

    async fn view_message_by_id_parts(
        &self,
        request: &mut RemotingCommand,
        auth_context: Option<&RemotingAuthContext>,
    ) -> crate::broker_error::BrokerResult<QueryResponseParts> {
        let response = self.command_factory.create_success_response_command();
        let request_header = request.decode_command_custom_header::<ViewMessageRequestHeader>()?;

        let select_mapped_buffer_result = match self.query_store.select_message_by_offset(request_header.offset) {
            Ok(result) => result,
            Err(_) => {
                return Ok(QueryResponseParts::command(
                    response
                        .set_code(ResponseCode::SystemError)
                        .set_remark("message store is none"),
                ));
            }
        };
        if let Some(result) = select_mapped_buffer_result {
            let body = result.into_owner_bytes();
            if let Some(request_topic) = request_header.topic.as_deref().filter(|topic| !topic.trim().is_empty()) {
                let Some(message) = decode_without_body(&body) else {
                    return Ok(QueryResponseParts::command(
                        response
                            .set_code(ResponseCode::SystemError)
                            .set_remark("decode message by the offset failed"),
                    ));
                };
                if !matches_request_topic(request_topic, &message) {
                    return Ok(QueryResponseParts::command(
                        response
                            .set_code(ResponseCode::NoPermission)
                            .set_remark("The topic does not match the message"),
                    ));
                }
            } else if !self.may_view_unnamed_topic(request, auth_context, &body).await {
                return Ok(QueryResponseParts::command(
                    response
                        .set_code(ResponseCode::NoPermission)
                        .set_remark("No permission to view the message"),
                ));
            }
            return Ok(QueryResponseParts::bytes(response, body));
        }
        Ok(QueryResponseParts::command(
            response
                .set_code(ResponseCode::SystemError)
                .set_remark(format!("can not find message by offset: {}", request_header.offset)),
        ))
    }
}

#[cfg(test)]
mod tests {
    use std::future::Future;
    use std::time::Duration;

    use super::*;
    use crate::processor::dispatcher::BrokerRequestProcessor;
    use bytes::Bytes;
    use rocketmq_auth::Acl;
    use rocketmq_auth::AuthConfig;
    use rocketmq_auth::AuthRuntime;
    use rocketmq_auth::AuthRuntimeBuilder;
    use rocketmq_auth::Policy;
    use rocketmq_auth::PolicyDecision;
    use rocketmq_auth::PolicyResource;
    use rocketmq_auth::SubjectType;
    use rocketmq_auth::User;
    use rocketmq_auth::UserStatus;
    use rocketmq_auth::UserType;
    use rocketmq_runtime::RuntimeConfig;
    use rocketmq_runtime::RuntimeContext;
    use rocketmq_runtime::RuntimeOwner;
    use rocketmq_security_api::Action;
    use rocketmq_security_api::Principal;
    use rocketmq_store::MessageStore;
    use rocketmq_store::QueryMessageResult;
    use rocketmq_transport::api::AdmissionController;
    use rocketmq_transport::api::AdmissionLimits;
    use rocketmq_transport::api::AuthorizedCommandDispatcher;
    use rocketmq_transport::api::EmbeddedDispatchResult;
    use rocketmq_transport::api::ResponseBodyKind;
    use rocketmq_transport::api::ServerConfig;
    use rocketmq_transport::api::TransportSecurity;
    use rocketmq_transport::api::TransportServer;
    use rocketmq_transport::test_support::Connection;
    use rocketmq_transport::test_support::EmbeddedRequestHarness;
    use tokio::net::TcpStream;
    use tokio::sync::oneshot;

    #[derive(Clone, Default)]
    struct TestQueryStore {
        query_body: Option<Bytes>,
        view_body: Option<Bytes>,
    }

    impl QueryMessageStore for TestQueryStore {
        async fn query_message(
            &self,
            _request: &QueryMessageRequest,
        ) -> Result<Option<QueryMessageResult>, StoreError> {
            let Some(body) = self.query_body.clone() else {
                return Ok(None);
            };
            let selected = SelectMappedBufferResult::from_bytes(0, body).expect("test body length is representable");
            let mut result = QueryMessageResult {
                index_last_update_phyoffset: 17,
                index_last_update_timestamp: 23,
                ..QueryMessageResult::default()
            };
            result.add_message(selected);
            Ok(Some(result))
        }

        fn select_message_by_offset(&self, _offset: i64) -> Result<Option<SelectMappedBufferResult>, StoreError> {
            Ok(self
                .view_body
                .clone()
                .and_then(|body| SelectMappedBufferResult::from_bytes(0, body)))
        }
    }

    #[derive(Clone, Copy)]
    struct UnsafePartialQueryStore;

    impl QueryMessageStore for UnsafePartialQueryStore {
        async fn query_message(
            &self,
            _request: &QueryMessageRequest,
        ) -> Result<Option<QueryMessageResult>, StoreError> {
            let selected = SelectMappedBufferResult::from_bytes(0, Bytes::from_static(b"partial"))
                .expect("test body length is representable");
            let mut result = QueryMessageResult::default();
            result.add_message(selected);
            result.set_index_query_safety(false, 128, 256);
            Ok(Some(result))
        }

        fn select_message_by_offset(&self, _offset: i64) -> Result<Option<SelectMappedBufferResult>, StoreError> {
            Ok(None)
        }
    }

    #[derive(Clone, Copy)]
    struct UnsafeEmptyQueryStore;

    impl QueryMessageStore for UnsafeEmptyQueryStore {
        async fn query_message(
            &self,
            _request: &QueryMessageRequest,
        ) -> Result<Option<QueryMessageResult>, StoreError> {
            let mut result = QueryMessageResult::default();
            result.set_index_query_safety(false, 0, 256);
            Ok(Some(result))
        }

        fn select_message_by_offset(&self, _offset: i64) -> Result<Option<SelectMappedBufferResult>, StoreError> {
            Ok(None)
        }
    }

    fn header(index_type: Option<&'static str>) -> QueryMessageRequestHeader {
        QueryMessageRequestHeader {
            topic: CheetahString::from_static_str("TopicA"),
            key: CheetahString::from_static_str("KeyA"),
            max_num: 32,
            begin_timestamp: 0,
            end_timestamp: i64::MAX,
            index_type: index_type.map(CheetahString::from_static_str),
            last_key: None,
            topic_request_header: None,
        }
    }

    #[test]
    fn query_shared_seam_accepts_an_arc_held_leaf() {
        fn call_shared<'a>(
            leaf: &'a Arc<QueryMessageProcessor<TestQueryStore>>,
            request: &'a mut RemotingRequest,
        ) -> impl Future<Output = crate::broker_error::BrokerResult<ResponseAction>> + 'a {
            leaf.process_shared(request)
        }

        let _ = call_shared;
    }

    #[test]
    fn query_index_type_uses_java_index_type_when_present() {
        assert_eq!(
            query_index_type(&header(Some(MessageConst::INDEX_UNIQUE_TYPE)), false),
            Some(MessageConst::INDEX_UNIQUE_TYPE)
        );
        assert_eq!(
            query_index_type(&header(Some(MessageConst::INDEX_TAG_TYPE)), false),
            Some(MessageConst::INDEX_TAG_TYPE)
        );
    }

    #[test]
    fn query_index_type_maps_legacy_unique_flag_to_unique_index() {
        assert_eq!(
            query_index_type(&header(None), true),
            Some(MessageConst::INDEX_UNIQUE_TYPE)
        );
    }

    #[test]
    fn query_index_type_preserves_normal_key_index_type_for_rocksdb_cursor_queries() {
        assert_eq!(
            query_index_type(&header(Some(MessageConst::INDEX_KEY_TYPE)), false),
            Some(MessageConst::INDEX_KEY_TYPE)
        );
    }

    #[test]
    fn unsafe_index_query_remark_is_absent_for_safe_result() {
        let result = QueryMessageResult::default();

        assert!(unsafe_index_query_remark(&result).is_none());
    }

    #[test]
    fn unsafe_index_query_remark_includes_safe_and_confirm_offsets() {
        let mut result = QueryMessageResult::default();
        result.set_index_query_safety(false, 128, 256);

        let remark = unsafe_index_query_remark(&result).expect("unsafe remark");

        assert!(remark.contains("index safe offset 128"));
        assert!(remark.contains("confirm offset 256"));
        assert!(remark.contains("background Index rebuild"));
    }

    #[tokio::test]
    async fn unsafe_partial_index_hit_is_not_returned_as_success() {
        let factory = application_remoting_command_factory();
        let processor = QueryMessageProcessor::new_with_factory(64, UnsafePartialQueryStore, factory);
        let mut request = factory.create_request_command(RequestCode::QueryMessage, header(None));
        request.make_custom_header_to_net();

        let response = processor
            .query_message_parts(&mut request)
            .await
            .expect("unsafe query should produce an explicit response");

        assert_eq!(ResponseCode::from(response.head.code()), ResponseCode::SystemError);
        assert!(response.body.is_none());
        assert!(response
            .head
            .remark()
            .is_some_and(|remark| remark.contains("index history is incomplete")));
    }

    #[tokio::test]
    async fn unsafe_empty_index_result_is_not_returned_as_not_found() {
        let factory = application_remoting_command_factory();
        let processor = QueryMessageProcessor::new_with_factory(64, UnsafeEmptyQueryStore, factory);
        let mut request = factory.create_request_command(RequestCode::QueryMessage, header(None));
        request.make_custom_header_to_net();

        let response = processor
            .query_message_parts(&mut request)
            .await
            .expect("unsafe empty query should produce an explicit response");

        assert_eq!(ResponseCode::from(response.head.code()), ResponseCode::SystemError);
        assert!(response.body.is_none());
        assert_ne!(ResponseCode::from(response.head.code()), ResponseCode::QueryNotFound);
    }

    #[test]
    fn query_processor_source_uses_only_the_query_store_capability() {
        let source = include_str!("query_message_processor.rs");

        assert!(!source.contains(concat!("ArcMut<Broker", "RuntimeInner")));
        assert!(!source.contains(concat!("broker_runtime", "_inner")));
        assert!(source.contains("QueryMessageStoreCapability"));
        assert!(source.contains(concat!("Weak<Escape", "Bridge")));
    }

    #[tokio::test]
    async fn query_store_capability_fails_closed_after_provider_shutdown() {
        let capability = QueryMessageStoreCapability::<MessageStore> {
            escape_bridge: Weak::new(),
        };
        let topic = CheetahString::from_static_str("TopicA");
        let key = CheetahString::from_static_str("KeyA");

        let request = QueryMessageRequest::legacy(&topic, &key, 32, 0, i64::MAX);
        let Err(query_error) = capability.query_message(&request).await else {
            panic!("closed provider must reject query");
        };
        assert_eq!(&rocketmq_error::STORAGE_LIFECYCLE_NOT_STARTED, query_error.descriptor());
        let Err(select_error) = capability.select_message_by_offset(0) else {
            panic!("closed provider must reject select");
        };
        assert_eq!(
            &rocketmq_error::STORAGE_LIFECYCLE_NOT_STARTED,
            select_error.descriptor()
        );
    }

    #[tokio::test]
    async fn query_success_returns_one_owned_bytes_plan() {
        let body = Bytes::from_static(b"query-body");
        let processor = QueryMessageProcessor::new(
            64,
            TestQueryStore {
                query_body: Some(body.clone()),
                view_body: None,
            },
        );
        let mut request = RemotingCommand::create_request_command(RequestCode::QueryMessage, header(None));
        request.make_custom_header_to_net();

        let outcome = processor
            .process_command(&mut request, None, RequestCode::QueryMessage as i32, 0)
            .await
            .expect("query remoting response");
        let ResponseAction::Reply(response) = outcome else {
            panic!("query success must return an inline reply");
        };

        assert_eq!(ResponseCode::Success as i32, response.response_code());
        assert_eq!(ResponseBodyKind::Bytes, response.body_kind());
        assert_eq!(body.len(), response.body_len());
        assert_eq!(1, response.body_part_count());
    }

    #[tokio::test]
    async fn query_real_dispatcher_rebinds_the_original_opaque() {
        const ORIGINAL_OPAQUE: i32 = 8_701;

        let owner = RuntimeOwner::plan(RuntimeConfig::server_default("broker-query-dispatch-test"))
            .expect("runtime configuration is valid")
            .build()
            .expect("query test runtime owner");
        let server_context = owner.root_context().component("query-server");
        let runner_context = owner.root_context().component("query-runner");
        let processor = QueryMessageProcessor::new(
            64,
            TestQueryStore {
                query_body: Some(Bytes::from_static(b"query-dispatch-body")),
                view_body: None,
            },
        );
        let server = TransportServer::new(
            Arc::new(ServerConfig {
                bind_address: "127.0.0.1".to_owned(),
                listen_port: 0,
                ..ServerConfig::default()
            }),
            server_context,
            processor,
        );
        let (shutdown_sender, shutdown_receiver) = oneshot::channel();
        let (startup_sender, startup_receiver) = oneshot::channel();
        let (result_sender, result_receiver) = oneshot::channel();
        runner_context
            .spawn_service("query-server", async move {
                let result = server
                    .try_run_with_shutdown_report_and_startup(
                        async move {
                            let _ = shutdown_receiver.await;
                        },
                        startup_sender,
                    )
                    .await;
                let _ = result_sender.send(result);
            })
            .expect("spawn query server");

        let address = startup_receiver
            .await
            .expect("query startup channel")
            .expect("query server startup");
        let mut client = Connection::new(TcpStream::connect(address).await.expect("connect query client"));
        let mut request = RemotingCommand::create_request_command(RequestCode::QueryMessage, header(None))
            .set_opaque(ORIGINAL_OPAQUE);
        request.make_custom_header_to_net();
        client.send_command(request).await.expect("send query request");

        let response = tokio::time::timeout(Duration::from_secs(1), client.receive_command())
            .await
            .expect("query response deadline")
            .expect("query connection remains open")
            .expect("query response frame");
        assert_eq!(ORIGINAL_OPAQUE, response.opaque());
        assert_eq!(ResponseCode::Success as i32, response.code());
        assert_eq!(Some(&Bytes::from_static(b"query-dispatch-body")), response.body());

        client.shutdown().await.expect("shutdown query client");
        let _ = shutdown_sender.send(());
        let report = tokio::time::timeout(Duration::from_secs(2), result_receiver)
            .await
            .expect("query shutdown deadline")
            .expect("query shutdown result channel")
            .expect("query shutdown report");
        assert!(report.is_healthy(), "{}", report.to_json());
        let task_report = owner.shutdown_tasks().await;
        assert!(task_report.is_healthy(), "{}", task_report.to_json());
        let final_report = owner.shutdown_background();
        assert!(final_report.is_healthy(), "{}", final_report.to_json());
    }

    #[tokio::test]
    async fn view_consumes_the_selected_owner_into_one_bytes_plan() {
        let body = Bytes::from_static(b"view-body");
        let processor = QueryMessageProcessor::new(
            64,
            TestQueryStore {
                query_body: None,
                view_body: Some(body.clone()),
            },
        );
        let mut request = RemotingCommand::create_request_command(
            RequestCode::ViewMessageById,
            ViewMessageRequestHeader { topic: None, offset: 7 },
        );
        request.make_custom_header_to_net();

        let outcome = processor
            .process_command(&mut request, None, RequestCode::ViewMessageById as i32, 0)
            .await
            .expect("view remoting response");
        let ResponseAction::Reply(response) = outcome else {
            panic!("view success must return an inline reply");
        };

        assert_eq!(ResponseCode::Success as i32, response.response_code());
        assert_eq!(ResponseBodyKind::Bytes, response.body_kind());
        assert_eq!(body.len(), response.body_len());
    }

    async fn view_code(stored_topic: &'static str, properties: &[(&'static str, &'static str)], topic: &str) -> i32 {
        let mut message = crate::test_support::stored_message(
            CheetahString::from_static_str(stored_topic),
            Bytes::from_static(b"view-body"),
        );
        for (key, value) in properties {
            message.properties.set(key, value).expect("message property");
        }
        let mut frame = bytes::BytesMut::new();
        rocketmq_protocol::message::frame::encode_frame(&message, &mut frame).expect("stored frame");
        let processor = QueryMessageProcessor::new(
            64,
            TestQueryStore {
                query_body: None,
                view_body: Some(frame.freeze()),
            },
        );
        let mut request = RemotingCommand::create_request_command(
            RequestCode::ViewMessageById,
            ViewMessageRequestHeader {
                topic: Some(CheetahString::from_slice(topic)),
                offset: 7,
            },
        );
        request.make_custom_header_to_net();
        let parts = processor
            .view_message_by_id_parts(&mut request, None)
            .await
            .expect("view response");
        assert_eq!(parts.body.is_some(), parts.head.code() == ResponseCode::Success as i32);
        parts.head.code()
    }

    #[tokio::test]
    async fn view_returns_only_messages_of_the_requested_topic() {
        const SUCCESS: i32 = ResponseCode::Success as i32;
        const NO_PERMISSION: i32 = ResponseCode::NoPermission as i32;
        let half = TopicValidator::RMQ_SYS_TRANS_HALF_TOPIC;
        let real_topic = [(MessageConst::PROPERTY_REAL_TOPIC, "TopicA")];
        let lmq = [(MessageConst::PROPERTY_INNER_MULTI_DISPATCH, "%LMQ%a,%LMQ%b")];

        assert_eq!(view_code("TopicA", &[], "TopicA").await, SUCCESS);
        assert_eq!(view_code("TopicA", &[], "").await, SUCCESS);
        assert_eq!(view_code("TopicB", &[], "TopicA").await, NO_PERMISSION);
        assert_eq!(view_code("TopicB", &real_topic, "TopicA").await, NO_PERMISSION);
        assert_eq!(view_code(half, &real_topic, "TopicA").await, SUCCESS);
        assert_eq!(view_code(half, &[], half).await, NO_PERMISSION);
        assert_eq!(view_code("TopicA", &lmq, "%LMQ%b").await, SUCCESS);
        assert_eq!(view_code("TopicA", &lmq, "%LMQ%c").await, NO_PERMISSION);
    }

    struct AllowEmbeddedPolicy;

    impl rocketmq_security_api::RequestPolicy for AllowEmbeddedPolicy {
        fn evaluate_authenticated(
            &self,
            _context: rocketmq_security_api::AuthenticatedRequestContext<'_>,
        ) -> rocketmq_security_api::AuthorizationDecision {
            rocketmq_security_api::AuthorizationDecision::Allow
        }
    }

    /// Builds a broker router that serves one stored message by offset.
    fn view_router(
        auth_runtime: Option<&Arc<AuthRuntime>>,
        stored_topic: &'static str,
        properties: &[(&'static str, &'static str)],
    ) -> BrokerRequestProcessor<QueryMessageProcessor<TestQueryStore>> {
        let mut message = crate::test_support::stored_message(
            CheetahString::from_static_str(stored_topic),
            Bytes::from_static(b"view-body"),
        );
        for (key, value) in properties {
            message.properties.set(key, value).expect("message property");
        }
        let mut frame = bytes::BytesMut::new();
        rocketmq_protocol::message::frame::encode_frame(&message, &mut frame).expect("stored frame");
        let mut router = BrokerRequestProcessor::new();
        match auth_runtime {
            Some(auth_runtime) => router.set_auth_runtime(Arc::clone(auth_runtime)),
            None => router.set_auth_disabled_by_validated_config(),
        }
        router.register_processor(
            RequestCode::ViewMessageById.to_i32(),
            QueryMessageProcessor::new(
                64,
                TestQueryStore {
                    query_body: None,
                    view_body: Some(frame.freeze()),
                },
            )
            .with_auth_runtime(auth_runtime.cloned()),
        );
        router
    }

    /// Sends `ViewMessageById` through the broker router and returns the response code and body
    /// length.
    async fn view_through_router(
        auth_runtime: Option<&Arc<AuthRuntime>>,
        user: &'static str,
        topic: Option<&'static str>,
        stored_topic: &'static str,
        properties: &[(&'static str, &'static str)],
    ) -> (i32, usize) {
        let router = view_router(auth_runtime, stored_topic, properties);

        let owner = RuntimeOwner::plan(RuntimeConfig::server_default("broker-view-message-test"))
            .expect("test runtime configuration")
            .build()
            .expect("test runtime");
        let request_context = owner.root_context().component("broker-view-message-request");
        let dispatcher = Arc::new(AuthorizedCommandDispatcher::new(
            router,
            Vec::new(),
            Arc::new(TransportSecurity::secure_enforced(
                Some(Arc::new(AllowEmbeddedPolicy)),
                None,
            )),
            Arc::new(AdmissionController::new(AdmissionLimits::default())),
        ));
        let harness = EmbeddedRequestHarness::new(
            dispatcher,
            request_context.task_group().clone(),
            Principal::new("broker-view-message-test"),
        );
        let mut request = RemotingCommand::create_request_command(
            RequestCode::ViewMessageById,
            ViewMessageRequestHeader {
                topic: topic.map(CheetahString::from_static_str),
                offset: 7,
            },
        );
        request.make_custom_header_to_net();
        request.add_ext_field("AccessKey", user);
        let outcome = harness.dispatch(None, request).await.expect("view dispatch");
        let EmbeddedDispatchResult::Reply(response) = outcome else {
            panic!("view request must reply");
        };
        let result = (response.response_code(), response.body_len());
        drop(harness);
        assert!(owner.shutdown_tasks().await.is_healthy());
        assert!(owner.shutdown_background().is_healthy());
        result
    }

    #[tokio::test]
    async fn view_without_a_topic_needs_permission_for_the_topic_of_the_message() {
        let runtime_context = RuntimeContext::from_current("broker-view-message-auth-test");
        let auth_runtime = Arc::new(
            AuthRuntimeBuilder::new(
                AuthConfig {
                    cluster_name: CheetahString::from_static_str("DefaultCluster"),
                    authorization_enabled: true,
                    ..AuthConfig::default()
                },
                runtime_context.service_context("broker.view-message-auth"),
            )
            .build()
            .await
            .expect("test auth runtime"),
        );
        for (name, resource) in [
            ("topic-reader", PolicyResource::of_topic("TopicA")),
            ("cluster-reader", PolicyResource::of_cluster("DefaultCluster")),
        ] {
            let mut user = User::of_with_type(name, "secret", UserType::Normal);
            user.set_user_status(UserStatus::Enable);
            auth_runtime
                .provider_registry()
                .authentication_metadata_provider()
                .create_user(user)
                .await
                .expect("test user");
            auth_runtime
                .provider_registry()
                .authorization_metadata_provider()
                .create_acl(Acl::of(
                    name,
                    SubjectType::User,
                    Policy::of(vec![resource], vec![Action::Get], None, PolicyDecision::Allow),
                ))
                .await
                .expect("test acl");
        }
        let success = ResponseCode::Success as i32;
        let denied = ResponseCode::NoPermission as i32;
        let auth = Some(&auth_runtime);
        let half = TopicValidator::RMQ_SYS_TRANS_HALF_TOPIC;
        let real_topic_a = [(MessageConst::PROPERTY_REAL_TOPIC, "TopicA")];
        let real_topic_b = [(MessageConst::PROPERTY_REAL_TOPIC, "TopicB")];

        let (code, body_len) = view_through_router(auth, "topic-reader", Some("TopicA"), "TopicA", &[]).await;
        assert_eq!(code, success);
        assert!(body_len > 0);
        assert_eq!(
            view_through_router(auth, "topic-reader", Some("TopicB"), "TopicA", &[]).await,
            (denied, 0)
        );
        for topic in [None, Some(""), Some("  ")] {
            for (stored_topic, properties) in [("TopicA", &[][..]), (half, &real_topic_a[..])] {
                let (code, body_len) = view_through_router(auth, "topic-reader", topic, stored_topic, properties).await;
                assert_eq!(code, success);
                assert!(body_len > 0);
                assert_eq!(
                    view_through_router(auth, "cluster-reader", topic, stored_topic, properties).await,
                    (denied, 0)
                );
            }
            // Another topic, and a stored message whose topic cannot be established.
            for (stored_topic, properties) in [("TopicB", &[][..]), (half, &real_topic_b[..]), (half, &[][..])] {
                assert_eq!(
                    view_through_router(auth, "topic-reader", topic, stored_topic, properties).await,
                    (denied, 0)
                );
            }
        }
        for stored_topic in ["TopicA", "TopicB"] {
            let (code, body_len) = view_through_router(None, "cluster-reader", None, stored_topic, &[]).await;
            assert_eq!(code, success);
            assert!(body_len > 0);
        }

        auth_runtime.shutdown().await.expect("auth runtime shutdown");
        runtime_context
            .shutdown_tasks(std::time::Duration::from_secs(5))
            .await
            .assert_no_task_leak()
            .expect("auth runtime context drains");
    }

    /// Sends `ViewMessageById` without a topic over a loopback connection, so that the router sees
    /// a client address, and returns the response code and body length.
    async fn view_over_network(
        auth_runtime: &Arc<AuthRuntime>,
        stored_topic: &'static str,
        properties: &[(&'static str, &'static str)],
    ) -> (i32, usize) {
        let owner = RuntimeOwner::plan(RuntimeConfig::server_default("broker-view-network-test"))
            .expect("test runtime configuration")
            .build()
            .expect("test runtime");
        let server = TransportServer::new(
            Arc::new(ServerConfig {
                bind_address: "127.0.0.1".to_owned(),
                listen_port: 0,
                ..ServerConfig::default()
            }),
            owner.root_context().component("view-server"),
            view_router(Some(auth_runtime), stored_topic, properties),
        );
        let (shutdown_sender, shutdown_receiver) = oneshot::channel();
        let (startup_sender, startup_receiver) = oneshot::channel();
        let (result_sender, result_receiver) = oneshot::channel();
        owner
            .root_context()
            .component("view-runner")
            .spawn_service("view-server", async move {
                let result = server
                    .try_run_with_shutdown_report_and_startup(
                        async move {
                            let _ = shutdown_receiver.await;
                        },
                        startup_sender,
                    )
                    .await;
                let _ = result_sender.send(result);
            })
            .expect("spawn view server");

        let address = startup_receiver
            .await
            .expect("view startup channel")
            .expect("view server startup");
        let mut client = Connection::new(TcpStream::connect(address).await.expect("connect view client"));
        let mut request = RemotingCommand::create_request_command(
            RequestCode::ViewMessageById,
            ViewMessageRequestHeader { topic: None, offset: 7 },
        );
        request.make_custom_header_to_net();
        client.send_command(request).await.expect("send view request");
        let response = tokio::time::timeout(Duration::from_secs(5), client.receive_command())
            .await
            .expect("view response deadline")
            .expect("view connection remains open")
            .expect("view response frame");
        let result = (response.code(), response.body().map_or(0, Bytes::len));

        client.shutdown().await.expect("shutdown view client");
        let _ = shutdown_sender.send(());
        let report = tokio::time::timeout(Duration::from_secs(5), result_receiver)
            .await
            .expect("view shutdown deadline")
            .expect("view shutdown result channel")
            .expect("view shutdown report");
        assert!(report.is_healthy(), "{}", report.to_json());
        assert!(owner.shutdown_tasks().await.is_healthy());
        assert!(owner.shutdown_background().is_healthy());
        result
    }

    #[tokio::test]
    async fn view_without_a_topic_denies_an_allow_listed_address_when_the_topic_is_unknown() {
        let runtime_context = RuntimeContext::from_current("broker-view-message-allow-list-test");
        let auth_runtime = Arc::new(
            AuthRuntimeBuilder::new(
                AuthConfig {
                    authorization_enabled: true,
                    ..AuthConfig::default()
                },
                runtime_context.service_context("broker.view-message-allow-list"),
            )
            .build()
            .await
            .expect("test auth runtime"),
        );
        auth_runtime
            .update_global_white_remote_addresses(["127.0.0.1"])
            .expect("allow-list the loopback address");
        let schedule = TopicValidator::RMQ_SYS_SCHEDULE_TOPIC;
        let real_topic = [(MessageConst::PROPERTY_REAL_TOPIC, "TopicA")];

        for (stored_topic, properties) in [("TopicA", &[][..]), (schedule, &real_topic[..])] {
            let (code, body_len) = view_over_network(&auth_runtime, stored_topic, properties).await;
            assert_eq!(code, ResponseCode::Success as i32);
            assert!(body_len > 0);
        }
        assert_eq!(
            view_over_network(&auth_runtime, schedule, &[]).await,
            (ResponseCode::NoPermission as i32, 0)
        );

        auth_runtime.shutdown().await.expect("auth runtime shutdown");
        runtime_context
            .shutdown_tasks(std::time::Duration::from_secs(5))
            .await
            .assert_no_task_leak()
            .expect("auth runtime context drains");
    }

    #[tokio::test]
    async fn query_not_found_returns_an_empty_reply_response() {
        let processor = QueryMessageProcessor::new(64, TestQueryStore::default());
        let mut request = RemotingCommand::create_request_command(RequestCode::QueryMessage, header(None));
        request.make_custom_header_to_net();

        let outcome = processor
            .process_command(&mut request, None, RequestCode::QueryMessage as i32, 0)
            .await
            .expect("not-found remoting response");
        let ResponseAction::Reply(response) = outcome else {
            panic!("query not found must return an inline reply");
        };

        assert_eq!(ResponseCode::QueryNotFound as i32, response.response_code());
        assert_eq!(ResponseBodyKind::Empty, response.body_kind());
        assert_eq!(0, response.body_len());
    }
}
