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

//! Message-related admin service models and operations.

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::fs;
use std::ops::Range;
use std::path::Path;
use std::path::PathBuf;
use std::time::Duration;
use std::time::Instant;

use bytes::Bytes;
use cheetah_string::CheetahString;
use futures::stream;
use futures::StreamExt;
use rocketmq_client_rust::PullResult;
use rocketmq_client_rust::PullStatus;
use rocketmq_client_rust::TraceDataEncoder;
use rocketmq_client_rust::{ConsumerAdmin as _, OffsetAdmin as _, TopicAdmin as _};
use rocketmq_model::common::message::message_queue::MessageQueue;
use rocketmq_model::common::message::MessageConst;
#[allow(deprecated)]
use rocketmq_model::common::tools::message_track::MessageTrack;
use rocketmq_model::common::topic::TopicValidator;
use rocketmq_model::message::StoredMessage;
use rocketmq_protocol::common::message::message_decoder::decode_message_id;
use rocketmq_protocol::common::message::message_decoder::validate_message_id;
use rocketmq_protocol::message::frame::{FrameView, ReadPolicy};
use rocketmq_protocol::protocol::body::consume_message_directly_result::ConsumeMessageDirectlyResult;
use rocketmq_protocol::protocol::route_facade::BrokerDataExt;
use rocketmq_runtime::common::time_utils::current_millis;
use serde::Deserialize;
use serde::Serialize;

use crate::client_adapter::security::rpc_hook_from_credentials;
use crate::client_adapter::services::admin::admin_builder_with_credentials;
use crate::client_adapter::services::admin::AdminBuilder;
use crate::client_adapter::services::admin::ServiceAdminSession;
use crate::client_adapter::services::errors;
use crate::client_adapter::services::stable_error_message;
use rocketmq_client_rust::DefaultMQAdminExt;
use rocketmq_error::Result as CanonicalResult;

mod by_id;
pub use by_id::MessageDelivery;

const PULL_BATCH_SIZE: i32 = 32;
const PULL_TIMEOUT_MILLIS: u64 = 3000;
const QUERY_MAX_NUM: i32 = 32;
const DEFAULT_QUERY_WINDOW_MS: i64 = 36 * 60 * 60 * 1000;
const DEFAULT_CLUSTER: &str = "DefaultCluster";
const MESSAGE_TRACK_CONCURRENCY: usize = 8;

fn trim_optional_string(value: Option<String>) -> Option<String> {
    value
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
}

fn trim_required_cheetah(field: &'static str, value: impl Into<String>) -> CanonicalResult<CheetahString> {
    let value = value.into();
    let value = value.trim();
    if value.is_empty() {
        return Err(crate::client_adapter::services::errors::admin_validation_failed(
            field,
            format!("{field} must not be empty"),
        ));
    }
    Ok(CheetahString::from(value))
}

fn builder_with_namesrv(namesrv_addr: Option<&str>) -> AdminBuilder {
    let builder = AdminBuilder::new();
    match namesrv_addr {
        Some(addr) => builder.namesrv_addr(addr),
        None => builder,
    }
}

fn decode_compaction_log_messages(data: Vec<u8>) -> Vec<StoredMessage> {
    let mut buf = Bytes::from(data);
    let mut messages = Vec::new();
    let policy = ReadPolicy {
        read_body: false,
        decompress_body: false,
        check_crc: false,
    };
    // The dump command displays complete records up to the unfilled or incomplete file tail.
    while let Some(header) = buf.first_chunk::<4>() {
        let size = i32::from_be_bytes(*header);
        if size <= 0 || size as usize > buf.len() {
            break;
        }
        let record = buf.split_to(size as usize);
        let Ok(message) = FrameView::parse(&record).and_then(|frame| frame.materialize(policy)) else {
            break;
        };
        messages.push(message);
    }
    messages
}

fn deal_time_to_hour_stamps(timestamp: i64) -> i64 {
    const HOUR_MS: i64 = 1000 * 60 * 60;
    timestamp / HOUR_MS * HOUR_MS
}

fn build_consume_admin(
    credentials: Option<crate::core::security::AdminCredentials>,
    client_runtime: std::sync::Arc<rocketmq_client_rust::ClientRuntime>,
    consumer_group: Option<&CheetahString>,
    namesrv_addr: Option<&str>,
) -> CanonicalResult<DefaultMQAdminExt> {
    let rpc_hook = super::operator::guard_hook(credentials.as_ref().map(rpc_hook_from_credentials));
    let mut admin = match (rpc_hook, consumer_group) {
        (Some(hook), Some(group)) => {
            DefaultMQAdminExt::with_admin_ext_group_and_rpc_hook(client_runtime, group.clone(), hook)
        }
        (Some(hook), None) => DefaultMQAdminExt::with_rpc_hook(client_runtime, hook),
        (None, Some(group)) => DefaultMQAdminExt::with_admin_ext_group(client_runtime, group.clone()),
        (None, None) => DefaultMQAdminExt::new(client_runtime),
    };
    let runtime = admin.client_runtime();
    if let Some(addr) = namesrv_addr
        .map(str::trim)
        .filter(|addr| !addr.is_empty())
        .or_else(|| runtime.default_namesrv_addr())
    {
        admin.set_namesrv_addr(addr);
    }
    admin
        .client_config_mut()
        .set_instance_name(current_millis().to_string().into());
    if super::operator::active() {
        admin.client_config_mut().set_vip_channel_enabled(false);
    }
    crate::admin_transport::configure_service_client(admin.client_config_mut())?;
    Ok(admin)
}

fn route_topic_queues(
    topic_route: &rocketmq_protocol::protocol::route::topic_route_data::TopicRouteData,
    topic: &str,
) -> Vec<(MessageQueue, CheetahString)> {
    let mut broker_addr_map: HashMap<String, CheetahString> = HashMap::new();
    for broker_data in &topic_route.broker_datas {
        if let Some(addr) = broker_data.select_broker_addr() {
            broker_addr_map.insert(broker_data.broker_name().to_string(), addr);
        }
    }

    let mut message_queues = Vec::new();
    for queue_data in &topic_route.queue_datas {
        let broker_name = queue_data.broker_name().as_str();
        let Some(broker_addr) = broker_addr_map.get(broker_name).cloned() else {
            continue;
        };

        let read_queue_nums = queue_data.read_queue_nums() as i32;
        if read_queue_nums <= 0 {
            continue;
        }

        for queue_id in 0..read_queue_nums {
            message_queues.push((
                MessageQueue::from_parts(topic, broker_name, queue_id),
                broker_addr.clone(),
            ));
        }
    }
    message_queues
}

#[allow(deprecated)]
fn message_track_rows(tracks: Vec<MessageTrack>) -> Vec<MessageTrackRow> {
    tracks
        .into_iter()
        .map(|track| MessageTrackRow {
            consumer_group: track.consumer_group,
            track_type: track.track_type.map(|track_type| track_type.to_string()),
            exception_desc: track.exception_desc,
        })
        .collect()
}

async fn resolve_message_queues(
    admin: &DefaultMQAdminExt,
    topic: &str,
    route_topic: &str,
) -> CanonicalResult<Vec<(MessageQueue, CheetahString)>> {
    let topic_route = admin
        .examine_topic_route_info(CheetahString::from(route_topic))
        .await
        .map_err(|error| errors::broker_operation_failed_by("examine_topic_route_info", error))?
        .ok_or_else(|| errors::topic_route_not_found(route_topic))?;

    Ok(route_topic_queues(&topic_route, topic))
}

async fn resolve_broker_addr(
    admin: &DefaultMQAdminExt,
    route_topic: &str,
    broker_name: &str,
) -> CanonicalResult<CheetahString> {
    let topic_route = admin
        .examine_topic_route_info(CheetahString::from(route_topic))
        .await
        .map_err(|error| errors::broker_operation_failed_by("examine_topic_route_info", error))?
        .ok_or_else(|| errors::topic_route_not_found(route_topic))?;

    let broker_data = topic_route
        .broker_datas
        .iter()
        .find(|broker_data| broker_data.broker_name().as_str() == broker_name)
        .ok_or_else(|| errors::admin_validation_failed("brokerName", "broker is absent from the topic route"))?;

    broker_data
        .select_broker_addr()
        .ok_or_else(|| errors::broker_not_found(format!("available address for broker {broker_name}")))
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueryMessageByKeyRequest {
    topic: CheetahString,
    msg_key: CheetahString,
    begin_timestamp: i64,
    end_timestamp: i64,
    max_num: i32,
    cluster: Option<CheetahString>,
    key_type: CheetahString,
    last_key: Option<CheetahString>,
    namesrv_addr: Option<String>,
}

impl QueryMessageByKeyRequest {
    pub fn try_new(
        topic: impl Into<String>,
        msg_key: impl Into<String>,
        begin_timestamp: Option<i64>,
        end_timestamp: Option<i64>,
        max_num: i32,
        cluster: Option<String>,
        key_type: Option<String>,
        last_key: Option<String>,
    ) -> CanonicalResult<Self> {
        let key_type = trim_optional_string(key_type).unwrap_or_else(|| MessageConst::INDEX_KEY_TYPE.to_string());
        if key_type != MessageConst::INDEX_KEY_TYPE && key_type != MessageConst::INDEX_TAG_TYPE {
            return Err(crate::client_adapter::services::errors::admin_validation_failed(
                "keyType",
                "keyType only supports K for keys or T for tags",
            ));
        }

        Ok(Self {
            topic: trim_required_cheetah("topic", topic)?,
            msg_key: trim_required_cheetah("msgKey", msg_key)?,
            begin_timestamp: begin_timestamp.unwrap_or(0),
            end_timestamp: end_timestamp.unwrap_or(i64::MAX),
            max_num,
            cluster: trim_optional_string(cluster)
                .map(|cluster| trim_required_cheetah("cluster", cluster))
                .transpose()?,
            key_type: CheetahString::from(key_type),
            last_key: trim_optional_string(last_key)
                .map(|last_key| trim_required_cheetah("lastKey", last_key))
                .transpose()?,
            namesrv_addr: None,
        })
    }

    pub fn with_optional_namesrv_addr(mut self, namesrv_addr: Option<String>) -> Self {
        self.namesrv_addr = trim_optional_string(namesrv_addr);
        self
    }

    pub fn key_type(&self) -> &str {
        self.key_type.as_str()
    }

    pub fn last_key(&self) -> Option<&str> {
        self.last_key.as_ref().map(CheetahString::as_str)
    }

    pub(crate) fn admin_builder(&self) -> AdminBuilder {
        builder_with_namesrv(self.namesrv_addr.as_deref())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueryMessageByKeyRow {
    pub message_id: CheetahString,
    pub queue_id: i32,
    pub queue_offset: i64,
    pub index_key: Option<String>,
}

impl QueryMessageByKeyRow {
    fn from_message(request: &QueryMessageByKeyRequest, message: &StoredMessage) -> Self {
        // The K/T index uses the producer's UNIQ_KEY. The displayed message ID is the physical address.
        let index_key = (!request.key_type.is_empty()).then(|| {
            format!(
                "{}@{}@{}@{}@{}@{}",
                deal_time_to_hour_stamps(message.store_timestamp()),
                request.topic,
                request.key_type,
                request.msg_key,
                message.client_msg_id(),
                message.meta.commit_log_offset
            )
        });
        Self {
            message_id: message.offset_msg_id().as_str().into(),
            queue_id: message.queue_id(),
            queue_offset: message.queue_offset(),
            index_key,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueryMessageByKeyResult {
    pub rows: Vec<QueryMessageByKeyRow>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueryMessageByIdRequest {
    message_ids: Vec<CheetahString>,
    topic: CheetahString,
    timeout_millis: u64,
    namesrv_addr: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    cluster: Option<CheetahString>,
}

impl QueryMessageByIdRequest {
    pub fn try_new(message_ids: Vec<String>, topic: Option<String>, timeout_millis: u64) -> CanonicalResult<Self> {
        if message_ids.is_empty() {
            return Err(crate::client_adapter::services::errors::admin_validation_failed(
                "messageId",
                "At least one message ID is required",
            ));
        }

        let mut normalized_ids = Vec::with_capacity(message_ids.len());
        for msg_id in message_ids {
            validate_message_id(&msg_id).map_err(|reason| errors::admin_validation_failed("messageId", reason))?;
            normalized_ids.push(trim_required_cheetah("messageId", msg_id)?);
        }

        Ok(Self {
            message_ids: normalized_ids,
            topic: CheetahString::from(trim_optional_string(topic).unwrap_or_default()),
            timeout_millis,
            namesrv_addr: None,
            cluster: None,
        })
    }

    pub fn with_optional_namesrv_addr(mut self, namesrv_addr: Option<String>) -> Self {
        self.namesrv_addr = trim_optional_string(namesrv_addr);
        self
    }

    pub fn message_ids(&self) -> &[CheetahString] {
        &self.message_ids
    }

    pub(crate) fn admin_builder(&self) -> AdminBuilder {
        let builder = builder_with_namesrv(self.namesrv_addr.as_deref());
        if self.timeout_millis > 0 {
            builder.timeout_millis(self.timeout_millis)
        } else {
            builder
        }
    }
}

#[derive(Debug, Clone)]
pub enum MessageIdLookupStatus {
    Found {
        message: Box<StoredMessage>,
        broker_addr: String,
        query_time_ms: u64,
    },
    NotFound {
        reason: String,
        query_time_ms: u64,
    },
    Failed {
        error: String,
        query_time_ms: u64,
    },
    TimedOut,
}

#[derive(Debug, Clone)]
pub struct QueryMessageByIdEntry {
    pub message_id: CheetahString,
    pub outcome: MessageIdLookupStatus,
}

#[derive(Debug, Clone)]
pub struct QueryMessageByIdResult {
    pub entries: Vec<QueryMessageByIdEntry>,
}

impl QueryMessageByIdResult {
    pub fn success_count(&self) -> usize {
        self.entries
            .iter()
            .filter(|entry| {
                matches!(
                    entry.outcome,
                    MessageIdLookupStatus::Found { .. } | MessageIdLookupStatus::NotFound { .. }
                )
            })
            .count()
    }

    pub fn failure_count(&self) -> usize {
        self.entries.len().saturating_sub(self.success_count())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DecodeMessageIdRequest {
    message_ids: Vec<CheetahString>,
}

impl DecodeMessageIdRequest {
    pub fn try_new(message_ids: Vec<String>) -> CanonicalResult<Self> {
        let message_ids = message_ids
            .into_iter()
            .filter_map(|message_id| trim_optional_string(Some(message_id)))
            .map(CheetahString::from)
            .collect::<Vec<_>>();

        if message_ids.is_empty() {
            return Err(crate::client_adapter::services::errors::admin_validation_failed(
                "messageId",
                "At least one message ID is required",
            ));
        }

        Ok(Self { message_ids })
    }

    pub fn message_ids(&self) -> &[CheetahString] {
        &self.message_ids
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum MessageIdDecodeStatus {
    Decoded {
        broker_ip: String,
        broker_port: u16,
        commit_log_offset: i64,
        offset_hex: String,
    },
    Invalid {
        error: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DecodeMessageIdEntry {
    pub message_id: CheetahString,
    pub outcome: MessageIdDecodeStatus,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DecodeMessageIdResult {
    pub entries: Vec<DecodeMessageIdEntry>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DumpCompactionLogRequest {
    file: Option<PathBuf>,
}

impl DumpCompactionLogRequest {
    pub fn try_new(file: Option<String>) -> Self {
        Self {
            file: trim_optional_string(file).map(PathBuf::from),
        }
    }

    pub fn file(&self) -> Option<&Path> {
        self.file.as_deref()
    }
}

#[derive(Debug, Clone)]
pub struct DumpCompactionLogResult {
    pub messages: Vec<StoredMessage>,
    pub missing_file_name: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueryMessageByOffsetRequest {
    topic: CheetahString,
    broker_name: CheetahString,
    queue_id: i32,
    offset: i64,
    route_topic: Option<CheetahString>,
    namesrv_addr: Option<String>,
}

impl QueryMessageByOffsetRequest {
    pub fn try_new(
        topic: impl Into<String>,
        broker_name: impl Into<String>,
        queue_id: i32,
        offset: i64,
        route_topic: Option<String>,
    ) -> CanonicalResult<Self> {
        Ok(Self {
            topic: trim_required_cheetah("topic", topic)?,
            broker_name: trim_required_cheetah("brokerName", broker_name)?,
            queue_id,
            offset,
            route_topic: trim_optional_string(route_topic)
                .map(|route_topic| trim_required_cheetah("routeTopic", route_topic))
                .transpose()?,
            namesrv_addr: None,
        })
    }

    pub fn with_optional_namesrv_addr(mut self, namesrv_addr: Option<String>) -> Self {
        self.namesrv_addr = trim_optional_string(namesrv_addr);
        self
    }

    pub(crate) fn admin_builder(&self) -> AdminBuilder {
        builder_with_namesrv(self.namesrv_addr.as_deref())
    }
}

#[derive(Debug, Clone)]
pub struct QueryMessageByOffsetResult {
    pub queue: MessageQueue,
    pub pull_status: PullStatus,
    pub message: Option<StoredMessage>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueryMessageByUniqueKeyRequest {
    msg_id: CheetahString,
    consumer_group: Option<CheetahString>,
    client_id: Option<CheetahString>,
    topic: CheetahString,
    show_all: bool,
    cluster: Option<CheetahString>,
    start_time: Option<i64>,
    end_time: Option<i64>,
    namesrv_addr: Option<String>,
}

impl QueryMessageByUniqueKeyRequest {
    #[allow(clippy::too_many_arguments)]
    pub fn try_new(
        msg_id: impl Into<String>,
        consumer_group: Option<String>,
        client_id: Option<String>,
        topic: impl Into<String>,
        show_all: bool,
        cluster: Option<String>,
        start_time: Option<i64>,
        end_time: Option<i64>,
    ) -> CanonicalResult<Self> {
        Ok(Self {
            msg_id: trim_required_cheetah("msgId", msg_id)?,
            consumer_group: trim_optional_string(consumer_group)
                .map(|consumer_group| trim_required_cheetah("consumerGroup", consumer_group))
                .transpose()?,
            client_id: trim_optional_string(client_id)
                .map(|client_id| trim_required_cheetah("clientId", client_id))
                .transpose()?,
            topic: trim_required_cheetah("topic", topic)?,
            show_all,
            cluster: trim_optional_string(cluster)
                .map(|cluster| trim_required_cheetah("cluster", cluster))
                .transpose()?,
            start_time,
            end_time,
            namesrv_addr: None,
        })
    }

    pub fn with_optional_namesrv_addr(mut self, namesrv_addr: Option<String>) -> Self {
        self.namesrv_addr = trim_optional_string(namesrv_addr);
        self
    }

    pub(crate) fn admin_builder(&self) -> AdminBuilder {
        builder_with_namesrv(self.namesrv_addr.as_deref())
    }

    fn query_window(&self) -> (i64, i64) {
        match (self.start_time, self.end_time) {
            (None, None) => {
                let now = current_millis() as i64;
                (now - DEFAULT_QUERY_WINDOW_MS, now + DEFAULT_QUERY_WINDOW_MS)
            }
            (start, end) => (start.unwrap_or(0), end.unwrap_or(i64::MAX)),
        }
    }

    fn direct_consume_request(&self) -> Option<DirectConsumeMessageRequest> {
        Some(DirectConsumeMessageRequest {
            topic: self.topic.clone(),
            msg_id: self.msg_id.clone(),
            consumer_group: self.consumer_group.clone()?,
            client_id: self.client_id.clone()?,
            cluster: self.cluster.clone(),
            namesrv_addr: self.namesrv_addr.clone(),
        })
    }
}

#[derive(Debug, Clone)]
pub struct QueryMessageByUniqueKeyEntry {
    pub message: StoredMessage,
    pub tracks: Vec<MessageTrackRow>,
    pub track_error: Option<String>,
}

impl QueryMessageByUniqueKeyEntry {
    #[allow(deprecated)]
    fn from_track_result(message: StoredMessage, result: CanonicalResult<Vec<MessageTrack>>) -> Self {
        match result {
            Ok(tracks) => Self {
                message,
                tracks: message_track_rows(tracks),
                track_error: None,
            },
            Err(error) => Self {
                message,
                tracks: Vec::new(),
                track_error: Some(stable_error_message(&error)),
            },
        }
    }
}

#[derive(Debug, Clone)]
pub enum QueryMessageByUniqueKeyResult {
    Messages(Vec<QueryMessageByUniqueKeyEntry>),
    Direct(DirectConsumeMessageResult),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DirectConsumeMessageRequest {
    topic: CheetahString,
    msg_id: CheetahString,
    consumer_group: CheetahString,
    client_id: CheetahString,
    cluster: Option<CheetahString>,
    namesrv_addr: Option<String>,
}

impl DirectConsumeMessageRequest {
    pub fn try_new(
        topic: impl Into<String>,
        msg_id: impl Into<String>,
        consumer_group: impl Into<String>,
        client_id: impl Into<String>,
        cluster: Option<String>,
    ) -> CanonicalResult<Self> {
        Ok(Self {
            topic: trim_required_cheetah("topic", topic)?,
            msg_id: trim_required_cheetah("msgId", msg_id)?,
            consumer_group: trim_required_cheetah("consumerGroup", consumer_group)?,
            client_id: trim_required_cheetah("clientId", client_id)?,
            cluster: trim_optional_string(cluster)
                .map(|cluster| trim_required_cheetah("cluster", cluster))
                .transpose()?,
            namesrv_addr: None,
        })
    }

    pub fn with_optional_namesrv_addr(mut self, namesrv_addr: Option<String>) -> Self {
        self.namesrv_addr = trim_optional_string(namesrv_addr);
        self
    }

    pub(crate) fn admin_builder(&self) -> AdminBuilder {
        builder_with_namesrv(self.namesrv_addr.as_deref())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DirectConsumeMessageResultDetail {
    pub order: bool,
    pub auto_commit: bool,
    pub consume_result: Option<String>,
    pub remark: Option<String>,
    pub spent_time_millis: u64,
}

impl DirectConsumeMessageResultDetail {
    fn from_result(result: &ConsumeMessageDirectlyResult) -> Self {
        Self {
            order: result.order(),
            auto_commit: result.auto_commit(),
            consume_result: result.consume_result().map(ToString::to_string),
            remark: result.remark().map(ToString::to_string),
            spent_time_millis: result.spent_time_mills(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum DirectConsumeMessageStatus {
    Consumed(DirectConsumeMessageResultDetail),
    NotPushConsumer,
    RunningInfoFailed { error: String },
    Failed { error: String },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DirectConsumeMessageResult {
    pub topic: CheetahString,
    pub msg_id: CheetahString,
    pub consumer_group: CheetahString,
    pub client_id: CheetahString,
    pub status: DirectConsumeMessageStatus,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MessageTrackRequest {
    message_ids: Vec<CheetahString>,
    topic: CheetahString,
    cluster: Option<CheetahString>,
    timeout_millis: u64,
    namesrv_addr: Option<String>,
}

impl MessageTrackRequest {
    pub fn try_new(
        message_ids: Vec<String>,
        topic: impl Into<String>,
        cluster: Option<String>,
        timeout_millis: u64,
    ) -> CanonicalResult<Self> {
        if message_ids.is_empty() {
            return Err(crate::client_adapter::services::errors::admin_validation_failed(
                "messageId",
                "At least one message ID is required",
            ));
        }

        let mut normalized_ids = Vec::with_capacity(message_ids.len());
        for msg_id in message_ids {
            validate_message_id(&msg_id).map_err(|reason| errors::admin_validation_failed("messageId", reason))?;
            normalized_ids.push(trim_required_cheetah("messageId", msg_id)?);
        }

        Ok(Self {
            message_ids: normalized_ids,
            topic: trim_required_cheetah("topic", topic)?,
            cluster: trim_optional_string(cluster)
                .map(|cluster| trim_required_cheetah("cluster", cluster))
                .transpose()?,
            timeout_millis,
            namesrv_addr: None,
        })
    }

    pub fn with_optional_namesrv_addr(mut self, namesrv_addr: Option<String>) -> Self {
        self.namesrv_addr = trim_optional_string(namesrv_addr);
        self
    }

    pub fn message_ids(&self) -> &[CheetahString] {
        &self.message_ids
    }

    pub(crate) fn admin_builder(&self) -> AdminBuilder {
        let builder = builder_with_namesrv(self.namesrv_addr.as_deref());
        if self.timeout_millis > 0 {
            builder.timeout_millis(self.timeout_millis)
        } else {
            builder
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MessageTrackRow {
    pub consumer_group: String,
    pub track_type: Option<String>,
    pub exception_desc: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum MessageTrackLookupStatus {
    Found {
        broker_addr: String,
        query_time_ms: u64,
        tracks: Vec<MessageTrackRow>,
    },
    NotFound {
        reason: String,
        query_time_ms: u64,
    },
    Failed {
        error: String,
        query_time_ms: u64,
    },
    TimedOut,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MessageTrackEntry {
    pub message_id: CheetahString,
    pub outcome: MessageTrackLookupStatus,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MessageTrackResult {
    pub entries: Vec<MessageTrackEntry>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueryMessageTraceByIdRequest {
    msg_id: CheetahString,
    trace_topic: CheetahString,
    begin_timestamp: i64,
    end_timestamp: i64,
    max_num: i32,
    namesrv_addr: Option<String>,
}

impl QueryMessageTraceByIdRequest {
    pub fn try_new(
        msg_id: impl Into<String>,
        trace_topic: Option<String>,
        begin_timestamp: Option<i64>,
        end_timestamp: Option<i64>,
        max_num: i32,
    ) -> CanonicalResult<Self> {
        let trace_topic =
            trim_optional_string(trace_topic).unwrap_or_else(|| TopicValidator::RMQ_SYS_TRACE_TOPIC.to_string());
        Ok(Self {
            msg_id: trim_required_cheetah("msgId", msg_id)?,
            trace_topic: trim_required_cheetah("traceTopic", trace_topic)?,
            begin_timestamp: begin_timestamp.unwrap_or(0),
            end_timestamp: end_timestamp.unwrap_or(i64::MAX),
            max_num,
            namesrv_addr: None,
        })
    }

    pub fn with_optional_namesrv_addr(mut self, namesrv_addr: Option<String>) -> Self {
        self.namesrv_addr = trim_optional_string(namesrv_addr);
        self
    }

    pub(crate) fn admin_builder(&self) -> AdminBuilder {
        builder_with_namesrv(self.namesrv_addr.as_deref())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MessageTraceView {
    pub msg_type: String,
    pub group_name: String,
    pub client_host: String,
    pub time_stamp: i64,
    pub cost_time: i32,
    pub status: String,
    pub topic: Option<String>,
    pub tags: Option<String>,
    pub keys: Option<String>,
    pub store_host: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PrintMessagesRequest {
    topic: CheetahString,
    sub_expression: CheetahString,
    begin_timestamp: Option<u64>,
    end_timestamp: Option<u64>,
    lmq_parent_topic: Option<CheetahString>,
    namesrv_addr: Option<String>,
}

impl PrintMessagesRequest {
    pub fn try_new(
        topic: impl Into<String>,
        sub_expression: impl Into<String>,
        begin_timestamp: Option<u64>,
        end_timestamp: Option<u64>,
        lmq_parent_topic: Option<String>,
    ) -> CanonicalResult<Self> {
        Ok(Self {
            topic: trim_required_cheetah("topic", topic)?,
            sub_expression: trim_required_cheetah("subExpression", sub_expression)?,
            begin_timestamp,
            end_timestamp,
            lmq_parent_topic: trim_optional_string(lmq_parent_topic)
                .map(|lmq_parent_topic| trim_required_cheetah("lmqParentTopic", lmq_parent_topic))
                .transpose()?,
            namesrv_addr: None,
        })
    }

    pub fn with_optional_namesrv_addr(mut self, namesrv_addr: Option<String>) -> Self {
        self.namesrv_addr = trim_optional_string(namesrv_addr);
        self
    }

    pub fn topic(&self) -> &CheetahString {
        &self.topic
    }

    pub fn namesrv_addr(&self) -> Option<&str> {
        self.namesrv_addr.as_deref()
    }

    pub(crate) fn admin_builder(&self) -> AdminBuilder {
        builder_with_namesrv(self.namesrv_addr.as_deref())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PrintMessagesByQueueRequest {
    topic: CheetahString,
    broker_name: CheetahString,
    queue_id: i32,
    sub_expression: CheetahString,
    begin_timestamp: Option<u64>,
    end_timestamp: Option<u64>,
    print_messages: bool,
    calculate_by_tag: bool,
    namesrv_addr: Option<String>,
}

impl PrintMessagesByQueueRequest {
    #[allow(clippy::too_many_arguments)]
    pub fn try_new(
        topic: impl Into<String>,
        broker_name: impl Into<String>,
        queue_id: i32,
        sub_expression: impl Into<String>,
        begin_timestamp: Option<u64>,
        end_timestamp: Option<u64>,
        print_messages: bool,
        calculate_by_tag: bool,
    ) -> CanonicalResult<Self> {
        Ok(Self {
            topic: trim_required_cheetah("topic", topic)?,
            broker_name: trim_required_cheetah("brokerName", broker_name)?,
            queue_id,
            sub_expression: trim_required_cheetah("subExpression", sub_expression)?,
            begin_timestamp,
            end_timestamp,
            print_messages,
            calculate_by_tag,
            namesrv_addr: None,
        })
    }

    pub fn with_optional_namesrv_addr(mut self, namesrv_addr: Option<String>) -> Self {
        self.namesrv_addr = trim_optional_string(namesrv_addr);
        self
    }

    pub fn topic(&self) -> &CheetahString {
        &self.topic
    }

    pub fn broker_name(&self) -> &CheetahString {
        &self.broker_name
    }

    pub fn queue_id(&self) -> i32 {
        self.queue_id
    }

    pub fn namesrv_addr(&self) -> Option<&str> {
        self.namesrv_addr.as_deref()
    }

    pub(crate) fn admin_builder(&self) -> AdminBuilder {
        builder_with_namesrv(self.namesrv_addr.as_deref())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConsumeMessagesRequest {
    topic: CheetahString,
    broker_name: Option<CheetahString>,
    queue_id: Option<i32>,
    offset: Option<i64>,
    consumer_group: Option<CheetahString>,
    begin_timestamp: Option<i64>,
    end_timestamp: Option<i64>,
    message_number: i64,
    namesrv_addr: Option<String>,
}

impl ConsumeMessagesRequest {
    #[allow(clippy::too_many_arguments)]
    pub fn try_new(
        topic: impl Into<String>,
        broker_name: Option<String>,
        queue_id: Option<i32>,
        offset: Option<i64>,
        consumer_group: Option<String>,
        begin_timestamp: Option<i64>,
        end_timestamp: Option<i64>,
        message_number: i64,
    ) -> CanonicalResult<Self> {
        if message_number <= 0 {
            return Err(crate::client_adapter::services::errors::admin_validation_failed(
                "MessageNumber",
                "Please input a positive messageNumber!",
            ));
        }

        if queue_id.is_some() && trim_optional_string(broker_name.clone()).is_none() {
            return Err(crate::client_adapter::services::errors::admin_validation_failed(
                "brokerName",
                "Please set the brokerName before queueId!",
            ));
        }

        if offset.is_some() && queue_id.is_none() {
            return Err(crate::client_adapter::services::errors::admin_validation_failed(
                "offset",
                "Please set queueId before offset!",
            ));
        }

        let now = current_millis() as i64;
        if let Some(begin_timestamp) = begin_timestamp {
            if begin_timestamp > now {
                return Err(crate::client_adapter::services::errors::admin_validation_failed(
                    "beginTimestamp",
                    "Please set the beginTimestamp before now!",
                ));
            }
        }

        if let Some(end_timestamp) = end_timestamp {
            if end_timestamp > now {
                return Err(crate::client_adapter::services::errors::admin_validation_failed(
                    "endTimestamp",
                    "Please set the endTimestamp before now!",
                ));
            }
        }

        if let (Some(begin_timestamp), Some(end_timestamp)) = (begin_timestamp, end_timestamp) {
            if begin_timestamp > end_timestamp {
                return Err(crate::client_adapter::services::errors::admin_validation_failed(
                    "timestamp",
                    "Please make sure that the beginTimestamp is less than or equal to the endTimestamp",
                ));
            }
        }

        Ok(Self {
            topic: trim_required_cheetah("topic", topic)?,
            broker_name: trim_optional_string(broker_name)
                .map(|broker_name| trim_required_cheetah("brokerName", broker_name))
                .transpose()?,
            queue_id,
            offset,
            consumer_group: trim_optional_string(consumer_group)
                .map(|consumer_group| trim_required_cheetah("consumerGroup", consumer_group))
                .transpose()?,
            begin_timestamp,
            end_timestamp,
            message_number,
            namesrv_addr: None,
        })
    }

    pub fn with_optional_namesrv_addr(mut self, namesrv_addr: Option<String>) -> Self {
        self.namesrv_addr = trim_optional_string(namesrv_addr);
        self
    }

    pub fn topic(&self) -> &CheetahString {
        &self.topic
    }

    pub fn namesrv_addr(&self) -> Option<&str> {
        self.namesrv_addr.as_deref()
    }
}

#[derive(Debug, Clone)]
pub enum MessagePullEvent {
    QueueRange {
        mq: MessageQueue,
        min_offset: i64,
        max_offset: i64,
    },
    Messages {
        mq: MessageQueue,
        messages: Vec<StoredMessage>,
    },
    ConsumeOk,
    CountLimit {
        message_number: i64,
        queue_id: Option<i32>,
    },
    OffsetNotMatched {
        mq: MessageQueue,
        offset: i64,
    },
    NoMatched {
        mq: MessageQueue,
        status: PullStatus,
        offset: i64,
    },
    Finished {
        mq: MessageQueue,
        status: PullStatus,
        offset: i64,
    },
    PullError {
        error: String,
    },
    Separator,
    TagCounts(Vec<(String, i64)>),
}

pub struct MessageService;

impl MessageService {
    pub fn decode_message_ids(request: &DecodeMessageIdRequest) -> DecodeMessageIdResult {
        let entries = request
            .message_ids()
            .iter()
            .map(|message_id| {
                let outcome = validate_message_id(message_id.as_str())
                    .and_then(|_| decode_message_id(message_id.as_str()))
                    .map(|decoded| MessageIdDecodeStatus::Decoded {
                        broker_ip: decoded.address.ip().to_string(),
                        broker_port: decoded.address.port(),
                        commit_log_offset: decoded.offset,
                        offset_hex: format!("{:#018X}", decoded.offset),
                    })
                    .unwrap_or_else(|error| MessageIdDecodeStatus::Invalid { error });

                DecodeMessageIdEntry {
                    message_id: message_id.clone(),
                    outcome,
                }
            })
            .collect();

        DecodeMessageIdResult { entries }
    }

    pub fn dump_compaction_log_by_request(
        request: &DumpCompactionLogRequest,
    ) -> CanonicalResult<DumpCompactionLogResult> {
        let Some(file_path) = request.file() else {
            return Ok(DumpCompactionLogResult {
                messages: Vec::new(),
                missing_file_name: true,
            });
        };

        if !file_path.exists() {
            return Err(errors::storage_read_failed("compaction-log"));
        }

        if file_path.is_dir() {
            return Err(errors::storage_read_failed("compaction-log"));
        }

        let data = fs::read(file_path).map_err(|error| errors::storage_read_failed_by("compaction-log", error))?;

        Ok(DumpCompactionLogResult {
            messages: decode_compaction_log_messages(data),
            missing_file_name: false,
        })
    }

    pub async fn query_message_by_key_by_request_with_credentials(
        request: QueryMessageByKeyRequest,
        credentials: Option<crate::core::security::AdminCredentials>,
        client_runtime: std::sync::Arc<rocketmq_client_rust::ClientRuntime>,
    ) -> CanonicalResult<QueryMessageByKeyResult> {
        let mut admin = admin_builder_with_credentials(request.admin_builder(), credentials, client_runtime.clone())
            .build_and_start()
            .await
            .map_err(crate::IntoCanonicalError::into_canonical_error)?;
        let result = Self::query_message_by_key_with_admin(&admin, &request).await;
        admin.shutdown().await;
        result
    }

    pub(crate) async fn query_message_by_key_with_admin(
        admin: &DefaultMQAdminExt,
        request: &QueryMessageByKeyRequest,
    ) -> CanonicalResult<QueryMessageByKeyResult> {
        let query_result = admin
            .query_message_by_key(
                request.cluster.clone(),
                request.topic.clone(),
                request.msg_key.clone(),
                request.max_num,
                request.begin_timestamp,
                request.end_timestamp,
                request.key_type.clone(),
                request.last_key.clone(),
            )
            .await
            .map_err(|error| errors::broker_operation_failed_by("query_message_by_key", error))?;

        let rows = query_result
            .message_list()
            .iter()
            .map(|message| QueryMessageByKeyRow::from_message(request, message))
            .collect();

        Ok(QueryMessageByKeyResult { rows })
    }

    pub async fn query_message_by_id_by_request_with_credentials(
        request: QueryMessageByIdRequest,
        credentials: Option<crate::core::security::AdminCredentials>,
        client_runtime: std::sync::Arc<rocketmq_client_rust::ClientRuntime>,
    ) -> CanonicalResult<QueryMessageByIdResult> {
        let mut admin = admin_builder_with_credentials(request.admin_builder(), credentials, client_runtime.clone())
            .build_and_start()
            .await
            .map_err(crate::IntoCanonicalError::into_canonical_error)?;
        let result = Self::query_message_by_id_with_admin(&admin, &request).await;
        admin.shutdown().await;
        result
    }

    pub(crate) async fn query_message_by_id_with_admin(
        admin: &DefaultMQAdminExt,
        request: &QueryMessageByIdRequest,
    ) -> CanonicalResult<QueryMessageByIdResult> {
        crate::client_adapter::security::record_aggregate_size(request.message_ids.len());
        let mut entries = Vec::with_capacity(request.message_ids.len());
        request.resolve_scope(admin, None).await?;
        for message_id in &request.message_ids {
            let query_future = async {
                if request.cluster.is_some() {
                    request.scoped_lookup(admin, message_id).await
                } else {
                    Ok(Self::query_single_message_by_id(admin, message_id, &request.topic, None).await)
                }
            };
            let outcome = tokio::time::timeout(Duration::from_millis(request.timeout_millis), query_future)
                .await
                .unwrap_or(Ok(MessageIdLookupStatus::TimedOut))?;
            entries.push(QueryMessageByIdEntry {
                message_id: message_id.clone(),
                outcome,
            });
        }
        Ok(QueryMessageByIdResult { entries })
    }

    async fn query_single_message_by_id(
        admin: &DefaultMQAdminExt,
        message_id: &CheetahString,
        topic: &CheetahString,
        cluster: Option<&CheetahString>,
    ) -> MessageIdLookupStatus {
        let start_time = Instant::now();
        let query_result = admin
            .query_message(
                cluster
                    .cloned()
                    .unwrap_or_else(|| CheetahString::from_static_str(DEFAULT_CLUSTER)),
                topic.clone(),
                message_id.clone(),
            )
            .await;
        let query_time_ms = start_time.elapsed().as_millis() as u64;

        match query_result {
            Ok(message) => MessageIdLookupStatus::Found {
                broker_addr: std::net::SocketAddr::from(message.meta.store_host).to_string(),
                message: Box::new(message),
                query_time_ms,
            },
            Err(error) if error.condition() == rocketmq_error::CanonicalCondition::NotFound => {
                MessageIdLookupStatus::NotFound {
                    reason: stable_error_message(&error),
                    query_time_ms,
                }
            }
            Err(error) => MessageIdLookupStatus::Failed {
                error: stable_error_message(&error),
                query_time_ms,
            },
        }
    }

    pub async fn query_message_by_offset_by_request_with_credentials(
        request: QueryMessageByOffsetRequest,
        credentials: Option<crate::core::security::AdminCredentials>,
        client_runtime: std::sync::Arc<rocketmq_client_rust::ClientRuntime>,
    ) -> CanonicalResult<QueryMessageByOffsetResult> {
        let mut admin = admin_builder_with_credentials(request.admin_builder(), credentials, client_runtime.clone())
            .build_and_start()
            .await
            .map_err(crate::IntoCanonicalError::into_canonical_error)?;
        let result = Self::query_message_by_offset_with_admin(&admin, &request).await;
        admin.shutdown().await;
        result
    }

    pub(crate) async fn query_message_by_offset_with_admin(
        admin: &DefaultMQAdminExt,
        request: &QueryMessageByOffsetRequest,
    ) -> CanonicalResult<QueryMessageByOffsetResult> {
        let route_topic = request.route_topic.as_ref().unwrap_or(&request.topic);
        let broker_addr = resolve_broker_addr(admin, route_topic.as_str(), request.broker_name.as_str())
            .await
            .map_err(crate::IntoCanonicalError::into_canonical_error)?;

        if route_topic != &request.topic {
            let route_mq = MessageQueue::from_parts(route_topic.clone(), request.broker_name.clone(), 0);
            admin
                .pull_message_from_queue(broker_addr.as_str(), &route_mq, "*", 0, 1, PULL_TIMEOUT_MILLIS)
                .await
                .map_err(|error| errors::broker_operation_failed_by("pull_route_topic_message", error))?;
        }

        let mq = MessageQueue::from_parts(request.topic.clone(), request.broker_name.clone(), request.queue_id);
        let pull_result = admin
            .pull_message_from_queue(broker_addr.as_str(), &mq, "*", request.offset, 1, PULL_TIMEOUT_MILLIS)
            .await
            .map_err(|error| errors::broker_operation_failed_by("pull_message_by_offset", error))?;

        let pull_status = *pull_result.pull_status();
        let message = if pull_status == PullStatus::Found {
            pull_result
                .msg_found_list()
                .and_then(|messages| messages.first().cloned())
        } else {
            None
        };

        Ok(QueryMessageByOffsetResult {
            queue: mq,
            pull_status,
            message,
        })
    }

    pub async fn query_message_by_unique_key_by_request_with_credentials(
        request: QueryMessageByUniqueKeyRequest,
        credentials: Option<crate::core::security::AdminCredentials>,
        client_runtime: std::sync::Arc<rocketmq_client_rust::ClientRuntime>,
    ) -> CanonicalResult<QueryMessageByUniqueKeyResult> {
        let mut admin = admin_builder_with_credentials(request.admin_builder(), credentials, client_runtime.clone())
            .build_and_start()
            .await
            .map_err(crate::IntoCanonicalError::into_canonical_error)?;
        let result = Self::query_message_by_unique_key_with_admin(&admin, &request).await;
        admin.shutdown().await;
        result
    }

    pub(crate) async fn query_message_by_unique_key_with_admin(
        admin: &DefaultMQAdminExt,
        request: &QueryMessageByUniqueKeyRequest,
    ) -> CanonicalResult<QueryMessageByUniqueKeyResult> {
        if let Some(direct_request) = request.direct_consume_request() {
            let result = Self::direct_consume_message_with_admin(admin, &direct_request)
                .await
                .map_err(crate::IntoCanonicalError::into_canonical_error)?;
            return Ok(QueryMessageByUniqueKeyResult::Direct(result));
        }

        let (begin_timestamp, end_timestamp) = request.query_window();

        let query_result = admin
            .query_message_by_unique_key(
                request.cluster.clone(),
                request.topic.clone(),
                request.msg_id.clone(),
                QUERY_MAX_NUM,
                begin_timestamp,
                end_timestamp,
            )
            .await
            .map_err(crate::IntoCanonicalError::into_canonical_error)?;

        let mut messages = query_result.message_list().clone();
        messages.sort_by_key(|message| message.store_timestamp());
        if !request.show_all && messages.len() > 1 {
            messages.truncate(1);
        }

        let entries = stream::iter(messages.into_iter().map(|message| async move {
            let tracks = admin
                .message_track_detail(message.clone())
                .await
                .map_err(crate::IntoCanonicalError::into_canonical_error);
            QueryMessageByUniqueKeyEntry::from_track_result(message, tracks)
        }))
        .buffered(MESSAGE_TRACK_CONCURRENCY)
        .collect()
        .await;

        Ok(QueryMessageByUniqueKeyResult::Messages(entries))
    }

    pub async fn direct_consume_message_by_request_with_credentials(
        request: DirectConsumeMessageRequest,
        credentials: Option<crate::core::security::AdminCredentials>,
        client_runtime: std::sync::Arc<rocketmq_client_rust::ClientRuntime>,
    ) -> CanonicalResult<DirectConsumeMessageResult> {
        let mut admin = admin_builder_with_credentials(request.admin_builder(), credentials, client_runtime.clone())
            .build_and_start()
            .await
            .map_err(crate::IntoCanonicalError::into_canonical_error)?;
        let result = Self::direct_consume_message_with_admin(&admin, &request).await;
        admin.shutdown().await;
        result
    }

    pub(crate) async fn direct_consume_message_with_admin(
        admin: &DefaultMQAdminExt,
        request: &DirectConsumeMessageRequest,
    ) -> CanonicalResult<DirectConsumeMessageResult> {
        let status = match Self::try_direct_consume(admin, request).await {
            Ok(Some(detail)) => DirectConsumeMessageStatus::Consumed(detail),
            Ok(None) => DirectConsumeMessageStatus::NotPushConsumer,
            Err(by_id::DirectConsumeError::RunningInfo(error)) => DirectConsumeMessageStatus::RunningInfoFailed {
                error: stable_error_message(&error),
            },
            Err(by_id::DirectConsumeError::Delivery(error)) => DirectConsumeMessageStatus::Failed {
                error: stable_error_message(&error),
            },
        };

        Ok(DirectConsumeMessageResult {
            topic: request.topic.clone(),
            msg_id: request.msg_id.clone(),
            consumer_group: request.consumer_group.clone(),
            client_id: request.client_id.clone(),
            status,
        })
    }

    pub async fn message_track_by_request_with_credentials(
        request: MessageTrackRequest,
        credentials: Option<crate::core::security::AdminCredentials>,
        client_runtime: std::sync::Arc<rocketmq_client_rust::ClientRuntime>,
    ) -> CanonicalResult<MessageTrackResult> {
        let mut admin = admin_builder_with_credentials(request.admin_builder(), credentials, client_runtime.clone())
            .build_and_start()
            .await
            .map_err(crate::IntoCanonicalError::into_canonical_error)?;
        let result = Self::message_track_with_admin(&admin, &request).await;
        admin.shutdown().await;
        result
    }

    pub(crate) async fn message_track_with_admin(
        admin: &DefaultMQAdminExt,
        request: &MessageTrackRequest,
    ) -> CanonicalResult<MessageTrackResult> {
        crate::client_adapter::security::record_aggregate_size(request.message_ids.len());
        let mut entries = Vec::with_capacity(request.message_ids.len());
        for message_id in &request.message_ids {
            let track_future = Self::track_single_message_by_id(admin, request, message_id);
            let outcome = match tokio::time::timeout(Duration::from_millis(request.timeout_millis), track_future).await
            {
                Ok(outcome) => outcome,
                Err(_) => MessageTrackLookupStatus::TimedOut,
            };
            entries.push(MessageTrackEntry {
                message_id: message_id.clone(),
                outcome,
            });
        }

        Ok(MessageTrackResult { entries })
    }

    async fn track_single_message_by_id(
        admin: &DefaultMQAdminExt,
        request: &MessageTrackRequest,
        message_id: &CheetahString,
    ) -> MessageTrackLookupStatus {
        match Self::query_single_message_by_id(admin, message_id, &request.topic, request.cluster.as_ref()).await {
            MessageIdLookupStatus::Found {
                message,
                broker_addr,
                query_time_ms,
            } => match admin.message_track_detail((*message).clone()).await {
                Ok(tracks) => MessageTrackLookupStatus::Found {
                    broker_addr,
                    query_time_ms,
                    tracks: message_track_rows(tracks),
                },
                Err(error) => MessageTrackLookupStatus::Failed {
                    error: stable_error_message(&error),
                    query_time_ms,
                },
            },
            MessageIdLookupStatus::NotFound { reason, query_time_ms } => {
                MessageTrackLookupStatus::NotFound { reason, query_time_ms }
            }
            MessageIdLookupStatus::Failed { error, query_time_ms } => {
                MessageTrackLookupStatus::Failed { error, query_time_ms }
            }
            MessageIdLookupStatus::TimedOut => MessageTrackLookupStatus::TimedOut,
        }
    }

    pub async fn query_message_trace_by_id_by_request_with_credentials(
        request: QueryMessageTraceByIdRequest,
        credentials: Option<crate::core::security::AdminCredentials>,
        client_runtime: std::sync::Arc<rocketmq_client_rust::ClientRuntime>,
    ) -> CanonicalResult<Vec<MessageTraceView>> {
        let mut admin = admin_builder_with_credentials(request.admin_builder(), credentials, client_runtime.clone())
            .build_and_start()
            .await
            .map_err(crate::IntoCanonicalError::into_canonical_error)?;
        let result = Self::query_message_trace_by_id_with_admin(&admin, &request).await;
        admin.shutdown().await;
        result
    }

    pub(crate) async fn query_message_trace_by_id_with_admin(
        admin: &DefaultMQAdminExt,
        request: &QueryMessageTraceByIdRequest,
    ) -> CanonicalResult<Vec<MessageTraceView>> {
        let query_result = admin
            .query_message_by_key(
                None,
                request.trace_topic.clone(),
                request.msg_id.clone(),
                request.max_num,
                request.begin_timestamp,
                request.end_timestamp,
                CheetahString::from_static_str(""),
                None,
            )
            .await
            .map_err(crate::IntoCanonicalError::into_canonical_error)?;

        let mut trace_views = Vec::new();
        for message in query_result.message_list() {
            let Some(body) = message.body() else {
                continue;
            };

            let body_str = String::from_utf8_lossy(body.as_ref());
            if body_str.is_empty() {
                continue;
            }

            let trace_contexts = TraceDataEncoder::decoder_from_trace_data_string(&body_str);
            for context in trace_contexts {
                let Some(trace_type) = context.trace_type else {
                    continue;
                };
                let Some(trace_beans) = &context.trace_beans else {
                    continue;
                };

                for bean in trace_beans {
                    if bean.msg_id.as_str() != request.msg_id.as_str() {
                        continue;
                    }

                    let client_host = if !bean.client_host.is_empty() {
                        bean.client_host.to_string()
                    } else {
                        std::net::SocketAddr::from(message.meta.born_host).to_string()
                    };

                    trace_views.push(MessageTraceView {
                        msg_type: trace_type.to_string(),
                        group_name: context.group_name.to_string(),
                        client_host,
                        time_stamp: context.time_stamp as i64,
                        cost_time: context.cost_time,
                        status: if context.is_success {
                            "success".to_string()
                        } else {
                            "failed".to_string()
                        },
                        topic: Some(bean.topic.to_string()),
                        tags: Some(bean.tags.to_string()),
                        keys: Some(bean.keys.to_string()),
                        store_host: Some(bean.store_host.to_string()),
                    });
                }
            }
        }

        Ok(trace_views)
    }

    async fn print_queue_offsets(
        admin: &DefaultMQAdminExt,
        broker_addr: &CheetahString,
        mq: &MessageQueue,
        begin_timestamp: Option<u64>,
        end_timestamp: Option<u64>,
    ) -> CanonicalResult<Range<i64>> {
        let mut min_offset = admin
            .min_offset(broker_addr.clone(), mq.clone(), PULL_TIMEOUT_MILLIS)
            .await
            .map_err(|error| errors::broker_operation_failed_by("min_offset", error))?;
        let mut max_offset = admin
            .max_offset(broker_addr.clone(), mq.clone(), PULL_TIMEOUT_MILLIS)
            .await
            .map_err(|error| errors::broker_operation_failed_by("max_offset", error))?;

        if let Some(begin_timestamp) = begin_timestamp {
            min_offset = admin
                .search_offset(
                    broker_addr.clone(),
                    mq.topic().clone(),
                    mq.queue_id(),
                    begin_timestamp,
                    PULL_TIMEOUT_MILLIS,
                )
                .await
                .map_err(|error| errors::broker_operation_failed_by("search_begin_offset", error))?
                as i64;
        }

        if let Some(end_timestamp) = end_timestamp {
            max_offset = admin
                .search_offset(
                    broker_addr.clone(),
                    mq.topic().clone(),
                    mq.queue_id(),
                    end_timestamp,
                    PULL_TIMEOUT_MILLIS,
                )
                .await
                .map_err(|error| errors::broker_operation_failed_by("search_end_offset", error))?
                as i64;
        }

        Ok(min_offset..max_offset)
    }

    fn print_batch(result: &PullResult, end_timestamp: Option<u64>) -> Option<&[StoredMessage]> {
        let messages = result.msg_found_list()?;
        let Some(end) = end_timestamp else {
            return Some(messages);
        };
        // A filtered pull can cross the end offset. Use store time because logical queues may return physical offsets.
        let count = messages
            .iter()
            .take_while(|message| message.store_timestamp() < end as i64)
            .count();
        (count > 0).then_some(&messages[..count])
    }

    pub async fn print_messages_by_request_with_credentials<F>(
        request: PrintMessagesRequest,
        credentials: Option<crate::core::security::AdminCredentials>,
        client_runtime: std::sync::Arc<rocketmq_client_rust::ClientRuntime>,
        sink: F,
    ) -> CanonicalResult<()>
    where
        F: FnMut(MessagePullEvent) -> CanonicalResult<()>,
    {
        let mut admin = admin_builder_with_credentials(request.admin_builder(), credentials, client_runtime.clone())
            .build_and_start()
            .await
            .map_err(crate::IntoCanonicalError::into_canonical_error)?;
        let result = Self::print_messages_with_admin(&admin, &request, sink).await;
        admin.shutdown().await;
        result
    }

    pub(crate) async fn print_messages_with_admin<F>(
        admin: &DefaultMQAdminExt,
        request: &PrintMessagesRequest,
        mut sink: F,
    ) -> CanonicalResult<()>
    where
        F: FnMut(MessagePullEvent) -> CanonicalResult<()>,
    {
        let route_topic = request.lmq_parent_topic.as_ref().unwrap_or(&request.topic);
        let message_queues = resolve_message_queues(admin, request.topic.as_str(), route_topic.as_str())
            .await
            .map_err(crate::IntoCanonicalError::into_canonical_error)?;
        if message_queues.is_empty() {
            return Err(errors::topic_route_inconsistent(
                request.topic.to_string(),
                "no available message queue found",
            ));
        }

        for (mq, broker_addr) in message_queues {
            let offsets =
                Self::print_queue_offsets(admin, &broker_addr, &mq, request.begin_timestamp, request.end_timestamp)
                    .await?;

            sink(MessagePullEvent::QueueRange {
                mq: mq.clone(),
                min_offset: offsets.start,
                max_offset: offsets.end,
            })?;

            let mut offset = offsets.start;
            'read_queue: while offset < offsets.end {
                let pull_result = admin
                    .pull_message_from_queue(
                        broker_addr.as_str(),
                        &mq,
                        request.sub_expression.as_str(),
                        offset,
                        PULL_BATCH_SIZE,
                        PULL_TIMEOUT_MILLIS,
                    )
                    .await;

                match pull_result {
                    Ok(result) => {
                        offset = result.next_begin_offset() as i64;
                        match *result.pull_status() {
                            PullStatus::Found => {
                                if let Some(messages) = Self::print_batch(&result, request.end_timestamp) {
                                    sink(MessagePullEvent::Messages {
                                        mq: mq.clone(),
                                        messages: messages.to_vec(),
                                    })?;
                                }
                            }
                            PullStatus::NoMatchedMsg => sink(MessagePullEvent::NoMatched {
                                mq: mq.clone(),
                                status: *result.pull_status(),
                                offset,
                            })?,
                            PullStatus::NoNewMsg | PullStatus::OffsetIllegal => {
                                sink(MessagePullEvent::Finished {
                                    mq: mq.clone(),
                                    status: *result.pull_status(),
                                    offset,
                                })?;
                                break 'read_queue;
                            }
                        }
                    }
                    Err(error) => {
                        sink(MessagePullEvent::PullError {
                            error: stable_error_message(&error),
                        })?;
                        break;
                    }
                }
            }

            sink(MessagePullEvent::Separator)?;
        }

        Ok(())
    }

    pub async fn print_messages_by_queue_by_request_with_credentials<F>(
        request: PrintMessagesByQueueRequest,
        credentials: Option<crate::core::security::AdminCredentials>,
        client_runtime: std::sync::Arc<rocketmq_client_rust::ClientRuntime>,
        sink: F,
    ) -> CanonicalResult<()>
    where
        F: FnMut(MessagePullEvent) -> CanonicalResult<()>,
    {
        let mut admin = admin_builder_with_credentials(request.admin_builder(), credentials, client_runtime.clone())
            .build_and_start()
            .await
            .map_err(crate::IntoCanonicalError::into_canonical_error)?;
        let result = Self::print_messages_by_queue_with_admin(&admin, &request, sink).await;
        admin.shutdown().await;
        result
    }

    pub(crate) async fn print_messages_by_queue_with_admin<F>(
        admin: &DefaultMQAdminExt,
        request: &PrintMessagesByQueueRequest,
        mut sink: F,
    ) -> CanonicalResult<()>
    where
        F: FnMut(MessagePullEvent) -> CanonicalResult<()>,
    {
        let broker_addr = resolve_broker_addr(admin, request.topic.as_str(), request.broker_name.as_str())
            .await
            .map_err(crate::IntoCanonicalError::into_canonical_error)?;
        let mq = MessageQueue::from_parts(request.topic.clone(), request.broker_name.clone(), request.queue_id);

        let offsets =
            Self::print_queue_offsets(admin, &broker_addr, &mq, request.begin_timestamp, request.end_timestamp).await?;

        let mut tag_cal_map: BTreeMap<String, i64> = BTreeMap::new();
        let mut offset = offsets.start;

        'read_queue: while offset < offsets.end {
            let pull_result = admin
                .pull_message_from_queue(
                    broker_addr.as_str(),
                    &mq,
                    request.sub_expression.as_str(),
                    offset,
                    PULL_BATCH_SIZE,
                    PULL_TIMEOUT_MILLIS,
                )
                .await;

            match pull_result {
                Ok(result) => {
                    let previous_offset = offset;
                    offset = result.next_begin_offset() as i64;
                    match *result.pull_status() {
                        PullStatus::Found => {
                            if let Some(messages) = Self::print_batch(&result, request.end_timestamp) {
                                if request.calculate_by_tag {
                                    for message in messages {
                                        if let Some(tag) = message.tags() {
                                            let tag = tag.to_string();
                                            if !tag.is_empty() {
                                                *tag_cal_map.entry(tag).or_default() += 1;
                                            }
                                        }
                                    }
                                }
                                if request.print_messages {
                                    sink(MessagePullEvent::Messages {
                                        mq: mq.clone(),
                                        messages: messages.to_vec(),
                                    })?;
                                }
                            }
                        }
                        PullStatus::NoMatchedMsg if offset > previous_offset => continue,
                        PullStatus::NoMatchedMsg | PullStatus::NoNewMsg | PullStatus::OffsetIllegal => {
                            break 'read_queue;
                        }
                    }
                }
                Err(error) => {
                    sink(MessagePullEvent::PullError {
                        error: stable_error_message(&error),
                    })?;
                    break;
                }
            }
        }

        if request.calculate_by_tag {
            let mut tag_counts: Vec<_> = tag_cal_map.into_iter().collect();
            tag_counts.sort_by_key(|(_, count)| std::cmp::Reverse(*count));
            sink(MessagePullEvent::TagCounts(tag_counts))?;
        }

        Ok(())
    }

    pub async fn consume_messages_by_request_with_credentials<F>(
        request: ConsumeMessagesRequest,
        credentials: Option<crate::core::security::AdminCredentials>,
        client_runtime: std::sync::Arc<rocketmq_client_rust::ClientRuntime>,
        sink: F,
    ) -> CanonicalResult<()>
    where
        F: FnMut(MessagePullEvent) -> CanonicalResult<()>,
    {
        let mut client = build_consume_admin(
            credentials,
            client_runtime,
            request.consumer_group.as_ref(),
            request.namesrv_addr(),
        )?;
        client
            .start()
            .await
            .map_err(crate::IntoCanonicalError::into_canonical_error)?;
        let mut admin = ServiceAdminSession::from_started(client);
        let result = Self::consume_messages_with_admin(&admin, &request, sink).await;
        admin.shutdown().await;
        result
    }

    pub(crate) async fn consume_messages_with_admin<F>(
        admin: &DefaultMQAdminExt,
        request: &ConsumeMessagesRequest,
        sink: F,
    ) -> CanonicalResult<()>
    where
        F: FnMut(MessagePullEvent) -> CanonicalResult<()>,
    {
        match (request.broker_name.as_ref(), request.queue_id, request.offset) {
            (None, None, None) => Self::consume_messages_default(admin, request, sink).await,
            (Some(broker_name), Some(queue_id), offset) => {
                Self::consume_messages_by_condition(admin, request, broker_name, queue_id, offset.unwrap_or(0), sink)
                    .await
            }
            _ => Err(crate::client_adapter::services::errors::admin_validation_failed(
                "target",
                "invalid consume message target",
            )),
        }
    }

    async fn consume_queue_offsets(
        admin: &DefaultMQAdminExt,
        broker_addr: &CheetahString,
        mq: &MessageQueue,
        request: &ConsumeMessagesRequest,
    ) -> CanonicalResult<Range<i64>> {
        let mut min_offset = admin
            .min_offset(broker_addr.clone(), mq.clone(), PULL_TIMEOUT_MILLIS)
            .await
            .map_err(|error| errors::broker_operation_failed_by("min_offset", error))?;
        let mut max_offset = admin
            .max_offset(broker_addr.clone(), mq.clone(), PULL_TIMEOUT_MILLIS)
            .await
            .map_err(|error| errors::broker_operation_failed_by("max_offset", error))?;

        if let Some(begin_timestamp) = request.begin_timestamp.filter(|value| *value > 0) {
            min_offset = admin
                .search_offset(
                    broker_addr.clone(),
                    request.topic.clone(),
                    mq.queue_id(),
                    begin_timestamp as u64,
                    PULL_TIMEOUT_MILLIS,
                )
                .await
                .map_err(|error| errors::broker_operation_failed_by("search_begin_offset", error))?
                as i64;
        }

        if let Some(end_timestamp) = request.end_timestamp.filter(|value| *value > 0) {
            let last_offset = admin
                .search_offset(
                    broker_addr.clone(),
                    request.topic.clone(),
                    mq.queue_id(),
                    end_timestamp as u64,
                    PULL_TIMEOUT_MILLIS,
                )
                .await
                .map_err(|error| errors::broker_operation_failed_by("search_end_offset", error))?
                as i64;
            // consumeMessage includes the offset returned for its end timestamp.
            max_offset = max_offset.min(last_offset.saturating_add(1));
        }

        Ok(min_offset..max_offset)
    }

    fn take_consume_offsets(offsets: &Range<i64>, count: i64) -> (Range<i64>, i64) {
        let end = offsets.end.min(offsets.start.saturating_add(count)).max(offsets.start);
        (offsets.start..end, count - (end - offsets.start))
    }

    async fn consume_messages_default<F>(
        admin: &DefaultMQAdminExt,
        request: &ConsumeMessagesRequest,
        mut sink: F,
    ) -> CanonicalResult<()>
    where
        F: FnMut(MessagePullEvent) -> CanonicalResult<()>,
    {
        let topic_route = admin
            .examine_topic_route_info(request.topic.clone())
            .await
            .map_err(|error| errors::broker_operation_failed_by("examine_topic_route_info", error))?
            .ok_or_else(|| errors::topic_route_not_found(request.topic.to_string()))?;

        let mut count_left = request.message_number;
        for (mq, broker_addr) in route_topic_queues(&topic_route, request.topic.as_str()) {
            if count_left == 0 {
                return Ok(());
            }

            let offsets = Self::consume_queue_offsets(admin, &broker_addr, &mq, request).await?;
            let (range, remaining) = Self::take_consume_offsets(&offsets, count_left);
            if range.end < offsets.end {
                sink(MessagePullEvent::CountLimit {
                    message_number: count_left,
                    queue_id: Some(mq.queue_id()),
                })?;
            }
            count_left = remaining;
            Self::pull_consume_message_by_queue(admin, broker_addr.as_str(), &mq, range, &mut sink).await?;
        }

        Ok(())
    }

    async fn consume_messages_by_condition<F>(
        admin: &DefaultMQAdminExt,
        request: &ConsumeMessagesRequest,
        broker_name: &CheetahString,
        queue_id: i32,
        offset: i64,
        mut sink: F,
    ) -> CanonicalResult<()>
    where
        F: FnMut(MessagePullEvent) -> CanonicalResult<()>,
    {
        let broker_addr = resolve_broker_addr(admin, request.topic.as_str(), broker_name.as_str())
            .await
            .map_err(crate::IntoCanonicalError::into_canonical_error)?;
        let mq = MessageQueue::from_parts(request.topic.clone(), broker_name.clone(), queue_id);

        let mut offsets = Self::consume_queue_offsets(admin, &broker_addr, &mq, request).await?;
        if offset >= offsets.end {
            sink(MessagePullEvent::OffsetNotMatched { mq, offset })?;
            return Ok(());
        }

        offsets.start = offsets.start.max(offset);
        let (range, _) = Self::take_consume_offsets(&offsets, request.message_number);
        if range.end < offsets.end {
            sink(MessagePullEvent::CountLimit {
                message_number: request.message_number,
                queue_id: None,
            })?;
        }

        Self::pull_consume_message_by_queue(admin, broker_addr.as_str(), &mq, range, &mut sink).await
    }

    async fn pull_consume_message_by_queue<F>(
        admin: &DefaultMQAdminExt,
        broker_addr: &str,
        mq: &MessageQueue,
        offsets: Range<i64>,
        sink: &mut F,
    ) -> CanonicalResult<()>
    where
        F: FnMut(MessagePullEvent) -> CanonicalResult<()>,
    {
        let mut offset = offsets.start;
        'read_queue: while offset < offsets.end {
            let batch_size = i32::try_from(offsets.end.saturating_sub(offset)).unwrap_or(i32::MAX);
            let pull_result = admin
                .pull_message_from_queue(broker_addr, mq, "*", offset, batch_size, PULL_TIMEOUT_MILLIS)
                .await;

            match pull_result {
                Ok(result) => {
                    offset = result.next_begin_offset() as i64;
                    match *result.pull_status() {
                        PullStatus::Found => {
                            sink(MessagePullEvent::ConsumeOk)?;
                            if let Some(messages) = result.msg_found_list() {
                                sink(MessagePullEvent::Messages {
                                    mq: mq.clone(),
                                    messages: messages.to_vec(),
                                })?;
                            }
                        }
                        PullStatus::NoMatchedMsg => sink(MessagePullEvent::NoMatched {
                            mq: mq.clone(),
                            status: *result.pull_status(),
                            offset,
                        })?,
                        PullStatus::NoNewMsg | PullStatus::OffsetIllegal => {
                            sink(MessagePullEvent::Finished {
                                mq: mq.clone(),
                                status: *result.pull_status(),
                                offset,
                            })?;
                            break 'read_queue;
                        }
                    }
                }
                Err(error) => {
                    sink(MessagePullEvent::PullError {
                        error: stable_error_message(&error),
                    })?;
                    break 'read_queue;
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn query_key_request_rejects_invalid_key_type() {
        let result =
            QueryMessageByKeyRequest::try_new("topic", "key", None, None, 64, None, Some("X".to_string()), None);
        assert!(result.is_err());
    }

    #[test]
    fn query_key_request_exposes_normalized_key_type_and_last_key() {
        let request = QueryMessageByKeyRequest::try_new(
            "TopicA",
            "KeyA",
            None,
            None,
            64,
            None,
            Some(" T ".to_string()),
            Some(" cursor-1 ".to_string()),
        )
        .unwrap();

        assert_eq!(request.key_type(), "T");
        assert_eq!(request.last_key(), Some("cursor-1"));
    }

    #[test]
    fn query_key_cursor_uses_the_client_id_and_keeps_the_physical_id_for_display() {
        use rocketmq_model::message::SystemKey;

        let request = QueryMessageByKeyRequest::try_new("TopicA", "KeyA", None, None, 1, None, None, None).unwrap();
        let mut message = StoredMessage::default();
        message.meta.store_timestamp = 3_600_123;
        message.meta.commit_log_offset = 100;
        message.properties.set(SystemKey::UniqueClientMsgId, "UniqA").unwrap();

        let row = QueryMessageByKeyRow::from_message(&request, &message);
        assert_eq!(row.index_key.as_deref(), Some("3600000@TopicA@K@KeyA@UniqA@100"));
        assert_eq!(row.message_id.as_str(), message.offset_msg_id().as_str());
    }

    #[test]
    fn consume_request_requires_broker_before_queue() {
        let result = ConsumeMessagesRequest::try_new("topic", None, Some(0), None, None, None, None, 1);
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn print_queue_continues_past_a_filtered_batch_and_stops_without_progress() {
        check_print_queue(None, &[0, 32, 36], &[32, 34, 35]).await;
    }

    #[tokio::test]
    async fn print_queue_applies_the_end_timestamp_to_messages_and_tag_counts_in_the_last_batch() {
        check_print_queue(Some(1000), &[0, 32], &[32]).await;
    }

    async fn check_print_queue(end_timestamp: Option<u64>, expected_pulls: &[i64], expected_messages: &[i64]) {
        use crate::client_adapter::{ClientRuntime, ClientRuntimeConfig, TelemetryHandle};
        use rocketmq_model::message::SystemKey;
        use rocketmq_protocol::code::request_code::RequestCode;
        use rocketmq_protocol::code::response_code::ResponseCode;
        use rocketmq_protocol::protocol::RemotingCommand;
        use rocketmq_runtime::RuntimeContext;
        use tokio::net::TcpListener;

        let owner = RuntimeContext::from_current("filtered-queue");
        let runtime = ClientRuntime::try_new(
            owner.service_context("client"),
            ClientRuntimeConfig::default(),
            TelemetryHandle::noop(),
        )
        .unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let route = serde_json::json!({
            "brokerDatas":[{"brokerName":"a","cluster":"c","brokerAddrs":{"0":addr},"enableActingMaster":false}],
            "queueDatas":[{"brokerName":"a","readQueueNums":1,"writeQueueNums":1,"perm":6,"topicSysFlag":0}],
            "filterServerTable":{}
        });
        let mut pulls = Vec::new();
        let respond = |request: &RemotingCommand| {
            let mut reply = RemotingCommand::create_success_response_command();
            match RequestCode::from(request.code()) {
                RequestCode::GetRouteinfoByTopic => return reply.set_body(route.to_string()),
                RequestCode::GetMinOffset => {
                    reply.add_ext_field("offset", "0");
                }
                RequestCode::GetMaxOffset => {
                    reply.add_ext_field("offset", "37");
                }
                RequestCode::SearchOffsetByTimestamp => {
                    reply.add_ext_field("offset", "34");
                }
                RequestCode::PullMessage => {
                    assert_eq!(request.ext_field("subscription"), Some("Paid"));
                    let offset = request.ext_field("queueOffset").unwrap().parse::<i64>().unwrap();
                    pulls.push(offset);
                    assert!(pulls.len() <= 3);
                    reply
                        .add_ext_field("minOffset", "0")
                        .add_ext_field("maxOffset", "37")
                        .add_ext_field("suggestWhichBrokerId", "0")
                        .add_ext_field("nextBeginOffset", if offset == 0 { "32" } else { "36" });
                    if offset != 32 {
                        return reply.set_code(ResponseCode::PullRetryImmediately);
                    }
                    let mut message = StoredMessage {
                        topic: "Orders".into(),
                        body: Some(Bytes::from_static(b"order")),
                        ..Default::default()
                    };
                    message.properties.set(SystemKey::Tags, "Paid").unwrap();
                    let mut body = bytes::BytesMut::new();
                    // Offset 33 was filtered out. A limit on the message count cannot enforce the end offset.
                    for (queue_offset, timestamp) in [(32, 990), (34, 1000), (35, 1010)] {
                        message.meta.queue_offset = queue_offset;
                        message.meta.store_timestamp = timestamp;
                        rocketmq_protocol::message::frame::encode_frame(&message, &mut body).unwrap();
                    }
                    return reply.set_body(body.freeze());
                }
                code => panic!("unexpected request {code:?}"),
            }
            reply
        };
        let request = PrintMessagesByQueueRequest::try_new("Orders", "a", 0, "Paid", None, end_timestamp, true, true)
            .unwrap()
            .with_optional_namesrv_addr(Some(addr));
        let mut admin = request
            .admin_builder()
            .client_runtime(runtime.clone())
            .vip_channel_enabled(false)
            .build_and_start()
            .await
            .unwrap();
        let mut counts = Vec::new();
        let mut printed = Vec::new();
        let print = MessageService::print_messages_by_queue_with_admin(&admin, &request, |event| {
            match event {
                MessagePullEvent::Messages { messages, .. } => {
                    printed.extend(messages.iter().map(StoredMessage::queue_offset))
                }
                MessagePullEvent::TagCounts(tags) => counts = tags,
                MessagePullEvent::PullError { error } => panic!("{error}"),
                _ => {}
            }
            Ok(())
        });
        tokio::select! {
            _ = crate::test_server::serve(&listener, respond) => unreachable!(),
            result = print => result.unwrap(),
        }
        admin.shutdown().await;
        assert_eq!(pulls, expected_pulls);
        assert_eq!(printed, expected_messages);
        assert_eq!(counts, [("Paid".to_string(), expected_messages.len() as i64)]);
        assert!(runtime.shutdown().await.is_healthy());
    }

    #[test]
    fn consume_spreads_the_requested_count_across_half_open_queue_ranges() {
        let mut remaining = 3;
        for (available, expected, left) in [(10..10, 10..10, 3), (30..31, 30..31, 2), (5..8, 5..7, 0)] {
            let (range, next_remaining) = MessageService::take_consume_offsets(&available, remaining);
            assert_eq!((range, next_remaining), (expected, left));
            remaining = next_remaining;
        }
        assert_eq!(MessageService::take_consume_offsets(&(8..10), 2), (8..10, 0));
    }

    #[test]
    fn consume_skips_pull_at_the_exclusive_queue_end() {
        use crate::client_adapter::{ClientRuntime, ClientRuntimeConfig, TelemetryHandle};
        use rocketmq_runtime::{RuntimeConfig, RuntimeOwner};

        let owner = RuntimeOwner::plan(RuntimeConfig::server_default("consume-empty-queue"))
            .unwrap()
            .build()
            .unwrap();
        let runtime = ClientRuntime::try_new(
            owner.root_context().component("client"),
            ClientRuntimeConfig::default(),
            TelemetryHandle::noop(),
        )
        .unwrap();
        let admin = DefaultMQAdminExt::new(runtime);
        let mq = MessageQueue::from_parts("TopicA", "broker-a", 0);
        owner
            .block_on(MessageService::pull_consume_message_by_queue(
                &admin,
                "127.0.0.1:0",
                &mq,
                10..10,
                &mut |event| panic!("empty queue should not produce a pull event: {event:?}"),
            ))
            .unwrap();
    }

    #[test]
    fn direct_consume_request_trims_required_fields() {
        let request = DirectConsumeMessageRequest::try_new(
            " TopicA ",
            " MSGID ",
            " GroupA ",
            " ClientA ",
            Some(" DefaultCluster ".to_string()),
        )
        .unwrap()
        .with_optional_namesrv_addr(Some(" 127.0.0.1:9876 ".to_string()));

        assert_eq!(request.topic.as_str(), "TopicA");
        assert_eq!(request.msg_id.as_str(), "MSGID");
        assert_eq!(request.consumer_group.as_str(), "GroupA");
        assert_eq!(request.client_id.as_str(), "ClientA");
        assert_eq!(request.cluster.as_ref().unwrap().as_str(), "DefaultCluster");
        assert_eq!(request.namesrv_addr.as_deref(), Some("127.0.0.1:9876"));
    }

    #[test]
    fn direct_consume_request_rejects_blank_target() {
        let result = DirectConsumeMessageRequest::try_new("TopicA", "MSGID", " ", "ClientA", None);
        assert!(result.is_err());
    }

    #[test]
    fn unique_key_query_keeps_a_single_time_bound() {
        let window = |start, end| {
            QueryMessageByUniqueKeyRequest::try_new("id", None, None, "Orders", false, None, start, end)
                .unwrap()
                .query_window()
        };
        assert_eq!(window(Some(1000), None), (1000, i64::MAX));
        assert_eq!(window(None, Some(2000)), (0, 2000));
    }

    #[test]
    fn unique_key_request_builds_direct_consume_request_when_group_and_client_are_present() {
        let request = QueryMessageByUniqueKeyRequest::try_new(
            "MSGID",
            Some(" GroupA ".to_string()),
            Some(" ClientA ".to_string()),
            " TopicA ",
            false,
            Some(" DefaultCluster ".to_string()),
            None,
            None,
        )
        .unwrap();

        let direct = request.direct_consume_request().unwrap();
        assert_eq!(direct.consumer_group.as_str(), "GroupA");
        assert_eq!(direct.client_id.as_str(), "ClientA");
        assert_eq!(direct.topic.as_str(), "TopicA");
        assert_eq!(direct.msg_id.as_str(), "MSGID");
        assert_eq!(direct.cluster.as_ref().unwrap().as_str(), "DefaultCluster");
    }

    #[test]
    #[allow(deprecated)]
    fn unique_key_message_entry_preserves_backend_track_rows_and_failures() {
        let message = StoredMessage::default();
        let physical_id = message.offset_msg_id();
        let entry = QueryMessageByUniqueKeyEntry::from_track_result(
            message.clone(),
            Ok(vec![MessageTrack {
                consumer_group: "GroupA".to_string(),
                track_type: Some(rocketmq_model::common::tools::track_type::TrackType::Consumed),
                exception_desc: String::new(),
            }]),
        );

        assert_eq!(entry.message.offset_msg_id(), physical_id);
        assert_eq!(entry.tracks[0].consumer_group, "GroupA");
        assert_eq!(entry.tracks[0].track_type.as_deref(), Some("CONSUMED"));
        assert!(entry.track_error.is_none());

        let failed = QueryMessageByUniqueKeyEntry::from_track_result(
            message,
            Err(errors::broker_response_failed("MESSAGE_TRACK", -1)),
        );
        assert_eq!(failed.message.offset_msg_id(), physical_id);
        assert!(failed.tracks.is_empty());
        let track_error = failed
            .track_error
            .as_deref()
            .expect("failed track lookup should retain its public error message");
        assert!(track_error == "Broker operation failed" || track_error.starts_with("Broker operation failed: "));
        assert!(!track_error.contains("MESSAGE_TRACK"));
        assert!(!track_error.contains("-1"));
        assert!(!track_error.contains("broker-b unavailable"));
    }

    #[test]
    fn message_track_request_validates_message_ids_and_topic() {
        let request = MessageTrackRequest::try_new(
            vec![" 7F0000010000D8260BF075769D36C348 ".into()],
            " TopicA ",
            Some(" DefaultCluster ".into()),
            3000,
        )
        .unwrap()
        .with_optional_namesrv_addr(Some(" 127.0.0.1:9876 ".into()));

        assert_eq!(request.message_ids(), ["7F0000010000D8260BF075769D36C348"]);
        assert_eq!(request.topic.as_str(), "TopicA");
        assert_eq!(request.cluster.as_ref().unwrap().as_str(), "DefaultCluster");
        assert_eq!(request.namesrv_addr.as_deref(), Some("127.0.0.1:9876"));
    }

    #[test]
    #[allow(deprecated)]
    fn message_track_rows_convert_track_type_to_display_text() {
        let rows = message_track_rows(vec![MessageTrack {
            consumer_group: "GroupA".to_string(),
            track_type: Some(rocketmq_model::common::tools::track_type::TrackType::Consumed),
            exception_desc: String::new(),
        }]);

        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].consumer_group, "GroupA");
        assert_eq!(rows[0].track_type.as_deref(), Some("CONSUMED"));
    }

    #[test]
    fn streaming_message_requests_carry_optional_namesrv() {
        let print = PrintMessagesRequest::try_new(" TopicA ", " * ", None, None, Some(" ParentTopic ".into()))
            .unwrap()
            .with_optional_namesrv_addr(Some(" 127.0.0.1:9876 ".into()));
        assert_eq!(print.topic().as_str(), "TopicA");
        assert_eq!(print.namesrv_addr(), Some("127.0.0.1:9876"));

        let by_queue =
            PrintMessagesByQueueRequest::try_new(" TopicA ", " broker-a ", 1, " * ", None, None, true, false)
                .unwrap()
                .with_optional_namesrv_addr(Some(" 127.0.0.1:9876 ".into()));
        assert_eq!(by_queue.topic().as_str(), "TopicA");
        assert_eq!(by_queue.broker_name().as_str(), "broker-a");
        assert_eq!(by_queue.queue_id(), 1);
        assert_eq!(by_queue.namesrv_addr(), Some("127.0.0.1:9876"));

        let consume = ConsumeMessagesRequest::try_new(
            " TopicA ",
            Some(" broker-a ".into()),
            Some(1),
            Some(10),
            Some(" GroupA ".into()),
            None,
            None,
            32,
        )
        .unwrap()
        .with_optional_namesrv_addr(Some(" 127.0.0.1:9876 ".into()));
        assert_eq!(consume.topic().as_str(), "TopicA");
        assert_eq!(consume.namesrv_addr(), Some("127.0.0.1:9876"));
    }

    #[test]
    fn decode_message_id_request_trims_and_skips_blank_ids() {
        let request =
            DecodeMessageIdRequest::try_new(vec![" 7F0000010000D8260BF075769D36C348 ".into(), " ".into()]).unwrap();

        assert_eq!(request.message_ids(), ["7F0000010000D8260BF075769D36C348"]);
    }

    #[test]
    fn decode_message_ids_returns_decoded_and_invalid_entries() {
        let request = DecodeMessageIdRequest::try_new(vec![
            "7F0000010000D8260BF075769D36C348".into(),
            "invalid".into(),
            "7F0000010007D8260BF075769D36C348".into(),
        ])
        .unwrap();

        let result = MessageService::decode_message_ids(&request);

        assert_eq!(result.entries.len(), 3);
        assert!(matches!(
            &result.entries[0].outcome,
            MessageIdDecodeStatus::Decoded {
                broker_ip,
                broker_port: 55334,
                commit_log_offset: 860316681131967304,
                ..
            } if broker_ip == "127.0.0.1"
        ));
        assert!(matches!(
            &result.entries[1].outcome,
            MessageIdDecodeStatus::Invalid { error } if error.contains("Invalid message ID length")
        ));
        assert!(matches!(
            &result.entries[2].outcome,
            MessageIdDecodeStatus::Invalid { error } if error.contains("port")
        ));
    }

    #[test]
    fn dump_compaction_log_request_trims_file_name() {
        let request = DumpCompactionLogRequest::try_new(Some(" ./compact.log ".into()));
        assert_eq!(request.file().unwrap().to_string_lossy(), "./compact.log");
    }

    #[test]
    fn dump_compaction_log_without_file_returns_missing_file_name_result() {
        let request = DumpCompactionLogRequest::try_new(None);
        let result = MessageService::dump_compaction_log_by_request(&request).unwrap();

        assert!(result.missing_file_name);
        assert!(result.messages.is_empty());
    }
}
