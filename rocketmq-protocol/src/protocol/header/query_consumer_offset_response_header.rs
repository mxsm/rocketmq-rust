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

use rocketmq_macros::RequestHeaderCodec;
use serde::Deserialize;
use serde::Serialize;

#[derive(Debug, Clone, Serialize, Deserialize, RequestHeaderCodec, Default)]
#[serde(rename_all = "camelCase")]
#[header(
    type_id = "rocketmq_protocol::protocol::header::query_consumer_offset_response_header::QueryConsumerOffsetResponseHeader",
    java_class = "org.apache.rocketmq.remoting.protocol.header.QueryConsumerOffsetResponseHeader"
)]
pub struct QueryConsumerOffsetResponseHeader {
    pub offset: Option<i64>,
}

/// Optional request 14 extension. A normal response, including an echoed
/// probe, is never evidence of support for a conditional reset.
pub const OFFSET_PLAN_PROBE: &str = "offsetPlanProbe";
pub const OFFSET_PLAN_PROOF: &str = "offsetPlanProof";

/// Exact query result. An offset alone is an observation, never proof of
/// the conditional update baseline on older Brokers.
pub struct OffsetPlanObservation {
    pub offset: Option<i64>,
    pub proof: Option<OffsetPlanProof>,
}

/// Version 1 evidence for one local, readable queue. The accompanying
/// standard offset, when present, is the actual conditional table entry.
/// This is a read observation, not an authorization or a write capability.
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OffsetPlanProof {
    pub version: String,
    pub cluster: String,
    pub broker: String,
    pub broker_id: u64,
    pub role: String,
    pub instance: String,
    pub group: String,
    pub topic: String,
    pub queue_id: i32,
    pub read_queues: u32,
    pub source: String,
    pub pending: bool,
    pub conditional: Option<String>,
    pub minimum: Option<i64>,
    pub maximum: Option<i64>,
    /// Store time in milliseconds at the retained minimum, when observable.
    /// A rewind to that boundary requires proof on both sides of the search.
    pub minimum_timestamp: Option<i64>,
}

impl OffsetPlanProof {
    /// Restrict the extended query to business topics and unprotected groups,
    /// including when the Broker runs without authorization.
    pub fn valid_target(topic: &str, group: &str) -> bool {
        use rocketmq_model::common::topic::TopicValidator;

        use crate::protocol::namespace_util::NamespaceUtil;
        use crate::protocol::subscription::subscription_group_config::is_protected_consumer_group;
        use crate::protocol::subscription::subscription_group_config::validate_subscription_group_name;

        TopicValidator::validate_topic(topic).valid()
            && !TopicValidator::is_system_topic(topic)
            && !NamespaceUtil::is_retry_topic(topic)
            && !NamespaceUtil::is_dlq_topic(topic)
            && validate_subscription_group_name(group).is_ok()
            && !is_protected_consumer_group(group)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use cheetah_string::CheetahString;

    use super::*;
    use crate::protocol::command_custom_header::FromMap;

    #[test]
    fn query_consumer_offset_response_header_serialization() {
        let header = QueryConsumerOffsetResponseHeader { offset: Some(12345) };
        let json = serde_json::to_string(&header).unwrap();
        assert_eq!(json, r#"{"offset":12345}"#);

        let header_none = QueryConsumerOffsetResponseHeader { offset: None };
        let json_none = serde_json::to_string(&header_none).unwrap();
        assert_eq!(json_none, r#"{"offset":null}"#);
    }

    #[test]
    fn query_consumer_offset_response_header_deserialization() {
        let json = r#"{"offset":12345}"#;
        let header: QueryConsumerOffsetResponseHeader = serde_json::from_str(json).unwrap();
        assert_eq!(header.offset, Some(12345));

        let json_none = r#"{"offset":null}"#;
        let header_none: QueryConsumerOffsetResponseHeader = serde_json::from_str(json_none).unwrap();
        assert!(header_none.offset.is_none());
    }

    #[test]
    fn query_consumer_offset_response_header_from_map() {
        let mut map = HashMap::new();
        map.insert(CheetahString::from("offset"), CheetahString::from("12345"));
        let header = <QueryConsumerOffsetResponseHeader as FromMap>::from(&map).unwrap();
        assert_eq!(header.offset, Some(12345));

        let map_empty = HashMap::new();
        let header_none = <QueryConsumerOffsetResponseHeader as FromMap>::from(&map_empty).unwrap();
        assert!(header_none.offset.is_none());
    }
}
