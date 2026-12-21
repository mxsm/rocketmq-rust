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

use std::fmt;
use std::marker::PhantomData;

use schemars::{schema_for, JsonSchema, Schema};
use serde::de::{value::MapAccessDeserializer, MapAccess, Visitor};
use serde::{Deserialize, Deserializer, Serialize};

use crate::response::{Commands, Connection, Execution, Sessions};
use crate::types::RouteTopic;
use crate::{
    ClusterName, CommandId, ConsumerGroup, DiagnoseLagParams, DoctorParams, ErrorCode, ExecutionId,
    InspectMessageParams, MonitoringParams, PlanOffsetParams, ProposeChange, RequestKey, SessionId, TopicName, WaitMs,
    WatchLagParams,
};

/// Accept only named fields, even for nested DTOs. Serde otherwise also
/// accepts a struct's positional representation (for example, an empty array).
pub(crate) fn object<'de, T: Deserialize<'de>, D: Deserializer<'de>>(d: D) -> Result<T, D::Error> {
    struct Object<T>(PhantomData<T>);
    impl<'de, T: Deserialize<'de>> Visitor<'de> for Object<T> {
        type Value = T;

        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("a JSON object")
        }

        fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<T, A::Error> {
            T::deserialize(MapAccessDeserializer::new(map))
        }
    }
    d.deserialize_map(Object(PhantomData))
}

// Optional fields may be omitted but must have the advertised type if present.
pub(crate) fn present<'de, T: Deserialize<'de>, D: Deserializer<'de>>(d: D) -> Result<Option<T>, D::Error> {
    T::deserialize(d).map(Some)
}

/// Tool names understood by this protocol. Implementations register only the
/// tools they support. Discovery never activates a command.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum Tool {
    TuiListSessions,
    TuiConnect,
    TuiListCommands,
    TuiExecute,
    TuiGetResult,
    TuiCancel,
    TuiSetView,
    TuiProposeChange,
}

impl Tool {
    /// Schemas for the tool arguments, without the local envelope.
    pub fn input_schema(self) -> Schema {
        match self {
            Self::TuiListSessions => schema_for!(ListSessions),
            Self::TuiConnect => schema_for!(Connect),
            Self::TuiListCommands => schema_for!(ListCommands),
            Self::TuiExecute => schema_for!(Execute),
            Self::TuiGetResult => schema_for!(GetResult),
            Self::TuiCancel => schema_for!(Cancel),
            Self::TuiSetView => schema_for!(SetView),
            Self::TuiProposeChange => schema_for!(ProposeChange),
        }
    }

    /// Schemas for successful tool calls. A failed execution can still be
    /// returned by a successful result lookup.
    pub fn output_schema(self) -> Schema {
        match self {
            Self::TuiListSessions => schema_for!(Sessions),
            Self::TuiConnect => schema_for!(Connection),
            Self::TuiListCommands => schema_for!(Commands),
            Self::TuiExecute | Self::TuiGetResult | Self::TuiCancel | Self::TuiProposeChange => schema_for!(Execution),
            Self::TuiSetView => {
                let mut schema = schema_for!(Execution);
                if let Some(required) = schema.get_mut("required").and_then(serde_json::Value::as_array_mut) {
                    required.push("view".into());
                }
                schema
            }
        }
    }
}

/// Local representation of a tool call. The adapter handles discovery locally.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "name", content = "arguments", rename_all = "snake_case", deny_unknown_fields)]
pub enum Request {
    TuiListSessions(#[serde(deserialize_with = "object")] ListSessions),
    TuiConnect(#[serde(deserialize_with = "object")] Connect),
    TuiListCommands(#[serde(deserialize_with = "object")] ListCommands),
    TuiExecute(#[serde(deserialize_with = "object")] Execute),
    TuiGetResult(#[serde(deserialize_with = "object")] GetResult),
    TuiCancel(#[serde(deserialize_with = "object")] Cancel),
    TuiSetView(#[serde(deserialize_with = "object")] SetView),
    TuiProposeChange(#[serde(deserialize_with = "object")] ProposeChange),
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ListSessions {}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Connect {
    pub session_id: SessionId,
    #[serde(default)]
    pub wait_ms: WaitMs,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ListCommands {
    pub session_id: SessionId,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "present")]
    #[schemars(with = "CommandId")]
    pub command: Option<CommandId>,
}

/// The command tag selects its exact parameter type. The TUI must independently
/// check its exposure policy and the paired connection before dispatch.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "command", deny_unknown_fields)]
#[schemars(extend("type" = "object"))]
pub enum Execute {
    #[serde(rename = "cluster.list")]
    ClusterList {
        session_id: SessionId,
        request_key: RequestKey,
        #[serde(deserialize_with = "object")]
        params: ClusterListParams,
        #[serde(default)]
        wait_ms: WaitMs,
    },
    #[serde(rename = "topic.route")]
    TopicRoute {
        session_id: SessionId,
        request_key: RequestKey,
        params: TopicParams,
        #[serde(default)]
        wait_ms: WaitMs,
    },
    #[serde(rename = "topic.cluster")]
    TopicCluster {
        session_id: SessionId,
        request_key: RequestKey,
        params: TopicParams,
        #[serde(default)]
        wait_ms: WaitMs,
    },
    #[serde(rename = "consumer.progress")]
    ConsumerProgress {
        session_id: SessionId,
        request_key: RequestKey,
        #[serde(deserialize_with = "object")]
        params: ConsumerProgressParams,
        #[serde(default)]
        wait_ms: WaitMs,
    },
    #[serde(rename = "consumer.start_monitoring")]
    ConsumerStartMonitoring {
        session_id: SessionId,
        request_key: RequestKey,
        params: MonitoringParams,
        #[serde(default)]
        wait_ms: WaitMs,
    },
    #[serde(rename = "doctor")]
    Doctor {
        session_id: SessionId,
        request_key: RequestKey,
        #[serde(deserialize_with = "object")]
        params: DoctorParams,
        #[serde(default)]
        wait_ms: WaitMs,
    },
    #[serde(rename = "diagnose.lag")]
    DiagnoseLag {
        session_id: SessionId,
        request_key: RequestKey,
        #[serde(deserialize_with = "object")]
        params: DiagnoseLagParams,
        #[serde(default)]
        wait_ms: WaitMs,
    },
    #[serde(rename = "watch.lag")]
    WatchLag {
        session_id: SessionId,
        request_key: RequestKey,
        params: WatchLagParams,
        #[serde(default)]
        wait_ms: WaitMs,
    },
    #[serde(rename = "plan.offset")]
    PlanOffset {
        session_id: SessionId,
        request_key: RequestKey,
        params: PlanOffsetParams,
        #[serde(default)]
        wait_ms: WaitMs,
    },
    #[serde(rename = "inspect.message")]
    InspectMessage {
        session_id: SessionId,
        request_key: RequestKey,
        params: InspectMessageParams,
        #[serde(default)]
        wait_ms: WaitMs,
    },
}

impl Execute {
    pub fn session_id(&self) -> &SessionId {
        match self {
            Self::ClusterList { session_id, .. }
            | Self::TopicRoute { session_id, .. }
            | Self::TopicCluster { session_id, .. }
            | Self::ConsumerProgress { session_id, .. }
            | Self::ConsumerStartMonitoring { session_id, .. }
            | Self::Doctor { session_id, .. }
            | Self::DiagnoseLag { session_id, .. }
            | Self::WatchLag { session_id, .. }
            | Self::PlanOffset { session_id, .. }
            | Self::InspectMessage { session_id, .. } => session_id,
        }
    }

    pub fn request_key(&self) -> &RequestKey {
        match self {
            Self::ClusterList { request_key, .. }
            | Self::TopicRoute { request_key, .. }
            | Self::TopicCluster { request_key, .. }
            | Self::ConsumerProgress { request_key, .. }
            | Self::ConsumerStartMonitoring { request_key, .. }
            | Self::Doctor { request_key, .. }
            | Self::DiagnoseLag { request_key, .. }
            | Self::WatchLag { request_key, .. }
            | Self::PlanOffset { request_key, .. }
            | Self::InspectMessage { request_key, .. } => request_key,
        }
    }

    pub fn wait_ms(&self) -> WaitMs {
        match self {
            Self::ClusterList { wait_ms, .. }
            | Self::TopicRoute { wait_ms, .. }
            | Self::TopicCluster { wait_ms, .. }
            | Self::ConsumerProgress { wait_ms, .. }
            | Self::ConsumerStartMonitoring { wait_ms, .. }
            | Self::Doctor { wait_ms, .. }
            | Self::DiagnoseLag { wait_ms, .. }
            | Self::WatchLag { wait_ms, .. }
            | Self::PlanOffset { wait_ms, .. }
            | Self::InspectMessage { wait_ms, .. } => *wait_ms,
        }
    }

    /// Compare retries within a single approved connection. Only the caller's
    /// wait budget can change without changing the normalized request.
    pub fn same_request(&self, other: &Self) -> bool {
        if self.session_id() != other.session_id() || self.request_key() != other.request_key() {
            return false;
        }
        match (self, other) {
            (Self::ClusterList { params, .. }, Self::ClusterList { params: other, .. }) => params == other,
            (Self::TopicRoute { params, .. }, Self::TopicRoute { params: other, .. })
            | (Self::TopicCluster { params, .. }, Self::TopicCluster { params: other, .. }) => params == other,
            (Self::ConsumerProgress { params, .. }, Self::ConsumerProgress { params: other, .. }) => params == other,
            (Self::ConsumerStartMonitoring { params, .. }, Self::ConsumerStartMonitoring { params: other, .. }) => {
                params == other
            }
            (Self::Doctor { params, .. }, Self::Doctor { params: other, .. }) => params == other,
            (Self::DiagnoseLag { params, .. }, Self::DiagnoseLag { params: other, .. }) => params == other,
            (Self::WatchLag { params, .. }, Self::WatchLag { params: other, .. }) => params == other,
            (Self::PlanOffset { params, .. }, Self::PlanOffset { params: other, .. }) => params == other,
            (Self::InspectMessage { params, .. }, Self::InspectMessage { params: other, .. }) => params == other,
            (
                Self::ClusterList { .. }
                | Self::TopicRoute { .. }
                | Self::TopicCluster { .. }
                | Self::ConsumerProgress { .. }
                | Self::ConsumerStartMonitoring { .. }
                | Self::Doctor { .. }
                | Self::DiagnoseLag { .. }
                | Self::WatchLag { .. }
                | Self::PlanOffset { .. }
                | Self::InspectMessage { .. },
                _,
            ) => false,
        }
    }
}

/// Base statistics only. An omitted cluster is resolved against the paired
/// context and must never be interpreted as all clusters.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ClusterListParams {
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "present")]
    #[schemars(with = "ClusterName")]
    pub cluster_name: Option<ClusterName>,
}

impl ClusterListParams {
    /// Parameter object advertised when the paired client requests details
    /// for the base cluster query. Excludes all execution envelope fields.
    pub fn schema() -> Schema {
        schema_for!(Self)
    }
}

/// One exact topic in the paired context for a route or cluster lookup.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, JsonSchema)]
pub struct TopicParams(TopicFields);

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
#[schemars(inline)]
struct TopicFields {
    topic: RouteTopic,
}

impl<'de> Deserialize<'de> for TopicParams {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        object(d).map(Self)
    }
}

impl TopicParams {
    /// # Errors
    /// Rejects controls and invalid topic names. After trimming, the name must
    /// be 1–127 ASCII letters, digits, percent signs, underscores, hyphens or pipes.
    pub fn try_new(topic: &str) -> Result<Self, ErrorCode> {
        Ok(Self(TopicFields {
            topic: topic.to_owned().try_into()?,
        }))
    }

    pub fn topic(&self) -> &str {
        self.0.topic.as_str()
    }

    pub fn schema() -> Schema {
        schema_for!(Self)
    }
}

/// A single group in the paired context. An omitted topic selects the group's topics.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ConsumerProgressParams {
    pub consumer_group: ConsumerGroup,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "present")]
    #[schemars(with = "TopicName")]
    pub topic_name: Option<TopicName>,
}

impl ConsumerProgressParams {
    /// Schema advertised by the paired window without the execution envelope.
    pub fn schema() -> Schema {
        schema_for!(Self)
    }
}

/// Exactly one lookup key is required. Both forms are scoped to the current
/// connection and must only read its state, even when the original receipt was lost.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(untagged, deny_unknown_fields)]
#[schemars(extend("type" = "object"))]
pub enum GetResult {
    ByExecution {
        session_id: SessionId,
        execution_id: ExecutionId,
        #[serde(default)]
        wait_ms: WaitMs,
        #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "present")]
        #[schemars(with = "u64")]
        after_seq: Option<u64>,
    },
    ByRequest {
        session_id: SessionId,
        request_key: RequestKey,
        #[serde(default)]
        wait_ms: WaitMs,
        #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "present")]
        #[schemars(with = "u64")]
        after_seq: Option<u64>,
    },
}

/// Stop a query or withdraw a pending proposal. An operator's execution
/// cannot be cancelled here. Cancelling an MCP wait never sends this request.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Cancel {
    pub session_id: SessionId,
    pub execution_id: ExecutionId,
}

/// Switch only the result currently visible on this connection. The window
/// chooses the concrete [`crate::View`] supported by the data and layout.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SetView {
    pub session_id: SessionId,
    pub execution_id: ExecutionId,
    #[serde(deserialize_with = "string_tag")]
    pub view: ViewMode,
}

/// A chart request may produce a table if the chart does not fit.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ViewMode {
    Chart,
    Table,
}

// MCP arguments and buffered summary objects can bypass the frame tag check.
// Reject Serde's alternate object and numeric enum representations.
pub(crate) fn string_tag<'de, T: Deserialize<'de>, D: Deserializer<'de>>(d: D) -> Result<T, D::Error> {
    use serde::de::IntoDeserializer;
    T::deserialize(String::deserialize(d)?.into_deserializer())
}
