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

use std::collections::HashSet;

use rocketmq_model::common::mix_all::RETRY_GROUP_TOPIC_PREFIX;
use rocketmq_protocol::code::request_code::RequestCode;
use rocketmq_protocol::protocol::body::create_topic_list_request_body::CreateTopicListRequestBody;
use rocketmq_protocol::protocol::body::delete_subscription_group_list_request_body::DeleteSubscriptionGroupListRequestBody;
use rocketmq_protocol::protocol::body::delete_topic_list_request_body::DeleteTopicListRequestBody;
use rocketmq_protocol::protocol::body::subscription_group_list::SubscriptionGroupList;
use rocketmq_protocol::protocol::body::supervised_mutation::{
    ExpectedState, SupervisedSubscriptionGroupConfigCasRequestBody, SupervisedTopicConfigCasRequestBody,
};
use rocketmq_protocol::protocol::header::create_topic_request_header::CreateTopicRequestHeader;
use rocketmq_protocol::protocol::header::delete_subscription_group_request_header::DeleteSubscriptionGroupRequestHeader;
use rocketmq_protocol::protocol::header::delete_topic_request_header::DeleteTopicRequestHeader;
use rocketmq_protocol::protocol::header::get_subscription_group_config_request_header::GetSubscriptionGroupConfigRequestHeader;
use rocketmq_protocol::protocol::header::get_topic_config_request_header::GetTopicConfigRequestHeader;
use rocketmq_protocol::protocol::header::update_group_forbidden_request_header::UpdateGroupForbiddenRequestHeader;
use rocketmq_protocol::protocol::header::update_subscription_group_config_cas_request_header::UpdateSubscriptionGroupConfigCasRequestHeader;
use rocketmq_protocol::protocol::header::update_topic_config_cas_request_header::UpdateTopicConfigCasRequestHeader;
use rocketmq_protocol::protocol::remoting_command::RemotingCommand;
use rocketmq_protocol::protocol::static_topic::topic_queue_mapping_detail::TopicQueueMappingDetail;
use rocketmq_protocol::protocol::subscription::subscription_group_config::{
    validate_subscription_group_configs, SubscriptionGroupConfig,
};
use rocketmq_protocol::protocol::RemotingDeserializable;
use rocketmq_security_api::{Action, ResourcePattern, ResourceType};

use super::{DefaultAuthorizationContext, DefaultAuthorizationContextBuilder, Resource, TOPIC};
use crate::{AuthServiceError, AuthServiceResult};

fn replacement_action(state: ExpectedState) -> Action {
    match state {
        ExpectedState::Absent => Action::Create,
        ExpectedState::Present { .. } => Action::Update,
    }
}

// A group configuration is keyed by the exact name, even if it starts with a
// retry or dead-letter prefix. Only a retry *topic* denotes a different resource.
fn literal_group(name: &str) -> Resource {
    Resource::of(ResourceType::Group, Some(name.to_owned()), ResourcePattern::Literal)
}

fn group_resource(name: &str) -> AuthServiceResult<Resource> {
    Ok(literal_group(DefaultAuthorizationContextBuilder::require_group(name)?))
}

fn topic_resource(name: &str) -> AuthServiceResult<Resource> {
    let name = DefaultAuthorizationContextBuilder::require_topic(name)?;
    match name.strip_prefix(RETRY_GROUP_TOPIC_PREFIX) {
        Some("") => Err(AuthServiceError::invalid_context("missing retry group")),
        Some(group) => Ok(literal_group(group)),
        None => Ok(Resource::of_topic(name)),
    }
}

fn static_topic(command: &RemotingCommand) -> AuthServiceResult<Resource> {
    let header = command
        .decode_command_custom_header::<CreateTopicRequestHeader>()
        .map_err(AuthServiceError::invalid_context_source)?;
    let topic = DefaultAuthorizationContextBuilder::require_topic(&header.topic)?;
    let bytes = DefaultAuthorizationContextBuilder::require_body(command, "static topic mapping")?;
    let body = std::str::from_utf8(bytes).map_err(AuthServiceError::invalid_context_source)?;
    // The Java Admin client may send unquoted integer keys in currIdMap and hostedQueues.
    let detail = TopicQueueMappingDetail::from_fastjson(body).map_err(AuthServiceError::invalid_context_source)?;
    if detail.topic_queue_mapping_info.topic.as_deref() != Some(topic) {
        return Err(AuthServiceError::invalid_context(
            "static topic mapping does not match the header",
        ));
    }
    // Java's static mapping authorizes the literal Topic named by both fields.
    Ok(Resource::of_topic(topic))
}

impl DefaultAuthorizationContextBuilder {
    /// A recognized configuration operation must produce a complete, nonempty
    /// list. Only unrelated operations can fall through to annotation lookup.
    pub(super) fn admin_config_contexts(
        &self,
        code: RequestCode,
        command: &RemotingCommand,
        subject: Option<&str>,
        source_ip: &str,
        rpc_code: &str,
    ) -> AuthServiceResult<Option<Vec<DefaultAuthorizationContext>>> {
        let mut contexts = Vec::new();
        let mut push = |resource, action| {
            contexts.push(self.build_context(subject, resource, vec![action], source_ip, rpc_code));
        };
        let mut upsert_group = |name: &str| {
            // The legacy upsert has no expected state. Actions in one context
            // are alternatives, so require two separate decisions.
            push(literal_group(name), Action::Create);
            push(literal_group(name), Action::Update);
        };
        match code {
            RequestCode::UpdateAndCreateSubscriptionGroup => {
                let body = Self::require_body(command, "subscription group")?;
                let config = SubscriptionGroupConfig::decode(body).map_err(AuthServiceError::invalid_context_source)?;
                upsert_group(Self::require_group(config.group_name())?);
            }
            RequestCode::UpdateAndCreateSubscriptionGroupList => {
                let body = Self::require_body(command, "subscription group list")?;
                let list = SubscriptionGroupList::decode(body).map_err(AuthServiceError::invalid_context_source)?;
                validate_subscription_group_configs(&list.group_config_list)
                    .map_err(AuthServiceError::invalid_context_source)?;
                for group in list.group_config_list {
                    upsert_group(group.group_name());
                }
            }
            RequestCode::UpdateSubscriptionGroupConfigCas => {
                let header = command
                    .decode_command_custom_header::<UpdateSubscriptionGroupConfigCasRequestHeader>()
                    .map_err(AuthServiceError::invalid_context_source)?;
                push(group_resource(&header.group)?, Action::Update);
            }
            RequestCode::UpdateSubscriptionGroupConfigStateCas => {
                let header = command
                    .decode_command_custom_header::<GetSubscriptionGroupConfigRequestHeader>()
                    .map_err(AuthServiceError::invalid_context_source)?;
                let body = serde_json::from_slice::<SupervisedSubscriptionGroupConfigCasRequestBody>(
                    Self::require_body(command, "supervised Subscription Group replacement")?,
                )
                .map_err(AuthServiceError::invalid_context_source)?;
                push(group_resource(&header.group)?, replacement_action(body.expected_state));
            }
            RequestCode::GetSubscriptionGroupConfig => {
                let header = command
                    .decode_command_custom_header::<GetSubscriptionGroupConfigRequestHeader>()
                    .map_err(AuthServiceError::invalid_context_source)?;
                push(group_resource(&header.group)?, Action::Get);
            }
            RequestCode::DeleteSubscriptionGroup => {
                let header = command
                    .decode_command_custom_header::<DeleteSubscriptionGroupRequestHeader>()
                    .map_err(AuthServiceError::invalid_context_source)?;
                push(group_resource(&header.group_name)?, Action::Delete);
            }
            RequestCode::DeleteSubscriptionGroupList => {
                let body = Self::require_body(command, "batch group delete")?;
                let list = DeleteSubscriptionGroupListRequestBody::decode(body)
                    .map_err(AuthServiceError::invalid_context_source)?;
                let mut seen = HashSet::new();
                for name in &list.group_name_list {
                    if seen.insert(name) {
                        push(group_resource(name)?, Action::Delete);
                    }
                }
            }
            RequestCode::UpdateAndGetGroupForbidden => {
                let header = command
                    .decode_command_custom_header::<UpdateGroupForbiddenRequestHeader>()
                    .map_err(AuthServiceError::invalid_context_source)?;
                push(group_resource(&header.group)?, Action::Update);
                push(topic_resource(&header.topic)?, Action::Update);
            }
            RequestCode::UpdateAndCreateTopic => {
                let name = command
                    .ext_fields()
                    .and_then(|fields| self.field_value(fields, TOPIC))
                    .ok_or_else(|| AuthServiceError::invalid_context("missing topic name"))?;
                push(topic_resource(name)?, Action::Create);
            }
            RequestCode::UpdateAndCreateTopicList => {
                let body = Self::require_body(command, "topic list")?;
                let list =
                    CreateTopicListRequestBody::decode(body).map_err(AuthServiceError::invalid_context_source)?;
                let mut seen = HashSet::new();
                for config in &list.topic_config_list {
                    let name = config
                        .topic_name
                        .as_deref()
                        .ok_or_else(|| AuthServiceError::invalid_context("missing topic name"))?;
                    if seen.insert(name) {
                        push(topic_resource(name)?, Action::Create);
                    }
                }
            }
            RequestCode::UpdateAndCreateStaticTopic => push(static_topic(command)?, Action::Create),
            RequestCode::UpdateTopicConfigCas => {
                let header = command
                    .decode_command_custom_header::<UpdateTopicConfigCasRequestHeader>()
                    .map_err(AuthServiceError::invalid_context_source)?;
                push(topic_resource(&header.topic)?, Action::Update);
            }
            RequestCode::UpdateTopicConfigStateCas => {
                let header = command
                    .decode_command_custom_header::<GetTopicConfigRequestHeader>()
                    .map_err(AuthServiceError::invalid_context_source)?;
                let body = serde_json::from_slice::<SupervisedTopicConfigCasRequestBody>(Self::require_body(
                    command,
                    "supervised Topic replacement",
                )?)
                .map_err(AuthServiceError::invalid_context_source)?;
                push(topic_resource(&header.topic)?, replacement_action(body.expected_state));
            }
            RequestCode::DeleteTopicInBroker => {
                let header = command
                    .decode_command_custom_header::<DeleteTopicRequestHeader>()
                    .map_err(AuthServiceError::invalid_context_source)?;
                push(topic_resource(&header.topic)?, Action::Delete);
            }
            RequestCode::DeleteTopicInBrokerList => {
                let body = Self::require_body(command, "batch topic delete")?;
                let list =
                    DeleteTopicListRequestBody::decode(body).map_err(AuthServiceError::invalid_context_source)?;
                let mut seen = HashSet::new();
                for name in &list.topic_list {
                    if seen.insert(name) {
                        push(topic_resource(name)?, Action::Delete);
                    }
                }
            }
            _ => return Ok(None),
        }
        if contexts.is_empty() {
            return Err(AuthServiceError::invalid_context(
                "missing required authorization context",
            ));
        }
        Ok(Some(contexts))
    }
}

#[cfg(test)]
mod tests {
    use rocketmq_model::common::config::TopicConfig;
    use rocketmq_protocol::protocol::RemotingSerializable;

    use super::*;
    use crate::authorization::builder::AuthorizationContextBuilder;
    use crate::{AuthConfig, AuthFailureKind, RemotingAuthContext};

    fn build(command: &RemotingCommand) -> AuthServiceResult<Vec<DefaultAuthorizationContext>> {
        DefaultAuthorizationContextBuilder::new(AuthConfig::default())
            .build_from_remoting(&RemotingAuthContext::embedded("admin-write-test"), command)
    }

    fn topics(topic_config_list: Vec<TopicConfig>) -> RemotingCommand {
        let body = CreateTopicListRequestBody { topic_config_list };
        RemotingCommand::create_remoting_command(RequestCode::UpdateAndCreateTopicList).set_body(body.encode().unwrap())
    }

    #[test]
    fn group_writes_require_both_actions_on_each_actual_group() {
        for (code, body, groups) in [
            (
                RequestCode::UpdateAndCreateSubscriptionGroup,
                r#"{"groupName":"A"}"#,
                vec!["A"],
            ),
            (
                RequestCode::UpdateAndCreateSubscriptionGroupList,
                r#"{"groupConfigList":[{"groupName":"A"},{"groupName":"%RETRY%B"}]}"#,
                vec!["A", "%RETRY%B"],
            ),
        ] {
            let mut command = RemotingCommand::create_remoting_command(code).set_body(body.as_bytes());
            let without_fields = build(&command).unwrap();
            assert_eq!(without_fields.len(), groups.len() * 2);
            command.add_ext_field("AccessKey", "operator");
            command.add_ext_field("groupName", "unrelated");
            let contexts = build(&command).unwrap();
            assert_eq!(contexts.len(), groups.len() * 2);
            for (pair, name) in contexts.chunks_exact(2).zip(groups) {
                for (context, action) in pair.iter().zip([Action::Create, Action::Update]) {
                    assert_eq!(context.subject_key(), Some("User:operator"));
                    assert_eq!(context.resource_key(), Some(format!("Group:{name}")));
                    assert_eq!(context.actions(), &[action]);
                    assert_eq!(context.rpc_code(), Some(code.to_i32().to_string().as_str()));
                }
            }
        }
    }

    #[test]
    fn batch_topics_match_single_topic_authorization_for_each_distinct_name() {
        let names = ["A", "B", "%RETRY%workers"];
        let command = topics(names.into_iter().chain(["A"]).map(TopicConfig::new).collect());
        let contexts = build(&command).unwrap();
        assert_eq!(contexts.len(), names.len());
        let keys = ["Topic:A", "Topic:B", "Group:workers"];
        for ((context, name), key) in contexts.iter().zip(names).zip(keys) {
            let mut single = RemotingCommand::create_remoting_command(RequestCode::UpdateAndCreateTopic);
            single.add_ext_field("topic", name);
            let expected = build(&single).unwrap();
            assert_eq!(expected[0].resource_key().as_deref(), Some(key));
            assert_eq!(context.resource_key().as_deref(), Some(key));
            assert_eq!(context.actions(), &[Action::Create]);
            assert_eq!(context.rpc_code(), Some(command.code().to_string().as_str()));
        }
    }

    fn fields(code: RequestCode, pairs: &[(&str, &str)]) -> RemotingCommand {
        let mut command = RemotingCommand::create_remoting_command(code);
        for &(key, value) in pairs {
            command.add_ext_field(key.to_owned(), value.to_owned());
        }
        command
    }

    fn static_request() -> RemotingCommand {
        fields(
            RequestCode::UpdateAndCreateStaticTopic,
            &[
                ("topic", "orders"),
                ("defaultTopic", "TBW102"),
                ("readQueueNums", "1"),
                ("writeQueueNums", "1"),
                ("perm", "6"),
                ("topicFilterType", "SINGLE_TAG"),
                ("order", "false"),
            ],
        )
    }

    #[test]
    fn static_topic_requires_matching_header_and_mapping_including_java_numeric_keys() {
        for body in [
            r#"{"topic":"orders","totalQueues":1,"epoch":1,"dirty":false,"currIdMap":{"0":0}}"#,
            r#"{"topic":"orders","totalQueues":1,"epoch":1,"dirty":false,"currIdMap":{0:0},"hostedQueues":{0:[]}}"#,
        ] {
            let contexts = build(&static_request().set_body(body)).unwrap();
            assert_eq!(contexts.len(), 1);
            assert_eq!(contexts[0].resource_key().as_deref(), Some("Topic:orders"));
            assert_eq!(contexts[0].actions(), &[Action::Create]);
        }
        for body in [
            "{",
            r#"{"topic":"other","totalQueues":1,"epoch":1,"dirty":false,"currIdMap":{0:0}}"#,
            r#"{"totalQueues":1,"epoch":1,"dirty":false}"#,
            r#"{"topic":"","totalQueues":1,"epoch":1,"dirty":false}"#,
        ] {
            assert_eq!(
                build(&static_request().set_body(body)).unwrap_err().kind(),
                AuthFailureKind::InvalidInput
            );
        }
    }

    #[test]
    fn group_config_operations_authorize_the_literal_storage_key() {
        for group in ["%RETRY%workers", "%DLQ%workers"] {
            let delete_list = DeleteSubscriptionGroupListRequestBody {
                group_name_list: vec![group.into(), group.into()],
                clean_offset: false,
            };
            for (command, action) in [
                (
                    fields(RequestCode::GetSubscriptionGroupConfig, &[("group", group)]),
                    Action::Get,
                ),
                (
                    fields(
                        RequestCode::UpdateSubscriptionGroupConfigCas,
                        &[
                            ("group", group),
                            ("groupName", "other"),
                            ("expectedVersion", "7"),
                            ("retryMaxTimes", "3"),
                        ],
                    ),
                    Action::Update,
                ),
                (
                    fields(
                        RequestCode::DeleteSubscriptionGroup,
                        &[("groupName", group), ("group", "other")],
                    ),
                    Action::Delete,
                ),
                (
                    RemotingCommand::create_remoting_command(RequestCode::DeleteSubscriptionGroupList)
                        .set_body(delete_list.encode().unwrap()),
                    Action::Delete,
                ),
            ] {
                let contexts = build(&command).unwrap();
                assert_eq!(contexts.len(), 1);
                assert_eq!(contexts[0].resource_key(), Some(format!("Group:{group}")));
                assert_eq!(contexts[0].actions(), &[action]);
            }
        }
        let forbidden = fields(
            RequestCode::UpdateAndGetGroupForbidden,
            &[("group", "%RETRY%workers"), ("topic", "orders")],
        );
        let contexts = build(&forbidden).unwrap();
        assert_eq!(contexts.len(), 2);
        assert_eq!(contexts[0].resource_key().as_deref(), Some("Group:%RETRY%workers"));
        assert_eq!(contexts[1].resource_key().as_deref(), Some("Topic:orders"));
        assert!(contexts.iter().all(|context| context.actions() == [Action::Update]));
    }

    #[test]
    fn topic_patch_and_deletes_apply_the_same_retry_mapping_as_create() {
        for (topic, key) in [("orders", "Topic:orders"), ("%RETRY%workers", "Group:workers")] {
            let delete_list = DeleteTopicListRequestBody {
                topic_list: vec![topic.into()],
            };
            for (command, action) in [
                (
                    fields(
                        RequestCode::UpdateTopicConfigCas,
                        &[("topic", topic), ("expectedVersion", "7"), ("readQueueNums", "3")],
                    ),
                    Action::Update,
                ),
                (
                    fields(RequestCode::DeleteTopicInBroker, &[("topic", topic)]),
                    Action::Delete,
                ),
                (
                    RemotingCommand::create_remoting_command(RequestCode::DeleteTopicInBrokerList)
                        .set_body(delete_list.encode().unwrap()),
                    Action::Delete,
                ),
            ] {
                let contexts = build(&command).unwrap();
                assert_eq!(contexts.len(), 1);
                assert_eq!(contexts[0].resource_key().as_deref(), Some(key));
                assert_eq!(contexts[0].actions(), &[action]);
            }
        }
    }

    #[test]
    fn incomplete_writes_never_produce_an_empty_or_partial_authorization() {
        let group = RequestCode::UpdateAndCreateSubscriptionGroup;
        let groups = RequestCode::UpdateAndCreateSubscriptionGroupList;
        let list = RequestCode::UpdateAndCreateTopicList;
        let request = RemotingCommand::create_remoting_command;
        for command in [
            request(RequestCode::UpdateAndCreateTopic),
            request(RequestCode::UpdateAndCreateStaticTopic),
            static_request(),
            request(RequestCode::UpdateTopicConfigCas),
            fields(RequestCode::UpdateTopicConfigCas, &[("topic", "orders")]),
            fields(
                RequestCode::UpdateTopicConfigCas,
                &[("topic", "bad name"), ("expectedVersion", "3")],
            ),
            request(RequestCode::UpdateSubscriptionGroupConfigCas),
            fields(RequestCode::UpdateSubscriptionGroupConfigCas, &[("group", "workers")]),
            fields(
                RequestCode::UpdateSubscriptionGroupConfigCas,
                &[("groupName", "workers"), ("expectedVersion", "3")],
            ),
            fields(RequestCode::UpdateAndGetGroupForbidden, &[("group", "workers")]),
            fields(RequestCode::UpdateAndGetGroupForbidden, &[("topic", "orders")]),
            request(RequestCode::DeleteTopicInBroker),
            fields(RequestCode::DeleteTopicInBroker, &[("topic", "%RETRY%")]),
            request(RequestCode::DeleteSubscriptionGroup),
            fields(RequestCode::DeleteSubscriptionGroup, &[("groupName", "")]),
            request(RequestCode::DeleteSubscriptionGroupList).set_body(r#"{"groupNameList":[]}"#),
            request(RequestCode::DeleteSubscriptionGroupList).set_body(r#"{"groupNameList":["A","bad name"]}"#),
            request(RequestCode::DeleteTopicInBrokerList).set_body(r#"{"topicList":[]}"#),
            request(RequestCode::DeleteTopicInBrokerList).set_body(r#"{"topicList":["A",""]}"#),
            request(group),
            request(group).set_body("{"),
            request(group).set_body("{}"),
            request(group).set_body(r#"{"groupName":"bad name"}"#),
            request(groups),
            request(groups).set_body("{"),
            request(groups).set_body(r#"{"groupConfigList":[]}"#),
            request(groups).set_body(r#"{"groupConfigList":[{"groupName":"A"},{}]}"#),
            request(groups).set_body(r#"{"groupConfigList":[{"groupName":"A"},{"groupName":"A"}]}"#),
            request(list),
            request(list).set_body("{"),
            topics(vec![]),
            topics(vec![TopicConfig::new("A"), TopicConfig::default()]),
            topics(vec![TopicConfig::new("A"), TopicConfig::new("bad name")]),
        ] {
            let error = build(&command).unwrap_err();
            assert_eq!(error.kind(), AuthFailureKind::InvalidInput, "code {}", command.code());
        }
    }
}
