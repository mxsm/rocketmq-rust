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

//! Single-master deletion. The list RPCs accept an exact endpoint and do
//! not rediscover targets or remove a cluster-wide NameServer route.

use rocketmq_admin_core::core::config_state::{ConditionalObject, ConditionalState, ConfigStateQueryAdmin};
use rocketmq_admin_core::core::consumer::{ConsumerMutationAdmin, DeleteSubscriptionGroupsRequest};
use rocketmq_admin_core::core::topic::{DeleteTopicsInBrokerRequest, TopicMutationAdmin};
use rocketmq_admin_core::mutation_client_adapter::MutationAdminBuilder;
use rocketmq_admin_core::named_context::NamedContext;
use rocketmq_admin_core::read_client_adapter::{DoctorStatus, ReadAdminSession};
use uuid::Uuid;

use crate::next::ops::{BrokerResult, Outcome};

enum Delete {
    Topic(DeleteTopicsInBrokerRequest),
    Group(DeleteSubscriptionGroupsRequest),
}

impl Delete {
    fn single(endpoint: &str, object: &ConditionalObject, baseline: &ConditionalState) -> Option<Self> {
        object.validate().ok()?;
        match (object, baseline) {
            (ConditionalObject::Topic(topic), ConditionalState::Topic { .. }) => {
                DeleteTopicsInBrokerRequest::try_new(endpoint, vec![topic.clone()])
                    .ok()
                    .map(Self::Topic)
            }
            (ConditionalObject::Group(group), ConditionalState::Group { .. }) => {
                // Removing offsets also avoids the Broker's lookup-or-create
                // path for deciding whether a group needs offset cleanup.
                DeleteSubscriptionGroupsRequest::try_new(endpoint, vec![group.clone()], true)
                    .ok()
                    .map(Self::Group)
            }
            _ => None,
        }
    }
}

async fn observe(
    reader: &mut ReadAdminSession,
    context: &NamedContext,
    endpoint: &str,
    object: &ConditionalObject,
) -> Option<ConditionalState> {
    if !matches!(
        reader.check_context_identity(context.request()).await,
        Ok(DoctorStatus::Passed)
    ) {
        return None;
    }
    // Conditional reads check Broker support before querying an individual
    // group. The legacy lookup can create the very group we just deleted.
    reader.query_conditional_state_at(endpoint, object).await.ok()
}

fn same_config(baseline: &ConditionalState, current: Option<&ConditionalState>) -> bool {
    use ConditionalState::{Group, Topic};
    match (baseline, current) {
        (Topic { config, .. }, Some(Topic { config: now, .. })) => config == now,
        (Group { config, .. }, Some(Group { config: now, .. })) => config == now,
        _ => false,
    }
}

fn result(acknowledged: bool, observed: Option<ConditionalState>) -> BrokerResult {
    // A missing reply could also mean the Broker applied only part of the
    // deletion. Never infer success from absence alone or resend the RPC.
    let outcome = if acknowledged && observed == Some(ConditionalState::Absent) {
        Outcome::Verified
    } else {
        Outcome::Unknown
    };
    let version = match observed {
        Some(ConditionalState::Topic { version, .. } | ConditionalState::Group { version, .. }) => Some(version),
        _ => None,
    };
    BrokerResult { outcome, version }
}

pub(super) async fn remove(
    builder: MutationAdminBuilder,
    context: &NamedContext,
    name: &str,
    object: &ConditionalObject,
    baseline: &ConditionalState,
    reader: &mut ReadAdminSession,
) -> BrokerResult {
    let refused = BrokerResult {
        outcome: Outcome::Failed,
        version: None,
    };
    let Some(endpoint) = context.request().master_address(name) else {
        return refused;
    };
    let Some(request) = Delete::single(endpoint, object, baseline) else {
        return refused;
    };
    let id = Uuid::new_v4().simple();
    let builder = builder
        .namesrv_addr(context.request().nameserver())
        .vip_channel_enabled(false)
        .admin_group(format!("admin-rm-{id}"))
        .instance_name(format!("admin-rm-{id}"));
    let Ok(mut writer) = Box::pin(builder.build_and_start()).await else {
        return refused;
    };

    // The Broker has no conditional delete. Open the writer first so no
    // session startup or discovery intervenes between the check and dispatch.
    let current = observe(reader, context, endpoint, object).await;
    let outcome = if same_config(baseline, current.as_ref()) {
        let acknowledged = match request {
            Delete::Topic(request) => writer.delete_topics_in_broker(&request).await.is_ok(),
            Delete::Group(request) => writer.delete_subscription_groups(&request).await.is_ok(),
        };
        result(acknowledged, observe(reader, context, endpoint, object).await)
    } else {
        refused
    };
    Box::pin(writer.shutdown()).await;
    outcome
}

#[cfg(test)]
mod tests {
    use rocketmq_admin_core::core::supervised_mutation::{
        SubscriptionGroupReplacement, TopicMessageType, TopicReplacement,
    };

    use super::*;

    fn topic(version: u64, perm: u32) -> ConditionalState {
        ConditionalState::Topic {
            version,
            config: TopicReplacement {
                read_queue_nums: 4,
                write_queue_nums: 2,
                perm,
                order: false,
                message_type: TopicMessageType::Normal,
            },
        }
    }

    #[test]
    fn only_a_matching_present_object_can_reach_the_pinned_broker() {
        let endpoint = "127.0.0.1:10911";
        let object = ConditionalObject::Topic("Orders".into());
        let reviewed = topic(1, 6);
        let Some(Delete::Topic(request)) = Delete::single(endpoint, &object, &reviewed) else {
            panic!("expected a Topic request");
        };
        assert_eq!(request.broker_addr, endpoint);
        assert_eq!(request.topics, ["Orders"]);
        assert!(Delete::single(endpoint, &object, &ConditionalState::Absent).is_none());
        assert!(Delete::single(endpoint, &ConditionalObject::Group("Orders".into()), &reviewed).is_none());
        assert!(same_config(&reviewed, Some(&topic(2, 6))));
        assert!(!same_config(&reviewed, Some(&topic(1, 4))));
        assert!(!same_config(&reviewed, Some(&ConditionalState::Absent)));
        assert!(!same_config(&reviewed, None));
    }

    #[test]
    fn the_single_group_request_includes_only_its_own_offsets() {
        let endpoint = "127.0.0.1:10911";
        let object = ConditionalObject::Group("warehouse".into());
        let mut current = ConditionalState::Group {
            version: 1,
            config: SubscriptionGroupReplacement {
                consume_enable: true,
                consume_from_min_enable: false,
                consume_broadcast_enable: true,
                consume_message_orderly: false,
                retry_queue_nums: 1,
                retry_max_times: 16,
                broker_id: 0,
                which_broker_when_consume_slowly: 1,
                notify_consumer_ids_changed_enable: true,
                group_sys_flag: 0,
                consume_timeout_minute: 15,
            },
        };
        let reviewed = current.clone();
        let Some(Delete::Group(request)) = Delete::single(endpoint, &object, &reviewed) else {
            panic!("expected a subscription group request");
        };
        assert_eq!(request.broker_addr, endpoint);
        assert_eq!(request.group_names, ["warehouse"]);
        assert!(request.clean_offset);
        assert!(same_config(&reviewed, Some(&current)));
        if let ConditionalState::Group { config, .. } = &mut current {
            config.retry_max_times += 1;
        }
        assert!(!same_config(&reviewed, Some(&current)));
    }

    #[test]
    fn verification_requires_both_acknowledgement_and_explicit_absence() {
        assert!(result(true, Some(ConditionalState::Absent)).outcome == Outcome::Verified);
        assert!(result(false, Some(ConditionalState::Absent)).outcome == Outcome::Unknown);
        assert!(result(true, Some(ConditionalState::Unsupported)).outcome == Outcome::Unknown);
        assert!(result(true, None).outcome == Outcome::Unknown);
        let recreated = result(true, Some(topic(7, 6)));
        assert!(recreated.outcome == Outcome::Unknown);
        assert_eq!(recreated.version, Some(7));
    }
}
