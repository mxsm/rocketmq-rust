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

#[cfg(any(feature = "admin-read", feature = "admin-mutation"))]
mod acl_workspace;
#[cfg(feature = "admin-full")]
mod capability;
pub mod default_mq_admin_ext;
pub mod default_mq_admin_ext_impl;
#[cfg(feature = "admin-read")]
mod mq_admin_acl_read_ext;
#[cfg(feature = "admin-read")]
pub use acl_workspace::{AclWorkspaceDocuments, AclWorkspaceReadKind, MQAdminAclWorkspaceReadExt};
#[cfg(feature = "admin-mutation")]
pub use acl_workspace::{AclWorkspaceWrite, MQAdminAclWorkspaceMutationExt};
#[cfg(feature = "admin-read")]
mod mq_admin_consumer_observation_read_ext;
#[cfg(feature = "admin-read")]
mod mq_admin_consumer_runtime_read_ext;
#[cfg(feature = "admin-read")]
mod mq_admin_infrastructure_observation_read_ext;
#[cfg(feature = "admin-read")]
mod mq_admin_nameserver_route_read_ext;
#[cfg(feature = "admin-read")]
pub use mq_admin_nameserver_route_read_ext::{
    MQAdminNameserverRouteReadExt, NameserverReadOperation, NameserverReadReply, NameserverReplyStatus,
};
#[cfg(feature = "admin-read")]
mod mq_admin_lite_read_ext;
#[cfg(feature = "admin-read")]
mod mq_admin_message_index_read_ext;
#[cfg(feature = "admin-mutation")]
mod mq_admin_mutation_ext;
#[cfg(feature = "admin-read")]
mod mq_admin_read_ext;
#[cfg(feature = "admin-read")]
mod mq_admin_topic_stats_read_ext;
#[cfg(feature = "admin-read")]
mod mq_admin_topic_subscriber_read_ext;

#[cfg(feature = "admin-full")]
pub use capability::AuthAdmin;
#[cfg(feature = "admin-full")]
pub use capability::BrokerAdmin;
#[cfg(feature = "admin-full")]
pub use capability::ConsumerAdmin;
#[cfg(feature = "admin-full")]
pub use capability::OffsetAdmin;
#[cfg(feature = "admin-full")]
pub use capability::RouteAdmin;
#[cfg(feature = "admin-full")]
pub use capability::TopicAdmin;
pub use default_mq_admin_ext::DefaultMQAdminExt;
pub use default_mq_admin_ext_impl::DefaultMQAdminExtImpl;
#[cfg(feature = "admin-read")]
pub use mq_admin_acl_read_ext::AclUserRead;
#[cfg(feature = "admin-read")]
pub use mq_admin_acl_read_ext::MQAdminAclReadExt;
#[cfg(feature = "admin-read")]
pub use mq_admin_consumer_observation_read_ext::ConsumerConnectionRead;
#[cfg(feature = "admin-read")]
pub use mq_admin_consumer_observation_read_ext::ConsumerGroupConfigRead;
#[cfg(feature = "admin-read")]
pub use mq_admin_consumer_observation_read_ext::ConsumerProgressRead;
#[cfg(feature = "admin-read")]
pub use mq_admin_consumer_observation_read_ext::MQAdminConsumerObservationReadExt;
#[cfg(feature = "admin-read")]
pub use mq_admin_consumer_runtime_read_ext::MQAdminConsumerRuntimeReadExt;
#[cfg(feature = "admin-read")]
pub use mq_admin_infrastructure_observation_read_ext::InfrastructureObservationReadError;
#[cfg(feature = "admin-read")]
pub use mq_admin_infrastructure_observation_read_ext::InfrastructureObservationReadErrorCode;
#[cfg(feature = "admin-read")]
pub use mq_admin_infrastructure_observation_read_ext::MQAdminInfrastructureObservationReadExt;
#[cfg(feature = "admin-read")]
pub use mq_admin_lite_read_ext::MQAdminLiteReadExt;
#[cfg(feature = "admin-read")]
pub use mq_admin_message_index_read_ext::MQAdminMessageIndexReadExt;
#[cfg(feature = "admin-read")]
pub use mq_admin_message_index_read_ext::MessageIndexQuery;
#[cfg(feature = "admin-read")]
pub use mq_admin_message_index_read_ext::MessageTailRead;
#[cfg(feature = "admin-read")]
pub use mq_admin_message_index_read_ext::MessageTraceRead;
#[cfg(feature = "admin-read")]
pub use mq_admin_message_index_read_ext::MessageTraceRecordsRead;
#[cfg(feature = "admin-mutation")]
pub use mq_admin_mutation_ext::BrokerConfigPatchResult;
#[cfg(feature = "admin-mutation")]
pub use mq_admin_mutation_ext::BrokerMutationConfigState;
#[cfg(feature = "admin-mutation")]
pub use mq_admin_mutation_ext::ConsumerOffsetCasResult;
#[cfg(feature = "admin-mutation")]
pub use mq_admin_mutation_ext::ConsumerOffsetMutationReport;
#[cfg(feature = "admin-mutation")]
pub use mq_admin_mutation_ext::ConsumerOffsetResetError;
#[cfg(feature = "admin-mutation")]
pub use mq_admin_mutation_ext::ConsumerOffsetTargetReport;
#[cfg(feature = "admin-mutation")]
pub use mq_admin_mutation_ext::MQAdminMutationExt;
#[cfg(feature = "admin-mutation")]
pub use mq_admin_mutation_ext::MessageRequestModeCasReport;
#[cfg(feature = "admin-mutation")]
pub use mq_admin_mutation_ext::MetadataCasReport;
#[cfg(feature = "admin-mutation")]
pub use mq_admin_mutation_ext::MutationBrokerLogFilterStatus;
#[cfg(feature = "admin-mutation")]
pub use mq_admin_mutation_ext::MutationConsumerOffsetPreview;
#[cfg(feature = "admin-mutation")]
pub use mq_admin_mutation_ext::MutationExpectedMessageRequestMode;
#[cfg(feature = "admin-mutation")]
pub use mq_admin_mutation_ext::MutationExpectedState;
#[cfg(feature = "admin-mutation")]
pub use mq_admin_mutation_ext::MutationMessageRequestMode;
#[cfg(feature = "admin-mutation")]
pub use mq_admin_mutation_ext::MutationPersistenceState;
#[cfg(feature = "admin-mutation")]
pub use mq_admin_mutation_ext::MutationSubscriptionGroupConfig;
#[cfg(feature = "admin-mutation")]
pub use mq_admin_mutation_ext::MutationSubscriptionGroupConfigState;
#[cfg(feature = "admin-mutation")]
pub use mq_admin_mutation_ext::MutationTopicConfig;
#[cfg(feature = "admin-mutation")]
pub use mq_admin_mutation_ext::MutationTopicConfigState;
#[cfg(feature = "admin-mutation")]
pub use mq_admin_mutation_ext::MutationTopicConfigVersioned;
#[cfg(feature = "admin-mutation")]
pub use mq_admin_mutation_ext::MutationTopicMessageType;
#[cfg(feature = "admin-mutation")]
pub use mq_admin_mutation_ext::SubscriptionGroupConfigPatch;
#[cfg(feature = "admin-mutation")]
pub use mq_admin_mutation_ext::SubscriptionGroupConfigPatchResult;
#[cfg(feature = "admin-mutation")]
pub use mq_admin_mutation_ext::TopicConfigPatch;
#[cfg(feature = "admin-mutation")]
pub use mq_admin_mutation_ext::TopicConfigPatchResult;
#[cfg(feature = "admin-mutation")]
pub use mq_admin_mutation_ext::TopicOffsetMutationFailureCode;
#[cfg(feature = "admin-read")]
pub use mq_admin_read_ext::BrokerConfigAllowlisted;
#[cfg(feature = "admin-read")]
pub use mq_admin_read_ext::BrokerReadFailure;
#[cfg(feature = "admin-read")]
pub use mq_admin_read_ext::ConsumeStatsReadResult;
#[cfg(feature = "admin-read")]
pub use mq_admin_read_ext::MQAdminMessageReadExt;
#[cfg(feature = "admin-read")]
pub use mq_admin_read_ext::MQAdminReadExt;
#[cfg(feature = "admin-read")]
pub use mq_admin_read_ext::MQAdminTopicInventoryReadExt;
#[cfg(feature = "admin-read")]
pub use mq_admin_read_ext::MessageMetadataRead;
#[cfg(feature = "admin-read")]
pub use mq_admin_read_ext::ReadFailureCode;
#[cfg(feature = "admin-read")]
pub use mq_admin_read_ext::SubscriptionGroupConfigVersioned;
#[cfg(feature = "admin-read")]
pub use mq_admin_read_ext::TopicConfigVersioned;
#[cfg(feature = "admin-read")]
pub use mq_admin_topic_stats_read_ext::MQAdminTopicStatsReadExt;
#[cfg(feature = "admin-read")]
pub use mq_admin_topic_subscriber_read_ext::MQAdminTopicSubscriberReadExt;

#[cfg(any(feature = "admin-full", feature = "admin-mutation"))]
mod scoped_message;
#[cfg(any(feature = "admin-full", feature = "admin-mutation"))]
pub use scoped_message::{MQAdminMessageTargetReadExt, MessageTargetLookup};
#[cfg(feature = "admin-mutation")]
pub use scoped_message::{MQAdminResolvedMessageMutationExt, ResolvedMessageConsumeRequest};
