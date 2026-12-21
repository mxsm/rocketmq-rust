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

//! Deliberate stable Client entry points.

#[cfg(feature = "admin-read")]
pub use crate::admin::{AclWorkspaceDocuments, AclWorkspaceReadKind, MQAdminAclWorkspaceReadExt};
#[cfg(feature = "admin-mutation")]
pub use crate::admin::{AclWorkspaceWrite, MQAdminAclWorkspaceMutationExt};

#[cfg(feature = "admin-read")]
pub use crate::admin::AclUserRead;
#[cfg(feature = "admin-full")]
pub use crate::admin::AuthAdmin;
#[cfg(feature = "admin-full")]
pub use crate::admin::BrokerAdmin;
#[cfg(feature = "admin-read")]
pub use crate::admin::BrokerConfigAllowlisted;
#[cfg(feature = "admin-mutation")]
pub use crate::admin::BrokerConfigPatchResult;
#[cfg(feature = "admin-mutation")]
pub use crate::admin::BrokerMutationConfigState;
#[cfg(feature = "admin-read")]
pub use crate::admin::BrokerReadFailure;
#[cfg(feature = "admin-read")]
pub use crate::admin::ConsumeStatsReadResult;
#[cfg(feature = "admin-full")]
pub use crate::admin::ConsumerAdmin;
#[cfg(feature = "admin-read")]
pub use crate::admin::ConsumerConnectionRead;
#[cfg(feature = "admin-read")]
pub use crate::admin::ConsumerGroupConfigRead;
#[cfg(feature = "admin-mutation")]
pub use crate::admin::ConsumerOffsetCasResult;
#[cfg(feature = "admin-mutation")]
pub use crate::admin::ConsumerOffsetMutationReport;
#[cfg(feature = "admin-mutation")]
pub use crate::admin::ConsumerOffsetResetError;
#[cfg(feature = "admin-mutation")]
pub use crate::admin::ConsumerOffsetTargetReport;
#[cfg(feature = "admin-read")]
pub use crate::admin::ConsumerProgressRead;
pub use crate::admin::DefaultMQAdminExt;
pub use crate::admin::DefaultMQAdminExtImpl;
#[cfg(feature = "admin-read")]
pub use crate::admin::InfrastructureObservationReadError;
#[cfg(feature = "admin-read")]
pub use crate::admin::InfrastructureObservationReadErrorCode;
#[cfg(feature = "admin-read")]
pub use crate::admin::MQAdminAclReadExt;
#[cfg(feature = "admin-read")]
pub use crate::admin::MQAdminConsumerObservationReadExt;
#[cfg(feature = "admin-read")]
pub use crate::admin::MQAdminConsumerRuntimeReadExt;
#[cfg(feature = "admin-read")]
pub use crate::admin::MQAdminInfrastructureObservationReadExt;
#[cfg(feature = "admin-read")]
pub use crate::admin::MQAdminLiteReadExt;
#[cfg(feature = "admin-read")]
pub use crate::admin::MQAdminMessageIndexReadExt;
#[cfg(feature = "admin-read")]
pub use crate::admin::MQAdminMessageReadExt;
#[cfg(feature = "admin-mutation")]
pub use crate::admin::MQAdminMutationExt;
#[cfg(feature = "admin-read")]
pub use crate::admin::MQAdminReadExt;
#[cfg(feature = "admin-read")]
pub use crate::admin::MQAdminTopicInventoryReadExt;
#[cfg(feature = "admin-read")]
pub use crate::admin::MQAdminTopicStatsReadExt;
#[cfg(feature = "admin-read")]
pub use crate::admin::MQAdminTopicSubscriberReadExt;
#[cfg(feature = "admin-read")]
pub use crate::admin::MessageIndexQuery;
#[cfg(feature = "admin-read")]
pub use crate::admin::MessageMetadataRead;
#[cfg(feature = "admin-mutation")]
pub use crate::admin::MessageRequestModeCasReport;
#[cfg(feature = "admin-read")]
pub use crate::admin::MessageTailRead;
#[cfg(feature = "admin-read")]
pub use crate::admin::MessageTraceRead;
#[cfg(feature = "admin-read")]
pub use crate::admin::MessageTraceRecordsRead;
#[cfg(feature = "admin-mutation")]
pub use crate::admin::MetadataCasReport;
#[cfg(feature = "admin-mutation")]
pub use crate::admin::MutationBrokerLogFilterStatus;
#[cfg(feature = "admin-mutation")]
pub use crate::admin::MutationConsumerOffsetPreview;
#[cfg(feature = "admin-mutation")]
pub use crate::admin::MutationExpectedMessageRequestMode;
#[cfg(feature = "admin-mutation")]
pub use crate::admin::MutationExpectedState;
#[cfg(feature = "admin-mutation")]
pub use crate::admin::MutationMessageRequestMode;
#[cfg(feature = "admin-mutation")]
pub use crate::admin::MutationPersistenceState;
#[cfg(feature = "admin-mutation")]
pub use crate::admin::MutationSubscriptionGroupConfig;
#[cfg(feature = "admin-mutation")]
pub use crate::admin::MutationSubscriptionGroupConfigState;
#[cfg(feature = "admin-mutation")]
pub use crate::admin::MutationTopicConfig;
#[cfg(feature = "admin-mutation")]
pub use crate::admin::MutationTopicConfigState;
#[cfg(feature = "admin-mutation")]
pub use crate::admin::MutationTopicConfigVersioned;
#[cfg(feature = "admin-mutation")]
pub use crate::admin::MutationTopicMessageType;
#[cfg(feature = "admin-full")]
pub use crate::admin::OffsetAdmin;
#[cfg(feature = "admin-read")]
pub use crate::admin::ReadFailureCode;
#[cfg(feature = "admin-full")]
pub use crate::admin::RouteAdmin;
#[cfg(feature = "admin-mutation")]
pub use crate::admin::SubscriptionGroupConfigPatch;
#[cfg(feature = "admin-mutation")]
pub use crate::admin::SubscriptionGroupConfigPatchResult;
#[cfg(feature = "admin-read")]
pub use crate::admin::SubscriptionGroupConfigVersioned;
#[cfg(feature = "admin-full")]
pub use crate::admin::TopicAdmin;
#[cfg(feature = "admin-mutation")]
pub use crate::admin::TopicConfigPatch;
#[cfg(feature = "admin-mutation")]
pub use crate::admin::TopicConfigPatchResult;
#[cfg(feature = "admin-read")]
pub use crate::admin::TopicConfigVersioned;
#[cfg(feature = "admin-mutation")]
pub use crate::admin::TopicOffsetMutationFailureCode;
#[cfg(feature = "admin-read")]
pub use crate::admin::{
    MQAdminNameserverRouteReadExt, NameserverReadOperation, NameserverReadReply, NameserverReplyStatus,
};
pub use crate::base::client_config::ClientConfig;
pub use crate::base::client_options::ClientOptions;
pub use crate::cluster_session::{
    client_config_for_managed_domain, rpc_hook_from_outbound_signer, ClientInstanceHandle, ClientRpcHook,
};
pub use crate::consumer::AssignmentControl;
pub use crate::consumer::ConsumerLifecycle;
pub use crate::consumer::ConsumerOffsetControl;
pub use crate::consumer::DefaultLitePullConsumer;
pub use crate::consumer::DefaultMQPushConsumer;
pub use crate::consumer::MessagePoll;
pub use crate::consumer::SubscriptionControl;
pub use crate::nameserver_discovery::DnsName;
pub use crate::nameserver_discovery::NameServerAuthority;
pub use crate::nameserver_discovery::NameServerDiscoveryConfig;
pub use crate::nameserver_discovery::NameServerDiscoveryErrorCategory;
pub use crate::nameserver_discovery::NameServerDiscoveryFreshness;
pub use crate::nameserver_discovery::NameServerDiscoverySourceKind;
pub use crate::nameserver_discovery::NameServerDiscoveryStatus;
pub use crate::nameserver_discovery::NameServerSource;
pub use crate::nameserver_discovery::ResolvedNameServerEndpoint;
pub use crate::producer::DefaultMQProducer;
pub use crate::producer::MessageQuery;
pub use crate::producer::MessageRecall;
pub use crate::producer::MessageSend;
pub use crate::producer::ProducerConfig;
pub use crate::producer::ProducerTopicAdmin;
pub use crate::producer::RequestReply;
pub use crate::producer::TransactionSend;
pub use crate::session::ClientSession;
pub use crate::session::ClientSessionProvider;

#[cfg(any(feature = "admin-full", feature = "admin-mutation"))]
pub use crate::admin::{MQAdminMessageTargetReadExt, MessageTargetLookup};
#[cfg(feature = "admin-mutation")]
pub use crate::admin::{MQAdminResolvedMessageMutationExt, ResolvedMessageConsumeRequest};
