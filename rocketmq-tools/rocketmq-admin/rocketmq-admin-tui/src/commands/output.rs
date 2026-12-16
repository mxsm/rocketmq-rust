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

use rocketmq_admin_core::client_adapter::services::auth::GetAclResult;
use rocketmq_admin_core::client_adapter::services::auth::GetUserResult;
use rocketmq_admin_core::client_adapter::services::auth::ListAclResult;
use rocketmq_admin_core::client_adapter::services::auth::ListUsersResult;
use rocketmq_admin_core::client_adapter::services::broker::BrokerConfigQueryResult;
use rocketmq_admin_core::client_adapter::services::broker::BrokerConfigUpdatePlanResult;
use rocketmq_admin_core::client_adapter::services::broker::BrokerEpochQueryResult;
use rocketmq_admin_core::client_adapter::services::broker::BrokerRuntimeStatsResult;
use rocketmq_admin_core::client_adapter::services::broker::ColdDataFlowCtrInfoQueryResult;
use rocketmq_admin_core::client_adapter::services::consumer::ConsumerConfigQueryResult;
use rocketmq_admin_core::client_adapter::services::controller::ControllerConfigQueryResult;
use rocketmq_admin_core::client_adapter::services::controller::ControllerMetadataQueryResult;
use rocketmq_admin_core::client_adapter::services::ha::HaStatusQueryResult;
use rocketmq_admin_core::client_adapter::services::ha::SyncStateSetQueryResult;
use rocketmq_admin_core::client_adapter::services::lite::BrokerLiteInfoQueryResult;
use rocketmq_admin_core::client_adapter::services::lite::LiteClientInfoQueryResult;
use rocketmq_admin_core::client_adapter::services::lite::LiteGroupInfoQueryResult;
use rocketmq_admin_core::client_adapter::services::lite::LiteTopicInfoQueryResult;
use rocketmq_admin_core::client_adapter::services::lite::ParentTopicInfoQueryResult;
use rocketmq_admin_core::client_adapter::services::namesrv::NamesrvConfigQueryResult;
use rocketmq_admin_core::client_adapter::services::topic::AllocatedMqQueryResult;
use rocketmq_admin_core::client_adapter::services::topic::TopicClusterList;
use rocketmq_admin_core::client_adapter::services::topic::TopicListResult;
use rocketmq_admin_core::client_adapter::services::topic::TopicRouteData;
use rocketmq_admin_core::client_adapter::services::topic::TopicStatsTable;

use crate::view_model::CommandResultViewModel;

/// A manual command returns owned fields until the worker builds its display.
/// An output variant grants no agent permissions. The scoped executor has its own allowlist.
pub(crate) enum CommandOutput {
    /// Commands with existing dedicated views and operations outside the read migration.
    Diagnostic(Box<rocketmq_admin_core::diagnostics::Report>),
    View(CommandResultViewModel),
    TopicList(TopicListResult),
    TopicClusters(TopicClusterList),
    TopicRoute(Option<TopicRouteData>),
    TopicStatus(TopicStatsTable),
    AllocatedMq(AllocatedMqQueryResult),
    NamesrvConfig(NamesrvConfigQueryResult),
    GetUser(GetUserResult),
    ListUsers(ListUsersResult),
    GetAcl(GetAclResult),
    ListAcl(ListAclResult),
    BrokerConfig(BrokerConfigQueryResult),
    BrokerConfigPlan(BrokerConfigUpdatePlanResult),
    BrokerRuntimeStats(BrokerRuntimeStatsResult),
    BrokerEpoch(BrokerEpochQueryResult),
    ColdDataFlowCtrInfo(ColdDataFlowCtrInfoQueryResult),
    ControllerConfig(ControllerConfigQueryResult),
    ControllerMetadata(ControllerMetadataQueryResult),
    ConsumerConfig(ConsumerConfigQueryResult),
    HaStatus(HaStatusQueryResult),
    SyncStateSet(SyncStateSetQueryResult),
    BrokerLiteInfo(BrokerLiteInfoQueryResult),
    ParentTopicInfo(ParentTopicInfoQueryResult),
    LiteTopicInfo(LiteTopicInfoQueryResult),
    LiteGroupInfo(LiteGroupInfoQueryResult),
    LiteClientInfo(LiteClientInfoQueryResult),
}
