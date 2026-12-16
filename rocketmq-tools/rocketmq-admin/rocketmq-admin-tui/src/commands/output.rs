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
    View(CommandResultViewModel),
    TopicList(TopicListResult),
    TopicClusters(TopicClusterList),
    TopicRoute(Option<TopicRouteData>),
    TopicStatus(TopicStatsTable),
    AllocatedMq(AllocatedMqQueryResult),
}
