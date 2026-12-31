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

//! Pin the addresses and order-map owners before previewing a topic replacement.

use std::collections::HashSet;
use std::sync::Arc;

use cheetah_string::CheetahString;
use rocketmq_client_rust::{ClientRuntime, DefaultMQAdminExt, TopicAdmin as _};
use rocketmq_error::Result;
use rocketmq_model::common::config::TopicConfig;

use super::{TopicService, UpdateTopicRequest, UpdateTopicResult};
use crate::client_adapter::services::admin::admin_builder_with_credentials;
use crate::client_adapter::services::preview::{current_topic, read_brokers, ConfigPlanMode};
use crate::client_adapter::services::BrokerPreview;
use crate::core::security::AdminCredentials;

pub(super) struct TopicUpdateTargets {
    pub(super) addresses: Vec<CheetahString>,
    pub(super) broker_names: HashSet<String>,
    pub(super) cluster_wide: bool,
    pub(super) without_master: Vec<String>,
}

/// Read-only observations bound to the request and its resolved targets.
/// Dropping the preview cancels the update without leaving a running session.
pub struct TopicUpdatePreview {
    request: UpdateTopicRequest,
    targets: TopicUpdateTargets,
    brokers: Vec<BrokerPreview<TopicConfig>>,
}

impl TopicService {
    /// Look up the topic on each target without sending any writes. A read
    /// failure is unknown, even if other brokers report that the topic is absent.
    ///
    /// # Errors
    /// Returns client startup or target discovery errors.
    pub async fn preview_topic_update(
        request: UpdateTopicRequest,
        credentials: Option<AdminCredentials>,
        client_runtime: Arc<ClientRuntime>,
    ) -> Result<TopicUpdatePreview> {
        let mut admin = admin_builder_with_credentials(request.admin_builder(), credentials, client_runtime)
            .build_and_start()
            .await?;
        let result = preview(&admin, request).await;
        admin.shutdown().await;
        result
    }
}

async fn preview(admin: &DefaultMQAdminExt, request: UpdateTopicRequest) -> Result<TopicUpdatePreview> {
    let targets = TopicService::resolve_update_targets(
        admin,
        request.target().clone(),
        request.config().order,
        ConfigPlanMode::Preview,
    )
    .await?;
    let topic = &request.config().topic_name;
    let brokers = read_brokers(&targets.addresses, |address| async move {
        current_topic(admin.examine_topic_config(address, topic.clone()).await, topic)
    })
    .await;
    Ok(TopicUpdatePreview {
        request,
        targets,
        brokers,
    })
}

impl TopicUpdatePreview {
    pub fn brokers(&self) -> &[BrokerPreview<TopicConfig>] {
        &self.brokers
    }

    /// Brokers of the selected cluster that the update leaves unchanged,
    /// because none of their registered instances is a master.
    pub fn without_master(&self) -> &[String] {
        &self.targets.without_master
    }

    /// Replace the configuration on exactly the previewed targets, including
    /// those with failed reads. This legacy operation has no version check.
    ///
    /// # Errors
    /// Returns startup or write errors, stopping at the first failed write.
    pub async fn execute(
        self,
        credentials: Option<AdminCredentials>,
        client_runtime: Arc<ClientRuntime>,
    ) -> Result<UpdateTopicResult> {
        let mut admin = admin_builder_with_credentials(self.request.admin_builder(), credentials, client_runtime)
            .build_and_start()
            .await?;
        let config = self.request.config().clone();
        let result = TopicService::write_topic(&mut admin, config.clone(), self.targets).await;
        admin.shutdown().await;
        result.map(|()| UpdateTopicResult {
            order_conf_updated: config.order,
            config,
            target: self.request.target().clone(),
        })
    }
}
