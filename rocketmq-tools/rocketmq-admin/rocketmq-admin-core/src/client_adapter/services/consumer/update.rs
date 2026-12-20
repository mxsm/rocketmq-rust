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

//! Preview full group replacements without invoking a lookup that can create a group.

use std::sync::Arc;

use rocketmq_client_rust::{ClientRuntime, DefaultMQAdminExt, RouteAdmin as _};
use rocketmq_error::Result;
use rocketmq_protocol::protocol::subscription::subscription_group_config::SubscriptionGroupConfig;

use super::{admin_builder_with_credentials, ConsumerOperationResult, ConsumerService, UpdateSubscriptionGroupRequest};
use crate::client_adapter::services::broker::BrokerTarget;
use crate::client_adapter::services::preview::{
    lookup_subscription_group, read_brokers, registered_cluster_masters, ClusterMasters,
};
use crate::client_adapter::services::BrokerPreview;
use crate::core::security::AdminCredentials;
use crate::IntoCanonicalError;

/// Read-only observations bound to the exact request and masters that will be written.
/// Dropping the preview cancels the update without leaving a running session.
pub struct SubscriptionGroupUpdatePreview {
    request: UpdateSubscriptionGroupRequest,
    brokers: Vec<BrokerPreview<SubscriptionGroupConfig>>,
    without_master: Vec<String>,
}

impl ConsumerService {
    /// Look up the group on every target. An unreachable broker has an unknown
    /// configuration and stays in the preview.
    ///
    /// # Errors
    /// Returns validation, client startup or target discovery errors.
    pub async fn preview_subscription_group_update(
        request: UpdateSubscriptionGroupRequest,
        credentials: Option<AdminCredentials>,
        client_runtime: Arc<ClientRuntime>,
    ) -> Result<SubscriptionGroupUpdatePreview> {
        request.validate()?;
        let mut admin = admin_builder_with_credentials(request.admin_builder(), credentials, client_runtime)
            .build_and_start()
            .await?;
        let result = preview(&admin, request).await;
        admin.shutdown().await;
        result
    }
}

async fn preview(
    admin: &DefaultMQAdminExt,
    request: UpdateSubscriptionGroupRequest,
) -> Result<SubscriptionGroupUpdatePreview> {
    let targets = match request.target() {
        BrokerTarget::BrokerAddr(addr) => ClusterMasters {
            addresses: vec![addr.clone()],
            without_master: Vec::new(),
        },
        BrokerTarget::ClusterName(cluster) => {
            let info = admin
                .examine_broker_cluster_info()
                .await
                .map_err(IntoCanonicalError::into_canonical_error)?;
            registered_cluster_masters(&info, cluster)?
        }
    };
    let group = request.config().group_name();
    let brokers = read_brokers(&targets.addresses, |addr| lookup_subscription_group(admin, addr, group)).await;
    Ok(SubscriptionGroupUpdatePreview {
        request,
        brokers,
        without_master: targets.without_master,
    })
}

impl SubscriptionGroupUpdatePreview {
    pub fn brokers(&self) -> &[BrokerPreview<SubscriptionGroupConfig>] {
        &self.brokers
    }

    /// Brokers of the selected cluster that the update leaves unchanged,
    /// because none of their registered instances is a master.
    pub fn without_master(&self) -> &[String] {
        &self.without_master
    }

    /// Replace the configuration on exactly the previewed targets, including
    /// those with failed reads. This legacy operation has no version check.
    ///
    /// # Errors
    /// Returns client startup errors. Individual write failures are in the result.
    pub async fn execute(
        self,
        credentials: Option<AdminCredentials>,
        client_runtime: Arc<ClientRuntime>,
    ) -> Result<ConsumerOperationResult> {
        let mut admin = admin_builder_with_credentials(self.request.admin_builder(), credentials, client_runtime)
            .build_and_start()
            .await?;
        let addresses = self.brokers.into_iter().map(|broker| broker.broker_addr).collect();
        let result = ConsumerService::write_subscription_group(&admin, &self.request, addresses).await;
        admin.shutdown().await;
        Ok(result)
    }
}
