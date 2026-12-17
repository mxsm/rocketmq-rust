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

use clap::Parser;
use rocketmq_admin_core::client_adapter::services::controller::ControllerMetadataCleanRequest;
use rocketmq_admin_core::client_adapter::services::controller::ControllerService;
use rocketmq_error::Result as CanonicalResult;

use crate::commands::CommandExecute;
use crate::ui::prompt::ConfirmationArgs;
use crate::ui::prompt::confirm_or_proceed;
use crate::ui::prompt::prompt_label;

#[derive(Debug, Clone, Parser)]
pub struct CleanBrokerMetadataSubCommand {
    #[arg(
        short = 'a',
        long = "controllerAddress",
        required = true,
        help = "The address of controller"
    )]
    controller_address: String,

    #[arg(
        short = 'b',
        long = "brokerControllerIdsToClean",
        required = false,
        help = "The brokerController id list which requires to clean metadata. eg: 1;2;3, means that clean broker-1, \
                broker-2 and broker-3"
    )]
    broker_controller_ids_to_clean: Option<String>,

    #[arg(
        long = "brokerName",
        visible_alias = "bn",
        required = true,
        help = "The broker name of the replicas that require to be manipulated"
    )]
    broker_name: String,

    #[arg(
        short = 'c',
        long = "clusterName",
        required = false,
        help = "The clusterName of broker"
    )]
    cluster_name: Option<String>,

    #[arg(
        short = 'l',
        long = "cleanLivingBroker",
        required = false,
        help = "Whether clean up living brokers, default value is false"
    )]
    clean_living_broker: bool,

    #[command(flatten)]
    confirmation: ConfirmationArgs,
}

impl CommandExecute for CleanBrokerMetadataSubCommand {
    async fn execute(
        &self,
        credentials: Option<rocketmq_admin_core::core::security::AdminCredentials>,
        client_runtime: std::sync::Arc<rocketmq_admin_core::client_adapter::ClientRuntime>,
    ) -> CanonicalResult<()> {
        let request = self.request()?;
        let mut target = prompt_label(request.broker_name().as_str());
        target.push_str(&format!(
            " on Controller {}",
            prompt_label(request.controller_addr().as_str())
        ));
        // The Controller keys cleanup by Broker name. Cluster is an input to
        // liveness checks, which --cleanLivingBroker bypasses together with IDs.
        if let Some(cluster) = request.cluster_name() {
            let cluster = prompt_label(cluster.as_str());
            if request.clean_living_broker() {
                target.push_str(&format!(" (cluster argument {cluster} does not limit cleanup)"));
            } else {
                target.push_str(&format!(" with cluster argument {cluster}"));
            }
        }
        if request.clean_living_broker() {
            target.push_str(" for all replicas, including live replicas");
            if request.broker_controller_ids_to_clean().is_some() {
                target.push_str(" (replica ID filter ignored)");
            }
        } else if let Some(ids) = request.broker_controller_ids_to_clean() {
            target.push_str(&format!(
                " for replica IDs {} if all are offline",
                prompt_label(ids.as_str())
            ));
        } else {
            target.push_str(" for all replicas if the set has no master");
        }
        if !confirm_or_proceed(
            &client_runtime,
            "Clean metadata for Broker",
            target,
            self.confirmation.yes,
        )
        .await?
        {
            return Ok(());
        }
        let broker_name = request.broker_name().to_string();
        ControllerService::clean_controller_metadata_by_request_with_credentials(
            request,
            credentials,
            client_runtime.clone(),
        )
        .await?;
        println!("clear broker {} metadata from controller success!", broker_name);
        Ok(())
    }
}

impl CleanBrokerMetadataSubCommand {
    fn request(&self) -> CanonicalResult<ControllerMetadataCleanRequest> {
        ControllerMetadataCleanRequest::try_new(
            self.controller_address.clone(),
            self.broker_name.clone(),
            self.broker_controller_ids_to_clean.clone(),
            self.cluster_name.clone(),
            self.clean_living_broker,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn clean_broker_metadata_sub_command_builds_core_request() {
        let cmd = CleanBrokerMetadataSubCommand::try_parse_from([
            "cleanBrokerMetadata",
            "-a",
            " 127.0.0.1:9878 ",
            "--brokerName",
            " broker-a ",
            "-c",
            " cluster-a ",
            "-b",
            " 1 ; ; 2 ",
        ])
        .unwrap();

        let request = cmd.request().unwrap();
        assert_eq!(request.controller_addr().as_str(), "127.0.0.1:9878");
        assert_eq!(request.broker_name().as_str(), "broker-a");
        assert_eq!(
            request.cluster_name().map(|cluster| cluster.as_str()),
            Some("cluster-a")
        );
        assert_eq!(
            request.broker_controller_ids_to_clean().map(|ids| ids.as_str()),
            Some("1;2")
        );
        assert!(!request.clean_living_broker());
    }
}
