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

use clap::ArgGroup;
use clap::Parser;
use rocketmq_error::Result as CanonicalResult;

use crate::commands::CommandExecute;
use crate::ui::prompt::ConfirmationArgs;
use crate::ui::prompt::confirm_or_proceed;
use crate::ui::prompt::prompt_label;
use rocketmq_admin_core::client_adapter::services::broker::BrokerOperationResult;
use rocketmq_admin_core::client_adapter::services::broker::BrokerService;
use rocketmq_admin_core::client_adapter::services::broker::BrokerTarget;
use rocketmq_admin_core::client_adapter::services::broker::ColdDataFlowCtrGroupConfigRemoveRequest;

#[derive(Debug, Clone, Parser)]
#[command(group(ArgGroup::new("target")
    .required(true)
    .args(&["broker_addr", "cluster_name"]))
)]
pub struct RemoveColdDataFlowCtrGroupConfigSubCommand {
    #[arg(short = 'b', long = "brokerAddr", required = false, help = "update which broker")]
    broker_addr: Option<String>,

    #[arg(short = 'c', long = "clusterName", required = false, help = "update which cluster")]
    cluster_name: Option<String>,

    #[arg(
        short = 'g',
        long = "consumerGroup",
        required = true,
        help = "the consumer group will remove from the config"
    )]
    consumer_group: String,

    #[command(flatten)]
    confirmation: ConfirmationArgs,
}

impl RemoveColdDataFlowCtrGroupConfigSubCommand {
    fn request(&self) -> CanonicalResult<ColdDataFlowCtrGroupConfigRemoveRequest> {
        ColdDataFlowCtrGroupConfigRemoveRequest::try_new(
            self.broker_addr.clone(),
            self.cluster_name.clone(),
            self.consumer_group.clone(),
        )
    }

    fn print_result(result: &BrokerOperationResult) -> CanonicalResult<()> {
        for broker_addr in &result.broker_addrs {
            println!("remove broker cold read threshold success, {}", broker_addr);
        }

        if result.failures.is_empty() {
            Ok(())
        } else {
            Err(crate::errors::broker_response_failed(
                "REMOVE_COLD_DATA_FLOW_CONTROL_GROUP_CONFIG",
                -1,
            ))
        }
    }
}

impl CommandExecute for RemoveColdDataFlowCtrGroupConfigSubCommand {
    async fn execute(
        &self,
        credentials: Option<rocketmq_admin_core::core::security::AdminCredentials>,
        client_runtime: std::sync::Arc<rocketmq_admin_core::client_adapter::ClientRuntime>,
    ) -> CanonicalResult<()> {
        let request = self.request()?;
        let scope = match request.target() {
            BrokerTarget::BrokerAddr(addr) => format!("Broker {}", prompt_label(addr.as_str())),
            BrokerTarget::ClusterName(cluster) => format!("every master Broker of {}", prompt_label(cluster.as_str())),
        };
        if !confirm_or_proceed(
            &client_runtime,
            "Remove the cold data flow limit for consumer group",
            format!("{} on {scope}", prompt_label(request.consumer_group().as_str())),
            self.confirmation.yes,
        )
        .await?
        {
            return Ok(());
        }
        let result = BrokerService::remove_cold_data_flow_ctr_group_config_by_request_with_credentials(
            request,
            credentials,
            client_runtime,
        )
        .await?;
        Self::print_result(&result)
    }
}

#[cfg(test)]
mod tests {
    use clap::Parser;

    use super::*;

    #[test]
    fn parses_remove_cold_data_flow_ctr_group_config_request() {
        let command = RemoveColdDataFlowCtrGroupConfigSubCommand::try_parse_from([
            "removeColdDataFlowCtrGroupConfig",
            "-c",
            " DefaultCluster ",
            "-g",
            " GroupA ",
        ])
        .unwrap();
        let request = command.request().unwrap();

        assert_eq!(request.consumer_group().as_str(), "GroupA");
    }
}
