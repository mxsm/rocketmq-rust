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
use crate::ui::prompt::broker_scope;
use crate::ui::prompt::confirm_or_proceed;
use rocketmq_admin_core::client_adapter::services::broker::BrokerBooleanOperationResult;
use rocketmq_admin_core::client_adapter::services::broker::BrokerOptionalTarget;
use rocketmq_admin_core::client_adapter::services::broker::BrokerService;

#[derive(Debug, Clone, Parser)]
#[command(group(ArgGroup::new("target")
    .required(false)
    .args(&["broker_addr", "cluster_name"]))
)]
pub struct DeleteExpiredCommitLogSubCommand {
    #[arg(short = 'b', long = "brokerAddr", required = false, help = "Broker address")]
    broker_addr: Option<String>,

    #[arg(short = 'c', long = "cluster", required = false, help = "Cluster name")]
    cluster_name: Option<String>,

    #[command(flatten)]
    confirmation: ConfirmationArgs,
}

impl DeleteExpiredCommitLogSubCommand {
    fn request(&self) -> CanonicalResult<BrokerOptionalTarget> {
        BrokerOptionalTarget::new(self.broker_addr.clone(), self.cluster_name.clone())
    }
}

impl CommandExecute for DeleteExpiredCommitLogSubCommand {
    async fn execute(
        &self,
        credentials: Option<rocketmq_admin_core::core::security::AdminCredentials>,
        client_runtime: std::sync::Arc<rocketmq_admin_core::client_adapter::ClientRuntime>,
    ) -> CanonicalResult<()> {
        let request = self.request()?;
        let scope = broker_scope(
            request.broker_addr().map(|addr| addr.as_str()),
            request.cluster_name().map(|cluster| cluster.as_str()),
        );
        if !confirm_or_proceed(
            &client_runtime,
            "Delete expired commit log files on",
            scope,
            self.confirmation.yes,
        )
        .await?
        {
            return Ok(());
        }
        let result = BrokerService::delete_expired_commit_log_by_request_with_credentials(
            request,
            credentials,
            client_runtime.clone(),
        )
        .await?;
        print_result(&result);
        Ok(())
    }
}

fn print_result(result: &BrokerBooleanOperationResult) {
    if result.success {
        println!("success");
    } else {
        println!("false");
    }
}

#[cfg(test)]
mod tests {
    use clap::Parser;

    use super::*;

    #[test]
    fn parses_delete_expired_commit_log_optional_target() {
        let cmd =
            DeleteExpiredCommitLogSubCommand::try_parse_from(["deleteExpiredCommitLog", "-b", " 127.0.0.1:10911 "])
                .unwrap();
        let request = cmd.request().unwrap();

        assert_eq!(request.broker_addr().unwrap().as_str(), "127.0.0.1:10911");
        assert!(request.cluster_name().is_none());
    }
}
