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
use rocketmq_error::Result as CanonicalResult;

use crate::commands::CommandExecute;
use crate::ui::prompt::ConfirmationArgs;
use crate::ui::prompt::confirm_or_proceed;
use crate::ui::prompt::prompt_label;
use rocketmq_admin_core::client_adapter::services::broker::BrokerService;
use rocketmq_admin_core::client_adapter::services::broker::ResetMasterFlushOffsetRequest;

#[derive(Debug, Clone, Parser)]
pub struct ResetMasterFlushOffsetSubCommand {
    #[arg(short = 'b', long = "brokerAddr", required = false, help = "which broker to reset")]
    broker_addr: Option<String>,

    #[arg(short = 'o', long = "offset", required = false, help = "the offset to reset at")]
    offset: Option<i64>,

    #[command(flatten)]
    confirmation: ConfirmationArgs,
}

impl ResetMasterFlushOffsetSubCommand {
    fn request(&self) -> CanonicalResult<ResetMasterFlushOffsetRequest> {
        ResetMasterFlushOffsetRequest::try_new(self.broker_addr.clone(), self.offset)
    }
}

impl CommandExecute for ResetMasterFlushOffsetSubCommand {
    async fn execute(
        &self,
        credentials: Option<rocketmq_admin_core::core::security::AdminCredentials>,
        client_runtime: std::sync::Arc<rocketmq_admin_core::client_adapter::ClientRuntime>,
    ) -> CanonicalResult<()> {
        let request = self.request()?;
        if !confirm_or_proceed(
            &client_runtime,
            "Reset the master flush offset to",
            format!(
                "{} on Broker {}",
                request.master_flush_offset(),
                prompt_label(request.broker_addr().as_str())
            ),
            self.confirmation.yes,
        )
        .await?
        {
            return Ok(());
        }
        BrokerService::reset_master_flush_offset_by_request_with_credentials(
            request.clone(),
            credentials,
            client_runtime.clone(),
        )
        .await?;
        println!("reset master flush offset to {} success", request.master_flush_offset());
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use clap::Parser;

    use super::*;

    #[test]
    fn parses_reset_master_flush_offset_request() {
        let cmd = ResetMasterFlushOffsetSubCommand::try_parse_from([
            "resetMasterFlushOffset",
            "-b",
            " 127.0.0.1:10911 ",
            "-o",
            "1024",
        ])
        .unwrap();
        let request = cmd.request().unwrap();

        assert_eq!(request.broker_addr().as_str(), "127.0.0.1:10911");
        assert_eq!(request.master_flush_offset(), 1024);
    }
}
