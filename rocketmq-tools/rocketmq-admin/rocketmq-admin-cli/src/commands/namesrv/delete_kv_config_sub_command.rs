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
use crate::commands::CommonArgs;
use crate::ui::prompt::confirm_or_proceed;
use crate::ui::prompt::prompt_label;
use rocketmq_admin_core::client_adapter::services::namesrv::KvConfigDeleteRequest;
use rocketmq_admin_core::client_adapter::services::namesrv::NameServerService;

#[derive(Debug, Clone, Parser)]
pub struct DeleteKvConfigSubCommand {
    #[command(flatten)]
    common_args: CommonArgs,

    #[arg(short = 's', long = "namespace", required = true)]
    namespace: String,

    #[arg(short = 'k', long = "key", required = true)]
    key: String,
}

impl DeleteKvConfigSubCommand {
    fn request(&self) -> CanonicalResult<KvConfigDeleteRequest> {
        Ok(
            KvConfigDeleteRequest::try_new(self.namespace.clone(), self.key.clone())?
                .with_optional_namesrv_addr(self.common_args.namesrv_addr.clone()),
        )
    }
}

impl CommandExecute for DeleteKvConfigSubCommand {
    async fn execute(
        &self,
        credentials: Option<rocketmq_admin_core::core::security::AdminCredentials>,
        client_runtime: std::sync::Arc<rocketmq_admin_core::client_adapter::ClientRuntime>,
    ) -> CanonicalResult<()> {
        let request = self.request()?;
        if !confirm_or_proceed(
            &client_runtime,
            "Delete key",
            format!(
                "{} in namespace {} from the configured NameServers",
                prompt_label(request.key().as_str()),
                prompt_label(request.namespace().as_str())
            ),
            self.common_args.skip_confirm,
        )
        .await?
        {
            return Ok(());
        }
        NameServerService::delete_kv_config_by_request_with_credentials(request, credentials, client_runtime).await?;
        println!("delete kv config from namespace success.");
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn delete_kv_config_sub_command_parse() {
        let cmd = DeleteKvConfigSubCommand::try_parse_from(["deleteKvConfig", "-s", "namespace", "-k", "key"]).unwrap();

        assert_eq!(cmd.request().unwrap().namespace().as_str(), "namespace");
    }
}
