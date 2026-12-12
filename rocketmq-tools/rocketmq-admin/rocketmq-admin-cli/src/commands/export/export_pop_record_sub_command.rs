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
use rocketmq_admin_core::client_adapter::services::export_data::ExportPopRecordRequest;
use rocketmq_admin_core::client_adapter::services::export_data::ExportPopRecordResult;
use rocketmq_admin_core::client_adapter::services::export_data::ExportService;
use rocketmq_error::Result as CanonicalResult;

use crate::commands::CommandExecute;
use crate::commands::CommonArgs;

#[derive(Debug, Clone, Parser)]
pub struct ExportPopRecordSubCommand {
    #[command(flatten)]
    common_args: CommonArgs,

    #[arg(
        short = 'c',
        long = "clusterName",
        required = false,
        conflicts_with = "broker_addr",
        help = "choose one cluster to export"
    )]
    cluster_name: Option<String>,

    #[arg(
        short = 'b',
        long = "brokerAddr",
        required = false,
        conflicts_with = "cluster_name",
        help = "choose one broker to export"
    )]
    broker_addr: Option<String>,

    #[arg(
        short = 'd',
        long = "dryRun",
        required = false,
        default_value = "false",
        help = "Read cluster membership or a single broker's name from its config. No POP records are exported"
    )]
    dry_run: bool,
}

impl ExportPopRecordSubCommand {
    fn request(&self) -> CanonicalResult<ExportPopRecordRequest> {
        ExportPopRecordRequest::try_new(self.cluster_name.clone(), self.broker_addr.clone(), self.dry_run)
            .map(|request| request.with_optional_namesrv_addr(self.common_args.namesrv_addr.clone()))
    }

    fn print_result(&self, result: &ExportPopRecordResult) -> CanonicalResult<()> {
        if self.dry_run
            && (result.targets.is_empty()
                || result.targets.iter().any(|target| {
                    !target.dry_run
                        || target.exported
                        || target.error.is_some()
                        || target.broker_addr.trim().is_empty()
                        || target.broker_name.trim().is_empty()
                }))
        {
            return Err(crate::errors::broker_response_failed("EXPORT_POP_RECORDS", -1));
        }
        for target in &result.targets {
            if target.dry_run {
                println!(
                    "Preview only. POP export target {} at {}",
                    target.broker_name, target.broker_addr
                );
            } else if let Some(error) = &target.error {
                eprintln!(
                    "Export broker records error, brokerName={}, brokerAddr={}, dryRun={}\n{}",
                    target.broker_name, target.broker_addr, target.dry_run, error
                );
            } else {
                println!(
                    "Export broker records, brokerName={}, brokerAddr={}, dryRun={}",
                    target.broker_name, target.broker_addr, target.dry_run
                );
            }
        }
        Ok(())
    }
}

impl CommandExecute for ExportPopRecordSubCommand {
    async fn execute(
        &self,
        credentials: Option<rocketmq_admin_core::core::security::AdminCredentials>,
        client_runtime: std::sync::Arc<rocketmq_admin_core::client_adapter::ClientRuntime>,
    ) -> CanonicalResult<()> {
        let result =
            ExportService::export_pop_records_by_request_with_credentials(self.request()?, credentials, client_runtime)
                .await?;
        self.print_result(&result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rocketmq_admin_core::client_adapter::services::export_data::ExportPopRecordTarget;
    use rocketmq_admin_core::client_adapter::services::export_data::ExportPopRecordTargetResult;

    #[test]
    fn export_pop_record_sub_command_builds_broker_request() {
        let cmd = ExportPopRecordSubCommand::try_parse_from([
            "exportPopRecord",
            "-b",
            " 127.0.0.1:10911 ",
            "-n",
            " 127.0.0.1:9876 ",
            "-d",
        ])
        .unwrap();

        let request = cmd.request().unwrap();

        assert_eq!(
            request.target(),
            &ExportPopRecordTarget::Broker("127.0.0.1:10911".into())
        );
        assert!(request.dry_run());
        assert_eq!(request.namesrv_addr(), Some("127.0.0.1:9876"));
    }

    #[test]
    fn export_pop_record_sub_command_builds_cluster_request() {
        let cmd = ExportPopRecordSubCommand::try_parse_from(["exportPopRecord", "-c", " DefaultCluster "]).unwrap();

        let request = cmd.request().unwrap();

        assert_eq!(
            request.target(),
            &ExportPopRecordTarget::Cluster("DefaultCluster".into())
        );
        assert!(!request.dry_run());
    }

    #[test]
    fn preview_flags_reach_the_pop_export_request_for_both_targets() {
        for flag in ["-d", "--dryRun"] {
            for target in [["-c", "East"], ["-b", "broker-a:10911"]] {
                let cmd =
                    ExportPopRecordSubCommand::try_parse_from(["exportPopRecord", target[0], target[1], flag]).unwrap();
                assert!(cmd.request().unwrap().dry_run());
            }
        }
    }

    #[test]
    fn preview_refuses_empty_or_partial_pop_results_before_rendering() {
        let command = ExportPopRecordSubCommand::try_parse_from(["exportPopRecord", "-c", "East", "-d"]).unwrap();
        let mut result = ExportPopRecordResult { targets: Vec::new() };
        assert!(command.print_result(&result).is_err());
        let first = ExportPopRecordTargetResult {
            broker_name: "broker-a".into(),
            broker_addr: "a:10911".into(),
            dry_run: true,
            exported: false,
            error: None,
        };
        result.targets.push(first.clone());
        result.targets.push(ExportPopRecordTargetResult {
            broker_name: "broker-b".into(),
            broker_addr: "b:10911".into(),
            error: Some("error-marker".into()),
            ..first
        });
        assert!(command.print_result(&result).is_err());
    }
}
