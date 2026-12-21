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

use std::collections::BTreeMap;

use clap::ArgAction;
use clap::ArgGroup;
use clap::Parser;
use rocketmq_error::Result as CanonicalResult;

use crate::commands::CommandExecute;
use rocketmq_admin_core::client_adapter::services::broker::BrokerConfigUpdateApplyResult;
use rocketmq_admin_core::client_adapter::services::broker::BrokerConfigUpdatePlanResult;
use rocketmq_admin_core::client_adapter::services::broker::BrokerConfigUpdateRequest;
use rocketmq_admin_core::client_adapter::services::broker::BrokerService;

#[derive(Debug, Clone, Parser)]
#[command(group(
    ArgGroup::new("target")
        .required(true)
        .args(&["broker_addr", "cluster_name"])
))]
#[command(group(
    ArgGroup::new("config")
        .required(true)
        .args(&["key", "properties"])
))]
pub struct UpdateBrokerConfigSubCommand {
    #[arg(short = 'b', long = "brokerAddr", help = "Update which broker")]
    broker_addr: Option<String>,

    #[arg(
        short = 'c',
        long = "clusterName",
        help = "Update the master of each broker group in the cluster"
    )]
    cluster_name: Option<String>,

    #[arg(
        short = 'a',
        long = "updateAllBroker",
        action = ArgAction::Set,
        num_args = 0..=1,
        default_missing_value = "true",
        default_value_t = false,
        help = "Include replicas with -c. With -b, update only the specified broker"
    )]
    update_all_brokers: bool,

    #[arg(
        short = 'k',
        long = "key",
        requires = "value",
        conflicts_with = "properties",
        help = "Single config key to update"
    )]
    key: Option<String>,

    #[arg(
        short = 'v',
        long = "value",
        requires = "key",
        conflicts_with = "properties",
        help = "Single config value to update"
    )]
    value: Option<String>,

    #[arg(
        short = 'p',
        long = "property",
        value_name = "KEY=VALUE",
        action = ArgAction::Append,
        help = "Config entry to update; repeat for multiple entries"
    )]
    properties: Vec<String>,

    #[arg(
        long = "dryRun",
        visible_alias = "dry-run",
        action = ArgAction::SetTrue,
        help = "Read broker configurations and show changed keys with values redacted. Never apply updates"
    )]
    dry_run: bool,

    #[arg(
        long = "noRollback",
        visible_alias = "no-rollback",
        help = "Disable automatic rollback when cluster update partially fails"
    )]
    no_rollback: bool,

    #[arg(
        short = 'y',
        long = "yes",
        action = ArgAction::SetTrue,
        help = "Skip confirmation for live updates only. Dry runs never write"
    )]
    yes: bool,
}

impl UpdateBrokerConfigSubCommand {
    fn request(&self) -> CanonicalResult<BrokerConfigUpdateRequest> {
        Ok(BrokerConfigUpdateRequest::try_new(
            self.broker_addr.clone(),
            self.cluster_name.clone(),
            self.parse_update_entries()?,
        )?
        .with_rollback_enabled(!self.no_rollback))
    }

    fn parse_update_entries(&self) -> CanonicalResult<BTreeMap<String, String>> {
        let mut entries = BTreeMap::new();

        if let (Some(key), Some(value)) = (self.key.as_deref(), self.value.as_deref()) {
            insert_update_entry(&mut entries, key, value, "--key/--value")?;
        }

        for property in &self.properties {
            let (key, value) = parse_property_entry(property)?;
            insert_update_entry(&mut entries, key.as_str(), value.as_str(), "--property")?;
        }

        if entries.is_empty() {
            return Err(crate::errors::argument_invalid(
                "UpdateBrokerConfigSubCommand: No config entries provided".to_string(),
            ));
        }

        Ok(entries)
    }

    async fn execute_with<P, A>(
        &self,
        read_plan: impl FnOnce(BrokerConfigUpdateRequest) -> P,
        apply: impl FnOnce(BrokerConfigUpdateRequest, BrokerConfigUpdatePlanResult) -> A,
    ) -> CanonicalResult<()>
    where
        P: Future<Output = CanonicalResult<BrokerConfigUpdatePlanResult>>,
        A: Future<Output = CanonicalResult<BrokerConfigUpdateApplyResult>>,
    {
        let request = self.request()?;
        let plan = read_plan(request.clone()).await?;
        if self.dry_run && plan.plans.is_empty() {
            return Err(crate::errors::broker_response_failed("GET_BROKER_CONFIG", -1));
        }

        print!("{}", format_update_plan(&plan));
        if self.dry_run {
            println!("Dry-run mode enabled, no broker config has been changed.");
            return Ok(());
        }

        if !self.yes && !prompt_confirmation() {
            println!("Aborted by user, no broker config has been changed.");
            return Ok(());
        }

        let changed = plan.changed_broker_count();
        let apply_result = apply(request, plan).await?;
        print_apply_result(&apply_result, changed);
        Ok(())
    }
}

impl CommandExecute for UpdateBrokerConfigSubCommand {
    async fn execute(
        &self,
        credentials: Option<rocketmq_admin_core::core::security::AdminCredentials>,
        client_runtime: std::sync::Arc<rocketmq_admin_core::client_adapter::ClientRuntime>,
    ) -> CanonicalResult<()> {
        let read_credentials = credentials.clone();
        let read_runtime = client_runtime.clone();
        self.execute_with(
            |request| async move {
                // Validate every selected node, including the live plan shown before confirmation.
                if self.cluster_name.is_some() && !self.update_all_brokers {
                    BrokerService::preview_broker_config_update_on_masters_with_credentials(
                        request,
                        read_credentials,
                        read_runtime,
                    )
                    .await
                } else if self.dry_run || self.cluster_name.is_some() {
                    BrokerService::preview_broker_config_update_by_request_with_credentials(
                        request,
                        read_credentials,
                        read_runtime,
                    )
                    .await
                } else {
                    BrokerService::build_broker_config_update_plan_by_request_with_credentials(
                        request,
                        read_credentials,
                        read_runtime,
                    )
                    .await
                }
            },
            |request, plan| async move {
                BrokerService::apply_broker_config_update_plan_by_request_with_credentials(
                    &request,
                    &plan,
                    credentials,
                    client_runtime,
                )
                .await
            },
        )
        .await
    }
}

fn insert_update_entry(
    entries: &mut BTreeMap<String, String>,
    key: &str,
    value: &str,
    source: &str,
) -> CanonicalResult<()> {
    let key = key.trim();
    let value = value.trim();

    match entries.get(key) {
        Some(existing) if existing != value => Err(crate::errors::argument_invalid(format!(
            "UpdateBrokerConfigSubCommand: Conflicting values for key '{}' from {}",
            key, source
        ))),
        Some(_) => Ok(()),
        None => {
            entries.insert(key.to_string(), value.to_string());
            Ok(())
        }
    }
}

fn parse_property_entry(property: &str) -> CanonicalResult<(String, String)> {
    let (key, value) = property.split_once('=').ok_or_else(|| {
        crate::errors::argument_invalid(format!(
            "UpdateBrokerConfigSubCommand: Invalid property '{}', expected KEY=VALUE",
            property
        ))
    })?;
    Ok((key.trim().to_string(), value.trim().to_string()))
}

fn format_update_plan(result: &BrokerConfigUpdatePlanResult) -> String {
    let mut output = String::from("Planned broker configuration changes:\n");
    for plan in &result.plans {
        output.push_str(&format!("============{}============\n", plan.broker_addr));
        if plan.changes.is_empty() {
            output.push_str("(no effective changes)\n\n");
            continue;
        }

        for change in &plan.changes {
            let previous = if change.old_value.is_some() {
                "<redacted>"
            } else {
                "<missing>"
            };
            output.push_str(&format!("{:<50} {} -> <redacted>\n", change.key, previous));
        }
        output.push('\n');
    }
    output
}

fn print_apply_result(result: &BrokerConfigUpdateApplyResult, updated_broker_count: usize) {
    for broker_addr in &result.skipped_brokers {
        println!("Broker {} has no effective config changes, skipped.", broker_addr);
    }

    for applied in &result.applied_updates {
        println!("Updated broker {} successfully.", applied.broker_addr);
        if !applied.non_rollbackable_keys.is_empty() {
            let keys = applied
                .non_rollbackable_keys
                .iter()
                .map(|key| key.as_str())
                .collect::<Vec<_>>()
                .join(", ");
            println!(
                "Warning: broker {} has newly added keys [{}]; rollback can only restore existing keys.",
                applied.broker_addr, keys
            );
        }
    }

    println!(
        "UpdateBrokerConfigSubCommand: Updated broker config on {} broker(s).",
        updated_broker_count
    );
}

fn prompt_confirmation() -> bool {
    use std::io::BufRead;
    use std::io::Write;
    use std::io::{self};

    print!("Apply these changes? [y/N] ");
    io::stdout().flush().unwrap_or(());

    let stdin = io::stdin();
    let mut line = String::new();
    if stdin.lock().read_line(&mut line).is_err() {
        return false;
    }

    matches!(line.trim().to_ascii_lowercase().as_str(), "y" | "yes")
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::future::ready;

    fn marked_plan() -> BrokerConfigUpdatePlanResult {
        serde_json::from_value(serde_json::json!({
            "plans": [{
                "broker_addr": "broker-a:10911",
                "changes": [
                    {"key":"testKey","old_value":"old-marker","new_value":"new-marker"},
                    {"key":"addedKey","old_value":null,"new_value":"added-marker"}
                ]
            }]
        }))
        .unwrap()
    }

    #[test]
    fn preview_hides_old_and_new_config_values_without_modifying_the_plan() {
        let plan = marked_plan();
        let text = format_update_plan(&plan);
        assert!(text.contains("testKey") && text.contains("addedKey"));
        assert!(text.contains("<redacted> -> <redacted>"));
        assert!(text.contains("<missing> -> <redacted>"));
        assert!(!text.contains("marker"));
        assert_eq!(plan.plans[0].update_properties()["testKey"].as_str(), "new-marker");
        assert_eq!(plan.plans[0].rollback_properties()["testKey"].as_str(), "old-marker");
    }

    async fn run_update(
        flags: &[&str],
        plan: CanonicalResult<BrokerConfigUpdatePlanResult>,
    ) -> (CanonicalResult<()>, usize) {
        let command = UpdateBrokerConfigSubCommand::try_parse_from(
            [
                "updateBrokerConfig",
                "-b",
                "broker-a:10911",
                "-p",
                "testKey=new-marker",
                "-p",
                "addedKey=added-marker",
            ]
            .into_iter()
            .chain(flags.iter().copied()),
        )
        .unwrap();
        let mut reads = 0;
        let mut writes = 0;
        let result = command
            .execute_with(
                |request| {
                    reads += 1;
                    assert_eq!(request.update_entries()["testKey"].as_str(), "new-marker");
                    ready(plan)
                },
                |_, plan| {
                    writes += 1;
                    assert_eq!(plan, marked_plan());
                    ready(Ok(BrokerConfigUpdateApplyResult {
                        applied_updates: Vec::new(),
                        skipped_brokers: Vec::new(),
                    }))
                },
            )
            .await;
        assert_eq!(reads, 1);
        (result, writes)
    }

    #[tokio::test]
    async fn preview_never_applies_config_even_with_yes_or_failed_reads() {
        for flag in ["--dryRun", "--dry-run"] {
            let flags = [flag, "--yes"];
            let (result, writes) = run_update(&flags, Ok(marked_plan())).await;
            result.unwrap();
            assert_eq!(writes, 0);
            for failed in [
                Ok(BrokerConfigUpdatePlanResult { plans: Vec::new() }),
                Err(crate::errors::broker_response_failed("GET_BROKER_CONFIG", -1)),
            ] {
                let (result, writes) = run_update(&flags, failed).await;
                assert!(result.is_err());
                assert_eq!(writes, 0);
            }
        }
        let (result, writes) = run_update(&["--yes"], Ok(marked_plan())).await;
        result.unwrap();
        assert_eq!(writes, 1);
    }

    #[test]
    fn test_parse_single_key_value() {
        let args = [
            "updateBrokerConfig",
            "-b",
            "127.0.0.1:10911",
            "-k",
            "flushDiskType",
            "-v",
            "ASYNC_FLUSH",
        ];
        let cmd = UpdateBrokerConfigSubCommand::try_parse_from(args).unwrap();

        assert_eq!(cmd.broker_addr.as_deref(), Some("127.0.0.1:10911"));
        assert!(cmd.cluster_name.is_none());
        assert!(!cmd.yes);

        let entries = cmd.parse_update_entries().unwrap();
        assert_eq!(entries.get("flushDiskType"), Some(&"ASYNC_FLUSH".to_string()));
    }

    #[test]
    fn test_parse_multiple_properties() {
        let args = [
            "updateBrokerConfig",
            "--clusterName",
            "DefaultCluster",
            "--property",
            "maxTransferCountOnMessageInMemory=256",
            "--property",
            "enableControllerMode=true",
            "--dryRun",
        ];
        let cmd = UpdateBrokerConfigSubCommand::try_parse_from(args).unwrap();

        assert!(cmd.broker_addr.is_none());
        assert_eq!(cmd.cluster_name.as_deref(), Some("DefaultCluster"));
        assert!(cmd.dry_run);
        assert!(!cmd.yes);

        let entries = cmd.parse_update_entries().unwrap();
        assert_eq!(
            entries.get("maxTransferCountOnMessageInMemory"),
            Some(&"256".to_string())
        );
        assert_eq!(entries.get("enableControllerMode"), Some(&"true".to_string()));
    }

    #[test]
    fn test_parse_yes_confirmation_flag() {
        let args = [
            "updateBrokerConfig",
            "-b",
            "127.0.0.1:10911",
            "-k",
            "flushDiskType",
            "-v",
            "ASYNC_FLUSH",
            "--yes",
        ];
        let cmd = UpdateBrokerConfigSubCommand::try_parse_from(args).unwrap();
        assert!(cmd.yes);
    }

    #[test]
    fn test_parse_requires_target() {
        let args = ["updateBrokerConfig", "-k", "flushDiskType", "-v", "ASYNC_FLUSH"];
        let result = UpdateBrokerConfigSubCommand::try_parse_from(args);
        assert!(result.is_err());
    }

    #[test]
    fn test_parse_update_entries_reject_invalid_property() {
        let cmd = UpdateBrokerConfigSubCommand {
            broker_addr: Some("127.0.0.1:10911".to_string()),
            cluster_name: None,
            update_all_brokers: false,
            key: None,
            value: None,
            properties: vec!["invalid_property".to_string()],
            dry_run: false,
            no_rollback: false,
            yes: false,
        };

        let result = cmd.parse_update_entries();
        assert!(result.is_err());
    }

    #[test]
    fn test_parse_update_entries_reject_conflicting_values() {
        let cmd = UpdateBrokerConfigSubCommand {
            broker_addr: Some("127.0.0.1:10911".to_string()),
            cluster_name: None,
            update_all_brokers: false,
            key: None,
            value: None,
            properties: vec![
                "flushDiskType=ASYNC_FLUSH".to_string(),
                "flushDiskType=SYNC_FLUSH".to_string(),
            ],
            dry_run: false,
            no_rollback: false,
            yes: false,
        };

        let result = cmd.parse_update_entries();
        assert!(result.is_err());
    }

    #[test]
    fn test_request_disables_rollback_for_no_rollback_flag() {
        let args = [
            "updateBrokerConfig",
            "-b",
            "127.0.0.1:10911",
            "-k",
            "flushDiskType",
            "-v",
            "ASYNC_FLUSH",
            "--noRollback",
        ];
        let cmd = UpdateBrokerConfigSubCommand::try_parse_from(args).unwrap();

        assert!(!cmd.request().unwrap().rollback_enabled());
    }
}
