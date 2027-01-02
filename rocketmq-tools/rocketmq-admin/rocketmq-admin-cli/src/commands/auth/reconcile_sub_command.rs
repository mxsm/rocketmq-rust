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

use clap::Parser;
use rocketmq_admin_core::client_adapter::ClientRuntime;
use rocketmq_admin_core::client_adapter::services::auth::AuthService;
use rocketmq_admin_core::client_adapter::services::auth::reconcile::{
    ReconcileMode, ReconcileRequest, ReconcileStatus,
};
use rocketmq_admin_core::core::security::AdminCredentials;
use rocketmq_error::Result as CanonicalResult;
use std::sync::Arc;

use crate::commands::CommandExecute;
use crate::ui::prompt::{ConfirmationArgs, confirm_or_proceed, prompt_label};

#[derive(Debug, Clone, Parser)]
pub struct ReconcileSubCommand {
    #[command(flatten)]
    signing: super::AuthSigning,

    /// Authorize writes across this HA group. Requires its current master as the target.
    #[arg(long, value_name = "CLUSTER/BROKER", requires = "apply")]
    target_group: Option<String>,

    /// Authoritative broker address.
    #[arg(short = 'f', long = "fromBroker", value_name = "HOST:PORT")]
    from_broker: String,

    /// Destination broker address.
    #[arg(short = 't', long = "toBroker", value_name = "HOST:PORT")]
    to_broker: String,

    /// Compare exactly one username and its ACL.
    #[arg(short = 'u', long)]
    username: String,

    /// Repair differences. The default check is read-only and exits nonzero on drift.
    #[arg(long)]
    apply: bool,

    /// Also remove ACL entries or a user absent on the source broker.
    #[arg(long, requires = "apply")]
    prune: bool,

    #[command(flatten)]
    confirmation: ConfirmationArgs,
}

impl CommandExecute for ReconcileSubCommand {
    async fn execute(
        &self,
        credentials: Option<AdminCredentials>,
        client_runtime: Arc<ClientRuntime>,
    ) -> CanonicalResult<()> {
        let credentials = self.signing.credentials(credentials)?;
        let mode = if self.prune {
            ReconcileMode::ApplyAndPrune
        } else if self.apply {
            ReconcileMode::Apply
        } else {
            ReconcileMode::Check
        };
        let request = ReconcileRequest::try_new(&self.from_broker, &self.to_broker, &self.username, mode)?
            .with_target_group(self.target_group.clone());
        if self.apply
            && !confirm_or_proceed(
                &client_runtime,
                if self.prune {
                    "Reconcile and prune user and ACL"
                } else {
                    "Reconcile user and ACL"
                },
                format!(
                    "{} from {} to {} ({})",
                    prompt_label(&self.username),
                    prompt_label(&self.from_broker),
                    prompt_label(&self.to_broker),
                    self.target_group
                        .as_deref()
                        .map(|g| format!("entire HA group {}", prompt_label(g)))
                        .unwrap_or_else(|| "local only".to_string())
                ),
                self.confirmation.yes,
            )
            .await?
        {
            return Ok(());
        }
        let report = AuthService::reconcile_with_credentials(request, credentials, client_runtime).await?;
        println!(
            "status={:?} user={:?} aclUpserts={} aclRemovals={} confirmedWrites={}",
            report.status, report.user, report.acl_upserts, report.acl_removals, report.confirmed_writes,
        );
        match report.status {
            ReconcileStatus::Consistent | ReconcileStatus::Repaired => return Ok(()),
            ReconcileStatus::Drift => eprintln!("Differences found. Verify the source before using --apply."),
            ReconcileStatus::PruneRequired => {
                eprintln!("No changes made. Review removals before using --apply --prune.")
            }
            ReconcileStatus::Incomplete => eprintln!("Repair incomplete. Recheck both brokers before retrying."),
            ReconcileStatus::ReplicationUnconfirmed => {
                eprintln!("Replication unconfirmed. Check the target group before retrying.")
            }
        }
        Err(
            rocketmq_error::Error::new(&rocketmq_error::BROKER_OPERATION_FAILED).with_context(
                rocketmq_error::ErrorContext::new()
                    .with_text(rocketmq_error::fields::OPERATION_DIAGNOSTIC, "reconcile"),
            ),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reconcile_defaults_to_check_and_requires_explicit_apply_for_pruning() {
        let args = ["reconcile", "-f", "a:10911", "-t", "b:10911", "-u", "alice"];
        let check = ReconcileSubCommand::try_parse_from(args).unwrap();
        assert!(!check.apply && !check.prune);
        assert!(ReconcileSubCommand::try_parse_from(args.into_iter().chain(["--prune"])).is_err());
        let repair =
            ReconcileSubCommand::try_parse_from(args.into_iter().chain(["--apply", "--prune", "--yes"])).unwrap();
        assert!(repair.apply && repair.prune && repair.confirmation.yes);
    }
}
