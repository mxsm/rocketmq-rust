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

mod copy_acl_sub_command;
mod copy_users_sub_command;
mod create_acl_sub_command;
mod create_user_sub_command;
mod delete_acl_sub_command;
mod delete_user_sub_command;
mod get_acl_sub_command;
mod get_user_sub_command;
mod list_acl_sub_command;
mod list_users_sub_command;
mod update_acl_sub_command;
mod update_user_sub_command;

use crate::commands::CommandExecute;
use crate::commands::auth::copy_acl_sub_command::CopyAclSubCommand;
use crate::commands::auth::copy_users_sub_command::CopyUsersSubCommand;
use crate::commands::auth::create_acl_sub_command::CreateAclSubCommand;
use crate::commands::auth::create_user_sub_command::CreateUserSubCommand;
use crate::commands::auth::delete_acl_sub_command::DeleteAclSubCommand;
use crate::commands::auth::delete_user_sub_command::DeleteUserSubCommand;
use crate::commands::auth::get_acl_sub_command::GetAclSubCommand;
use crate::commands::auth::get_user_sub_command::GetUserSubCommand;
use crate::commands::auth::list_acl_sub_command::ListAclSubCommand;
use crate::commands::auth::list_users_sub_command::ListUsersSubCommand;
use crate::commands::auth::update_acl_sub_command::UpdateAclSubCommand;
use crate::commands::auth::update_user_sub_command::UpdateUserSubCommand;
use crate::ui::prompt::broker_scope;
use clap::Subcommand;
use rocketmq_admin_core::client_adapter::services::auth::AuthTarget;
use rocketmq_error::Result as CanonicalResult;

fn deletion_scope(target: &AuthTarget) -> String {
    match target {
        AuthTarget::BrokerAddr(addr) => broker_scope(Some(addr.as_str()), None),
        AuthTarget::ClusterName(name) => broker_scope(None, Some(name.as_str())),
    }
}

#[derive(Subcommand)]
pub enum AuthCommands {
    #[command(
        name = "copyAcl",
        about = "Create or update ACLs on a destination broker after checking all selected subjects",
        long_about = None,
    )]
    CopyAcl(CopyAclSubCommand),

    #[command(
        name = "copyUser",
        about = "Create or update users on a destination broker after checking all selected usernames",
        long_about = None,
    )]
    CopyUsers(CopyUsersSubCommand),

    #[command(
        name = "createAcl",
        about = "Create acl to cluster",
        long_about = None,
    )]
    CreateAcl(CreateAclSubCommand),

    #[command(
        name = "createUser",
        about = "Create user to cluster.",
        long_about = None,
    )]
    CreateUser(CreateUserSubCommand),

    #[command(
        name = "deleteAcl",
        about = "Delete acl from cluster.",
        long_about = None,
    )]
    DeleteAcl(DeleteAclSubCommand),

    #[command(
        name = "deleteUser",
        about = "Delete user from cluster.",
        long_about = None,
    )]
    DeleteUser(DeleteUserSubCommand),

    #[command(
        name = "getAcl",
        about = "Get acl from cluster.",
        long_about = None,
    )]
    GetAcl(GetAclSubCommand),

    #[command(
        name = "getUser",
        about = "Get user from cluster.",
        long_about = None,
    )]
    GetUser(GetUserSubCommand),

    #[command(
        name = "listAcl",
        about = "List acl from cluster",
        long_about = None,
    )]
    ListAcl(ListAclSubCommand),

    #[command(
        name = "listUser",
        visible_alias = "listUsers",
        about = "List users from cluster.",
        long_about = None,
    )]
    ListUsers(ListUsersSubCommand),

    #[command(
        name = "updateAcl",
        about = "Update Access Control List (ACL)",
        long_about = None,
    )]
    UpdateAcl(UpdateAclSubCommand),

    #[command(
        name = "updateUser",
        about = "Update user to cluster.",
        long_about = None,
    )]
    UpdateUser(UpdateUserSubCommand),
}

impl CommandExecute for AuthCommands {
    async fn execute(
        &self,
        credentials: Option<rocketmq_admin_core::core::security::AdminCredentials>,
        client_runtime: std::sync::Arc<rocketmq_admin_core::client_adapter::ClientRuntime>,
    ) -> CanonicalResult<()> {
        match self {
            AuthCommands::CopyAcl(value) => value.execute(credentials, client_runtime.clone()).await,
            AuthCommands::CopyUsers(value) => value.execute(credentials, client_runtime.clone()).await,
            AuthCommands::CreateAcl(value) => value.execute(credentials, client_runtime.clone()).await,
            AuthCommands::CreateUser(value) => value.execute(credentials, client_runtime.clone()).await,
            AuthCommands::DeleteAcl(value) => value.execute(credentials, client_runtime.clone()).await,
            AuthCommands::DeleteUser(value) => value.execute(credentials, client_runtime.clone()).await,
            AuthCommands::GetAcl(value) => value.execute(credentials, client_runtime.clone()).await,
            AuthCommands::GetUser(value) => value.execute(credentials, client_runtime.clone()).await,
            AuthCommands::ListAcl(value) => value.execute(credentials, client_runtime.clone()).await,
            AuthCommands::ListUsers(value) => value.execute(credentials, client_runtime.clone()).await,
            AuthCommands::UpdateAcl(value) => value.execute(credentials, client_runtime.clone()).await,
            AuthCommands::UpdateUser(value) => value.execute(credentials, client_runtime.clone()).await,
        }
    }
}

fn report_copy_failures(
    operation: &'static str,
    failures: &[rocketmq_admin_core::client_adapter::services::auth::AuthOperationFailure],
) -> CanonicalResult<()> {
    if failures.is_empty() {
        return Ok(());
    }
    for failure in failures {
        eprintln!(
            "{operation} failed on {} [{}]: {}",
            failure.broker_addr, failure.error_code, failure.error
        );
    }
    Err(
        rocketmq_error::Error::new(&rocketmq_error::BROKER_OPERATION_FAILED).with_context(
            rocketmq_error::ErrorContext::new().with_text(rocketmq_error::fields::OPERATION_DIAGNOSTIC, operation),
        ),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use rocketmq_admin_core::client_adapter::services::auth::{AuthOperationFailure, CopyAclResult, CopyUsersResult};
    use rocketmq_error::{CliErrorView, CliVerbosity};

    #[test]
    fn copy_commands_report_partial_writes_with_a_nonzero_exit() {
        let failure = AuthOperationFailure {
            broker_addr: "to".into(),
            error_code: "auth.permission.denied".into(),
            error: "failed item".into(),
        };
        let users = CopyUsersResult {
            copied_usernames: vec!["alice".into()],
            skipped_usernames: vec![],
            failures: vec![failure.clone()],
        };
        let acls = CopyAclResult {
            copied_subjects: vec!["User:alice".into()],
            skipped_subjects: vec![],
            failures: vec![failure],
        };
        for result in [
            copy_users_sub_command::render_copy_users_result(users, "from", "to"),
            copy_acl_sub_command::render_copy_acl_result(acls, "from", "to"),
        ] {
            let error = result.unwrap_err();
            assert_eq!(error.code(), rocketmq_error::BROKER_OPERATION_FAILED.code());
            assert_eq!(
                CliErrorView::from_error(&error)
                    .output(CliVerbosity::Default)
                    .exit_code()
                    .as_i32(),
                70
            );
        }
        assert!(report_copy_failures("copyUser", &[]).is_ok());
    }
}
