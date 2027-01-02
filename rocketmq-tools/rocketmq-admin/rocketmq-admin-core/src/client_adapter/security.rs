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

mod aggregate_permissions;
pub(crate) use aggregate_permissions::record_aggregate_size;
pub use aggregate_permissions::with_aggregate_permission_check;

use cheetah_string::CheetahString;
use rocketmq_client_rust::AuthAdmin as _;

use crate::admin_transport::admin_acl_rpc_hook;
use crate::client_adapter::lifecycle::AdminSession;
use crate::core::security::AdminCredentials;
use crate::core::security::ListUsersRequest;
use crate::core::security::ListUsersResult;
use crate::core::security::SecurityAdmin;
use crate::core::security::UserSummary;
use crate::core::AdminError;
use crate::core::AdminFuture;

pub(crate) fn rpc_hook_from_credentials(
    credentials: &AdminCredentials,
) -> std::sync::Arc<dyn rocketmq_transport::api::RPCHook> {
    aggregate_permissions::observe_signer(admin_acl_rpc_hook(credentials))
}

impl SecurityAdmin for AdminSession {
    fn list_users<'a>(&'a mut self, request: &'a ListUsersRequest) -> AdminFuture<'a, ListUsersResult> {
        Box::pin(async move {
            self.ensure_open()?;
            let users = self
                .inner
                .list_users(
                    CheetahString::from(request.broker_addr.as_str()),
                    CheetahString::from(request.filter.as_str()),
                )
                .await
                .map_err(|error| AdminError::operation_failed_with_source("list_users", error))?;
            Ok(ListUsersResult {
                users: users
                    .into_iter()
                    .map(|user| UserSummary {
                        username: user.username.map(|value| value.to_string()),
                        user_type: user.user_type.map(|value| value.to_string()),
                        user_status: user.user_status.map(|value| value.to_string()),
                    })
                    .collect(),
            })
        })
    }
}

#[cfg(test)]
mod tests {
    use super::admin_acl_rpc_hook;
    use crate::core::security::{AdminCredentials, AdminSignatureAlgorithm};

    #[test]
    fn admin_acl_hook_selects_sha256_and_redacts_credentials() {
        let credentials = AdminCredentials::try_new("access", "secret", Some("token".to_string())).unwrap();
        let hook = admin_acl_rpc_hook(&credentials);

        let debug = format!("{hook:?}");
        assert!(debug.contains("HmacSha256"));
        assert!(!debug.contains("access"));
        assert!(!debug.contains("secret"));
        assert!(!debug.contains("token"));
        let java = credentials
            .clone()
            .with_signature_algorithm(AdminSignatureAlgorithm::HmacSha1);
        let java_debug = format!("{:?}", admin_acl_rpc_hook(&java));
        assert!(java_debug.contains("HmacSha1"));
        assert!(!java_debug.contains("access") && !java_debug.contains("secret") && !java_debug.contains("token"));
        assert!(format!("{:?}", admin_acl_rpc_hook(&credentials)).contains("HmacSha256"));
    }
}
