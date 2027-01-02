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

//! Java mqadmin targets every address in a group. Followers relay only the six
//! authenticated user/ACL mutations. They never write a local divergent copy.

use std::collections::HashMap;
use std::net::IpAddr;
use std::net::SocketAddr;
use std::sync::Arc;

use cheetah_string::CheetahString;
use rocketmq_auth::RemotingAuthContext;
use rocketmq_protocol::code::request_code::RequestCode;
use rocketmq_protocol::code::response_code::ResponseCode;
use rocketmq_protocol::protocol::auth_write_scope::AUTH_WRITE_SCOPE;
use rocketmq_protocol::protocol::remoting_command::RemotingCommand;
use rocketmq_runtime::common::time_utils::current_millis;
use rocketmq_transport::api::RemotingRequest;
use rocketmq_transport::api::RequestSummary;
use serde::Deserialize;
use serde::Serialize;

use super::AuthSync;
use super::Pull;
use super::WriteFence;
use crate::auth::auth_admin_service::AuthAdminService;
use crate::processor::admin_broker_processor::is_auth_write;
use crate::processor::admin_broker_processor::process_auth_write;
use crate::processor::admin_broker_processor::replicated_change_failure_response;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Forward {
    code: i32,
    source: IpAddr,
    fields: HashMap<CheetahString, CheetahString>,
    // These commands carry JSON. Preserve the exact signed bytes, including whitespace.
    body: Option<String>,
}

impl Forward {
    fn command(self) -> Option<RemotingCommand> {
        if !is_auth_write(RequestCode::from(self.code)) {
            return None;
        }
        let mut command = RemotingCommand::create_remoting_command(self.code).set_ext_fields(self.fields);
        if let Some(body) = self.body {
            command = command.set_body(body);
        }
        Some(command)
    }
}

impl AuthSync {
    /// Called only after the ordinary ingress checks have authorized the user.
    pub(crate) async fn forward_if_follower(
        &self,
        request: &RemotingRequest,
        ctx: &RemotingAuthContext,
        code: RequestCode,
    ) -> Option<i32> {
        if !is_auth_write(code) || ctx.is_embedded() {
            return None;
        }
        let (term, replica, addr) = self.assignment()?;
        if term.master == replica {
            return None;
        }
        // Single-address writes and maintenance operations must never change authority.
        // Legacy Java cluster broadcasts and Rust cluster writes have no such precondition.
        if request.command().ext_field(AUTH_WRITE_SCOPE).is_some() {
            return Some(ResponseCode::NoPermission as i32);
        }
        let (_, installed, set_epoch) = self
            .state
            .lock()
            .await
            .installed
            .filter(|(source, _, _)| *source == term && self.ready())?;
        let broker = self.config.broker_snapshot();
        let command = request.command();
        let write = Forward {
            code: code.to_i32(),
            source: ctx.source_ip()?.parse().ok()?,
            fields: command.ext_fields()?.clone(),
            body: command
                .body()
                .map(|body| std::str::from_utf8(body).map(str::to_owned))
                .transpose()
                .ok()?,
        };
        let relay = Pull {
            cluster: broker.broker_identity.broker_cluster_name.to_string(),
            group: broker.broker_identity.broker_name.to_string(),
            term,
            replica,
            time_ms: current_millis(),
            installed: Some(installed),
            set_epoch,
            snapshot: super::SnapshotRequest::Metadata,
            write: Some(Box::new(write)),
        };
        let send = async {
            let body = self.send_pull(&addr, &relay, 3000).await?;
            Some(i32::from_be_bytes(body.try_into().ok()?))
        };
        Some(send.await.unwrap_or(ResponseCode::RpcTimeOut as i32))
    }

    pub(super) async fn apply_forwarded(
        self: &Arc<Self>,
        write: Forward,
        fence: WriteFence,
        relay_channel: &str,
    ) -> Option<i32> {
        // Keep relayed identities separate from the internal account on the same connection.
        let ctx = RemotingAuthContext::network(
            write.source.to_string(),
            format!("{relay_channel}/auth/{}", fence.revision),
        );
        let summary = RequestSummary::new(write.code, Some(SocketAddr::new(write.source, 0)), false);
        let mut command = write.command()?;
        // The internal signer proves group origin only. The original signed command
        // must independently authenticate and authorize against the master's ACLs.
        if self
            .runtime
            .authenticate_maintenance_principal(&command, ctx.channel_id())
            .await
            .is_err()
            || self
                .runtime
                .check_remoting_for_code(&ctx, &command, command.code())
                .await
                .is_err()
        {
            return Some(ResponseCode::NoPermission as i32);
        }
        let mut service = AuthAdminService::with_provider_registry_and_config(
            self.runtime.provider_registry().clone(),
            self.runtime.config().clone(),
        );
        service.sync = Some(self.clone());
        service.forwarded = Some(fence);
        let response =
            match process_auth_write(Arc::new(service), RequestCode::from(command.code()), &mut command).await {
                Ok(response) => response?,
                Err(error) => replicated_change_failure_response(summary, &error),
            };
        Some(response.code())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn relay_is_limited_to_mutations_and_preserves_the_signed_body() {
        let make = |code: RequestCode| Forward {
            code: code.to_i32(),
            source: "127.0.0.1".parse().unwrap(),
            fields: HashMap::new(),
            body: Some("{  }".into()),
        };
        for code in [
            RequestCode::AuthGetUser,
            RequestCode::AuthSyncMetadata,
            RequestCode::UpdateAndCreateTopic,
        ] {
            assert!(make(code).command().is_none());
        }
        let command = make(RequestCode::AuthUpdateUser).command().unwrap();
        assert_eq!(command.body().unwrap().as_ref(), b"{  }");
    }
}
