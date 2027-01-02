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

//! Bound each signed maintenance write to the selected Broker or HA publication.

use std::net::SocketAddr;
use std::sync::{Arc, Mutex};

use cheetah_string::CheetahString;
use rocketmq_client_rust::{DefaultMQAdminExt, MQAdminReadExt};
use rocketmq_error::{Error, Result, SharedError};
use rocketmq_protocol::code::request_code::RequestCode;
use rocketmq_protocol::code::response_code::ResponseCode;
use rocketmq_protocol::protocol::auth_write_scope::{AuthWriteScope, AUTH_WRITE_SCOPE, DIRECT_ONLY, LOCAL_ONLY};
use rocketmq_protocol::protocol::remoting_command::RemotingCommand;
use rocketmq_transport::api::RPCHook;

use crate::client_adapter::services::admin::{AdminBuilder, ServiceAdminSession};
use crate::client_adapter::services::errors;

fn rejected() -> Error {
    errors::admin_validation_failed(
        "target-group",
        "select a different HA group by CLUSTER/BROKER and address its current master",
    )
}

enum Scope {
    Direct,
    Local,
    Group(Mutex<Option<AuthWriteScope>>),
}

struct ScopedHook {
    scope: Arc<Scope>,
    signer: Option<Arc<dyn RPCHook>>,
}

fn write(command: &RemotingCommand) -> bool {
    matches!(
        RequestCode::from(command.code()),
        RequestCode::AuthCreateUser
            | RequestCode::AuthUpdateUser
            | RequestCode::AuthDeleteUser
            | RequestCode::AuthCreateAcl
            | RequestCode::AuthUpdateAcl
            | RequestCode::AuthDeleteAcl
    )
}

impl RPCHook for ScopedHook {
    fn do_before_request(
        &self,
        remote: SocketAddr,
        request: &mut RemotingCommand,
    ) -> std::result::Result<(), SharedError> {
        if write(request) {
            let value = match self.scope.as_ref() {
                Scope::Direct => DIRECT_ONLY.to_owned(),
                Scope::Local => LOCAL_ONLY.to_owned(),
                Scope::Group(state) => {
                    let state = state.lock().map_err(|_| Arc::new(rejected()))?;
                    let current = state.as_ref().ok_or_else(|| Arc::new(rejected()))?;
                    serde_json::to_string(current).map_err(|_| Arc::new(rejected()))?
                }
            };
            request.add_ext_field(AUTH_WRITE_SCOPE, value);
        }
        if let Some(signer) = &self.signer {
            signer.do_before_request(remote, request)?;
        }
        Ok(())
    }

    fn do_after_response(
        &self,
        remote: SocketAddr,
        request: &RemotingCommand,
        response: &mut RemotingCommand,
    ) -> std::result::Result<(), SharedError> {
        if let Some(signer) = &self.signer {
            signer.do_after_response(remote, request, response)?;
        }
        if let Scope::Group(state) = self.scope.as_ref() {
            if write(request) && response.code() == ResponseCode::Success.to_i32() {
                // A concurrent write or promotion makes the preceding precondition unusable.
                let mut guard = state.lock().map_err(|_| Arc::new(rejected()))?;
                let prior = guard.take().ok_or_else(|| Arc::new(rejected()))?;
                let next = decode(response.ext_field(AUTH_WRITE_SCOPE))?.ok_or_else(|| Arc::new(rejected()))?;
                if decode(request.ext_field(AUTH_WRITE_SCOPE))?.as_ref() != Some(&prior)
                    || next.revision == prior.revision
                    || next
                        != (AuthWriteScope {
                            revision: next.revision,
                            ..prior
                        })
                {
                    return Err(Arc::new(rejected()));
                }
                *guard = Some(next);
            }
        }
        Ok(())
    }
}

fn decode(value: Option<&str>) -> Result<Option<AuthWriteScope>> {
    value
        .map(|v| {
            let result: AuthWriteScope = serde_json::from_str(v).map_err(|_| rejected())?;
            if result.epoch <= 0
                || result.master == 0
                || [&result.cluster, &result.group]
                    .iter()
                    .any(|s| s.is_empty() || s.contains('/') || s.chars().any(char::is_control))
            {
                return Err(rejected());
            }
            Ok(result)
        })
        .transpose()
}

pub(super) fn direct(builder: AdminBuilder) -> AdminBuilder {
    builder.wrap_rpc_hook(|signer| {
        Arc::new(ScopedHook {
            signer,
            scope: Arc::new(Scope::Direct),
        })
    })
}

/// A follower or a master without authority advertises "unavailable". Only a
/// successful runtime query with no scope field permits legacy local readback.
pub(super) async fn advertised_scope(
    admin: &DefaultMQAdminExt,
    address: &CheetahString,
) -> Result<Option<CheetahString>> {
    let mut info = admin
        .fetch_broker_runtime_stats(address.clone())
        .await
        .map_err(|e| errors::mutation_error("read authentication write scope", e))?;
    Ok(info.table.remove(AUTH_WRITE_SCOPE))
}

async fn lookup(admin: &DefaultMQAdminExt, address: &CheetahString) -> Result<Option<AuthWriteScope>> {
    let scope = advertised_scope(admin, address).await?;
    decode(scope.as_deref())
}

fn select(source: Option<AuthWriteScope>, target: Option<AuthWriteScope>, expected: &str) -> Result<AuthWriteScope> {
    let target = target.ok_or_else(rejected)?;
    if expected != format!("{}/{}", target.cluster, target.group)
        || source.is_some_and(|s| s.cluster == target.cluster && s.group == target.group)
    {
        return Err(rejected());
    }
    Ok(target)
}

pub(super) async fn maintenance_session(
    builder: AdminBuilder,
    source: &CheetahString,
    target: &CheetahString,
    group: Option<&str>,
) -> Result<ServiceAdminSession> {
    if source.eq_ignore_ascii_case(target) {
        return Err(rejected());
    }
    // Standalone and Java endpoints need no additional cluster-read permission.
    // A replicated Broker rejects the local-only marker before mutation.
    let scope = Arc::new(if group.is_some() {
        Scope::Group(Mutex::new(None))
    } else {
        Scope::Local
    });
    let mut admin = builder
        .wrap_rpc_hook(|signer| {
            Arc::new(ScopedHook {
                signer,
                scope: scope.clone(),
            })
        })
        .build_and_start()
        .await?;
    if let (Some(expected), Scope::Group(state)) = (group, scope.as_ref()) {
        let checked = async {
            let selected = select(lookup(&admin, source).await?, lookup(&admin, target).await?, expected)?;
            *state.lock().map_err(|_| rejected())? = Some(selected);
            Ok::<_, Error>(())
        }
        .await;
        if let Err(error) = checked {
            admin.shutdown().await;
            return Err(error);
        }
    }
    Ok(admin)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn scope(group: &str) -> AuthWriteScope {
        AuthWriteScope {
            cluster: "east".into(),
            group: group.into(),
            master: 1,
            epoch: 3,
            revision: 7,
        }
    }

    #[test]
    fn maintenance_rejects_unknown_follower_same_group_and_wrong_authority() {
        assert!(decode(Some("unavailable")).is_err());
        assert!(select(None, None, "east/a").is_err());
        assert!(select(Some(scope("a")), Some(scope("a")), "east/a").is_err());
        assert!(select(None, Some(scope("a")), "west/a").is_err());
        assert_eq!(
            select(Some(scope("b")), Some(scope("a")), "east/a").unwrap(),
            scope("a")
        );
    }

    #[test]
    fn writes_are_fenced_and_only_the_current_publication_can_advance() {
        let addr = "127.0.0.1:1".parse().unwrap();
        for mode in [Scope::Direct, Scope::Local, Scope::Group(Mutex::new(Some(scope("a"))))] {
            let hook = ScopedHook {
                scope: Arc::new(mode),
                signer: None,
            };
            let mut read = RemotingCommand::create_remoting_command(RequestCode::AuthGetUser.to_i32());
            hook.do_before_request(addr, &mut read).unwrap();
            assert!(read.ext_field(AUTH_WRITE_SCOPE).is_none());
            let mut write = RemotingCommand::create_remoting_command(RequestCode::AuthDeleteAcl.to_i32());
            hook.do_before_request(addr, &mut write).unwrap();
            let value = write.ext_field(AUTH_WRITE_SCOPE);
            match hook.scope.as_ref() {
                Scope::Direct => assert_eq!(value, Some(DIRECT_ONLY)),
                Scope::Local => assert_eq!(value, Some(LOCAL_ONLY)),
                Scope::Group(_) => {
                    assert_eq!(decode(value).unwrap(), Some(scope("a")));
                    let mut next = scope("a");
                    next.revision += 1;
                    let mut reply = RemotingCommand::create_success_response_command();
                    reply.add_ext_field(AUTH_WRITE_SCOPE, serde_json::to_string(&next).unwrap());
                    hook.do_after_response(addr, &write, &mut reply).unwrap();
                    hook.do_before_request(addr, &mut write).unwrap();
                    assert_eq!(decode(write.ext_field(AUTH_WRITE_SCOPE)).unwrap(), Some(next.clone()));
                    next.epoch += 1;
                    next.revision += 1;
                    reply.add_ext_field(AUTH_WRITE_SCOPE, serde_json::to_string(&next).unwrap());
                    assert!(hook.do_after_response(addr, &write, &mut reply).is_err());
                    assert!(hook.do_before_request(addr, &mut write).is_err());
                }
            }
        }
    }
}
