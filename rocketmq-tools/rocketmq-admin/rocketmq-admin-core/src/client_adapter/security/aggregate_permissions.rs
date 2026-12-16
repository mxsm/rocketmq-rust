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

//! Record explicit permission rejections before aggregate services project
//! individual responses into rows, missing entries, or progress events.

use std::future::Future;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use rocketmq_client_rust::AclClientRPCHook;
use rocketmq_error::Result as CanonicalResult;
use rocketmq_error::SharedError;
use rocketmq_protocol::code::request_code::RequestCode;
use rocketmq_protocol::code::response_code::ResponseCode;
use rocketmq_protocol::protocol::remoting_command::RemotingCommand;
use rocketmq_transport::api::RPCHook;

tokio::task_local! {
    // Only consulted when constructing the signer inside the operation future.
    // The hook owns its reference even if the transport polls on another task.
    static CURRENT_AGGREGATE: Arc<AggregateReplies>;
}

#[derive(Default)]
struct Attempts {
    started: AtomicUsize,
    denied: AtomicUsize,
}

impl Attempts {
    fn count(&self) -> usize {
        self.started.load(Ordering::Relaxed)
    }

    fn all_denied(&self) -> bool {
        let attempts = self.count();
        attempts != 0 && attempts == self.denied.load(Ordering::Relaxed)
    }
}

struct AggregateReplies {
    codes: &'static [RequestCode],
    targets: Attempts,
    routes: Attempts,
    discovery: Attempts,
}

impl AggregateReplies {
    fn attempts(&self, code: RequestCode) -> Option<&Attempts> {
        if self.codes.contains(&code) {
            Some(&self.targets)
        } else if code == RequestCode::GetRouteinfoByTopic {
            Some(&self.routes)
        } else if matches!(
            code,
            RequestCode::GetBrokerClusterInfo | RequestCode::GetAllTopicListFromNameserver
        ) {
            Some(&self.discovery)
        } else {
            None
        }
    }

    fn all_denied(&self) -> bool {
        // If discovery itself was denied no data request could have been issued.
        // A successful discovery must never mask a denial from every target.
        if self.targets.count() != 0 {
            self.targets.all_denied()
        } else if self.routes.count() != 0 {
            self.routes.all_denied()
        } else {
            self.discovery.all_denied()
        }
    }
}

/// Runs one signed aggregate operation, retaining the original result for mixed
/// replies, timeouts, or no matches. The provided request codes identify
/// the primary requests, excluding discovery and unrelated client maintenance.
///
/// The operation must build its signing hook while the future is polled. The
/// counters belong to this call and retain no identity, endpoint, or payload.
///
/// # Errors
/// Returns permission denied when every attempted data request is explicitly
/// denied, or when discovery alone is attempted and denied. Otherwise
/// propagates the original error unchanged.
pub async fn with_aggregate_permission_check<T>(
    requests: &'static [RequestCode],
    operation: impl Future<Output = CanonicalResult<T>>,
) -> CanonicalResult<T> {
    let replies = Arc::new(AggregateReplies {
        codes: requests,
        targets: Attempts::default(),
        routes: Attempts::default(),
        discovery: Attempts::default(),
    });
    let result = CURRENT_AGGREGATE.scope(Arc::clone(&replies), operation).await;
    if replies.all_denied() {
        return Err(rocketmq_error::Error::new(&rocketmq_error::AUTH_PERMISSION_DENIED));
    }
    result
}

pub(super) fn observe_signer(signer: AclClientRPCHook) -> Arc<dyn RPCHook> {
    match CURRENT_AGGREGATE.try_with(Arc::clone) {
        Ok(replies) => Arc::new(ObservedSigner { signer, replies }),
        Err(_) => Arc::new(signer),
    }
}

struct ObservedSigner {
    signer: AclClientRPCHook,
    replies: Arc<AggregateReplies>,
}

impl RPCHook for ObservedSigner {
    fn do_before_request(&self, remote: SocketAddr, request: &mut RemotingCommand) -> Result<(), SharedError> {
        self.signer.do_before_request(remote, request)?;
        if let Some(attempts) = self.replies.attempts(RequestCode::from(request.code())) {
            // The RPC futures are joined by the caller. The counters carry
            // no other data. A missing response must still count as an attempt.
            attempts.started.fetch_add(1, Ordering::Relaxed);
        }
        Ok(())
    }

    fn do_after_response(
        &self,
        remote: SocketAddr,
        request: &RemotingCommand,
        response: &mut RemotingCommand,
    ) -> Result<(), SharedError> {
        self.signer.do_after_response(remote, request, response)?;
        if response.code() == ResponseCode::NoPermission.to_i32() {
            if let Some(attempts) = self.replies.attempts(RequestCode::from(request.code())) {
                attempts.denied.fetch_add(1, Ordering::Relaxed);
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::with_aggregate_permission_check;
    use crate::client_adapter::security::rpc_hook_from_credentials;
    use crate::client_adapter::services::error_view::is_permission_denied;
    use crate::core::security::AdminCredentials;
    use rocketmq_protocol::code::request_code::RequestCode;
    use rocketmq_protocol::code::response_code::ResponseCode;
    use rocketmq_protocol::protocol::remoting_command::RemotingCommand;
    use rocketmq_transport::api::RPCHook;
    use std::sync::Arc;

    fn signer() -> Arc<dyn RPCHook> {
        rpc_hook_from_credentials(&AdminCredentials::try_new("canary-access", "canary-secret", None).unwrap())
    }

    fn reply(hook: &dyn RPCHook, request: RequestCode, response: Option<ResponseCode>) {
        let remote = ([127, 0, 0, 1], 0).into();
        let mut request = RemotingCommand::create_remoting_command(request);
        hook.do_before_request(remote, &mut request).unwrap();
        if let Some(response) = response {
            let mut response = RemotingCommand::create_remoting_command(response.to_i32());
            hook.do_after_response(remote, &request, &mut response).unwrap();
        }
    }

    #[tokio::test]
    async fn discovery_success_does_not_hide_an_entirely_denied_signed_read() {
        let result = with_aggregate_permission_check(&[RequestCode::GetSubscriptionGroupConfig], async {
            let hook = signer();
            reply(
                hook.as_ref(),
                RequestCode::GetBrokerClusterInfo,
                Some(ResponseCode::Success),
            );
            for _ in 0..2 {
                reply(
                    hook.as_ref(),
                    RequestCode::GetSubscriptionGroupConfig,
                    Some(ResponseCode::NoPermission),
                );
            }
            Ok(Vec::<String>::new())
        })
        .await;
        let error = result.unwrap_err();
        assert!(is_permission_denied(&error));
        assert!(!format!("{error:?} {error}").contains("canary-"));
    }

    #[tokio::test]
    async fn denied_discovery_without_data_attempts_is_distinct_from_no_targets() {
        for discovery in [RequestCode::GetBrokerClusterInfo, RequestCode::GetRouteinfoByTopic] {
            let result = with_aggregate_permission_check(&[RequestCode::GetConsumeStats], async {
                let hook = signer();
                reply(hook.as_ref(), RequestCode::HeartBeat, Some(ResponseCode::Success));
                reply(hook.as_ref(), discovery, Some(ResponseCode::NoPermission));
                Ok(())
            })
            .await;
            assert!(is_permission_denied(&result.unwrap_err()));
        }
    }

    #[tokio::test]
    async fn topic_discovery_alone_does_not_count_as_a_successful_monitoring_sample() {
        for response in [None, Some(ResponseCode::NoPermission)] {
            let result = with_aggregate_permission_check(&[RequestCode::GetConsumeStats], async {
                let hook = signer();
                reply(
                    hook.as_ref(),
                    RequestCode::GetAllTopicListFromNameserver,
                    Some(ResponseCode::Success),
                );
                if let Some(status) = response {
                    reply(hook.as_ref(), RequestCode::GetConsumeStats, Some(status));
                }
                Ok(())
            })
            .await;
            match response {
                Some(_) => assert!(is_permission_denied(&result.unwrap_err())),
                None => result.unwrap(),
            }
        }
    }

    #[tokio::test]
    async fn preserve_partial_results_timeouts_and_missing_records() {
        for other in [Some(ResponseCode::Success), Some(ResponseCode::SystemError), None] {
            let result = with_aggregate_permission_check(&[RequestCode::GetConsumeStats], async {
                let hook = signer();
                reply(
                    hook.as_ref(),
                    RequestCode::GetConsumeStats,
                    Some(ResponseCode::NoPermission),
                );
                reply(hook.as_ref(), RequestCode::GetConsumeStats, other);
                Ok("partial")
            })
            .await;
            assert_eq!(result.unwrap(), "partial");
        }
        let result = with_aggregate_permission_check(&[RequestCode::GetConsumeStats], async { Ok("no matches") }).await;
        assert_eq!(result.unwrap(), "no matches");
    }

    #[tokio::test]
    async fn interleaved_reads_and_late_hooks_cannot_share_a_denial() {
        let mut previous = None;
        let mut dropped = Box::pin(with_aggregate_permission_check(
            &[RequestCode::GetBrokerRuntimeInfo],
            async {
                previous = Some(signer());
                std::future::pending::<rocketmq_error::Result<()>>().await
            },
        ));
        assert!(futures::poll!(dropped.as_mut()).is_pending());
        drop(dropped);
        let cancelled = previous.unwrap();
        let denied = with_aggregate_permission_check(&[RequestCode::GetBrokerRuntimeInfo], async {
            let hook = signer();
            tokio::task::yield_now().await;
            reply(
                hook.as_ref(),
                RequestCode::GetBrokerRuntimeInfo,
                Some(ResponseCode::NoPermission),
            );
            Ok(())
        });
        let clean = with_aggregate_permission_check(&[RequestCode::GetBrokerRuntimeInfo], async {
            reply(
                cancelled.as_ref(),
                RequestCode::GetBrokerRuntimeInfo,
                Some(ResponseCode::NoPermission),
            );
            tokio::task::yield_now().await;
            Ok(())
        });
        let (denied, clean) = tokio::join!(denied, clean);
        assert!(is_permission_denied(&denied.unwrap_err()));
        clean.unwrap();
    }
}
