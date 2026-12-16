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
        self.count() != 0 && self.all_denied_or_forwarded(0)
    }

    fn all_denied_or_forwarded(&self, forwarded: usize) -> bool {
        self.count() == self.denied.load(Ordering::Relaxed) + forwarded
    }
}

struct AggregateReplies {
    codes: &'static [RequestCode],
    targets: Attempts,
    connections: Attempts,
    messages: Attempts,
    preflight: Attempts,
    routes: Attempts,
    discovery: Attempts,
    requested_rows: AtomicUsize,
}

impl AggregateReplies {
    fn attempts(&self, code: RequestCode) -> Option<&Attempts> {
        use RequestCode::*;
        match (self.codes, code) {
            (codes, _) if codes.contains(&code) => Some(&self.targets),
            ([ConsumeMessageDirectly], GetConsumerConnectionList) => Some(&self.connections),
            (codes, GetConsumerConnectionList) if codes.contains(&GetConsumerRunningInfo) => Some(&self.connections),
            ([ConsumeMessageDirectly | QueryTopicConsumeByWho], ViewMessageById) => Some(&self.messages),
            ([ConsumeMessageDirectly], GetConsumerRunningInfo)
            | ([UpdateBrokerConfig | PopRollback], GetBrokerConfig) => Some(&self.preflight),
            (_, GetRouteinfoByTopic) => Some(&self.routes),
            (_, GetBrokerClusterInfo | GetAllTopicListFromNameserver) => Some(&self.discovery),
            _ => None,
        }
    }

    fn all_denied(&self) -> bool {
        let requested = self.requested_rows.load(Ordering::Relaxed);
        if self.codes == [RequestCode::QueryTopicConsumeByWho] {
            // Tracking reads each ID once, then requests its route and queries
            // at most one master for consumers. Each ID must be denied at one
            // stage. An empty route, a timeout or a successful row breaks the
            // chain, so the original per-ID results remain available.
            return requested != 0
                && requested == self.messages.count()
                && self.messages.all_denied_or_forwarded(self.routes.count())
                && self.routes.all_denied_or_forwarded(self.targets.count())
                && self.targets.all_denied_or_forwarded(0);
        }
        if requested != 0 {
            // One row per selected ID or address. Only an explicit denial
            // covers a row. A connection error can occur before signing.
            if self.codes == [RequestCode::UpdateBrokerConfig] {
                // Read-ahead updates read each broker's config before writing.
                return self.preflight.count() == requested
                    && self.preflight.all_denied_or_forwarded(self.targets.count())
                    && self.targets.all_denied_or_forwarded(0);
            }
            return self.targets.count() == requested && self.targets.all_denied();
        }
        // A preceding lookup can succeed even when every target rejects the
        // operation. Use the last stage reached, keeping mixed replies intact.
        [
            &self.targets,
            &self.connections,
            &self.messages,
            &self.preflight,
            &self.routes,
            &self.discovery,
        ]
        .into_iter()
        .find(|stage| stage.count() != 0)
        .is_some_and(Attempts::all_denied)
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
/// denied. For one-result-per-target operations, an explicit denial must
/// cover every selected target, even if some connections failed before
/// signing. If there is no such request, checks the last prerequisite reached
/// during direct consumption, configuration, POP export or discovery.
/// For tracking (only `QueryTopicConsumeByWho`), each ID must be denied at
/// message lookup, route lookup or consumer discovery. Otherwise propagates
/// the original result unchanged.
pub async fn with_aggregate_permission_check<T>(
    requests: &'static [RequestCode],
    operation: impl Future<Output = CanonicalResult<T>>,
) -> CanonicalResult<T> {
    let replies = Arc::new(AggregateReplies {
        codes: requests,
        targets: Attempts::default(),
        connections: Attempts::default(),
        messages: Attempts::default(),
        preflight: Attempts::default(),
        routes: Attempts::default(),
        discovery: Attempts::default(),
        requested_rows: AtomicUsize::new(0),
    });
    let result = CURRENT_AGGREGATE.scope(Arc::clone(&replies), operation).await;
    if replies.all_denied() {
        return Err(rocketmq_error::Error::new(&rocketmq_error::AUTH_PERMISSION_DENIED));
    }
    result
}

// Called once for batches with one logical lookup per selected ID or address.
// Keep the count only. Outside signed aggregate operations this is a no-op.
pub(crate) fn record_aggregate_size(count: usize) {
    let _ = CURRENT_AGGREGATE.try_with(|replies| replies.requested_rows.store(count, Ordering::Relaxed));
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
    async fn connection_discovery_does_not_count_as_a_successful_running_info_sample() {
        use RequestCode::{GetConsumeStats, GetConsumerConnectionList, GetConsumerRunningInfo};
        let result = with_aggregate_permission_check(&[GetConsumeStats, GetConsumerRunningInfo], async {
            let hook = signer();
            reply(hook.as_ref(), GetConsumerConnectionList, Some(ResponseCode::Success));
            reply(hook.as_ref(), GetConsumerRunningInfo, Some(ResponseCode::NoPermission));
            Ok(())
        })
        .await;
        assert!(is_permission_denied(&result.unwrap_err()));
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

    #[tokio::test]
    async fn signed_actions_distinguish_denied_prerequisites_from_denied_targets() {
        use RequestCode::*;
        let cases: &[(&'static [RequestCode], &[RequestCode])] = &[
            (&[UpdateBrokerConfig], &[GetBrokerConfig]),
            (&[PopRollback], &[GetBrokerConfig]),
            (
                &[ConsumeMessageDirectly],
                &[GetConsumerRunningInfo, ViewMessageById, GetConsumerConnectionList],
            ),
        ];
        for &(codes, prerequisites) in cases {
            for denied_index in 0..=prerequisites.len() {
                let result = with_aggregate_permission_check(codes, async {
                    let hook = signer();
                    reply(hook.as_ref(), GetRouteinfoByTopic, Some(ResponseCode::Success));
                    for &code in &prerequisites[..denied_index] {
                        reply(hook.as_ref(), code, Some(ResponseCode::Success));
                    }
                    let denied = prerequisites.get(denied_index).copied().unwrap_or(codes[0]);
                    reply(hook.as_ref(), denied, Some(ResponseCode::NoPermission));
                    Ok("per-target error")
                })
                .await;
                assert!(is_permission_denied(&result.unwrap_err()));
            }
        }
    }

    #[tokio::test]
    async fn a_mixed_signed_write_keeps_its_outcome_after_a_successful_config_read() {
        let result = with_aggregate_permission_check(&[RequestCode::UpdateBrokerConfig], async {
            let hook = signer();
            for response in [ResponseCode::Success, ResponseCode::NoPermission] {
                reply(hook.as_ref(), RequestCode::GetBrokerConfig, Some(ResponseCode::Success));
                reply(hook.as_ref(), RequestCode::UpdateBrokerConfig, Some(response));
            }
            Ok("partial")
        })
        .await;
        assert_eq!(result.unwrap(), "partial");
    }

    #[tokio::test]
    async fn signed_aggregates_require_a_signed_attempt_for_every_requested_row() {
        use RequestCode::{
            AuthListUsers, GetBrokerLiteInfo, GetBrokerRuntimeInfo, GetSubscriptionGroupConfig, ViewMessageById,
        };
        let cases: &[&'static [RequestCode]] = &[
            &[ViewMessageById],
            &[GetBrokerRuntimeInfo],
            &[AuthListUsers],
            &[GetBrokerLiteInfo],
            &[GetSubscriptionGroupConfig],
        ];
        for &codes in cases {
            for signatures in [1, 2] {
                let result = with_aggregate_permission_check(codes, async {
                    super::record_aggregate_size(2);
                    let hook = signer();
                    for _ in 0..signatures {
                        reply(hook.as_ref(), codes[0], Some(ResponseCode::NoPermission));
                    }
                    Ok("partial")
                })
                .await;
                if signatures == 2 {
                    assert!(is_permission_denied(&result.unwrap_err()));
                } else {
                    assert_eq!(result.unwrap(), "partial", "{codes:?}");
                }
            }
        }
    }

    #[tokio::test]
    async fn read_ahead_batch_counts_each_broker_once_across_config_reads_and_updates() {
        use RequestCode::{GetBrokerConfig, UpdateBrokerConfig};
        use ResponseCode::{NoPermission, Success};
        for second in [None, Some(Success), Some(NoPermission)] {
            let result = with_aggregate_permission_check(&[UpdateBrokerConfig], async {
                super::record_aggregate_size(2);
                let hook = signer();
                reply(hook.as_ref(), GetBrokerConfig, Some(NoPermission));
                if let Some(response) = second {
                    reply(hook.as_ref(), GetBrokerConfig, Some(Success));
                    reply(hook.as_ref(), UpdateBrokerConfig, Some(response));
                }
                Ok("partial")
            })
            .await;
            if second == Some(NoPermission) {
                assert!(is_permission_denied(&result.unwrap_err()));
            } else {
                assert_eq!(result.unwrap(), "partial");
            }
        }
    }

    #[tokio::test]
    async fn signed_tracking_reports_denials_at_each_lookup_stage() {
        use RequestCode::{GetRouteinfoByTopic, QueryTopicConsumeByWho, ViewMessageById};
        let steps = [ViewMessageById, GetRouteinfoByTopic, QueryTopicConsumeByWho];
        for denied in steps {
            let result = with_aggregate_permission_check(&[QueryTopicConsumeByWho], async {
                let hook = signer();
                super::record_aggregate_size(1);
                for step in steps {
                    if step == denied {
                        reply(hook.as_ref(), step, Some(ResponseCode::NoPermission));
                        break;
                    }
                    reply(hook.as_ref(), step, Some(ResponseCode::Success));
                }
                Ok("failed track")
            })
            .await;
            assert!(is_permission_denied(&result.unwrap_err()), "{denied:?}");
        }
    }

    #[tokio::test]
    async fn signed_tracking_retains_mixed_ids_including_missing_or_timed_out_lookups() {
        use RequestCode::{GetRouteinfoByTopic, QueryTopicConsumeByWho, ViewMessageById};
        use ResponseCode::{NoPermission, Success, SystemError};
        for other in [None, Some(SystemError), Some(Success), Some(NoPermission)] {
            let result = with_aggregate_permission_check(&[QueryTopicConsumeByWho], async {
                super::record_aggregate_size(2);
                let hook = signer();
                reply(hook.as_ref(), ViewMessageById, Some(Success));
                reply(hook.as_ref(), GetRouteinfoByTopic, Some(Success));
                reply(hook.as_ref(), QueryTopicConsumeByWho, Some(NoPermission));
                reply(hook.as_ref(), ViewMessageById, other);
                if other == Some(Success) {
                    // A valid route with no master yields an empty consumer list.
                    reply(hook.as_ref(), GetRouteinfoByTopic, Some(Success));
                }
                Ok("partial")
            })
            .await;
            if other == Some(NoPermission) {
                assert!(is_permission_denied(&result.unwrap_err()));
            } else {
                assert_eq!(result.unwrap(), "partial");
            }
        }
    }

    #[tokio::test]
    async fn signed_tracking_preserves_a_connection_failure_before_the_second_signature() {
        use RequestCode::{GetRouteinfoByTopic, QueryTopicConsumeByWho, ViewMessageById};
        let result = with_aggregate_permission_check(&[QueryTopicConsumeByWho], async {
            super::record_aggregate_size(2);
            let hook = signer();
            reply(hook.as_ref(), ViewMessageById, Some(ResponseCode::Success));
            reply(hook.as_ref(), GetRouteinfoByTopic, Some(ResponseCode::NoPermission));
            // The second connection failed before its first request was signed.
            Ok("partial")
        })
        .await;
        assert_eq!(result.unwrap(), "partial");
    }
}
