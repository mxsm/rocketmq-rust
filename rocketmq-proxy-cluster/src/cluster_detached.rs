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

//! Commands that a lane admits but does not run.
//!
//! Receives, acknowledgements, invisible-duration changes, dead-letter forwards and forwarded
//! Remoting requests have no order among themselves: their callers wait for one response before
//! they send a request that depends on it, and the Broker keeps the order of an ordered queue
//! with its own queue lock. A lane that waited for each Broker response would let one consumer's
//! long poll block the other consumers of the group, and would limit a group to one
//! acknowledgement per round trip. The lane therefore only applies the admission limits and
//! provides the shared client; the requesting task makes the call.

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use rocketmq_proxy_core::ProxyResult;
use rocketmq_runtime::ResourcePermit;

use super::cluster_admission::ClusterInflightPermit;
use super::cluster_execution::LaneCallGuard;
use super::ClusterClientIo;

/// What an admitted command holds until it finishes, in its lane or on the requesting task:
/// its in-flight and queue permits, so the execution limits count it, and a guard that keeps
/// its lane from shutting the client down.
pub(super) struct LanePermits {
    pub(super) _inflight: ClusterInflightPermit,
    pub(super) _active: ResourcePermit,
    pub(super) _lane: LaneCallGuard,
}

/// A command that its lane has admitted and handed back to the requesting task to run.
///
/// Dropping it, or the future of [`Self::run`], cancels the command and returns its permits.
pub(super) struct DetachedCommand<R> {
    client: Arc<dyn ClusterClientIo>,
    request: R,
    /// The part of the request's deadline that is left after the wait in the lane.
    deadline: Option<Duration>,
    permits: LanePermits,
}

impl<R> DetachedCommand<R> {
    pub(super) fn new(
        client: Arc<dyn ClusterClientIo>,
        request: R,
        deadline: Option<Duration>,
        permits: LanePermits,
    ) -> Self {
        Self {
            client,
            request,
            deadline,
            permits,
        }
    }

    /// Runs the command and holds its permits until it finishes.
    pub(super) async fn run<T, Call, Running>(self, call: Call) -> ProxyResult<T>
    where
        Call: FnOnce(Arc<dyn ClusterClientIo>, R, Option<Duration>) -> Running,
        Running: Future<Output = ProxyResult<T>>,
    {
        let Self {
            client,
            request,
            deadline,
            permits,
        } = self;
        let result = call(client, request, deadline).await;
        drop(permits);
        result
    }
}
