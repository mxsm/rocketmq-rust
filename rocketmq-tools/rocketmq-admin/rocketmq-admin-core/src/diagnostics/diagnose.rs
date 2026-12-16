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

//! Two-sample scheduling. Optional capture runs only after both reads and
//! transfers a caller-owned value. Core never opens a destination or writes files.
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use futures::future::Shared;
use futures::FutureExt;
use tokio::time::{sleep_until, Instant};

use crate::core::consumer_observation::{
    QueueSample, QueueSampleRequest, SampleFailureKind, SampleStage, SampleState, QUEUE_SAMPLE_BUDGET,
};
use crate::core::{AdminError, AdminResult};
use crate::read_client_adapter::{ClientRuntime, ReadAdminSession, SnapshotMapping};

use super::{lag, Report, Status, Stop, Target};

/// A validated two-round comparison. The interval is measured start to start.
#[derive(Clone)]
pub struct LagPlan {
    pub(super) request: QueueSampleRequest,
    interval: Duration,
}

impl LagPlan {
    /// # Errors
    /// Rejects invalid selections and intervals other than 1–60 whole seconds.
    pub fn try_new(cluster: &str, group: &str, topic: &str, interval: Duration) -> AdminResult<Self> {
        if !(1..=60).contains(&interval.as_secs()) || interval.subsec_nanos() != 0 {
            return Err(AdminError::invalid_argument("interval", "invalid observation interval"));
        }
        Ok(Self {
            request: super::selection(cluster, group, topic)?,
            interval,
        })
    }

    pub fn timeout(&self) -> Duration {
        self.interval + QUEUE_SAMPLE_BUDGET * 2
    }

    /// Run the two-sample comparison with an optional in-memory snapshot handoff.
    /// Callers publishing the handoff must share the same stop future and
    /// deadline with publication. This entry point is for a lifecycle owner
    /// that always awaits completion. Pass cancellation through `stop`.
    pub async fn observe_with_capture<T>(
        &self,
        target: &Target,
        runtime: Arc<ClientRuntime>,
        stop: Shared<impl Future<Output = Stop>>,
        mapping: Option<&SnapshotMapping>,
        capture: impl FnOnce(&QueueSample, &QueueSample, [Option<String>; 2]) -> Option<T>,
    ) -> (Report, Option<T>) {
        if self.request.cluster() != target.request().cluster() {
            return (Report::failure(Status::Invalid, "options"), None);
        }
        if let Some(reason) = stop.clone().now_or_never() {
            return (reason.report(), None);
        }
        let mut open = std::pin::pin!(target.open(runtime));
        let opened = tokio::select! {
            biased;
            reason = stop.clone() => {
                // Finish startup before releasing the client scope.
                if let Ok((mut session, _)) = open.await {
                    session.shutdown().await;
                }
                return (reason.report(), None);
            }
            result = &mut open => result,
        };
        let (mut session, _) = match opened {
            Ok(opened) => opened,
            Err((_, status, stage)) => return (Report::failure(status, stage), None),
        };
        let (mut report, pending) = self.observe(target, &mut session, stop.clone(), mapping, capture).await;
        session.shutdown().await;
        if let Some(reason) = stop.clone().now_or_never() {
            report.status = reason.status();
            report.output_closed = matches!(reason, Stop::Closed);
            return (report, None);
        }
        (report, pending)
    }

    async fn observe<T>(
        &self,
        target: &Target,
        session: &mut ReadAdminSession,
        stop: Shared<impl Future<Output = Stop>>,
        mapping: Option<&SnapshotMapping>,
        capture: impl FnOnce(&QueueSample, &QueueSample, [Option<String>; 2]) -> Option<T>,
    ) -> (Report, Option<T>) {
        if let Some(reason) = stop.clone().now_or_never() {
            return (reason.report(), None);
        }
        let mut first = None;
        loop {
            let cancelled = stop.clone().map(drop);
            let result = if let Some(mapping) = mapping {
                session
                    .sample_queues_for_snapshot(target.request(), &self.request, mapping, cancelled)
                    .await
            } else {
                session
                    .sample_queues(target.request(), &self.request, cancelled)
                    .await
                    .map(|sample| (sample, None))
            };
            let Ok((sample, route)) = result else {
                return (Report::failure(Status::Failed, "session"), None);
            };
            let stopped = stop.clone().now_or_never();
            let terminal = stopped.map(Stop::status).or_else(|| terminal_status(&sample));
            if terminal.is_some() || first.is_some() {
                let mut report = lag::observed(target.name(), first.as_ref().map(|(s, _)| s), &sample, terminal);
                let pending = match (mapping, first, stopped) {
                    (Some(_), Some((previous, first_route)), None) => capture(&previous, &sample, [first_route, route]),
                    _ => None,
                };
                report.output_closed = matches!(stopped, Some(Stop::Closed));
                return (report, pending);
            }
            let due = Instant::from_std(sample.started_at) + self.interval;
            let stopped = tokio::select! {
                biased;
                reason = stop.clone() => Some(reason),
                _ = sleep_until(due) => stop.clone().now_or_never(),
            };
            if let Some(reason) = stopped {
                let mut report = lag::observed(target.name(), None, &sample, Some(reason.status()));
                report.output_closed = matches!(reason, Stop::Closed);
                return (report, None);
            }
            first = Some((sample, route));
        }
    }
}

/// Classify a failed or incomplete sample before comparing it with a peer.
/// A truncated failure list cannot establish that all failures were transient.
pub fn terminal_status(sample: &QueueSample) -> Option<Status> {
    use SampleFailureKind as Kind;
    if sample.state == SampleState::Cancelled {
        return Some(Status::Cancelled);
    }
    if sample.failures.iter().any(|f| f.kind == Kind::Denied) {
        return Some(Status::Denied);
    }
    if sample
        .failures
        .iter()
        .any(|f| f.stage == SampleStage::TopicRoute && f.kind == Kind::MissingRoute)
    {
        return Some(Status::NotFound);
    }
    // The sampler caps details independently of the total. An omitted
    // failure could be a denial. Do not infer its type or repeat the read.
    if sample.failures.iter().any(|f| f.kind == Kind::Mismatch) {
        return Some(Status::Failed);
    }
    if sample.failure_count > sample.failures.len() {
        return Some(if sample.state == SampleState::Partial {
            Status::Partial
        } else {
            Status::Failed
        });
    }
    if sample.state == SampleState::Failed {
        return Some(
            if !sample.failures.is_empty() && sample.failures.iter().all(|f| f.kind == Kind::Timeout) {
                Status::Timeout
            } else {
                Status::Failed
            },
        );
    }
    None
}
