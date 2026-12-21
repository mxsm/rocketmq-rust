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

use std::future::Future;
use std::sync::Arc;

use futures::future::Shared;
use futures::FutureExt;
use tokio::time::{sleep_until, Instant};

use super::watch::Window;
use super::{terminal_status, wait_for_stop, Observer, Report, Status, Stop, Target, WatchPlan};
use crate::core::consumer_observation::{QueueSample, SampleFailureKind, SampleState};
use crate::read_client_adapter::{ClientRuntime, ReadAdminSession};

impl WatchPlan {
    pub(super) async fn execute(
        &self,
        target: &Target,
        runtime: Arc<ClientRuntime>,
        cancel: impl Future<Output = ()>,
        observer: &impl Observer,
    ) -> Report {
        if self.request.cluster() != target.request().cluster() {
            return Report::failure(Status::Invalid, "options");
        }
        let deadline = Instant::now() + self.plan.budget();
        let stop = wait_for_stop(cancel, deadline, || observer.is_closed()).shared();
        let mut window = Window::new(target.name(), self);
        if let Some(reason) = stop.clone().now_or_never() {
            return window.finish(Some(reason), None);
        }
        // Always finish startup and take ownership before checking for a stop.
        let (mut session, _) = match target.open(runtime).await {
            Ok(opened) => opened,
            Err((_, status, stage)) => return Report::failure(status, stage),
        };
        let terminal = self
            .collect(target, observer, &mut session, &mut window, &stop, deadline)
            .await;
        session.shutdown().await;
        window.finish(stop.clone().now_or_never(), terminal)
    }

    async fn collect(
        &self,
        target: &Target,
        observer: &impl Observer,
        session: &mut ReadAdminSession,
        window: &mut Window,
        stop: &Shared<impl Future<Output = Stop>>,
        deadline: Instant,
    ) -> Option<Status> {
        let mut baseline = Instant::now();
        for index in 0..self.plan.rounds() {
            let due = self.plan.scheduled(index)?;
            let missed = self.plan.missed(index, baseline.elapsed());
            let before = if !missed && index > 0 {
                tokio::select! {
                    biased;
                    reason = stop.clone() => Some(reason),
                    _ = sleep_until(baseline + due) => stop.clone().now_or_never(),
                }
            } else {
                stop.clone().now_or_never()
            };
            if matches!(before, Some(Stop::Interrupt | Stop::Closed)) {
                break;
            }
            // Scheduler starvation can skip a whole slot even after the
            // previous round finished on time. Do not run catch-up reads.
            let sample = if before.is_some() || missed || baseline.elapsed() >= due + self.plan.interval() {
                None
            } else {
                match session
                    .watch_queues_until(
                        target.request(),
                        &self.request,
                        deadline.into_std(),
                        stop.clone().map(drop),
                    )
                    .await
                {
                    Ok(sample) => Some(sample),
                    Err(_) => return Some(Status::Failed),
                }
            };
            if let Some(first) = sample.as_ref().filter(|_| index == 0) {
                baseline = Instant::from_std(first.started_at);
            }
            let terminal = sample.as_ref().and_then(stop_after);
            let stopped = stop.clone().now_or_never();
            if matches!(stopped, Some(Stop::Closed)) {
                break;
            }
            let Some(event) = window.push(index, due, baseline, sample) else {
                return Some(Status::Failed);
            };
            if observer.streaming() {
                let Some(record) = window.event(&event) else {
                    return Some(Status::Failed);
                };
                if !observer.emit(record).await {
                    window.output_failed();
                    return Some(Status::Failed);
                }
            }
            if stopped.is_some() || terminal.is_some() {
                return terminal;
            }
        }
        None
    }
}

fn stop_after(sample: &QueueSample) -> Option<Status> {
    if sample.state == SampleState::Failed
        && sample.failure_count == sample.failures.len()
        && !sample.failures.is_empty()
        && sample
            .failures
            .iter()
            .all(|e| matches!(e.kind, SampleFailureKind::Timeout | SampleFailureKind::Unavailable))
    {
        return None;
    }
    terminal_status(sample)
}
