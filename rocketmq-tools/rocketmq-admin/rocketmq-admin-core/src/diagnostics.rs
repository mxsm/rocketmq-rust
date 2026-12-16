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

//! Read-only diagnostics for existing, named Admin contexts. The command
//! owner supplies cancellation and may consume watch rounds as they arrive.
//! Session startup and shutdown always finish inside the client task group.
mod diagnose;
mod doctor;
mod lag;
mod report;
mod schedule;
mod stop;
mod target;
#[cfg(test)]
mod tests;
mod watch;

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use futures::FutureExt;
use tokio::time::Instant;

use crate::core::consumer_observation::{LagWatchPlan, QueueSampleRequest, MAX_CONSUMER_PROGRESS_ROWS};
use crate::core::AdminResult;
use crate::read_client_adapter::{ClientRuntime, DoctorRequest};

pub use diagnose::{terminal_status, LagPlan};
pub use lag::{decimal, lag_report, LagOutput, Round, Row};
pub use report::{ContextReport, Coverage, Data, DecimalCount, DoctorOutput, Failure, Report, Scope, Setup, Status};
pub use stop::{wait_for_stop, Stop};
pub use target::Target;
pub use watch::{Point, Row as WatchRow, Sample, SampleStatus, WatchEvent, WatchOutput};

fn selection(cluster: &str, group: &str, topic: &str) -> AdminResult<QueueSampleRequest> {
    QueueSampleRequest::try_new(cluster, group, topic, MAX_CONSUMER_PROGRESS_ROWS)
}

/// A validated watch of a single group and business topic.
#[derive(Clone)]
pub struct WatchPlan {
    request: QueueSampleRequest,
    plan: LagWatchPlan,
}

/// A caller may impose a smaller watch limit before constructing the task.
/// The target pins and credential snapshot are supplied independently.
#[derive(Clone)]
pub enum Task {
    Doctor,
    DiagnoseLag(LagPlan),
    WatchLag(WatchPlan),
}

impl Task {
    /// # Errors
    /// Rejects invalid queue selections or intervals outside 1–60 whole seconds.
    pub fn diagnose_lag(cluster: &str, group: &str, topic: &str, interval: Duration) -> AdminResult<Self> {
        LagPlan::try_new(cluster, group, topic, interval).map(Self::DiagnoseLag)
    }

    /// # Errors
    /// Rejects invalid queue selections, intervals outside 1–60 whole seconds,
    /// fewer than two or more than sixty rounds, and windows over ten minutes.
    pub fn watch_lag(cluster: &str, group: &str, topic: &str, rounds: usize, interval: Duration) -> AdminResult<Self> {
        let plan = LagWatchPlan::try_new(rounds, interval)?;
        let request = selection(cluster, group, topic)?;
        Ok(Self::WatchLag(WatchPlan { request, plan }))
    }

    pub fn id(&self) -> &'static str {
        match self {
            Self::Doctor => "doctor",
            Self::DiagnoseLag(_) => "diagnose.lag",
            Self::WatchLag(_) => "watch.lag",
        }
    }

    /// Time allowed for the planned observations. Leave additional time for
    /// SDK startup and cleanup when enforcing a caller-side deadline.
    pub fn timeout(&self) -> Duration {
        match self {
            Self::Doctor => DoctorRequest::CHECK_BUDGET,
            Self::DiagnoseLag(plan) => plan.timeout(),
            Self::WatchLag(plan) => plan.plan.budget(),
        }
    }

    fn interrupted(&self, target: &Target) -> Report {
        match self {
            Self::Doctor => target.preflight(Setup::Cancelled, Status::Cancelled, "checks"),
            Self::DiagnoseLag(_) => Stop::Interrupt.report(),
            Self::WatchLag(_) => Report::failure(Status::Cancelled, "watch"),
        }
    }
}

/// Optional output hooks. A streaming observer acknowledges each slot before
/// the next one can start. Returning false from `emit` stops collection.
pub trait Observer: Send + Sync + 'static {
    fn is_closed(&self) -> bool {
        false
    }

    fn streaming(&self) -> bool {
        false
    }

    fn emit(&self, _event: WatchEvent<'_>) -> impl Future<Output = bool> + Send {
        std::future::ready(true)
    }
}

struct Silent;
impl Observer for Silent {}

impl Target {
    /// Run a read-only task. Cancellation returns the available evidence.
    /// Dropping the wait requests cancellation without dropping an SDK session
    /// mid-startup. Its owner still tracks cleanup through shutdown.
    pub async fn run(&self, runtime: Arc<ClientRuntime>, task: Task, cancel: impl Future<Output = ()>) -> Report {
        self.run_observed(runtime, task, cancel, Silent).await
    }

    /// Run with an acknowledged output hook on the same tracked service.
    pub async fn run_observed(
        &self,
        runtime: Arc<ClientRuntime>,
        task: Task,
        cancel: impl Future<Output = ()>,
        observer: impl Observer,
    ) -> Report {
        let group = runtime.service_context().task_group();
        let token = group.cancellation_token().child_token();
        let _cancel_on_drop = token.clone().drop_guard();
        let signal = token.clone();
        let mut cancel = std::pin::pin!(cancel);
        if cancel.as_mut().now_or_never().is_some() {
            return task.interrupted(self);
        }

        let (tx, rx) = tokio::sync::oneshot::channel();
        let client = runtime.clone();
        let target = self.clone();
        let stream = observer.streaming();
        let service = async move {
            let cancelled = signal.cancelled();
            let report = match task {
                Task::Doctor => target.doctor(client, cancelled).await,
                Task::DiagnoseLag(plan) => {
                    let stop =
                        wait_for_stop(cancelled, Instant::now() + plan.timeout(), || observer.is_closed()).shared();
                    plan.observe_with_capture(&target, client, stop, None, |_, _, _| None::<()>)
                        .await
                        .0
                }
                Task::WatchLag(plan) => plan.execute(&target, client, cancelled, &observer).await,
            };
            let _ = tx.send(report);
        };
        #[cfg(feature = "client-adapter")]
        let service = crate::admin_transport::inherit_verified_tls(service);
        let Ok((_, mut handle)) = group.spawn_service_with_handle("admin-diagnostic", service) else {
            return Report::failure(Status::Failed, "runtime");
        };
        let joined = tokio::select! {
            biased;
            _ = &mut cancel => {
                token.cancel();
                handle.await
            }
            joined = &mut handle => joined,
        };
        if joined.is_ok() {
            if let Ok(report) = rx.await {
                return report;
            }
        }
        // A lost producer cannot attest to how many records were delivered.
        let mut report = Report::failure(Status::Failed, "runtime");
        report.output_closed = stream;
        report
    }
}
