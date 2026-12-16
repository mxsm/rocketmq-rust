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

//! A finite series of non-overlapping, read-only observations.
mod output;
use std::sync::Arc;
use std::time::Duration;

use clap::{Args, Subcommand, ValueEnum};
use futures::FutureExt;
use futures::future::Shared;
use rocketmq_admin_core::core::consumer_observation::{
    LagWatchPlan, MAX_CONSUMER_PROGRESS_ROWS, QueueSample, QueueSampleRequest, SampleFailureKind, SampleState,
};
use rocketmq_admin_core::read_client_adapter::{ClientRuntime, ReadAdminSession};
use tokio::time::{Instant, sleep_until};

use super::context::{ContextSelection, Selected};
use super::diagnose::{Stop, parse_interval, terminal_status, wait_for_stop};
use super::task::{Format, Operation, Report, Status, TaskOutput};
use output::Window;
pub(crate) use output::{SampleStatus, WatchOutput};

#[derive(Subcommand)]
pub enum WatchCommands {
    /// Monitor one group and business topic using a finite series of read-only samples.
    Lag(WatchLagArgs),
}

#[derive(Args, Clone)]
pub struct WatchLagArgs {
    #[command(flatten)]
    pub(super) context: ContextSelection,
    /// One consumer group.
    #[arg(long)]
    group: String,
    /// One business topic, independent of the doctor route topic.
    #[arg(long)]
    topic: String,
    /// Number of planned rounds (2 to 60). Missed slots are not retried.
    #[arg(long, default_value = "6", value_parser = clap::value_parser!(u8).range(2..=60))]
    rounds: u8,
    /// Start-to-start spacing (1s to 60s). The last start plus 8s must fit in 600s.
    #[arg(long, default_value = "10s", value_parser = parse_interval)]
    interval: Duration,
    /// Show a table, one JSON document or flushed NDJSON rounds and one summary.
    #[arg(long, value_enum, default_value = "table")]
    output: WatchFormat,
    /// Show per-round timing, coverage and comparison gaps in the table.
    #[arg(long)]
    why: bool,
}

#[derive(Clone, Copy, ValueEnum, PartialEq)]
enum WatchFormat {
    Table,
    Json,
    Ndjson,
}

impl WatchLagArgs {
    pub(super) fn options(&self) -> TaskOutput {
        let output = match self.output {
            WatchFormat::Table => Format::Table,
            WatchFormat::Json => Format::Json,
            WatchFormat::Ndjson => Format::Ndjson,
        };
        TaskOutput { output, why: self.why }
    }
}

pub(crate) struct WatchTask {
    selected: Selected,
    request: QueueSampleRequest,
    plan: LagWatchPlan,
    stream: bool,
}

impl WatchTask {
    pub(super) fn prepare(selected: Selected, args: WatchLagArgs) -> Option<Arc<Self>> {
        let plan = LagWatchPlan::try_new(usize::from(args.rounds), args.interval).ok()?;
        let request = QueueSampleRequest::try_new(
            selected.target.request().cluster(),
            &args.group,
            &args.topic,
            MAX_CONSUMER_PROGRESS_ROWS,
        )
        .ok()?;
        Some(Arc::new(Self {
            selected,
            request,
            plan,
            stream: args.output == WatchFormat::Ndjson,
        }))
    }

    pub(super) async fn run(self: &Arc<Self>, runtime: Arc<ClientRuntime>, cancel: impl Future<Output = ()>) -> Report {
        // A single tracked service owns the session. Dropping an embedded caller
        // cancels only this watch. Its owner still tracks cleanup to completion.
        let group = runtime.service_context().task_group();
        let token = group.cancellation_token().child_token();
        let _cancel_on_drop = token.clone().drop_guard();
        let signal = token.clone();
        let mut cancel = std::pin::pin!(cancel);
        if cancel.as_mut().now_or_never().is_some() {
            return Report::failure(Operation::WatchLag, Status::Cancelled, "watch");
        }
        let (tx, rx) = tokio::sync::oneshot::channel();
        let task = self.clone();
        let client = runtime.clone();
        let Ok((_, mut handle)) = group.spawn_service_with_handle("admin-lag-watch", async move {
            let report = task.execute(client, signal.cancelled()).await;
            let _ = tx.send(report);
        }) else {
            return Report::failure(Operation::WatchLag, Status::Failed, "runtime");
        };
        let joined = tokio::select! {
            biased;
            _ = &mut cancel => {
                token.cancel();
                handle.await
            }
            joined = &mut handle => joined,
        };
        if joined.is_ok()
            && let Ok(report) = rx.await
        {
            return report;
        }
        // A lost producer cannot attest to how many records were delivered.
        let mut report = Report::failure(Operation::WatchLag, Status::Failed, "runtime");
        report.output_closed = self.stream;
        report
    }

    async fn execute(&self, runtime: Arc<ClientRuntime>, cancel: impl Future<Output = ()>) -> Report {
        let deadline = Instant::now() + self.plan.budget();
        let stop = wait_for_stop(cancel, deadline).shared();
        let mut window = Window::new(self);
        if let Some(reason) = stop.clone().now_or_never() {
            return window.finish(Some(reason), None);
        }
        // Always finish startup and take ownership before checking for a stop.
        let (mut session, _) = match self.selected.open(runtime.clone()).await {
            Ok(opened) => opened,
            Err((_, status, stage)) => return Report::failure(Operation::WatchLag, status, stage),
        };
        let terminal = self.collect(&runtime, &mut session, &mut window, &stop, deadline).await;
        session.shutdown().await;
        window.finish(stop.clone().now_or_never(), terminal)
    }

    async fn collect(
        &self,
        runtime: &ClientRuntime,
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
                        self.selected.target.request(),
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
            if index == 0
                && let Some(first) = &sample
            {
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
            if self.stream && window.emit(runtime, event).await.is_err() {
                window.output_failed();
                return Some(Status::Failed);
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
