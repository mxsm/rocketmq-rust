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

//! Two read-only snapshots on a single authenticated, pinned session.
mod output;
mod pipe;

use std::future::poll_fn;
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;

use clap::{Args, Subcommand};
use futures::FutureExt;
use futures::future::Shared;
use rocketmq_admin_core::core::consumer_observation::{
    MAX_CONSUMER_PROGRESS_ROWS, QueueSample, QueueSampleRequest, SampleFailureKind, SampleStage, SampleState,
};
use rocketmq_admin_core::read_client_adapter::{ClientRuntime, ReadAdminSession};
use tokio::time::{Instant, sleep_until};

use super::context::{ContextArgs, Selected};
use super::snapshot::{Pending, Save};
use super::task::{Operation, Report, Status};
pub(crate) use output::LagOutput;
pub(super) use output::{Row, decimal, lag_report, record_round};
use std::path::PathBuf;

#[derive(Subcommand)]
pub enum DiagnoseCommands {
    /// Compare two read-only queue samples. No probe messages or offset changes.
    Lag(LagArgs),
}

/// Scope, timing and presentation for a two-sample comparison.
#[derive(Args, Clone)]
pub struct LagArgs {
    #[command(flatten)]
    pub(super) context: ContextArgs,
    /// One consumer group.
    #[arg(long)]
    group: String,
    /// One business topic. This replaces the doctor route topic for this command.
    #[arg(long)]
    topic: String,
    /// Number of snapshots. Only two are supported.
    #[arg(long, default_value = "2", value_parser = ["2"])]
    samples: String,
    /// Minimum start-to-start interval, in whole seconds (1s to 60s).
    #[arg(long, default_value = "10s", value_parser = parse_interval)]
    interval: Duration,
    /// Save one redacted, private snapshot without overwriting PATH. Requires a dedicated mapping key.
    #[arg(long, value_name = "PATH")]
    save: Option<PathBuf>,
}

pub(super) fn parse_interval(value: &str) -> Result<Duration, &'static str> {
    value
        .strip_suffix('s')
        .filter(|part| part.bytes().all(|b| b.is_ascii_digit()))
        .and_then(|part| part.parse::<u64>().ok())
        .filter(|n| (1..=60).contains(n))
        .map(Duration::from_secs)
        .ok_or("expected a whole number of seconds from 1s to 60s")
}

pub(crate) struct LagTask {
    selected: Selected,
    request: QueueSampleRequest,
    interval: Duration,
    save: Option<Box<Save>>,
}

#[derive(Clone, Copy)]
pub(super) enum Stop {
    Interrupt,
    Deadline,
    Closed,
}

impl Stop {
    pub(super) fn status(self) -> Status {
        match self {
            Self::Interrupt => Status::Cancelled,
            Self::Deadline => Status::Timeout,
            Self::Closed => Status::Failed,
        }
    }

    fn report(self) -> Report {
        let mut report = Report::failure(Operation::DiagnoseLag, self.status(), "sample");
        report.output_closed = matches!(self, Self::Closed);
        report
    }
}

impl LagTask {
    pub(super) fn prepare(selected: Selected, args: LagArgs) -> Result<Self, (Status, &'static str)> {
        let request = QueueSampleRequest::try_new(
            selected.target.request().cluster(),
            &args.group,
            &args.topic,
            MAX_CONSUMER_PROGRESS_ROWS,
        )
        .map_err(|_| (Status::Invalid, "options"))?;
        if args.save.is_some() && selected.target.references_env(super::snapshot::KEY_ENV) {
            return Err((Status::Invalid, "snapshot_key"));
        }
        let save = args.save.as_deref().map(Save::prepare).transpose()?.map(Box::new);
        Ok(Self {
            selected,
            request,
            save,
            interval: args.interval,
        })
    }

    pub(super) async fn run(
        &self,
        runtime: Arc<ClientRuntime>,
        cancel: impl Future<Output = ()> + Send + 'static,
    ) -> Report {
        // One signal registration spans startup, both bounded reads, the wait and publication.
        // A shared future caches the winner even when the sampler consumes it.
        let deadline = Instant::now() + self.interval + Duration::from_secs(16);
        let stop = wait_for_stop(cancel, deadline).shared();
        if let Some(reason) = stop.clone().now_or_never() {
            return reason.report();
        }

        let mut open = std::pin::pin!(self.selected.open(runtime.clone()));
        let opened = tokio::select! {
            biased;
            reason = stop.clone() => {
                // Starting the SDK is not cancellation-safe. Finish establishing
                // ownership, then close without sending a sample request.
                if let Ok((mut session, _)) = open.await {
                    session.shutdown().await;
                }
                return reason.report();
            }
            result = &mut open => result,
        };
        let (mut session, _) = match opened {
            Ok(opened) => opened,
            Err((_, status, stage)) => return Report::failure(Operation::DiagnoseLag, status, stage),
        };
        let (mut report, pending) = self.observe(&mut session, stop.clone()).await;
        session.shutdown().await;
        // An RPC timeout can still yield a useful handoff. Only the command
        // stop signal revokes publication while the session drains.
        if let Some(reason) = stop.clone().now_or_never() {
            report.status = reason.status();
            report.output_closed = matches!(reason, Stop::Closed);
        } else if let Some(pending) = pending {
            pending
                .publish(&mut report, runtime.service_context().storage_io(), stop, deadline)
                .await;
        }
        report
    }

    async fn observe(
        &self,
        session: &mut ReadAdminSession,
        stop: Shared<impl Future<Output = Stop>>,
    ) -> (Report, Option<Box<Pending>>) {
        if let Some(reason) = stop.clone().now_or_never() {
            return (reason.report(), None);
        }
        let mut first = None;
        loop {
            let cancelled = stop.clone().map(drop);
            let result = if let Some(save) = &self.save {
                session
                    .sample_queues_for_snapshot(self.selected.target.request(), &self.request, &save.mapping, cancelled)
                    .await
            } else {
                session
                    .sample_queues(self.selected.target.request(), &self.request, cancelled)
                    .await
                    .map(|sample| (sample, None))
            };
            let Ok((sample, route)) = result else {
                return (Report::failure(Operation::DiagnoseLag, Status::Failed, "session"), None);
            };
            let stopped = stop.clone().now_or_never();
            let terminal = stopped.map(Stop::status).or_else(|| terminal_status(&sample));
            if terminal.is_some() || first.is_some() {
                let mut report = self.report(first.as_ref().map(|(s, _)| s), &sample, terminal);
                let pending = match (&self.save, first, stopped) {
                    (Some(save), Some((previous, first_route)), None) => {
                        save.stage(&previous, &sample, [first_route, route])
                    }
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
                let mut report = self.report(None, &sample, Some(reason.status()));
                report.output_closed = matches!(reason, Stop::Closed);
                return (report, None);
            }
            first = Some((sample, route));
        }
    }
}

// The sampler polls cancellation before each RPC. Check all three conditions
// on every poll, including polls driven by an immediately available reply.
// The timer only wakes an idle task while it is awaiting a reply or interval.
pub(super) async fn wait_for_stop(cancel: impl Future<Output = ()>, deadline: Instant) -> Stop {
    let mut cancel = std::pin::pin!(cancel);
    loop {
        let next = deadline.min(Instant::now() + Duration::from_millis(50));
        let mut wake = std::pin::pin!(sleep_until(next));
        let reason = poll_fn(|cx| {
            if cancel.as_mut().poll(cx).is_ready() {
                Poll::Ready(Some(Stop::Interrupt))
            } else if Instant::now() >= deadline {
                Poll::Ready(Some(Stop::Deadline))
            } else if pipe::is_closed() {
                Poll::Ready(Some(Stop::Closed))
            } else {
                wake.as_mut().poll(cx).map(|()| None)
            }
        })
        .await;
        if let Some(reason) = reason {
            return reason;
        }
    }
}

pub(super) fn output_closed() -> bool {
    pipe::is_closed()
}

pub(super) fn terminal_status(sample: &QueueSample) -> Option<Status> {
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

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn deadline_is_checked_even_before_the_timer_wakes_and_interrupt_is_fused() {
        let due = Instant::now();
        let deadline = wait_for_stop(std::future::pending(), due).shared();
        let interrupt = wait_for_stop(async {}, due).shared();
        for _ in 0..2 {
            assert!(matches!(deadline.clone().now_or_never(), Some(Stop::Deadline)));
            assert!(matches!(interrupt.clone().now_or_never(), Some(Stop::Interrupt)));
        }
    }
}
