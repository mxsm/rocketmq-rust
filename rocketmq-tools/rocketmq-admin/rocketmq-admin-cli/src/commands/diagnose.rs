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

//! CLI options and the optional local snapshot handoff.
mod pipe;

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use clap::{Args, Subcommand};
use futures::FutureExt;
pub(crate) use rocketmq_admin_core::diagnostics::LagOutput;
use rocketmq_admin_core::diagnostics::{self, LagPlan};
pub(super) use rocketmq_admin_core::diagnostics::{Row, Stop, decimal, terminal_status};
use rocketmq_admin_core::read_client_adapter::ClientRuntime;
use tokio::time::Instant;

use super::context::{ContextArgs, Selected};
use super::snapshot::Save;
use super::task::{Operation, Report, Status};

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
    plan: LagPlan,
    save: Option<Box<Save>>,
}

impl LagTask {
    pub(super) fn prepare(selected: Selected, args: LagArgs) -> Result<Self, (Status, &'static str)> {
        let plan = LagPlan::try_new(
            selected.target.request().cluster(),
            &args.group,
            &args.topic,
            args.interval,
        )
        .map_err(|_| (Status::Invalid, "options"))?;
        if args.save.is_some() && selected.target.references_env(super::snapshot::KEY_ENV) {
            return Err((Status::Invalid, "snapshot_key"));
        }
        let save = args.save.as_deref().map(Save::prepare).transpose()?.map(Box::new);
        Ok(Self { selected, plan, save })
    }

    pub(super) async fn run(
        &self,
        runtime: Arc<ClientRuntime>,
        cancel: impl Future<Output = ()> + Send + 'static,
    ) -> Report {
        // Keep a single stop signal through both sampling and atomic publication.
        let deadline = Instant::now() + self.plan.timeout();
        let stop = wait_for_stop(cancel, deadline).shared();
        let (result, pending) = self
            .plan
            .observe_with_capture(
                &self.selected.diagnostics(),
                runtime.clone(),
                stop.clone(),
                self.save.as_ref().map(|save| &save.mapping),
                |first, latest, routes| self.save.as_ref()?.stage(first, latest, routes),
            )
            .await;
        let mut report = Report::diagnostic(Operation::DiagnoseLag, result);
        if let Some(pending) = pending {
            pending
                .publish(&mut report, runtime.service_context().storage_io(), stop, deadline)
                .await;
        }
        report
    }
}

pub(super) async fn wait_for_stop(cancel: impl Future<Output = ()>, deadline: Instant) -> Stop {
    diagnostics::wait_for_stop(cancel, deadline, output_closed).await
}

pub(super) fn output_closed() -> bool {
    pipe::is_closed()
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
