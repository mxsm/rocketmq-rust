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

//! A single read-only session owns discovery, selection and evidence.
mod output;
mod picker;

use std::io::IsTerminal;
use std::sync::Arc;
use std::time::Duration;

use clap::{ArgGroup, Args, Subcommand};
use futures::FutureExt;
use rocketmq_admin_core::read_client_adapter::{
    ClientRuntime,
    inspect::{Choice, InspectionRequest, Lookup},
};
use tokio::time::Instant;

use super::context::{ContextArgs, Selected};
use super::diagnose::{Stop, wait_for_stop};
use super::task::{Format, Operation, Report, Status};
pub(crate) use output::{CandidateOutput, MessageOutput};

#[derive(Subcommand)]
pub enum InspectCommands {
    /// Find masked stored messages. Multiple matches require a terminal selection for follow-up reads.
    Message(InspectArgs),
}

#[derive(Args, Clone)]
#[command(group(ArgGroup::new("identifier").required(true).multiple(false).args(["key","unique_id","physical_id"])))]
pub struct InspectArgs {
    #[command(flatten)]
    pub(super) context: ContextArgs,
    /// Exact business topic to verify against the stored record.
    #[arg(long)]
    topic: String,
    /// A single business key (KEYS). Never interpreted as a message ID.
    #[arg(long)]
    key: Option<String>,
    /// Producer-assigned unique ID (UNIQ_KEY).
    #[arg(long)]
    unique_id: Option<String>,
    /// Hexadecimal physical message ID for a pinned master.
    #[arg(long)]
    physical_id: Option<String>,
    /// Show the selected queue's commit and current subscription for this group.
    #[arg(long)]
    group: Option<String>,
    /// Storage-time window in whole seconds, minutes or hours, from 1s to 24h.
    #[arg(long,default_value="30m",value_parser=window)]
    since: Duration,
}

fn window(s: &str) -> Result<Duration, &'static str> {
    let invalid = "expected a storage window from 1s to 24h";
    let (digits, scale) = if let Some(n) = s.strip_suffix('s') {
        (n, 1)
    } else if let Some(n) = s.strip_suffix('m') {
        (n, 60)
    } else if let Some(n) = s.strip_suffix('h') {
        (n, 3600)
    } else {
        return Err(invalid);
    };
    if !digits.bytes().all(|b| b.is_ascii_digit()) {
        return Err(invalid);
    }
    digits
        .parse::<u64>()
        .ok()
        .and_then(|n| n.checked_mul(scale))
        .filter(|n| (1..=86400).contains(n))
        .map(Duration::from_secs)
        .ok_or(invalid)
}

pub(crate) struct InspectTask {
    selected: Selected,
    request: InspectionRequest,
    table: bool,
}

impl InspectTask {
    pub(super) fn prepare(selected: Selected, args: InspectArgs) -> Option<Self> {
        let lookup = match (args.key, args.unique_id, args.physical_id) {
            (Some(key), None, None) => Lookup::Key(key),
            (None, Some(id), None) => Lookup::UniqueId(id),
            (None, None, Some(id)) => Lookup::PhysicalId(id),
            _ => return None,
        };
        let request =
            InspectionRequest::try_new(selected.target.request(), &args.topic, lookup, args.group, args.since).ok()?;
        Some(Self {
            selected,
            request,
            table: args.context.output.output == Format::Table,
        })
    }

    pub(super) async fn run(
        &self,
        runtime: Arc<ClientRuntime>,
        cancel: impl Future<Output = ()> + Send + 'static,
    ) -> Report {
        let stop = wait_for_stop(cancel, Instant::now() + Duration::from_secs(60)).shared();
        let stopped = |reason: Stop| {
            let mut report = Report::failure(Operation::InspectMessage, reason.status(), "setup");
            report.output_closed = matches!(reason, Stop::Closed);
            report
        };
        if let Some(reason) = stop.clone().now_or_never() {
            return stopped(reason);
        }
        let mut open = std::pin::pin!(self.selected.open(runtime.clone()));
        let mut session = tokio::select! {
            biased;
            reason = stop.clone() => {
                // SDK startup is not cancellation safe; finish taking ownership before shutdown.
                if let Ok((mut session, _)) = open.await {
                    session.shutdown().await;
                }
                return stopped(reason);
            }
            result = &mut open => match result {
                Ok((session, _)) => session,
                Err((_,status,stage)) => return Report::failure(Operation::InspectMessage,status,stage),
            }
        };
        let interactive = self.table && std::io::stdin().is_terminal() && std::io::stdout().is_terminal();
        let evidence = session
            .inspect_message(
                self.selected.target.request(),
                &self.request,
                |rows| async {
                    if interactive {
                        picker::choose(&runtime, rows, self.request.since_seconds()).await
                    } else {
                        Choice::ListOnly
                    }
                },
                stop.clone().map(drop),
            )
            .await;
        session.shutdown().await;
        let mut report = match evidence {
            Ok(result) => output::report(&self.selected, &self.request, result),
            Err(_) => Report::failure(Operation::InspectMessage, Status::Failed, "session"),
        };
        if let Some(reason) = stop.now_or_never() {
            report.status = reason.status();
            report.output_closed |= matches!(reason, Stop::Closed);
            if matches!(reason, Stop::Deadline) {
                report.warnings.retain(|warning| *warning != "cancelled");
                report.warnings.push("deadline");
                for detail in &mut report.failures {
                    if detail.display_reason == Some("cancelled") {
                        detail.display_reason = Some("deadline");
                    }
                }
            }
        }
        report
    }
}
