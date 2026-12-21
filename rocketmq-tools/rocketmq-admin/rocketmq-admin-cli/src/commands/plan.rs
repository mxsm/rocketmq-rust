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

//! CLI options and optional local publication of an eligible review.
use std::path::PathBuf;
use std::sync::Arc;

use chrono::Utc;
use clap::{Args, Subcommand};
use futures::FutureExt;
pub(crate) use rocketmq_admin_core::diagnostics::PlanOutput;
use rocketmq_admin_core::diagnostics::{OffsetPlan, SavedReview};
use rocketmq_admin_core::read_client_adapter::ClientRuntime;
use tokio::time::Instant;

use super::context::{ContextArgs, Selected};
use super::diagnose::{Stop, wait_for_stop};
use super::snapshot::{Destination, SaveFailure, guarded_save};
use super::task::{Data, Operation, Report, Status};

#[derive(Subcommand)]
pub enum PlanCommands {
    /// Preview a rewind for every readable queue. No remote writes or approval.
    Offset(PlanOffsetArgs),
}

#[derive(Args, Clone)]
pub struct PlanOffsetArgs {
    #[command(flatten)]
    pub(super) context: ContextArgs,
    /// Exact business topic. Its full readable route must match the pinned masters.
    #[arg(long)]
    topic: String,
    /// Existing consumer group. A real committed position is required on every queue.
    #[arg(long)]
    group: String,
    /// RFC 3339 time with Z or a numeric UTC offset, to millisecond precision.
    #[arg(long, value_name = "TIMESTAMP")]
    rewind_to: String,
    /// Optional extra check. Must match the context's required expected_cluster.
    #[arg(long)]
    expected_cluster: Option<String>,
    /// Save an eligible five-minute review to a new private file. Never overwrite.
    #[arg(long, value_name = "PATH")]
    save: Option<PathBuf>,
}

pub(crate) struct PlanTask {
    selected: Selected,
    plan: OffsetPlan,
    save: Option<Arc<Destination>>,
}

impl PlanTask {
    pub(super) fn prepare(selected: Selected, args: PlanOffsetArgs) -> Result<Self, (Status, &'static str)> {
        let cluster = selected.target.request().cluster();
        if args.expected_cluster.as_deref().is_some_and(|v| v != cluster) {
            return Err((Status::Invalid, "expected_cluster"));
        }
        let plan = OffsetPlan::try_new(cluster, &args.group, &args.topic, &args.rewind_to)
            .map_err(|error| (Status::Invalid, error.field().unwrap_or("options")))?;
        let save = args
            .save
            .as_deref()
            .map(Destination::prepare)
            .transpose()
            .map_err(|_| (Status::Failed, "review_save"))?
            .map(Arc::new);
        Ok(Self { selected, plan, save })
    }

    pub(super) async fn run(
        &self,
        runtime: Arc<ClientRuntime>,
        cancel: impl Future<Output = ()> + Send + 'static,
    ) -> Report {
        // One stop signal covers the reads, shutdown and publication.
        let deadline = Instant::now() + self.plan.timeout();
        let stop = wait_for_stop(cancel, deadline).shared();
        let (result, review) = self
            .plan
            .observe_with_capture(
                &self.selected.diagnostics(),
                runtime.clone(),
                stop.clone(),
                |preview, output| {
                    self.save
                        .as_ref()
                        .map(|_| {
                            preview.review(
                                self.selected.target.name(),
                                &output.rewind_to,
                                &output.utc,
                                Utc::now().timestamp_millis(),
                            )
                        })
                        .transpose()
                },
            )
            .await;
        let mut report = Report::diagnostic(Operation::PlanOffset, result);
        let Data::Plan(output) = &mut report.data else {
            return report;
        };
        if let (Some(dest), Some(review)) = (self.save.clone(), review) {
            let digest = review.digest;
            let expires = review.expires;
            let result = guarded_save(runtime.service_context().storage_io(), stop, deadline, move |stopped| {
                dest.save(&review.bytes, stopped).ok()?;
                Some(review.id)
            })
            .await;
            match result {
                Ok(id) => {
                    output.saved_review = Some(SavedReview {
                        review_id: id,
                        digest,
                        expires_at_millis: expires.to_string(),
                    })
                }
                Err(SaveFailure::Stopped(reason)) => {
                    let mut report = Report::failure(Operation::PlanOffset, reason.status(), "stop");
                    report.output_closed = matches!(reason, Stop::Closed);
                    return report;
                }
                Err(SaveFailure::Io) => {
                    report.status = Status::Failed;
                    report.record("task", "review_save", false);
                }
            }
        } else if self.save.is_some() && !output.eligible {
            report.warnings.push("review_not_saved");
        }
        report
    }
}
