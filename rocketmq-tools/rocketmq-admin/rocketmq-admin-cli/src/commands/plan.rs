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

//! A plan observes the same committed table used by conditional reset.
//! It does not start a mutation session or accept any form of approval.
mod output;
pub(crate) use output::PlanOutput;

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, SecondsFormat, Utc};
use clap::{Args, Subcommand};
use futures::FutureExt;
use regex::Regex;
use rocketmq_admin_core::core::supervised_mutation::OffsetResetPreviewRequest;
use rocketmq_admin_core::read_client_adapter::ClientRuntime;
use rocketmq_admin_core::read_client_adapter::offset_plan::validate_rewind_scope;
use tokio::time::Instant;

use super::context::{ContextArgs, Selected};
use super::diagnose::{Stop, wait_for_stop};
use super::snapshot::{Destination, SaveFailure, guarded_save};
use super::task::{Operation, Report, Status};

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

fn parse_time(text: &str) -> Option<(i64, String)> {
    // chrono also accepts a space, leap seconds and precision beyond the
    // wire millisecond. Reject those and RFC 3339's unknown -00:00 zone.
    let grammar = Regex::new(
        r"^[0-9]{4}-[0-9]{2}-[0-9]{2}[Tt][0-9]{2}:[0-9]{2}:[0-5][0-9](?:\.[0-9]{1,3})?(?:[Zz]|[+-][0-9]{2}:[0-9]{2})$",
    )
    .ok()?;
    if text.len() > 29 || text.ends_with("-00:00") || !grammar.is_match(text) {
        return None;
    }
    let instant = DateTime::parse_from_rfc3339(text).ok()?.with_timezone(&Utc);
    let ms = instant.timestamp_millis();
    let utc = instant.to_rfc3339_opts(SecondsFormat::Millis, true);
    (ms >= 0 && utc.len() == 24).then_some((ms, utc))
}

pub(crate) struct PlanTask {
    selected: Selected,
    request: OffsetResetPreviewRequest,
    original: String,
    utc: String,
    save: Option<Arc<Destination>>,
}

impl PlanTask {
    pub(super) fn prepare(selected: Selected, args: PlanOffsetArgs) -> Result<Self, (Status, &'static str)> {
        let cluster = selected.target.request().cluster();
        if args.expected_cluster.as_deref().is_some_and(|v| v != cluster) {
            return Err((Status::Invalid, "expected_cluster"));
        }
        validate_rewind_scope(cluster, &args.group, &args.topic).map_err(|_| (Status::Invalid, "options"))?;
        let (timestamp, utc) = parse_time(&args.rewind_to).ok_or((Status::Invalid, "rewind_time"))?;
        let save = args
            .save
            .as_deref()
            .map(Destination::prepare)
            .transpose()
            .map_err(|_| (Status::Failed, "review_save"))?
            .map(Arc::new);
        let request = OffsetResetPreviewRequest {
            cluster: cluster.to_owned(),
            consumer_group: args.group,
            topic: args.topic,
            timestamp,
            force: false,
        };
        Ok(Self {
            selected,
            request,
            original: args.rewind_to,
            utc,
            save,
        })
    }

    pub(super) async fn run(
        &self,
        runtime: Arc<ClientRuntime>,
        cancel: impl Future<Output = ()> + Send + 'static,
    ) -> Report {
        let deadline = Instant::now() + Duration::from_secs(60);
        let stop = wait_for_stop(cancel, deadline).shared();
        let stopped = |reason: Stop| {
            let mut report = Report::failure(Operation::PlanOffset, reason.status(), "stop");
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
                // Finish taking ownership of in-progress SDK startup before closing.
                if let Ok((mut session, _)) = open.await {
                    session.shutdown().await;
                }
                return stopped(reason);
            }
            opened = &mut open => match opened {
                Ok((session, _)) => session,
                Err((_, status, stage)) => return Report::failure(Operation::PlanOffset, status, stage),
            }
        };
        let result = session
            .preview_rewind(self.selected.target.request(), &self.request, stop.clone().map(drop))
            .await;
        session.shutdown().await;
        if let Some(reason) = stop.clone().now_or_never() {
            return stopped(reason);
        }
        let preview = match result {
            Ok(preview) => preview,
            Err(error) => return output::failure(error),
        };
        let mut report = output::report(self, &preview);
        if let Some(dest) = self.save.clone().filter(|_| preview.eligible()) {
            let review = match preview.review(
                self.selected.target.name(),
                &self.original,
                &self.utc,
                Utc::now().timestamp_millis(),
            ) {
                Ok(review) => review,
                Err(error) => return output::failure(error),
            };
            let digest = review.digest;
            let expires = review.expires;
            let result = guarded_save(runtime.service_context().storage_io(), stop, deadline, move |stopped| {
                dest.save(&review.bytes, stopped).ok()?;
                Some(review.id)
            })
            .await;
            match result {
                Ok(id) => output::saved(&mut report, id, digest, expires),
                Err(SaveFailure::Stopped(reason)) => return stopped(reason),
                Err(SaveFailure::Io) => {
                    report.status = Status::Failed;
                    report.record("task", "review_save", false);
                }
            }
        } else if let Some(reason) = stop.now_or_never() {
            return stopped(reason);
        }
        report
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn rewind_instant_requires_a_known_zone_and_exact_milliseconds() {
        let expected = Some((1797040800000, "2026-12-12T02:00:00.000Z".to_owned()));
        assert_eq!(parse_time("2026-12-12T10:00:00+08:00"), expected);
        assert_eq!(parse_time("2026-12-12T02:00:00Z"), expected);
        assert_eq!(parse_time("2026-12-11T21:00:00.123-05:00").unwrap().0, 1797040800123);
        for invalid in [
            "now",
            "1797040800000",
            "2026-12-12T10:00:00",
            "2026-12-12T10:00:00-00:00",
            "2026-12-12 10:00:00Z",
            "2026-12-12T02:00:00.0001Z",
            "2026-12-12T02:00:60Z",
            "2026-02-30T10:00:00Z",
            "1969-12-31T23:59:59Z",
            "2026-12-12T02:00:00Z\n",
        ] {
            assert!(parse_time(invalid).is_none());
        }
    }
}
