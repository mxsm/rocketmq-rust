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

//! Masked evidence for an inspection. An explicit selection can request
//! additional reads inside the original session and deadline.
use std::future::Future;
use std::sync::Arc;

use chrono::{DateTime, SecondsFormat};
use futures::future::Shared;
use futures::FutureExt;
use serde::Serialize;

use super::{decimal, Data, Failure, Observer, Report, Status, Stop, Target};
use crate::core::consumer_observation::SampleFailureKind as Kind;
use crate::core::AdminResult;
use crate::read_client_adapter::inspect::{
    Candidate, Choice, Commit, Inspection, InspectionRequest, Lookup, Subscription, Trace,
};
use crate::read_client_adapter::{ClientRuntime, DoctorRequest};

/// Bind the lookup, including any physical ID, to the exact selection that
/// authorized it. Neither identifiers nor message bodies appear in the report.
pub struct MessageInspection {
    pins: DoctorRequest,
    request: InspectionRequest,
}

impl MessageInspection {
    pub(super) fn try_new(
        pins: &DoctorRequest,
        topic: &str,
        lookup: Lookup,
        group: Option<String>,
        since: std::time::Duration,
    ) -> AdminResult<Self> {
        Ok(Self {
            request: InspectionRequest::try_new(pins, topic, lookup, group, since)?,
            pins: pins.clone(),
        })
    }

    pub(super) async fn execute(
        &self,
        target: &Target,
        runtime: Arc<ClientRuntime>,
        stop: Shared<impl Future<Output = Stop>>,
        observer: &impl Observer,
    ) -> Report {
        let pins = target.request();
        if pins.cluster() != self.pins.cluster()
            || pins.nameserver() != self.pins.nameserver()
            || pins.topic() != self.pins.topic()
            || pins.pins() != self.pins.pins()
        {
            return Report::failure(Status::Invalid, "options");
        }
        let mut session = match target.open_until(runtime, &stop, "setup").await {
            Ok(session) => session,
            Err(report) => return *report,
        };
        let evidence = session
            .inspect_message(
                pins,
                &self.request,
                |rows| observer.choose(CandidateOutput::list(rows)),
                stop.clone().map(drop),
            )
            .await;
        session.shutdown().await;
        let mut report = match evidence {
            Ok(result) => report(target.name(), &self.request, result),
            Err(_) => Report::failure(Status::Failed, "session"),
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

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct MessageOutput {
    pub since_seconds: u64,
    pub candidates: Vec<CandidateOutput>,
    pub selected: Option<usize>,
    pub lookup_truncated: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub progress: Option<Progress>,
    pub trace: Option<&'static str>,
    pub trace_records: usize,
    pub trace_truncated: bool,
    pub business_result: &'static str,
    #[serde(skip)]
    pub prompted: bool,
}

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CandidateOutput {
    pub number: usize,
    pub label: String,
    pub broker: String,
    pub queue: i32,
    pub offset: String,
    pub stored_at: String,
}

impl CandidateOutput {
    fn list(rows: Vec<Candidate>) -> Vec<Self> {
        rows.into_iter()
            .enumerate()
            .map(|(i, m)| Self {
                number: i + 1,
                label: format!("msg-{:02}", i + 1),
                broker: m.broker,
                queue: m.queue,
                offset: m.offset.to_string(),
                stored_at: DateTime::from_timestamp_millis(m.stored_at_ms)
                    .map(|t| t.to_rfc3339_opts(SecondsFormat::Millis, true))
                    .unwrap_or_default(),
            })
            .collect()
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Progress {
    #[serde(serialize_with = "decimal")]
    pub committed_offset: Option<u64>,
    pub commit: &'static str,
    #[serde(serialize_with = "decimal")]
    pub gap: Option<u64>,
    pub passed: Option<bool>,
    pub subscription: &'static str,
}

impl Progress {
    fn new(commit: Commit, subscription: Subscription, offset: u64) -> Self {
        let (state, recorded) = match commit {
            Commit::Recorded(n) => ("recorded", Some(n)),
            Commit::Unknown => ("unknown", None),
            Commit::Uncommitted => ("uncommitted", None),
        };
        Self {
            committed_offset: recorded,
            commit: state,
            gap: recorded.and_then(|n| offset.checked_sub(n)),
            passed: recorded.map(|n| n > offset),
            subscription: match subscription {
                Subscription::Listed => "listed",
                Subscription::NotListed => "not_listed",
                Subscription::Offline => "offline",
                Subscription::Unknown => "unknown",
            },
        }
    }
}

fn status(r: &Inspection) -> Status {
    if r.failures.iter().any(|f| f.kind == Kind::Denied) {
        return Status::Denied;
    }
    if r.failures.iter().any(|f| f.kind == Kind::Cancelled) {
        return Status::Cancelled;
    }
    match r.choice {
        Some(Choice::Invalid) => return Status::Invalid,
        Some(Choice::Cancelled) => return Status::Cancelled,
        Some(Choice::InputFailed | Choice::OutputClosed) => return Status::Failed,
        Some(Choice::Select(_) | Choice::ListOnly) | None => {}
    }
    if r.missing {
        return Status::NotFound;
    }
    if r.failure_count > 0 && r.observed == 0 {
        return if r.failures.len() == r.failure_count && r.failures.iter().all(|f| f.kind == Kind::Timeout) {
            Status::Timeout
        } else {
            Status::Failed
        };
    }
    if r.failure_count > 0 || r.truncated || r.trace_truncated {
        Status::Partial
    } else {
        Status::Complete
    }
}

fn report(context: &str, request: &InspectionRequest, r: Inspection) -> Report {
    let status = status(&r);
    let selected = if let Some(Choice::Select(n)) = r.choice {
        Some(n)
    } else {
        None
    };
    let progress = selected.and_then(|n| {
        Some(Progress::new(
            r.commit?,
            r.subscription?,
            r.candidates.get(n.checked_sub(1)?)?.offset,
        ))
    });
    let prompted = r.candidates.len() > 1 && !matches!(r.choice, None | Some(Choice::ListOnly));
    let message = MessageOutput {
        since_seconds: request.since_seconds(),
        candidates: CandidateOutput::list(r.candidates),
        selected,
        lookup_truncated: r.truncated,
        progress,
        trace: r.trace.map(|t| match t {
            Trace::NoProducerId => "no_producer_id",
            Trace::AmbiguousId => "ambiguous_id",
            Trace::NoTopic => "topic_missing",
            Trace::NoGroup => "no_group",
            Trace::NoMatch => "not_found",
            Trace::ConsumptionObserved => "consumption_observed",
            Trace::Unknown => "unknown",
        }),
        trace_records: r.trace_records,
        trace_truncated: r.trace_truncated,
        business_result: "unknown",
        prompted,
    };
    let mut report = Report::new(status, Data::Message(Box::new(message)));
    report.output_closed = matches!(r.choice, Some(Choice::OutputClosed));
    report.scope.context = Some(context.to_owned());
    report.scope.topic = Some(request.topic().to_owned());
    report.scope.group = request.group().map(str::to_owned);
    report.coverage.expected_sources = r.expected;
    report.coverage.observed_sources = r.expected.map(|_| r.observed);
    report.coverage.truncated = r.truncated || r.trace_truncated;
    if r.truncated {
        report.warnings.push("lookup_truncated");
    }
    if r.trace_truncated {
        report.warnings.push("trace_truncated");
    }
    if r.failure_count > r.failures.len() {
        report.warnings.push("failure_details_truncated");
    }
    for failure in r.failures {
        let reason = match failure.kind {
            Kind::Denied => "permission_denied",
            Kind::Mismatch => "identity_mismatch",
            Kind::Timeout => "source_timeout",
            Kind::Unavailable => "source_unavailable",
            Kind::Cancelled => "cancelled",
            Kind::MissingRoute => "topic_not_found",
            Kind::StaticTopic => "static_topic",
            Kind::GroupMissing => "group_missing",
            Kind::Unsupported => "unsupported",
            Kind::RowLimit => "response_limit",
            Kind::InvalidOffset => "invalid_offset",
            Kind::Malformed
            | Kind::OutsideRetryRoute
            | Kind::Uncommitted
            | Kind::OffsetChanged
            | Kind::VerificationLimit => "invalid_response",
        };
        if !report.warnings.contains(&reason) {
            report.warnings.push(reason);
        }
        report.failures.push(Failure {
            target: failure.target,
            stage: failure.stage,
            retryable: matches!(failure.kind, Kind::Timeout | Kind::Unavailable),
            display_reason: Some(reason),
        });
    }
    report
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn only_a_strictly_later_commit_passes_the_selected_message() {
        let a = Progress::new(Commit::Recorded(11800), Subscription::Offline, 11963);
        assert_eq!((a.gap, a.passed), (Some(163), Some(false)));
        let b = Progress::new(Commit::Recorded(3240), Subscription::Listed, 3201);
        assert_eq!((b.gap, b.passed), (None, Some(true)));
        let same = Progress::new(Commit::Recorded(0), Subscription::Listed, 0);
        assert_eq!((same.gap, same.passed), (Some(0), Some(false)));
        let missing = Progress::new(Commit::Uncommitted, Subscription::Unknown, 99);
        assert_eq!((missing.gap, missing.passed), (None, None));
    }
}
