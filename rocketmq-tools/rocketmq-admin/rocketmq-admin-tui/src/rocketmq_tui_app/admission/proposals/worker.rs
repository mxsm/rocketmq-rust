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

//! The window owns one review worker. The live mutation session stays inside
//! its isolated client runtime until a local decision or withdrawal. Neither
//! the review token nor the commit sender crosses the IPC boundary.
use crate::admin_facade::{
    supervised::{lines, refreshed_lines, ReviewInput},
    TuiAdminFacade,
};
use crate::agent::draft::Draft;
use crate::commands::CommandOutput;
use crate::rocketmq_tui_app::ContainPanic;
use crate::view_model::{CommandResultViewModel, TableMetrics, TableViewModel, TopicUpdateStatus};
use rocketmq_admin_core::client_adapter::services::topic::{TopicUpdateReport, TopicUpdateTracker};
use rocketmq_runtime::TaskKind;

use tokio::sync::oneshot::{self, error::TryRecvError};

type Preview = Result<(Vec<String>, TopicUpdateTracker), &'static str>;
struct Completion {
    report: TopicUpdateReport,
    refresh: Vec<String>,
    output: Option<Box<CommandOutput>>,
}

// The sender is retained exclusively by Worker. No transport call can release
// a preflight, and closing or editing the panel drops the pending decision.
struct ReviewGate {
    preview: oneshot::Sender<Preview>,
    decision: oneshot::Receiver<()>,
}

impl ReviewGate {
    async fn confirmed(self, lines: Vec<String>, tracker: TopicUpdateTracker) -> bool {
        self.preview.send(Ok((lines, tracker))).is_ok() && self.decision.await.is_ok()
    }

    async fn run(mut self, facade: &TuiAdminFacade, draft: Draft) -> Option<Completion> {
        const INVALID: &str = "Check the edited values and selected targets.";
        if draft.command() == "topic.update" {
            let Ok(input) = draft.public().and_then(|p| p.topic_params()) else {
                let _ = self.preview.send(Err(INVALID));
                return None;
            };
            let review = match facade.preflight_topic(&input, self.preview.closed()).await {
                Ok(review) => review,
                Err(error) => {
                    let _ = self.preview.send(Err(error));
                    return None;
                }
            };
            if !self.confirmed(review.lines().to_vec(), review.tracker()).await {
                review.close().await;
                return None;
            }
            let result = review.commit().await;
            return Some(Completion {
                report: result.report,
                refresh: result.refresh,
                output: None,
            });
        }

        let Ok(form) = facade
            .context_scope()
            .ok_or(INVALID)
            .and_then(|scope| draft.resolved(scope))
        else {
            let _ = self.preview.send(Err(INVALID));
            return None;
        };
        let input = match facade.review_input(draft.command(), &form) {
            Ok(input) => input,
            Err(_) => {
                let _ = self.preview.send(Err(INVALID));
                return None;
            }
        };
        match input {
            ReviewInput::Supervised(target, change) => {
                let review = match facade.preflight_change(target, change, self.preview.closed()).await {
                    Ok(review) => review,
                    Err(error) => {
                        let _ = self.preview.send(Err(error));
                        return None;
                    }
                };
                if !self.confirmed(lines(review.targets()), review.tracker()).await {
                    review.close().await;
                    return None;
                }
                let (report, refreshed) = review.commit().await;
                Some(Completion {
                    report,
                    refresh: refreshed_lines(&refreshed),
                    output: None,
                })
            }
            // Never silently downgrade a supervised config patch.
            ReviewInput::Unsupported(_) if draft.command() == "broker.config.update_apply" => {
                let _ = self.preview.send(Err("Unsupported patch. Use the manual broker form."));
                None
            }
            ReviewInput::Direct | ReviewInput::Unsupported(_) => {
                let result = tokio::select! {
                    biased;
                    _=self.preview.closed()=>return None,
                    result=tokio::time::timeout(std::time::Duration::from_secs(30),
                        facade.review_domain(&draft.spec,&form))=>result.unwrap_or(Err("Preflight timed out.")),
                };
                let review = match result {
                    Ok(review) => review,
                    Err(error) => {
                        let _ = self.preview.send(Err(error));
                        return None;
                    }
                };
                if !self.confirmed(review.lines(), review.tracker()).await {
                    review.close().await;
                    return None;
                }
                let (report, output) = review.commit().await;
                Some(Completion {
                    report,
                    refresh: Vec::new(),
                    output: output.map(Box::new),
                })
            }
        }
    }
}

pub(in crate::rocketmq_tui_app) struct Worker {
    pub(super) id: u64,
    params: Draft,
    preview: Option<oneshot::Receiver<Preview>>,
    release: Option<oneshot::Sender<()>>,
    tracker: Option<TopicUpdateTracker>,
    committed: bool,
    done: oneshot::Receiver<(Option<Completion>, bool)>,
}

impl Worker {
    pub(super) fn start(owner: &TuiAdminFacade, id: u64, params: Draft) -> Result<Self, &'static str> {
        const START: &str = "Cannot start preflight.";
        let facade = owner.for_execution(id).map_err(|_| START)?;
        let runtime = facade.client_runtime();
        let (ready, preview) = oneshot::channel();
        let (release, decision) = oneshot::channel();
        let (complete, done) = oneshot::channel();
        let input = params.clone();
        let gate = ReviewGate {
            preview: ready,
            decision,
        };
        let operation = async move { gate.run(&facade, input).await };
        let task = async move {
            let result = ContainPanic::new(operation).await.ok().flatten();
            let healthy = runtime.shutdown().await.is_healthy();
            let _ = complete.send((result, healthy));
        };
        owner
            .client_runtime()
            .service_context()
            .task_group()
            .spawn("admin-proposal-review", TaskKind::Worker, task)
            .map_err(|_| START)?;
        Ok(Self {
            id,
            params,
            preview: Some(preview),
            release: Some(release),
            tracker: None,
            committed: false,
            done,
        })
    }

    pub(super) fn preview(&mut self) -> Option<Result<Vec<String>, &'static str>> {
        let preview = match self.preview.as_mut()?.try_recv() {
            Ok(Ok((rows, tracker))) => {
                self.tracker = Some(tracker);
                Ok(rows)
            }
            Ok(Err(error)) => Err(error),
            Err(TryRecvError::Empty) => return None,
            Err(TryRecvError::Closed) => Err("Preflight stopped. No change was submitted."),
        };
        self.preview = None;
        Some(preview)
    }

    pub(super) fn discard(&mut self) {
        self.preview = None;
        self.release = None;
    }

    pub(super) fn command(&self) -> &'static str {
        self.params.command()
    }

    pub(super) fn matches(&self, id: u64, params: &Draft) -> bool {
        self.id == id && self.params == *params && self.tracker.is_some() && self.release.is_some()
    }

    pub(super) fn commit(&mut self) {
        if let Some(release) = self.release.take() {
            self.committed = true;
            let _ = release.send(());
        }
    }

    pub(super) fn committed(&self) -> bool {
        self.committed
    }

    pub(super) fn cancel(&self) -> Option<TopicUpdateReport> {
        self.tracker.as_ref().and_then(TopicUpdateTracker::cancel)
    }

    pub(super) fn result(&mut self) -> Option<(Option<TopicUpdateReport>, CommandResultViewModel)> {
        let (commit, healthy) = match self.done.try_recv() {
            Ok(output) => output,
            Err(TryRecvError::Empty) => return None,
            Err(TryRecvError::Closed) => (None, false),
        };
        let (report, refresh, output) = match commit {
            Some(commit) => (Some(commit.report), commit.refresh, commit.output),
            None => (
                self.tracker.as_ref().and_then(TopicUpdateTracker::snapshot),
                Vec::new(),
                None,
            ),
        };
        let label = self.params.spec.title;
        let view = if let Some(report) = &report {
            if let Some(local) = output.filter(|_| healthy && report.status() == TopicUpdateStatus::Succeeded) {
                CommandResultViewModel::from_output(label, *local)
            } else {
                CommandResultViewModel::change_report(
                    label,
                    report.clone(),
                    (!healthy).then_some("Local cleanup failed"),
                    refresh,
                )
            }
        } else {
            CommandResultViewModel::Table(TableViewModel {
                title: format!("{label} · unknown"),
                headers: vec!["Target".into(), "Status".into(), "Detail".into()],
                rows: vec![vec![
                    "Local".into(),
                    "unknown".into(),
                    "Query current state before retrying.".into(),
                ]],
                metrics: Some(TableMetrics::TopicUpdate(TopicUpdateStatus::Unknown)),
            })
        };
        Some((report, view))
    }

    pub(in crate::rocketmq_tui_app) async fn shutdown(mut self) {
        self.discard();
        if self.committed {
            self.cancel();
        }
        let _ = self.done.await;
    }
}
