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
use crate::admin_facade::{proposal::TopicCommit, TuiAdminFacade};
use crate::rocketmq_tui_app::ContainPanic;
use crate::view_model::{CommandResultViewModel, TableMetrics, TableViewModel, TopicUpdateStatus};
use rocketmq_admin_core::client_adapter::services::topic::{TopicUpdateReport, TopicUpdateTracker};
use rocketmq_runtime::TaskKind;
use rocketmq_tui_protocol::TopicProposalParams;
use tokio::sync::oneshot::{self, error::TryRecvError};

type Preview = Result<(Vec<String>, TopicUpdateTracker), &'static str>;
type Completion = (Option<TopicCommit>, bool);

pub(in crate::rocketmq_tui_app) struct Worker {
    pub(super) id: u64,
    params: TopicProposalParams,
    preview: Option<oneshot::Receiver<Preview>>,
    release: Option<oneshot::Sender<()>>,
    tracker: Option<TopicUpdateTracker>,
    committed: bool,
    done: oneshot::Receiver<Completion>,
}

impl Worker {
    pub(super) fn start(owner: &TuiAdminFacade, id: u64, params: TopicProposalParams) -> Result<Self, &'static str> {
        const START: &str = "Cannot start topic preflight.";
        let facade = owner.for_execution(id).map_err(|_| START)?;
        let runtime = facade.client_runtime();
        let (mut ready, preview) = oneshot::channel();
        let (release, decision) = oneshot::channel();
        let (complete, done) = oneshot::channel();
        let input = params.clone();
        let operation = async move {
            let review = match facade.preflight_topic(&input, ready.closed()).await {
                Ok(review) => review,
                Err(err) => {
                    let _ = ready.send(Err(err));
                    return None;
                }
            };
            let snapshot = (review.lines().to_vec(), review.tracker());
            if ready.send(Ok(snapshot)).is_ok() && decision.await.is_ok() {
                Some(review.commit().await)
            } else {
                review.close().await;
                None
            }
        };
        let task = async move {
            let result = ContainPanic::new(operation).await.ok().flatten();
            let healthy = runtime.shutdown().await.is_healthy();
            let _ = complete.send((result, healthy));
        };
        owner
            .client_runtime()
            .service_context()
            .task_group()
            .spawn("admin-topic-review", TaskKind::Worker, task)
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

    pub(super) fn matches(&self, id: u64, params: &TopicProposalParams) -> bool {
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
        let (report, refresh) = match commit {
            Some(commit) => (Some(commit.report), commit.refresh),
            None => (self.tracker.as_ref().and_then(TopicUpdateTracker::snapshot), Vec::new()),
        };
        let mut view = if let Some(report) = &report {
            CommandResultViewModel::topic_update(report.clone(), (!healthy).then_some("Local cleanup failed"))
        } else {
            CommandResultViewModel::Table(TableViewModel {
                title: "Topic update · unknown".into(),
                headers: vec!["Target".into(), "Status".into(), "Detail".into()],
                rows: vec![vec![
                    "Local".into(),
                    "unknown".into(),
                    "Query current state before retrying.".into(),
                ]],
                metrics: Some(TableMetrics::TopicUpdate(TopicUpdateStatus::Unknown)),
            })
        };
        if let CommandResultViewModel::Table(table) = &mut view {
            for line in refresh {
                table.rows.push(vec!["Refreshed".into(), "conflict".into(), line]);
            }
        }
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
