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

//! Admission is serialized with keys and completion events. A queued envelope
//! carries no permission to launch until the UI revalidates its live grant.

mod proposals;

use crate::action::Action;
use crate::agent::admission::{failure, idle, normalize, prepare, Ledger, QueryTerminalEvent, ScopedQuery, Snapshot};
use crate::agent::session::{Grant, MonitorReview, Panel};
use crate::agent::transport::{Envelope, Inbox, Window};
use crate::state::{CommandExecutionState, Overlay};
use rocketmq_tui_protocol::limits::{APPROVAL_TIMEOUT, SNAPSHOT_TIMEOUT};
use rocketmq_tui_protocol::{
    CancellationReason, ErrorCode, Execute, Execution, ExecutionId, ExecutionStatus, Failure, GetResult, Reply, Request,
};
use tokio::time::Instant;

use super::execution::{CommandRequest, Origin};
use super::RocketmqTuiApp;

#[derive(Default)]
pub(super) struct Controller {
    pub(super) inbox: Inbox,
    last_input: Option<Instant>,
    reviewed: Option<(u64, Instant)>,
    connection: Option<Connection>,
    // Once confirmed, the operation belongs to the operator, even after disconnect.
    pub(super) change: Option<proposals::Worker>,
}

struct Connection {
    grant: Grant,
    ledger: Ledger,
    running: Option<Running>,
}

struct Running {
    id: u64,
    deadline: Instant,
    // Keep the frozen command in the UI until the operator decides. There
    // is no worker, client scope or live channel while approval is pending.
    pending: Option<Box<CommandRequest>>,
    // How long the run may take once approved.
    budget: std::time::Duration,
}

impl Controller {
    pub(super) fn record_input(&mut self) {
        self.last_input = Some(Instant::now());
    }

    pub(super) fn clear_review(&mut self) {
        self.reviewed = None;
    }

    /// Require a quiet gap after both the first full frame and the last
    /// input. Even terminals that report auto-repeat as Press cannot arm
    /// a scan with a burst of keys.
    pub(super) fn reviewed_monitor(&self) -> Option<u64> {
        let (id, drawn) = self.reviewed?;
        let since = self.last_input.map_or(drawn, |last| last.max(drawn));
        (since.elapsed() >= std::time::Duration::from_millis(500)).then_some(id)
    }

    pub(super) fn deadline(&self, id: u64) -> Option<Instant> {
        let running = self.connection.as_ref()?.running.as_ref()?;
        (running.id == id && running.pending.is_none()).then_some(running.deadline)
    }

    pub(super) fn monitor_progress(
        &mut self,
        id: u64,
        summary: rocketmq_tui_protocol::MonitoringSummary,
    ) -> Option<Snapshot> {
        self.connection.as_mut()?.ledger.monitoring_progress(id, summary)
    }

    fn bind(&mut self, grant: &Grant) -> Result<(), Failure> {
        let book = self.connection.get_or_insert_with(|| Connection {
            grant: grant.clone(),
            ledger: Ledger::default(),
            running: None,
        });
        if !book.grant.same_peer(grant) {
            return Err(failure(ErrorCode::NotPaired));
        }
        Ok(())
    }

    fn ledger(&mut self) -> Result<&mut Ledger, Failure> {
        self.connection
            .as_mut()
            .map(|c| &mut c.ledger)
            .ok_or_else(|| failure(ErrorCode::NotPaired))
    }

    pub(super) fn progress(&mut self, id: u64) {
        if let Some(book) = &mut self.connection {
            book.ledger.progress(id);
        }
    }

    pub(super) fn finish(&mut self, id: u64, event: QueryTerminalEvent) -> Option<Snapshot> {
        let book = self.connection.as_mut()?;
        if book.running.as_ref()?.id != id {
            return None;
        }
        book.running = None;
        let result = book.ledger.finish(id, event, Instant::now())?;
        result.summary.map(|summary| Snapshot {
            local_id: id,
            result_seq: result.result_seq,
            summary: std::sync::Arc::new(summary),
        })
    }
}

impl RocketmqTuiApp {
    /// The terminal includes the graphics flush and synchronized-update
    /// terminator in its result. Discard any candidate even on write failure.
    pub(super) fn finish_agent_frame(&mut self, written: std::io::Result<()>) -> std::io::Result<()> {
        if written.is_err() {
            self.view.drawn_proposal = None;
            self.view.agent_review_drawn = false;
        }
        let candidate = self.view.drawn_query.take();
        self.view.visible_query = None;
        let drawn = self.view.drawn_approval.take().filter(|_| written.is_ok());
        if self.agent.reviewed.map(|(id, _)| id) != drawn {
            self.agent.reviewed = drawn.map(|id| (id, Instant::now()));
        }
        written?;
        if let (Some(book), Some(drawn)) = (&mut self.agent.connection, candidate) {
            self.view.visible_query = Some(drawn.snapshot.clone());
            book.ledger.rendered(drawn);
        }
        Ok(())
    }

    pub(crate) fn with_agent(mut self, window: Option<Window>) -> Self {
        if let Some(Window { session, inbox }) = window {
            self.agent.inbox = inbox;
            self.state.agent = Some(Panel::new(session, &self.state.namesrv_addr));
            self.refresh_agent();
        }
        self
    }

    pub(super) fn refresh_agent(&mut self) -> bool {
        let was_open = self.state.agent.as_ref().is_some_and(|panel| panel.open);
        let changed = self
            .state
            .agent
            .as_mut()
            .is_some_and(|panel| panel.refresh(self.state.context_name.as_deref(), &self.state.namesrv_addr));
        if changed {
            self.agent.clear_review();
            self.view.agent_review_drawn = false;
            self.redraw = true;
        }
        self.check_agent_lifetime();
        changed || (was_open && self.state.agent.as_ref().is_none_or(|panel| !panel.open))
    }

    // Also recheck before accepting a worker event, even if it beats the
    // next animation tick. The first terminal decision retires the ID.
    pub(super) fn check_agent_lifetime(&mut self) {
        let now = Instant::now();
        self.poll_proposals(now);
        let Some(book) = &self.agent.connection else { return };
        if book.grant.check(now).is_err() {
            self.close_proposal();
            self.stop_agent(CancellationReason::SessionRevoked);
            self.agent.connection = None;
        } else if let Some(task) = book.running.as_ref().filter(|r| now >= r.deadline) {
            if task.pending.is_some() {
                self.end_approval(QueryTerminalEvent::Expired);
                return;
            }
            let id = task.id;
            self.agent.finish(id, QueryTerminalEvent::TimedOut);
            self.abort_running_task_if_matches(id);
            if let CommandExecutionState::Running { command_id, .. } = &self.state.execution {
                self.apply_action(Action::CommandFailed {
                    execution_id: id,
                    command_id: command_id.clone(),
                    error: crate::action::CommandFailure::Other("Agent query timed out".into()),
                });
            }
        }
    }

    fn close_review(&mut self) {
        if let Some(panel) = &mut self.state.agent {
            panel.monitoring = None;
            if panel.proposal.is_none() {
                panel.open = false;
            }
        }
        self.agent.clear_review();
        self.redraw = true;
    }

    fn end_approval(&mut self, event: QueryTerminalEvent) -> bool {
        let Some(task) = self
            .agent
            .connection
            .as_ref()
            .and_then(|b| b.running.as_ref())
            .filter(|task| task.pending.is_some())
        else {
            return false;
        };
        self.agent.finish(task.id, event);
        self.close_review();
        true
    }

    pub(super) fn preempt_approval(&mut self) {
        self.end_approval(QueryTerminalEvent::Cancelled(CancellationReason::PreemptedByUser));
    }

    pub(super) fn reject_monitor(&mut self) {
        self.end_approval(QueryTerminalEvent::Rejected);
    }

    pub(super) fn approve_monitor(&mut self, reviewed_id: u64) {
        self.check_agent_lifetime();
        let Some(book) = &mut self.agent.connection else { return };
        let Some(task) = &mut book.running else { return };
        let now = Instant::now();
        if task.id != reviewed_id || now >= task.deadline || book.grant.check(now).is_err() {
            return;
        }
        let Some(request) = task.pending.take() else { return };
        if !book.ledger.approve(task.id) {
            return;
        }
        task.deadline = now + task.budget;
        self.close_review();
        self.start_execution(*request);
    }

    fn stop_agent(&mut self, reason: CancellationReason) {
        if self.end_approval(QueryTerminalEvent::Cancelled(reason)) {
            return;
        }
        let Some(task) = self.agent.connection.as_ref().and_then(|b| b.running.as_ref()) else {
            return;
        };
        let id = task.id;
        self.agent.finish(id, QueryTerminalEvent::Cancelled(reason));
        if let CommandExecutionState::Running { command_id, .. } = &self.state.execution {
            self.apply_action(Action::CancelExecution {
                execution_id: id,
                command_id: command_id.clone(),
            });
        }
    }

    pub(super) fn receive_agent(
        &mut self,
        envelope: Envelope,
        draw: impl FnOnce(&mut Self) -> std::io::Result<()>,
    ) -> std::io::Result<()> {
        let Envelope { grant, request, reply } = envelope;
        let mut written = Ok(());
        let response = self
            .admit_with_draw(grant, request, |app| {
                written = draw(app);
                written.as_ref().map(|_| ()).map_err(|_| failure(ErrorCode::RpcFailed))
            })
            .unwrap_or_else(Reply::Error);
        // Losing a receipt does not cancel or repeat an admitted execution.
        let _ = reply.send(response);
        written
    }

    fn admit_with_draw(
        &mut self,
        grant: Grant,
        request: Request,
        draw: impl FnOnce(&mut Self) -> Result<(), Failure>,
    ) -> Result<Reply, Failure> {
        self.refresh_agent();
        let now = Instant::now();
        grant.check(now).map_err(failure)?;
        let target = match &request {
            Request::TuiExecute(query) => query.session_id(),
            Request::TuiProposeChange(change) => &change.session_id,
            Request::TuiGetResult(
                GetResult::ByExecution { session_id, .. } | GetResult::ByRequest { session_id, .. },
            ) => session_id,
            Request::TuiCancel(cancel) => &cancel.session_id,
            Request::TuiSetView(change) => &change.session_id,
            Request::TuiListSessions(_) | Request::TuiConnect(_) | Request::TuiListCommands(_) => {
                return Err(failure(ErrorCode::NotAllowed))
            }
        };
        if !grant.targets(target) || !self.state.agent.as_ref().is_some_and(|panel| panel.owns(&grant)) {
            return Err(failure(ErrorCode::SessionGone));
        }
        if self.admin_facade.context_name() != Some(grant.context())
            || self.admin_facade.namesrv_addr() != Some(self.state.namesrv_addr.as_str())
        {
            return Err(failure(ErrorCode::ContextChanged));
        }
        self.agent.bind(&grant)?;
        match request {
            Request::TuiExecute(request) => self.admit_query(request, now).map(Reply::TuiExecute),
            Request::TuiProposeChange(change) => self.admit_change(change, now).map(Reply::TuiProposeChange),
            Request::TuiGetResult(query) => self
                .agent
                .ledger()?
                .get(&query, now)
                .map(Reply::TuiGetResult)
                .map_err(failure),
            Request::TuiCancel(cancel) => self.cancel_agent(&cancel.execution_id, now).map(Reply::TuiCancel),
            Request::TuiSetView(change) => {
                self.visible_execution(&change.execution_id)?;
                // A view change redraws the operator's result pane, so it
                // waits for the same typing pause as a new query.
                idle(false, false, self.agent.last_input, now)?;
                let table = match change.view {
                    rocketmq_tui_protocol::ViewMode::Chart => false,
                    rocketmq_tui_protocol::ViewMode::Table => true,
                };
                let previous = self.state.replace_agent_table_only(table);
                // A resize can hide the pane during this very draw. Keep the
                // preference only if the terminal confirmed a visible result.
                let receipt = draw(self).and_then(|()| {
                    grant.check(Instant::now()).map_err(failure)?;
                    self.visible_execution(&change.execution_id)
                });
                if let Some(original) = previous.filter(|_| receipt.is_err()) {
                    self.state.replace_agent_table_only(original);
                    self.redraw = true;
                }
                receipt.map(Reply::TuiSetView)
            }
            Request::TuiListSessions(_) | Request::TuiConnect(_) | Request::TuiListCommands(_) => {
                Err(failure(ErrorCode::NotAllowed))
            }
        }
    }

    fn visible_execution(&mut self, id: &ExecutionId) -> Result<Execution, Failure> {
        if self.state.overlay() != Overlay::None || self.state.agent.as_ref().is_some_and(|p| p.open) {
            return Err(failure(ErrorCode::UserBusy));
        }
        let visible = self.view.visible_agent_snapshot(&self.state);
        self.agent
            .ledger()?
            .visible(id, visible, Instant::now())
            .map_err(failure)
    }

    fn cancel_agent(&mut self, id: &ExecutionId, now: Instant) -> Result<Execution, Failure> {
        let snapshot = self.agent.ledger()?.by_id(id, now).map_err(failure)?;
        if snapshot.proposal.is_some() {
            let receipt = self.agent.ledger()?.withdraw(id, now).map_err(failure)?;
            self.sync_proposals();
            return Ok(receipt);
        }
        if !matches!(
            snapshot.status,
            ExecutionStatus::Running | ExecutionStatus::AwaitingApproval
        ) {
            return Ok(snapshot);
        }
        self.stop_agent(CancellationReason::CancelledByAgent);
        self.agent.ledger()?.by_id(id, now).map_err(failure)
    }

    fn admit_query(&mut self, mut request: Execute, now: Instant) -> Result<Execution, Failure> {
        let pins = self
            .admin_facade
            .context_scope()
            .ok_or_else(|| failure(ErrorCode::ContextChanged))?;
        let expected = pins.cluster();
        let cluster = normalize(&mut request, expected).map_err(failure)?;
        if let Some(original) = self.agent.ledger()?.retry(&request, now).map_err(failure)? {
            return Ok(original);
        }
        if self.state.agent.as_ref().is_some_and(|panel| panel.paused) {
            return Err(failure(ErrorCode::UserBusy));
        }
        let (command, form, query) =
            prepare(&request, self.state.commands(), crate::agent::EXPOSED_QUERIES, pins).map_err(failure)?;
        if cluster.as_str() != expected {
            return Err(failure(ErrorCode::OutOfScope));
        }
        let panel = self.state.overlay() != Overlay::None || self.state.agent.as_ref().is_some_and(|panel| panel.open);
        // Dropping a running handle requests cancellation. Its client scope
        // still belongs to the command until the completion is reaped.
        let occupied = matches!(self.state.execution, CommandExecutionState::Running { .. })
            || self
                .agent
                .connection
                .as_ref()
                .is_some_and(|book| book.running.is_some())
            || self.running_task.is_some()
            || !self.command_tasks.is_empty();
        idle(panel, occupied, self.agent.last_input, now)?;
        let book = self
            .agent
            .connection
            .as_mut()
            .ok_or_else(|| failure(ErrorCode::NotPaired))?;
        book.grant.check(Instant::now()).map_err(failure)?;
        let id = self.state.next_execution_id();
        let review = match &request {
            Execute::ConsumerStartMonitoring { params, .. } => Some(MonitorReview {
                id,
                paused: false,
                cluster: cluster.clone(),
                params: *params,
            }),
            Execute::ClusterList { .. }
            | Execute::TopicRoute { .. }
            | Execute::TopicCluster { .. }
            | Execute::ConsumerProgress { .. }
            | Execute::Doctor { .. }
            | Execute::DiagnoseLag { .. }
            | Execute::WatchLag { .. }
            | Execute::PlanOffset { .. }
            | Execute::InspectMessage { .. } => None,
        };
        let timeout = match &query {
            // Core enforces its sampling budget. Allow the session to open and close around it.
            ScopedQuery::Diagnostic(task) => task.timeout() + std::time::Duration::from_secs(5),
            ScopedQuery::ClusterList(_)
            | ScopedQuery::TopicRoute(_)
            | ScopedQuery::TopicCluster(_)
            | ScopedQuery::ConsumerProgress(_)
            | ScopedQuery::Monitoring(..) => SNAPSHOT_TIMEOUT,
        };
        let receipt = book.ledger.start(request, id, now).map_err(failure)?;
        let origin = Origin::Agent {
            cluster,
            query,
            grant: book.grant.clone(),
        };
        self.redraw = true;
        let command = CommandRequest {
            execution_id: id,
            command,
            form,
            environment: self.admin_facade.clone(),
            origin,
        };
        if let Some(review) = review {
            let panel = self
                .state
                .agent
                .as_mut()
                .ok_or_else(|| failure(ErrorCode::SessionGone))?;
            let budget = review.params.run_budget();
            panel.monitoring = Some(review);
            book.running = Some(Running {
                id,
                deadline: now + APPROVAL_TIMEOUT,
                pending: Some(Box::new(command)),
                budget,
            });
            return Ok(receipt);
        }
        book.running = Some(Running {
            id,
            deadline: now + timeout,
            pending: None,
            budget: timeout,
        });
        self.start_execution(command);
        // A synchronous startup failure has already settled the same ID.
        self.agent
            .ledger()?
            .by_id(&receipt.execution_id, Instant::now())
            .map_err(failure)
    }
}

#[cfg(test)]
mod tests;
