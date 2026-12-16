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

use crate::action::Action;
use crate::agent::admission::{failure, idle, normalize, prepare, Ledger, Outcome, Snapshot};
use crate::agent::session::{Grant, Panel};
use crate::agent::transport::{Envelope, Inbox, Window};
use crate::state::{CommandExecutionState, Overlay};
use rocketmq_tui_protocol::limits::SNAPSHOT_TIMEOUT;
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
    connection: Option<Connection>,
}

struct Connection {
    grant: Grant,
    ledger: Ledger,
    running: Option<Running>,
}

struct Running {
    id: u64,
    deadline: Instant,
}

impl Controller {
    pub(super) fn record_input(&mut self) {
        self.last_input = Some(Instant::now());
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

    pub(super) fn finish(&mut self, id: u64, outcome: Outcome) -> Option<Snapshot> {
        let book = self.connection.as_mut()?;
        if book.running.as_ref()?.id != id {
            return None;
        }
        book.running = None;
        let result = book.ledger.finish(id, outcome, Instant::now())?;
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
        let candidate = self.view.drawn_query.take();
        written?;
        if let (Some(book), Some(drawn)) = (&mut self.agent.connection, candidate) {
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
        let changed = self
            .state
            .agent
            .as_mut()
            .is_some_and(|panel| panel.refresh(self.state.context_name.as_deref(), &self.state.namesrv_addr));
        if changed {
            self.view.agent_review_drawn = false;
            self.redraw = true;
        }
        self.check_agent_lifetime();
        changed
    }

    // Also recheck before accepting a worker event, even if it beats the
    // next animation tick. The first terminal decision retires the ID.
    pub(super) fn check_agent_lifetime(&mut self) {
        let now = Instant::now();
        let Some(book) = &self.agent.connection else { return };
        if book.grant.check(now).is_err() {
            self.stop_agent(CancellationReason::SessionRevoked);
            self.agent.connection = None;
        } else if let Some(task) = book.running.as_ref().filter(|r| now >= r.deadline) {
            let id = task.id;
            self.agent.finish(id, Outcome::TimedOut);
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

    fn stop_agent(&mut self, reason: CancellationReason) {
        let Some(task) = self.agent.connection.as_ref().and_then(|b| b.running.as_ref()) else {
            return;
        };
        let id = task.id;
        self.agent.finish(id, Outcome::Cancelled(reason));
        if let CommandExecutionState::Running { command_id, .. } = &self.state.execution {
            self.apply_action(Action::CancelExecution {
                execution_id: id,
                command_id: command_id.clone(),
            });
        }
    }

    pub(super) fn receive_agent(&mut self, envelope: Envelope) {
        let Envelope { grant, request, reply } = envelope;
        let response = self.admit(grant, request).unwrap_or_else(Reply::Error);
        // Losing a receipt does not cancel or repeat an admitted execution.
        let _ = reply.send(response);
    }

    fn admit(&mut self, grant: Grant, request: Request) -> Result<Reply, Failure> {
        self.refresh_agent();
        let now = Instant::now();
        grant.check(now).map_err(failure)?;
        let target = match &request {
            Request::TuiExecute(query) => query.session_id(),
            Request::TuiGetResult(
                GetResult::ByExecution { session_id, .. } | GetResult::ByRequest { session_id, .. },
            ) => session_id,
            Request::TuiCancel(cancel) => &cancel.session_id,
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
            Request::TuiGetResult(query) => self
                .agent
                .ledger()?
                .get(&query, now)
                .map(Reply::TuiGetResult)
                .map_err(failure),
            Request::TuiCancel(cancel) => self.cancel_agent(&cancel.execution_id, now).map(Reply::TuiCancel),
            Request::TuiListSessions(_) | Request::TuiConnect(_) | Request::TuiListCommands(_) => {
                Err(failure(ErrorCode::NotAllowed))
            }
        }
    }

    fn cancel_agent(&mut self, id: &ExecutionId, now: Instant) -> Result<Execution, Failure> {
        let snapshot = self.agent.ledger()?.by_id(id, now).map_err(failure)?;
        if snapshot.status != ExecutionStatus::Running {
            return Ok(snapshot);
        }
        self.stop_agent(CancellationReason::CancelledByAgent);
        self.agent.ledger()?.by_id(id, now).map_err(failure)
    }

    fn admit_query(&mut self, mut request: Execute, now: Instant) -> Result<Execution, Failure> {
        let expected = self
            .admin_facade
            .context_cluster()
            .ok_or_else(|| failure(ErrorCode::ContextChanged))?;
        let cluster = normalize(&mut request, expected).map_err(failure)?;
        if let Some(original) = self.agent.ledger()?.retry(&request, now).map_err(failure)? {
            return Ok(original);
        }
        let (command, form, query) =
            prepare(&request, self.state.commands(), crate::agent::EXPOSED_QUERIES).map_err(failure)?;
        if cluster.as_str() != expected {
            return Err(failure(ErrorCode::OutOfScope));
        }
        let panel = self.state.overlay() != Overlay::None || self.state.agent.as_ref().is_some_and(|panel| panel.open);
        // Dropping a running handle requests cancellation. Its client scope
        // still belongs to the command until the completion is reaped.
        let occupied = matches!(self.state.execution, CommandExecutionState::Running { .. })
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
        let receipt = book.ledger.start(request, id, now).map_err(failure)?;
        book.running = Some(Running {
            id,
            deadline: now + SNAPSHOT_TIMEOUT,
        });
        let origin = Origin::Agent {
            cluster,
            query,
            grant: book.grant.clone(),
        };
        self.redraw = true;
        self.start_execution(CommandRequest {
            execution_id: id,
            command,
            form,
            environment: self.admin_facade.clone(),
            origin,
        });
        // A synchronous startup failure has already settled the same ID.
        self.agent
            .ledger()?
            .by_id(&receipt.execution_id, Instant::now())
            .map_err(failure)
    }
}

#[cfg(test)]
mod tests;
