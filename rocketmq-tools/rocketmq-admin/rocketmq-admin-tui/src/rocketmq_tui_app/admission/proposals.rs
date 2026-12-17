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

//! Only keyboard input in a drawn review can release a change. A peer can
//! submit a draft or withdraw it, never drive preflight or send a decision.
mod worker;

use crate::agent::draft::Draft;
use crossterm::event::KeyEvent;
use rocketmq_admin_core::client_adapter::services::topic::TopicUpdateReport;
use rocketmq_tui_protocol::ProposeChange;

use super::*;
use crate::agent::proposal_panel::{ProposalAction, ProposalPanel};
pub(in crate::rocketmq_tui_app) use worker::Worker;

impl RocketmqTuiApp {
    pub(super) fn admit_change(&mut self, request: ProposeChange, now: Instant) -> Result<Execution, Failure> {
        let Some(book) = &self.agent.connection else {
            return Err(failure(ErrorCode::NotAllowed));
        };
        let Some(spec) = self
            .state
            .commands()
            .iter()
            .find(|spec| spec.id == request.command.as_str())
        else {
            return Err(failure(ErrorCode::NotAllowed));
        };
        if !book.grant.can_propose(now) || !crate::agent::can_propose(spec, book.grant.proposal_trial()) {
            return Err(failure(ErrorCode::NotAllowed));
        }
        let scope = self
            .admin_facade
            .context_scope()
            .ok_or_else(|| failure(ErrorCode::ContextChanged))?;
        request.params.validate(request.command).map_err(failure)?;
        Draft::check_scope(&request.params, scope).map_err(failure)?;
        let draft = Draft::new(spec, &request.params);
        if draft.conflicting_targets() {
            return Err(failure(ErrorCode::InvalidArgument));
        }
        let id = self.state.next_execution_id();
        let receipt = self
            .agent
            .ledger()?
            .propose(request, draft.user_fields(), id, now)
            .map_err(failure)?;
        self.sync_proposals();
        Ok(receipt)
    }

    fn check_target(&self, draft: &Draft) -> Result<(), ErrorCode> {
        let scope = self.admin_facade.context_scope().ok_or(ErrorCode::ContextChanged)?;
        draft.validate().map_err(|_| ErrorCode::InvalidArgument)?;
        Draft::check_scope(&draft.public()?, scope)
    }

    pub(super) fn sync_proposals(&mut self) {
        let Some(panel) = &mut self.state.agent else { return };
        let Some(book) = &self.agent.connection else { return };
        if !book.grant.can_propose(Instant::now()) {
            panel.pending_changes = 0;
            return;
        }
        let count = book.ledger.pending().count();
        if panel.pending_changes != count {
            panel.pending_changes = count;
            self.redraw = true;
        }
        if panel
            .proposal
            .as_ref()
            .is_some_and(|p| !book.ledger.pending().any(|(id, _)| id == p.id))
        {
            self.close_proposal();
        }
    }

    pub(in crate::rocketmq_tui_app) fn open_proposal(&mut self, after: Option<u64>) {
        let Some(book) = &self.agent.connection else {
            return;
        };
        if !book.grant.can_propose(Instant::now()) {
            return;
        }
        let mut proposals = book.ledger.pending();
        if let Some(id) = after {
            proposals.find(|(current, _)| *current == id);
        }
        let Some((id, draft)) = proposals.next().or_else(|| book.ledger.pending().next()) else {
            return;
        };
        drop(proposals);
        let Some(spec) = self
            .state
            .commands()
            .iter()
            .find(|spec| spec.id == draft.command.as_str())
        else {
            return;
        };
        let params = Draft::new(spec, &draft.params);
        let Some(panel) = &mut self.state.agent else { return };
        panel.proposal = Some(ProposalPanel::new(
            id,
            &panel.alias,
            &panel.context,
            &draft.reason,
            params,
        ));
        panel.open = true;
        self.view.drawn_proposal = None;
        self.view.agent_review_drawn = false;
        self.agent.clear_review();
        self.redraw = true;
    }

    fn invalidate_review(&mut self) {
        if let Some(worker) = &mut self.agent.change {
            worker.discard();
        }
    }

    pub(super) fn close_proposal(&mut self) {
        self.invalidate_review();
        if let Some(panel) = &mut self.state.agent {
            if panel.proposal.take().is_some() {
                panel.open = false;
                self.redraw = true;
            }
        }
    }

    fn proposal_mut(&mut self) -> Option<&mut ProposalPanel> {
        self.state.agent.as_mut()?.proposal.as_mut()
    }

    pub(in crate::rocketmq_tui_app) fn handle_proposal_key(&mut self, key: KeyEvent) {
        let Some(panel) = self.state.agent.as_mut().and_then(|p| p.proposal.as_mut()) else {
            return;
        };
        let id = panel.id;
        let action = panel.key(key, &self.view);
        match action {
            ProposalAction::None => {}
            ProposalAction::Close => self.close_proposal(),
            ProposalAction::Next => {
                self.close_proposal();
                self.open_proposal(Some(id));
            }
            ProposalAction::Reject => {
                if let Some(book) = &mut self.agent.connection {
                    book.ledger.reject(id, Instant::now());
                }
                self.sync_proposals();
            }
            ProposalAction::Invalidate => self.invalidate_review(),
            ProposalAction::Preflight(params) => {
                if let Err(message) = self.review_change(id, *params) {
                    if let Some(panel) = self.proposal_mut() {
                        panel.fail(message);
                    }
                }
            }
            ProposalAction::Commit => {
                let params = panel.params.clone();
                if !self.submit_change(id, params) {
                    self.invalidate_review();
                    if let Some(panel) = self.proposal_mut() {
                        panel.fail("Review expired or changed. Preflight again.");
                    }
                }
            }
        }
    }

    fn review_change(&mut self, id: u64, params: Draft) -> Result<(), &'static str> {
        if self.agent.change.is_some() {
            return Err("The previous review is still closing. Try again when it finishes.");
        }
        self.check_target(&params)
            .map_err(|_| "Invalid target or parameters for this context.")?;
        if !params.user_fields().is_empty() || !self.authorized_change(id) {
            return Err("Complete the target and check the connection.");
        }
        self.agent.change = Some(Worker::start(&self.admin_facade, id, params)?);
        Ok(())
    }

    fn authorized_change(&self, id: u64) -> bool {
        let Some(book) = &self.agent.connection else {
            return false;
        };
        book.grant.can_propose(Instant::now())
            && self.admin_facade.context_name() == Some(book.grant.context())
            && self.admin_facade.namesrv_addr() == Some(self.state.namesrv_addr.as_str())
            && book.ledger.pending().any(|(pending, _)| pending == id)
    }

    fn submit_change(&mut self, id: u64, params: Draft) -> bool {
        if !self.authorized_change(id) || self.check_target(&params).is_err() {
            return false;
        }
        let Some(worker) = &mut self.agent.change else {
            return false;
        };
        let Some(book) = &mut self.agent.connection else {
            return false;
        };
        let Ok(approval) = params.approval() else { return false };
        if !worker.matches(id, &params) || !book.ledger.confirm_change(id, approval, Instant::now()) {
            return false;
        }
        // This transition is only possible from a typed local confirmation.
        // A disconnect from here on revokes access to the receipt, not the write.
        worker.commit();
        self.close_proposal();
        self.sync_proposals();
        self.take_over();
        self.apply_action(Action::CommandStarted {
            execution_id: id,
            command_id: params.command().into(),
        });
        true
    }

    pub(super) fn poll_proposals(&mut self, now: Instant) {
        if let Some(book) = &mut self.agent.connection {
            book.ledger.expire_proposals(now);
            self.sync_proposals();
        }
        let Some(worker) = &mut self.agent.change else { return };
        let id = worker.id;
        let command = worker.command();
        let ready = worker.preview();
        let result = worker.result();
        if let Some(preview) = ready {
            if let Some(panel) = self.proposal_mut().filter(|panel| panel.id == id) {
                match preview {
                    Ok(rows) => panel.ready(rows),
                    Err(error) => panel.fail(error),
                }
                self.redraw = true;
            }
        }
        if let Some(completion) = result {
            self.agent.change = None;
            if self.is_current_running_execution(id) {
                let (report, view) = completion;
                if let Some(book) = &mut self.agent.connection {
                    book.ledger.finish_change(id, report.as_ref(), now);
                }
                self.show_completed_result(id, command.into(), view);
                self.redraw = true;
            }
        }
    }

    pub(in crate::rocketmq_tui_app) fn stop_change(&mut self, id: u64) -> Option<Option<TopicUpdateReport>> {
        let worker = self.agent.change.as_mut().filter(|w| w.id == id && w.committed())?;
        let report = worker.cancel();
        if let Some(book) = &mut self.agent.connection {
            let now = Instant::now();
            match &report {
                Some(report) => book.ledger.finish_change(id, Some(report), now),
                None => book.ledger.stopped_before_send(id, now),
            }
        }
        Some(report)
    }
}
