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

//! Proposal drafts share the connection's key space, result budget and local
//! execution counter with queries. Only the operator can consume a review.
use rocketmq_admin_core::client_adapter::services::topic::{TopicUpdateOutcome, TopicUpdateReport, TopicUpdateStatus};
use rocketmq_tui_protocol::limits::{MAX_PENDING_PROPOSALS, PROPOSAL_TIMEOUT};
use rocketmq_tui_protocol::{
    ProposalOutcome, ProposalReceipt, ProposalTargetResult, ProposeChange, TopicProposalParams,
};

use super::*;

pub(super) struct Change {
    request: ProposeChange,
    expires: Instant,
    approved: Option<TopicProposalParams>,
}

impl Ledger {
    pub(crate) fn propose(&mut self, request: ProposeChange, id: u64, now: Instant) -> Result<Execution, ErrorCode> {
        self.expire(now);
        if let Some(previous) = self.keys.get(&request.request_key) {
            let entry = self.lookup(previous)?;
            return match &entry.request {
                Operation::Change(change) if change.request == request => Ok(entry.execution.clone()),
                Operation::Change(_) | Operation::Query(_) => Err(ErrorCode::KeyConflict),
            };
        }
        if self.keys.len() >= MAX_REQUEST_KEYS || self.pending().count() >= MAX_PENDING_PROPOSALS {
            return Err(ErrorCode::Backpressure);
        }
        let execution_id = ExecutionId::try_from(format!("e_{id}"))?;
        if self.keys.values().any(|existing| existing == &execution_id) {
            return Err(ErrorCode::KeyConflict);
        }
        self.keys.insert(request.request_key.clone(), execution_id.clone());
        let execution = Execution {
            execution_id,
            status: ExecutionStatus::Proposed,
            seq: 1,
            result_seq: 0,
            rendered_seq: 0,
            view: None,
            reason: None,
            code: None,
            summary: None,
            proposal: Some(ProposalReceipt::proposed(request.params.user_fields())),
        };
        self.entries.push_back(Entry {
            local_id: id,
            request: Operation::Change(Box::new(Change {
                request,
                expires: now + PROPOSAL_TIMEOUT,
                approved: None,
            })),
            execution: execution.clone(),
            finished_at: None,
        });
        Ok(execution)
    }

    pub(crate) fn pending(&self) -> impl Iterator<Item = (u64, &ProposeChange)> {
        self.entries.iter().filter_map(|entry| match &entry.request {
            Operation::Change(change) if entry.execution.status == ExecutionStatus::Proposed => {
                Some((entry.local_id, &change.request))
            }
            _ => None,
        })
    }

    pub(crate) fn expire_proposals(&mut self, now: Instant) {
        while let Some(id) = self.entries.iter().find_map(|e| match &e.request {
            Operation::Change(c) if e.execution.status == ExecutionStatus::Proposed && now >= c.expires => {
                Some(e.local_id)
            }
            _ => None,
        }) {
            self.dismiss(id, ExecutionStatus::Expired, now);
        }
    }

    pub(crate) fn withdraw(&mut self, id: &ExecutionId, now: Instant) -> Result<Execution, ErrorCode> {
        let entry = self.lookup(id)?;
        match entry.execution.status {
            ExecutionStatus::Running => Err(ErrorCode::NotAllowed),
            ExecutionStatus::Proposed => self
                .dismiss(entry.local_id, ExecutionStatus::Withdrawn, now)
                .ok_or(ErrorCode::NotFound),
            _ => Ok(entry.execution.clone()),
        }
    }

    pub(crate) fn reject(&mut self, id: u64, now: Instant) {
        self.dismiss(id, ExecutionStatus::Rejected, now);
    }

    fn dismiss(&mut self, id: u64, status: ExecutionStatus, now: Instant) -> Option<Execution> {
        let entry = self
            .entries
            .iter_mut()
            .find(|e| e.local_id == id && e.execution.status == ExecutionStatus::Proposed)?;
        entry.execution.status = status;
        self.complete(id, now)
    }

    pub(crate) fn confirm_change(&mut self, id: u64, params: TopicProposalParams, now: Instant) -> bool {
        let Some(entry) = self
            .entries
            .iter_mut()
            .find(|e| e.local_id == id && e.execution.status == ExecutionStatus::Proposed)
        else {
            return false;
        };
        let Operation::Change(change) = &mut entry.request else {
            return false;
        };
        if now >= change.expires {
            return false;
        }
        change.approved = Some(params);
        entry.execution.status = ExecutionStatus::Running;
        entry.execution.seq += 1;
        true
    }

    /// Cancellation closed the transport gate before the first write.
    pub(crate) fn stopped_before_send(&mut self, id: u64, now: Instant) {
        if let Some(entry) = self.entries.iter_mut().find(|e| {
            e.local_id == id
                && e.execution.status == ExecutionStatus::Running
                && matches!(e.request, Operation::Change(_))
        }) {
            entry.execution.status = ExecutionStatus::Rejected;
            self.complete(id, now);
        }
    }

    pub(crate) fn finish_change(&mut self, id: u64, report: Option<&TopicUpdateReport>, now: Instant) {
        let Some(entry) = self
            .entries
            .iter_mut()
            .find(|e| e.local_id == id && e.execution.status == ExecutionStatus::Running)
        else {
            return;
        };
        let Operation::Change(change) = &mut entry.request else {
            return;
        };
        let Some(params) = change.approved.take() else { return };
        let execution = &mut entry.execution;
        let mut targets = Vec::new();
        let mut order = None;
        // A worker lost after the user released a write can never be treated
        // as confirmation of failure. Preserve any more specific evidence.
        execution.status = ExecutionStatus::Unknown;
        if let Some(report) = report {
            execution.status = match report.status() {
                TopicUpdateStatus::Succeeded => ExecutionStatus::Succeeded,
                TopicUpdateStatus::Partial => ExecutionStatus::Partial,
                TopicUpdateStatus::Failed => ExecutionStatus::Failed,
                TopicUpdateStatus::Unknown => ExecutionStatus::Unknown,
            };
            if report.all_conflicted() {
                execution.reason = Some(CancellationReason::Conflict);
            }
            targets = report
                .brokers
                .iter()
                .map(|row| ProposalTargetResult {
                    broker_name: row.broker.clone(),
                    result: outcome(row.result.outcome),
                })
                .collect();
            order = report.order.as_ref().map(|step| outcome(step.outcome));
        }
        let changed = params != change.request.params;
        execution.proposal = Some(ProposalReceipt::executed(params, changed, targets, order));
        self.complete(id, now);
    }
}

fn outcome(outcome: TopicUpdateOutcome) -> ProposalOutcome {
    match outcome {
        TopicUpdateOutcome::Applied => ProposalOutcome::Applied,
        TopicUpdateOutcome::Unchanged => ProposalOutcome::Unchanged,
        TopicUpdateOutcome::Conflict => ProposalOutcome::Conflict,
        TopicUpdateOutcome::Failed => ProposalOutcome::Failed,
        TopicUpdateOutcome::Unknown => ProposalOutcome::Unknown,
    }
}
