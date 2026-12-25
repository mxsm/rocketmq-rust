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

//! The UI loop serializes admission and owns one ledger per approved connection.

mod proposals;

use std::collections::{HashMap, VecDeque};

use rocketmq_tui_protocol::limits::{MAX_REQUEST_KEYS, MAX_RESULTS, RESULT_TTL};
use rocketmq_tui_protocol::{
    CancellationReason, ErrorCode, Execute, Execution, ExecutionId, ExecutionStatus, GetResult, QuerySummary,
    RequestKey, View,
};
use tokio::time::Instant;

#[derive(Default)]
pub(crate) struct Ledger {
    // Keep only this mapping after eviction. A lost receipt must never turn
    // a retry into a second execution, even after its result has expired.
    keys: HashMap<RequestKey, ExecutionId>,
    // Completed entries are moved to the back in completion order. Pending
    // proposals may overlap a query and are never evicted by result churn.
    entries: VecDeque<Entry>,
}

struct Entry {
    local_id: u64,
    request: Operation,
    execution: Execution,
    finished_at: Option<Instant>,
}

enum Operation {
    Query(Execute),
    Change(Box<proposals::Change>),
}

/// Identifies the immutable content in a result pane, even after focus or
/// the selected command changes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Snapshot {
    pub(crate) local_id: u64,
    pub(crate) result_seq: u64,
    pub(crate) summary: std::sync::Arc<QuerySummary>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Drawn {
    pub(crate) snapshot: Snapshot,
    pub(crate) view: View,
}

pub(crate) enum QueryTerminalEvent {
    Succeeded(QuerySummary),
    Failed(ErrorCode),
    TimedOut,
    Rejected,
    Expired,
    Cancelled(CancellationReason),
}

impl Ledger {
    /// Compare normalized requests before considering whether the UI is busy.
    /// Only a new key needs space. Waiting longer does not change the request.
    pub(crate) fn retry(&mut self, request: &Execute, now: Instant) -> Result<Option<Execution>, ErrorCode> {
        self.expire(now);
        let Some(id) = self.keys.get(request.request_key()) else {
            return if self.keys.len() >= MAX_REQUEST_KEYS {
                Err(ErrorCode::Backpressure)
            } else {
                Ok(None)
            };
        };
        let entry = self.lookup(id)?;
        if !matches!(&entry.request, Operation::Query(query) if query.same_request(request)) {
            return Err(ErrorCode::KeyConflict);
        }
        Ok(Some(entry.execution.clone()))
    }

    /// Register the receipt before invoking the executor so startup errors
    /// settle the same execution as every other failure.
    pub(crate) fn start(&mut self, request: Execute, local_id: u64, now: Instant) -> Result<Execution, ErrorCode> {
        if let Some(existing) = self.retry(&request, now)? {
            return Ok(existing);
        }
        if self
            .entries
            .iter()
            .any(|e| e.finished_at.is_none() && matches!(e.request, Operation::Query(_)))
        {
            return Err(ErrorCode::Busy);
        }
        let execution_id = ExecutionId::try_from(format!("e_{local_id}"))?;
        if self.keys.values().any(|id| id == &execution_id) {
            return Err(ErrorCode::KeyConflict);
        }
        self.keys.insert(request.request_key().clone(), execution_id.clone());
        let execution = Execution {
            execution_id,
            status: if matches!(request, Execute::ConsumerStartMonitoring { .. }) {
                ExecutionStatus::AwaitingApproval
            } else {
                ExecutionStatus::Running
            },
            seq: 1,
            result_seq: 0,
            rendered_seq: 0,
            view: None,
            reason: None,
            code: None,
            summary: None,
            proposal: None,
        };
        self.entries.push_back(Entry {
            local_id,
            request: Operation::Query(request),
            execution: execution.clone(),
            finished_at: None,
        });
        Ok(execution)
    }

    pub(crate) fn get(&mut self, query: &GetResult, now: Instant) -> Result<Execution, ErrorCode> {
        self.expire(now);
        let id = match query {
            GetResult::ByExecution { execution_id, .. } => execution_id,
            GetResult::ByRequest { request_key, .. } => self.keys.get(request_key).ok_or(ErrorCode::NotFound)?,
        };
        Ok(self.lookup(id)?.execution.clone())
    }

    pub(crate) fn by_id(&mut self, id: &ExecutionId, now: Instant) -> Result<Execution, ErrorCode> {
        self.expire(now);
        Ok(self.lookup(id)?.execution.clone())
    }

    /// An old receipt remains readable after the operator switches panes.
    /// Only the version still on screen can be used to change the view.
    pub(crate) fn visible(
        &mut self,
        id: &ExecutionId,
        snapshot: Option<&Snapshot>,
        now: Instant,
    ) -> Result<Execution, ErrorCode> {
        self.expire(now);
        let entry = self.lookup(id)?;
        let execution = &entry.execution;
        if !matches!(execution.status, ExecutionStatus::Running | ExecutionStatus::Succeeded)
            || !execution.is_rendered()
            || !snapshot.is_some_and(|s| s.local_id == entry.local_id && s.result_seq == execution.result_seq)
        {
            return Err(ErrorCode::NotAllowed);
        }
        Ok(execution.clone())
    }

    pub(crate) fn approve(&mut self, local_id: u64) -> bool {
        let Some(entry) = self
            .entries
            .iter_mut()
            .find(|e| e.local_id == local_id && e.execution.status == ExecutionStatus::AwaitingApproval)
        else {
            return false;
        };
        entry.execution.status = ExecutionStatus::Running;
        entry.execution.seq += 1;
        true
    }

    pub(crate) fn progress(&mut self, local_id: u64) {
        if let Some(entry) = self
            .entries
            .iter_mut()
            .find(|e| e.local_id == local_id && e.execution.status == ExecutionStatus::Running)
        {
            entry.execution.seq += 1;
        }
    }

    pub(crate) fn monitoring_progress(
        &mut self,
        local_id: u64,
        summary: rocketmq_tui_protocol::MonitoringSummary,
    ) -> Option<Snapshot> {
        let entry = self.entries.iter_mut().find(|e| {
            e.local_id == local_id
                && e.execution.status == ExecutionStatus::Running
                && matches!(e.request, Operation::Query(Execute::ConsumerStartMonitoring { .. }))
        })?;
        let execution = &mut entry.execution;
        execution.seq += 1;
        execution.result_seq += 1;
        let summary = QuerySummary::Monitoring(summary);
        execution.summary = Some(summary.clone());
        Some(Snapshot {
            local_id,
            result_seq: execution.result_seq,
            summary: summary.into(),
        })
    }

    /// The first terminal event wins. A repeated cancel or late result can
    /// read that decision but cannot change it or extend its lifetime.
    pub(crate) fn finish(&mut self, local_id: u64, event: QueryTerminalEvent, now: Instant) -> Option<Execution> {
        self.expire(now);
        let entry = self
            .entries
            .iter_mut()
            .find(|e| e.local_id == local_id && matches!(e.request, Operation::Query(_)))?;
        if entry.finished_at.is_some() {
            return Some(entry.execution.clone());
        }
        let execution = &mut entry.execution;
        execution.status = match event {
            QueryTerminalEvent::Rejected => ExecutionStatus::Rejected,
            QueryTerminalEvent::Expired => ExecutionStatus::Expired,
            QueryTerminalEvent::Succeeded(summary) => {
                execution.summary = Some(summary);
                execution.result_seq += 1;
                ExecutionStatus::Succeeded
            }
            QueryTerminalEvent::Failed(code) => {
                execution.code = Some(code);
                ExecutionStatus::Failed
            }
            QueryTerminalEvent::TimedOut => {
                execution.code = Some(ErrorCode::DeadlineExceeded);
                ExecutionStatus::TimedOut
            }
            QueryTerminalEvent::Cancelled(reason) => {
                execution.reason = Some(reason);
                ExecutionStatus::Cancelled
            }
        };
        self.complete(local_id, now)
    }

    fn complete(&mut self, id: u64, now: Instant) -> Option<Execution> {
        let index = self
            .entries
            .iter()
            .position(|e| e.local_id == id && e.finished_at.is_none())?;
        let mut entry = self.entries.remove(index)?;
        entry.execution.seq += 1;
        entry.finished_at = Some(now);
        let result = entry.execution.clone();
        self.entries.push_back(entry);
        if self.entries.iter().filter(|e| e.finished_at.is_some()).count() > MAX_RESULTS {
            if let Some(oldest) = self.entries.iter().position(|e| e.finished_at.is_some()) {
                self.entries.remove(oldest);
            }
        }
        Some(result)
    }

    /// Only a completed write can acknowledge the exact snapshot painted.
    /// Animation frames and repeated reads must not wake progress waiters.
    pub(crate) fn rendered(&mut self, drawn: Drawn) {
        // Pending or declined scans leave the previous result on screen.
        let Some(entry) = self
            .entries
            .iter_mut()
            .rev()
            .find(|e| e.local_id == drawn.snapshot.local_id)
        else {
            return;
        };
        let execution = &mut entry.execution;
        if !matches!(execution.status, ExecutionStatus::Running | ExecutionStatus::Succeeded)
            || execution.result_seq == 0
            || execution.result_seq != drawn.snapshot.result_seq
            || (execution.is_rendered() && execution.view == Some(drawn.view))
        {
            return;
        }
        execution.rendered_seq = drawn.snapshot.result_seq;
        execution.view = Some(drawn.view);
        execution.seq += 1;
    }

    fn expire(&mut self, now: Instant) {
        self.entries
            .retain(|entry| entry.finished_at.is_none_or(|at| now.duration_since(at) < RESULT_TTL));
    }

    fn lookup(&self, id: &ExecutionId) -> Result<&Entry, ErrorCode> {
        if let Some(entry) = self.entries.iter().find(|entry| &entry.execution.execution_id == id) {
            Ok(entry)
        } else if self.keys.values().any(|known| known == id) {
            Err(ErrorCode::ResultExpired)
        } else {
            Err(ErrorCode::NotFound)
        }
    }
}

#[cfg(test)]
mod tests;
