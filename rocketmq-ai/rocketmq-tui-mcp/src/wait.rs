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

//! The TUI replies with a receipt or current snapshot. Only the adapter waits.
//! Dropping this future ends the wait without sending a cancellation to the TUI.

use std::future::Future;
use std::time::Duration;

use rocketmq_tui_protocol::{
    Connection, ErrorCode, Execution, ExecutionStatus, Failure, GetResult, Reply, Request, SessionId, View, ViewMode,
};
use tokio::time::{sleep_until, timeout_at, Instant};

use crate::failure;

/// One verified connection for the entire tool call, including retries.
pub(crate) trait Wire {
    fn call(&self, request: Request) -> impl Future<Output = Result<Reply, Failure>> + Send;

    fn saw_pairing(&self) -> bool {
        false
    }
}

// Leave headroom for other calls under the TUI's five requests per second.
const POLL_INTERVAL: Duration = Duration::from_millis(250);

pub(crate) async fn dispatch(wire: &(impl Wire + Sync), request: Request) -> Result<Reply, Failure> {
    // Return the initial comparison code immediately so the operator can act.
    let follow_pairing = matches!(request, Request::TuiConnect(_)) && wire.saw_pairing();
    let wait_ms = match &request {
        Request::TuiConnect(connect) => connect.wait_ms.get(),
        Request::TuiExecute(query) => query.wait_ms().get(),
        Request::TuiGetResult(GetResult::ByExecution { wait_ms, .. } | GetResult::ByRequest { wait_ms, .. }) => {
            wait_ms.get()
        }
        Request::TuiListSessions(_)
        | Request::TuiListCommands(_)
        | Request::TuiCancel(_)
        | Request::TuiSetView(_)
        | Request::TuiProposeChange(_) => 0,
    };
    let mut budget = Budget::new(wait_ms);
    let receipt = budget.receipt(wire, &request).await?;
    match (request, receipt) {
        (Request::TuiListSessions(_), reply @ Reply::TuiListSessions(_))
        | (Request::TuiListCommands(_), reply @ Reply::TuiListCommands(_)) => Ok(reply),
        // A proposal never polls or retries. A duplicate key may already have a terminal receipt.
        (Request::TuiProposeChange(_), reply @ Reply::TuiProposeChange(_)) => Ok(reply),
        (Request::TuiCancel(cancel), Reply::TuiCancel(execution)) if cancel.execution_id == execution.execution_id => {
            Ok(Reply::TuiCancel(execution))
        }
        (Request::TuiSetView(change), Reply::TuiSetView(execution)) => {
            // A chart can fall back to a table. The window must acknowledge
            // the actual frame, including when the requested view was already visible.
            let displayed = match change.view {
                ViewMode::Chart => execution.view.is_some(),
                ViewMode::Table => execution.view == Some(View::Table),
            };
            if change.execution_id != execution.execution_id || !execution.is_rendered() || !displayed {
                return Err(failure(ErrorCode::RpcFailed));
            }
            Ok(Reply::TuiSetView(execution))
        }
        (Request::TuiConnect(connect), Reply::TuiConnect(mut connection)) => {
            if follow_pairing {
                while let Connection::Pairing { short_code } = &connection {
                    match budget.poll(wire, Request::TuiConnect(connect.clone())).await? {
                        None => break,
                        Some(Reply::TuiConnect(Connection::Pairing { short_code: code })) if code == *short_code => {}
                        Some(Reply::TuiConnect(paired @ Connection::Paired { .. })) => connection = paired,
                        _ => return Err(failure(ErrorCode::RpcFailed)),
                    }
                }
            }
            Ok(Reply::TuiConnect(connection))
        }
        (Request::TuiExecute(query), Reply::TuiExecute(execution)) => {
            observe(wire, budget, query.session_id().clone(), execution, Goal::Completion)
                .await
                .map(Reply::TuiExecute)
        }
        (Request::TuiGetResult(query), Reply::TuiGetResult(execution)) => {
            let (session_id, after_seq) = match query {
                GetResult::ByExecution {
                    session_id,
                    execution_id,
                    after_seq,
                    ..
                } => {
                    if execution_id != execution.execution_id {
                        return Err(failure(ErrorCode::RpcFailed));
                    }
                    // Following an execution without a cursor waits for a
                    // change from this snapshot until the execution settles.
                    let after_seq = after_seq.or_else(|| (!settled(execution.status)).then_some(execution.seq));
                    (session_id, after_seq)
                }
                // Recovery by request key returns the receipt at once.
                GetResult::ByRequest {
                    session_id, after_seq, ..
                } => (session_id, after_seq),
            };
            observe(wire, budget, session_id, execution, Goal::Progress(after_seq))
                .await
                .map(Reply::TuiGetResult)
        }
        _ => Err(failure(ErrorCode::RpcFailed)),
    }
}

// A settled execution changes only through a draw acknowledgement, which a
// reader follows with an explicit cursor.
fn settled(status: ExecutionStatus) -> bool {
    match status {
        ExecutionStatus::Accepted
        | ExecutionStatus::Running
        | ExecutionStatus::AwaitingApproval
        | ExecutionStatus::Proposed => false,
        ExecutionStatus::Withdrawn
        | ExecutionStatus::Unknown
        | ExecutionStatus::Partial
        | ExecutionStatus::Rejected
        | ExecutionStatus::Expired
        | ExecutionStatus::Succeeded
        | ExecutionStatus::Failed
        | ExecutionStatus::TimedOut
        | ExecutionStatus::Cancelled => true,
    }
}

enum Goal {
    Completion,
    Progress(Option<u64>),
}

impl Goal {
    fn pending(&self, current: &Execution) -> bool {
        match self {
            Self::Completion => match current.status {
                ExecutionStatus::Accepted | ExecutionStatus::Running => true,
                // The host needs this receipt immediately so it can direct the
                // operator to the window and follow the same execution by ID.
                ExecutionStatus::AwaitingApproval
                | ExecutionStatus::Proposed
                | ExecutionStatus::Withdrawn
                | ExecutionStatus::Unknown
                | ExecutionStatus::Partial
                | ExecutionStatus::Rejected
                | ExecutionStatus::Expired
                | ExecutionStatus::Succeeded
                | ExecutionStatus::Failed
                | ExecutionStatus::TimedOut
                | ExecutionStatus::Cancelled => false,
            },
            // A draw acknowledgement can still advance an explicit cursor
            // after execution has finished.
            Self::Progress(after) => after.is_some_and(|seq| current.seq <= seq),
        }
    }
}

async fn observe(
    wire: &(impl Wire + Sync),
    mut budget: Budget,
    session_id: SessionId,
    mut latest: Execution,
    goal: Goal,
) -> Result<Execution, Failure> {
    // Even recovery by request key switches to the execution ID after the
    // first receipt. Never send another execute once the TUI has admitted it.
    while goal.pending(&latest) {
        let query = GetResult::ByExecution {
            session_id: session_id.clone(),
            execution_id: latest.execution_id.clone(),
            wait_ms: 0_u16.try_into().map_err(failure)?,
            after_seq: Some(latest.seq),
        };
        match budget.poll(wire, Request::TuiGetResult(query)).await? {
            None => break,
            Some(Reply::TuiGetResult(next)) if next.execution_id == latest.execution_id && next.seq >= latest.seq => {
                latest = next;
            }
            _ => return Err(failure(ErrorCode::RpcFailed)),
        }
    }
    Ok(latest)
}

struct Budget {
    deadline: Instant,
    immediate: bool,
    last_poll: bool,
}

impl Budget {
    fn new(wait_ms: u16) -> Self {
        Self {
            deadline: Instant::now() + Duration::from_millis(wait_ms.into()),
            immediate: wait_ms == 0,
            last_poll: false,
        }
    }

    async fn receipt(&self, wire: &(impl Wire + Sync), request: &Request) -> Result<Reply, Failure> {
        if self.immediate {
            // Even an immediate read needs one transport-bounded round trip.
            return wire.call(request.clone()).await;
        }
        let execute = matches!(request, Request::TuiExecute(_));
        let mut minimum_delay = Duration::ZERO;
        loop {
            let response = timeout_at(self.deadline, wire.call(request.clone())).await;
            let busy = match response {
                Err(_) if execute => return Err(failure(ErrorCode::AdmissionUnknown)),
                Err(_) => return Err(failure(ErrorCode::DeadlineExceeded)),
                Ok(Err(error)) if execute && error.code.retry_within_wait() => error,
                Ok(result) => return result,
            };
            let delay = busy
                .retry_after_ms
                .map(|ms| Duration::from_millis(ms.into()))
                .unwrap_or(POLL_INTERVAL);
            let retry_at = Instant::now() + delay.max(minimum_delay);
            if retry_at >= self.deadline {
                return Err(busy);
            }
            sleep_until(retry_at).await;
            if Instant::now() >= self.deadline {
                return Err(busy);
            }
            // Honor a short first hint without exhausting the connection's burst.
            minimum_delay = POLL_INTERVAL;
        }
    }

    async fn poll(&mut self, wire: &(impl Wire + Sync), request: Request) -> Result<Option<Reply>, Failure> {
        let now = Instant::now();
        let remaining = self.deadline.saturating_duration_since(now);
        if remaining.is_zero() {
            return Ok(None);
        }
        if self.last_poll {
            sleep_until(self.deadline).await;
            return Ok(None);
        }
        // A short budget still gets one read near its end. Reserve a little
        // time for its reply and never spin on the remaining fraction.
        let delay = if remaining <= POLL_INTERVAL {
            self.last_poll = true;
            remaining - (remaining / 10).min(Duration::from_millis(5))
        } else {
            POLL_INTERVAL
        };
        sleep_until(now + delay).await;
        if Instant::now() >= self.deadline {
            return Ok(None);
        }
        // If a read stalls, the last known state is still a valid receipt.
        timeout_at(self.deadline, wire.call(request)).await.ok().transpose()
    }
}

#[cfg(test)]
mod tests;
