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

use std::collections::VecDeque;
use std::sync::Mutex;

use rocketmq_tui_protocol::{Cancel, Connect, Execute, Permission, SetView};
use tokio::time::{advance, sleep};

use super::*;

type Exchange = (Request, u64, Result<Reply, Failure>);

struct Script {
    steps: Mutex<VecDeque<Exchange>>,
    pairing: bool,
}

impl Script {
    fn new(steps: impl IntoIterator<Item = Exchange>) -> Self {
        Self {
            steps: Mutex::new(steps.into_iter().collect()),
            pairing: false,
        }
    }

    fn complete(&self) {
        assert!(self.steps.lock().unwrap().is_empty());
    }
}

impl Wire for Script {
    async fn call(&self, request: Request) -> Result<Reply, Failure> {
        let (expected, delay, result) = self.steps.lock().unwrap().pop_front().expect("unexpected IPC call");
        assert_eq!(request, expected);
        if delay > 0 {
            sleep(Duration::from_millis(delay)).await;
        }
        result
    }

    fn saw_pairing(&self) -> bool {
        self.pairing
    }
}

fn execute(wait: u16) -> Request {
    Request::TuiExecute(Execute::ClusterList {
        session_id: SessionId::from_bytes([1; 16]),
        request_key: "lookup".to_owned().try_into().unwrap(),
        params: Default::default(),
        wait_ms: wait.try_into().unwrap(),
    })
}

fn read(wait: u16, after_seq: Option<u64>) -> Request {
    Request::TuiGetResult(GetResult::ByExecution {
        session_id: SessionId::from_bytes([1; 16]),
        execution_id: "e_one".to_owned().try_into().unwrap(),
        wait_ms: wait.try_into().unwrap(),
        after_seq,
    })
}

fn snapshot(status: ExecutionStatus, seq: u64) -> Execution {
    Execution {
        execution_id: "e_one".to_owned().try_into().unwrap(),
        status,
        seq,
        result_seq: u64::from(status == ExecutionStatus::Succeeded),
        rendered_seq: 0,
        view: None,
        reason: None,
        code: None,
        summary: None,
        proposal: None,
    }
}

#[tokio::test(start_paused = true)]
async fn fast_execution_keeps_the_execute_reply_and_polls_only_the_receipt() {
    let done = snapshot(ExecutionStatus::Succeeded, 2);
    let wire = Script::new([
        (
            execute(100),
            5,
            Ok(Reply::TuiExecute(snapshot(ExecutionStatus::Running, 1))),
        ),
        (read(0, Some(1)), 1, Ok(Reply::TuiGetResult(done.clone()))),
    ]);
    let start = Instant::now();
    assert_eq!(dispatch(&wire, execute(100)).await, Ok(Reply::TuiExecute(done)));
    assert!(start.elapsed() <= Duration::from_millis(100));
    wire.complete();
}

#[tokio::test(start_paused = true)]
async fn awaiting_approval_returns_immediately_and_only_get_result_follows_the_cursor() {
    let request = Request::TuiExecute(Execute::ConsumerStartMonitoring {
        session_id: SessionId::from_bytes([1; 16]),
        request_key: "monitor".to_owned().try_into().unwrap(),
        params: Default::default(),
        wait_ms: Default::default(),
    });
    let pending = snapshot(ExecutionStatus::AwaitingApproval, 1);
    let rejected = Reply::TuiGetResult(snapshot(ExecutionStatus::Rejected, 2));
    let wire = Script::new([
        (request.clone(), 0, Ok(Reply::TuiExecute(pending.clone()))),
        (read(500, Some(1)), 0, Ok(Reply::TuiGetResult(pending.clone()))),
        (read(0, Some(1)), 0, Ok(rejected.clone())),
    ]);
    let start = Instant::now();
    assert_eq!(dispatch(&wire, request).await, Ok(Reply::TuiExecute(pending)));
    assert!(start.elapsed().is_zero());
    assert_eq!(dispatch(&wire, read(500, Some(1))).await, Ok(rejected));
    wire.complete();
}

#[tokio::test(start_paused = true)]
async fn busy_hints_admission_and_slow_reads_share_the_original_deadline() {
    let progress = snapshot(ExecutionStatus::Running, 2);
    let wire = Script::new([
        (
            execute(800),
            20,
            Err(Failure {
                code: ErrorCode::Busy,
                retry_after_ms: Some(50),
            }),
        ),
        (
            execute(800),
            50,
            Err(Failure {
                code: ErrorCode::UserBusy,
                retry_after_ms: Some(300),
            }),
        ),
        (
            execute(800),
            20,
            Ok(Reply::TuiExecute(snapshot(ExecutionStatus::Accepted, 1))),
        ),
        (read(0, Some(1)), 10, Ok(Reply::TuiGetResult(progress.clone()))),
        (
            read(0, Some(2)),
            400,
            Ok(Reply::TuiGetResult(snapshot(ExecutionStatus::Succeeded, 3))),
        ),
    ]);
    let start = Instant::now();
    assert_eq!(dispatch(&wire, execute(800)).await, Ok(Reply::TuiExecute(progress)));
    assert_eq!(start.elapsed(), Duration::from_millis(800));
    wire.complete();
}

#[tokio::test(start_paused = true)]
async fn no_retry_on_backpressure_uncertain_admission_or_a_hint_outside_the_budget() {
    for code in [
        ErrorCode::Backpressure,
        ErrorCode::RateLimited,
        ErrorCode::AdmissionUnknown,
        ErrorCode::Busy,
    ] {
        let refusal = Failure {
            code,
            retry_after_ms: Some(if code == ErrorCode::Busy { 500 } else { 10 }),
        };
        let wire = Script::new([(execute(500), 0, Err(refusal.clone()))]);
        assert_eq!(dispatch(&wire, execute(500)).await, Err(refusal));
        wire.complete();
    }
}

#[tokio::test(start_paused = true)]
async fn a_lost_receipt_never_replays_execution_and_zero_wait_still_gets_one_receipt() {
    let running = Reply::TuiExecute(snapshot(ExecutionStatus::Running, 1));
    let wire = Script::new([
        (execute(50), 70, Ok(running.clone())),
        (execute(0), 70, Ok(running.clone())),
        (execute(0), 0, Err(failure(ErrorCode::Busy))),
    ]);
    assert_eq!(
        dispatch(&wire, execute(50)).await,
        Err(failure(ErrorCode::AdmissionUnknown))
    );
    assert_eq!(dispatch(&wire, execute(0)).await, Ok(running));
    assert_eq!(dispatch(&wire, execute(0)).await, Err(failure(ErrorCode::Busy)));
    wire.complete();
}

#[tokio::test(start_paused = true)]
async fn recovery_by_key_can_follow_a_late_draw_after_completion() {
    let by_key = Request::TuiGetResult(GetResult::ByRequest {
        session_id: SessionId::from_bytes([1; 16]),
        request_key: "lookup".to_owned().try_into().unwrap(),
        wait_ms: Default::default(),
        after_seq: Some(2),
    });
    let done = snapshot(ExecutionStatus::Succeeded, 2);
    let drawn = Execution {
        seq: 3,
        rendered_seq: 1,
        ..done.clone()
    };
    let wire = Script::new([
        (by_key.clone(), 0, Ok(Reply::TuiGetResult(done.clone()))),
        (read(0, Some(2)), 0, Ok(Reply::TuiGetResult(done))),
        (read(0, Some(2)), 0, Ok(Reply::TuiGetResult(drawn.clone()))),
    ]);
    assert_eq!(dispatch(&wire, by_key).await, Ok(Reply::TuiGetResult(drawn)));
    wire.complete();
}

#[tokio::test(start_paused = true)]
async fn new_progress_or_a_settled_result_returns_immediately_otherwise_reads_wait() {
    let state = Reply::TuiGetResult(snapshot(ExecutionStatus::Running, 3));
    let done = Reply::TuiGetResult(snapshot(ExecutionStatus::Succeeded, 4));
    let wire = Script::new([
        (read(500, Some(2)), 0, Ok(state.clone())),
        // A cursor at the current sequence waits for a change.
        (read(500, Some(3)), 0, Ok(state.clone())),
        (read(0, Some(3)), 0, Ok(state.clone())),
        (read(0, Some(3)), 0, Ok(state.clone())),
        // Without a cursor, an unsettled execution also waits, here until it completes.
        (read(500, None), 0, Ok(state.clone())),
        (read(0, Some(3)), 0, Ok(state.clone())),
        (read(0, Some(3)), 0, Ok(done.clone())),
        // A settled execution is returned at once.
        (read(500, None), 0, Ok(done.clone())),
    ]);
    let start = Instant::now();
    for cursor in [Some(2), Some(3)] {
        assert_eq!(dispatch(&wire, read(500, cursor)).await, Ok(state.clone()));
    }
    assert_eq!(start.elapsed(), Duration::from_millis(500));
    assert_eq!(dispatch(&wire, read(500, None)).await, Ok(done.clone()));
    assert!(start.elapsed() < Duration::from_millis(1_000));
    let settled = Instant::now();
    assert_eq!(dispatch(&wire, read(500, None)).await, Ok(done));
    assert!(settled.elapsed().is_zero());
    wire.complete();
}

#[tokio::test(start_paused = true)]
async fn dropping_a_stalled_wait_leaves_the_query_available_to_the_next_reader() {
    let done = Reply::TuiGetResult(snapshot(ExecutionStatus::Succeeded, 2));
    let wire = Script::new([
        (
            execute(3000),
            0,
            Ok(Reply::TuiExecute(snapshot(ExecutionStatus::Running, 1))),
        ),
        (read(0, Some(1)), 1000, Ok(done.clone())),
        (read(500, Some(1)), 0, Ok(done.clone())),
    ]);
    tokio::select! {
        _ = sleep(Duration::from_millis(300)) => {}
        _ = dispatch(&wire, execute(3000)) => panic!("expected the result wait to be pending"),
    }
    advance(Duration::from_secs(4)).await;
    assert_eq!(dispatch(&wire, read(500, Some(1))).await, Ok(done));
    wire.complete();
}

#[tokio::test(start_paused = true)]
async fn only_an_existing_pairing_waits_for_approval_and_contention_is_not_retried() {
    let request = Request::TuiConnect(Connect {
        session_id: SessionId::from_bytes([1; 16]),
        wait_ms: Default::default(),
    });
    let pending = Reply::TuiConnect(Connection::Pairing {
        short_code: "123456".into(),
    });
    let approved = Reply::TuiConnect(Connection::Paired {
        context: "test".into(),
        permission: Permission::QueryOnly,
        expires_in_ms: 1000,
    });
    let mut wire = Script::new([
        (request.clone(), 0, Err(failure(ErrorCode::Busy))),
        (request.clone(), 0, Ok(pending.clone())),
        (request.clone(), 0, Ok(pending.clone())),
        (request.clone(), 0, Ok(approved.clone())),
    ]);
    let start = Instant::now();
    assert_eq!(dispatch(&wire, request.clone()).await, Err(failure(ErrorCode::Busy)));
    assert_eq!(dispatch(&wire, request.clone()).await, Ok(pending));
    assert!(start.elapsed().is_zero());
    wire.pairing = true;
    assert_eq!(dispatch(&wire, request).await, Ok(approved));
    wire.complete();
}

#[tokio::test(start_paused = true)]
async fn view_changes_require_the_matching_drawn_result_and_never_poll_or_retry() {
    let change = |view| {
        Request::TuiSetView(SetView {
            session_id: SessionId::from_bytes([1; 16]),
            execution_id: "e_one".to_owned().try_into().unwrap(),
            view,
        })
    };
    let chart = change(ViewMode::Chart);
    let table = change(ViewMode::Table);
    let drawn = Execution {
        view: Some(View::LagHistory),
        result_seq: 2,
        rendered_seq: 2,
        ..snapshot(ExecutionStatus::Running, 5)
    };
    let mut wrong_id = drawn.clone();
    wrong_id.execution_id = "e_other".to_owned().try_into().unwrap();
    let mut missing = drawn.clone();
    missing.view = None;
    let mut stale = drawn.clone();
    stale.rendered_seq = 1;
    for (request, reply) in [
        (chart.clone(), Reply::TuiSetView(wrong_id)),
        (chart.clone(), Reply::TuiSetView(missing)),
        (chart.clone(), Reply::TuiSetView(stale)),
        (chart.clone(), Reply::TuiGetResult(drawn.clone())),
        (table.clone(), Reply::TuiSetView(drawn.clone())),
    ] {
        let wire = Script::new([(request.clone(), 0, Ok(reply))]);
        assert_eq!(dispatch(&wire, request).await, Err(failure(ErrorCode::RpcFailed)));
        wire.complete();
    }
    let actual = Reply::TuiSetView(drawn);
    let wire = Script::new([
        (chart.clone(), 0, Ok(actual.clone())),
        (table.clone(), 0, Err(failure(ErrorCode::UserBusy))),
    ]);
    assert_eq!(dispatch(&wire, chart).await, Ok(actual));
    assert_eq!(dispatch(&wire, table).await, Err(failure(ErrorCode::UserBusy)));
    wire.complete();
}

#[tokio::test(start_paused = true)]
async fn mismatched_replies_are_discarded_even_for_explicit_cancellation() {
    let cancel = Request::TuiCancel(Cancel {
        session_id: SessionId::from_bytes([1; 16]),
        execution_id: "e_one".to_owned().try_into().unwrap(),
    });
    let other = Execution {
        execution_id: "e_other".to_owned().try_into().unwrap(),
        ..snapshot(ExecutionStatus::Cancelled, 2)
    };
    let wire = Script::new([
        (cancel.clone(), 0, Ok(Reply::TuiCancel(other.clone()))),
        (read(0, None), 0, Ok(Reply::TuiGetResult(other.clone()))),
        (execute(0), 0, Ok(Reply::TuiGetResult(other.clone()))),
        (
            execute(500),
            0,
            Ok(Reply::TuiExecute(snapshot(ExecutionStatus::Running, 1))),
        ),
        (read(0, Some(1)), 0, Ok(Reply::TuiGetResult(other))),
        (
            read(500, Some(2)),
            0,
            Ok(Reply::TuiGetResult(snapshot(ExecutionStatus::Running, 2))),
        ),
        (
            read(0, Some(2)),
            0,
            Ok(Reply::TuiGetResult(snapshot(ExecutionStatus::Running, 1))),
        ),
    ]);
    for request in [cancel, read(0, None), execute(0), execute(500), read(500, Some(2))] {
        assert_eq!(dispatch(&wire, request).await, Err(failure(ErrorCode::RpcFailed)));
    }
    wire.complete();
}
