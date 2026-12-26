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

use std::time::Duration;

use rocketmq_tui_protocol::{ClusterListParams, ClusterSummary, SessionId};

use super::*;

const COUNTS: QuerySummary = QuerySummary::ClusterList(ClusterSummary {
    brokers: 3,
    instances: 3,
    missing_stats: 1,
});

fn request(key: usize, cluster: &str, wait_ms: u16) -> Execute {
    Execute::ClusterList {
        session_id: SessionId::from_bytes([1; 16]),
        request_key: format!("key_{key}").try_into().unwrap(),
        params: ClusterListParams {
            cluster_name: Some(cluster.to_owned().try_into().unwrap()),
        },
        wait_ms: wait_ms.try_into().unwrap(),
    }
}

fn by_key(key: usize) -> GetResult {
    GetResult::ByRequest {
        session_id: SessionId::from_bytes([1; 16]),
        request_key: format!("key_{key}").try_into().unwrap(),
        wait_ms: Default::default(),
        after_seq: None,
    }
}

#[test]
fn a_lost_receipt_can_be_recovered_only_on_the_original_connection() {
    let mut ledger = Ledger::default();
    let now = Instant::now();
    assert_eq!(ledger.get(&by_key(1), now), Err(ErrorCode::NotFound));
    let first = ledger.start(request(1, " east ", 0), 42, now).unwrap();
    assert_eq!(first.execution_id.as_str(), "e_42");
    assert_eq!(first.status, ExecutionStatus::Running);
    assert_eq!(ledger.get(&by_key(1), now).unwrap(), first);
    let query = GetResult::ByExecution {
        session_id: SessionId::from_bytes([1; 16]),
        execution_id: first.execution_id.clone(),
        wait_ms: Default::default(),
        after_seq: Some(0),
    };
    assert_eq!(ledger.get(&query, now).unwrap(), first);

    let retry = request(1, "east", 1_000);
    assert_eq!(ledger.retry(&retry, now).unwrap().unwrap(), first);
    assert_eq!(ledger.start(retry.clone(), 43, now).unwrap(), first);
    assert_eq!(ledger.retry(&request(1, "west", 0), now), Err(ErrorCode::KeyConflict));
    assert_eq!(ledger.start(request(2, "east", 0), 43, now), Err(ErrorCode::Busy));
    assert_eq!(ledger.get(&by_key(2), now), Err(ErrorCode::NotFound));

    let mut replacement = Ledger::default();
    assert_eq!(replacement.get(&query, now), Err(ErrorCode::NotFound));
    assert_eq!(replacement.get(&by_key(1), now), Err(ErrorCode::NotFound));
    assert_eq!(replacement.retry(&retry, now), Ok(None));
}

#[test]
fn preemption_and_completion_are_each_final_and_ignore_late_events() {
    let mut ledger = Ledger::default();
    let now = Instant::now();
    let first = ledger.start(request(1, "east", 0), 1, now).unwrap();
    ledger.progress(1);
    let progress = ledger.get(&by_key(1), now).unwrap();
    assert_eq!(progress.seq, first.seq + 1);
    assert_eq!(progress.result_seq, 0);

    let reason = CancellationReason::PreemptedByUser;
    let stopped = ledger.finish(1, QueryTerminalEvent::Cancelled(reason), now).unwrap();
    assert_eq!(stopped.status, ExecutionStatus::Cancelled);
    assert_eq!(stopped.reason, Some(reason));
    assert_eq!(stopped.seq, progress.seq + 1);
    assert_eq!(ledger.start(request(2, "east", 0), 1, now), Err(ErrorCode::KeyConflict));
    let second = ledger.start(request(2, "east", 0), 2, now).unwrap();
    ledger.progress(1);
    assert_eq!(
        ledger.finish(1, QueryTerminalEvent::Succeeded(COUNTS), now).unwrap(),
        stopped
    );
    assert_eq!(ledger.get(&by_key(2), now).unwrap(), second);

    let done = ledger.finish(2, QueryTerminalEvent::Succeeded(COUNTS), now).unwrap();
    assert_eq!(done.status, ExecutionStatus::Succeeded);
    assert_eq!(done.result_seq, 1);
    assert_eq!(done.summary, Some(COUNTS));
    assert!(!done.is_rendered());
    ledger.progress(2);
    let cancel = QueryTerminalEvent::Cancelled(CancellationReason::CancelledByAgent);
    assert_eq!(ledger.finish(2, cancel, now).unwrap(), done);
    assert_eq!(ledger.by_id(&done.execution_id, now).unwrap(), done);
    for (local_id, result_seq) in [(1, 1), (2, 0), (2, 2)] {
        ledger.rendered(Drawn {
            snapshot: Snapshot {
                local_id,
                result_seq,
                summary: COUNTS.into(),
            },
            view: View::Table,
        });
    }
    assert_eq!(ledger.get(&by_key(2), now).unwrap(), done);
    assert_eq!(ledger.get(&by_key(1), now).unwrap(), stopped);
}

#[test]
fn failures_and_timeouts_keep_their_original_ids_and_typed_codes() {
    let mut ledger = Ledger::default();
    let now = Instant::now();
    let first = ledger.start(request(1, "east", 0), 1, now).unwrap();
    let failed = ledger
        .finish(1, QueryTerminalEvent::Failed(ErrorCode::RpcFailed), now)
        .unwrap();
    assert_eq!(failed.execution_id, first.execution_id);
    assert_eq!(failed.status, ExecutionStatus::Failed);
    assert_eq!(failed.code, Some(ErrorCode::RpcFailed));
    let second = ledger.start(request(2, "east", 0), 2, now).unwrap();
    let timed_out = ledger.finish(2, QueryTerminalEvent::TimedOut, now).unwrap();
    assert_eq!(timed_out.execution_id, second.execution_id);
    assert_eq!(timed_out.status, ExecutionStatus::TimedOut);
    assert_eq!(timed_out.code, Some(ErrorCode::DeadlineExceeded));
}

#[test]
fn reading_or_cancelling_a_result_never_extends_its_lifetime() {
    let mut ledger = Ledger::default();
    let start = Instant::now();
    let finish = start + Duration::from_secs(1);
    let deadline = finish + RESULT_TTL;
    let key = request(1, "east", 0);
    ledger.start(key.clone(), 1, start).unwrap();
    let cancel = || QueryTerminalEvent::Cancelled(CancellationReason::CancelledByAgent);
    let result = ledger.finish(1, cancel(), finish).unwrap();
    let last = deadline - Duration::from_millis(1);
    assert_eq!(ledger.finish(1, cancel(), last).unwrap(), result);
    assert_eq!(ledger.get(&by_key(1), last).unwrap(), result);
    assert_eq!(
        ledger.by_id(&result.execution_id, deadline),
        Err(ErrorCode::ResultExpired)
    );
    assert_eq!(ledger.get(&by_key(1), deadline), Err(ErrorCode::ResultExpired));
    assert_eq!(ledger.start(key, 2, deadline), Err(ErrorCode::ResultExpired));
    assert!(ledger.finish(1, cancel(), deadline).is_none());
}

#[test]
fn evicted_results_still_reserve_keys_even_when_the_connection_is_full() {
    let mut ledger = Ledger::default();
    let now = Instant::now();
    for key in 0..MAX_REQUEST_KEYS {
        ledger.start(request(key, "east", 0), key as u64, now).unwrap();
        ledger
            .finish(key as u64, QueryTerminalEvent::Succeeded(COUNTS), now)
            .unwrap();
    }
    let oldest = MAX_REQUEST_KEYS - MAX_RESULTS;
    assert_eq!(ledger.get(&by_key(oldest - 1), now), Err(ErrorCode::ResultExpired));
    assert_eq!(
        ledger.get(&by_key(oldest), now).unwrap().status,
        ExecutionStatus::Succeeded
    );
    assert_eq!(ledger.retry(&request(0, "east", 0), now), Err(ErrorCode::ResultExpired));
    assert_eq!(
        ledger.retry(&request(oldest, "west", 0), now),
        Err(ErrorCode::KeyConflict)
    );
    assert!(ledger.retry(&request(oldest, "east", 0), now).unwrap().is_some());
    let new = request(MAX_REQUEST_KEYS, "east", 0);
    assert_eq!(
        ledger.start(new, MAX_REQUEST_KEYS as u64, now),
        Err(ErrorCode::Backpressure)
    );
    assert_eq!(ledger.get(&by_key(MAX_REQUEST_KEYS), now), Err(ErrorCode::NotFound));
}
