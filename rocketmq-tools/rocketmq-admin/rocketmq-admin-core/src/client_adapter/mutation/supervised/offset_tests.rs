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

use super::super::tests::{CountingMutationAdmin, OffsetFault};
use super::*;
use std::future::ready;
use std::sync::atomic::{AtomicUsize, Ordering};

fn plan(offsets: &[(i64, i64)]) -> OffsetResetPlan {
    let targets = offsets
        .iter()
        .enumerate()
        .map(|(id, &(current, target))| ResolvedOffsetResetTarget {
            broker_addr: "192.0.2.1:10911".to_owned(),
            row: OffsetResetPreviewRow {
                broker_name: "broker-a".to_owned(),
                queue_id: id as i32,
                current_offset: current,
                planned_offset: target,
                delta: target - current,
                changed: current != target,
            },
        })
        .collect();
    OffsetResetPlan::try_new(
        Arc::new(MutationPlanSeal),
        "cluster-a".into(),
        "orders".into(),
        "order-worker".into(),
        OffsetSelection::Timestamp {
            timestamp: 1000,
            force: false,
        },
        targets,
        vec![],
    )
    .unwrap()
}

fn assert_unsent(row: &OffsetResetTargetReport) {
    assert_eq!(row.applied, Some(false));
    assert!(row.changed);
    assert_eq!(row.observed_offset, None);
    assert_eq!(row.failure, None);
}

#[tokio::test]
async fn a_stop_between_requests_keeps_the_receipt_and_does_not_read_or_write_skips() {
    let fake = CountingMutationAdmin::new(4);
    let plan = plan(&[(11_800, 11_200), (8, 8), (14, 5), (42, 41)]);
    let mut stop = || fake.reset_calls.load(Ordering::SeqCst) == 1;
    let result = dispatch(&fake, &plan, Some(&mut stop), |target| {
        assert_eq!(target.row.queue_id, 0);
        ready(Ok(11_200))
    })
    .await;
    assert_eq!(fake.reset_calls.load(Ordering::SeqCst), 1);
    assert_eq!(result.targets.len(), 4);
    let verified = &result.targets[0];
    assert_eq!(verified.applied, Some(true));
    assert_eq!(verified.observed_offset, Some(11_200));
    assert_eq!(verified.failure, None);
    let skip = &result.targets[1];
    assert_eq!(skip.applied, Some(false));
    assert!(!skip.changed);
    assert_eq!(skip.observed_offset, Some(8));
    assert_unsent(&result.targets[2]);
    assert_unsent(&result.targets[3]);
}

#[tokio::test]
async fn cancellation_before_the_first_write_never_dispatches() {
    let fake = CountingMutationAdmin::new(2);
    let plan = plan(&[(3, 2), (4, 1)]);
    let result = dispatch(&fake, &plan, Some(&mut || true), |_| {
        ready(Err(ReadFailure::Transport(false)))
    })
    .await;
    assert_eq!(fake.reset_calls.load(Ordering::SeqCst), 0);
    result.targets.iter().for_each(assert_unsent);
}

#[tokio::test]
async fn conflict_and_unknown_stop_later_writes_even_when_the_follow_up_read_matches() {
    for fault in [OffsetFault::Conflict(1), OffsetFault::LostReply(1)] {
        let mut fake = CountingMutationAdmin::new(3);
        fake.offset_fault = Some(fault);
        let plan = plan(&[(10, 7), (11_800, 11_200), (20, 19)]);
        let reads = AtomicUsize::new(0);
        let result = dispatch(&fake, &plan, Some(&mut || false), |target| {
            reads.fetch_add(1, Ordering::SeqCst);
            ready(Ok(target.row.planned_offset))
        })
        .await;
        assert_eq!(fake.reset_calls.load(Ordering::SeqCst), 2);
        assert_eq!(result.targets[0].applied, Some(true));
        let failed = &result.targets[1];
        assert!(!failed.changed);
        assert!(!failed.retryable);
        match fault {
            OffsetFault::Conflict(_) => {
                assert_eq!(reads.load(Ordering::SeqCst), 1);
                assert_eq!(failed.applied, Some(false));
                assert_eq!(failed.observed_offset, Some(11_820));
                assert_eq!(failed.failure, Some(MutationFailureCode::Conflict));
            }
            OffsetFault::LostReply(_) => {
                assert_eq!(reads.load(Ordering::SeqCst), 2);
                assert_eq!(failed.applied, None);
                assert_eq!(failed.observed_offset, Some(11_200));
                assert_eq!(failed.failure, Some(MutationFailureCode::Unavailable));
            }
        }
        assert_unsent(&result.targets[2]);
    }
}

#[tokio::test]
async fn verification_retries_a_failed_read_once_but_never_replays_the_write() {
    for failures in 0..=2 {
        let fake = CountingMutationAdmin::new(2);
        let plan = plan(&[(10, 7), (8, 6)]);
        let reads = AtomicUsize::new(0);
        let result = dispatch(&fake, &plan, Some(&mut || false), |target| {
            let attempt = reads.fetch_add(1, Ordering::SeqCst);
            ready(if attempt < failures {
                Err(ReadFailure::Transport(true))
            } else if failures == 0 {
                Ok(9) // Mismatch must stop immediately.
            } else {
                Ok(target.row.planned_offset)
            })
        })
        .await;
        assert_eq!(result.targets[0].applied, Some(true));
        if failures == 1 {
            assert_eq!(fake.reset_calls.load(Ordering::SeqCst), 2);
            assert_eq!(reads.load(Ordering::SeqCst), 3);
            assert!(result
                .targets
                .iter()
                .all(|r| r.applied == Some(true) && r.failure.is_none()));
        } else {
            assert_eq!(fake.reset_calls.load(Ordering::SeqCst), 1);
            assert_eq!(reads.load(Ordering::SeqCst), if failures == 0 { 1 } else { 2 });
            assert_eq!(result.targets[0].failure, Some(MutationFailureCode::VerificationFailed));
            assert_eq!(result.targets[0].observed_offset, (failures == 0).then_some(9));
            assert_unsent(&result.targets[1]);
        }
    }
}
