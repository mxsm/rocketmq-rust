// Copyright 2023 The RocketMQ Rust Authors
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

use rocketmq_protocol::code::response_code::ResponseCode;
use rocketmq_protocol::protocol::remoting_command::RemotingCommand;
use std::error::Error as _;
use std::sync::Arc;
use std::sync::Barrier;
use std::time::Duration;

use super::pending_request_table::PendingRequestCompletion;
use super::pending_request_table::PendingRequestGuard;
use super::pending_request_table::PendingRequestLimits;
use super::pending_request_table::PendingRequestRegistrationResult;
use super::pending_request_table::PendingRequestTable;
use super::pending_request_table::PendingResponseDisposition;
use crate::deadline::RequestDeadline;

fn registered(registration_result: PendingRequestRegistrationResult) -> PendingRequestGuard {
    match registration_result {
        PendingRequestRegistrationResult::Registered(guard) => guard,
        PendingRequestRegistrationResult::DeadlineExpired => panic!("registration deadline expired"),
        PendingRequestRegistrationResult::SessionClosed => panic!("registration owner closed"),
        PendingRequestRegistrationResult::QueueSaturated => panic!("registration queue saturated"),
        PendingRequestRegistrationResult::OperationalFailure(_) => panic!("registration failed operationally"),
    }
}

fn is_rejected(registration_result: &PendingRequestRegistrationResult) -> bool {
    !matches!(registration_result, PendingRequestRegistrationResult::Registered(_))
}

fn response(completion: PendingRequestCompletion) -> RemotingCommand {
    match completion {
        PendingRequestCompletion::Response(response) => response,
        PendingRequestCompletion::DeadlineExpired => panic!("request deadline expired"),
        PendingRequestCompletion::Cancelled => panic!("request was cancelled"),
        PendingRequestCompletion::SessionClosed => panic!("request session closed"),
        PendingRequestCompletion::OperationalFailure(_) => panic!("request failed operationally"),
        PendingRequestCompletion::WriteFailed(_) => panic!("request write failed"),
    }
}

#[tokio::test]
async fn closed_dynamic_parent_is_reported_as_session_closed_without_capacity_rejection() {
    use rocketmq_runtime::{BudgetLimit, FullPolicy, ResourceBudgetTree};
    let tree = ResourceBudgetTree::new("process", BudgetLimit::new(8, 800, FullPolicy::Reject)).unwrap();
    let key = tree
        .root()
        .register_dynamic_child("session", BudgetLimit::new(4, 400, FullPolicy::Reject))
        .unwrap();
    let table =
        PendingRequestTable::try_with_limits_and_budget(PendingRequestLimits::default(), &key.budget()).unwrap();
    key.close();
    let (sender, receiver) = tokio::sync::oneshot::channel();
    assert!(matches!(
        table.register_with_bytes(1, RequestDeadline::from_timeout_millis(3_000), 8, sender),
        PendingRequestRegistrationResult::SessionClosed
    ));
    assert!(receiver.await.is_err());
    assert_eq!(table.usage().rejected_count, 0);
    assert_eq!(table.usage().rejected_bytes, 0);
    assert_eq!(tree.root().snapshot().current_count, 0);
}

#[tokio::test]
async fn response_completion_is_exactly_once_and_releases_the_reservation() {
    let table = PendingRequestTable::new();
    let (sender, receiver) = tokio::sync::oneshot::channel();
    let guard = registered(table.register(7, RequestDeadline::from_timeout_millis(3_000), sender));

    assert_eq!(table.len(), 1);
    assert_eq!(
        table.complete_response(
            7,
            RemotingCommand::create_response_command_with_code(ResponseCode::Success)
        ),
        PendingResponseDisposition::Completed
    );
    assert_eq!(
        table.complete_response(
            7,
            RemotingCommand::create_response_command_with_code(ResponseCode::SystemError)
        ),
        PendingResponseDisposition::Late
    );

    let response = response(receiver.await.expect("completion should notify the waiter"));
    assert_eq!(response.code(), ResponseCode::Success.to_i32());
    assert_eq!(table.len(), 0);
    drop(guard);
    assert_eq!(table.len(), 0);
}

#[tokio::test]
async fn expiring_ten_thousand_requests_completes_every_waiter_and_releases_every_reservation() {
    const REQUESTS: usize = 10_000;

    let table = PendingRequestTable::with_capacity(REQUESTS);
    let mut receivers = Vec::with_capacity(REQUESTS);
    let mut guards = Vec::with_capacity(REQUESTS);
    for opaque in 0..REQUESTS as i32 {
        let (sender, receiver) = tokio::sync::oneshot::channel();
        guards.push(registered(table.register(
            opaque,
            RequestDeadline::from_timeout_millis(3_000),
            sender,
        )));
        receivers.push(receiver);
    }

    assert_eq!(
        table.expire_due(tokio::time::Instant::now() + Duration::from_secs(4)),
        REQUESTS
    );
    assert_eq!(table.len(), 0);
    for receiver in receivers {
        assert!(matches!(
            receiver.await.expect("timeout should notify every waiter"),
            PendingRequestCompletion::DeadlineExpired
        ));
    }
    drop(guards);
}

#[tokio::test]
async fn dropping_guard_completes_waiter_with_typed_cancellation() {
    let table = PendingRequestTable::new();
    let (sender, receiver) = tokio::sync::oneshot::channel();
    let guard = registered(table.register(41, RequestDeadline::from_timeout_millis(3_000), sender));

    drop(guard);

    assert!(matches!(
        receiver.await.expect("drop should complete the waiter"),
        PendingRequestCompletion::Cancelled
    ));
    assert!(table.is_empty());
}

#[tokio::test]
async fn operational_completion_reuses_the_original_canonical_error() {
    let table = PendingRequestTable::new();
    let (sender, receiver) = tokio::sync::oneshot::channel();
    let guard = registered(table.register(42, RequestDeadline::from_timeout_millis(3_000), sender));
    let source = crate::error_helpers::response_timeout_caused_by_for_remote(
        "127.0.0.1:9876",
        3_000,
        std::io::Error::other("response wait failed"),
    );

    let returned = guard.expire_with_error(Arc::clone(&source));
    let completed = match receiver.await.expect("operational completion") {
        PendingRequestCompletion::OperationalFailure(error) => error,
        _ => panic!("operational expiration must retain its canonical error"),
    };

    assert!(Arc::ptr_eq(&source, &returned));
    assert!(Arc::ptr_eq(&source, &completed));
    assert_eq!(completed.code(), rocketmq_error::TRANSPORT_RESPONSE_TIMEOUT.code());
    assert!(completed
        .source()
        .and_then(|source| source.downcast_ref::<std::io::Error>())
        .is_some_and(|source| source.to_string() == "response wait failed"));
    assert!(table.is_empty());
}

#[tokio::test]
async fn timed_out_request_keeps_its_owner_and_its_late_response_completes_nothing() {
    let table = PendingRequestTable::new();
    let (first_sender, first_receiver) = tokio::sync::oneshot::channel();
    let first = registered(table.register(9, RequestDeadline::from_timeout_millis(1), first_sender));
    assert_eq!(
        table.expire_due(tokio::time::Instant::now() + Duration::from_millis(2)),
        1
    );
    assert!(matches!(
        first_receiver.await.unwrap(),
        PendingRequestCompletion::DeadlineExpired
    ));
    drop(first);

    let (second_sender, second_receiver) = tokio::sync::oneshot::channel();
    let second = registered(table.register(10, RequestDeadline::from_timeout_millis(3_000), second_sender));
    assert_eq!(
        table.complete_response(
            9,
            RemotingCommand::create_response_command_with_code(ResponseCode::SystemError)
        ),
        PendingResponseDisposition::Late
    );
    assert_eq!(
        table.complete_response(
            10,
            RemotingCommand::create_response_command_with_code(ResponseCode::Success)
        ),
        PendingResponseDisposition::Completed
    );
    assert_eq!(
        response(second_receiver.await.unwrap()).code(),
        ResponseCode::Success.to_i32()
    );
    drop(second);
}

#[tokio::test]
async fn admission_permit_is_released_after_completion() {
    let table = PendingRequestTable::with_capacity(1);
    let (first_sender, first_receiver) = tokio::sync::oneshot::channel();
    let first = registered(table.register(1, RequestDeadline::from_timeout_millis(3_000), first_sender));
    let (blocked_sender, _blocked_receiver) = tokio::sync::oneshot::channel();
    assert!(is_rejected(&table.register(
        2,
        RequestDeadline::from_timeout_millis(3_000),
        blocked_sender,
    )));

    assert!(first.complete(PendingRequestCompletion::SessionClosed));
    assert!(matches!(
        first_receiver.await.unwrap(),
        PendingRequestCompletion::SessionClosed
    ));
    let (next_sender, _next_receiver) = tokio::sync::oneshot::channel();
    assert!(matches!(
        table.register(2, RequestDeadline::from_timeout_millis(3_000), next_sender),
        PendingRequestRegistrationResult::Registered(_)
    ));
}

#[tokio::test]
async fn close_all_completes_every_waiter_with_a_typed_cause() {
    const REQUESTS: usize = 128;

    let table = PendingRequestTable::new();
    let mut receivers = Vec::with_capacity(REQUESTS);
    let mut guards = Vec::with_capacity(REQUESTS);
    for opaque in 0..REQUESTS as i32 {
        let (sender, receiver) = tokio::sync::oneshot::channel();
        guards.push(registered(table.register(
            opaque,
            RequestDeadline::from_timeout_millis(3_000),
            sender,
        )));
        receivers.push(receiver);
    }

    assert_eq!(table.close_all(|| PendingRequestCompletion::SessionClosed), REQUESTS);
    assert!(table.is_empty());
    for receiver in receivers {
        assert!(matches!(
            receiver.await.expect("close should notify every waiter"),
            PendingRequestCompletion::SessionClosed
        ));
    }
    drop(guards);
    assert!(table.is_empty());
}

#[tokio::test]
async fn closing_one_connection_owner_does_not_complete_another_owners_request() {
    let table = PendingRequestTable::new();
    let first_owner = table.new_owner();
    let second_owner = table.new_owner();
    let (first_sender, first_receiver) = tokio::sync::oneshot::channel();
    let (second_sender, mut second_receiver) = tokio::sync::oneshot::channel();
    let first_guard = registered(table.register_for_owner(
        &first_owner,
        17,
        RequestDeadline::from_timeout_millis(3_000),
        first_sender,
    ));
    let second_guard = registered(table.register_for_owner(
        &second_owner,
        17,
        RequestDeadline::from_timeout_millis(3_000),
        second_sender,
    ));

    assert_eq!(
        table.close_owner(&first_owner, || PendingRequestCompletion::SessionClosed),
        1
    );
    assert!(matches!(
        first_receiver.await.expect("first owner should be completed"),
        PendingRequestCompletion::SessionClosed
    ));
    assert!(second_receiver.try_recv().is_err());
    assert_eq!(table.len(), 1);

    assert_eq!(
        table.complete_response_for_owner(
            &second_owner,
            17,
            RemotingCommand::create_response_command_with_code(ResponseCode::Success),
        ),
        PendingResponseDisposition::Completed
    );
    assert_eq!(
        response(second_receiver.await.unwrap()).code(),
        ResponseCode::Success.to_i32()
    );
    drop((first_guard, second_guard));
}

#[tokio::test]
async fn closed_owner_rejects_reuse_but_rotated_owner_is_safe_from_late_response() {
    let table = PendingRequestTable::new();
    let retired_owner = table.new_owner();
    let (first_sender, first_receiver) = tokio::sync::oneshot::channel();
    let first = registered(table.register_for_owner(
        &retired_owner,
        29,
        RequestDeadline::from_timeout_millis(3_000),
        first_sender,
    ));

    assert_eq!(
        table.close_owner(&retired_owner, || PendingRequestCompletion::SessionClosed),
        1
    );
    assert!(matches!(
        first_receiver.await.unwrap(),
        PendingRequestCompletion::SessionClosed
    ));
    drop(first);
    let (reused_sender, _reused_receiver) = tokio::sync::oneshot::channel();
    assert!(is_rejected(&table.register_for_owner(
        &retired_owner,
        29,
        RequestDeadline::from_timeout_millis(3_000),
        reused_sender,
    )));

    let rotated_owner = table.new_owner();
    let (rotated_sender, rotated_receiver) = tokio::sync::oneshot::channel();
    let rotated = registered(table.register_for_owner(
        &rotated_owner,
        29,
        RequestDeadline::from_timeout_millis(3_000),
        rotated_sender,
    ));
    assert_eq!(
        table.complete_response_for_owner(
            &retired_owner,
            29,
            RemotingCommand::create_response_command_with_code(ResponseCode::SystemError),
        ),
        PendingResponseDisposition::Late
    );
    assert_eq!(
        table.complete_response_for_owner(
            &rotated_owner,
            29,
            RemotingCommand::create_response_command_with_code(ResponseCode::Success),
        ),
        PendingResponseDisposition::Completed
    );
    assert_eq!(
        response(rotated_receiver.await.unwrap()).code(),
        ResponseCode::Success.to_i32()
    );
    drop(rotated);
}

#[tokio::test]
async fn count_and_byte_admission_are_observable_and_released_on_every_completion_path() {
    let table = PendingRequestTable::with_limits(PendingRequestLimits {
        max_count: 2,
        max_bytes: 8,
        admission_rate_per_second: Some(2),
        max_request_age: Duration::from_secs(3),
    });
    let (first_sender, first_receiver) = tokio::sync::oneshot::channel();
    let first = registered(table.register_with_bytes(1, RequestDeadline::from_timeout_millis(3_000), 6, first_sender));
    assert_eq!(table.usage().count, 1);
    assert_eq!(table.usage().bytes, 6);

    let (byte_blocked_sender, _byte_blocked_receiver) = tokio::sync::oneshot::channel();
    assert!(is_rejected(&table.register_with_bytes(
        2,
        RequestDeadline::from_timeout_millis(3_000),
        3,
        byte_blocked_sender,
    )));
    assert_eq!(table.usage().rejected_bytes, 1);

    assert!(first.complete(PendingRequestCompletion::SessionClosed));
    assert!(matches!(
        first_receiver.await.unwrap(),
        PendingRequestCompletion::SessionClosed
    ));
    assert_eq!(table.usage().count, 0);
    assert_eq!(table.usage().bytes, 0);

    let (next_sender, next_receiver) = tokio::sync::oneshot::channel();
    let next = registered(table.register_with_bytes(2, RequestDeadline::from_timeout_millis(3_000), 8, next_sender));
    assert_eq!(table.close_all(|| PendingRequestCompletion::SessionClosed), 1);
    assert!(matches!(
        next_receiver.await.unwrap(),
        PendingRequestCompletion::SessionClosed
    ));
    drop(next);
    assert_eq!(table.usage().count, 0);
    assert_eq!(table.usage().bytes, 0);
}

#[test]
fn default_limits_do_not_cap_the_registration_rate() {
    let table = PendingRequestTable::with_limits(PendingRequestLimits::default());
    // Three times the table capacity in one burst: a default admission rate equal to the
    // capacity refused registrations here and capped one connection near 65k requests/s.
    let registrations = PendingRequestLimits::default().max_count * 3;
    for opaque in 0..registrations {
        let (sender, _receiver) = tokio::sync::oneshot::channel();
        let guard = registered(table.register(opaque as i32, RequestDeadline::from_timeout_millis(3_000), sender));
        assert!(guard.complete(PendingRequestCompletion::SessionClosed));
    }
    assert_eq!(table.usage().count, 0);
}

#[test]
fn pending_request_deadline_is_capped_by_the_configured_maximum_age() {
    let table = PendingRequestTable::try_with_limits(PendingRequestLimits {
        max_count: 1,
        max_bytes: 1024,
        admission_rate_per_second: Some(1),
        max_request_age: Duration::from_millis(50),
    })
    .expect("pending request limits");
    let (sender, _receiver) = tokio::sync::oneshot::channel();
    let guard = registered(table.register(1, RequestDeadline::from_timeout_millis(60_000), sender));

    assert_eq!(guard.deadline().budget(), Duration::from_millis(50));
    assert!(guard.deadline().remaining() <= Duration::from_millis(50));
}

#[test]
fn close_and_registration_are_one_atomic_owner_epoch() {
    const REGISTRATIONS: usize = 64;

    let table = PendingRequestTable::with_capacity(REGISTRATIONS);
    let owner = table.new_owner();
    let barrier = Arc::new(Barrier::new(REGISTRATIONS + 2));
    let mut registrations = Vec::with_capacity(REGISTRATIONS);
    for opaque in 0..REGISTRATIONS as i32 {
        let table = table.clone();
        let owner = owner.clone();
        let barrier = barrier.clone();
        registrations.push(std::thread::spawn(move || {
            let (sender, receiver) = tokio::sync::oneshot::channel();
            barrier.wait();
            (
                table.register_for_owner(&owner, opaque, RequestDeadline::from_timeout_millis(30_000), sender),
                receiver,
            )
        }));
    }
    let close_table = table.clone();
    let close_owner = owner.clone();
    let close_barrier = barrier.clone();
    let closing = std::thread::spawn(move || {
        close_barrier.wait();
        close_table.close_owner(&close_owner, || PendingRequestCompletion::SessionClosed)
    });

    barrier.wait();
    let _ = closing.join().unwrap();
    let successful = registrations
        .into_iter()
        .filter_map(|registration| {
            let (result, receiver) = registration.join().unwrap();
            match result {
                PendingRequestRegistrationResult::Registered(guard) => Some((guard, receiver)),
                PendingRequestRegistrationResult::DeadlineExpired
                | PendingRequestRegistrationResult::SessionClosed
                | PendingRequestRegistrationResult::QueueSaturated
                | PendingRequestRegistrationResult::OperationalFailure(_) => None,
            }
        })
        .collect::<Vec<_>>();

    assert!(table.is_empty(), "no registration may appear after the close snapshot");
    for (guard, mut receiver) in successful {
        assert!(
            receiver.try_recv().is_ok(),
            "every accepted registration must be completed by close"
        );
        drop(guard);
    }
}

#[test]
fn timeout_response_and_disconnect_race_completes_once_and_retires_the_owner() {
    const ITERATIONS: i32 = 128;

    for opaque in 0..ITERATIONS {
        let table = PendingRequestTable::new();
        let owner = table.new_owner();
        let (sender, receiver) = tokio::sync::oneshot::channel();
        let guard =
            registered(table.register_for_owner(&owner, opaque, RequestDeadline::from_timeout_millis(30_000), sender));
        let barrier = Arc::new(Barrier::new(4));

        let expire_barrier = Arc::clone(&barrier);
        let expiration = std::thread::spawn(move || {
            expire_barrier.wait();
            guard.expire_with_error(crate::error_helpers::response_timeout_caused_by_for_remote(
                "race",
                30_000,
                std::io::Error::other("elapsed"),
            ))
        });

        let response_table = table.clone();
        let response_owner = owner.clone();
        let response_barrier = Arc::clone(&barrier);
        let response = std::thread::spawn(move || {
            response_barrier.wait();
            response_table.complete_response_for_owner(
                &response_owner,
                opaque,
                RemotingCommand::create_response_command_with_code(ResponseCode::Success),
            )
        });

        let disconnect_table = table.clone();
        let disconnect_owner = owner.clone();
        let disconnect_barrier = Arc::clone(&barrier);
        let disconnect = std::thread::spawn(move || {
            disconnect_barrier.wait();
            disconnect_table.close_owner(&disconnect_owner, || PendingRequestCompletion::SessionClosed)
        });

        barrier.wait();
        expiration.join().expect("expiration contender");
        let response_won = response.join().expect("response contender");
        let disconnected = disconnect.join().expect("disconnect contender");
        let result = receiver
            .blocking_recv()
            .expect("one contender must complete the waiter");

        match result {
            PendingRequestCompletion::Response(command) => {
                assert_eq!(response_won, PendingResponseDisposition::Completed);
                assert_eq!(command.code(), ResponseCode::Success.to_i32());
                assert_eq!(disconnected, 0);
            }
            PendingRequestCompletion::OperationalFailure(source)
                if source.code() == rocketmq_error::TRANSPORT_RESPONSE_TIMEOUT.code() =>
            {
                assert_ne!(response_won, PendingResponseDisposition::Completed);
                assert_eq!(disconnected, 0);
            }
            PendingRequestCompletion::SessionClosed => {
                assert_ne!(response_won, PendingResponseDisposition::Completed);
                assert_eq!(disconnected, 1);
            }
            PendingRequestCompletion::DeadlineExpired
            | PendingRequestCompletion::Cancelled
            | PendingRequestCompletion::OperationalFailure(_)
            | PendingRequestCompletion::WriteFailed(_) => {
                panic!("race returned an unrelated pending completion")
            }
        }
        assert!(table.is_empty());
        assert!(!owner.is_accepting());
        assert_eq!(table.usage().count, 0);
        assert_eq!(table.usage().bytes, 0);

        let (next_sender, _next_receiver) = tokio::sync::oneshot::channel();
        assert!(is_rejected(&table.register_for_owner(
            &owner,
            opaque,
            RequestDeadline::from_timeout_millis(30_000),
            next_sender,
        )));
    }
}

#[tokio::test]
async fn responses_report_completion_lateness_and_foreign_ownership_separately() {
    let table = PendingRequestTable::new();
    let owner = table.new_owner();
    let (sender, _receiver) = tokio::sync::oneshot::channel();
    let guard = registered(table.register_for_owner(&owner, 51, RequestDeadline::from_timeout_millis(3_000), sender));
    let response = || RemotingCommand::create_response_command_with_code(ResponseCode::Success).set_opaque(51);

    assert_eq!(
        table.complete_response_for_owner(&owner, 51, response()),
        PendingResponseDisposition::Completed,
        "the first response completes the registered request"
    );
    assert_eq!(
        table.complete_response_for_owner(&owner, 51, response()),
        PendingResponseDisposition::Late,
        "a repeated response arrives after the request already settled"
    );

    // An owner that belongs to another table cannot complete anything here, which
    // is a routing or generation mistake rather than ordinary lateness.
    let other_table = PendingRequestTable::new();
    let foreign_owner = other_table.new_owner();
    assert_eq!(
        table.complete_response_for_owner(&foreign_owner, 51, response()),
        PendingResponseDisposition::ForeignOwner
    );
    drop(guard);
}

#[tokio::test(start_paused = true)]
async fn waiting_registration_takes_capacity_released_by_a_completed_request() {
    let table = PendingRequestTable::with_capacity(1);
    let owner = table.new_owner();
    let (first_sender, _first_receiver) = tokio::sync::oneshot::channel();
    let first =
        registered(table.register_for_owner(&owner, 1, RequestDeadline::from_timeout_millis(3_000), first_sender));

    let waiting = table.register_for_owner_waiting(&owner, 2, RequestDeadline::from_timeout_millis(3_000), 0);
    tokio::pin!(waiting);
    tokio::select! {
        biased;
        _ = &mut waiting => panic!("a full table must make the registration wait"),
        () = std::future::ready(()) => {}
    }

    assert!(first.complete(PendingRequestCompletion::SessionClosed));
    let (registration, receiver) = waiting.await;
    let second = registered(registration);
    assert!(second.complete(PendingRequestCompletion::SessionClosed));
    assert!(matches!(
        receiver.await.unwrap(),
        PendingRequestCompletion::SessionClosed
    ));
    assert_eq!(table.usage().rejected_count, 0);
    assert_eq!(table.usage().count, 0);
}

#[tokio::test(start_paused = true)]
async fn waiting_registration_reports_saturation_once_at_its_deadline() {
    let table = PendingRequestTable::with_capacity(1);
    let owner = table.new_owner();
    let (first_sender, _first_receiver) = tokio::sync::oneshot::channel();
    let _first =
        registered(table.register_for_owner(&owner, 1, RequestDeadline::from_timeout_millis(3_000), first_sender));

    let started = tokio::time::Instant::now();
    let (registration, _receiver) = table
        .register_for_owner_waiting(&owner, 2, RequestDeadline::from_timeout_millis(500), 0)
        .await;

    assert!(matches!(registration, PendingRequestRegistrationResult::QueueSaturated));
    assert!(started.elapsed() >= Duration::from_millis(500));
    assert_eq!(
        table.usage().rejected_count,
        1,
        "a wait counts one rejection, not one per retry"
    );
    assert_eq!(table.usage().count, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn waiting_registrations_never_miss_a_release_under_contention() {
    const CAPACITY: usize = 4;
    const TASKS: i32 = 16;
    const ROUNDS: i32 = 1_000;
    let table = PendingRequestTable::with_capacity(CAPACITY);
    let owner = table.new_owner();

    let mut tasks = Vec::new();
    for task in 0..TASKS {
        let table = table.clone();
        let owner = owner.clone();
        tasks.push(tokio::spawn(async move {
            for round in 0..ROUNDS {
                let opaque = task * ROUNDS + round;
                let (registration, _receiver) = table
                    .register_for_owner_waiting(&owner, opaque, RequestDeadline::from_timeout_millis(30_000), 0)
                    .await;
                let guard = registered(registration);
                tokio::task::yield_now().await;
                assert!(guard.complete(PendingRequestCompletion::SessionClosed));
            }
        }));
    }
    for task in tasks {
        task.await.expect("a waiting registration must not panic");
    }

    let usage = table.usage();
    assert_eq!(usage.count, 0);
    assert_eq!(
        usage.rejected_count, 0,
        "a lost wake-up would leave a waiter to reach its deadline"
    );
}

#[tokio::test]
async fn waiting_registration_retries_when_the_admission_rate_refills() {
    const RATE: u64 = 20;
    let table = PendingRequestTable::with_limits(PendingRequestLimits {
        max_count: 1_000,
        max_bytes: 1 << 20,
        admission_rate_per_second: Some(RATE),
        max_request_age: Duration::from_secs(30),
    });
    let owner = table.new_owner();
    let mut guards = Vec::new();
    for opaque in 0..RATE as i32 {
        let (sender, _receiver) = tokio::sync::oneshot::channel();
        guards.push(registered(table.register_for_owner(
            &owner,
            opaque,
            RequestDeadline::from_timeout_millis(30_000),
            sender,
        )));
    }

    let (rejected_sender, _rejected_receiver) = tokio::sync::oneshot::channel();
    assert!(
        is_rejected(&table.register_for_owner(
            &owner,
            i32::MAX,
            RequestDeadline::from_timeout_millis(30_000),
            rejected_sender,
        )),
        "the rate must be exhausted before the waiting registration"
    );

    // No request completes, so only the rate refill can admit the next one.
    let (registration, _receiver) = table
        .register_for_owner_waiting(&owner, RATE as i32, RequestDeadline::from_timeout_millis(5_000), 0)
        .await;

    let _next = registered(registration);
    assert_eq!(table.usage().count, RATE as usize + 1);
    assert_eq!(
        table.usage().rejected_count,
        1,
        "only the immediate registration was rejected"
    );
}

#[tokio::test(start_paused = true)]
async fn owner_reports_whether_its_connection_responded_since_an_instant() {
    let table = PendingRequestTable::new();
    let owner = table.new_owner();
    let before = tokio::time::Instant::now();
    assert!(!owner.responded_since(before), "no response has arrived yet");

    tokio::time::advance(Duration::from_millis(5)).await;
    let (sender, _receiver) = tokio::sync::oneshot::channel();
    let _guard = registered(table.register_for_owner(&owner, 1, RequestDeadline::from_timeout_millis(3_000), sender));
    assert_eq!(
        table.complete_response_for_owner(
            &owner,
            1,
            RemotingCommand::create_response_command_with_code(ResponseCode::Success)
        ),
        PendingResponseDisposition::Completed
    );
    assert!(owner.responded_since(before));

    tokio::time::advance(Duration::from_millis(5)).await;
    let after = tokio::time::Instant::now();
    assert!(!owner.responded_since(after));
    assert_eq!(
        table.complete_response_for_owner(
            &owner,
            99,
            RemotingCommand::create_response_command_with_code(ResponseCode::Success)
        ),
        PendingResponseDisposition::Late
    );
    assert!(
        owner.responded_since(after),
        "a late response still shows the connection answers"
    );

    let other = table.new_owner();
    assert!(!other.responded_since(before), "responses are tracked per connection");
}
