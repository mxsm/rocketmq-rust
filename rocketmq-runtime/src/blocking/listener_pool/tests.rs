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

use std::sync::mpsc;

use super::*;
use crate::RuntimeErrorKind;

const WAIT: Duration = Duration::from_secs(10);

fn pool(max_threads: usize, max_queue: usize, keep_alive: Duration) -> ListenerPool {
    ListenerPool::new(
        RuntimeHandle::new(tokio::runtime::Handle::current()),
        ListenerPoolConfig {
            thread_name: "listener-pool-test".to_string(),
            stack_size: None,
            max_threads,
            max_queue,
            keep_alive,
            warn_after: Duration::from_secs(60),
        },
    )
}

/// Queues `operation` and returns the receiver of its result.
fn submit<R: Send + 'static>(
    pool: &ListenerPool,
    run_before: Instant,
    operation: impl FnOnce() -> R + Send + 'static,
) -> Result<tokio::sync::oneshot::Receiver<RuntimeResult<R>>, Rejection> {
    let ListenerCall { job, result } = ListenerCall::new(operation);
    pool.submit(Instant::now(), run_before, job)
        .map(|()| result)
        .map_err(|(_job, rejection)| rejection)
}

fn later() -> Instant {
    Instant::now() + Duration::from_secs(600)
}

/// A call that reports when it starts and then blocks until released.
fn gate() -> (
    impl FnOnce() -> usize + Send + 'static,
    mpsc::Receiver<()>,
    mpsc::Sender<()>,
) {
    let (started_tx, started_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel::<()>();
    let call = move || {
        let _ = started_tx.send(());
        let _ = release_rx.recv_timeout(WAIT);
        7
    };
    (call, started_rx, release_tx)
}

async fn wait_for(mut condition: impl FnMut() -> bool) {
    let deadline = Instant::now() + WAIT;
    while !condition() {
        assert!(Instant::now() < deadline, "condition not reached within {WAIT:?}");
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn calls_run_on_threads_that_enter_the_owner_runtime() {
    let pool = pool(2, 8, Duration::from_secs(5));
    let owner = tokio::runtime::Handle::current().id();
    let result = submit(&pool, later(), || {
        (
            tokio::runtime::Handle::try_current().map(|handle| handle.id()).ok(),
            std::thread::current().name().map(str::to_owned),
        )
    })
    .unwrap();
    let (runtime, thread) = result.await.unwrap().unwrap();
    assert_eq!(runtime, Some(owner));
    assert_eq!(thread.as_deref(), Some("listener-pool-test"));
    wait_for(|| pool.running() == 0).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn threads_grow_to_the_limit_and_further_calls_wait_in_the_queue() {
    let pool = pool(3, 16, Duration::from_secs(5));
    let mut releases = Vec::new();
    let mut results = Vec::new();
    for _ in 0..3 {
        let (call, started, release) = gate();
        results.push(submit(&pool, later(), call).unwrap());
        started
            .recv_timeout(WAIT)
            .expect("a thread starts for each call up to the limit");
        releases.push(release);
    }
    assert_eq!(pool.threads(), 3);
    assert_eq!(pool.running(), 3);

    let (call, started, release) = gate();
    results.push(submit(&pool, later(), call).unwrap());
    assert!(
        started.recv_timeout(Duration::from_millis(100)).is_err(),
        "a call beyond the thread limit waits"
    );
    assert_eq!(pool.threads(), 3);
    assert_eq!(pool.queued().0, 1);

    releases.remove(0).send(()).unwrap();
    started
        .recv_timeout(WAIT)
        .expect("the queued call runs on the freed thread");
    releases.push(release);
    for release in releases {
        release.send(()).unwrap();
    }
    for result in results {
        assert_eq!(result.await.unwrap().unwrap(), 7);
    }
    assert_eq!(pool.threads(), 3, "no thread beyond the limit was started");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_full_queue_rejects_and_frees_places_as_calls_start() {
    let pool = pool(1, 2, Duration::from_secs(5));
    let (call, started, release) = gate();
    let running = submit(&pool, later(), call).unwrap();
    started.recv_timeout(WAIT).unwrap();
    let first = submit(&pool, later(), || 1).unwrap();
    let second = submit(&pool, later(), || 2).unwrap();
    assert_eq!(submit(&pool, later(), || 3).err(), Some(Rejection::QueueFull));

    release.send(()).unwrap();
    assert_eq!(running.await.unwrap().unwrap(), 7);
    assert_eq!(first.await.unwrap().unwrap(), 1);
    assert_eq!(second.await.unwrap().unwrap(), 2);
    assert_eq!(submit(&pool, later(), || 4).unwrap().await.unwrap().unwrap(), 4);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_call_dequeued_after_its_queue_deadline_is_failed_without_running() {
    let pool = pool(1, 4, Duration::from_secs(5));
    let (call, started, release) = gate();
    let running = submit(&pool, later(), call).unwrap();
    started.recv_timeout(WAIT).unwrap();
    let ran = Arc::new(AtomicBool::new(false));
    let observed = Arc::clone(&ran);
    let expired = submit(&pool, Instant::now() + Duration::from_millis(20), move || {
        observed.store(true, Ordering::SeqCst);
    })
    .unwrap();
    std::thread::sleep(Duration::from_millis(40));
    release.send(()).unwrap();

    let error = expired.await.unwrap().unwrap_err();
    assert_eq!(error.kind(), RuntimeErrorKind::TimedOut);
    assert_eq!(error.operation(), RuntimeOperation::BlockingQueueAdmission);
    assert!(!ran.load(Ordering::SeqCst));
    assert_eq!(running.await.unwrap().unwrap(), 7);
    wait_for(|| pool.running() == 0).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_panicking_listener_fails_its_call_and_the_thread_keeps_serving() {
    let pool = pool(1, 4, Duration::from_secs(5));
    let error = submit(&pool, later(), || -> usize { panic!("listener failed") })
        .unwrap()
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(error.kind(), RuntimeErrorKind::Internal);
    assert_eq!(error.operation(), RuntimeOperation::RunBlockingTask);
    assert_eq!(submit(&pool, later(), || 5).unwrap().await.unwrap().unwrap(), 5);
    assert_eq!(pool.threads(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn idle_threads_retire_after_keep_alive_and_restart_on_demand() {
    let pool = pool(4, 8, Duration::from_millis(30));
    let results = (0..4)
        .map(|value| submit(&pool, later(), move || value).unwrap())
        .collect::<Vec<_>>();
    for (value, result) in results.into_iter().enumerate() {
        assert_eq!(result.await.unwrap().unwrap(), value);
    }
    wait_for(|| pool.threads() == 0).await;

    assert_eq!(submit(&pool, later(), || 9).unwrap().await.unwrap().unwrap(), 9);
    assert!(pool.threads() <= 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn closing_fails_queued_calls_and_waits_for_running_ones() {
    let pool = pool(1, 4, Duration::from_secs(5));
    let (call, started, release) = gate();
    let running = submit(&pool, later(), call).unwrap();
    started.recv_timeout(WAIT).unwrap();
    let queued = submit(&pool, later(), || 1).unwrap();

    assert!(
        !pool.close_until(Instant::now() + Duration::from_millis(50)).await,
        "a running listener is not interrupted"
    );
    let error = queued.await.unwrap().unwrap_err();
    assert_eq!(error.kind(), RuntimeErrorKind::Closed);
    assert_eq!(submit(&pool, later(), || 2).err(), Some(Rejection::Closed));
    assert_eq!(pool.running(), 1);

    let closing = {
        let pool = pool.clone();
        tokio::spawn(async move { pool.close_until(Instant::now() + WAIT).await })
    };
    release.send(()).unwrap();
    assert!(closing.await.unwrap(), "closing returns once the listener finishes");
    assert_eq!(running.await.unwrap().unwrap(), 7);
    wait_for(|| pool.threads() == 0).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_caller_that_has_the_result_no_longer_sees_the_call_running() {
    let pool = pool(2, 8, Duration::from_secs(5));
    for value in 0..200 {
        assert_eq!(
            submit(&pool, later(), move || value).unwrap().await.unwrap().unwrap(),
            value
        );
        assert_eq!(pool.running(), 0);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_call_cancelled_while_queued_does_not_run() {
    let pool = pool(1, 4, Duration::from_secs(5));
    let (call, started, release) = gate();
    let running = submit(&pool, later(), call).unwrap();
    started.recv_timeout(WAIT).unwrap();
    let ran = Arc::new(AtomicBool::new(false));
    let observed = Arc::clone(&ran);
    drop(submit(&pool, later(), move || observed.store(true, Ordering::SeqCst)).unwrap());
    let after = submit(&pool, later(), || 8).unwrap();
    release.send(()).unwrap();

    assert_eq!(running.await.unwrap().unwrap(), 7);
    assert_eq!(after.await.unwrap().unwrap(), 8);
    assert!(!ran.load(Ordering::SeqCst));
    assert_eq!(Arc::strong_count(&ran), 1, "the cancelled call was dropped");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_lingering_thread_takes_the_next_call_without_losing_others() {
    let pool = pool(4, 64, Duration::from_secs(5));
    // Back-to-back calls keep threads lingering, and most bursts need more than the lingering one.
    for round in 0..500 {
        let results = (0..1 + round % 6)
            .map(|value| submit(&pool, later(), move || value).unwrap())
            .collect::<Vec<_>>();
        for (value, result) in results.into_iter().enumerate() {
            let outcome = tokio::time::timeout(WAIT, result)
                .await
                .expect("no call is left behind");
            assert_eq!(outcome.unwrap().unwrap(), value);
        }
    }
    assert_eq!(pool.queued().0, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_quiet_pool_stops_lingering() {
    let pool = pool(1, 4, Duration::from_secs(5));
    for _ in 0..=MAX_LINGER_MISSES {
        submit(&pool, later(), || ()).unwrap().await.unwrap().unwrap();
        // Far longer than a linger, so the next call finds the thread asleep.
        wait_for(|| pool.shared.state.lock().waiting == 1).await;
    }
    assert!(!pool.shared.state.lock().should_linger());
}

fn state_with_queue(queued: usize) -> State {
    let mut state = State::new();
    for _ in 0..queued {
        state.queue.push_back(QueuedJob {
            queued_at: Instant::now(),
            run_before: later(),
            job: Box::new(|_, _| {}),
        });
    }
    state.threads = 4;
    state.waiting = 3;
    state
}

#[test]
fn short_calls_wake_threads_only_beyond_those_that_will_take_them() {
    let mut state = state_with_queue(3);
    assert!(
        state.call_needs_thread(true),
        "short calls keep one woken thread on its way"
    );
    assert!(state.call_needs_thread(false));

    state.notified = 1;
    state.executing = 2;
    assert!(
        !state.call_needs_thread(true),
        "a woken thread and two threads finishing short calls take three queued calls"
    );
    assert!(state.call_needs_thread(false), "each long call gets its own thread");

    state.executing = 1;
    assert!(
        state.call_needs_thread(true),
        "a queue that outgrows the threads about to take it wakes another"
    );

    let mut alone = state_with_queue(1);
    alone.lingering = true;
    assert!(!alone.call_needs_thread(true), "the lingering thread takes a lone call");
    assert!(!alone.call_needs_thread(false));
}

#[test]
fn a_thread_that_takes_a_short_call_hands_on_the_rest_of_the_queue() {
    let mut state = state_with_queue(2);
    // The thread that just took a call counts as running one.
    state.executing = 1;
    assert!(state.hands_on_queue(true), "its own call may block");
    assert!(!state.hands_on_queue(false), "long calls already got a thread each");

    state.notified = 1;
    state.executing = 2;
    assert!(
        !state.hands_on_queue(true),
        "a woken thread and another thread finishing a call take the two queued calls"
    );
    state.executing = 1;
    assert!(
        state.hands_on_queue(true),
        "one woken thread is not enough for two calls"
    );

    state.notified = 0;
    state.lingering = true;
    state.queue.pop_front();
    assert!(!state.hands_on_queue(true), "the lingering thread takes the next call");
    assert!(!state_with_queue(0).hands_on_queue(true), "nothing is left to hand on");
}

/// Runs enough quick calls for the pool to treat its calls as short.
async fn make_calls_short(pool: &ListenerPool) {
    for value in 0..64 {
        let result = submit(pool, later(), move || value).unwrap();
        assert_eq!(result.await.unwrap().unwrap(), value);
    }
    assert!(pool.shared.short_calls(), "quick calls count as short");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn short_calls_queued_behind_a_blocking_one_still_run() {
    let pool = pool(4, 64, Duration::from_secs(5));
    make_calls_short(&pool).await;

    // Queued back to back, so the thread that takes the blocking call finds the others waiting.
    let (call, started, release) = gate();
    let blocked = submit(&pool, later(), call).unwrap();
    let results = (0..8)
        .map(|value| submit(&pool, later(), move || value).unwrap())
        .collect::<Vec<_>>();
    started.recv_timeout(WAIT).expect("the blocking call starts");
    for (value, result) in results.into_iter().enumerate() {
        let outcome = tokio::time::timeout(WAIT, result)
            .await
            .expect("calls queued behind a blocking one run on other threads");
        assert_eq!(outcome.unwrap().unwrap(), value);
    }
    release.send(()).unwrap();
    assert_eq!(blocked.await.unwrap().unwrap(), 7);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_slow_call_makes_the_pool_wake_a_thread_per_call_again() {
    let pool = pool(2, 8, Duration::from_secs(5));
    make_calls_short(&pool).await;
    submit(&pool, later(), || std::thread::sleep(Duration::from_millis(2)))
        .unwrap()
        .await
        .unwrap()
        .unwrap();
    assert!(!pool.shared.short_calls());
}
