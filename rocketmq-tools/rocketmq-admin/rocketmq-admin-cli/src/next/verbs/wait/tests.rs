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

use std::future::pending;

use super::*;
use rocketmq_filter::filter::StrictMatch::{Match, NoMatch, Unknown};

const STEP: Duration = Duration::from_secs(2);

async fn sequence(answers: &[StrictMatch], hold: u64, timeout: u64) -> PollCompletion {
    let start = Instant::now();
    let stop = wait_for_stop(pending(), start + Duration::from_secs(timeout));
    let mut rounds = answers.iter();
    let result = drive(
        start,
        STEP,
        Some(Duration::from_secs(hold)),
        stop,
        async || {
            Ok(Reading {
                condition: *rounds.next().expect("no extra polling"),
                ..Reading::default()
            })
        },
        async |_| true,
    )
    .await
    .unwrap();
    assert_eq!(rounds.len(), 0);
    result
}

#[tokio::test(start_paused = true)]
async fn rebound_requires_a_new_unbroken_hold() {
    let result = sequence(&[Match, NoMatch, Match, Match, Match], 4, 12).await;
    assert_eq!(result.end, End::Met);
    assert_eq!(result.frame.elapsed, STEP * 4);
    assert_eq!(result.frame.held, STEP * 2);
}

#[tokio::test(start_paused = true)]
async fn missing_sample_resets_without_becoming_a_negative() {
    let result = sequence(&[Match, Match, Unknown, Match, Match, Match], 4, 11).await;
    assert_eq!(result.frame.sample, 6);
    assert_eq!(result.frame.elapsed, STEP * 5);
    assert_eq!(result.end.code(), 0);
    let result = sequence(&[NoMatch, Unknown], 2, 4).await;
    assert_eq!(result.end.code(), 70);
    assert_eq!(result.frame.reading.condition, Unknown);
    assert_eq!(result.frame.elapsed, STEP * 2);
}

#[tokio::test(start_paused = true)]
async fn timeout_distinguishes_a_short_hold_a_negative_and_a_missing_read() {
    for last in [NoMatch, Match] {
        let result = sequence(&[Unknown, last], 4, 3).await;
        assert_eq!(result.end.code(), 75);
        assert_eq!(result.frame.reading.condition, last);
    }
    let result = sequence(&[Unknown], 0, 2).await;
    assert_eq!(result.end.code(), 70);
    let result = sequence(&[Match], 0, 1).await;
    assert_eq!(result.end.code(), 0);
    assert_eq!(result.frame.sample, 1);
}

#[tokio::test(start_paused = true)]
async fn blocked_read_is_cancelled_and_a_late_match_cannot_win() {
    let start = Instant::now();
    let result = drive(
        start,
        STEP,
        Some(Duration::ZERO),
        wait_for_stop(pending(), start + STEP),
        async || {
            tokio::time::sleep(STEP).await;
            Ok(Reading {
                condition: Match,
                ..Reading::default()
            })
        },
        async |_| panic!("incomplete read"),
    )
    .await
    .unwrap();
    assert_eq!(result.end.code(), 70);
    assert_eq!(result.frame.sample, 0);
    assert_eq!(result.frame.elapsed, STEP);
}

#[tokio::test(start_paused = true)]
async fn watch_never_stops_for_a_match_or_catches_up_in_a_burst() {
    let start = Instant::now();
    let mut begins = Vec::new();
    let mut updates = Vec::new();
    let result = drive(
        start,
        STEP,
        None,
        wait_for_stop(tokio::time::sleep(STEP * 8), start + STEP * 9),
        async || {
            begins.push(start.elapsed());
            if begins.len() == 1 {
                tokio::time::sleep(STEP * 3).await;
            }
            Ok(Reading {
                condition: Match,
                ..Reading::default()
            })
        },
        async |frame| {
            updates.push(frame.sample);
            true
        },
    )
    .await
    .unwrap();
    assert_eq!(
        begins,
        [Duration::ZERO, STEP * 3, STEP * 4, STEP * 5, STEP * 6, STEP * 7]
    );
    assert_eq!(updates, [1, 2, 3, 4, 5, 6]);
    assert_eq!(result.end.code(), 130);
}

#[tokio::test(start_paused = true)]
async fn closed_pipe_stops_before_a_read_or_before_the_next_round() {
    let start = Instant::now();
    let result = drive(
        start,
        STEP,
        None,
        async { Stop::Closed },
        async || panic!("output already closed"),
        async |_| false,
    )
    .await
    .unwrap();
    assert_eq!(result.end, End::Closed);
    let result = drive(
        start,
        STEP,
        None,
        pending(),
        async || Ok(Reading::default()),
        async |_| false,
    )
    .await
    .unwrap();
    assert_eq!(result.end, End::Closed);
    assert_eq!(result.frame.sample, 1);
}

#[tokio::test(start_paused = true)]
async fn an_interrupt_also_stops_a_stalled_output_stream() {
    let start = Instant::now();
    let job = drive(
        start,
        STEP,
        None,
        wait_for_stop(tokio::time::sleep(STEP), start + STEP * 3),
        async || Ok(Reading::default()),
        async |_| pending().await,
    );
    let completion = tokio::time::timeout(STEP * 2, job).await.unwrap().unwrap();
    assert_eq!(completion.end, End::Cancelled);
    assert_eq!(completion.frame.sample, 1);
}

#[tokio::test(start_paused = true)]
async fn deadline_during_the_final_read_poll_does_not_confirm_recovery() {
    let start = Instant::now();
    let due = std::cell::Cell::new(false);
    let stop = std::future::poll_fn(|_| {
        if due.get() {
            std::task::Poll::Ready(Stop::Deadline)
        } else {
            std::task::Poll::Pending
        }
    });
    let completion = drive(
        start,
        STEP,
        Some(Duration::ZERO),
        stop,
        async || {
            due.set(true);
            Ok(Reading {
                condition: Match,
                ..Reading::default()
            })
        },
        async |_| true,
    )
    .await
    .unwrap();
    assert_eq!(completion.end, End::Unknown);
    assert_eq!(completion.frame.sample, 0);
}

#[test]
fn duration_arguments_are_checked_before_opening_a_session() {
    assert_eq!(interval("2s").unwrap(), STEP);
    assert_eq!(interval("2m").unwrap(), STEP * 60);
    assert_eq!(duration("0s").unwrap(), Duration::ZERO);
    assert_eq!(positive("1h").unwrap(), Duration::from_secs(3600));
    for invalid in [
        "0s",
        "1s",
        "0h",
        "2",
        "3ms",
        "-5s",
        "+1m",
        "1.5s",
        "18446744073709551615h",
    ] {
        assert!(interval(invalid).is_err(), "{invalid}");
    }
    assert!(positive("0s").is_err());
}
