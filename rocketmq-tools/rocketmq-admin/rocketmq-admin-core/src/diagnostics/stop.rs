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

use std::future::{poll_fn, Future};
use std::task::Poll;
use std::time::Duration;

use tokio::time::{sleep_until, Instant};

use super::{Report, Status};

#[derive(Clone, Copy)]
/// Why an observation or subsequent publication must stop.
pub enum Stop {
    Interrupt,
    Deadline,
    Closed,
}

impl Stop {
    pub fn status(self) -> Status {
        match self {
            Self::Interrupt => Status::Cancelled,
            Self::Deadline => Status::Timeout,
            Self::Closed => Status::Failed,
        }
    }

    pub(super) fn report(self) -> Report {
        self.report_at("sample")
    }

    pub(super) fn report_at(self, stage: &'static str) -> Report {
        let mut report = Report::failure(self.status(), stage);
        report.output_closed = matches!(self, Self::Closed);
        report
    }
}

/// The sampler polls cancellation before each RPC. Check all three conditions
/// on every poll, including polls driven by an immediately available reply.
/// The timer only wakes an idle task while it is awaiting a reply or interval.
pub async fn wait_for_stop(
    cancel: impl Future<Output = ()>,
    deadline: Instant,
    output_closed: impl Fn() -> bool,
) -> Stop {
    let mut cancel = std::pin::pin!(cancel);
    loop {
        let next = deadline.min(Instant::now() + Duration::from_millis(50));
        let mut wake = std::pin::pin!(sleep_until(next));
        let reason = poll_fn(|cx| {
            if cancel.as_mut().poll(cx).is_ready() {
                Poll::Ready(Some(Stop::Interrupt))
            } else if Instant::now() >= deadline {
                Poll::Ready(Some(Stop::Deadline))
            } else if output_closed() {
                Poll::Ready(Some(Stop::Closed))
            } else {
                wake.as_mut().poll(cx).map(|()| None)
            }
        })
        .await;
        if let Some(reason) = reason {
            return reason;
        }
    }
}
