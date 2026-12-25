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

//! One monotonic clock and one stop signal cover all samples and intervals.

#[cfg(test)]
mod tests;

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use clap::Args;
use futures::FutureExt;
use rocketmq_admin_core::diagnostics::Stop;
use rocketmq_admin_core::read_client_adapter::{ClientRuntime, ReadAdminSession};
use rocketmq_error::CliExitCode;
use rocketmq_filter::filter::StrictMatch;
use rocketmq_runtime::RuntimeConfig;
use tokio::time::{Instant, sleep_until};

use super::observe::Observation;
use super::watch::Output;
use crate::commands::wait_for_stop;
use crate::next::Address;
use crate::next::filter::DEFAULT_MAX_CALLS;
use crate::next::query::{open_session, resolve_scope};
use crate::next::reads::{Error, Scope};
use crate::next::render::{Format, Identity, Report};
use crate::next::target::{Target, TargetOptions};
use crate::rocketmq_cli::{interrupt, with_preview_client};

#[derive(Args)]
pub(in crate::next) struct Polling {
    /// Object to sample, for example group/order-service.
    address: Address,
    /// Time between query starts (minimum 2s).
    #[arg(long, value_parser = interval, default_value = "10s")]
    interval: Duration,
    /// Maximum number of calls per sample, including discovery.
    #[arg(long, value_name="N", default_value_t=DEFAULT_MAX_CALLS)]
    max_calls: usize,
    /// Render a table or JSON.
    #[arg(long, value_enum, default_value = "table")]
    pub(in crate::next) output: Format,
    #[command(flatten)]
    target: TargetOptions,
}

#[derive(Args)]
pub(in crate::next) struct Wait {
    #[command(flatten)]
    pub(in crate::next) polling: Polling,
    /// Strict SQL92 condition on the addressed object, e.g. "lag < 100".
    #[arg(long, value_name = "CONDITION")]
    until: String,
    /// How long consecutive matching samples must span.
    #[arg(long, value_parser = duration, default_value = "0s")]
    hold: Duration,
    /// Overall deadline, including setup. Durations take s, m or h.
    #[arg(long, value_parser = positive)]
    timeout: Duration,
}

pub(super) fn duration(value: &str) -> Result<Duration, &'static str> {
    let (digits, scale) = match value.as_bytes().last() {
        Some(b's') => (&value[..value.len() - 1], 1),
        Some(b'm') => (&value[..value.len() - 1], 60),
        Some(b'h') => (&value[..value.len() - 1], 3600),
        _ => return Err("Use whole seconds, minutes or hours."),
    };
    digits
        .parse::<u64>()
        .ok()
        .filter(|_| digits.bytes().all(|b| b.is_ascii_digit()))
        .and_then(|n| n.checked_mul(scale))
        .map(Duration::from_secs)
        .filter(|d| std::time::Instant::now().checked_add(*d).is_some())
        .ok_or("Invalid duration.")
}

fn positive(value: &str) -> Result<Duration, &'static str> {
    let d = duration(value)?;
    if d.is_zero() {
        Err("Use a positive timeout.")
    } else {
        Ok(d)
    }
}

fn interval(value: &str) -> Result<Duration, &'static str> {
    let d = duration(value)?;
    if d < Duration::from_secs(2) {
        Err("Minimum interval is 2s.")
    } else {
        Ok(d)
    }
}

pub(super) struct Reading {
    pub(super) identity: Option<Identity>,
    pub(super) condition: StrictMatch,
    pub(super) report: Report,
}

impl Default for Reading {
    fn default() -> Self {
        let mut report = Report::default();
        report.unknown("No sample completed.");
        Self {
            identity: None,
            condition: StrictMatch::Unknown,
            report,
        }
    }
}

#[derive(Default)]
pub(super) struct Frame {
    pub(super) reading: Reading,
    pub(super) sample: u64,
    pub(super) elapsed: Duration,
    pub(super) held: Duration,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub(super) enum End {
    Met,
    Timeout,
    Unknown,
    Cancelled,
    Closed,
}

impl End {
    pub(super) fn code(self) -> i32 {
        match self {
            Self::Met => 0,
            Self::Unknown | Self::Closed => CliExitCode::SOFTWARE.as_i32(),
            Self::Timeout => CliExitCode::TEMPORARY_FAILURE.as_i32(),
            Self::Cancelled => 130,
        }
    }
}

struct PollCompletion {
    end: End,
    frame: Frame,
}

impl Frame {
    fn stopped(mut self, stop: Stop, start: Instant) -> PollCompletion {
        self.elapsed = start.elapsed();
        let end = match stop {
            Stop::Interrupt => End::Cancelled,
            Stop::Closed => End::Closed,
            Stop::Deadline if self.reading.condition == StrictMatch::Unknown => End::Unknown,
            Stop::Deadline => End::Timeout,
        };
        PollCompletion { end, frame: self }
    }
}

async fn drive(
    start: Instant,
    interval: Duration,
    hold: Option<Duration>,
    stop: impl Future<Output = Stop>,
    mut read: impl AsyncFnMut() -> Result<Reading, Error>,
    mut update: impl AsyncFnMut(&Frame) -> bool,
) -> Result<PollCompletion, Error> {
    let mut stop = std::pin::pin!(stop);
    let mut frame = Frame::default();
    let mut since = None;
    let mut next = start;
    loop {
        // Never queue a missed tick or overlap reads. A simultaneous deadline
        // beats a reply, even if both became ready between two polls.
        tokio::select! {
            biased;
            reason = &mut stop => return Ok(frame.stopped(reason, start)),
            _ = sleep_until(next) => {}
        }
        let began = Instant::now();
        let reading = tokio::select! {
            biased;
            reason = &mut stop => return Ok(frame.stopped(reason, start)),
            result = read() => result,
        };
        // One poll may finish decoding a reply after the deadline.
        if let Some(reason) = stop.as_mut().now_or_never() {
            return Ok(frame.stopped(reason, start));
        }
        frame.reading = reading?;
        let now = Instant::now();
        frame.elapsed = now - start;
        frame.sample += 1;
        frame.held = match frame.reading.condition {
            StrictMatch::Match => now - *since.get_or_insert(now),
            StrictMatch::NoMatch | StrictMatch::Unknown => {
                since = None;
                Duration::ZERO
            }
        };
        if frame.reading.condition == StrictMatch::Match && hold.is_some_and(|required| frame.held >= required) {
            return Ok(PollCompletion { frame, end: End::Met });
        }
        let written = tokio::select! {
            biased;
            reason = &mut stop => return Ok(frame.stopped(reason, start)),
            written = update(&frame) => written,
        };
        if !written {
            return Ok(PollCompletion {
                frame,
                end: End::Closed,
            });
        }
        next = began
            .checked_add(interval)
            .ok_or(Error::Usage("Interval out of range."))?;
    }
}

impl Polling {
    pub(in crate::next) fn run(&self, wait: Option<&Wait>, runtime: RuntimeConfig) -> Result<i32, Error> {
        if self.max_calls == 0 {
            return Err(Error::Budget);
        }
        let observation = Observation::new(&self.address, wait.map(|w| w.until.as_str()), self.max_calls)?;
        let target = self.target.live(Some(&self.address)).map_err(Error::Target)?;
        let output = Output::new(self.output, wait.map(|w| w.hold));
        let result = with_preview_client(runtime, |client| {
            self.poll(client, &target, &observation, wait, &output)
        })
        .map_err(|_| Error::Unavailable("The read runtime could not start or shut down cleanly."))??;
        output.finish(&result.frame, result.end)
    }

    async fn poll(
        &self,
        client: Arc<ClientRuntime>,
        target: &Target,
        observation: &Observation<'_>,
        wait: Option<&Wait>,
        output: &Output,
    ) -> Result<PollCompletion, Error> {
        let start = Instant::now();
        let deadline = wait
            .map(|w| {
                start
                    .checked_add(w.timeout)
                    .ok_or(Error::Usage("Timeout out of range."))
            })
            .transpose()?;
        let mut stop = std::pin::pin!(stop_signal(deadline));
        let mut session = tokio::select! {
            biased;
            reason = &mut stop => return Ok(Frame::default().stopped(reason, start)),
            result = Box::pin(open_session(client.clone(), target)) => result?,
        };
        let mut pins = None;
        let result = Box::pin(drive(
            start,
            self.interval,
            wait.map(|w| w.hold),
            &mut stop,
            async || self.read(&mut session, target, observation, &mut pins).await,
            async |frame| output.update(&client, frame).await,
        ))
        .await;
        Box::pin(session.shutdown()).await;
        result
    }

    async fn read(
        &self,
        session: &mut ReadAdminSession,
        target: &Target,
        observation: &Observation<'_>,
        pins: &mut Option<(Identity, Scope)>,
    ) -> Result<Reading, Error> {
        // Discover until first success. Never redirect a running wait to a
        // different cluster, even if the NameServer inventory changes later.
        let result = async {
            let scope = match pins {
                Some((_, scope)) => {
                    scope.remaining = self.max_calls;
                    scope.truncated = false;
                    scope.now_millis = chrono::Utc::now().timestamp_millis();
                    scope
                }
                None => {
                    let resolved = resolve_scope(session, target, &self.target, self.max_calls, false).await?;
                    &mut pins.insert(resolved).1
                }
            };
            let (mut report, condition) = observation.sample(session, scope).await?;
            if scope.truncated {
                report.unknown("A source reached its observation limit");
            }
            report.finish(None)?;
            Ok((report, condition))
        }
        .await;
        let (report, condition) = match result {
            Ok(reading) => reading,
            Err(Error::Missing(reason) | Error::Unavailable(reason)) => {
                let mut report = Report::default();
                report.unknown(reason);
                (report, StrictMatch::Unknown)
            }
            Err(error) => return Err(error),
        };
        Ok(Reading {
            identity: pins.as_ref().map(|(identity, _)| identity.clone()),
            condition,
            report,
        })
    }
}

async fn stop_signal(deadline: Option<Instant>) -> Stop {
    let mut cancel = std::pin::pin!(interrupt());
    if let Some(deadline) = deadline {
        return wait_for_stop(cancel, deadline).await;
    }
    // Watch has no deadline. Renew the timer without dropping the listener.
    loop {
        let wake = Instant::now() + Duration::from_secs(86_400);
        match wait_for_stop(&mut cancel, wake).await {
            Stop::Deadline => continue,
            stop => return stop,
        }
    }
}
