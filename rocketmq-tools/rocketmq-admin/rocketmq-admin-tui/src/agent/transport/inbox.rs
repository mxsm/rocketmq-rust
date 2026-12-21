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

//! Bounded handoff to the UI. Waiting for an execution belongs to the adapter.
//! A receipt only covers the UI's admission decision or current snapshot.

use std::future::{poll_fn, Future};
use std::pin::Pin;
use std::task::Poll;
use std::time::Duration;

use rocketmq_tui_protocol::limits::{INBOX_CAPACITY, REQUESTS_PER_SECOND, REQUEST_BURST};
use rocketmq_tui_protocol::{Call, ErrorCode, Failure, Reply, Request, Response};
use tokio::sync::{mpsc, oneshot};
use tokio::time::Instant;

use super::super::session::Grant;
use super::refusal;

pub(crate) struct Envelope {
    pub(crate) grant: Grant,
    pub(crate) request: Request,
    pub(crate) reply: oneshot::Sender<Reply>,
}

#[derive(Default)]
pub(crate) struct Inbox(Option<Receivers>);

struct Receivers {
    calls: mpsc::Receiver<Envelope>,
    stops: mpsc::Receiver<Envelope>,
}

#[derive(Clone)]
pub(super) struct Ingress {
    calls: mpsc::Sender<Envelope>,
    stops: mpsc::Sender<Envelope>,
}

pub(super) fn channel() -> (Ingress, Inbox) {
    let (calls, call_rx) = mpsc::channel(INBOX_CAPACITY);
    // A full admission queue must not prevent the owner from cancelling.
    let (stops, stop_rx) = mpsc::channel(1);
    (
        Ingress { calls, stops },
        Inbox(Some(Receivers {
            calls: call_rx,
            stops: stop_rx,
        })),
    )
}

impl Inbox {
    pub(crate) async fn recv(&mut self) -> Option<Envelope> {
        let Some(rx) = &mut self.0 else {
            return std::future::pending().await;
        };
        tokio::select! {
            biased;
            Some(stop) = rx.stops.recv() => Some(stop),
            Some(call) = rx.calls.recv() => Some(call),
            else => {
                self.0 = None;
                None
            }
        }
    }
}

// Store credit in units of time. A full request costs one refill interval,
// retaining fractional credit across unsuccessful attempts.
struct Budget {
    last: Instant,
    credit: Duration,
}

impl Budget {
    fn cost() -> Duration {
        Duration::from_secs(1) / REQUESTS_PER_SECOND
    }

    fn new(now: Instant) -> Self {
        Self {
            last: now,
            credit: Self::cost() * REQUEST_BURST,
        }
    }

    fn charge(&mut self, now: Instant) -> Result<(), Failure> {
        let cost = Self::cost();
        let elapsed = now.saturating_duration_since(self.last);
        self.last = now;
        self.credit = self.credit.saturating_add(elapsed).min(cost * REQUEST_BURST);
        if self.credit < cost {
            let delay = (cost - self.credit).as_nanos().div_ceil(1_000_000);
            return Err(Failure {
                code: ErrorCode::RateLimited,
                retry_after_ms: Some(u32::try_from(delay).unwrap_or(u32::MAX)),
            });
        }
        self.credit -= cost;
        Ok(())
    }
}

struct Receipt {
    call_id: u64,
    cancel: bool,
    reply: oneshot::Receiver<Reply>,
}

/// Only the peer's existing service polls receipts. Bound these independently
/// of the inbox, since the UI may own an envelope after dequeuing it.
pub(super) struct Requests {
    ingress: Ingress,
    pending: Vec<Receipt>,
    budget: Budget,
}

impl Requests {
    pub(super) fn new(ingress: Ingress) -> Self {
        Self {
            ingress,
            pending: Vec::new(),
            budget: Budget::new(Instant::now()),
        }
    }

    pub(super) fn contains(&self, call_id: u64) -> bool {
        self.pending.iter().any(|p| p.call_id == call_id)
    }

    pub(super) fn charge(&mut self, now: Instant) -> Result<(), Failure> {
        self.budget.charge(now)
    }

    pub(super) fn submit(&mut self, grant: Grant, call: Call, now: Instant) -> Result<(), Failure> {
        let cancel = matches!(call.request, Request::TuiCancel(_));
        let (tx, limit) = if cancel {
            (&self.ingress.stops, 1)
        } else {
            (&self.ingress.calls, INBOX_CAPACITY)
        };
        if self.pending.iter().filter(|p| p.cancel == cancel).count() >= limit {
            return Err(refusal(ErrorCode::Backpressure));
        }
        let permit = tx.try_reserve().map_err(|error| match error {
            mpsc::error::TrySendError::Full(()) => refusal(ErrorCode::Backpressure),
            mpsc::error::TrySendError::Closed(()) => refusal(ErrorCode::SessionGone),
        })?;
        if !cancel {
            self.budget.charge(now)?;
        }
        let (reply, receipt) = oneshot::channel();
        permit.send(Envelope {
            grant,
            request: call.request,
            reply,
        });
        self.pending.push(Receipt {
            call_id: call.call_id,
            cancel,
            reply: receipt,
        });
        Ok(())
    }

    pub(super) async fn next(&mut self) -> Response {
        poll_fn(|cx| {
            for (index, receipt) in self.pending.iter_mut().enumerate() {
                if let Poll::Ready(result) = Pin::new(&mut receipt.reply).poll(cx) {
                    let call_id = receipt.call_id;
                    self.pending.swap_remove(index);
                    // The UI may have started the command before losing the
                    // receipt. The adapter can recover it using the same key.
                    let reply = result.unwrap_or_else(|_| Reply::Error(refusal(ErrorCode::AdmissionUnknown)));
                    return Poll::Ready(Response { call_id, reply });
                }
            }
            Poll::Pending
        })
        .await
    }
}

#[cfg(test)]
mod tests;
