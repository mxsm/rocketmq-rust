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

//! One task owns both halves of a verified TUI connection. Dropping a tool
//! future abandons only its reply, never the stream or an admitted execution.

use std::sync::Arc;
use std::time::Duration;

use rocketmq_runtime::ChildServiceContext;
use rocketmq_tui_protocol::limits::INBOX_CAPACITY;
use rocketmq_tui_protocol::{Call, ErrorCode, Failure, Reply, Request};
use rocketmq_tui_transport::Client;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::sync::{mpsc, oneshot, OwnedSemaphorePermit, Semaphore};
use tokio::time::{sleep_until, timeout_at, Instant};

use crate::failure;

// A frame returns an admission receipt or a snapshot. The adapter applies
// wait_ms separately, even when the caller requested an immediate result.
const RECEIPT_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Clone)]
pub(crate) struct Link {
    requests: mpsc::Sender<Submission>,
    calls: Arc<Semaphore>,
    stops: Arc<Semaphore>,
}

struct Submission {
    request: Request,
    reply: oneshot::Sender<Reply>,
    slot: OwnedSemaphorePermit,
}

struct Pending {
    call_id: u64,
    deadline: Instant,
    reply: Option<oneshot::Sender<Reply>>,
    admits: bool,
    // Keep the slot until the receipt arrives, even for abandoned waits.
    _slot: OwnedSemaphorePermit,
}

impl Pending {
    fn deliver(&mut self, reply: Reply) {
        if let Some(tx) = self.reply.take() {
            let _ = tx.send(reply);
        }
    }
}

impl Drop for Pending {
    fn drop(&mut self) {
        // A write may have reached the window before disconnect or shutdown.
        // Queued submissions that never began a write just lose their sender.
        if self.admits && self.reply.is_some() {
            self.deliver(Reply::Error(failure(ErrorCode::AdmissionUnknown)));
        }
    }
}

pub(crate) fn start<S>(client: Client<S>, scope: &ChildServiceContext) -> Result<Link, Failure>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let (requests, inbox) = mpsc::channel(INBOX_CAPACITY + 1);
    scope
        .spawn_cancellable_service("tui-mcp-link", exchange(client, inbox))
        .map_err(|_| failure(ErrorCode::SessionGone))?;
    Ok(Link {
        requests,
        calls: Arc::new(Semaphore::new(INBOX_CAPACITY)),
        stops: Arc::new(Semaphore::new(1)),
    })
}

impl Link {
    pub(crate) fn is_closed(&self) -> bool {
        self.requests.is_closed()
    }

    pub(crate) async fn call(&self, request: Request) -> Result<Reply, Failure> {
        // Mirror the window's reserved cancellation lane even when every
        // ordinary call is awaiting its admission decision.
        let slots = if matches!(request, Request::TuiCancel(_)) {
            &self.stops
        } else {
            &self.calls
        };
        let slot = slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| failure(ErrorCode::Backpressure))?;
        let (reply, receipt) = oneshot::channel();
        self.requests
            .try_send(Submission { request, reply, slot })
            .map_err(|error| match error {
                mpsc::error::TrySendError::Full(_) => failure(ErrorCode::Backpressure),
                mpsc::error::TrySendError::Closed(_) => failure(ErrorCode::SessionGone),
            })?;
        match receipt.await.map_err(|_| failure(ErrorCode::SessionGone))? {
            Reply::Error(error) => Err(error),
            reply => Ok(reply),
        }
    }
}

async fn transmit<S: AsyncWrite + Unpin>(
    mut writer: Client<S>,
    mut inbox: mpsc::Receiver<Submission>,
    sent: mpsc::Sender<Pending>,
) {
    for call_id in 1..=u64::MAX {
        let Some(Submission { request, reply, slot }) = inbox.recv().await else {
            return;
        };
        if reply.is_closed() {
            continue;
        }
        let deadline = Instant::now() + RECEIPT_TIMEOUT;
        // Register before writing the first byte. The same permit bounds the
        // submission queue, this handoff and all outstanding receipts together.
        let receipt = Pending {
            call_id,
            deadline,
            reply: Some(reply),
            admits: matches!(request, Request::TuiExecute(_) | Request::TuiProposeChange(_)),
            _slot: slot,
        };
        if sent.try_send(receipt).is_err() {
            return;
        }
        let call = Call { call_id, request };
        if !matches!(timeout_at(deadline, writer.send(&call)).await, Ok(Ok(()))) {
            return;
        }
    }
}

async fn exchange<S: AsyncRead + AsyncWrite + Unpin>(client: Client<S>, inbox: mpsc::Receiver<Submission>) {
    let (mut reader, writer) = client.split();
    let (sent, mut started) = mpsc::channel(INBOX_CAPACITY + 1);
    // Poll both directions within this service. A full pipe must never
    // prevent draining a large response to a previous call.
    let writing = transmit(writer, inbox, sent);
    tokio::pin!(writing);
    let mut pending = Vec::<Pending>::with_capacity(INBOX_CAPACITY + 1);
    loop {
        // Keep partial reads alive while sending new calls. Any framing error
        // or timeout discards both halves and settles all remaining callers.
        let receive = reader.receive();
        tokio::pin!(receive);
        let response = loop {
            let deadline = pending.first().map(|p| p.deadline);
            tokio::select! {
                biased;
                _ = sleep_until(deadline.unwrap_or_else(Instant::now)), if deadline.is_some() => return,
                // Consume registration before a response already on the pipe.
                Some(receipt) = started.recv() => pending.push(receipt),
                received = &mut receive => match received {
                    Ok(response) => break response,
                    Err(_) => return,
                },
                _ = &mut writing => return,
            }
        };
        let Some(index) = pending.iter().position(|p| p.call_id == response.call_id) else {
            // Unknown or duplicate receipts break correlation on this stream.
            return;
        };
        // Preserve send order so the first entry has the earliest deadline.
        pending.remove(index).deliver(response.reply);
    }
}

#[cfg(test)]
mod tests;
