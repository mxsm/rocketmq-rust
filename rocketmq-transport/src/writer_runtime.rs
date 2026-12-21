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

use std::num::NonZeroUsize;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;
use std::time::Instant;

use rocketmq_error::SharedError;
use tokio::sync::mpsc;
use tokio::sync::oneshot;

use crate::admission::AdmissionClass;
use crate::connection::record_transport_write;
use crate::connection::ConnectionFrameWriter;
use crate::connection::ConnectionState;
use crate::connection::SessionWriterDiagnostics;
use crate::connection::SessionWriterSnapshot;
use crate::deadline::RequestDeadline;
use crate::error_helpers::argument_invalid;
use crate::error_helpers::client_shutting_down;
use crate::error_helpers::connection_failed;
use crate::error_helpers::connection_failed_without_source;
use crate::error_helpers::TransportStage;
use crate::session_executor::SessionRequestActivity;
use crate::telemetry::TransportTelemetry;
use crate::write_result::WriterFailure;
use crate::write_strategy::OutboundPayload;
use crate::write_strategy::QueuedWrite;
use crate::write_strategy::QueuedWriteCancellation;
use crate::write_strategy::ResponseQueueWaitObservation;

/// Hard bounds for one writer micro-batch.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MicroBatchConfig {
    pub max_items: NonZeroUsize,
    pub max_bytes: NonZeroUsize,
    pub max_delay: Duration,
    pub max_iov: NonZeroUsize,
}

impl Default for MicroBatchConfig {
    fn default() -> Self {
        Self {
            max_items: NonZeroUsize::new(8).expect("non-zero batch item default"),
            max_bytes: NonZeroUsize::new(256 * 1024).expect("non-zero batch byte default"),
            // Ready backlog is still batched immediately. A non-zero sub-millisecond timer is
            // opt-in because its effective delay can be one scheduler tick (about 15.6 ms on
            // default Windows timer resolution), which is unacceptable for singleton RPCs.
            max_delay: Duration::ZERO,
            max_iov: NonZeroUsize::new(64).expect("non-zero iovec default"),
        }
    }
}

/// Independent queue limits and fairness policy for control and data writes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WriterQueueConfig {
    pub data_capacity: NonZeroUsize,
    pub control_capacity: NonZeroUsize,
    pub data_max_bytes: NonZeroUsize,
    pub control_max_bytes: NonZeroUsize,
    pub control_burst: NonZeroUsize,
    pub max_write_stall: Duration,
    pub batch: MicroBatchConfig,
}

impl Default for WriterQueueConfig {
    fn default() -> Self {
        Self {
            data_capacity: NonZeroUsize::new(960).expect("non-zero data queue default"),
            control_capacity: NonZeroUsize::new(64).expect("non-zero control queue default"),
            data_max_bytes: NonZeroUsize::new(16 * 1024 * 1024).expect("non-zero data byte default"),
            control_max_bytes: NonZeroUsize::new(1024 * 1024).expect("non-zero control byte default"),
            control_burst: NonZeroUsize::new(8).expect("non-zero control burst default"),
            max_write_stall: Duration::from_secs(30),
            batch: MicroBatchConfig::default(),
        }
    }
}

impl WriterQueueConfig {
    pub(crate) fn validate(self) -> Result<Self, SharedError> {
        if self.max_write_stall.is_zero() {
            return Err(argument_invalid());
        }
        Ok(self)
    }

    pub(crate) fn total_capacity(self) -> usize {
        self.data_capacity.get().saturating_add(self.control_capacity.get())
    }
}

struct LaneEnvelope {
    write: Option<QueuedWrite>,
    bytes: usize,
    queued_items: Arc<AtomicUsize>,
    queued_bytes: Arc<AtomicUsize>,
}

impl LaneEnvelope {
    fn into_write(mut self) -> QueuedWrite {
        self.write.take().expect("lane envelope owns one queued write")
    }

    fn encoded_len(&self) -> usize {
        self.bytes
    }
}

impl Drop for LaneEnvelope {
    fn drop(&mut self) {
        self.queued_items.fetch_sub(1, Ordering::AcqRel);
        self.queued_bytes.fetch_sub(self.bytes, Ordering::AcqRel);
    }
}

#[derive(Clone)]
struct LaneSender {
    sender: mpsc::Sender<LaneEnvelope>,
    max_bytes: usize,
    queued_items: Arc<AtomicUsize>,
    queued_bytes: Arc<AtomicUsize>,
}

pub(crate) enum WriterEnqueueResult {
    Enqueued,
    Full(QueuedWrite),
    Closed(QueuedWrite),
}

impl LaneSender {
    fn try_send(&self, write: QueuedWrite) -> WriterEnqueueResult {
        let bytes = write.encoded_len();
        if !try_reserve_bytes(&self.queued_bytes, self.max_bytes, bytes) {
            return WriterEnqueueResult::Full(write);
        }
        self.queued_items.fetch_add(1, Ordering::AcqRel);
        let envelope = LaneEnvelope {
            write: Some(write),
            bytes,
            queued_items: Arc::clone(&self.queued_items),
            queued_bytes: Arc::clone(&self.queued_bytes),
        };
        match self.sender.try_send(envelope) {
            Ok(()) => WriterEnqueueResult::Enqueued,
            Err(mpsc::error::TrySendError::Full(envelope)) => WriterEnqueueResult::Full(envelope.into_write()),
            Err(mpsc::error::TrySendError::Closed(envelope)) => WriterEnqueueResult::Closed(envelope.into_write()),
        }
    }
}

/// Reserves `bytes` of a lane's queued-byte budget.
///
/// The budget bounds the backlog, not the size of one write: the codec has already limited each
/// frame to the maximum frame size. An empty lane therefore admits one write larger than `limit`,
/// so such a write (for example a RegisterBroker body above the 1 MiB control budget) waits for
/// the lane to drain instead of being rejected forever. Every later write is refused until the
/// oversized one leaves the queue.
fn try_reserve_bytes(counter: &AtomicUsize, limit: usize, bytes: usize) -> bool {
    let mut current = counter.load(Ordering::Acquire);
    loop {
        let Some(next) = current.checked_add(bytes) else {
            return false;
        };
        if next > limit && current != 0 {
            return false;
        }
        match counter.compare_exchange_weak(current, next, Ordering::AcqRel, Ordering::Acquire) {
            Ok(_) => return true,
            Err(observed) => current = observed,
        }
    }
}

struct CloseRequest {
    completion: oneshot::Sender<Result<(), rocketmq_error::SharedError>>,
}

/// Cloneable capability for the two bounded writer lanes and independent close signal.
#[derive(Clone)]
pub(crate) struct WriterLanes {
    control: LaneSender,
    data: LaneSender,
    close: mpsc::Sender<CloseRequest>,
}

impl WriterLanes {
    pub(crate) fn enrich_snapshot(&self, snapshot: &mut SessionWriterSnapshot) {
        snapshot.control_capacity = self.control.sender.max_capacity();
        snapshot.control_queued_items = self.control.queued_items.load(Ordering::Acquire);
        snapshot.control_queued_bytes = self.control.queued_bytes.load(Ordering::Acquire);
        snapshot.data_capacity = self.data.sender.max_capacity();
        snapshot.data_queued_items = self.data.queued_items.load(Ordering::Acquire);
        snapshot.data_queued_bytes = self.data.queued_bytes.load(Ordering::Acquire);
    }

    pub(crate) fn try_send(&self, class: AdmissionClass, write: QueuedWrite) -> WriterEnqueueResult {
        match class {
            AdmissionClass::Control => self.control.try_send(write),
            AdmissionClass::Data => self.data.try_send(write),
        }
    }

    pub(crate) async fn close(
        &self,
        completion: oneshot::Sender<Result<(), rocketmq_error::SharedError>>,
    ) -> Result<(), mpsc::error::SendError<()>> {
        self.close
            .send(CloseRequest { completion })
            .await
            .map_err(|_| mpsc::error::SendError(()))
    }

    pub(crate) async fn wait_for_close(
        &self,
        mut result: oneshot::Receiver<Result<(), rocketmq_error::SharedError>>,
    ) -> Result<(), rocketmq_error::SharedError> {
        // A send can reserve capacity before the writer is dropped and publish
        // afterwards. Its queued receipt then lives as long as these senders,
        // so waiting only for the oneshot would stall session retirement.
        tokio::select! {
            biased;
            result = &mut result => result
                .unwrap_or_else(|source| Err(connection_failed(TransportStage::Closed, source))),
            // The writer can publish between polling the two branches. Recheck
            // synchronously so its receipt, including its original error, wins.
            () = self.close.closed() => result.try_recv()
                .unwrap_or_else(|_| Err(connection_failed_without_source(TransportStage::Closed))),
        }
    }
}

pub(crate) struct WriterReceivers {
    control: mpsc::Receiver<LaneEnvelope>,
    data: mpsc::Receiver<LaneEnvelope>,
    close: mpsc::Receiver<CloseRequest>,
    deferred: Option<LaneEnvelope>,
    control_taken: usize,
    config: WriterQueueConfig,
    #[cfg(test)]
    batch_wait_started: Option<Arc<tokio::sync::Notify>>,
}

pub(crate) fn writer_lanes(config: WriterQueueConfig) -> (WriterLanes, WriterReceivers) {
    let control_items = Arc::new(AtomicUsize::new(0));
    let control_bytes = Arc::new(AtomicUsize::new(0));
    let data_items = Arc::new(AtomicUsize::new(0));
    let data_bytes = Arc::new(AtomicUsize::new(0));
    let (control_tx, control_rx) = mpsc::channel(config.control_capacity.get());
    let (data_tx, data_rx) = mpsc::channel(config.data_capacity.get());
    let (close_tx, close_rx) = mpsc::channel(1);
    (
        WriterLanes {
            control: LaneSender {
                sender: control_tx,
                max_bytes: config.control_max_bytes.get(),
                queued_items: control_items,
                queued_bytes: control_bytes,
            },
            data: LaneSender {
                sender: data_tx,
                max_bytes: config.data_max_bytes.get(),
                queued_items: data_items,
                queued_bytes: data_bytes,
            },
            close: close_tx,
        },
        WriterReceivers {
            control: control_rx,
            data: data_rx,
            close: close_rx,
            deferred: None,
            control_taken: 0,
            config,
            #[cfg(test)]
            batch_wait_started: None,
        },
    )
}

// Boxing `LaneEnvelope` would add one allocation to every writer dequeue on the transport hot path.
#[allow(
    clippy::large_enum_variant,
    reason = "the single writer actor keeps only one event live at a time"
)]
enum WriterEvent {
    Write(LaneEnvelope),
    Close(CloseRequest),
    Closed,
}

impl WriterReceivers {
    #[cfg(test)]
    fn notify_when_collecting_batch(&mut self, signal: Arc<tokio::sync::Notify>) {
        self.batch_wait_started = Some(signal);
    }

    fn take_ready(&mut self) -> Option<LaneEnvelope> {
        if let Some(envelope) = self.deferred.take() {
            return Some(envelope);
        }
        if self.control_taken >= self.config.control_burst.get() {
            if let Ok(next) = self.data.try_recv() {
                self.observe(AdmissionClass::Data);
                return Some(next);
            }
        }
        if let Ok(next) = self.control.try_recv() {
            self.observe(AdmissionClass::Control);
            return Some(next);
        }
        if let Ok(next) = self.data.try_recv() {
            self.observe(AdmissionClass::Data);
            return Some(next);
        }
        None
    }

    fn observe(&mut self, class: AdmissionClass) {
        match class {
            AdmissionClass::Control => self.control_taken = self.control_taken.saturating_add(1),
            AdmissionClass::Data => self.control_taken = 0,
        }
    }

    async fn recv(&mut self) -> WriterEvent {
        if let Ok(close) = self.close.try_recv() {
            return WriterEvent::Close(close);
        }
        if let Some(next) = self.take_ready() {
            return WriterEvent::Write(next);
        }
        if self.close.is_closed() {
            return tokio::select! {
                biased;
                next = self.control.recv() => match next {
                    Some(next) => {
                        self.observe(AdmissionClass::Control);
                        WriterEvent::Write(next)
                    }
                    None => match self.data.recv().await {
                        Some(next) => {
                            self.observe(AdmissionClass::Data);
                            WriterEvent::Write(next)
                        }
                        None => WriterEvent::Closed,
                    },
                },
                next = self.data.recv() => match next {
                    Some(next) => {
                        self.observe(AdmissionClass::Data);
                        WriterEvent::Write(next)
                    }
                    None => match self.control.recv().await {
                        Some(next) => {
                            self.observe(AdmissionClass::Control);
                            WriterEvent::Write(next)
                        }
                        None => WriterEvent::Closed,
                    },
                },
            };
        }
        tokio::select! {
            biased;
            close = self.close.recv() => close.map_or(WriterEvent::Closed, WriterEvent::Close),
            next = self.control.recv() => match next {
                Some(next) => {
                    self.observe(AdmissionClass::Control);
                    WriterEvent::Write(next)
                }
                None => match self.data.recv().await {
                    Some(next) => {
                        self.observe(AdmissionClass::Data);
                        WriterEvent::Write(next)
                    }
                    None => WriterEvent::Closed,
                },
            },
            next = self.data.recv() => match next {
                Some(next) => {
                    self.observe(AdmissionClass::Data);
                    WriterEvent::Write(next)
                }
                None => match self.control.recv().await {
                    Some(next) => {
                        self.observe(AdmissionClass::Control);
                        WriterEvent::Write(next)
                    }
                    None => WriterEvent::Closed,
                },
            },
        }
    }

    #[cfg(test)]
    pub(crate) async fn drop_next_write_for_test(&mut self) {
        match self.recv().await {
            WriterEvent::Write(envelope) => drop(envelope),
            WriterEvent::Close(_) | WriterEvent::Closed => panic!("expected queued writer envelope"),
        }
    }

    #[cfg(test)]
    pub(crate) async fn complete_next_write_for_test(&mut self, result: crate::write_result::WriterResult) {
        match self.recv().await {
            WriterEvent::Write(envelope) => envelope.into_write().completion.complete(result),
            WriterEvent::Close(_) | WriterEvent::Closed => panic!("expected queued writer envelope"),
        }
    }

    fn collect_ready(&mut self, batch: &mut Vec<LaneEnvelope>) {
        // Keep a running total: summing the whole batch per candidate made a full batch quadratic.
        let mut batch_bytes = batch
            .iter()
            .fold(0usize, |total, item| total.saturating_add(item.encoded_len()));
        while batch.len() < self.config.batch.max_items.get() {
            let Some(next) = self.take_ready() else {
                break;
            };
            let next_bytes = next.encoded_len();
            if batch_bytes.saturating_add(next_bytes) > self.config.batch.max_bytes.get() {
                self.deferred = Some(next);
                break;
            }
            batch_bytes = batch_bytes.saturating_add(next_bytes);
            batch.push(next);
        }
    }

    async fn collect_batch(&mut self, batch: &mut Vec<LaneEnvelope>) -> Option<CloseRequest> {
        self.collect_ready(batch);
        if batch.len() >= self.config.batch.max_items.get() || self.config.batch.max_delay.is_zero() {
            return None;
        }
        let deadline_remaining = batch
            .iter()
            .filter_map(|envelope| envelope.write.as_ref().and_then(|write| write.deadline))
            .map(RequestDeadline::remaining)
            .min();
        let wait = deadline_remaining.map_or(self.config.batch.max_delay, |remaining| {
            remaining.min(self.config.batch.max_delay)
        });
        if wait.is_zero() {
            return None;
        }
        #[cfg(test)]
        if let Some(signal) = self.batch_wait_started.take() {
            signal.notify_one();
        }
        match tokio::time::timeout(wait, self.recv()).await {
            Ok(WriterEvent::Write(next)) => {
                let bytes = batch
                    .iter()
                    .fold(0usize, |total, item| total.saturating_add(item.encoded_len()));
                if bytes.saturating_add(next.encoded_len()) <= self.config.batch.max_bytes.get() {
                    batch.push(next);
                    self.collect_ready(batch);
                } else {
                    self.deferred = Some(next);
                }
                None
            }
            Ok(WriterEvent::Close(close)) => Some(close),
            Ok(WriterEvent::Closed) | Err(_) => None,
        }
    }

    fn is_drained(&self) -> bool {
        self.deferred.is_none() && self.control.is_empty() && self.data.is_empty()
    }

    fn close_business_lanes(&mut self) {
        self.control.close();
        self.data.close();
    }

    fn fail_remaining(&mut self, diagnostics: &SessionWriterDiagnostics, failure: &WriterFailure) {
        if let Some(envelope) = self.deferred.take() {
            fail_envelope(envelope, diagnostics, failure);
        }
        while let Ok(envelope) = self.control.try_recv() {
            fail_envelope(envelope, diagnostics, failure);
        }
        while let Ok(envelope) = self.data.try_recv() {
            fail_envelope(envelope, diagnostics, failure);
        }
        while let Ok(close) = self.close.try_recv() {
            let error = failure
                .clone()
                .into_shared_error()
                .unwrap_or_else(|_| client_shutting_down());
            let _ = close.completion.send(Err(error));
        }
    }
}

fn fail_envelope(envelope: LaneEnvelope, diagnostics: &SessionWriterDiagnostics, failure: &WriterFailure) {
    let write = envelope.into_write();
    diagnostics.finish_not_started(write.enqueued_at, write.encoded_len(), false);
    write.completion.complete(Err(failure.for_queued_follower()));
}

/// Largest batch that waits one scheduler turn for responses of requests still running.
const COALESCE_MAX_ITEMS: usize = 2;

/// Whether a batch of `queued` responses should wait one turn before it is written.
///
/// It waits only while more of the session's requests are running than the batch holds, so a
/// response that has no running sibling (a synchronous caller) goes out at once. Larger batches
/// never wait: a busy session that waited behind its own requests lost throughput.
fn waits_for_running_requests(queued: usize, running: usize) -> bool {
    queued <= COALESCE_MAX_ITEMS && running > queued
}

/// Lets requests that are still running queue their responses into this batch.
///
/// On a session task that also reads, each response from a request task on another worker wakes
/// the writer, and with few requests in flight per session nearly every response went out in its
/// own `writev`. One yield lets the session's own request tasks, which usually wait in the same
/// worker's queue, finish first; whatever they queued is written with this batch.
async fn coalesce_running_responses(
    receivers: &mut WriterReceivers,
    activity: Option<&SessionRequestActivity>,
    batch: &mut Vec<LaneEnvelope>,
) {
    let Some(activity) = activity else {
        return;
    };
    if !waits_for_running_requests(batch.len(), activity.running()) {
        return;
    }
    tokio::task::yield_now().await;
    receivers.collect_ready(batch);
}

/// Runs the sole socket writer owner until graceful close, cancellation, or a poisoned write.
///
/// `request_activity` is set for a writer that shares the session task with its reader; such a
/// writer waits one turn before a small batch while the session's requests are still running.
pub(crate) async fn run_session_writer(
    mut frame_writer: ConnectionFrameWriter,
    mut receivers: WriterReceivers,
    diagnostics: Arc<SessionWriterDiagnostics>,
    state: tokio::sync::watch::Sender<ConnectionState>,
    reader_shutdown: tokio_util::sync::CancellationToken,
    telemetry: TransportTelemetry,
    request_activity: Option<SessionRequestActivity>,
) {
    let mut closing: Option<CloseRequest> = None;
    let mut scratch = BatchScratch::with_capacity(receivers.config.batch.max_items.get());
    loop {
        if closing.is_some() && receivers.is_drained() {
            let result = frame_writer
                .shutdown()
                .await
                .map_err(|source| connection_failed(TransportStage::Closed, source));
            if let Some(close) = closing.take() {
                let _ = close.completion.send(result);
            }
            break;
        }
        let event = if closing.is_some() {
            receivers.take_ready().map_or(WriterEvent::Closed, WriterEvent::Write)
        } else {
            receivers.recv().await
        };
        match event {
            WriterEvent::Write(first) => {
                scratch.envelopes.push(first);
                let mut close_during_batch = receivers.collect_batch(&mut scratch.envelopes).await;
                if close_during_batch.is_none() && closing.is_none() {
                    coalesce_running_responses(&mut receivers, request_activity.as_ref(), &mut scratch.envelopes).await;
                }
                match write_batch(
                    &mut frame_writer,
                    &diagnostics,
                    &telemetry,
                    &reader_shutdown,
                    receivers.config,
                    &mut scratch,
                )
                .await
                {
                    BatchWriteDisposition::Continue => {}
                    BatchWriteDisposition::Poisoned(failure) => {
                        let _ = state.send(ConnectionState::Degraded);
                        receivers.close_business_lanes();
                        let _ = frame_writer.shutdown().await;
                        receivers.fail_remaining(&diagnostics, &failure);
                        if let Some(close) = close_during_batch.take() {
                            let error = failure
                                .clone()
                                .into_shared_error()
                                .unwrap_or_else(|_| client_shutting_down());
                            let _ = close.completion.send(Err(error));
                        }
                        if let Some(close) = closing.take() {
                            let error = failure
                                .clone()
                                .into_shared_error()
                                .unwrap_or_else(|_| client_shutting_down());
                            let _ = close.completion.send(Err(error));
                        }
                        let _ = state.send(ConnectionState::Closed);
                        reader_shutdown.cancel();
                        break;
                    }
                }
                if let Some(close) = close_during_batch {
                    receivers.close_business_lanes();
                    closing = Some(close);
                }
            }
            WriterEvent::Close(close) => {
                receivers.close_business_lanes();
                closing = Some(close);
            }
            WriterEvent::Closed => {
                if closing.is_some() {
                    continue;
                }
                break;
            }
        }
    }
}

enum BatchWriteDisposition {
    Continue,
    Poisoned(WriterFailure),
}

/// Vectors one writer reuses for every batch, so a batch allocates none of them. Each is empty
/// between batches.
struct BatchScratch {
    envelopes: Vec<LaneEnvelope>,
    ready: Vec<QueuedWrite>,
    started_at: Vec<Option<Instant>>,
}

impl BatchScratch {
    fn with_capacity(max_items: usize) -> Self {
        Self {
            envelopes: Vec::with_capacity(max_items),
            ready: Vec::with_capacity(max_items),
            started_at: Vec::with_capacity(max_items),
        }
    }
}

async fn write_batch(
    frame_writer: &mut ConnectionFrameWriter,
    diagnostics: &SessionWriterDiagnostics,
    telemetry: &TransportTelemetry,
    reader_shutdown: &tokio_util::sync::CancellationToken,
    config: WriterQueueConfig,
    scratch: &mut BatchScratch,
) -> BatchWriteDisposition {
    let BatchScratch {
        envelopes,
        ready,
        started_at,
    } = scratch;
    for envelope in envelopes.drain(..) {
        let write = envelope.into_write();
        if !write.progress.claim_for_writer() {
            let cancellation = write
                .progress
                .cancellation_reason()
                .unwrap_or(QueuedWriteCancellation::Deadline);
            diagnostics.finish_not_started(
                write.enqueued_at,
                write.encoded_len(),
                cancellation == QueuedWriteCancellation::Deadline,
            );
            let failure = match cancellation {
                QueuedWriteCancellation::Deadline => WriterFailure::deadline_expired(),
                QueuedWriteCancellation::Request => WriterFailure::cancelled(),
                QueuedWriteCancellation::SessionClosed => WriterFailure::session_closed(),
            };
            write.completion.complete(Err(failure));
            continue;
        }
        if write.deadline.is_some_and(|deadline| deadline.is_expired()) {
            diagnostics.finish_not_started(write.enqueued_at, write.encoded_len(), true);
            write.completion.complete(Err(WriterFailure::deadline_expired()));
            continue;
        }
        ready.push(write);
    }
    if ready.is_empty() {
        return BatchWriteDisposition::Continue;
    }
    let mut active_batch = ActiveBatchDropGuard::new(reader_shutdown, ready);
    let stall_deadline = RequestDeadline::after(config.max_write_stall);
    let write_deadline = ready
        .iter()
        .filter_map(|write| write.deadline)
        .fold(stall_deadline, |earliest, next| {
            if next.instant() < earliest.instant() {
                next
            } else {
                earliest
            }
        });
    // A single write, the common case at low concurrency, needs no payload list allocation.
    let single_payload: [&OutboundPayload; 1];
    let batch_payloads: Vec<&OutboundPayload>;
    let payloads: &[&OutboundPayload] = if let [write] = ready.as_slice() {
        single_payload = [write.payload()];
        &single_payload
    } else {
        batch_payloads = ready.iter().map(QueuedWrite::payload).collect();
        &batch_payloads
    };
    started_at.clear();
    started_at.resize(ready.len(), None);
    let mut write_started = false;
    let result = {
        let mut mark_started = || {
            if write_started {
                return;
            }
            write_started = true;
            for (write, started_at) in ready.iter().zip(started_at.iter_mut()) {
                write.progress.start_write();
                if let (ResponseQueueWaitObservation::Response, Some(enqueued_at)) =
                    (write.response_queue_wait_observation, write.enqueued_at)
                {
                    telemetry.record_response_queue_wait(Instant::now().saturating_duration_since(enqueued_at));
                }
                *started_at = Some(diagnostics.start_write(write.enqueued_at, write.encoded_len()));
            }
        };
        match write_deadline
            .timeout(frame_writer.write_transport_payloads_with_start(
                payloads,
                config.batch.max_iov.get(),
                &mut mark_started,
            ))
            .await
        {
            Ok(Ok(())) => Ok(()),
            Ok(Err(error)) => Err(if write_started {
                WriterFailure::from_io(crate::dispatch::WriteProgress::PossiblyPartial, error)
            } else {
                WriterFailure::from_io(crate::dispatch::WriteProgress::NotStarted, error)
            }),
            Err(source) => Err(if write_started {
                WriterFailure::write_timeout_caused_by(
                    crate::dispatch::WriteProgress::PossiblyPartial,
                    write_deadline.budget_millis(),
                    source,
                )
            } else {
                WriterFailure::prewrite_timeout(write_deadline.budget_millis(), write_deadline.instant())
            }),
        }
    };
    active_batch.disarm();
    drop(active_batch);
    let succeeded = result.is_ok();
    if succeeded {
        let written_bytes = ready
            .iter()
            .fold(0usize, |total, write| total.saturating_add(write.encoded_len()));
        telemetry.record_outbound_written_plaintext_bytes(written_bytes);
    }
    for (write, started_at) in ready.drain(..).zip(started_at.drain(..)) {
        let encoded_len = write.encoded_len();
        if let Some(started_at) = started_at {
            diagnostics.finish_write(started_at, succeeded, !succeeded && write_deadline.is_expired());
        } else {
            diagnostics.finish_not_started(
                write.enqueued_at,
                encoded_len,
                !succeeded && write_deadline.is_expired(),
            );
        }
        drop(write.permit);
        let completion = match &result {
            Ok(()) => {
                record_transport_write(encoded_len);
                Ok(())
            }
            Err(failure) => Err(failure.clone()),
        };
        write.completion.complete(completion);
    }
    match result {
        Err(failure)
            if failure.progress() == Some(crate::dispatch::WriteProgress::PossiblyPartial)
                || frame_writer.is_poisoned() =>
        {
            BatchWriteDisposition::Poisoned(failure)
        }
        _ => BatchWriteDisposition::Continue,
    }
}

struct ActiveBatchDropGuard<'a> {
    reader_shutdown: &'a tokio_util::sync::CancellationToken,
    ready: &'a [QueuedWrite],
    armed: bool,
}

impl<'a> ActiveBatchDropGuard<'a> {
    fn new(reader_shutdown: &'a tokio_util::sync::CancellationToken, ready: &'a [QueuedWrite]) -> Self {
        Self {
            reader_shutdown,
            ready,
            armed: true,
        }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for ActiveBatchDropGuard<'_> {
    fn drop(&mut self) {
        if !self.armed || !self.reader_shutdown.is_cancelled() {
            return;
        }
        for write in self.ready {
            write.progress.cancel_claimed_for_session_close();
        }
    }
}

#[cfg(test)]
#[path = "../tests/unit/writer_runtime/queue_failure_semantics.rs"]
mod queue_failure_semantics_tests;

#[cfg(test)]
mod queue_regression_tests {
    use std::num::NonZeroUsize;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;
    use std::sync::Arc;
    use std::time::Duration;
    use std::time::Instant;

    use bytes::Bytes;
    use tokio::sync::oneshot;

    use super::coalesce_running_responses;
    use super::try_reserve_bytes;
    use super::waits_for_running_requests;
    use super::writer_lanes;
    use super::CloseRequest;
    use super::LaneEnvelope;
    use super::MicroBatchConfig;
    use super::WriterEnqueueResult;
    use super::WriterEvent;
    use super::WriterQueueConfig;
    use crate::admission::AdmissionClass;
    use crate::admission::AdmissionController;
    use crate::admission::AdmissionLimits;
    use crate::admission::AdmissionResource;
    use crate::admission::AdmissionScope;
    use crate::error_helpers::connection_failed;
    use crate::error_helpers::TransportStage;
    use crate::session_executor::SessionRequestActivity;
    use crate::write_strategy::OutboundPayload;
    use crate::write_strategy::QueuedWrite;
    use crate::write_strategy::QueuedWriteProgress;

    fn queued_write(target: &'static str, bytes: usize) -> QueuedWrite {
        let admission = AdmissionController::new(AdmissionLimits::default());
        let handle = admission
            .prepare_scope(AdmissionScope::new("127.0.0.1".parse().expect("loopback")))
            .expect("prepare scope");
        let permit = handle
            .try_acquire(AdmissionResource::Queued, bytes, AdmissionClass::Data)
            .expect("queue admission");
        let (completion, _result) = oneshot::channel();
        let mut payload = vec![0; bytes];
        payload[..target.len()].copy_from_slice(target.as_bytes());
        QueuedWrite::data(
            OutboundPayload::Contiguous(Bytes::from(payload)),
            crate::write_strategy::WriteCompletion::Caller(completion),
            permit,
            None,
            Arc::new(QueuedWriteProgress::waiting()),
            Instant::now(),
        )
    }

    /// The label `queued_write` stored at the start of the payload.
    fn label(write: &QueuedWrite) -> String {
        match write.payload() {
            OutboundPayload::Contiguous(bytes) => {
                let end = bytes.iter().position(|byte| *byte == 0).unwrap_or(bytes.len());
                String::from_utf8(bytes[..end].to_vec()).expect("ASCII label")
            }
            _ => panic!("test writes use contiguous payloads"),
        }
    }

    fn expect_enqueued(enqueue_result: WriterEnqueueResult) {
        match enqueue_result {
            WriterEnqueueResult::Enqueued => {}
            WriterEnqueueResult::Full(write) | WriterEnqueueResult::Closed(write) => {
                drop(write);
                panic!("writer queue accepts the test item")
            }
        }
    }

    fn expect_full(enqueue_result: WriterEnqueueResult) {
        match enqueue_result {
            WriterEnqueueResult::Full(write) => drop(write),
            WriterEnqueueResult::Enqueued => panic!("full writer queue accepted the test item"),
            WriterEnqueueResult::Closed(write) => {
                drop(write);
                panic!("writer queue closed instead of reporting capacity")
            }
        }
    }

    fn queue_config() -> WriterQueueConfig {
        WriterQueueConfig {
            data_capacity: NonZeroUsize::new(4).expect("non-zero"),
            control_capacity: NonZeroUsize::new(4).expect("non-zero"),
            data_max_bytes: NonZeroUsize::new(256).expect("non-zero"),
            control_max_bytes: NonZeroUsize::new(256).expect("non-zero"),
            control_burst: NonZeroUsize::new(2).expect("non-zero"),
            max_write_stall: Duration::from_secs(1),
            batch: MicroBatchConfig {
                max_items: NonZeroUsize::new(3).expect("non-zero"),
                max_bytes: NonZeroUsize::new(128).expect("non-zero"),
                max_delay: Duration::ZERO,
                max_iov: NonZeroUsize::new(8).expect("non-zero"),
            },
        }
    }

    #[test]
    fn byte_reservation_is_bounded() {
        let bytes = AtomicUsize::new(0);
        assert!(try_reserve_bytes(&bytes, 8, 8));
        assert!(!try_reserve_bytes(&bytes, 8, 1));
        assert_eq!(bytes.load(Ordering::Acquire), 8);
    }

    #[test]
    fn empty_budget_admits_one_oversized_write() {
        let bytes = AtomicUsize::new(0);
        assert!(try_reserve_bytes(&bytes, 8, 20));
        assert!(!try_reserve_bytes(&bytes, 8, 1));
        assert_eq!(bytes.load(Ordering::Acquire), 20);

        bytes.fetch_sub(20, Ordering::AcqRel);
        assert!(try_reserve_bytes(&bytes, 8, 1));
        assert!(!try_reserve_bytes(&bytes, 8, 20));
    }

    #[tokio::test]
    async fn control_write_above_the_byte_budget_waits_only_for_an_empty_lane() {
        let (lanes, mut receivers) = writer_lanes(queue_config());
        // Larger than `control_max_bytes` (256), as a RegisterBroker body above 1 MiB is in production.
        expect_enqueued(lanes.try_send(AdmissionClass::Control, queued_write("register", 512)));
        expect_full(lanes.try_send(AdmissionClass::Control, queued_write("heartbeat", 16)));

        match receivers.recv().await {
            WriterEvent::Write(envelope) => assert_eq!(label(&envelope.into_write()), "register"),
            _ => panic!("the oversized control write is delivered"),
        }
        expect_enqueued(lanes.try_send(AdmissionClass::Control, queued_write("heartbeat", 16)));
        expect_full(lanes.try_send(AdmissionClass::Control, queued_write("register", 512)));
    }

    #[tokio::test]
    async fn independent_control_lane_and_close_remain_available_when_data_is_full() {
        let mut config = queue_config();
        config.data_capacity = NonZeroUsize::new(1).expect("non-zero");
        let (lanes, mut receivers) = writer_lanes(config);
        expect_enqueued(lanes.try_send(AdmissionClass::Data, queued_write("data-1", 64)));
        expect_full(lanes.try_send(AdmissionClass::Data, queued_write("data-2", 64)));
        expect_enqueued(lanes.try_send(AdmissionClass::Control, queued_write("control", 64)));
        let (completion, _result) = oneshot::channel();
        lanes
            .close(completion)
            .await
            .expect("close signal has an independent lane");

        assert!(matches!(receivers.recv().await, WriterEvent::Close(_)));
    }

    #[tokio::test(start_paused = true)]
    async fn close_receipt_does_not_wait_for_a_writer_dropped_after_reservation() {
        let (lanes, receivers) = writer_lanes(queue_config());
        let (completion, result) = oneshot::channel();
        // Sender::send reserves before publishing. Force cancellation into
        // that gap while keeping the session's sender alive, as retirement does.
        let reserved = lanes.close.reserve().await.expect("reserve close capacity");
        drop(receivers);
        reserved.send(CloseRequest { completion });

        let result = tokio::time::timeout(Duration::from_secs(1), lanes.wait_for_close(result))
            .await
            .expect("a dropped writer cannot acknowledge the queued close");
        assert!(
            result.is_err(),
            "writer disappearance must not report a successful close"
        );
    }

    #[tokio::test]
    async fn published_close_receipt_wins_over_writer_disappearance() {
        let (lanes, receivers) = writer_lanes(queue_config());
        let (completion, result) = oneshot::channel();
        completion.send(Ok(())).expect("publish successful close");
        drop(receivers);
        lanes
            .wait_for_close(result)
            .await
            .expect("preserve successful close receipt");
    }

    #[tokio::test]
    async fn published_close_receipt_survives_exhausted_cooperative_budget() {
        let (lanes, receivers) = writer_lanes(queue_config());
        let (completion, result) = oneshot::channel();
        completion.send(Ok(())).expect("publish successful close");
        drop(receivers);

        tokio::spawn(async move {
            while tokio::task::coop::has_budget_remaining() {
                tokio::task::consume_budget().await;
            }
            lanes.wait_for_close(result).await
        })
        .await
        .expect("close waiter task")
        .expect("a scheduler yield must not hide a published close receipt");
    }

    #[tokio::test]
    async fn published_close_failure_keeps_its_source_after_writer_disappearance() {
        let (lanes, receivers) = writer_lanes(queue_config());
        let (completion, result) = oneshot::channel();
        let source = connection_failed(
            TransportStage::Closed,
            std::io::Error::from(std::io::ErrorKind::BrokenPipe),
        );
        completion.send(Err(Arc::clone(&source))).expect("publish failed close");
        drop(receivers);
        let observed = lanes
            .wait_for_close(result)
            .await
            .expect_err("preserve failed close receipt");
        assert!(Arc::ptr_eq(&source, &observed));
    }

    #[test]
    fn weighted_fairness_advances_data_after_the_control_burst() {
        let (lanes, mut receivers) = writer_lanes(queue_config());
        for target in ["control-1", "control-2", "control-3"] {
            expect_enqueued(lanes.try_send(AdmissionClass::Control, queued_write(target, 16)));
        }
        expect_enqueued(lanes.try_send(AdmissionClass::Data, queued_write("data", 16)));

        let targets = (0..3)
            .map(|_| label(&receivers.take_ready().expect("ready item").into_write()))
            .collect::<Vec<_>>();
        assert_eq!(targets, ["control-1", "control-2", "data"]);
    }

    #[tokio::test]
    async fn closed_close_sender_does_not_drop_queued_business_work() {
        let (lanes, mut receivers) = writer_lanes(queue_config());
        expect_enqueued(lanes.try_send(AdmissionClass::Data, queued_write("queued-data", 16)));
        drop(lanes);

        let WriterEvent::Write(envelope) = receivers.recv().await else {
            panic!("queued work must drain after all send handles are dropped");
        };
        assert_eq!(label(&envelope.into_write()), "queued-data");
    }

    #[tokio::test]
    async fn micro_batch_respects_item_and_byte_bounds_without_waiting_for_backlog() {
        let (lanes, mut receivers) = writer_lanes(queue_config());
        for target in ["first", "second", "third"] {
            expect_enqueued(lanes.try_send(AdmissionClass::Data, queued_write(target, 64)));
        }
        let WriterEvent::Write(first) = receivers.recv().await else {
            panic!("first queued write");
        };
        let mut batch = vec![first];
        assert!(receivers.collect_batch(&mut batch).await.is_none());

        assert_eq!(batch.len(), 2);
        assert_eq!(batch.iter().map(LaneEnvelope::encoded_len).sum::<usize>(), 128);
        assert!(receivers.deferred.is_some());

        let mut item_config = queue_config();
        item_config.batch.max_items = NonZeroUsize::new(2).expect("non-zero");
        item_config.batch.max_bytes = NonZeroUsize::new(256).expect("non-zero");
        let (item_lanes, mut item_receivers) = writer_lanes(item_config);
        for target in ["item-first", "item-second", "item-third"] {
            expect_enqueued(item_lanes.try_send(AdmissionClass::Data, queued_write(target, 64)));
        }
        let WriterEvent::Write(first) = item_receivers.recv().await else {
            panic!("first item-bounded write");
        };
        let mut item_batch = vec![first];
        assert!(item_receivers.collect_batch(&mut item_batch).await.is_none());
        assert_eq!(item_batch.len(), 2);
        assert_eq!(
            label(
                &item_receivers
                    .take_ready()
                    .expect("third item remains queued")
                    .into_write()
            ),
            "item-third"
        );
    }

    #[test]
    fn only_small_batches_with_running_siblings_wait() {
        assert!(!waits_for_running_requests(1, 0));
        assert!(
            !waits_for_running_requests(1, 1),
            "a lone synchronous response is not held"
        );
        assert!(waits_for_running_requests(1, 2));
        assert!(waits_for_running_requests(2, 3));
        assert!(!waits_for_running_requests(2, 2));
        assert!(!waits_for_running_requests(3, 64), "larger batches go out at once");
    }

    #[tokio::test]
    async fn a_small_batch_takes_responses_queued_by_running_requests() {
        let (lanes, mut receivers) = writer_lanes(queue_config());
        expect_enqueued(lanes.try_send(AdmissionClass::Data, queued_write("first", 16)));
        let mut batch = vec![receivers.take_ready().expect("first response")];
        // On the current-thread test runtime the sibling runs only when the writer yields.
        let sibling_lanes = lanes.clone();
        let sibling = tokio::spawn(async move {
            expect_enqueued(sibling_lanes.try_send(AdmissionClass::Data, queued_write("second", 16)));
        });

        let activity = SessionRequestActivity::with_running(2);
        coalesce_running_responses(&mut receivers, Some(&activity), &mut batch).await;

        let labels: Vec<_> = batch
            .into_iter()
            .map(|envelope| label(&envelope.into_write()))
            .collect();
        assert_eq!(labels, ["first", "second"]);
        sibling.await.expect("sibling request task");
    }

    #[tokio::test]
    async fn a_response_without_running_siblings_is_not_held() {
        let (lanes, mut receivers) = writer_lanes(queue_config());
        expect_enqueued(lanes.try_send(AdmissionClass::Data, queued_write("only", 16)));
        let mut batch = vec![receivers.take_ready().expect("only response")];
        let later_lanes = lanes.clone();
        let later = tokio::spawn(async move {
            expect_enqueued(later_lanes.try_send(AdmissionClass::Data, queued_write("later", 16)));
        });

        for activity in [None, Some(SessionRequestActivity::with_running(1))] {
            coalesce_running_responses(&mut receivers, activity.as_ref(), &mut batch).await;
            assert_eq!(batch.len(), 1, "the writer did not wait for other tasks");
        }
        later.await.expect("later task");
        assert_eq!(
            label(
                &receivers
                    .take_ready()
                    .expect("later response stays queued")
                    .into_write()
            ),
            "later"
        );
    }
}
