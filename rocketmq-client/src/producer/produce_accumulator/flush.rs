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

use super::*;
use rocketmq_runtime::TaskGroup;

#[derive(Clone, Copy)]
pub(super) enum BatchMode {
    Sync,
    Async,
}

/// A flush belongs to one producer's lifecycle, independently of the member that filled the batch.
pub(super) struct BatchFlushService {
    context: ChildServiceContext,
    active: Mutex<Option<TaskGroup>>,
    held_bytes: Arc<AtomicU64>,
}

fn flush_runtime_error(error: rocketmq_runtime::RuntimeError) -> ClientError {
    rocketmq_error::Error::caused_by(error.descriptor(), error).into()
}

impl BatchFlushService {
    pub(super) fn new(context: ChildServiceContext, held_bytes: Arc<AtomicU64>) -> Self {
        Self {
            context,
            active: Mutex::new(None),
            held_bytes,
        }
    }

    pub(super) fn start(&self) -> crate::ClientResult<()> {
        let mut active = self.active.lock();
        if active.is_some() {
            return Ok(());
        }
        let group = self
            .context
            .task_group()
            .try_child("batch-flushes")
            .map_err(flush_runtime_error)?;
        *active = Some(group);
        Ok(())
    }

    pub(super) fn submit(&self, batch: Arc<Mutex<MessageAccumulation>>, mode: BatchMode) -> crate::ClientResult<()> {
        if !batch.lock().try_mark_closing() {
            return Ok(());
        }
        let delivery = FlushGuard(BatchDelivery {
            batch,
            held_bytes: self.held_bytes.clone(),
        });
        // When admission fails or shutdown drops a queued/running future, BatchDelivery
        // completes all accepted members even if the task never reached its first poll.
        let group = self
            .active
            .lock()
            .clone()
            .ok_or_else(|| crate::mq_client_err!("batch flush service stopped"))?;
        group
            .spawn_cancellable_service("send-batch", async move {
                if let Err(error) = delivery.0.send(mode).await {
                    delivery.0.finish(Err(error));
                }
                drop(delivery);
            })
            .map_err(flush_runtime_error)?;
        Ok(())
    }

    pub(super) fn cancel_pending(&self, batch: Arc<Mutex<MessageAccumulation>>) {
        if batch.lock().try_mark_closing() {
            BatchDelivery {
                batch,
                held_bytes: self.held_bytes.clone(),
            }
            .finish(Err(crate::mq_client_err!("ProduceAccumulator is shutdown")));
        }
    }

    pub(super) async fn shutdown_async(&self) {
        let group = self.active.lock().take();
        if let Some(group) = group {
            let _ = group.shutdown(GUARD_TASK_SHUTDOWN_TIMEOUT).await;
        }
    }

    pub(super) fn shutdown(&self) {
        let group = self.active.lock().take();
        if let Some(group) = group {
            let _ = group.shutdown_now();
        }
    }
}

#[derive(Clone)]
struct BatchDelivery {
    batch: Arc<Mutex<MessageAccumulation>>,
    held_bytes: Arc<AtomicU64>,
}

impl BatchDelivery {
    async fn send(&self, mode: BatchMode) -> crate::ClientResult<()> {
        let (producer, mq, messages, key, keys, preceding) = {
            let mut batch = self.batch.lock();
            (
                batch.default_mq_producer.clone(),
                batch.aggregate_key.mq.clone(),
                std::mem::take(&mut batch.messages),
                batch.aggregate_key.clone(),
                std::mem::take(&mut batch.keys),
                batch.after_preceding.take(),
            )
        };
        // A wire-size split keeps the accepted order even when its successor also fills immediately.
        if let Some(preceding) = preceding {
            let _ = preceding.await;
        }
        let outgoing = build_message_batch(messages, &key, &keys)?;
        match mode {
            BatchMode::Sync => {
                let receipt = producer
                    .send_direct(outgoing, mq, None)
                    .await?
                    .ok_or_else(|| crate::mq_client_err!("batch send completed without a receipt"))?;
                self.finish(Ok(receipt));
                Ok(())
            }
            BatchMode::Async => {
                let (send, receive) = tokio::sync::oneshot::channel();
                let send = Mutex::new(Some(send));
                let delivery = self.clone();
                let callback: ArcSendCallback =
                    Arc::new(move |result: Option<&SendResult>, error: Option<&ClientError>| {
                        if let Some(send) = send.lock().take() {
                            let outcome = match (result, error) {
                                (Some(result), _) => Ok(result.clone()),
                                (_, Some(error)) => Err(error.clone()),
                                _ => Err(crate::mq_client_err!("batch callback completed without a receipt")),
                            };
                            delivery.finish(outcome);
                            let _ = send.send(());
                        }
                    });
                producer.send_direct(outgoing, mq, Some(callback)).await?;
                receive
                    .await
                    .map_err(|_| crate::mq_client_err!("batch send callback closed"))
            }
        }
    }

    fn finish(&self, outcome: crate::ClientResult<SendResult>) {
        let (callbacks, results) = {
            let mut batch = self.batch.lock();
            if batch.state() != BatchState::Closing {
                return;
            }
            let results = outcome.and_then(|receipt| split_send_results(&receipt, batch.count));
            let callbacks = std::mem::take(&mut batch.send_callbacks);
            release_hold_size(&self.held_bytes, batch.messages_size.load(Ordering::Acquire) as u64);
            batch.resource_permits.clear();
            batch.mark_closed();
            if let Some(finished) = batch.on_finish.take() {
                let _ = finished.send(());
            }
            let notify = batch.completion_notify.clone();
            if let Err(error) = &results {
                batch.send_error = Some(error.clone());
            }
            if callbacks.is_empty() {
                batch.send_results = results.ok();
                notify.notify_waiters();
                return;
            }
            notify.notify_waiters();
            (callbacks, results)
        };
        for (i, callback) in callbacks.into_iter().enumerate() {
            let invocation = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| match &results {
                Ok(receipts) => callback.on_success(&receipts[i]),
                Err(error) => callback.on_exception(error),
            }));
            if invocation.is_err() {
                tracing::error!("Automatic batch send callback panicked");
            }
        }
    }
}

/// The task retains this guard until the send and its callback have finished.
struct FlushGuard(BatchDelivery);

impl Drop for FlushGuard {
    fn drop(&mut self) {
        if self.0.batch.lock().state() == BatchState::Closing {
            self.0
                .finish(Err(crate::mq_client_err!("batch flush cancelled during shutdown")));
        }
    }
}
