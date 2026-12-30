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

//! Each master term owns a fresh cancellation token. A single supervisor joins
//! all workers before observing the next term, including rapid re-promotions.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use rocketmq_runtime::{TaskGroup, TaskKind};
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

use super::{scheduler, Context, PullDispatcher};
use crate::provider::TieredStoreProvider;
use crate::runtime::TaskOperationOwner;

pub(super) struct Role {
    term: watch::Sender<Option<CancellationToken>>,
    pinned: AtomicBool,
    pub(super) deferred: AtomicBool,
    standby: std::sync::OnceLock<bool>,
}

impl Role {
    pub(super) fn new(stop: &CancellationToken) -> Self {
        Self {
            term: watch::channel(Some(stop.child_token())).0,
            pinned: AtomicBool::new(true),
            deferred: AtomicBool::new(false),
            standby: std::sync::OnceLock::new(),
        }
    }
}

impl<P: TieredStoreProvider> PullDispatcher<P> {
    /// Called at construction and after a successful broker role change.
    /// Stop admitting reads synchronously. Only the old workers may drain.
    pub fn set_master(&self, master: bool) {
        let ctx = &self.context;
        ctx.role.term.send_if_modified(|term| {
            if term.is_some() == master {
                return false;
            }
            if let Some(old) = term.take() {
                ctx.signals.master.store(false, Ordering::Release);
                old.cancel();
                if !self.started.load(Ordering::Acquire) {
                    ctx.role.pinned.store(false, Ordering::Release);
                }
            } else {
                ctx.role.pinned.store(true, Ordering::Release);
                *term = Some(ctx.stop.child_token());
            }
            true
        });
    }

    /// True only while the broker may initiate writes, excluding the drain.
    pub fn is_master(&self) -> bool {
        self.context.signals.master.load(Ordering::Acquire)
    }

    /// A token bound to the current primary term. It never becomes valid again
    /// after a demotion, even if this process immediately regains ownership.
    pub fn master_term(&self) -> Option<CancellationToken> {
        if !self.is_master() {
            return None;
        }
        self.context
            .role
            .term
            .borrow()
            .as_ref()
            .map(CancellationToken::child_token)
    }

    pub fn holds_wal_pin(&self) -> bool {
        self.context.role.pinned.load(Ordering::Acquire)
    }

    pub(crate) fn standby_loaded(&self, namespaced: bool) {
        self.context.role.standby.get_or_init(|| namespaced);
    }
}

pub(super) async fn supervise<P: TieredStoreProvider>(ctx: Arc<Context<P>>, group: TaskGroup) {
    let mut terms = ctx.role.term.subscribe();
    let mut standby = ctx.role.standby.get().copied();
    while !ctx.stop.is_cancelled() {
        let term = {
            let current = terms.borrow_and_update();
            if current.is_none() {
                ctx.role.pinned.store(false, Ordering::Release);
            }
            current.clone()
        };
        let Some(stop) = term else {
            tokio::select! {
                _ = ctx.stop.cancelled() => return,
                _ = terms.changed() => continue,
            }
        };
        if let Some(namespaced) = standby {
            // A replica opens only its checkpoint. Defer local index recovery
            // and the initial snapshot until this broker may write.
            let prepare = async {
                ctx.files.index.restore().await?;
                if namespaced {
                    ctx.files.metadata_store.publish_layout().await?;
                }
                Ok::<_, rocketmq_store_api::StoreError>(())
            };
            tokio::select! {
                _ = stop.cancelled() => continue,
                result = prepare => if let Err(error) = result {
                    tracing::warn!(code=?error.descriptor().code(), "tiered promotion will be retried");
                    tokio::select! {
                        _ = stop.cancelled() => {},
                        _ = tokio::time::sleep(ctx.config.retry_backoff_max) => {},
                    }
                    continue;
                }
            }
            standby = None;
        }
        // Serialize opening the write gate with synchronous demotion.
        {
            let _current = terms.borrow();
            if stop.is_cancelled() {
                continue;
            }
            if !ctx.signals.master.swap(true, Ordering::AcqRel) {
                ctx.review_history(None);
                ctx.signals.promoted.notify_one();
            }
        }

        let workers = TaskOperationOwner::new(group.clone(), TaskKind::Service);
        for index in 0..ctx.signals.shards.len() {
            if let Err(error) = group.spawn_draining_operation(
                workers.operation(),
                "tiered-pull-worker",
                scheduler::run(ctx.clone(), index, stop.clone()),
            ) {
                tracing::error!(%error, "failed to start tiered pull worker");
                ctx.stop.cancel();
                ctx.role.deferred.store(true, Ordering::Release);
                break;
            }
        }
        stop.cancelled().await;
        let timeout = ctx.config.shutdown_drain_timeout;
        let deadline = tokio::time::Instant::now() + timeout;
        if !matches!(workers.operation().wait(&group, timeout).await, Ok(true)) {
            ctx.role.deferred.store(true, Ordering::Release);
            // A timed-out task can still be dropping its future.
            while workers.task_count() > 0 {
                tokio::task::yield_now().await;
            }
        }
        let checkpoint = async {
            // The term is over, so an index upload stops at its next chunk.
            ctx.files.index.publisher_idle().await;
            ctx.files.metadata_store.flush().await
        };
        if !matches!(tokio::time::timeout_at(deadline, checkpoint).await, Ok(Ok(()))) {
            ctx.role.deferred.store(true, Ordering::Release);
            tracing::warn!("tiered checkpoint deferred at the end of the master term");
        }
    }
}
