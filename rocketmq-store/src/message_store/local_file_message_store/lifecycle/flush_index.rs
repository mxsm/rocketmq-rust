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

use super::*;

/// Flushes the newest index file every `flushIntervalIndex` milliseconds and records how far it
/// is on disk (see [`IndexServiceAdapter::flush_index_point`]).
///
/// The store's runtime owns the task. Shutdown cancels it and waits for it; the store records the
/// final point itself once the CommitLog and the index have stopped.
///
/// [`IndexServiceAdapter::flush_index_point`]: crate::index::index_service::IndexServiceAdapter::flush_index_point
pub(in crate::message_store::local_file_message_store) struct FlushIndexService {
    runtime_scope: StoreRuntimeScope,
    worker_group: parking_lot::Mutex<Option<rocketmq_runtime::TaskGroup>>,
    shutdown_token: parking_lot::Mutex<CancellationToken>,
}

impl FlushIndexService {
    pub(in crate::message_store::local_file_message_store) fn new(runtime_scope: StoreRuntimeScope) -> Self {
        Self {
            runtime_scope,
            worker_group: parking_lot::Mutex::new(None),
            shutdown_token: parking_lot::Mutex::new(CancellationToken::new()),
        }
    }

    /// Starts the periodic flush. An `interval_ms` of 0 starts nothing.
    pub(in crate::message_store::local_file_message_store) fn start(
        &self,
        interval_ms: usize,
        index_service: IndexService,
        commit_log: CommitLogReadHandle,
    ) {
        let mut worker_group = self.worker_group.lock();
        if worker_group.is_some() {
            return;
        }
        if interval_ms == 0 {
            info!("periodic index flush is off: flushIntervalIndex is 0");
            return;
        }

        let group = crate::runtime::task_group(&self.runtime_scope, "rocketmq-store.flush-index");
        let runtime_scope = self.runtime_scope.clone();
        let shutdown_token = CancellationToken::new();
        *self.shutdown_token.lock() = shutdown_token.clone();
        let interval = Duration::from_millis(interval_ms as u64);

        match group.spawn_service("flush-index", async move {
            loop {
                tokio::select! {
                    _ = shutdown_token.cancelled() => break,
                    _ = tokio::time::sleep(interval) => {}
                }
                let index_service = index_service.clone();
                let commit_log = commit_log.clone();
                match crate::runtime::spawn_io(&runtime_scope, "flush-index", move || {
                    index_service.flush_index_point(commit_log.get_flushed_where())
                })
                .await
                {
                    Ok(outcome) => tracing::debug!(?outcome, "periodic index flush"),
                    Err(error) => error!("periodic index flush task failed: {error}"),
                }
            }
        }) {
            Ok(_) => {
                *worker_group = Some(group);
            }
            Err(error) => {
                error!("failed to start the periodic index flush task: {error}");
            }
        }
    }

    pub(in crate::message_store::local_file_message_store) async fn shutdown(&self) {
        self.shutdown_token.lock().cancel();
        let worker_group = self.worker_group.lock().take();
        if let Some(worker_group) = worker_group {
            let report = worker_group.shutdown(Duration::from_secs(5)).await;
            if let Err(error) = crate::runtime::shutdown_report_result("FlushIndexService", report) {
                error!("periodic index flush task failed during shutdown: {error}");
            }
        }
    }
}
