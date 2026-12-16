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

//! NDJSON delivery is a local CLI concern. Each round is flushed before
//! the shared watch scheduler starts another read.
use std::sync::Arc;

use rocketmq_admin_core::diagnostics::{Failure, Observer, Sample, Scope, WatchEvent};
use rocketmq_admin_core::read_client_adapter::ClientRuntime;
use serde::Serialize;

use crate::commands::diagnose::output_closed;
use crate::commands::task::Operation;

pub(super) struct Stream {
    pub(super) runtime: Arc<ClientRuntime>,
    pub(super) enabled: bool,
}

impl Observer for Stream {
    fn is_closed(&self) -> bool {
        output_closed()
    }

    fn streaming(&self) -> bool {
        self.enabled
    }

    async fn emit(&self, event: WatchEvent<'_>) -> bool {
        self.write(event).await.is_ok()
    }
}

impl Stream {
    async fn write(&self, event: WatchEvent<'_>) -> rocketmq_error::Result<()> {
        #[derive(Serialize)]
        struct Record<'a> {
            schema: &'static str,
            operation: Operation,
            scope: &'a Scope,
            seq: usize,
            event: &'static str,
            #[serde(flatten)]
            sample: &'a Sample,
            warnings: &'a [&'static str],
            failures: &'a [Failure],
        }
        let sample = event.sample;
        let mut bytes = serde_json::to_vec(&Record {
            schema: "rocketmq.admin/v1",
            operation: Operation::WatchLag,
            scope: event.scope,
            seq: sample.round,
            event: "round",
            sample,
            warnings: event.warnings,
            failures: event.failures,
        })
        .map_err(|e| crate::errors::serialization_failed_by("ndjson", e))?;
        bytes.push(b'\n');
        // Never queue the next sample behind an unacknowledged stdout write.
        self.runtime
            .service_context()
            .storage_io()
            .spawn_io("admin-watch-output", move || {
                crate::rocketmq_cli::write_local_output(&bytes)
            })
            .await
            .map_err(crate::runtime_error)?
    }
}
