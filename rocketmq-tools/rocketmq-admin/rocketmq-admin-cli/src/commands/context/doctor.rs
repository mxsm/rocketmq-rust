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

use std::future::Future;
use std::sync::Arc;

use rocketmq_admin_core::diagnostics::Task;
use rocketmq_admin_core::read_client_adapter::{ClientRuntime, ReadAdminSession};

use super::Selected;
use crate::commands::task::{Operation, Report, Setup, Status};

impl Selected {
    pub(in crate::commands) async fn open(
        &self,
        runtime: Arc<ClientRuntime>,
    ) -> Result<(ReadAdminSession, Setup), (Setup, Status, &'static str)> {
        self.diagnostics().open(runtime).await
    }

    pub(crate) async fn doctor(&self, runtime: Arc<ClientRuntime>, cancelled: impl Future<Output = ()>) -> Report {
        let result = self.diagnostics().run(runtime, Task::Doctor, cancelled).await;
        Report::diagnostic(Operation::Doctor, result)
    }

    pub(crate) fn preflight(&self, setup: Setup, status: Status, stage: &'static str) -> Report {
        Report::diagnostic(Operation::Doctor, self.diagnostics().preflight(setup, status, stage))
    }
}
