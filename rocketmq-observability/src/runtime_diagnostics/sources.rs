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

use std::sync::Arc;

use parking_lot::Mutex;
use rocketmq_runtime::{MetadataIoObserver, RuntimeDiagnosticsInputs, ScheduledTaskObserver, ShutdownReport};

use super::RuntimeDiagnosticsDataProvider;

/// Low-cardinality process state sampled by an authenticated diagnostics read.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ComponentCounters {
    Proxy {
        receipt_handles: u64,
        prepared_transactions: u64,
        sessions: u64,
        admission_open: bool,
        rpc_in_flight: u64,
    },
    BrokerRemoting {
        pending_requests: u64,
        pending_bytes: u64,
        rejected_requests: u64,
        connections: u64,
        connecting: u64,
        configured_name_servers: u64,
        healthy_name_servers: u64,
        probing_name_servers: u64,
        open_circuits: u64,
    },
}

/// Incarnation of the bound provider. Replacing a client or restarting a process starts a new history.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
pub struct ComponentObservation {
    pub generation: String,
    pub counters: ComponentCounters,
}

/// Distinguishes a component without this capability from a temporarily absent source.
pub enum ComponentCounterState {
    Unsupported,
    Unavailable,
    Observed(ComponentObservation),
}
type CounterSource = std::sync::Arc<dyn Fn() -> Option<ComponentCounters> + Send + Sync>;

#[derive(Default)]
struct Sources {
    counters: Option<(String, CounterSource)>,
    schedules: Option<ScheduledTaskObserver>,
    metadata: Option<MetadataIoObserver>,
    shutdown: Option<ShutdownReport>,
}

/// Caller-owned, read-only component sources and a retained shutdown summary.
///
/// Each source slot replaces its previous value. Schedule observers select fixed
/// component jobs, and the metadata registry bounds its resource population.
/// Neither observer keeps execution or write authority alive. Keep a clone at
/// the composition root to read the final summary after the endpoint has stopped.
#[derive(Clone, Default)]
pub struct RuntimeDiagnosticsSources {
    inner: Arc<Mutex<Sources>>,
}

impl RuntimeDiagnosticsSources {
    /// Starts a fresh observation generation for this process-local read-only provider.
    pub fn set_component_counters(&self, source: impl Fn() -> Option<ComponentCounters> + Send + Sync + 'static) {
        self.inner.lock().counters = Some((uuid::Uuid::new_v4().to_string(), Arc::new(source)));
    }

    pub fn set_schedules(&self, observer: ScheduledTaskObserver) {
        self.inner.lock().schedules = Some(observer);
    }

    pub fn set_metadata(&self, observer: MetadataIoObserver) {
        self.inner.lock().metadata = Some(observer);
    }

    /// Retains only local numeric fields; task names, children and details are discarded.
    ///
    /// V2 continues to report the supplied report's local counters. This method
    /// does not flatten a subtree or reinterpret wrapper completion as success.
    pub fn retain_shutdown(&self, report: &ShutdownReport) {
        let mut summary = ShutdownReport::new("", report.elapsed);
        summary.completed = report.completed;
        summary.cancelled = report.cancelled;
        summary.aborted = report.aborted;
        summary.failed = report.failed;
        summary.panicked = report.panicked;
        summary.timed_out = report.timed_out;
        summary.leaked = report.leaked;
        summary.blocking_still_running = report.blocking_still_running;
        self.inner.lock().shutdown = Some(summary);
    }
}

impl RuntimeDiagnosticsDataProvider for RuntimeDiagnosticsSources {
    fn component_counters(&self) -> ComponentCounterState {
        let Some((generation, source)) = self.inner.lock().counters.clone() else {
            return ComponentCounterState::Unsupported;
        };
        match source() {
            Some(counters) => ComponentCounterState::Observed(ComponentObservation { generation, counters }),
            None => ComponentCounterState::Unavailable,
        }
    }
    fn snapshot(&self) -> RuntimeDiagnosticsInputs {
        let (schedules, metadata, shutdown) = {
            let sources = self.inner.lock();
            (
                sources.schedules.clone(),
                sources.metadata.clone(),
                sources.shutdown.clone(),
            )
        };
        RuntimeDiagnosticsInputs {
            schedule: schedules.map_or_else(Vec::new, |observer| observer.snapshot()),
            metadata: metadata.and_then(|observer| observer.snapshot()),
            shutdown,
        }
    }
}
