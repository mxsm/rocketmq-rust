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

//! Health of all instances registered under one Broker name. Evidence
//! carries logical names, registration ids and typed measurements only.

mod rules;
#[cfg(test)]
mod tests;

pub use rules::assess;
use serde::{Deserialize, Serialize};

use super::health::Rows;
use crate::core::broker::{BrokerReadinessDiagnostics, StoreHealthDiagnostics};
use crate::core::infrastructure_observation::BrokerHaObservation;

pub const BROKER_HEALTH_RULES_VERSION: &str = "rocketmq-mcp.rules.broker-health.v1";
pub const DISPATCH_BEHIND_BYTES_LIMIT: i64 = 256 * 1024 * 1024;
pub const SYNC_REPLICATION_WAIT_LIMIT_MILLIS: u64 = 5_000;

pub mod evidence_id {
    pub use super::super::evidence_id::BROKER_SUMMARY;
    pub const BROKER_DIAGNOSTICS: &str = "broker_diagnostics";
    pub const HA_STATUS: &str = "ha_status";
    pub const BROKER_CONFIG: &str = "broker_config";
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Evidence {
    pub summary: Rows<Instance>,
    pub diagnostics: Rows<Diagnostics>,
    pub ha: Rows<BrokerHaObservation>,
    pub config: Rows<Config>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Instance {
    pub broker_id: u64,
    /// A registered instance with no observed runtime is still registered.
    pub broker_active: Option<bool>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Diagnostics {
    pub broker_id: u64,
    pub readiness: Option<BrokerReadinessDiagnostics>,
    pub store_health: Option<StoreHealthDiagnostics>,
    pub failed_phase_count: Option<u64>,
    pub index_rebuild_failed: Option<bool>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Config {
    pub broker_id: u64,
    pub send_message_thread_pool_nums: Option<u32>,
    pub pull_message_thread_pool_nums: Option<u32>,
    pub flush_delay_offset_interval_ms: Option<u64>,
    pub max_client_event_count: Option<i32>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Advice {
    TargetNotFound,
    MasterMissing,
    BrokerInstanceInactive,
    BrokerNotReady,
    StoreNotWriteable,
    StoreUnderPressure,
    DispatchBehind,
    SyncReplicationStalled,
    NoInSyncReplica,
    ReplicaNotInSync,
    RecoveryFailed,
    IndexRebuildFailed,
    ConfigInconsistent,
}
