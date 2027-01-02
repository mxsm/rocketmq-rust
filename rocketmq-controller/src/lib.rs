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

//! # RocketMQ Controller Module
//!
//! High-availability controller implementation for RocketMQ, providing:
//! - Raft-based consensus for leader election and metadata replication
//! - Broker registration and heartbeat management
//! - Topic metadata management and synchronization
//! - Configuration management across the cluster
//!
//! ## Architecture
//!
//! ```text
//! Broker request
//!      |
//!      v
//! ControllerRequestProcessor -> RaftController -> OpenRaft client_write
//!                                                |
//!                                                v
//!                                  committed state machine
//!                                                |
//!                                                v
//!                                    RocksDB durable state
//! ```
//!
//! ## Usage
//!
//! ```no_run
//! use std::sync::Arc;
//!
//! use rocketmq_controller::ControllerConfig;
//! use rocketmq_controller::ControllerManager;
//! use rocketmq_controller::ControllerResult;
//! use rocketmq_observability::TelemetryHandle;
//! use rocketmq_runtime::ChildServiceContext;
//!
//! async fn run_controller(
//!     config: ControllerConfig,
//!     service_context: ChildServiceContext,
//!     telemetry: TelemetryHandle,
//!     shutdown: impl std::future::Future<Output = ()>,
//! ) -> ControllerResult<()> {
//!     let controller = Arc::new(
//!         ControllerManager::new(config, service_context, telemetry).await?
//!     );
//!
//!     controller.initialize().await?;
//!     controller.start().await?;
//!
//!     shutdown.await;
//!
//!     controller.shutdown().await?;
//!     Ok(())
//! }
//! ```

#![warn(rust_2018_idioms)]
#![warn(clippy::all)]
#![allow(clippy::module_inception)]

mod cli;
mod config;
mod controller;
pub(crate) mod elect;
mod error;
mod error_report;
mod event;
mod heartbeat;
mod helper;
mod manager;
mod metrics;
mod openraft;
mod processor;
mod qualification;
mod security;
mod storage;
mod typ;
pub mod protobuf {
    tonic::include_proto!("rocketmq_rust_controller");

    // OpenRaft protobuf definitions
    pub mod openraft {
        tonic::include_proto!("rocketmq_rust_controller.openraft");
    }
}

/// Canonical result returned by Controller operations.
pub type ControllerResult<T> = rocketmq_error::Result<T>;

pub use cli::parse_command_line;
pub use cli::ControllerCli;
pub use config::ControllerConfig;
pub use config::ControllerConfigReader;
pub use config::ControllerPeerEndpoint;
pub use config::RaftPeer;
pub use config::StorageEngineType;
pub use controller::broker_heartbeat_manager::BrokerHeartbeatAdmission;
pub use controller::broker_heartbeat_manager::BrokerHeartbeatManager;
pub use controller::broker_heartbeat_manager::BrokerSession;
pub use controller::broker_heartbeat_manager::BrokerSessionId;
pub use controller::membership::ConsensusMembership;
pub use controller::membership::ConsensusNode;
pub use controller::membership::MembershipAuditRecord;
pub use controller::membership::MembershipAuditSink;
pub use controller::membership::MembershipAuditStatus;
pub use controller::membership::MembershipChange;
pub use controller::membership::MembershipChangeDisposition;
pub use controller::membership::MembershipChangeReport;
pub use controller::membership::MembershipChangeRequest;
pub use controller::membership::MembershipOperation;
pub use controller::open_raft_controller::resolve_controller_raft_bind_addr;
pub use controller::open_raft_controller::OpenRaftController;
pub use controller::raft_controller::RaftController;
pub use controller::release_snapshot::verify_controller_release_snapshot;
pub use controller::release_snapshot::ControllerReleaseSnapshot;
pub use controller::Controller;
pub use controller::MockController;
pub use elect::policy::DefaultElectPolicy;
pub use error_report::register_error_recognizers;
pub use event::alter_sync_state_set_event::AlterSyncStateSetEvent;
pub use event::apply_broker_id_event::ApplyBrokerIdEvent;
pub use event::clean_broker_data_event::CleanBrokerDataEvent;
pub use event::elect_master_event::ElectMasterEvent;
pub use event::event_serializer::Event;
pub use event::event_serializer::EventSerializer;
pub use event::event_type::EventType;
pub use event::update_broker_address_event::UpdateBrokerAddressEvent;
pub use heartbeat::default_broker_heartbeat_manager::DefaultBrokerHeartbeatManager;
pub use manager::replicas_info_manager::ReplicasInfoManager;
pub use manager::ControllerManager;
pub use metrics::controller_metrics_constant::*;
pub use metrics::controller_metrics_manager::ControllerMetricsManager;
pub use openraft::validate_snapshot_payload;
pub use openraft::GrpcRaftService;
pub use openraft::LogStore;
pub use openraft::RaftNodeManager;
pub use openraft::RolloutQuorumStatus;
pub use openraft::StateMachine;
pub use openraft::Store;
pub use openraft::SNAPSHOT_MAX_BYTES;
pub use processor::controller_request_processor::ControllerRequestProcessor;
pub use qualification::ConfirmOffsetAudit;
pub use qualification::ConfirmOffsetAuditReport;
pub use qualification::ConfirmOffsetViolation;
pub use qualification::ConfirmOffsetViolationKind;
pub use qualification::DurabilityEvidence;
pub use qualification::FailoverEvidenceBinding;
pub use qualification::FailoverMilestone;
pub use qualification::FailoverMilestoneRecord;
pub use qualification::FailoverQualificationReport;
pub use qualification::FailoverSegment;
pub use qualification::FailoverTimeline;
pub use qualification::FailoverTimelineSnapshot;
pub use qualification::PutOkMessageAudit;
pub use qualification::PutOkMessageAuditReport;
pub use qualification::QualificationError;
pub use rocketmq_protocol::protocol::header::namesrv::broker_request::MAX_BROKER_HEARTBEAT_TIMEOUT_MILLIS;
pub use security::ControllerSecurity;
pub use security::MaintenanceAuthenticationFuture;
pub use security::MaintenanceAuthenticationShutdownFuture;
pub use security::MaintenancePrincipalAuthenticator;
pub use storage::create_storage;
pub use storage::KeyValueStore;
pub use storage::StorageConfig;
pub use storage::StorageStats;
pub use typ::BrokerIdentityInfoSnapshot;
pub use typ::BrokerLiveInfoSnapshot;
pub use typ::ControllerRequest;
pub use typ::ControllerResponseHeader;
pub use typ::EntryPayload;
pub use typ::LogEntry;
pub use typ::LogId;
pub use typ::Node;
pub use typ::RaftMetrics;
pub use typ::SnapshotMeta;
pub use typ::TypeConfig;
pub use typ::Vote;

/// Controller module version
pub const VERSION: &str = env!("CARGO_PKG_VERSION");

/// Default controller listen port
pub const DEFAULT_CONTROLLER_PORT: u16 = 9878;

#[doc(hidden)]
pub mod bench_support {
    use std::collections::BTreeMap;
    use std::sync::Arc;
    use std::time::Duration;
    use std::time::Instant;

    use crate::config::RaftPeer;
    use rocketmq_runtime::ChildServiceContext;
    use rocketmq_runtime::ShutdownReport;
    use serde::Serialize;
    use tokio::net::TcpListener;

    use crate::config::ControllerConfig;
    use crate::config::ControllerConfigReader;
    use crate::controller::broker_heartbeat_manager::BrokerHeartbeatManager;
    use crate::controller::controller_manager::ControllerListeners;
    use crate::controller::open_raft_controller::OpenRaftController;
    use crate::controller::Controller;
    use crate::heartbeat::default_broker_heartbeat_manager::DefaultBrokerHeartbeatManager;
    use crate::typ::Node;
    use crate::ControllerManager;

    #[derive(Clone, Debug, Serialize)]
    pub struct ControllerHeartbeatLifecycleProbe {
        pub task_count_before_shutdown: usize,
        pub task_count_after_shutdown: usize,
        pub scheduled_runs: u64,
        pub scheduled_skips: u64,
        pub scheduled_overlaps: u64,
        pub scheduled_failures: u64,
        pub shutdown_elapsed_us: u128,
        pub shutdown_report: ShutdownReport,
        pub healthy: bool,
    }

    #[derive(Clone, Debug, Serialize)]
    pub struct ControllerLeadershipWatchLifecycleProbe {
        pub scheduling_enabled: bool,
        pub task_count_before_shutdown: usize,
        pub task_count_after_shutdown: usize,
        pub scheduled_runs: u64,
        pub scheduled_skips: u64,
        pub scheduled_overlaps: u64,
        pub scheduled_failures: u64,
        pub shutdown_elapsed_us: u128,
        pub healthy: bool,
    }

    #[derive(Clone, Debug, Serialize)]
    pub struct ControllerOpenRaftScanLifecycleProbe {
        pub became_leader: bool,
        pub task_count_before_shutdown: usize,
        pub task_count_after_shutdown: usize,
        pub scheduled_runs: u64,
        pub scheduled_skips: u64,
        pub scheduled_overlaps: u64,
        pub scheduled_failures: u64,
        pub shutdown_elapsed_us: u128,
        pub healthy: bool,
    }

    /// Starts a Controller using listeners retained by its test or benchmark fixture.
    ///
    /// # Errors
    ///
    /// Returns an error if either listener does not match the Controller configuration,
    /// the manager is not initialized, or a runtime component fails to start.
    pub async fn start_controller_with_bound_listeners(
        manager: &Arc<ControllerManager>,
        remoting: TcpListener,
        raft: TcpListener,
    ) -> Result<(), rocketmq_error::Error> {
        manager
            .start_with_bound_listeners(ControllerListeners { remoting, raft })
            .await
    }

    pub async fn run_controller_heartbeat_lifecycle_probe(
        service_context: ChildServiceContext,
    ) -> ControllerHeartbeatLifecycleProbe {
        let mut manager = DefaultBrokerHeartbeatManager::new(
            ControllerConfigReader::new(ControllerConfig::test_config()),
            service_context.task_group().clone(),
        )
        .with_scan_interval_ms(1);

        manager.start();
        let mut snapshots = manager.scan_schedule_snapshot();
        for _ in 0..50 {
            if snapshots
                .iter()
                .any(|snapshot| snapshot.runs > 0 && snapshot.active_runs == 0)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
            snapshots = manager.scan_schedule_snapshot();
        }
        let scheduled_runs = snapshots.iter().map(|snapshot| snapshot.runs).sum();
        let scheduled_skips = snapshots.iter().map(|snapshot| snapshot.skips).sum();
        let scheduled_overlaps = snapshots.iter().map(|snapshot| snapshot.overlaps).sum();
        let scheduled_failures = snapshots.iter().map(|snapshot| snapshot.failures).sum();
        let task_count_before_shutdown = manager.scan_task_count();

        let shutdown_started_at = Instant::now();
        let shutdown_report = manager.shutdown_gracefully_with_report().await;
        let shutdown_elapsed_us = shutdown_started_at.elapsed().as_micros();
        let task_count_after_shutdown = manager.scan_task_count();
        let finished_tasks = shutdown_report.completed + shutdown_report.cancelled;
        let healthy = shutdown_report.is_healthy()
            && scheduled_runs > 0
            && scheduled_overlaps == 0
            && scheduled_failures == 0
            && task_count_before_shutdown == 1
            && task_count_after_shutdown == 0
            && finished_tasks <= 1;

        ControllerHeartbeatLifecycleProbe {
            task_count_before_shutdown,
            task_count_after_shutdown,
            scheduled_runs,
            scheduled_skips,
            scheduled_overlaps,
            scheduled_failures,
            shutdown_elapsed_us,
            shutdown_report,
            healthy,
        }
    }

    pub async fn run_controller_leadership_watch_lifecycle_probe(
        service_context: ChildServiceContext,
    ) -> ControllerLeadershipWatchLifecycleProbe {
        // Transfer the sockets themselves: a released ephemeral port is no
        // longer reserved, even when the next bind is in this same process.
        let remoting_listener = bind_loopback_listener().await;
        let raft_listener = bind_loopback_listener().await;
        let remoting_addr = remoting_listener.local_addr().expect("remoting listener address");
        let raft_addr = raft_listener.local_addr().expect("Raft listener address");
        let config = ControllerConfig::default()
            .with_node_info(1, remoting_addr)
            .with_raft_peers(vec![RaftPeer { id: 1, addr: raft_addr }])
            .with_controller_peers(vec![RaftPeer {
                id: 1,
                addr: remoting_addr,
            }])
            .with_heartbeat_interval_ms(100)
            .with_election_timeout_ms(300)
            .with_storage_engine_type(crate::config::StorageEngineType::Memory);

        let manager = Arc::new(
            ControllerManager::new(config, service_context, rocketmq_observability::TelemetryHandle::noop())
                .await
                .expect("benchmark controller manager should create"),
        );
        manager
            .initialize()
            .await
            .expect("benchmark controller manager should initialize");
        manager
            .start_with_bound_listeners(ControllerListeners {
                remoting: remoting_listener,
                raft: raft_listener,
            })
            .await
            .expect("benchmark controller manager should start");

        let mut nodes = BTreeMap::new();
        nodes.insert(
            1,
            Node {
                node_id: 1,
                rpc_addr: raft_addr.to_string(),
            },
        );
        manager
            .controller()
            .initialize_cluster(nodes)
            .await
            .expect("benchmark controller cluster should initialize");

        let scheduling_enabled = wait_until(Duration::from_secs(5), || {
            manager.is_leader() && manager.scheduling_enabled()
        })
        .await;

        let mut snapshots = manager.leadership_watch_snapshot();
        for _ in 0..50 {
            if snapshots
                .iter()
                .any(|snapshot| snapshot.runs > 0 && snapshot.active_runs == 0)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
            snapshots = manager.leadership_watch_snapshot();
        }

        let scheduled_runs = snapshots.iter().map(|snapshot| snapshot.runs).sum();
        let scheduled_skips = snapshots.iter().map(|snapshot| snapshot.skips).sum();
        let scheduled_overlaps = snapshots.iter().map(|snapshot| snapshot.overlaps).sum();
        let scheduled_failures = snapshots.iter().map(|snapshot| snapshot.failures).sum();
        let task_count_before_shutdown = manager.leadership_watch_task_count();
        let shutdown_started_at = Instant::now();
        manager
            .shutdown()
            .await
            .expect("benchmark controller manager should shutdown");
        let shutdown_elapsed_us = shutdown_started_at.elapsed().as_micros();
        let task_count_after_shutdown = manager.leadership_watch_task_count();

        let healthy = scheduling_enabled
            && scheduled_runs > 0
            && scheduled_overlaps == 0
            && scheduled_failures == 0
            && task_count_before_shutdown > 0
            && task_count_after_shutdown == 0;

        ControllerLeadershipWatchLifecycleProbe {
            scheduling_enabled,
            task_count_before_shutdown,
            task_count_after_shutdown,
            scheduled_runs,
            scheduled_skips,
            scheduled_overlaps,
            scheduled_failures,
            shutdown_elapsed_us,
            healthy,
        }
    }

    pub async fn run_controller_openraft_scan_lifecycle_probe(
        service_context: ChildServiceContext,
    ) -> ControllerOpenRaftScanLifecycleProbe {
        let raft_listener = bind_loopback_listener().await;
        let raft_addr = raft_listener.local_addr().expect("Raft listener address");
        // This probe runs only the Raft server, with no remoting listener.
        let config = ControllerConfig::default()
            .with_node_info(1, raft_addr)
            .with_raft_peers(vec![RaftPeer { id: 1, addr: raft_addr }])
            .with_scan_not_active_broker_interval(1)
            .with_raft_scan_wait_timeout_ms(0)
            .with_heartbeat_interval_ms(100)
            .with_election_timeout_ms(300)
            .with_storage_engine_type(crate::config::StorageEngineType::Memory);
        let mut controller = OpenRaftController::new(ControllerConfigReader::new(config), service_context);
        controller
            .startup_shared_with_listener(raft_listener)
            .await
            .expect("benchmark OpenRaft controller should start");

        let mut nodes = BTreeMap::new();
        nodes.insert(
            1,
            Node {
                node_id: 1,
                rpc_addr: raft_addr.to_string(),
            },
        );
        controller
            .initialize_cluster(nodes)
            .await
            .expect("benchmark OpenRaft cluster should initialize");
        let became_leader = wait_until(Duration::from_secs(5), || controller.is_leader()).await;
        controller
            .start_scheduling()
            .await
            .expect("benchmark OpenRaft scheduling should start");

        let mut snapshots = controller.scan_schedule_snapshot();
        for _ in 0..300 {
            if snapshots
                .iter()
                .any(|snapshot| snapshot.runs > 0 && snapshot.active_runs == 0)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
            snapshots = controller.scan_schedule_snapshot();
        }

        let scheduled_runs = snapshots.iter().map(|snapshot| snapshot.runs).sum();
        let scheduled_skips = snapshots.iter().map(|snapshot| snapshot.skips).sum();
        let scheduled_overlaps = snapshots.iter().map(|snapshot| snapshot.overlaps).sum();
        let scheduled_failures = snapshots.iter().map(|snapshot| snapshot.failures).sum();
        let task_count_before_shutdown = controller.scan_task_count();
        let shutdown_started_at = Instant::now();
        controller
            .shutdown()
            .await
            .expect("benchmark OpenRaft controller should shutdown");
        let shutdown_elapsed_us = shutdown_started_at.elapsed().as_micros();
        let task_count_after_shutdown = controller.scan_task_count();

        let healthy = became_leader
            && scheduled_runs > 0
            && scheduled_overlaps == 0
            && scheduled_failures == 0
            && task_count_before_shutdown > 0
            && task_count_after_shutdown == 0;

        ControllerOpenRaftScanLifecycleProbe {
            became_leader,
            task_count_before_shutdown,
            task_count_after_shutdown,
            scheduled_runs,
            scheduled_skips,
            scheduled_overlaps,
            scheduled_failures,
            shutdown_elapsed_us,
            healthy,
        }
    }

    async fn bind_loopback_listener() -> TcpListener {
        TcpListener::bind("127.0.0.1:0")
            .await
            .expect("benchmark loopback listener should bind")
    }

    async fn wait_until<F>(timeout: Duration, mut predicate: F) -> bool
    where
        F: FnMut() -> bool,
    {
        let deadline = tokio::time::Instant::now() + timeout;
        while tokio::time::Instant::now() < deadline {
            if predicate() {
                return true;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        predicate()
    }
}

#[cfg(test)]
mod bench_support_tests {
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn controller_heartbeat_lifecycle_probe_reports_clean_shutdown() {
        let runtime = rocketmq_runtime::RuntimeContext::from_current("controller-heartbeat-probe-test");
        let probe = super::bench_support::run_controller_heartbeat_lifecycle_probe(
            runtime.service_context("controller-heartbeat"),
        )
        .await;

        assert!(probe.healthy, "{probe:?}");
        assert_eq!(probe.task_count_after_shutdown, 0, "{probe:?}");
        assert_eq!(probe.scheduled_overlaps, 0, "{probe:?}");
        assert_eq!(probe.scheduled_failures, 0, "{probe:?}");
        assert!(
            probe.shutdown_report.is_healthy(),
            "{}",
            probe.shutdown_report.to_json()
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn controller_leadership_watch_lifecycle_probe_reports_clean_shutdown() {
        let runtime = rocketmq_runtime::RuntimeContext::from_current("controller-leadership-probe-test");
        let probe = super::bench_support::run_controller_leadership_watch_lifecycle_probe(
            runtime.service_context("controller"),
        )
        .await;

        assert!(probe.healthy, "{probe:?}");
        assert!(probe.scheduling_enabled, "{probe:?}");
        assert_eq!(probe.task_count_after_shutdown, 0, "{probe:?}");
        assert_eq!(probe.scheduled_overlaps, 0, "{probe:?}");
        assert_eq!(probe.scheduled_failures, 0, "{probe:?}");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn controller_openraft_scan_lifecycle_probe_reports_clean_shutdown() {
        let runtime = rocketmq_runtime::RuntimeContext::from_current("controller-openraft-probe-test");
        let probe = super::bench_support::run_controller_openraft_scan_lifecycle_probe(
            runtime.service_context("controller-openraft"),
        )
        .await;

        assert!(probe.healthy, "{probe:?}");
        assert!(probe.became_leader, "{probe:?}");
        assert_eq!(probe.task_count_after_shutdown, 0, "{probe:?}");
        assert_eq!(probe.scheduled_overlaps, 0, "{probe:?}");
        assert_eq!(probe.scheduled_failures, 0, "{probe:?}");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_version() {
        assert!(!VERSION.is_empty());
    }
}
