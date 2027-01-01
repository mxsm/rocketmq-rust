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

//! # Controller Abstraction
//!
//! This module defines the core `Controller` trait, which serves as the primary abstraction
//! for RocketMQ controller implementations. The controller is responsible for:
//!
//! - **Cluster Coordination**: Managing distributed consensus via Raft/DLedger
//! - **Broker Management**: Tracking broker registration, heartbeats, and lifecycle
//! - **Master Election**: Coordinating master election for broker replica groups
//! - **Metadata Management**: Maintaining and synchronizing cluster metadata
//! - **ISR Management**: Managing In-Sync Replica sets for high availability
//!
//! ## Architecture
//!
//! ```text
//! ControllerRequestProcessor
//!          |
//!          v
//! Controller trait -> RaftController -> OpenRaftController
//!                                      |
//!                                      v
//!                         OpenRaft committed state machine
//!                                      |
//!                                      v
//!                         ReplicasInfoManager + durable store
//! ```
//!
//! ## Lifecycle
//!
//! Controllers follow a strict lifecycle:
//!
//! 1. **Creation**: Construct via implementation-specific `new()`
//! 2. **Startup**: Call `startup()` to initialize resources
//! 3. **Active**: Handle requests, participate in consensus
//! 4. **Leader Transition**: `start_scheduling()` when becoming leader
//! 5. **Follower Transition**: `stop_scheduling()` when losing leadership
//! 6. **Shutdown**: Call `shutdown()` for graceful cleanup
//!
//! ## Thread Safety
//!
//! All trait methods are designed for concurrent access. Implementations must ensure:
//! - Methods can be called from multiple threads simultaneously
//! - Internal state is protected via appropriate synchronization primitives
//! - Async methods are `Send + Sync` compatible
//!
//! ## Example Implementation Skeleton
//!
//! ```rust,ignore
//! use std::sync::Arc;
//! use async_trait::async_trait;
//!
//! pub struct RaftController {
//!     // ... fields
//! }
//!
//! #[async_trait]
//! impl Controller for RaftController {
//!     async fn startup(&self) -> Result<()> {
//!         // Initialize Raft node, network, etc.
//!         Ok(())
//!     }
//!
//!     async fn shutdown(&self) -> Result<()> {
//!         // Gracefully stop all components
//!         Ok(())
//!     }
//!
//!     fn is_leader(&self) -> bool {
//!         // Query Raft state
//!         self.raft_node.is_leader()
//!     }
//!
//!     // ... implement other methods
//! }
//! ```

pub mod broker_heartbeat_manager;
pub(crate) mod broker_role_notifier;
pub mod controller_manager;
pub mod membership;
pub mod open_raft_controller;
pub mod raft_controller;
pub mod release_snapshot;

use std::sync::Arc;

use crate::ControllerResult;
use cheetah_string::CheetahString;
use rocketmq_protocol::protocol::body::sync_state_set_body::SyncStateSet;
use rocketmq_protocol::protocol::header::controller::alter_sync_state_set_request_header::AlterSyncStateSetRequestHeader;
use rocketmq_protocol::protocol::header::controller::apply_broker_id_request_header::ApplyBrokerIdRequestHeader;
use rocketmq_protocol::protocol::header::controller::clean_broker_data_request_header::CleanBrokerDataRequestHeader;
use rocketmq_protocol::protocol::header::controller::elect_master_request_header::ElectMasterRequestHeader;
use rocketmq_protocol::protocol::header::controller::get_next_broker_id_request_header::GetNextBrokerIdRequestHeader;
use rocketmq_protocol::protocol::header::controller::get_replica_info_request_header::GetReplicaInfoRequestHeader;
use rocketmq_protocol::protocol::header::controller::register_broker_to_controller_request_header::RegisterBrokerToControllerRequestHeader;
use rocketmq_protocol::protocol::remoting_command::RemotingCommand;

use crate::helper::broker_lifecycle_listener::BrokerLifecycleListener;

/// Core Controller trait defining the API for RocketMQ controller implementations
///
/// This trait abstracts the behavior of a distributed controller that manages broker
/// metadata, coordinates master elections, and maintains cluster consistency via
/// consensus protocols (Raft or DLedger).
///
/// # Design Goals
///
/// - **Protocol Agnostic**: Supports multiple consensus backends (Raft, DLedger)
/// - **Async-First**: All I/O-bound operations are async
/// - **Type-Safe**: Leverages Rust's type system for compile-time guarantees
/// - **Testable**. Use [`MockController`] directly in unit tests or pass it to
///   code generic over [`Controller`]. The trait's native async methods prevent
///   using `dyn Controller`.
///
/// # Implementation Requirements
///
/// Implementations must:
/// 1. Be `Send + Sync` to allow concurrent access
/// 2. Return canonical [`ControllerResult`] errors
/// 3. Support graceful shutdown and cleanup
/// 4. Maintain idempotency for all state-mutating operations
///
/// # Thread Safety
///
/// While individual methods may be called concurrently, implementations should
/// serialize state-mutating operations internally (e.g., via Raft log).
#[allow(async_fn_in_trait)]
pub trait Controller: Send + Sync {
    // ==================== Lifecycle Management ====================

    /// Start the controller
    ///
    /// Initializes all controller components, starts consensus layer, and begins
    /// accepting requests. This method must be idempotent.
    ///
    /// # Lifecycle
    ///
    /// - Called once after construction
    /// - Must complete before any other methods are called
    /// - Should handle restart scenarios gracefully
    ///
    /// # Errors
    ///
    /// Returns error if:
    /// - Consensus layer fails to initialize
    /// - Network binding fails
    /// - State recovery fails
    ///
    /// # Example
    ///
    /// ```no_run
    /// use rocketmq_controller::{Controller, ControllerConfigReader, ControllerResult, RaftController};
    /// use rocketmq_runtime::ChildServiceContext;
    ///
    /// async fn run(
    ///     config: ControllerConfigReader,
    ///     service: ChildServiceContext,
    /// ) -> ControllerResult<()> {
    ///     let mut controller = RaftController::new_open_raft(config, service);
    ///     controller.startup().await?;
    ///     controller.shutdown().await
    /// }
    /// ```
    async fn startup(&mut self) -> ControllerResult<()>;

    /// Shutdown the controller gracefully
    ///
    /// Stops all background tasks, flushes pending writes, and releases resources.
    /// After this call, the controller should not be used.
    ///
    /// # Guarantees
    ///
    /// - All pending operations are completed or cancelled
    /// - State is persisted to durable storage
    /// - Network connections are closed cleanly
    ///
    /// # Errors
    ///
    /// Returns error if graceful shutdown fails. The controller may still be
    /// in an inconsistent state, requiring external intervention.
    async fn shutdown(&mut self) -> ControllerResult<()>;

    /// Start scheduling controller events
    ///
    /// Called when this controller becomes the Raft/DLedger leader. Begins
    /// executing periodic tasks such as:
    /// - Broker health checks
    /// - Inactive broker cleanup
    /// - Metadata synchronization
    ///
    /// # Leadership Semantics
    ///
    /// - Only the leader should execute scheduled tasks
    /// - Followers should ignore scheduling
    /// - Called automatically on leader election
    ///
    /// # Example
    ///
    /// ```rust,ignore
    /// // Called by Raft state machine on leadership change
    /// if raft.is_leader() {
    ///     controller.start_scheduling().await?;
    /// }
    /// ```
    async fn start_scheduling(&self) -> ControllerResult<()>;

    /// Stop scheduling controller events
    ///
    /// Called when this controller loses Raft/DLedger leadership. Stops all
    /// periodic tasks to prevent split-brain scenarios.
    ///
    /// # Idempotency
    ///
    /// Safe to call multiple times. Should be a no-op if not currently scheduling.
    async fn stop_scheduling(&self) -> ControllerResult<()>;

    /// Check if this controller is the current leader
    ///
    /// # Returns
    ///
    /// - `true` if this node is the Raft/DLedger leader
    /// - `false` otherwise (follower, candidate, or observer)
    ///
    /// # Usage
    ///
    /// Used by:
    /// - Request handlers to reject writes from followers
    /// - Admin tools to find the leader node
    /// - Metrics collection
    ///
    /// Callers that require leadership report
    /// a Controller not-leader response when this returns
    /// `false`.
    fn is_leader(&self) -> bool;

    // ==================== Broker Management ====================

    /// Registers a broker address using an ID assigned through [`Self::apply_broker_id`].
    /// An unknown broker set or ID yields `ControllerBrokerNeedToBeRegistered`.
    ///
    /// # Arguments
    ///
    /// * `request` - Registration request containing broker address, cluster name, etc.
    ///
    /// # Returns
    ///
    /// On success, the header identifies the cluster and broker set. The master
    /// ID, address and epoch are optional. The body carries the sync state set.
    ///
    /// # Errors
    ///
    /// - a Controller not-leader response if called on a follower
    /// - a canonical controller request error if validation fails
    /// - [`rocketmq_error::Error`] if the Raft proposal times out
    async fn register_broker(
        &self,
        request: &RegisterBrokerToControllerRequestHeader,
    ) -> ControllerResult<Option<RemotingCommand>>;

    /// Reads the next candidate broker ID for the named broker set.
    ///
    /// This lookup does not reserve the ID. The broker requests assignment
    /// separately through `apply_broker_id`.
    ///
    /// # Arguments
    ///
    /// * `request` - Request containing cluster name and broker name
    ///
    /// # Returns
    ///
    /// On success, the response contains the next candidate ID for this broker set.
    async fn get_next_broker_id(
        &self,
        request: &GetNextBrokerIdRequestHeader,
    ) -> ControllerResult<Option<RemotingCommand>>;

    /// Apply for a specific broker ID
    ///
    /// A broker can request its first ID or reclaim an existing one. In
    /// OpenRaft, the first broker in a new set must request ID `1`. In an
    /// existing set, an unused nonnegative ID can be assigned. Reusing an
    /// assigned ID requires a matching `register_check_code`.
    ///
    /// # Arguments
    ///
    /// * `request` - Request containing desired broker ID
    ///
    /// # Returns
    ///
    /// RemotingCommand indicating success or rejection
    async fn apply_broker_id(&self, request: &ApplyBrokerIdRequestHeader) -> ControllerResult<Option<RemotingCommand>>;

    /// Cleans replica and sync-state metadata for a Broker set.
    ///
    /// `request` identifies the Broker set (`broker_name`, optional `cluster_name`) and carries
    /// optional `broker_controller_ids_to_clean` and `clean_living_broker`.
    ///
    /// With `clean_living_broker` set to `false`, supplied replica IDs limit cleanup to those
    /// replicas. Cleanup is rejected if any listed replica is still alive, or if the ID list is
    /// malformed. An omitted ID list targets the whole set, and is rejected while the set still
    /// has a master.
    ///
    /// With `clean_living_broker` set to `true`, the liveness checks are skipped and cleanup
    /// targets the whole set even when replica IDs are provided.
    ///
    /// Cleanup of an unknown Broker set is rejected. When per-replica cleanup removes every
    /// replica, the Broker set metadata is removed as well.
    ///
    /// # Returns
    ///
    /// RemotingCommand indicating success or error
    async fn clean_broker_data(
        &self,
        request: &CleanBrokerDataRequestHeader,
    ) -> ControllerResult<Option<RemotingCommand>>;

    // ==================== Master Election & ISR Management ====================

    /// Requests a master election for a broker replica group.
    ///
    /// The controller applies its election rules. When unclean election is
    /// enabled, the default policy may consider replicas outside the sync state set.
    ///
    /// # Arguments
    ///
    /// * `request` - The cluster name, broker name, broker ID, designated-election
    ///   flag and invocation time.
    ///
    /// # Returns
    ///
    /// RemotingCommand with:
    /// - Elected master broker ID
    /// - New master epoch
    /// - Updated sync state set
    ///
    /// # Consensus
    ///
    /// This operation is replicated via Raft/DLedger to ensure all controllers
    /// agree on the elected master.
    ///
    /// # Example Flow
    ///
    /// ```text
    /// 1. Broker detects master failure
    /// 2. Sends ELECT_MASTER request to controller
    /// 3. Controller proposes election via Raft
    /// 4. State machine selects new master
    /// 5. Response sent to broker with new master info
    /// ```
    async fn elect_master(&self, request: &ElectMasterRequestHeader) -> ControllerResult<Option<RemotingCommand>>;

    /// Alter the In-Sync Replica set (ISR) for a broker
    ///
    /// Updates the set of brokers that are currently in-sync with the master.
    /// Typically called by the master broker to reflect replication lag.
    ///
    /// # Arguments
    ///
    /// * `request` - Request header with broker name and master epoch
    /// * `sync_state_set` - New ISR set and epoch
    ///
    /// # Returns
    ///
    /// RemotingCommand with:
    /// - Updated sync state set
    /// - New epoch
    ///
    /// # Validation
    ///
    /// - Master epoch must match current epoch (fencing)
    /// - All replicas in new ISR must exist and be alive
    /// - Master broker must remain in ISR
    ///
    /// # Example
    ///
    /// ```no_run
    /// use std::collections::HashSet;
    /// use rocketmq_protocol::protocol::body::sync_state_set_body::SyncStateSet;
    /// # use rocketmq_controller::{Controller, ControllerResult};
    /// # use rocketmq_protocol::protocol::header::controller::alter_sync_state_set_request_header::AlterSyncStateSetRequestHeader;
    /// # async fn propose<C: Controller>(controller: &C, header: &AlterSyncStateSetRequestHeader, epoch: i32) -> ControllerResult<()> {
    /// // Master detects slave caught up
    /// let new_isr = HashSet::from([0_i64, 1, 2]); // broker IDs
    /// let proposed = SyncStateSet::with_values(new_isr, epoch);
    /// let _reply = controller.alter_sync_state_set(header, proposed).await?;
    /// # Ok(())
    /// # }
    /// ```
    async fn alter_sync_state_set(
        &self,
        request: &AlterSyncStateSetRequestHeader,
        sync_state_set: SyncStateSet,
    ) -> ControllerResult<Option<RemotingCommand>>;

    // ==================== Metadata Queries ====================

    /// Reads master information and the sync state set for the named broker set.
    ///
    /// # Arguments
    ///
    /// * `request` - Request specifying broker name
    ///
    /// # Returns
    ///
    /// On success, the header carries the master epoch and, when available, the
    /// master ID and address. The body contains the in-sync broker IDs and the
    /// sync state set epoch. Use [`Self::get_sync_state_data`] for separate lists
    /// of in-sync and out-of-sync replicas.
    async fn get_replica_info(
        &self,
        request: &GetReplicaInfoRequestHeader,
    ) -> ControllerResult<Option<RemotingCommand>>;

    /// Get controller metadata
    ///
    /// The OpenRaft controller reads peer endpoints from configuration and
    /// reports local Raft metrics when available.
    ///
    /// # Returns
    ///
    /// Without a running node, the response header omits the leader ID, leader
    /// address, leader flag, and log indices. With a running node, local Raft
    /// metrics supply the leader ID and log indices when available. If the leader
    /// ID is known, the flag indicates whether the local node is the leader. The
    /// leader address also requires a matching configured endpoint.
    ///
    /// # Note
    ///
    /// This is a read-only operation that does not go through Raft consensus.
    async fn get_controller_metadata(&self) -> ControllerResult<Option<RemotingCommand>>;

    /// Get sync state data for specified brokers
    ///
    /// Batch query for ISR information across multiple broker groups.
    /// Used by admin tools for cluster visualization.
    ///
    /// # Arguments
    ///
    /// * `broker_names` - List of broker names to query
    ///
    /// # Returns
    ///
    /// RemotingCommand with aggregated sync state data
    async fn get_sync_state_data(&self, broker_names: &[CheetahString]) -> ControllerResult<Option<RemotingCommand>>;

    // ==================== Lifecycle Listeners ====================

    /// Register a listener for broker lifecycle events
    ///
    /// The listener will be notified when brokers become inactive, allowing
    /// external components to react (e.g., triggering failover).
    ///
    /// # Arguments
    ///
    /// * `listener` - Implementation of `BrokerLifecycleListener` trait
    ///
    /// # Thread Safety
    ///
    /// Listeners are called synchronously from controller threads. Implementations
    /// should avoid blocking operations.
    ///
    /// # Example
    ///
    /// ```rust,ignore
    /// struct MyListener;
    ///
    /// impl BrokerLifecycleListener for MyListener {
    ///     fn on_broker_inactive(&self, cluster: Option<&str>, broker: &str, id: Option<i64>) {
    ///         log::warn!("Broker {:?}/{}/ {:?} is now inactive", cluster, broker, id);
    ///     }
    /// }
    ///
    /// controller.register_broker_lifecycle_listener(Arc::new(MyListener));
    /// ```
    fn register_broker_lifecycle_listener(&self, listener: Arc<dyn BrokerLifecycleListener>);
}

// ==================== Mock Controller for Testing ====================

/// A stateless test double for code that uses the [`Controller`] trait.
/// It reports itself as leader and returns success responses without starting a Raft cluster.
///
/// # Example
///
/// ```rust
/// use rocketmq_controller::{Controller, MockController};
///
/// let controller = MockController::new();
/// assert!(controller.is_leader());
/// ```
pub struct MockController;

impl MockController {
    /// Create a new mock controller
    pub fn new() -> Self {
        Self
    }
}

impl Default for MockController {
    fn default() -> Self {
        Self::new()
    }
}

impl Controller for MockController {
    async fn startup(&mut self) -> ControllerResult<()> {
        Ok(())
    }

    async fn shutdown(&mut self) -> ControllerResult<()> {
        Ok(())
    }

    async fn start_scheduling(&self) -> ControllerResult<()> {
        Ok(())
    }

    async fn stop_scheduling(&self) -> ControllerResult<()> {
        Ok(())
    }

    fn is_leader(&self) -> bool {
        true // Mock is always leader
    }

    async fn register_broker(
        &self,
        _request: &RegisterBrokerToControllerRequestHeader,
    ) -> ControllerResult<Option<RemotingCommand>> {
        Ok(Some(RemotingCommand::create_success_response_command()))
    }

    async fn get_next_broker_id(
        &self,
        _request: &GetNextBrokerIdRequestHeader,
    ) -> ControllerResult<Option<RemotingCommand>> {
        Ok(Some(RemotingCommand::create_success_response_command()))
    }

    async fn apply_broker_id(
        &self,
        _request: &ApplyBrokerIdRequestHeader,
    ) -> ControllerResult<Option<RemotingCommand>> {
        Ok(Some(RemotingCommand::create_success_response_command()))
    }

    async fn clean_broker_data(
        &self,
        _request: &CleanBrokerDataRequestHeader,
    ) -> ControllerResult<Option<RemotingCommand>> {
        Ok(Some(RemotingCommand::create_success_response_command()))
    }

    async fn elect_master(&self, _request: &ElectMasterRequestHeader) -> ControllerResult<Option<RemotingCommand>> {
        Ok(Some(RemotingCommand::create_success_response_command()))
    }

    async fn alter_sync_state_set(
        &self,
        _request: &AlterSyncStateSetRequestHeader,
        _sync_state_set: SyncStateSet,
    ) -> ControllerResult<Option<RemotingCommand>> {
        Ok(Some(RemotingCommand::create_success_response_command()))
    }

    async fn get_replica_info(
        &self,
        _request: &GetReplicaInfoRequestHeader,
    ) -> ControllerResult<Option<RemotingCommand>> {
        Ok(Some(RemotingCommand::create_success_response_command()))
    }

    async fn get_controller_metadata(&self) -> ControllerResult<Option<RemotingCommand>> {
        Ok(Some(RemotingCommand::create_success_response_command()))
    }

    async fn get_sync_state_data(&self, _broker_names: &[CheetahString]) -> ControllerResult<Option<RemotingCommand>> {
        Ok(Some(RemotingCommand::create_success_response_command()))
    }

    fn register_broker_lifecycle_listener(&self, _listener: Arc<dyn BrokerLifecycleListener>) {
        // No-op
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_mock_controller_lifecycle() {
        let mut controller = MockController::new();
        assert!(controller.startup().await.is_ok());
        assert!(controller.is_leader());
        assert!(controller.shutdown().await.is_ok());
    }

    #[tokio::test]
    async fn test_mock_controller_operations() {
        let controller = MockController::new();

        // Test register_broker
        let register_req = RegisterBrokerToControllerRequestHeader::default();
        assert!(controller.register_broker(&register_req).await.is_ok());

        // Test get_next_broker_id
        let next_id_req = GetNextBrokerIdRequestHeader::default();
        assert!(controller.get_next_broker_id(&next_id_req).await.is_ok());
    }
}
