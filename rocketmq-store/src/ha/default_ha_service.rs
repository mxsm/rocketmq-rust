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

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::AtomicU32;
use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::Weak;
use std::time::Duration;

use rocketmq_model::common::broker::broker_role::BrokerRole;
use rocketmq_protocol::protocol::body::ha_client_runtime_info::HAClientRuntimeInfo;
use rocketmq_protocol::protocol::body::ha_connection_runtime_info::HAConnectionRuntimeInfo;
use rocketmq_protocol::protocol::body::ha_runtime_info::HARuntimeInfo;
use rocketmq_store_api::StoreComponent;
use rocketmq_store_api::StoreError;
use rocketmq_store_api::StoreOperation;
use rocketmq_store_local::ha::epoch::EpochLog;
use tokio::net::TcpListener;
use tokio::net::TcpStream;
use tokio::select;
use tokio::sync::Mutex;
use tokio::sync::Notify;
use tokio::time::sleep;
use tokio::time::timeout;
use tokio_util::sync::CancellationToken;
use tracing::error;
use tracing::info;
use tracing::warn;

use crate::config::message_store_config::MessageStoreConfig;
use crate::ha::auto_switch::auto_switch_ha_connection::AutoSwitchHAConnection;
use crate::ha::auto_switch::auto_switch_ha_service::sync_state_set_admission_offset;
use crate::ha::auto_switch::auto_switch_ha_service::AutoSwitchHAService;
use crate::ha::auto_switch::auto_switch_ha_service::AutoSwitchReplication;
use crate::ha::default_ha_client::DefaultHAClient;
use crate::ha::default_ha_client::HAClientError;
use crate::ha::default_ha_connection::DefaultHAConnection;
use crate::ha::default_ha_connection::HAConnectionRuntimeHandle;
use crate::ha::default_ha_connection::LastTransfer;
use crate::ha::general_ha_client::GeneralHAClient;
use crate::ha::general_ha_connection::GeneralHAConnection;
use crate::ha::general_ha_service::GeneralHAServiceReference;
use crate::ha::group_transfer_service::GroupTransferRuntimeInfo;
use crate::ha::group_transfer_service::GroupTransferService;
use crate::ha::ha_client::HAClient;
use crate::ha::ha_connection::HAConnection;
use crate::ha::ha_connection::HAConnectionId;
use crate::ha::ha_connection_state::HAConnectionState;
use crate::ha::ha_connection_state_notification_request::HAConnectionStateNotificationRequest;
use crate::ha::ha_connection_state_notification_service::HAConnectionStateNotificationService;
use crate::ha::ha_service::HAAckedReplicaSnapshot;
use crate::ha::ha_service::HAService;
use crate::ha::transfer_metrics::HaTransferMetrics;
use crate::ha::HAError;
use crate::log_file::group_commit_request::GroupCommitRequest;
use crate::message_store::local_file_message_store::HAReplicaStoreHandle;
use rocketmq_runtime::ShutdownDeadline;
use rocketmq_store_local::ha::replication::ReplicationProgress;

type AutoSwitchReplicationState = rocketmq_store_local::ha::replication::ReplicationStateRoot;

#[derive(Clone, Debug)]
pub(crate) struct HAConnectionRuntimeSnapshot {
    pub addr: String,
    pub slave_ack_offset: i64,
    pub diff: i64,
    pub transferred_byte_in_second: i64,
    pub transfer_from_where: i64,
    pub slave_broker_id: Option<i64>,
}

/// Narrow runtime context shared with accepted Default HA connections.
///
/// The context deliberately keeps only weak references to the connection
/// registry and child services. A registered connection therefore cannot keep
/// its owning service graph alive.
#[derive(Clone)]
pub(crate) struct DefaultHAConnectionContext {
    inner: Arc<DefaultHAConnectionContextInner>,
}

struct DefaultHAConnectionContextInner {
    connection_count: Arc<AtomicU32>,
    connections: Weak<Mutex<HashMap<HAConnectionId, GeneralHAConnection>>>,
    replica_store: HAReplicaStoreHandle,
    wait_notify_object: Arc<Notify>,
    replication_progress: Arc<ReplicationProgress>,
    group_transfer_service: OnceLock<Weak<GroupTransferService>>,
    state_notification_service: OnceLock<Weak<HAConnectionStateNotificationService>>,
    auto_switch_replication: OnceLock<AutoSwitchReplication>,
    ha_transfer_metrics: Arc<HaTransferMetrics>,
}

impl DefaultHAConnectionContext {
    fn new(
        connection_count: Arc<AtomicU32>,
        connections: &Arc<Mutex<HashMap<HAConnectionId, GeneralHAConnection>>>,
        replica_store: HAReplicaStoreHandle,
        wait_notify_object: Arc<Notify>,
        replication_progress: Arc<ReplicationProgress>,
        ha_transfer_metrics: Arc<HaTransferMetrics>,
    ) -> Self {
        Self {
            inner: Arc::new(DefaultHAConnectionContextInner {
                connection_count,
                connections: Arc::downgrade(connections),
                replica_store,
                wait_notify_object,
                replication_progress,
                group_transfer_service: OnceLock::new(),
                state_notification_service: OnceLock::new(),
                auto_switch_replication: OnceLock::new(),
                ha_transfer_metrics,
            }),
        }
    }

    fn install_group_transfer_service(&self, service: &Arc<GroupTransferService>) -> Result<(), HAError> {
        self.inner
            .group_transfer_service
            .set(Arc::downgrade(service))
            .map_err(|_| HAError::invalid_state("GroupTransferService already installed"))
    }

    fn install_state_notification_service(
        &self,
        service: &Arc<HAConnectionStateNotificationService>,
    ) -> Result<(), HAError> {
        self.inner
            .state_notification_service
            .set(Arc::downgrade(service))
            .map_err(|_| HAError::invalid_state("HAConnectionStateNotificationService already installed"))
    }

    fn install_auto_switch_replication(&self, replication: AutoSwitchReplication) -> Result<(), HAError> {
        self.inner
            .auto_switch_replication
            .set(replication)
            .map_err(|_| HAError::invalid_state("AutoSwitch replication state already installed"))
    }

    pub(crate) fn get_connection_count(&self) -> &AtomicU32 {
        self.inner.connection_count.as_ref()
    }

    pub(crate) fn replica_store(&self) -> &HAReplicaStoreHandle {
        &self.inner.replica_store
    }

    pub(crate) fn ha_transfer_metrics(&self) -> Arc<HaTransferMetrics> {
        self.inner.ha_transfer_metrics.clone()
    }

    pub(crate) fn append_notifier(&self) -> Arc<Notify> {
        Arc::clone(&self.inner.wait_notify_object)
    }

    pub(crate) fn notify_append_progress(&self) {
        self.inner.wait_notify_object.notify_waiters();
    }

    pub(crate) async fn notify_transfer_some(&self, offset: i64) {
        self.inner.replication_progress.record_ack(offset);
        if let Some(service) = self.inner.group_transfer_service.get().and_then(Weak::upgrade) {
            service.notify_transfer_some();
        }
    }

    pub(crate) async fn add_connection(&self, connection: GeneralHAConnection) {
        let slave_broker_id = DefaultHAService::auto_switch_slave_broker_id(&connection);
        let slave_ack_offset = connection.get_slave_ack_offset();
        let last_transfer = connection.runtime_handle().last_transfer();

        let Some(connections) = self.inner.connections.upgrade() else {
            return;
        };
        let mut connections = connections.lock().await;
        connections.insert(connection.get_ha_connection_id().clone(), connection);
        drop(connections);

        if let Some(replication) = self.inner.auto_switch_replication.get() {
            self.handle_auto_switch_connection_added(replication, slave_broker_id, slave_ack_offset, last_transfer);
        }
        if let Some(service) = self.inner.group_transfer_service.get().and_then(Weak::upgrade) {
            service.notify_transfer_progress();
        }
    }

    pub(crate) async fn remove_runtime_connection(&self, connection: &HAConnectionRuntimeHandle) {
        if let Some(connections) = self.inner.connections.upgrade() {
            connections.lock().await.remove(connection.connection_id());
        }
        connection.release_connection_count(self.get_connection_count());

        self.handle_runtime_connection_removed(connection);
        if let Some(service) = self.inner.group_transfer_service.get().and_then(Weak::upgrade) {
            service.notify_transfer_progress();
        }

        if let Some(service) = self.inner.state_notification_service.get().and_then(Weak::upgrade) {
            let connection_state = connection.current_state().await;
            let _ = service
                .check_connection_state_and_notify(connection.remote_address(), connection_state)
                .await;
        }
    }

    pub(crate) fn handle_runtime_connection_ack(&self, connection: &HAConnectionRuntimeHandle, slave_ack_offset: i64) {
        if let Some(replication) = self.inner.auto_switch_replication.get() {
            self.handle_auto_switch_connection_ack(
                replication,
                connection.slave_broker_id(),
                connection.last_transfer(),
                slave_ack_offset,
            );
        }
    }

    fn handle_connection_ack(&self, connection: &GeneralHAConnection, slave_ack_offset: i64) {
        if let Some(replication) = self.inner.auto_switch_replication.get() {
            self.handle_auto_switch_connection_ack(
                replication,
                DefaultHAService::auto_switch_slave_broker_id(connection),
                connection.runtime_handle().last_transfer(),
                slave_ack_offset,
            );
        }
    }

    fn handle_connection_caught_up(&self, connection: &GeneralHAConnection) {
        if let Some(replication) = self.inner.auto_switch_replication.get() {
            DefaultHAService::handle_auto_switch_connection_caught_up(
                &replication.state,
                DefaultHAService::auto_switch_slave_broker_id(connection),
            );
        }
    }

    fn handle_connection_removed(&self, connection: &GeneralHAConnection) {
        if let Some(replication) = self.inner.auto_switch_replication.get() {
            self.handle_auto_switch_connection_removed(
                replication,
                DefaultHAService::auto_switch_slave_broker_id(connection),
            );
        }
    }

    pub(crate) fn handle_runtime_connection_caught_up(&self, connection: &HAConnectionRuntimeHandle) {
        if let Some(replication) = self.inner.auto_switch_replication.get() {
            DefaultHAService::handle_auto_switch_connection_caught_up(&replication.state, connection.slave_broker_id());
        }
    }

    fn handle_runtime_connection_removed(&self, connection: &HAConnectionRuntimeHandle) {
        if let Some(replication) = self.inner.auto_switch_replication.get() {
            self.handle_auto_switch_connection_removed(replication, connection.slave_broker_id());
        }
    }

    fn handle_auto_switch_connection_added(
        &self,
        replication: &AutoSwitchReplication,
        slave_broker_id: Option<i64>,
        slave_ack_offset: i64,
        last_transfer: LastTransfer,
    ) {
        let Some(slave_broker_id) = slave_broker_id else {
            return;
        };

        replication
            .state
            .record_caught_up(slave_broker_id, rocketmq_runtime::common::time_utils::current_millis());
        if slave_ack_offset >= 0 {
            self.handle_auto_switch_connection_ack(replication, Some(slave_broker_id), last_transfer, slave_ack_offset);
        }
    }

    /// Applies a replica acknowledgement like Java `AutoSwitchHAConnection#maybeExpandInSyncStateSet`.
    ///
    /// The replica caught up only when it acknowledged the master log end observed by the latest
    /// transfer; the catch-up time is that transfer time, or now when the replica reached the
    /// current log end. Only a caught-up replica may join the sync state set, and a changed
    /// proposal wakes the Broker to report it to the Controller.
    fn handle_auto_switch_connection_ack(
        &self,
        replication: &AutoSwitchReplication,
        slave_broker_id: Option<i64>,
        last_transfer: LastTransfer,
        slave_ack_offset: i64,
    ) {
        let Some(slave_broker_id) = slave_broker_id else {
            return;
        };

        if slave_ack_offset >= last_transfer.master_max_offset {
            let caught_up_at = if slave_ack_offset == self.inner.replica_store.get_max_phy_offset() {
                rocketmq_runtime::common::time_utils::current_millis()
            } else {
                last_transfer.transfer_time_ms
            };
            replication.state.record_caught_up(slave_broker_id, caught_up_at);
            let admission_offset = sync_state_set_admission_offset(&self.inner.replica_store);
            if replication
                .state
                .maybe_expand_sync_state_set(slave_broker_id, slave_ack_offset, admission_offset)
                .is_some()
            {
                replication.changes.publish();
            }
        }
        if replication.state.local_sync_state_set().contains(&slave_broker_id) {
            self.publish_auto_switch_confirm_offset(&replication.state);
        }
    }

    fn handle_auto_switch_connection_removed(&self, replication: &AutoSwitchReplication, slave_broker_id: Option<i64>) {
        if self.inner.replica_store.is_shutdown() {
            return;
        }

        let Some(slave_broker_id) = slave_broker_id else {
            return;
        };

        if replication.state.remove_replica(slave_broker_id) {
            self.publish_auto_switch_confirm_offset(&replication.state);
            replication.changes.publish();
        }
    }

    fn publish_auto_switch_confirm_offset(&self, replication: &AutoSwitchReplicationState) {
        let max_phy_offset = self.inner.replica_store.get_max_phy_offset();
        let current_confirm_offset = self.inner.replica_store.get_confirm_offset_directly();
        let runtime_info = self.runtime_info(max_phy_offset);
        let expected_sync_state_set_size = replication
            .tracked_sync_state_set_size()
            .unwrap_or_else(|| self.inner.replica_store.get_alive_replica_num_in_group().max(1) as usize);
        let confirm_offset = AutoSwitchHAService::compute_confirm_offset_from_runtime(
            current_confirm_offset,
            max_phy_offset,
            expected_sync_state_set_size,
            &runtime_info,
        );
        self.inner.replica_store.publish_confirm_offset(confirm_offset);
    }

    fn try_snapshot_connections(&self, master_put_where: i64) -> Vec<HAConnectionRuntimeSnapshot> {
        self.inner
            .connections
            .upgrade()
            .and_then(|connections| {
                connections.try_lock().ok().map(|connections| {
                    connections
                        .values()
                        .map(|connection| {
                            let slave_ack_offset = connection.get_slave_ack_offset();
                            HAConnectionRuntimeSnapshot {
                                addr: connection.remote_address(),
                                slave_ack_offset,
                                diff: master_put_where.saturating_sub(slave_ack_offset),
                                transferred_byte_in_second: connection.get_transferred_byte_in_second(),
                                transfer_from_where: connection.get_transfer_from_where(),
                                slave_broker_id: connection.slave_broker_id(),
                            }
                        })
                        .collect()
                })
            })
            .unwrap_or_default()
    }

    fn runtime_info(&self, master_put_where: i64) -> HARuntimeInfo {
        let connection_info = self
            .try_snapshot_connections(master_put_where)
            .into_iter()
            .map(|connection| HAConnectionRuntimeInfo {
                addr: connection.addr,
                slave_ack_offset: connection.slave_ack_offset.max(0) as u64,
                diff: connection.diff,
                in_sync: connection.slave_ack_offset >= master_put_where,
                transferred_byte_in_second: connection.transferred_byte_in_second.max(0) as u64,
                transfer_from_where: connection.transfer_from_where.max(0) as u64,
            })
            .collect::<Vec<_>>();
        HARuntimeInfo {
            master: self.inner.replica_store.message_store_config_ref().broker_role != BrokerRole::Slave,
            master_commit_log_max_offset: master_put_where.max(0) as u64,
            in_sync_slave_nums: connection_info.iter().filter(|connection| connection.in_sync).count() as i32,
            pending_group_transfer_request_count: 0,
            pending_group_transfer_oldest_wait_millis: 0,
            group_transfer_ack_notify_count: 0,
            ha_connection_info: connection_info,
            ha_client_runtime_info: HAClientRuntimeInfo::default(),
        }
    }
}

pub struct DefaultHAService {
    runtime_scope: crate::runtime::StoreRuntimeScope,
    connection_count: Arc<AtomicU32>,
    connections: Arc<Mutex<HashMap<HAConnectionId, GeneralHAConnection>>>,
    connection_context: DefaultHAConnectionContext,
    accept_socket_service: Option<AcceptSocketService>,
    replica_store: HAReplicaStoreHandle,
    wait_notify_object: Arc<Notify>,
    replication_progress: Arc<ReplicationProgress>,
    group_transfer_service: Option<Arc<GroupTransferService>>,
    ha_client: Option<GeneralHAClient>,
    ha_connection_state_notification_service: Option<Arc<HAConnectionStateNotificationService>>,
    ha_transfer_metrics: Arc<HaTransferMetrics>,
}

impl DefaultHAService {
    pub(crate) fn new(replica_store: HAReplicaStoreHandle, runtime_scope: crate::runtime::StoreRuntimeScope) -> Self {
        Self::new_with_store_metrics(
            replica_store,
            runtime_scope,
            rocketmq_observability::metrics::store::StoreMetricsRecorder::noop(),
        )
    }

    pub(crate) fn new_with_store_metrics(
        replica_store: HAReplicaStoreHandle,
        runtime_scope: crate::runtime::StoreRuntimeScope,
        store_metrics: rocketmq_observability::metrics::store::StoreMetricsRecorder,
    ) -> Self {
        let connection_count = Arc::new(AtomicU32::new(0));
        let connections = Arc::new(Mutex::new(HashMap::new()));
        let wait_notify_object = Arc::new(Notify::new());
        let replication_progress = Arc::new(ReplicationProgress::default());
        #[cfg(feature = "observability")]
        let ha_transfer_metrics = Arc::new(HaTransferMetrics::with_store_metrics(store_metrics));
        #[cfg(not(feature = "observability"))]
        let ha_transfer_metrics = Arc::new(HaTransferMetrics::default());
        #[cfg(not(feature = "observability"))]
        let _ = store_metrics;
        let connection_context = DefaultHAConnectionContext::new(
            connection_count.clone(),
            &connections,
            replica_store.clone(),
            wait_notify_object.clone(),
            replication_progress.clone(),
            ha_transfer_metrics.clone(),
        );
        DefaultHAService {
            runtime_scope,
            connection_count,
            connections,
            connection_context,
            accept_socket_service: None,
            replica_store,
            wait_notify_object,
            replication_progress,
            group_transfer_service: None,
            ha_client: None,
            ha_connection_state_notification_service: None,
            ha_transfer_metrics,
        }
    }

    pub(crate) fn connection_context(&self) -> DefaultHAConnectionContext {
        self.connection_context.clone()
    }

    pub(crate) fn replica_store(&self) -> &HAReplicaStoreHandle {
        &self.replica_store
    }

    pub(crate) fn runtime_scope(&self) -> &crate::runtime::StoreRuntimeScope {
        &self.runtime_scope
    }

    pub fn ha_transfer_metrics(&self) -> Arc<HaTransferMetrics> {
        self.ha_transfer_metrics.clone()
    }

    pub(crate) fn group_transfer_runtime_info(&self) -> GroupTransferRuntimeInfo {
        self.group_transfer_service
            .as_ref()
            .map_or_else(GroupTransferRuntimeInfo::default, |service| service.runtime_info())
    }

    pub(crate) fn ensure_ha_client(&mut self) -> Result<bool, HAError> {
        if self.ha_client.is_some() {
            return Ok(false);
        }

        let client = self
            .create_default_ha_client()
            .map_err(|source| HAError::operation("create default HA client", source))?;
        self.ha_client = Some(GeneralHAClient::new_with_default_ha_client(client));
        Ok(true)
    }

    pub(crate) fn create_default_ha_client(&self) -> Result<DefaultHAClient, HAClientError> {
        DefaultHAClient::new(self.replica_store.clone(), self.runtime_scope.clone())
    }

    pub(crate) fn set_ha_client_reported_broker_id(&self, broker_id: Option<i64>) {
        if let Some(client) = &self.ha_client {
            client.set_reported_broker_id(broker_id);
        }
    }

    pub(crate) fn set_general_ha_client(&mut self, ha_client: GeneralHAClient) {
        self.ha_client = Some(ha_client);
    }

    pub async fn notify_transfer_some(&self, offset: i64) {
        self.connection_context.notify_transfer_some(offset).await;
    }

    pub(crate) fn init(
        &mut self,
        service_reference: GeneralHAServiceReference,
        auto_switch_replication: Option<AutoSwitchReplication>,
    ) -> Result<(), HAError> {
        // Initialize the DefaultHAService with the provided message store.
        let config = self.replica_store.message_store_config();
        let is_auto_switch = auto_switch_replication.is_some();
        if let Some(replication) = auto_switch_replication {
            self.connection_context.install_auto_switch_replication(replication)?;
        }

        let group_transfer_service = Arc::new(GroupTransferService::try_new(
            service_reference.clone(),
            crate::runtime::task_group(&self.runtime_scope, "rocketmq-store.ha.group-transfer"),
        )?);
        self.connection_context
            .install_group_transfer_service(&group_transfer_service)?;
        self.group_transfer_service = Some(group_transfer_service);

        if config.broker_role == BrokerRole::Slave && !is_auto_switch {
            self.ensure_ha_client()?;
        }

        let state_notification_service = Arc::new(HAConnectionStateNotificationService::new(
            service_reference,
            Arc::clone(&config),
            crate::runtime::task_group(&self.runtime_scope, "rocketmq-store.ha.connection-state-notification"),
        ));
        self.connection_context
            .install_state_notification_service(&state_notification_service)?;
        self.ha_connection_state_notification_service = Some(state_notification_service);

        self.accept_socket_service = Some(AcceptSocketService::new(
            self.runtime_scope.clone(),
            self.replica_store.message_store_config(),
            self.connection_context.clone(),
            is_auto_switch,
        ));
        Ok(())
    }

    pub async fn add_connection(&self, connection: GeneralHAConnection) {
        self.connection_context.add_connection(connection).await;
    }

    pub async fn destroy_connections(&self) {
        let connections = {
            let mut connections = self.connections.lock().await;
            connections
                .drain()
                .map(|(_, connection)| connection)
                .collect::<Vec<_>>()
        };
        for mut connection in connections {
            if timeout(Duration::from_secs(3), connection.shutdown()).await.is_err() {
                warn!("Timed out shutting down an HA connection");
            }
        }
    }

    pub(crate) fn try_snapshot_connections(&self, master_put_where: i64) -> Vec<HAConnectionRuntimeSnapshot> {
        self.connection_context.try_snapshot_connections(master_put_where)
    }

    pub(crate) fn handle_connection_ack(&self, connection: &GeneralHAConnection, slave_ack_offset: i64) {
        self.connection_context
            .handle_connection_ack(connection, slave_ack_offset);
    }

    pub(crate) fn handle_connection_caught_up(&self, connection: &GeneralHAConnection) {
        self.connection_context.handle_connection_caught_up(connection);
    }

    pub(crate) fn handle_connection_removed(&self, connection: &GeneralHAConnection) {
        self.connection_context.handle_connection_removed(connection);
    }

    fn handle_auto_switch_connection_caught_up(replication: &AutoSwitchReplicationState, slave_broker_id: Option<i64>) {
        if let Some(slave_broker_id) = slave_broker_id {
            replication.record_caught_up(slave_broker_id, rocketmq_runtime::common::time_utils::current_millis());
        }
    }

    fn auto_switch_slave_broker_id(connection: &GeneralHAConnection) -> Option<i64> {
        connection
            .is_auto_switch()
            .then(|| connection.slave_broker_id())
            .flatten()
    }
}

impl HAService for DefaultHAService {
    async fn start(&self) -> Result<(), StoreError> {
        let not_initialized = || {
            StoreError::new(&rocketmq_error::STORAGE_LIFECYCLE_NOT_STARTED, StoreOperation::Start)
                .in_component(StoreComponent::HighAvailability)
        };
        self.accept_socket_service
            .as_ref()
            .ok_or_else(not_initialized)?
            .start()
            .await
            .map_err(StoreError::from)?;
        self.group_transfer_service
            .as_ref()
            .ok_or_else(not_initialized)?
            .start()
            .await
            .map_err(StoreError::from)?;
        self.ha_connection_state_notification_service
            .as_ref()
            .ok_or_else(not_initialized)?
            .start()
            .await
            .map_err(StoreError::from)?;
        if let Some(ref ha_client) = self.ha_client {
            ha_client.start().await;
        }
        Ok(())
    }

    async fn shutdown(&self) {
        info!("Shutting down DefaultHAService");

        if let Some(ref ha_client) = self.ha_client {
            if timeout(Duration::from_secs(3), ha_client.shutdown()).await.is_err() {
                warn!("Timed out shutting down HA client");
            }
        }

        if let Some(ref accept_socket_service) = self.accept_socket_service {
            if timeout(Duration::from_secs(3), accept_socket_service.shutdown())
                .await
                .is_err()
            {
                warn!("Timed out shutting down HA accept socket service");
            }
        }
        if timeout(Duration::from_secs(3), self.destroy_connections())
            .await
            .is_err()
        {
            warn!("Timed out destroying HA connections");
        }

        // The services bound their own wait and abort a loop still running at
        // the deadline, so no outer timeout drops a shutdown half-way.
        if let Some(ref group_transfer_service) = self.group_transfer_service {
            group_transfer_service
                .shutdown_until(ShutdownDeadline::after(Duration::from_secs(3)))
                .await;
        }

        if let Some(ref ha_connection_state_notification_service) = self.ha_connection_state_notification_service {
            ha_connection_state_notification_service
                .shutdown_until(ShutdownDeadline::after(Duration::from_secs(3)))
                .await;
        }
    }

    fn epoch_log(&self) -> EpochLog {
        EpochLog::default()
    }

    async fn join_master(&self, _master: &EpochLog, _master_end: i64) -> Result<(), StoreError> {
        Ok(())
    }

    async fn change_to_master(&self, _master_epoch: i32) -> Result<bool, StoreError> {
        Ok(false)
    }

    async fn change_to_master_when_last_role_is_master(&self, _master_epoch: i32) -> Result<bool, StoreError> {
        Ok(false)
    }

    async fn change_to_slave(
        &self,
        _new_master_addr: &str,
        _new_master_epoch: i32,
        _slave_id: Option<i64>,
    ) -> Result<bool, StoreError> {
        Ok(false)
    }

    async fn change_to_slave_when_master_not_change(
        &self,
        _new_master_addr: &str,
        _new_master_epoch: i32,
    ) -> Result<bool, StoreError> {
        Ok(false)
    }

    async fn update_master_address(&self, new_addr: &str) {
        if let Some(ref ha_client) = self.ha_client {
            ha_client.update_master_address(new_addr).await;
        } else {
            error!("No HAClient initialized to update master address");
        }
    }

    async fn update_ha_master_address(&self, new_addr: &str) {
        if let Some(ref ha_client) = self.ha_client {
            ha_client.update_ha_master_address(new_addr).await;
        } else {
            error!("No HAClient initialized to update HA master address");
        }
    }

    fn in_sync_replicas_nums(&self, master_put_where: i64) -> i32 {
        1 + self
            .try_snapshot_connections(master_put_where)
            .into_iter()
            .filter(|connection| connection.slave_ack_offset >= master_put_where)
            .count() as i32
    }

    fn get_connection_count(&self) -> &AtomicU32 {
        self.connection_count.as_ref()
    }

    async fn put_request(&self, request: GroupCommitRequest) {
        if let Some(ref group_transfer_service) = self.group_transfer_service {
            group_transfer_service.put_request(request).await;
        } else {
            error!("No GroupTransferService initialized to put request");
        }
    }

    fn notify_transfer_progress(&self) {
        if let Some(group_transfer_service) = &self.group_transfer_service {
            group_transfer_service.notify_transfer_progress();
        }
    }

    async fn put_group_connection_state_request(&self, request: HAConnectionStateNotificationRequest) {
        if let Some(ref ha_connection_state_notification_service) = self.ha_connection_state_notification_service {
            ha_connection_state_notification_service.set_request(request).await;
        } else {
            error!("No HAConnectionStateNotificationService initialized to put state request");
        }
    }

    async fn snapshot_acked_replicas(&self) -> Vec<HAAckedReplicaSnapshot> {
        let connections = self.connections.lock().await;
        connections
            .values()
            .map(|connection| HAAckedReplicaSnapshot {
                slave_broker_id: connection.slave_broker_id(),
                slave_ack_offset: connection.get_slave_ack_offset(),
            })
            .collect()
    }

    async fn connection_state(&self, remote_addr: &str) -> Option<HAConnectionState> {
        let connection_runtime = {
            let connections = self.connections.lock().await;
            connections
                .values()
                .find(|connection| connection.remote_address() == remote_addr)
                .map(GeneralHAConnection::runtime_handle)
        };
        match connection_runtime {
            Some(connection) => Some(connection.current_state().await),
            None => None,
        }
    }

    fn get_ha_client(&self) -> Option<&GeneralHAClient> {
        self.ha_client.as_ref()
    }

    fn get_push_to_slave_max_offset(&self) -> i64 {
        self.replication_progress.max_ack_offset()
    }

    fn get_runtime_info(&self, master_put_where: i64) -> HARuntimeInfo {
        let mut runtime_info = self.connection_context.runtime_info(master_put_where);

        if let Some(ha_client) = &self.ha_client {
            runtime_info.ha_client_runtime_info = HAClientRuntimeInfo {
                master_addr: ha_client.get_ha_master_address(),
                transferred_byte_in_second: ha_client.get_transferred_byte_in_second().max(0) as u64,
                max_offset: self.replica_store.get_max_phy_offset().max(0) as u64,
                last_read_timestamp: ha_client.get_last_read_timestamp().max(0) as u64,
                last_write_timestamp: ha_client.get_last_write_timestamp().max(0) as u64,
                master_flush_offset: self.replica_store.get_master_flushed_offset().max(0) as u64,
                is_activated: ha_client.get_current_state().is_active(),
            };
        }

        if let Some(group_transfer_service) = &self.group_transfer_service {
            let group_transfer_runtime_info = group_transfer_service.runtime_info();
            runtime_info.pending_group_transfer_request_count = group_transfer_runtime_info.pending_request_count;
            runtime_info.pending_group_transfer_oldest_wait_millis =
                group_transfer_runtime_info.pending_request_oldest_wait_millis;
            runtime_info.group_transfer_ack_notify_count = group_transfer_runtime_info.ack_notify_count;
        }

        runtime_info
    }

    fn get_wait_notify_object(&self) -> &Notify {
        self.wait_notify_object.as_ref()
    }

    async fn is_slave_ok(&self, master_put_where: i64) -> bool {
        !self.connections.lock().await.is_empty()
            && (master_put_where - self.replication_progress.max_ack_offset())
                < (self.replica_store.message_store_config_ref().ha_max_gap_not_in_sync as i64)
    }
}

struct AcceptSocketService {
    runtime_scope: crate::runtime::StoreRuntimeScope,
    socket_address_listen: SocketAddr,
    message_store_config: Arc<MessageStoreConfig>,
    is_auto_switch: bool,
    shutdown_token: Mutex<CancellationToken>,
    connection_context: DefaultHAConnectionContext,
    worker_group: Arc<Mutex<Option<rocketmq_runtime::TaskGroup>>>,
}

impl AcceptSocketService {
    pub fn new(
        runtime_scope: crate::runtime::StoreRuntimeScope,
        message_store_config: Arc<MessageStoreConfig>,
        connection_context: DefaultHAConnectionContext,
        is_auto_switch: bool,
    ) -> Self {
        let ha_listen_port = message_store_config.ha_listen_port;
        let socket_address_listen = SocketAddr::new(message_store_config.ha_listen_address, ha_listen_port as u16);
        AcceptSocketService {
            runtime_scope,
            socket_address_listen,
            message_store_config,
            is_auto_switch,
            shutdown_token: Mutex::new(CancellationToken::new()),
            connection_context,
            worker_group: Arc::new(Mutex::new(None)),
        }
    }

    async fn build_connection(
        runtime_scope: crate::runtime::StoreRuntimeScope,
        connection_context: DefaultHAConnectionContext,
        message_store_config: Arc<MessageStoreConfig>,
        stream: TcpStream,
        addr: SocketAddr,
        is_auto_switch: bool,
    ) -> Result<GeneralHAConnection, crate::ha::HAError> {
        let default_connection =
            DefaultHAConnection::new(runtime_scope, connection_context, stream, message_store_config, addr).await?;
        let general_connection = if is_auto_switch {
            GeneralHAConnection::AutoSwitch(AutoSwitchHAConnection::new(default_connection))
        } else {
            GeneralHAConnection::Default(default_connection)
        };
        Ok(general_connection)
    }

    pub async fn start(&self) -> Result<(), HAError> {
        let mut worker_group_guard = self.worker_group.lock().await;
        if worker_group_guard.is_some() {
            warn!("AcceptSocketService is already started");
            return Ok(());
        }

        let listener = TcpListener::bind(self.socket_address_listen)
            .await
            .map_err(HAError::StartIo)?;
        let shutdown_token = CancellationToken::new();
        *self.shutdown_token.lock().await = shutdown_token.clone();
        let is_auto_switch = self.is_auto_switch;
        let message_store_config = self.message_store_config.clone();
        let connection_context = self.connection_context.clone();
        let runtime_scope = self.runtime_scope.clone();
        let worker_group = crate::runtime::task_group(&runtime_scope, "rocketmq-store.ha.accept");
        worker_group
            .spawn_service("ha-accept-socket-service", async move {
                let message_store_config = message_store_config;
                let connection_context = connection_context;
                loop {
                    select! {
                        _ = shutdown_token.cancelled() => {
                            info!("AcceptSocketService is shutting down");
                            break;
                        }
                    // Accept new connections
                        accept_result = listener.accept() => {
                            match accept_result {
                                Ok((stream, addr)) => {
                                    info!("HAService received a new connection");
                                    match AcceptSocketService::build_connection(
                                        runtime_scope.clone(),
                                        connection_context.clone(),
                                        message_store_config.clone(),
                                        stream,
                                        addr,
                                        is_auto_switch,
                                    )
                                    .await
                                    {
                                        Ok(mut general_conn) => {
                                            if general_conn.start().await.is_err() {
                                                error!(source_present = true, "HAService connection did not start");
                                            } else {
                                                info!("HAService accepted a new connection");
                                                connection_context.add_connection(general_conn).await;
                                            }
                                        }
                                        Err(_error) => {
                                            error!(source_present = true, "HAService connection creation failed");
                                        }
                                    }
                                }
                                Err(_error) => {
                                    error!(source_present = true, "HAService connection accept failed");
                                    // Add a small delay to prevent busy-waiting on persistent errors
                                    sleep(Duration::from_millis(100)).await;
                                }
                            }
                        }
                    }
                }
            })
            .map_err(|source| HAError::operation("join HA shutdown task", source))?;
        *worker_group_guard = Some(worker_group);
        Ok(())
    }

    pub async fn shutdown(&self) {
        info!("Shutting down AcceptSocketService");
        self.shutdown_token.lock().await.cancel();
        let worker_group = self.worker_group.lock().await.take();
        if let Some(worker_group) = worker_group {
            let report = worker_group.shutdown(Duration::from_secs(3)).await;
            if crate::runtime::shutdown_report_result("AcceptSocketService", report).is_err() {
                warn!(source_present = true, "AcceptSocketService failed during shutdown");
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;
    use std::error::Error;
    use std::path::Path;
    use std::sync::atomic::Ordering;

    use rocketmq_runtime::common::time_utils::current_millis;
    use tokio::io::AsyncWriteExt;

    use super::*;
    use crate::base::message_store_engine::MessageStoreEngine;
    use crate::ha::auto_switch::auto_switch_ha_service::AutoSwitchHAService;
    use crate::ha::general_ha_service::GeneralHAService;
    use crate::ha::test_support::new_test_message_store;
    use crate::message_store::local_file_message_store::LocalFileMessageStore;

    #[test]
    fn connection_registry_source_contract_uses_unique_owners() {
        let production = include_str!("default_ha_service.rs")
            .split("#[cfg(test)]")
            .next()
            .expect("production source");
        let connection_production = include_str!("default_ha_connection.rs")
            .split("#[cfg(test)]")
            .next()
            .expect("connection production source");

        assert!(production.contains("HashMap<HAConnectionId, GeneralHAConnection>"));
        assert!(production.contains("connection_context: DefaultHAConnectionContext"));
        assert!(production.contains("connections: Weak<Mutex<HashMap<HAConnectionId, GeneralHAConnection>>>"));
        assert!(production.contains("group_transfer_service: OnceLock<Weak<GroupTransferService>>"));
        assert!(production.contains("state_notification_service: OnceLock<Weak<HAConnectionStateNotificationService>>"));
        assert!(!production.contains("ArcMut<GeneralHAConnection>"));
        assert!(!production.contains("ArcMut::new(general_connection)"));
        assert!(!production.contains("default_ha_service: ArcMut<DefaultHAService>"));
        assert!(!connection_production.contains("ArcMut"));
        assert!(!connection_production.contains("DefaultHAService"));
    }

    #[test]
    fn connection_context_does_not_retain_registry_owner() {
        let temp_root =
            std::env::temp_dir().join(format!("rocketmq-rust-default-ha-runtime-context-{}", current_millis()));
        let store = new_test_message_store(&temp_root, false);
        let service = new_default_ha_service(&store);
        let context = service.connection_context();

        assert!(context.inner.connections.upgrade().is_some());
        drop(service);
        assert!(context.inner.connections.upgrade().is_none());

        let _ = std::fs::remove_dir_all(temp_root);
    }

    fn new_default_ha_service(store: &LocalFileMessageStore) -> DefaultHAService {
        DefaultHAService::new(
            store.ha_replica_store_handle(),
            crate::runtime::test_scope("default-ha-service-test"),
        )
    }

    fn new_auto_switch_service(root: &Path) -> GeneralHAService {
        let store = new_test_message_store(root, true);
        let mut service =
            GeneralHAService::new_with_auto_switch_ha_service(AutoSwitchHAService::new(new_default_ha_service(&store)));
        service.init().expect("init auto switch ha service");
        service
    }

    async fn new_server_stream() -> (TcpStream, SocketAddr, TcpStream) {
        let listener = TcpListener::bind(("127.0.0.1", 0))
            .await
            .expect("bind loopback listener");
        let listen_addr = listener.local_addr().expect("listener local addr");
        let client = TcpStream::connect(listen_addr).await.expect("connect loopback client");
        let (server_stream, remote_addr) = listener.accept().await.expect("accept loopback client");
        (server_stream, remote_addr, client)
    }

    #[tokio::test]
    async fn start_without_init_returns_error() {
        let temp_root = std::env::temp_dir().join(format!("rocketmq-rust-default-ha-no-init-{}", current_millis()));
        let store = new_test_message_store(&temp_root, false);
        let service = new_default_ha_service(&store);

        let error = service.start().await.expect_err("start should fail before init");

        assert_eq!(error.descriptor(), &rocketmq_error::STORAGE_LIFECYCLE_NOT_STARTED);
        assert_eq!(error.operation(), StoreOperation::Start);
        assert_eq!(error.component(), StoreComponent::HighAvailability);
        assert!(error.source().is_none());
        let _ = std::fs::remove_dir_all(temp_root);
    }

    #[test]
    fn default_ha_service_exposes_shared_transfer_metrics() {
        let temp_root = std::env::temp_dir().join(format!("rocketmq-rust-default-ha-metrics-{}", current_millis()));
        let store = new_test_message_store(&temp_root, false);
        let service = new_default_ha_service(&store);
        let metrics = service.ha_transfer_metrics();

        metrics.record_fallback(
            crate::ha::transfer_engine::TransferEngineKind::IoUring,
            crate::ha::transfer_engine::TransferEngineKind::Vectored,
            "io_uring unavailable",
        );

        assert_eq!(service.ha_transfer_metrics().snapshot().fallback_total, 1);
        let _ = std::fs::remove_dir_all(temp_root);
    }

    #[tokio::test]
    async fn append_progress_wakes_registered_connection_writer() {
        let temp_root = std::env::temp_dir().join(format!("rocketmq-rust-default-ha-append-wake-{}", current_millis()));
        let store = new_test_message_store(&temp_root, false);
        let service = new_default_ha_service(&store);
        let notifier = service.connection_context.append_notifier();
        let notified = notifier.notified();
        tokio::pin!(notified);
        let _ = notified.as_mut().enable();

        service.connection_context.notify_append_progress();

        tokio::time::timeout(Duration::from_millis(100), &mut notified)
            .await
            .expect("append notification");
        let _ = std::fs::remove_dir_all(temp_root);
    }

    #[tokio::test]
    async fn notify_transfer_some_counts_repeated_same_offset_acks() {
        let temp_root =
            std::env::temp_dir().join(format!("rocketmq-rust-default-ha-repeated-ack-{}", current_millis()));
        let store = new_test_message_store(&temp_root, false);
        let mut general_service = GeneralHAService::new_with_default_ha_service(new_default_ha_service(&store));
        general_service.init().expect("init default ha service");
        let service = general_service.default_service().expect("default ha service");

        service.notify_transfer_some(128).await;
        service.notify_transfer_some(128).await;

        let runtime_info = service.get_runtime_info(128);
        let snapshot = service.get_push_to_slave_max_offset();
        assert_eq!(runtime_info.group_transfer_ack_notify_count, 2);

        service.notify_transfer_some(256).await;
        service.notify_transfer_some(192).await;
        assert_eq!(snapshot, 128);
        assert_eq!(service.get_push_to_slave_max_offset(), 256);
        let _ = std::fs::remove_dir_all(temp_root);
    }

    #[tokio::test]
    async fn accept_socket_service_shutdown_joins_worker() {
        let temp_root = std::env::temp_dir().join(format!("rocketmq-rust-default-ha-shutdown-{}", current_millis()));
        let store = new_test_message_store(&temp_root, true);
        let mut general_service =
            GeneralHAService::new_with_auto_switch_ha_service(AutoSwitchHAService::new(new_default_ha_service(&store)));
        general_service.init().expect("init auto switch ha service");
        let service = general_service
            .auto_switch_service()
            .expect("auto switch service")
            .default_delegate();

        let accept_service = service
            .accept_socket_service
            .as_ref()
            .expect("accept socket service should be initialized");

        accept_service.start().await.expect("start accept socket service");
        assert!(accept_service.worker_group.lock().await.is_some());

        accept_service.shutdown().await;

        assert!(accept_service.worker_group.lock().await.is_none());
        let _ = std::fs::remove_dir_all(temp_root);
    }

    #[test]
    fn init_uses_auto_switch_accept_socket_service_for_auto_switch_mode() {
        let temp_root = std::env::temp_dir().join(format!("rocketmq-rust-default-ha-init-{}", current_millis()));
        let store = new_test_message_store(&temp_root, true);
        let mut general_service =
            GeneralHAService::new_with_auto_switch_ha_service(AutoSwitchHAService::new(new_default_ha_service(&store)));
        general_service.init().expect("init auto switch ha service");
        let service = general_service
            .auto_switch_service()
            .expect("auto switch service")
            .default_delegate();

        assert!(
            service
                .accept_socket_service
                .as_ref()
                .expect("accept socket service")
                .is_auto_switch
        );

        let _ = std::fs::remove_dir_all(temp_root);
    }

    #[tokio::test]
    async fn build_connection_wraps_auto_switch_connections_when_enabled() {
        let temp_root = tempfile::tempdir().expect("create temp root dir");
        let store = new_test_message_store(temp_root.path(), true);
        let service = new_default_ha_service(&store);
        let (server_stream, remote_addr, _client) = new_server_stream().await;

        let mut connection = AcceptSocketService::build_connection(
            service.runtime_scope.clone(),
            service.connection_context(),
            service.replica_store().message_store_config(),
            server_stream,
            remote_addr,
            true,
        )
        .await
        .expect("build auto-switch connection");

        assert!(matches!(&connection, GeneralHAConnection::AutoSwitch(_)));
        assert!(connection.is_auto_switch());
        assert_eq!(connection.slave_broker_id(), None);
        let runtime_handle = connection.runtime_handle();
        assert_eq!(runtime_handle.remote_address(), remote_addr.to_string());
        assert_eq!(runtime_handle.slave_broker_id(), None);
        connection.set_slave_broker_id(Some(9));
        assert_eq!(connection.slave_broker_id(), Some(9));
        assert_eq!(runtime_handle.slave_broker_id(), Some(9));

        connection.shutdown().await;
    }

    #[tokio::test]
    async fn build_connection_uses_default_variant_when_auto_switch_is_disabled() {
        let temp_root = tempfile::tempdir().expect("create temp root dir");
        let store = new_test_message_store(temp_root.path(), false);
        let service = new_default_ha_service(&store);
        let (server_stream, remote_addr, _client) = new_server_stream().await;

        let mut connection = AcceptSocketService::build_connection(
            service.runtime_scope.clone(),
            service.connection_context(),
            service.replica_store().message_store_config(),
            server_stream,
            remote_addr,
            false,
        )
        .await
        .expect("build default connection");

        assert!(matches!(&connection, GeneralHAConnection::Default(_)));
        assert!(!connection.is_auto_switch());
        assert_eq!(connection.slave_broker_id(), None);
        let runtime_handle = connection.runtime_handle();
        assert_eq!(runtime_handle.remote_address(), remote_addr.to_string());
        assert_eq!(runtime_handle.slave_broker_id(), None);
        connection.set_slave_broker_id(Some(9));
        assert_eq!(connection.slave_broker_id(), None);
        assert_eq!(runtime_handle.slave_broker_id(), None);

        connection.shutdown().await;
    }

    #[tokio::test]
    async fn destroy_connections_does_not_hold_connection_table_lock_during_connection_shutdown() {
        let temp_root = std::env::temp_dir().join(format!("rocketmq-rust-default-ha-destroy-{}", current_millis()));
        let general_service = new_auto_switch_service(&temp_root);
        let auto_switch_service = general_service.auto_switch_service().expect("auto switch service");
        let service = auto_switch_service.default_delegate();
        auto_switch_service.sync_controller_sync_state_set(7, &HashSet::from([7_i64]));
        let (server_stream, remote_addr, _client) = new_server_stream().await;
        let mut connection = AcceptSocketService::build_connection(
            service.runtime_scope.clone(),
            service.connection_context(),
            service.replica_store().message_store_config(),
            server_stream,
            remote_addr,
            true,
        )
        .await
        .expect("build auto-switch connection");
        connection.start().await.expect("start connection");
        service.add_connection(connection).await;

        tokio::time::timeout(Duration::from_secs(3), service.destroy_connections())
            .await
            .expect("destroy_connections should not deadlock on connection table lock");

        assert_eq!(service.get_connection_count().load(Ordering::SeqCst), 0);
        let _ = std::fs::remove_dir_all(temp_root);
    }

    #[tokio::test]
    async fn connection_ack_callback_expands_auto_switch_sync_state_set() {
        let temp_root =
            std::env::temp_dir().join(format!("rocketmq-rust-default-ha-ack-callback-{}", current_millis()));
        let general_service = new_auto_switch_service(&temp_root);
        let auto_switch_service = general_service.auto_switch_service().expect("auto switch service");
        let service = auto_switch_service.default_delegate();
        auto_switch_service.sync_controller_sync_state_set(7, &HashSet::from([7_i64]));

        let (server_stream, remote_addr, _client) = new_server_stream().await;
        let mut connection = AcceptSocketService::build_connection(
            service.runtime_scope.clone(),
            service.connection_context(),
            service.replica_store().message_store_config(),
            server_stream,
            remote_addr,
            true,
        )
        .await
        .expect("build auto-switch connection");
        connection.set_slave_broker_id(Some(9));

        service.handle_connection_ack(&connection, 4);

        assert_eq!(auto_switch_service.get_sync_state_set(), HashSet::from([7_i64, 9_i64]));
        assert!(auto_switch_service.is_synchronizing_sync_state_set());

        connection.shutdown().await;
        let _ = std::fs::remove_dir_all(temp_root);
    }

    #[tokio::test]
    async fn caught_up_replica_ack_publishes_sync_state_set_proposal() {
        let temp_root = tempfile::tempdir().expect("create temp root dir");
        let mut store = new_test_message_store(temp_root.path(), true);
        store.init().await.expect("init message store");
        store
            .get_commit_log_mut()
            .append_data(0, &[1, 2, 3, 4], 0, 4)
            .await
            .expect("append data");
        let mut general_service =
            GeneralHAService::new_with_auto_switch_ha_service(AutoSwitchHAService::new(new_default_ha_service(&store)));
        general_service.init().expect("init auto switch ha service");
        let auto_switch_service = general_service.auto_switch_service().expect("auto switch service");
        auto_switch_service.sync_controller_sync_state_set(7, &HashSet::from([7_i64]));
        assert!(auto_switch_service.change_to_master(1).await.expect("change to master"));
        let mut changes = general_service
            .subscribe_sync_state_set_changes()
            .expect("controller mode publishes sync state set changes");

        let service = auto_switch_service.default_delegate();
        let (server_stream, remote_addr, mut client) = new_server_stream().await;
        let mut connection = AcceptSocketService::build_connection(
            service.runtime_scope.clone(),
            service.connection_context(),
            service.replica_store().message_store_config(),
            server_stream,
            remote_addr,
            true,
        )
        .await
        .expect("build auto-switch connection");
        connection.start().await.expect("start connection");
        service.add_connection(connection).await;

        // A controller-mode replica reports its max offset followed by its Controller broker id.
        let mut report = 4_i64.to_be_bytes().to_vec();
        report.extend_from_slice(&9_i64.to_be_bytes());
        client.write_all(&report).await.expect("write replica offset report");

        tokio::time::timeout(Duration::from_secs(5), changes.changed())
            .await
            .expect("a caught-up replica should publish a sync state set proposal")
            .expect("the HA service should keep the publisher alive");
        assert_eq!(auto_switch_service.get_local_sync_state_set(), HashSet::from([7_i64]));
        assert_eq!(auto_switch_service.get_sync_state_set(), HashSet::from([7_i64, 9_i64]));
        assert!(auto_switch_service.is_synchronizing_sync_state_set());

        service.destroy_connections().await;
    }

    #[tokio::test]
    async fn closed_replica_socket_removes_its_connection() {
        let temp_root = tempfile::tempdir().expect("create temp root dir");
        let mut store = new_test_message_store(temp_root.path(), true);
        store.init().await.expect("init message store");
        store
            .get_commit_log_mut()
            .append_data(0, &[1, 2, 3, 4], 0, 4)
            .await
            .expect("append data");
        let mut general_service =
            GeneralHAService::new_with_auto_switch_ha_service(AutoSwitchHAService::new(new_default_ha_service(&store)));
        general_service.init().expect("init auto switch ha service");
        let auto_switch_service = general_service.auto_switch_service().expect("auto switch service");
        auto_switch_service.sync_controller_sync_state_set(7, &HashSet::from([7_i64]));
        assert!(auto_switch_service.change_to_master(1).await.expect("change to master"));
        let mut changes = general_service
            .subscribe_sync_state_set_changes()
            .expect("controller mode publishes sync state set changes");

        let service = auto_switch_service.default_delegate();
        let (server_stream, remote_addr, mut client) = new_server_stream().await;
        let mut connection = AcceptSocketService::build_connection(
            service.runtime_scope.clone(),
            service.connection_context(),
            service.replica_store().message_store_config(),
            server_stream,
            remote_addr,
            true,
        )
        .await
        .expect("build auto-switch connection");
        connection.start().await.expect("start connection");
        service.add_connection(connection).await;
        let mut report = 4_i64.to_be_bytes().to_vec();
        report.extend_from_slice(&9_i64.to_be_bytes());
        client.write_all(&report).await.expect("write replica offset report");
        // The proposal to add the replica proves that its acknowledgement was read.
        tokio::time::timeout(Duration::from_secs(5), changes.changed())
            .await
            .expect("a caught-up replica should publish a sync state set proposal")
            .expect("the HA service should keep the publisher alive");
        changes.mark_unchanged();
        assert_eq!(service.get_connection_count().load(Ordering::SeqCst), 1);

        drop(client);

        tokio::time::timeout(Duration::from_secs(5), changes.changed())
            .await
            .expect("a closed replica socket should remove its connection")
            .expect("the HA service should keep the publisher alive");
        assert!(service.connections.lock().await.is_empty());
        assert_eq!(service.get_connection_count().load(Ordering::SeqCst), 0);
        assert_eq!(auto_switch_service.get_sync_state_set(), HashSet::from([7_i64]));
    }

    #[tokio::test]
    async fn lagging_replica_ack_does_not_count_as_caught_up() {
        let temp_root = tempfile::tempdir().expect("create temp root dir");
        let general_service = new_auto_switch_service(temp_root.path());
        let auto_switch_service = general_service.auto_switch_service().expect("auto switch service");
        let service = auto_switch_service.default_delegate();
        auto_switch_service.sync_controller_sync_state_set(7, &HashSet::from([7_i64, 9_i64]));

        let (server_stream, remote_addr, _client) = new_server_stream().await;
        let mut connection = AcceptSocketService::build_connection(
            service.runtime_scope.clone(),
            service.connection_context(),
            service.replica_store().message_store_config(),
            server_stream,
            remote_addr,
            true,
        )
        .await
        .expect("build auto-switch connection");
        connection.set_slave_broker_id(Some(9));
        connection.runtime_handle().record_transfer(128, current_millis());

        service.handle_connection_ack(&connection, 64);
        assert_eq!(
            auto_switch_service.maybe_shrink_sync_state_set(),
            HashSet::from([7_i64])
        );

        service.handle_connection_ack(&connection, 128);
        assert_eq!(
            auto_switch_service.maybe_shrink_sync_state_set(),
            HashSet::from([7_i64, 9_i64])
        );
        assert!(!auto_switch_service.is_synchronizing_sync_state_set());

        connection.shutdown().await;
    }

    #[tokio::test]
    async fn connection_caught_up_callback_keeps_sync_state_member_alive() {
        let temp_root = std::env::temp_dir().join(format!("rocketmq-rust-default-ha-caught-up-{}", current_millis()));
        let general_service = new_auto_switch_service(&temp_root);
        let auto_switch_service = general_service.auto_switch_service().expect("auto switch service");
        let service = auto_switch_service.default_delegate();
        auto_switch_service.sync_controller_sync_state_set(7, &HashSet::from([7_i64, 9_i64]));

        let (server_stream, remote_addr, _client) = new_server_stream().await;
        let mut connection = AcceptSocketService::build_connection(
            service.runtime_scope.clone(),
            service.connection_context(),
            service.replica_store().message_store_config(),
            server_stream,
            remote_addr,
            true,
        )
        .await
        .expect("build auto-switch connection");
        connection.set_slave_broker_id(Some(9));

        service.handle_connection_caught_up(&connection);
        sleep(Duration::from_millis(2)).await;

        let shrunk = auto_switch_service.maybe_shrink_sync_state_set();
        assert_eq!(shrunk, HashSet::from([7_i64, 9_i64]));

        connection.shutdown().await;
        let _ = std::fs::remove_dir_all(temp_root);
    }

    #[tokio::test]
    async fn remove_connection_callback_proposes_the_shrink_to_the_controller() {
        let temp_root =
            std::env::temp_dir().join(format!("rocketmq-rust-default-ha-remove-callback-{}", current_millis()));
        let general_service = new_auto_switch_service(&temp_root);
        let auto_switch_service = general_service.auto_switch_service().expect("auto switch service");
        let service = auto_switch_service.default_delegate();
        auto_switch_service.sync_controller_sync_state_set(7, &HashSet::from([7_i64, 9_i64]));

        let (server_stream, remote_addr, _client) = new_server_stream().await;
        let mut connection = AcceptSocketService::build_connection(
            service.runtime_scope.clone(),
            service.connection_context(),
            service.replica_store().message_store_config(),
            server_stream,
            remote_addr,
            true,
        )
        .await
        .expect("build auto-switch connection");
        connection.set_slave_broker_id(Some(9));
        let mut changes = auto_switch_service.subscribe_sync_state_set_changes();

        service.handle_connection_removed(&connection);

        assert_eq!(auto_switch_service.get_sync_state_set(), HashSet::from([7_i64, 9_i64]));
        assert_eq!(
            auto_switch_service.local_sync_state_set_size(0),
            2,
            "the Controller can still elect the lost member, so what it may lack stays unconfirmed"
        );
        assert_eq!(
            auto_switch_service.maybe_shrink_sync_state_set(),
            HashSet::from([7_i64])
        );
        assert!(
            changes.has_changed().expect("publisher alive"),
            "a removed member must wake the Broker to report the shrink"
        );
        changes.mark_unchanged();
        service.handle_connection_removed(&connection);
        assert!(!changes.has_changed().expect("publisher alive"));

        connection.shutdown().await;
        let _ = std::fs::remove_dir_all(temp_root);
    }

    #[tokio::test]
    async fn in_sync_replicas_count_requires_slave_ack_to_reach_master_offset() {
        let temp_root = std::env::temp_dir().join(format!(
            "rocketmq-rust-default-ha-in-sync-replicas-{}",
            current_millis()
        ));
        let store = new_test_message_store(&temp_root, false);
        let service = new_default_ha_service(&store);
        let (server_stream, remote_addr, mut client) = new_server_stream().await;
        let mut connection = AcceptSocketService::build_connection(
            service.runtime_scope.clone(),
            service.connection_context(),
            service.replica_store().message_store_config(),
            server_stream,
            remote_addr,
            false,
        )
        .await
        .expect("build default connection");
        connection.start().await.expect("start connection");
        service.add_connection(connection).await;

        client
            .write_all(&64_i64.to_be_bytes())
            .await
            .expect("write slave ack offset");
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if service
                    .snapshot_acked_replicas()
                    .await
                    .first()
                    .is_some_and(|replica| replica.slave_ack_offset == 64)
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("connection should observe slave ack offset");

        let acked_replicas = service.snapshot_acked_replicas().await;
        assert_eq!(acked_replicas.len(), 1);
        assert_eq!(acked_replicas[0].slave_broker_id, None);
        assert_eq!(acked_replicas[0].slave_ack_offset, 64);
        assert_eq!(
            service.connection_state(&remote_addr.to_string()).await,
            Some(HAConnectionState::Transfer)
        );
        assert_eq!(service.connection_state("127.0.0.1:1").await, None);
        assert_eq!(service.in_sync_replicas_nums(64), 2);
        assert_eq!(service.in_sync_replicas_nums(65), 1);

        service.destroy_connections().await;
        let _ = std::fs::remove_dir_all(temp_root);
    }
}
