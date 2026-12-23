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

//! Canonical RouteInfoManager with immutable route snapshot publication
//!
//! Mutable DashMap tables form the write model. A single mutation gate protects
//! cross-table updates, then complete per-topic snapshots are atomically published.

use std::collections::HashMap;
use std::collections::HashSet;
use std::net::SocketAddr;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::sync::Arc;

use cheetah_string::CheetahString;
use futures::StreamExt;
use rocketmq_model::common::constant::PermName;
use rocketmq_model::common::mix_all;
use rocketmq_protocol::code::request_code::RequestCode;
use rocketmq_protocol::protocol::body::topic_info_wrapper::topic_config_wrapper::RegistrationQueueConfig;
use rocketmq_protocol::protocol::body::topic_info_wrapper::topic_config_wrapper::RouteRegistrationTopics;
#[cfg(test)]
use rocketmq_protocol::protocol::body::topic_info_wrapper::topic_config_wrapper::TopicConfigAndMappingSerializeWrapper;
use rocketmq_protocol::protocol::header::namesrv::broker_request::UnRegisterBrokerRequestHeader;
use rocketmq_protocol::protocol::header::namesrv::brokerid_change_request_header::NotifyMinBrokerIdChangeRequestHeader;
use rocketmq_protocol::protocol::namesrv::RegisterBrokerResult;
use rocketmq_protocol::protocol::remoting_command::RemotingCommand;
use rocketmq_protocol::protocol::remoting_command_defaults::RemotingCommandFactory;
use rocketmq_protocol::protocol::route::route_data_view::BrokerData;
use rocketmq_protocol::protocol::route::route_data_view::QueueData;
use rocketmq_protocol::protocol::route::topic_route_data::TopicRouteData;
use rocketmq_protocol::protocol::DataVersion;
use rocketmq_runtime::common::time_utils::current_millis;
use rocketmq_transport::api::SessionId;
use rocketmq_transport::api::SessionRegistry;
use tracing::debug;
use tracing::info;
use tracing::warn;

use crate::bootstrap::NameServerRuntimeHandle;
use crate::route::batch_unregistration_service::BatchUnregistrationService;
use crate::route::batch_unregistration_service::BrokerUnregistrationRequest;
use crate::route::error::RouteResult;
use crate::route::tables::BrokerAddrTable;
use crate::route::tables::BrokerLiveInfo;
use crate::route::tables::BrokerLiveTable;
use crate::route::tables::ClusterAddrTable;
use crate::route::tables::FilterServerTable;
use crate::route::tables::TopicQueueMappingInfoTable;
use crate::route::tables::TopicQueueTable;
use crate::route::topic_route_snapshot::RouteMutationCoordinator;
use crate::route::topic_route_snapshot::RouteMutationGuard;
use crate::route::topic_route_snapshot::TopicRouteView;
use crate::route::types::BrokerName;
use crate::route::types::BrokerSession;

use self::cooperative::TopicQueuePresence;
use self::cooperative::VerifiedTopicSets;
use crate::route::types::RemotingConnectionId;
use crate::route::types::TopicName;
use crate::route_info::broker_addr_info::BrokerAddrInfo;

mod cooperative;
mod management;

const DEFAULT_BROKER_CHANNEL_EXPIRED_TIME: u64 = 1000 * 60 * 2; // 2 minutes

/// Classification of a local published-route lookup for a topic.
#[derive(Clone, Debug, PartialEq)]
pub enum TopicRouteLookupStatus<T> {
    /// The requested topic has published route data.
    Found(T),
    /// The requested topic has no published route data.
    NotFound,
}

/// Canonical route manager with serialized mutations and immutable route snapshots
///
/// Key properties:
/// - Coherent reads: one atomic per-topic snapshot load
/// - Serialized writes: one mutation gate covers every route-visible source-table update
/// - One coordinator avoids redundant nested lock layers on write paths
/// - Compact strings: CheetahString avoids repeated temporary conversions
/// - Type-safe errors: [`RouteResult`] instead of `Option`
/// - Better modularity: Separate table modules for maintainability
///
/// ## Concurrency Model
///
/// This implementation separates the mutable write model from the immutable read model:
///
/// 1. **Mutation gate**: All route-visible source-table mutations are serialized. This first
///    version intentionally accepts write contention to make cross-table publication provable.
///
/// 2. **Source tables**: DashMap tables retain the converged broker/topic/filter/mapping model
///    used by mutations and management queries.
///
/// 3. **Published snapshots**: Route lookups atomically load one complete topic snapshot and do
///    not revisit mutable source tables.
///
/// ### Lock Acquisition Strategy
///
/// - **Route-visible writes**: Acquire the single mutation gate.
/// - **Route reads**: Load one immutable snapshot without the mutation gate.
/// - **Management reads**: Hold the mutation gate while assembling source-table DTOs.
///
/// ### Deadlock Prevention
///
/// The mutation gate is the only coordinator for route-visible writes.
///
/// ## Performance Characteristics
///
/// - **Route read**: one ArcSwap load plus a response clone
/// - **Route write**: serialized source mutation plus rebuilding each affected topic
/// - **Tradeoff**: higher write contention and write amplification for coherent read semantics
pub struct RouteInfoManager {
    // Mutable source tables used by the write model and management queries.
    topic_queue_table: TopicQueueTable,
    broker_addr_table: BrokerAddrTable,
    cluster_addr_table: ClusterAddrTable,
    broker_live_table: BrokerLiveTable,
    filter_server_table: FilterServerTable,
    topic_queue_mapping_info_table: TopicQueueMappingInfoTable,
    verified_topic_sets: VerifiedTopicSets,
    route_mutations: RouteMutationCoordinator,
    observation_incarnation: uuid::Uuid,

    // Runtime and lifecycle components
    name_server_runtime_handle: NameServerRuntimeHandle,
    session_registry: Arc<SessionRegistry>,
    un_register_service: Arc<BatchUnregistrationService>,
    metrics: rocketmq_observability::metrics::namesrv::NameServerMetrics,
    expiry_safety_scan_interval: u64,
    last_expiry_safety_scan: AtomicU64,
    min_broker_notify_concurrency: usize,
    min_broker_notify_sequence: AtomicU64,
    min_broker_notify_versions: Arc<dashmap::DashMap<CheetahString, u64>>,

    #[cfg(test)]
    before_topic_cleanup_hook: parking_lot::Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
    #[cfg(test)]
    route_freshness_lookups: AtomicU64,
}

impl RouteInfoManager {
    /// Create a route manager with mutable source tables and snapshot publication.
    pub(crate) fn new(
        name_server_runtime_handle: NameServerRuntimeHandle,
        session_registry: Arc<SessionRegistry>,
        queue_capacity: usize,
        unregister_batch_size: usize,
        unregister_batch_time: std::time::Duration,
        expiry_index_mode: crate::config::ExpiryIndexMode,
        expiry_safety_scan_interval: u64,
        min_broker_notify_concurrency: usize,
        metrics: rocketmq_observability::metrics::namesrv::NameServerMetrics,
    ) -> Self {
        let un_register_service = Arc::new(BatchUnregistrationService::new(
            name_server_runtime_handle.clone(),
            queue_capacity,
            unregister_batch_size,
            unregister_batch_time,
            metrics.clone(),
        ));

        Self {
            // Initialize with estimated capacities based on typical cluster sizes
            topic_queue_table: TopicQueueTable::with_capacity(1024),
            broker_addr_table: BrokerAddrTable::with_capacity(128),
            cluster_addr_table: ClusterAddrTable::with_capacity(32),
            broker_live_table: BrokerLiveTable::with_capacity_and_expiry_index(256, expiry_index_mode),
            filter_server_table: FilterServerTable::with_capacity(128),
            topic_queue_mapping_info_table: TopicQueueMappingInfoTable::with_capacity(256),
            verified_topic_sets: VerifiedTopicSets::new(),
            route_mutations: RouteMutationCoordinator::with_metrics(metrics.clone()),
            observation_incarnation: uuid::Uuid::new_v4(),

            name_server_runtime_handle,
            session_registry,
            un_register_service,
            metrics,
            expiry_safety_scan_interval,
            last_expiry_safety_scan: AtomicU64::new(0),
            min_broker_notify_concurrency,
            min_broker_notify_sequence: AtomicU64::new(0),
            min_broker_notify_versions: Arc::new(dashmap::DashMap::new()),

            #[cfg(test)]
            before_topic_cleanup_hook: parking_lot::Mutex::new(None),
            #[cfg(test)]
            route_freshness_lookups: AtomicU64::new(0),
        }
    }

    #[cfg(test)]
    fn set_before_topic_cleanup_hook(&self, hook: Arc<dyn Fn() + Send + Sync>) {
        *self.before_topic_cleanup_hook.lock() = Some(hook);
    }

    #[cfg(test)]
    fn run_before_topic_cleanup_hook(&self) {
        let hook = self.before_topic_cleanup_hook.lock().clone();
        if let Some(hook) = hook {
            hook();
        }
    }

    /// Builds a complete route view from source tables while the mutation gate is held.
    fn build_topic_route_data(&self, topic: &str) -> Option<TopicRouteData> {
        let queue_datas = self
            .topic_queue_table
            .get_topic_queues(topic)
            .into_iter()
            .map(|(_, queue_data)| (*queue_data).clone())
            .collect::<Vec<_>>();
        if queue_datas.is_empty() {
            return None;
        }

        let broker_datas = queue_datas
            .iter()
            .map(|queue_data| {
                self.broker_addr_table
                    .get(queue_data.broker_name())
                    .map(|broker_data| (*broker_data).clone())
            })
            .collect::<Option<Vec<_>>>()?;

        let mut route_data = TopicRouteData {
            queue_datas,
            broker_datas,
            ..Default::default()
        };

        for broker_data in &route_data.broker_datas {
            for broker_addr in broker_data.broker_addrs().values() {
                let broker_addr_info = Arc::new(BrokerAddrInfo {
                    cluster_name: broker_data.cluster().into(),
                    broker_addr: broker_addr.clone(),
                });
                if let Some(filter_servers) = self.filter_server_table.get(&broker_addr_info) {
                    route_data
                        .filter_server_table
                        .insert(broker_addr.clone(), filter_servers);
                }
            }
        }

        route_data.topic_queue_mapping_by_broker = self.topic_queue_mapping_info_table.get_topic_mappings(topic);
        Some(route_data)
    }

    fn publish_topic_route_snapshots(
        &self,
        mutation: &RouteMutationGuard<'_>,
        affected_topics: impl IntoIterator<Item = TopicName>,
    ) {
        for topic in affected_topics {
            let rebuild_started = std::time::Instant::now();
            let route_data = self.build_topic_route_data(topic.as_str());
            let present = route_data.is_some();
            mutation.publish(topic, route_data);
            mutation.record_snapshot_rebuild(rebuild_started.elapsed(), present);
        }
    }

    #[cfg(test)]
    fn topic_route_snapshot_version(&self, topic: &str) -> Option<u64> {
        self.route_mutations.load(topic).map(|snapshot| snapshot.version)
    }

    /// Start the route manager
    pub fn start(&self) {
        if let Err(error) = self.try_start() {
            warn!("RouteInfoManager cannot start batch unregistration: {error}");
        }
    }

    pub(crate) fn try_start(&self) -> crate::NameServerResult<()> {
        info!("Starting RouteInfoManager with DashMap tables");
        self.un_register_service.start()
    }

    /// Find broker info by stable transport session identity.
    #[inline]
    fn find_broker_by_session_id(
        broker_live_table: &BrokerLiveTable,
        session_id: SessionId,
    ) -> Option<Arc<BrokerAddrInfo>> {
        broker_live_table.get_broker_info_by_session_id(session_id)
    }

    /// Find broker info and live state by remote socket address.
    fn find_broker_by_remote_addr(
        broker_live_table: &BrokerLiveTable,
        socket_addr: SocketAddr,
    ) -> Option<(Arc<BrokerAddrInfo>, Arc<BrokerLiveInfo>)> {
        broker_live_table.get_broker_info_by_remote_addr(socket_addr)
    }

    /// Looks up the broker by its transport session ID.
    ///
    /// If the manager can build an unregister request from the live entry,
    /// it submits the request with the expected channel ID and broker generation.
    /// For a remote socket address, use [`Self::connection_disconnected`].
    pub fn on_session_destroy(&self, session_id: SessionId) {
        let mut unregister_request = UnRegisterBrokerRequestHeader::default();
        let Some(broker_addr_info) = Self::find_broker_by_session_id(&self.broker_live_table, session_id) else {
            return;
        };
        let Some(live_info) = self.broker_live_table.get(&broker_addr_info) else {
            return;
        };
        let need_unregister =
            self.setup_unregister_request_from_live(&mut unregister_request, &broker_addr_info, &live_info);

        if need_unregister {
            let result = self.submit_unregister_broker_request_guarded(
                unregister_request.clone(),
                live_info.channel_id.clone(),
                live_info.generation(),
            );
            info!(
                "the broker's channel destroyed, submit the unregister request at once, broker info: {:?}, submit \
                 result: {}",
                unregister_request, result
            );
        }
    }

    /// Handle broker disconnection when only the remote socket address is available.
    pub fn connection_disconnected(&self, socket_addr: SocketAddr) {
        if let Some((broker_addr_info, live_info)) =
            Self::find_broker_by_remote_addr(&self.broker_live_table, socket_addr)
        {
            self.on_channel_destroy_by_addr_info_and_live(broker_addr_info, live_info);
        }
    }

    /// Shutdown the route manager
    pub async fn shutdown(&self) -> Option<rocketmq_runtime::ShutdownReport> {
        info!("Shutting down RouteInfoManager");
        self.un_register_service.shutdown().await
    }

    pub(crate) async fn shutdown_until(
        &self,
        deadline: rocketmq_runtime::ShutdownDeadline,
    ) -> Option<rocketmq_runtime::ShutdownReport> {
        self.un_register_service.shutdown_until(deadline).await
    }
}

// ============================================================================
// Broker Registration
// ============================================================================

/// What `update_broker_addr_table` decided about a registration.
enum BrokerAddrUpdate {
    Accepted {
        register_first: bool,
        min_broker_id_changed: bool,
        topology_changed: bool,
    },
    /// The address already registered for this broker id has a newer state version. Java
    /// answers this registration with an empty result.
    StaleStateVersion,
    /// A single-topic registration arrived before the broker's first full registration.
    /// Java's `registerBroker` returns null here and the request fails.
    SingleTopicBeforeFirstRegistration,
}

/// One decoded broker registration request.
pub(crate) struct BrokerRegistration {
    pub(crate) cluster_name: CheetahString,
    pub(crate) broker_addr: CheetahString,
    pub(crate) broker_name: CheetahString,
    pub(crate) broker_id: u64,
    pub(crate) ha_server_addr: CheetahString,
    pub(crate) zone_name: Option<CheetahString>,
    pub(crate) timeout_millis: Option<u64>,
    pub(crate) enable_acting_master: Option<bool>,
    pub(crate) topic_config_wrapper: RouteRegistrationTopics,
    pub(crate) filter_server_list: Vec<CheetahString>,
    pub(crate) broker_session: BrokerSession,
}

#[cfg(test)]
fn routing_topics_from_fixture(full: TopicConfigAndMappingSerializeWrapper) -> RouteRegistrationTopics {
    let topics = full.topic_config_serialize_wrapper;
    let mut routing = RouteRegistrationTopics {
        topic_queue_mapping_info_map: full.topic_queue_mapping_info_map,
        topic_queue_mapping_detail_map: full.topic_queue_mapping_detail_map,
        mapping_data_version: full.mapping_data_version,
        ..Default::default()
    };
    routing.topic_config_serialize_wrapper.data_version = topics.data_version;
    routing.topic_config_serialize_wrapper.topic_config_table = topics
        .topic_config_table
        .into_iter()
        .map(|(name, config)| (name, config.into()))
        .collect();
    routing
}

/// The table changes of one registration, made under the mutation gate.
enum BrokerRegistrationApplyResult {
    /// The registration was refused; `None` is Java's null result.
    Refused(Option<RegisterBrokerResult>),
    /// The tables were updated; the dirty topics still have to be published.
    Applied(AppliedRegistration),
}

/// Captures the recipients and their election version under the same gate that changed the broker.
struct MinBrokerIdNotice {
    broker_name: CheetahString,
    version: u64,
    recipients: Vec<CheetahString>,
    header: NotifyMinBrokerIdChangeRequestHeader,
}

fn deduplicate_unregistrations(mut requests: Vec<BrokerUnregistrationRequest>) -> Vec<BrokerUnregistrationRequest> {
    if requests.len() > 1 {
        let mut seen = HashSet::new();
        requests.retain(|request| {
            seen.insert((
                request.header.cluster_name.clone(),
                request.header.broker_addr.clone(),
                request.expected_channel_id.clone(),
                request.expected_generation,
            ))
        });
    }
    requests
}

/// The table changes of a batch of unregistrations; the affected topics still have to be published.
#[derive(Default)]
struct AppliedUnregistrations {
    affected_topics: HashSet<TopicName>,
    notices: Vec<MinBrokerIdNotice>,
    removals: Vec<BrokerUnregistration>,
}

struct BrokerUnregistration {
    header: UnRegisterBrokerRequestHeader,
    was_live: bool,
    status: UnregistrationStatus,
}

#[derive(PartialEq, Eq)]
enum UnregistrationStatus {
    Stale,
    UnknownBroker,
    Address,
    Broker,
    Cluster,
}

/// A log sink can block. Describe the outcome captured under the gate after releasing it.
fn log_unregistrations(removals: Vec<BrokerUnregistration>) {
    for removal in removals {
        let header = removal.header;
        if removal.status == UnregistrationStatus::Stale {
            debug!(broker_addr = %header.broker_addr, "ignore stale or duplicate channel-destroy event");
            continue;
        }
        let addr = BrokerAddrInfo::new(header.cluster_name, header.broker_addr);
        info!(
            "unregisterBroker, remove from brokerLiveTable {}, {}",
            if removal.was_live { "OK" } else { "Failed" },
            addr
        );
        if removal.status != UnregistrationStatus::UnknownBroker {
            info!(
                "unregisterBroker, remove addr from brokerAddrTable, broker={}, addr={}",
                header.broker_name, addr.broker_addr
            );
        }
        if matches!(
            removal.status,
            UnregistrationStatus::Broker | UnregistrationStatus::Cluster
        ) {
            info!(
                "unregisterBroker, remove name from brokerAddrTable OK, {}",
                header.broker_name
            );
        }
        if removal.status == UnregistrationStatus::Cluster {
            info!(
                "unregisterBroker, remove cluster from clusterAddrTable {}",
                addr.cluster_name
            );
        }
    }
}

struct AppliedRegistration {
    result: RegisterBrokerResult,
    dirty_topics: HashSet<TopicName>,
    notices: Vec<MinBrokerIdNotice>,
    cluster_name: CheetahString,
    broker_name: CheetahString,
    broker_addr: CheetahString,
    broker_id: u64,
    register_first: bool,
}

struct RegistrationQueueUpdate<'a> {
    full: bool,
    read_only: bool,
    republish_all: bool,
    presence: Option<&'a TopicQueuePresence>,
    fingerprint: Option<cooperative::TopicSetFingerprint>,
}

impl RouteInfoManager {
    /// Registers a broker and publishes the routes the registration changed.
    ///
    /// Returns `Ok(None)` when the registration is refused the way Java refuses it with a null
    /// result: a single-topic registration before the broker's first full registration. The
    /// caller answers it with `SYSTEM_ERROR`. A registration rejected for an older state version
    /// returns an empty result, as in Java.
    ///
    /// Request handlers use `register_broker_cooperatively`, which applies the same table
    /// changes; this synchronous form holds the gate throughout and serves tests.
    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn register_broker_session(
        &self,
        cluster_name: CheetahString,
        broker_addr: CheetahString,
        broker_name: CheetahString,
        broker_id: u64,
        ha_server_addr: CheetahString,
        zone_name: Option<CheetahString>,
        timeout_millis: Option<u64>,
        enable_acting_master: Option<bool>,
        topic_config_wrapper: TopicConfigAndMappingSerializeWrapper,
        filter_server_list: Vec<CheetahString>,
        broker_session: BrokerSession,
    ) -> RouteResult<Option<RegisterBrokerResult>> {
        let mut registration = BrokerRegistration {
            cluster_name,
            broker_addr,
            broker_name,
            broker_id,
            ha_server_addr,
            zone_name,
            timeout_millis,
            enable_acting_master,
            topic_config_wrapper: routing_topics_from_fixture(topic_config_wrapper),
            filter_server_list,
            broker_session,
        };
        let registration_span = rocketmq_observability::trace::namesrv::broker_registration_span();
        let _registration_guard = registration_span.enter();
        let route_mutation = self.route_mutations.begin_mutation();
        match self.apply_broker_registration(&route_mutation, &registration_span, &mut registration, None, None)? {
            BrokerRegistrationApplyResult::Refused(result) => Ok(result),
            BrokerRegistrationApplyResult::Applied(mut applied) => {
                self.publish_topic_route_snapshots(&route_mutation, std::mem::take(&mut applied.dirty_topics));
                drop(route_mutation);
                Ok(Some(self.finish_broker_registration(applied, &registration_span)))
            }
        }
    }

    /// Applies a registration to the source tables without publishing its routes.
    ///
    /// `presence`, when it was taken after the last completed mutation, lets an unchanged
    /// registration skip the per-topic lookups; see [`TopicQueuePresence`].
    fn apply_broker_registration(
        &self,
        mutation: &RouteMutationGuard<'_>,
        registration_span: &tracing::Span,
        registration: &mut BrokerRegistration,
        presence: Option<&TopicQueuePresence>,
        first_topics: Option<cooperative::FirstRegistrationTopics>,
    ) -> RouteResult<BrokerRegistrationApplyResult> {
        let BrokerRegistration {
            cluster_name,
            broker_addr,
            broker_name,
            broker_id,
            ha_server_addr,
            zone_name,
            timeout_millis,
            enable_acting_master,
            topic_config_wrapper,
            filter_server_list,
            broker_session,
        } = registration;
        let broker_id = *broker_id;
        let enable_acting_master = *enable_acting_master;
        let broker_addr_info = Arc::new(BrokerAddrInfo::new(cluster_name.clone(), broker_addr.clone()));
        let broker_topic_config_changed = self.is_broker_topic_config_changed(
            cluster_name,
            broker_addr,
            topic_config_wrapper.topic_config_serialize_wrapper().data_version(),
        );
        let mut result = RegisterBrokerResult::default();

        let cluster_name_arc = cluster_name.clone();
        let broker_name_arc = broker_name.clone();

        // Step 1: Validate and update the broker address table before mutating cluster membership.
        // Still unpublished under the mutation gate.
        let update_result = self.update_broker_addr_table(
            cluster_name,
            broker_name,
            broker_id,
            broker_addr,
            zone_name.as_ref(),
            enable_acting_master,
            topic_config_wrapper,
        )?;

        // Step 3: Check if broker registration should be rejected
        let (register_first, is_min_broker_id_changed, broker_topology_changed) = match update_result {
            BrokerAddrUpdate::Accepted {
                register_first,
                min_broker_id_changed,
                topology_changed,
            } => (register_first, min_broker_id_changed, topology_changed),
            rejected @ (BrokerAddrUpdate::StaleStateVersion | BrokerAddrUpdate::SingleTopicBeforeFirstRegistration) => {
                warn!(
                    "Broker registration rejected: cluster={}, broker={}, id={}, addr={}",
                    cluster_name, broker_name, broker_id, broker_addr
                );
                self.metrics.record_broker_registration(self.active_broker_count());
                self.metrics.record_registration_delta("rejected", 0);
                registration_span.record("result", "rejected");
                return Ok(BrokerRegistrationApplyResult::Refused(match rejected {
                    BrokerAddrUpdate::SingleTopicBeforeFirstRegistration => None,
                    _ => Some(result),
                }));
            }
        };

        // Step 2: Update cluster membership only after registration validation succeeds.
        self.cluster_addr_table
            .add_broker(cluster_name_arc, broker_name_arc.clone());

        debug!(
            "Cluster membership updated: cluster={}, broker={}",
            cluster_name, broker_name
        );

        // A registration that changes the broker's topology or filter servers, or any registration
        // without delta, republishes every topic the broker had and every topic it sends. Collect
        // the old set before the topic tables change, and only when it is needed: building both
        // sets dominates an unchanged registration of a broker with thousands of topics.
        let previous_filter_servers = self.filter_server_table.get(broker_addr_info.as_ref());
        let filter_servers_changed = match previous_filter_servers.as_ref() {
            Some(previous) => previous.as_slice() != filter_server_list.as_slice(),
            None => !filter_server_list.is_empty(),
        };
        let delta_enabled = self
            .name_server_runtime_handle
            .name_server_config()
            .enable_registration_delta;
        let republish_all = !delta_enabled || broker_topology_changed || filter_servers_changed;
        let fingerprint = first_topics.as_ref().map(|topics| topics.fingerprint);
        let mut dirty_topics = if republish_all {
            let mut names = first_topics.map_or_else(
                || {
                    topic_config_wrapper
                        .topic_config_serialize_wrapper()
                        .topic_config_table()
                        .keys()
                        .cloned()
                        .collect()
                },
                |prepared| prepared.names,
            );
            names.extend(self.topic_queue_table.topics_for_broker(broker_name));
            names.extend(topic_config_wrapper.topic_queue_mapping_info_map().keys().cloned());
            names
        } else {
            HashSet::new()
        };

        // Step 4: Update topic queue configurations
        // Still unpublished under the mutation gate.
        let is_master = broker_id == mix_all::MASTER_ID;
        let is_old_version_broker = enable_acting_master.is_none();

        // Determine if this is a prime slave (acting master candidate)
        let is_prime_slave = if !is_old_version_broker && !is_master {
            // Get current broker addresses to find minimum broker ID
            if let Some(broker_data) = self.broker_addr_table.get(broker_name) {
                if let Some(&min_broker_id) = broker_data.broker_addrs().keys().min() {
                    broker_id == min_broker_id
                } else {
                    false
                }
            } else {
                false
            }
        } else {
            false
        };

        if is_master || is_prime_slave {
            self.update_topic_queue_table(
                &broker_name_arc,
                topic_config_wrapper,
                RegistrationQueueUpdate {
                    full: register_first || broker_topic_config_changed,
                    read_only: is_prime_slave
                        && self
                            .broker_addr_table
                            .get(broker_name)
                            .is_some_and(|broker| broker.enable_acting_master()),
                    republish_all,
                    presence,
                    fingerprint,
                },
                &mut dirty_topics,
            );
        }

        // Step 5: Register broker live status
        // Still unpublished under the mutation gate.
        let prev_broker_live_info = self.register_broker_live_info(
            cluster_name.clone(),
            broker_name.clone(),
            broker_id,
            broker_addr.clone(),
            *timeout_millis,
            topic_config_wrapper
                .topic_config_serialize_wrapper()
                .data_version()
                .clone(),
            broker_session,
            ha_server_addr.clone(),
        )?;

        if prev_broker_live_info.is_none() {
            info!(
                "New broker registered: cluster={}, broker={}, id={}, addr={}, HAService: {}",
                cluster_name, broker_name, broker_id, broker_addr, ha_server_addr
            );
        }

        // Step 6: Handle filter server list
        if filter_server_list.is_empty() {
            self.filter_server_table.remove(&broker_addr_info);
        } else {
            self.filter_server_table
                .register(broker_addr_info.clone(), std::mem::take(filter_server_list));
        }

        self.metrics.record_registration_delta(
            if dirty_topics.is_empty() { "no-op" } else { "changed" },
            dirty_topics.len(),
        );

        // Step 7: Handle master address for slaves
        // Protected by broker write lock - consistent read of master info. As in Java, a slave
        // learns the master only while the master is live, so it never switches to an address
        // that has stopped heartbeating.
        if !is_master {
            if let Some(master_addr) = self.get_master_address(broker_name)? {
                if let Some(master_live_info) = self.get_broker_live_info(cluster_name, &master_addr) {
                    if let Some(ref ha_addr) = master_live_info.ha_server_addr {
                        result.ha_server_addr = ha_addr.clone();
                    }
                    result.master_addr = master_addr;
                }
            }
        }

        let notice = if is_min_broker_id_changed {
            self.broker_addr_table.get(broker_name).and_then(|broker| {
                let ha_addr = self
                    .broker_live_table
                    .get(broker_addr_info.as_ref())
                    .and_then(|live| live.ha_server_addr.clone());
                self.prepare_min_broker_id_notice(mutation, broker_name, broker.broker_addrs(), None, ha_addr)
            })
        } else {
            None
        };
        Ok(BrokerRegistrationApplyResult::Applied(AppliedRegistration {
            result,
            dirty_topics,
            notices: notice.into_iter().collect(),
            cluster_name: cluster_name.clone(),
            broker_name: broker_name.clone(),
            broker_addr: broker_addr.clone(),
            broker_id,
            register_first,
        }))
    }

    /// Completes a registration after its routes are published.
    fn finish_broker_registration(
        &self,
        applied: AppliedRegistration,
        registration_span: &tracing::Span,
    ) -> RegisterBrokerResult {
        let AppliedRegistration {
            result,
            notices,
            cluster_name,
            broker_name,
            broker_addr,
            broker_id,
            register_first,
            ..
        } = applied;

        for notice in notices {
            self.send_min_broker_id_notice(notice);
        }

        debug!(
            "Broker registered: cluster={}, broker={}, id={}, addr={}, first={}",
            cluster_name, broker_name, broker_id, broker_addr, register_first
        );

        self.metrics.record_broker_registration(self.active_broker_count());
        registration_span.record("result", "success");
        result
    }

    /// Update broker address table with conflict detection.
    fn update_broker_addr_table(
        &self,
        cluster_name: &CheetahString,
        broker_name: &CheetahString,
        broker_id: u64,
        broker_addr: &CheetahString,
        zone_name: Option<&CheetahString>,
        enable_acting_master: Option<bool>,
        topic_config_wrapper: &RouteRegistrationTopics,
    ) -> RouteResult<BrokerAddrUpdate> {
        let broker_name_arc: BrokerName = broker_name.clone();
        let mut is_min_broker_id_changed = false;

        // Check if broker already exists
        let mut register_first = false;
        if let Some(existing_broker) = self.broker_addr_table.get(broker_name) {
            // Broker exists, update it
            let mut new_broker_data = (*existing_broker).clone();

            let is_old_version_broker = enable_acting_master.is_none();
            new_broker_data
                .set_enable_acting_master(!is_old_version_broker && enable_acting_master.unwrap_or_default());
            if let Some(zone) = zone_name {
                new_broker_data.set_zone_name(Some(zone.clone()));
            }

            let broker_addrs_map = new_broker_data.broker_addrs_mut();

            // Track minBrokerId changes
            let prev_min_broker_id = broker_addrs_map.keys().min().copied().unwrap_or(u64::MAX);
            if broker_id < prev_min_broker_id {
                is_min_broker_id_changed = true;
            }

            // Switch slave to master: remove same IP:PORT with different broker ID
            // The same IP:PORT must only have one record in brokerAddrTable
            broker_addrs_map.retain(|&id, addr| !(addr.as_str() == broker_addr.as_str() && id != broker_id));

            // Check for address conflict with different stateVersion
            if let Some(old_broker_addr) = broker_addrs_map.get(&broker_id) {
                if old_broker_addr.as_str() != broker_addr.as_str() {
                    // Address changed for same broker ID - check version conflict
                    let old_broker_info = BrokerAddrInfo::new(cluster_name.clone(), old_broker_addr.clone());

                    if let Some(old_broker_live_info) = self.broker_live_table.get(&old_broker_info) {
                        let old_state_version = old_broker_live_info.data_version.get_state_version();
                        let new_state_version = topic_config_wrapper
                            .topic_config_serialize_wrapper()
                            .data_version()
                            .get_state_version();

                        if old_state_version > new_state_version {
                            warn!(
                                "Registering Broker conflicts with the existed one, just ignore.: Cluster:{}, \
                                 BrokerName:{}, BrokerId:{}, Old BrokerAddr:{}, Old Version:{}, New BrokerAddr:{}, \
                                 New Version:{}",
                                cluster_name,
                                broker_name,
                                broker_id,
                                old_broker_addr,
                                old_state_version,
                                broker_addr,
                                new_state_version
                            );

                            // Remove the rejected broker from brokerLiveTable
                            let rejected_broker_info = BrokerAddrInfo::new(cluster_name.clone(), broker_addr.clone());
                            self.broker_live_table.remove(&rejected_broker_info);

                            return Ok(BrokerAddrUpdate::StaleStateVersion);
                        }
                    }
                }
            }

            // Check if broker has only one topic but is not registered yet
            if !broker_addrs_map.contains_key(&broker_id)
                && topic_config_wrapper
                    .topic_config_serialize_wrapper()
                    .topic_config_table()
                    .len()
                    == 1
            {
                warn!(
                    "Can't register topicConfigWrapper={:?} because broker[{}]={} has not registered.",
                    topic_config_wrapper
                        .topic_config_serialize_wrapper()
                        .topic_config_table()
                        .keys()
                        .collect::<Vec<_>>(),
                    broker_id,
                    broker_addr
                );
                return Ok(BrokerAddrUpdate::SingleTopicBeforeFirstRegistration);
            }

            // Check if this is first registration
            let old_addr = broker_addrs_map.insert(broker_id, broker_addr.clone());
            register_first =
                register_first || old_addr.is_none() || old_addr.as_ref().map(|s| s.is_empty()).unwrap_or(false);

            let topology_changed = existing_broker.cluster() != new_broker_data.cluster()
                || existing_broker.zone_name() != new_broker_data.zone_name()
                || existing_broker.enable_acting_master() != new_broker_data.enable_acting_master()
                || existing_broker.broker_addrs() != new_broker_data.broker_addrs();
            if topology_changed {
                self.broker_addr_table.insert(broker_name_arc, new_broker_data);
            }
            return Ok(BrokerAddrUpdate::Accepted {
                register_first,
                min_broker_id_changed: is_min_broker_id_changed,
                topology_changed,
            });
        } else {
            // New broker, create it
            register_first = true;
            let mut broker_addrs = HashMap::new();
            broker_addrs.insert(broker_id, broker_addr.clone());

            let is_old_version_broker = enable_acting_master.is_none();
            let mut broker_data = BrokerData::new(
                cluster_name.clone(),
                broker_name.clone(),
                broker_addrs,
                zone_name.cloned(),
            );
            broker_data.set_enable_acting_master(!is_old_version_broker && enable_acting_master.unwrap_or_default());

            self.broker_addr_table.insert(broker_name_arc, broker_data);
        }

        Ok(BrokerAddrUpdate::Accepted {
            register_first,
            min_broker_id_changed: is_min_broker_id_changed,
            topology_changed: true,
        })
    }

    /// Update topic queue table with deletion and prime-slave handling.
    fn update_topic_queue_table(
        &self,
        broker_name: &BrokerName,
        topic_config_wrapper: &RouteRegistrationTopics,
        update: RegistrationQueueUpdate<'_>,
        dirty_topics: &mut HashSet<TopicName>,
    ) {
        use rocketmq_model::common::constant::PermName;

        let topic_config_table = topic_config_wrapper
            .topic_config_serialize_wrapper()
            .topic_config_table();
        let topic_queue_mapping_info_map = topic_config_wrapper.topic_queue_mapping_info_map();
        // Read before any change, so a removal during or after this registration is never
        // mistaken for one the recorded topic set has already seen.
        let queue_removal_epoch = self.topic_queue_table.queue_removal_epoch();
        let topic_set = update
            .fingerprint
            .or_else(|| update.presence.map(TopicQueuePresence::topic_set))
            .unwrap_or_else(|| self.verified_topic_sets.fingerprint(topic_config_table.keys()));
        let mut removed_topic_count = 0usize;

        // Delete topics that don't exist in tcTable from the current broker
        // Static topic is not supported if topicQueueMappingInfoMap is empty
        if self
            .name_server_runtime_handle
            .name_server_config()
            .delete_topic_with_broker_registration
            && topic_queue_mapping_info_map.is_empty()
        {
            let old_topic_set = self.topic_set_of_broker_name(broker_name.as_str());
            // Find topics to delete (in old but not in new)
            for to_delete_topic in old_topic_set
                .iter()
                .filter(|topic| !topic_config_table.contains_key(*topic))
            {
                if let Some(removed_qd) = self
                    .topic_queue_table
                    .remove_broker(to_delete_topic.as_ref(), broker_name.as_str())
                {
                    removed_topic_count += 1;
                    debug!(
                        "deleteTopic, remove one broker's topic {} {} {:?}",
                        broker_name, to_delete_topic, removed_qd
                    );
                    dirty_topics.insert(to_delete_topic.clone());
                }
                if self
                    .topic_queue_mapping_info_table
                    .remove_broker(to_delete_topic.as_ref(), broker_name.as_str())
                    .is_some()
                {
                    dirty_topics.insert(to_delete_topic.clone());
                }

                // Check if topic is now empty
                if self
                    .topic_queue_table
                    .get_topic_queues_map(to_delete_topic.as_str())
                    .map(|map| map.is_empty())
                    .unwrap_or(true)
                {
                    self.topic_queue_table.remove_topic(to_delete_topic.as_ref());
                    debug!("deleteTopic, remove the topic all queue {}", to_delete_topic);
                }
            }
        }

        // Java's isTopicConfigChanged: update a topic when the broker's data version changed or
        // this broker has no queue for it yet. The data version cannot change inside this loop.
        // For an unchanged registration, a presence check that no mutation has overtaken already
        // lists the topics without a queue, so the per-topic lookups are skipped.
        let queue = |(topic, config): (_, &RegistrationQueueConfig)| {
            let perm = if update.read_only {
                config.perm & !PermName::PERM_WRITE
            } else {
                config.perm
            };
            debug!(
                "Topic queue updated: topic={}, broker={}, read={}, write={}, perm={}",
                topic, broker_name, config.read_queue_nums, config.write_queue_nums, perm
            );
            (
                topic,
                QueueData::new(
                    broker_name.clone(),
                    config.read_queue_nums,
                    config.write_queue_nums,
                    perm,
                    config.topic_sys_flag,
                ),
            )
        };
        let changed = |topic: &TopicName| {
            if !update.republish_all {
                dirty_topics.insert(topic.clone());
            }
        };
        // The unlocked presence list must be validated under the gate. If overtaken, look
        // up missing broker queues before taking the table's bulk write guard.
        let changes = if update.full {
            self.topic_queue_table
                .upsert_broker_queues(broker_name, topic_config_table.iter().map(queue), changed)
        } else if let Some(presence) = update
            .presence
            .filter(|presence| presence.is_current(&self.route_mutations))
        {
            let missing = presence
                .missing_topics()
                .iter()
                .filter_map(|topic| topic_config_table.get_key_value(topic));
            self.topic_queue_table
                .upsert_broker_queues(broker_name, missing.map(queue), changed)
        } else {
            let missing: Vec<_> = topic_config_table
                .iter()
                .filter(|(topic, _)| !self.topic_queue_table.contains_queue(topic, broker_name))
                .collect();
            self.topic_queue_table
                .upsert_broker_queues(broker_name, missing.into_iter().map(queue), changed)
        };

        // Update topic queue mapping info if broker topic config changed or first registration
        if update.full {
            for (topic, mapping_info) in topic_queue_mapping_info_map {
                let topic = topic.clone();

                // Extract broker name from mapping info (bname is a field, not a method)
                let broker_name_mapping = mapping_info.bname.clone().unwrap_or_else(|| broker_name.clone());

                let mapping_changed = self
                    .topic_queue_mapping_info_table
                    .get(topic.as_str(), broker_name_mapping.as_str())
                    .as_deref()
                    != Some(mapping_info);
                if mapping_changed {
                    self.topic_queue_mapping_info_table.register(
                        topic.clone(),
                        broker_name_mapping,
                        Arc::new(mapping_info.clone()),
                    );
                    dirty_topics.insert(topic.clone());
                }
            }
        }

        // Every topic of the registration now has a queue for the broker: it had one, or it was
        // inserted above.
        self.verified_topic_sets
            .record(broker_name, topic_set, queue_removal_epoch);

        if changes.inserted + changes.updated + removed_topic_count > 0 {
            info!(
                "Broker registration updated topic queues: broker={}, new={}, changed={}, removed={}",
                broker_name, changes.inserted, changes.updated, removed_topic_count
            );
        }
    }

    /// Register broker live information (heartbeat tracking)
    /// Returns the previous BrokerLiveInfo if it existed
    fn register_broker_live_info(
        &self,
        cluster_name: CheetahString,
        broker_name: CheetahString,
        broker_id: u64,
        broker_addr: CheetahString,
        timeout_millis: Option<u64>,
        data_version: DataVersion,
        broker_session: &BrokerSession,
        ha_server_addr: CheetahString,
    ) -> RouteResult<Option<Arc<BrokerLiveInfo>>> {
        let broker_addr_info = Arc::new(BrokerAddrInfo::new(cluster_name, broker_addr));

        let timeout = timeout_millis.unwrap_or(DEFAULT_BROKER_CHANNEL_EXPIRED_TIME);
        let current_time = current_millis();

        if let Some(existing) = self.broker_live_table.get(broker_addr_info.as_ref()) {
            let is_unchanged = existing.heartbeat_timeout_millis == timeout
                && existing.data_version == data_version
                && existing.ha_server_addr.as_ref() == Some(&ha_server_addr)
                && existing.remote_addr == broker_session.remote_addr
                && existing.channel_id == broker_session.channel_id
                && existing.session_id == Some(broker_session.id)
                && existing.broker_name.as_ref() == Some(&broker_name)
                && existing.broker_id == Some(broker_id);
            if is_unchanged {
                self.broker_live_table
                    .update_heartbeat(broker_addr_info.as_ref(), current_time);
                return Ok(Some(existing));
            }
        }

        let live_info = BrokerLiveInfo::new(
            current_time,
            data_version,
            broker_session.remote_addr,
            broker_session.channel_id.clone(),
        )
        .with_session(broker_session.clone())
        .with_broker_identity(broker_name, broker_id)
        .with_timeout(timeout)
        .with_ha_server(ha_server_addr);

        let prev = self.broker_live_table.register(broker_addr_info, live_info);

        Ok(prev)
    }

    /// Get all topics registered by a specific broker
    fn topic_set_of_broker_name(&self, broker_name: &str) -> std::collections::HashSet<CheetahString> {
        self.topic_queue_table
            .topics_for_broker(broker_name)
            .into_iter()
            .collect()
    }

    /// Reserves the notification in source-mutation order, even if route publication yields.
    fn prepare_min_broker_id_notice(
        &self,
        _mutation: &RouteMutationGuard<'_>,
        broker_name: &CheetahString,
        broker_addrs: &HashMap<u64, CheetahString>,
        offline_broker_addr: Option<CheetahString>,
        ha_server_addr: Option<CheetahString>,
    ) -> Option<MinBrokerIdNotice> {
        if !self
            .name_server_runtime_handle
            .name_server_config()
            .notify_min_broker_id_changed
        {
            return None;
        }
        let (&min_broker_id, min_broker_addr) = broker_addrs.iter().min_by_key(|(id, _)| *id)?;
        let recipients = Self::choose_broker_addrs_to_notify(broker_addrs, &offline_broker_addr);
        let header = NotifyMinBrokerIdChangeRequestHeader::new(
            Some(min_broker_id),
            None,
            Some(min_broker_addr.clone()),
            offline_broker_addr,
            ha_server_addr,
        );
        let version = self.min_broker_notify_sequence.fetch_add(1, Ordering::Relaxed) + 1;
        self.min_broker_notify_versions.insert(broker_name.clone(), version);
        Some(MinBrokerIdNotice {
            broker_name: broker_name.clone(),
            version,
            recipients,
            header,
        })
    }

    /// Dispatches a prepared notice after the associated routes have been published.
    fn send_min_broker_id_notice(&self, notice: MinBrokerIdNotice) {
        let MinBrokerIdNotice {
            broker_name,
            version: notification_version,
            recipients: broker_addrs_notify,
            header,
        } = notice;
        info!(
            "Min broker id changed to {:?}, notify {:?}, offline broker addr {:?}",
            header.min_broker_id, broker_addrs_notify, header.offline_broker_addr
        );
        let request =
            build_min_broker_id_change_request(&self.name_server_runtime_handle.remoting_command_factory(), header);
        let task_group = self.name_server_runtime_handle.task_group();
        let name_server_runtime_handle = self.name_server_runtime_handle.clone();
        let notification_versions = Arc::clone(&self.min_broker_notify_versions);
        let concurrency = self.min_broker_notify_concurrency;
        if let Err(error) = task_group.spawn_service("namesrv.notify-min-broker-id", async move {
            let Some(runtime) = name_server_runtime_handle.upgrade() else {
                return;
            };
            let client = runtime.remoting_client().clone();
            let attempted = broker_addrs_notify.len();
            let results = futures::stream::iter(broker_addrs_notify)
                .map(|broker_addr| {
                    let client = client.clone();
                    let request = request.clone();
                    let broker_name = broker_name.clone();
                    let notification_versions = Arc::clone(&notification_versions);
                    async move {
                        let is_latest = notification_versions
                            .get(&broker_name)
                            .is_some_and(|version| *version == notification_version);
                        if !is_latest {
                            return None;
                        }
                        let succeeded = match client.invoke_request_oneway(&broker_addr, request, 3000).await {
                            Ok(()) => true,
                            Err(error) => {
                                warn!(
                                    remote_addr = %broker_addr,
                                    error_code = %error.descriptor().code(),
                                    "minimum broker id notification failed"
                                );
                                false
                            }
                        };
                        Some(succeeded)
                    }
                })
                .buffer_unordered(concurrency)
                .collect::<Vec<_>>()
                .await;
            let superseded = results.iter().any(Option::is_none);
            let succeeded = results.into_iter().filter(|result| *result == Some(true)).count();
            notification_versions.remove_if(&broker_name, |_, version| *version == notification_version);
            if !superseded && succeeded != attempted {
                warn!(
                    attempted,
                    succeeded, "minimum broker id notification broadcast was incomplete"
                );
            }
        }) {
            warn!("failed to spawn min broker id notification task: {error}");
        }
    }

    /// Choose which broker addresses should receive the min broker ID change notification
    ///
    /// # Logic
    /// - If only 1 broker or offline event: notify all brokers
    /// - Otherwise: notify all brokers except the one with min broker ID
    ///
    /// # Arguments
    /// * `broker_addrs` - Map of broker IDs to addresses
    /// * `offline_broker_addr` - Address of broker going offline (if any)
    ///
    /// # Returns
    /// Vector of broker addresses to notify
    fn choose_broker_addrs_to_notify(
        broker_addrs: &HashMap<u64, CheetahString>,
        offline_broker_addr: &Option<CheetahString>,
    ) -> Vec<CheetahString> {
        // If only one broker or there's an offline event, notify all
        if broker_addrs.len() == 1 || offline_broker_addr.is_some() {
            return broker_addrs.values().cloned().collect();
        }

        // Otherwise, notify all except the min broker ID
        let min_broker_id = match broker_addrs.keys().min().copied() {
            Some(id) => id,
            None => return Vec::new(),
        };

        broker_addrs
            .iter()
            .filter(|(&id, _)| id != min_broker_id)
            .map(|(_, addr)| addr.clone())
            .collect()
    }

    /// Get master broker address for a broker name
    fn get_master_address(&self, broker_name: &str) -> RouteResult<Option<CheetahString>> {
        if let Some(broker_data) = self.broker_addr_table.get(broker_name) {
            Ok(broker_data.broker_addrs().get(&mix_all::MASTER_ID).cloned())
        } else {
            Ok(None)
        }
    }

    /// Get broker live info
    pub(crate) fn get_broker_live_info(&self, cluster_name: &str, broker_addr: &str) -> Option<Arc<BrokerLiveInfo>> {
        let broker_addr_info = BrokerAddrInfo::new(cluster_name.to_string(), broker_addr.to_string());
        self.broker_live_table.get(&broker_addr_info)
    }

    /// Register a topic with queue data for multiple brokers
    ///
    /// This method mutates and publishes under the global route mutation gate,
    /// and validates brokers within that transaction.
    ///
    /// ## Consistency Guarantee
    ///
    /// The method performs two operations that must be atomic:
    /// 1. Validate all brokers exist in broker_addr_table
    /// 2. Insert queue data into topic_queue_table
    ///
    /// The route mutation gate prevents concurrent broker unregistration from removing a broker
    /// between validation and queue data insertion.
    ///
    /// ## Lock Strategy
    ///
    /// - **Mutation gate**: Serializes every route-visible write and publication
    /// - **Mutation gate**: Keeps validation and publication in one generation
    ///
    /// This ensures that if all brokers pass validation, they're guaranteed to
    /// still exist when we insert the queue data.
    pub(crate) fn register_topic(&self, topic: CheetahString, queue_data_vec: Vec<QueueData>) {
        if queue_data_vec.is_empty() {
            return;
        }

        let route_mutation = self.route_mutations.begin_mutation();

        // Check if topic already exists
        let topic_exists = self.topic_queue_table.contains_topic(topic.as_str());

        // Validate all brokers exist first (before any modification)
        for queue_data in &queue_data_vec {
            if !self.broker_addr_table.contains(&queue_data.broker_name) {
                warn!("Register topic contains illegal broker, {}, {:?}", topic, queue_data);
                return;
            }
        }

        // All brokers valid, proceed with insertion/update
        for queue_data in &queue_data_vec {
            self.topic_queue_table
                .insert(topic.clone(), queue_data.broker_name.clone(), queue_data.clone());
        }

        // Log appropriate message based on whether topic existed
        if topic_exists {
            info!(
                "Topic route already exist.{}, {:?}",
                topic,
                self.topic_queue_table.get_topic_queues(&topic)
            );
        } else {
            info!("Register topic route:{}, {:?}", topic, queue_data_vec);
        }

        self.publish_topic_route_snapshots(&route_mutation, HashSet::from([topic]));
    }

    /// Delete a topic from the name server
    ///
    /// This method deletes topic queue data either for a specific cluster
    /// or completely if no cluster is specified.
    ///
    /// ## Consistency Guarantee
    ///
    /// The method performs multiple operations that must be atomic:
    /// 1. Query brokers in the cluster (cluster_addr_table)
    /// 2. Remove topic-broker mappings (topic_queue_table)
    /// 3. Cleanup empty topics (topic_queue_table)
    ///
    /// The mutation gate serializes deletion, which is published atomically as a
    /// replacement snapshot or explicit absence.
    pub(crate) fn delete_topic(&self, topic: CheetahString, cluster_name: Option<CheetahString>) {
        let route_mutation = self.route_mutations.begin_mutation();

        match cluster_name {
            Some(cluster_name) => {
                // Get all the brokerNames for the specified cluster
                let broker_names = self.cluster_addr_table.get_brokers(cluster_name.as_str());

                if broker_names.is_empty() || !self.topic_queue_table.contains_topic(topic.as_str()) {
                    return;
                }

                let topic_str = topic.as_str();

                // Remove topic from each broker in the cluster
                for broker_name in &broker_names {
                    if let Some(qd) = self.topic_queue_table.remove_broker(topic_str, broker_name.as_str()) {
                        info!(
                            "deleteTopic, remove one broker's topic {} {} {:?}",
                            broker_name, topic, qd
                        );
                    }
                    self.topic_queue_mapping_info_table
                        .remove_broker(topic_str, broker_name.as_str());
                }

                // Check if topic queue map is empty after removal
                if !broker_names.is_empty()
                    && self
                        .topic_queue_table
                        .get_topic_queues_map(topic_str)
                        .is_none_or(|map| map.is_empty())
                {
                    info!("deleteTopic, remove the topic all queue {} {}", cluster_name, topic);
                    self.topic_queue_table.remove_topic(topic_str);
                }
            }
            None => {
                // Delete entire topic across all brokers
                self.topic_queue_table.remove_topic(topic.as_str());
                self.topic_queue_mapping_info_table.remove_topic(topic.as_str());
            }
        }

        self.publish_topic_route_snapshots(&route_mutation, HashSet::from([topic]));
    }
}

// ============================================================================
// Broker Unregistration
// ============================================================================

impl RouteInfoManager {
    /// Submit broker unregistration request to batch service
    pub fn submit_unregister_broker_request(&self, request: UnRegisterBrokerRequestHeader) -> bool {
        self.un_register_service.submit(request)
    }

    fn submit_unregister_broker_request_guarded(
        &self,
        request: UnRegisterBrokerRequestHeader,
        expected_channel_id: RemotingConnectionId,
        expected_generation: crate::route::types::BrokerGeneration,
    ) -> bool {
        self.un_register_service
            .submit_channel_guarded(request, expected_channel_id, expected_generation)
    }

    /// Unregister a broker from the name server
    ///
    /// This method removes a broker under the route mutation gate and publishes every
    /// affected topic before releasing that gate.
    ///
    /// For synchronous broker unregistration, use [`Self::un_register_broker`] with one request header.
    ///
    /// ```ignore
    /// use rocketmq_protocol::protocol::header::namesrv::broker_request::UnRegisterBrokerRequestHeader;
    ///
    /// let request = UnRegisterBrokerRequestHeader {
    ///     cluster_name,
    ///     broker_addr,
    ///     broker_name,
    ///     broker_id,
    /// };
    /// manager.un_register_broker(vec![request]);
    /// ```
    ///
    /// The call applies the route changes synchronously and returns `()`. A caller that returns
    /// `RouteResult<()>` can return `Ok(())` after the call.
    #[deprecated(note = "Use RouteInfoManager::un_register_broker with a single request header.")]
    pub fn unregister_broker(
        &self,
        cluster_name: CheetahString,
        broker_addr: CheetahString,
        broker_name: CheetahString,
        broker_id: u64,
    ) -> RouteResult<()> {
        let route_mutation = self.route_mutations.begin_mutation();
        // Step 1: Remove from broker live table
        // Still unpublished under the mutation gate.
        let broker_addr_info = BrokerAddrInfo::new(cluster_name.clone(), broker_addr.clone());
        let removed = self.broker_live_table.remove(&broker_addr_info);
        self.filter_server_table.remove(&broker_addr_info);

        info!(
            "Broker live info removed: cluster={}, broker={}, addr={}, success={}",
            cluster_name,
            broker_name,
            broker_addr,
            removed.is_some()
        );

        // Step 2: Remove broker address from broker table
        // Still unpublished under the mutation gate.
        let _broker_removed = self
            .broker_addr_table
            .remove_broker_address(broker_name.as_str(), broker_id);

        // Step 3: Check if all broker addresses are gone
        // Source tables remain stable under the mutation gate.
        let broker_empty = if let Some(broker_data) = self.broker_addr_table.get(&broker_name) {
            broker_data.broker_addrs().is_empty()
        } else {
            true
        };

        // Step 4: If broker completely removed, clean up cluster and topics
        // Complete source-table cleanup before publishing affected topics.
        let affected_topics = if broker_empty {
            self.broker_addr_table.remove(&broker_name);
            self.verified_topic_sets.forget(broker_name.as_str());
            self.cluster_addr_table
                .remove_broker(cluster_name.as_str(), broker_name.as_str());
            info!(
                "Broker completely removed: cluster={}, broker={}",
                cluster_name, broker_name
            );
            self.cleanup_topics_for_broker(broker_name.as_str())
        } else {
            self.topic_queue_table
                .topics_for_broker(broker_name.as_str())
                .into_iter()
                .collect()
        };

        self.publish_topic_route_snapshots(&route_mutation, affected_topics);
        self.metrics.record_active_broker_count(self.active_broker_count());
        Ok(())
    }

    /// Clean up topics associated with a removed broker
    fn cleanup_topics_for_broker(&self, broker_name: &str) -> HashSet<TopicName> {
        let topics = self.topic_queue_table.remove_broker_queues(broker_name);
        if !self.topic_queue_mapping_info_table.is_empty() {
            for topic in &topics {
                self.topic_queue_mapping_info_table.remove_broker(topic, broker_name);
            }
        }
        topics
    }

    /// Batch unregister brokers from the name server
    ///
    /// `RouteInfoManager.unRegisterBroker(Set<UnRegisterBrokerRequestHeader>)` and provides
    /// batch processing of broker unregistration requests for better performance.
    ///
    /// ## Key Features
    /// 1. Batch processing: Process multiple unregistration requests in one call
    /// 2. Track removed vs reduced brokers for proper cleanup
    /// 3. Clean topics by unregister requests (remove queue data or wipe write perm)
    /// 4. Notify min broker ID changes for acting master support
    ///
    /// ## Arguments
    /// * `un_register_requests` - Vector of unregistration requests to process
    pub fn un_register_broker(&self, un_register_requests: Vec<UnRegisterBrokerRequestHeader>) {
        self.un_register_broker_requests(
            un_register_requests
                .into_iter()
                .map(BrokerUnregistrationRequest::explicit)
                .collect(),
        );
    }

    pub(crate) fn un_register_broker_requests(&self, requests: Vec<BrokerUnregistrationRequest>) {
        let requests = deduplicate_unregistrations(requests);
        let route_mutation = self.route_mutations.begin_mutation();
        let applied = self.apply_unregistrations(&route_mutation, requests);
        self.publish_topic_route_snapshots(&route_mutation, applied.affected_topics);
        drop(route_mutation);
        for notice in applied.notices {
            self.send_min_broker_id_notice(notice);
        }
        log_unregistrations(applied.removals);
    }

    /// Applies unregistrations to the source tables without publishing their routes.
    ///
    /// Captures outcomes for logging after the mutation gate is released.
    fn apply_unregistrations(
        &self,
        mutation: &RouteMutationGuard<'_>,
        requests: Vec<BrokerUnregistrationRequest>,
    ) -> AppliedUnregistrations {
        if requests.is_empty() {
            return AppliedUnregistrations::default();
        }

        let mut has_current_registration = false;
        let mut un_register_requests = Vec::with_capacity(requests.len());
        for request in requests {
            let current = if request.expected_channel_id.is_some() || request.expected_generation.is_some() {
                let broker_addr_info =
                    BrokerAddrInfo::new(request.header.cluster_name.clone(), request.header.broker_addr.clone());
                self.broker_live_table.get(&broker_addr_info).is_some_and(|live_info| {
                    request
                        .expected_channel_id
                        .as_ref()
                        .is_none_or(|expected| &live_info.channel_id == expected)
                        && request
                            .expected_generation
                            .is_none_or(|expected| live_info.generation() == expected)
                })
            } else {
                true
            };
            has_current_registration |= current;
            un_register_requests.push(BrokerUnregistration {
                header: request.header,
                was_live: false,
                status: if current {
                    UnregistrationStatus::UnknownBroker
                } else {
                    UnregistrationStatus::Stale
                },
            });
        }
        if !has_current_registration {
            return AppliedUnregistrations {
                removals: un_register_requests,
                ..Default::default()
            };
        }
        // Track brokers that are completely removed vs reduced (still have addresses)
        let mut removed_broker: HashSet<CheetahString> = HashSet::new();
        let mut reduced_broker: HashSet<CheetahString> = HashSet::new();

        let mut offline_minima = HashMap::new();

        // Process each unregistration request
        for removal in un_register_requests
            .iter_mut()
            .filter(|removal| removal.status != UnregistrationStatus::Stale)
        {
            let broker_name = &removal.header.broker_name;
            let cluster_name = &removal.header.cluster_name;
            let broker_addr = &removal.header.broker_addr;

            // Step 1: Remove from broker live table
            let broker_addr_info = BrokerAddrInfo::new(cluster_name.clone(), broker_addr.clone());
            removal.was_live = self.broker_live_table.remove(&broker_addr_info).is_some();

            // Step 2: Remove from filter server table
            self.filter_server_table.remove(&broker_addr_info);

            // Step 3: Process broker address table
            if let Some(broker_data) = self.broker_addr_table.get(broker_name) {
                let mut broker_data_clone = (*broker_data).clone();
                let broker_addrs = broker_data_clone.broker_addrs_mut();

                let removing_minimum = broker_addrs
                    .iter()
                    .min_by_key(|(id, _)| *id)
                    .is_some_and(|(_, minimum_addr)| minimum_addr == broker_addr);

                // Remove the broker address
                broker_addrs.retain(|_id, addr| addr.as_str() != broker_addr.as_str());

                if broker_addrs.is_empty() {
                    // Broker completely removed
                    self.broker_addr_table.remove(broker_name);
                    self.verified_topic_sets.forget(broker_name.as_str());
                    removal.status = UnregistrationStatus::Broker;
                } else {
                    // Broker still has addresses, update it
                    removal.status = UnregistrationStatus::Address;
                    if removing_minimum {
                        offline_minima.insert(broker_name.clone(), broker_addr.clone());
                    }
                    self.broker_addr_table.insert(broker_name.clone(), broker_data_clone);
                }
            }

            // Step 4: Update cluster table if broker completely removed
            if removal.status == UnregistrationStatus::Broker {
                offline_minima.remove(broker_name);
                self.min_broker_notify_versions.remove(broker_name);
                self.cluster_addr_table
                    .remove_broker(cluster_name.as_str(), broker_name.as_str());

                // Check if cluster is now empty
                if self.cluster_addr_table.get_brokers(cluster_name.as_str()).is_empty() {
                    self.cluster_addr_table.remove_cluster(cluster_name.as_str());
                    removal.status = UnregistrationStatus::Cluster;
                }

                removed_broker.insert(broker_name.clone());
            } else {
                reduced_broker.insert(broker_name.clone());
            }
        }

        #[cfg(test)]
        self.run_before_topic_cleanup_hook();

        // Step 5: Clean topics by unregister requests
        let affected_topics = self.clean_topic_by_un_register_requests(&removed_broker, &reduced_broker);
        // All addresses in this group have now been removed. Later removals of non-minimum
        // IDs must also be reflected in the recipient list and in the election version.
        let notices = offline_minima
            .into_iter()
            .filter_map(|(name, offline)| {
                let broker = self.broker_addr_table.get(&name)?;
                if !broker.enable_acting_master() {
                    return None;
                }
                self.prepare_min_broker_id_notice(mutation, &name, broker.broker_addrs(), Some(offline), None)
            })
            .collect();
        AppliedUnregistrations {
            affected_topics,
            notices,
            removals: un_register_requests,
        }
    }

    /// Clean topic queue data by unregister requests
    ///
    /// 1. For removed brokers: Remove queue data from all topics
    /// 2. For reduced brokers (acting master mode): Wipe write permission if no master exists
    fn clean_topic_by_un_register_requests(
        &self,
        removed_broker: &HashSet<CheetahString>,
        reduced_broker: &HashSet<CheetahString>,
    ) -> HashSet<TopicName> {
        let mut removed = removed_broker
            .iter()
            .map(|broker| self.cleanup_topics_for_broker(broker));
        let mut affected_topics = removed.next().unwrap_or_default();
        for topics in removed {
            affected_topics.extend(topics);
        }

        for broker in reduced_broker.difference(removed_broker) {
            let wipe_write = self.broker_addr_table.get(broker).is_some_and(|data| {
                data.enable_acting_master() && !data.broker_addrs().contains_key(&mix_all::MASTER_ID)
            });
            for topic in self.topic_queue_table.topics_for_broker(broker) {
                if wipe_write {
                    if let Some(queue) = self.topic_queue_table.get(&topic, broker) {
                        let perm = queue.perm() & !PermName::PERM_WRITE;
                        self.topic_queue_table
                            .update_queue_data_perm(&topic, broker, perm as i32);
                    }
                }
                affected_topics.insert(topic);
            }
        }
        self.metrics.record_active_broker_count(self.active_broker_count());
        affected_topics
    }
}

// ============================================================================
// Route Lookup
// ============================================================================

impl RouteInfoManager {
    /// Get topic route data for a given topic
    ///
    /// This is the main query API used by producers and consumers
    /// to discover where a topic's messages should be sent/consumed.
    ///
    /// ## Consistency Guarantee
    ///
    /// This method loads one immutable snapshot. Source tables are consulted only
    /// by the serialized write model when publishing a replacement snapshot.
    pub fn pickup_topic_route_data(&self, topic: &str) -> RouteResult<TopicRouteLookupStatus<TopicRouteData>> {
        self.load_topic_route_view(topic)
            .map(|lookup_status| match lookup_status {
                TopicRouteLookupStatus::Found(view) => {
                    TopicRouteLookupStatus::Found(view.route_data().as_ref().clone())
                }
                TopicRouteLookupStatus::NotFound => TopicRouteLookupStatus::NotFound,
            })
    }

    pub(crate) fn load_topic_route_view(&self, topic: &str) -> RouteResult<TopicRouteLookupStatus<TopicRouteView>> {
        self.load_topic_route_view_with_config(topic, &self.name_server_runtime_handle.name_server_config())
    }

    /// Loads a route view with configuration the caller already holds, so a route read does not
    /// reach the configuration through the runtime handle a second time.
    pub(crate) fn load_topic_route_view_with_config(
        &self,
        topic: &str,
        config: &crate::NamesrvConfig,
    ) -> RouteResult<TopicRouteLookupStatus<TopicRouteView>> {
        use rocketmq_model::common::topic::TopicValidator;

        let Some(snapshot) = self.route_mutations.load(topic) else {
            return Ok(TopicRouteLookupStatus::NotFound);
        };
        debug!(
            "Loaded topic route snapshot: topic={}, version={}, published_at={}",
            topic, snapshot.version, snapshot.published_at
        );

        if !config.support_acting_master || topic.starts_with(TopicValidator::SYNC_BROKER_MEMBER_GROUP_PREFIX) {
            return Ok(TopicRouteLookupStatus::Found(snapshot.base_view()));
        }

        Ok(TopicRouteLookupStatus::Found(
            snapshot.acting_master_view(build_acting_master_route_data),
        ))
    }
}

fn build_acting_master_route_data(route_data: &TopicRouteData) -> Option<TopicRouteData> {
    if route_data.broker_datas.is_empty() || route_data.queue_datas.is_empty() {
        return None;
    }

    let need_acting_master = route_data.broker_datas.iter().any(|broker_data| {
        !broker_data.broker_addrs().is_empty() && !broker_data.broker_addrs().contains_key(&mix_all::MASTER_ID)
    });

    if !need_acting_master {
        return None;
    }

    let mut acting_route_data = route_data.clone();
    let mut promoted = false;
    for broker_data in &mut acting_route_data.broker_datas {
        let enable_acting_master = broker_data.enable_acting_master();
        let broker_name = broker_data.broker_name().clone();
        let broker_addrs = broker_data.broker_addrs_mut();

        if broker_addrs.is_empty() || broker_addrs.contains_key(&mix_all::MASTER_ID) || !enable_acting_master {
            continue;
        }

        for queue_data in &acting_route_data.queue_datas {
            if queue_data.broker_name() == &broker_name {
                if !PermName::is_writeable(queue_data.perm()) {
                    if let Some(&min_broker_id) = broker_addrs.keys().min() {
                        if let Some(acting_master_addr) = broker_addrs.remove(&min_broker_id) {
                            broker_addrs.insert(mix_all::MASTER_ID, acting_master_addr);
                            promoted = true;
                            debug!(
                                "Promoted acting master: broker={}, slave_id={} -> master",
                                broker_name, min_broker_id
                            );
                        }
                    }
                }
                break;
            }
        }
    }

    promoted.then_some(acting_route_data)
}

impl RouteInfoManager {
    /// Waits asynchronously for this request handler's turn to mutate routes; see
    /// [`RouteMutationCoordinator::request_turn`].
    pub(crate) async fn mutation_request_turn(&self) -> Option<tokio::sync::SemaphorePermit<'_>> {
        self.route_mutations.request_turn().await
    }

    /// Get the number of brokers currently tracked as live.
    pub fn active_broker_count(&self) -> usize {
        self.broker_live_table.len()
    }

    pub(crate) fn record_registration_decode(
        &self,
        wire_bytes: usize,
        decoded_bytes: Option<usize>,
        elapsed: std::time::Duration,
    ) {
        self.metrics
            .record_registration_decode(wire_bytes, decoded_bytes, elapsed);
    }

    /// Pins endpoint membership to the exact route response. Heartbeat times are the local
    /// NameServer's most recent registration or heartbeat observations for every member.
    pub(crate) fn observation_origin(
        &self,
        topic: &str,
        view: &TopicRouteView,
    ) -> Option<rocketmq_protocol::protocol::route::NameserverRouteOrigin> {
        let _guard = self.route_mutations.begin_management_read();
        let snapshot = self.route_mutations.load(topic)?;
        if snapshot.version != view.version() {
            return None;
        }
        let mut oldest = u64::MAX;
        let mut newest = 0;
        let mut count = 0u16;
        for broker in &view.route_data().broker_datas {
            for address in broker.broker_addrs().values() {
                if count >= 256 {
                    return None;
                }
                let key = BrokerAddrInfo::new(CheetahString::from(broker.cluster()), address.clone());
                let refresh = self.broker_live_table.get(&key)?.last_update_timestamp();
                oldest = oldest.min(refresh);
                newest = newest.max(refresh);
                count += 1;
            }
        }
        let now = current_millis();
        if count == 0 || oldest == 0 || newest > now || snapshot.published_at > now {
            return None;
        }
        Some(rocketmq_protocol::protocol::route::NameserverRouteOrigin {
            incarnation: self.observation_incarnation.simple().to_string(),
            generation: snapshot.version,
            published_at_ms: snapshot.published_at,
            sampled_at_ms: now,
            oldest_broker_refresh_ms: oldest,
            newest_broker_refresh_ms: newest,
            broker_endpoints: count,
        })
    }

    pub(crate) fn route_freshness_millis(&self, route: &TopicRouteData) -> Option<u64> {
        let now = current_millis();
        route
            .broker_datas
            .iter()
            .flat_map(|broker| {
                broker.broker_addrs().values().filter_map(|address| {
                    #[cfg(test)]
                    self.route_freshness_lookups.fetch_add(1, Ordering::Relaxed);
                    let key = BrokerAddrInfo::new(CheetahString::from(broker.cluster()), address.clone());
                    self.broker_live_table
                        .get(&key)
                        .map(|live| now.saturating_sub(live.last_update_timestamp()))
                })
            })
            .max()
    }

    #[cfg(test)]
    pub(crate) fn route_freshness_lookup_count(&self) -> u64 {
        self.route_freshness_lookups.load(Ordering::Relaxed)
    }
}

// ============================================================================
// Broker Heartbeat & Health Check
// ============================================================================

impl RouteInfoManager {
    /// Finds expiry candidates and requests broker unregistration.
    ///
    /// `Off` and `Shadow` use a full table scan for expiry decisions.
    /// `Shadow` also compares the index results. `Active` uses the expiry
    /// index and merges a full scan when the safety scan is due.
    ///
    /// Returns the number of candidates before generation checks and
    /// asynchronous cleanup. A stale generation can be skipped.
    ///
    /// The batch unregistration service processes expired broker requests
    /// together and coalesces route cleanup and snapshot publication.
    pub fn scan_not_active_broker(&self) -> usize {
        let scan_started = std::time::Instant::now();
        debug!("start scanNotActiveBroker");
        let current_time = current_millis();

        let expiry_mode = self.broker_live_table.expiry_index_mode();
        let indexed_expired = self.broker_live_table.get_indexed_expired_brokers(current_time);
        let safety_scan_due = expiry_mode == crate::config::ExpiryIndexMode::Active
            && current_time.saturating_sub(self.last_expiry_safety_scan.load(Ordering::Acquire))
                >= self.expiry_safety_scan_interval
            && self
                .last_expiry_safety_scan
                .fetch_update(Ordering::AcqRel, Ordering::Acquire, |last| {
                    (current_time.saturating_sub(last) >= self.expiry_safety_scan_interval).then_some(current_time)
                })
                .is_ok();
        let full_scan_expired = match expiry_mode {
            crate::config::ExpiryIndexMode::Off | crate::config::ExpiryIndexMode::Shadow => {
                self.broker_live_table.get_expired_brokers(current_time)
            }
            crate::config::ExpiryIndexMode::Active if safety_scan_due => {
                self.broker_live_table.get_expired_brokers(current_time)
            }
            crate::config::ExpiryIndexMode::Active => Vec::new(),
        };
        if expiry_mode == crate::config::ExpiryIndexMode::Shadow {
            let full_set = full_scan_expired
                .iter()
                .map(|broker| broker.as_ref())
                .collect::<HashSet<_>>();
            let indexed_set = indexed_expired
                .iter()
                .map(|(broker, _)| broker.as_ref())
                .collect::<HashSet<_>>();
            if full_set != indexed_set {
                self.metrics.record_expiry_event(
                    rocketmq_observability::metrics::namesrv::NameServerExpiryEvent::IndexMismatch,
                );
                warn!(
                    full_scan_count = full_set.len(),
                    indexed_count = indexed_set.len(),
                    "broker expiry shadow index diverged from the authoritative full scan"
                );
            }
        }
        if safety_scan_due {
            self.metrics
                .record_expiry_event(rocketmq_observability::metrics::namesrv::NameServerExpiryEvent::SafetyReconcile);
        }
        let examined = if expiry_mode != crate::config::ExpiryIndexMode::Active || safety_scan_due {
            self.active_broker_count()
        } else {
            indexed_expired.len()
        };
        let mut expired_brokers = indexed_expired
            .into_iter()
            .map(|(broker, generation)| (broker, Some(generation)))
            .collect::<Vec<_>>();
        if expiry_mode != crate::config::ExpiryIndexMode::Active {
            expired_brokers = full_scan_expired.into_iter().map(|broker| (broker, None)).collect();
        } else if safety_scan_due {
            let mut indexed_keys = expired_brokers
                .iter()
                .map(|(broker, _)| broker.as_ref().clone())
                .collect::<HashSet<_>>();
            for broker in full_scan_expired {
                if indexed_keys.insert(broker.as_ref().clone()) {
                    expired_brokers.push((broker, None));
                }
            }
        }

        let count = expired_brokers.len();
        if count > 0 {
            // Submit unregistration requests for each expired broker
            for (broker_addr_info, expected_generation) in expired_brokers {
                if let Some(live_info) = self.broker_live_table.get(&broker_addr_info) {
                    if expected_generation.is_some_and(|generation| live_info.generation() != generation) {
                        continue;
                    }
                    warn!(
                        "The broker channel expired, {} {}ms",
                        broker_addr_info, live_info.heartbeat_timeout_millis
                    );

                    if let Some(session_id) = live_info.session_id {
                        self.session_registry.close_now(session_id);
                    }

                    self.on_channel_destroy_by_addr_info_and_live(broker_addr_info, live_info);
                    continue;
                }

                // Trigger channel destroy logic, which will submit to batch unregistration service
                self.on_channel_destroy_by_addr_info(broker_addr_info);
            }
        }

        self.metrics.record_active_broker_count(self.active_broker_count());
        self.metrics
            .record_expiry_scan(expiry_mode.as_str(), examined, count, scan_started.elapsed());
        count
    }

    /// Handle channel destruction by broker address info
    ///
    /// 1. Setup unregister request with broker info
    /// 2. Submit to batch unregistration service
    ///
    /// The batch service normally queues the request or coalesces a duplicate.
    /// If the queue is full or closed, the caller applies the request synchronously
    /// when the NameServer runtime is available. Otherwise the submission returns `false`.
    fn on_channel_destroy_by_addr_info(&self, broker_addr_info: Arc<BrokerAddrInfo>) {
        if let Some(live_info) = self.broker_live_table.get(&broker_addr_info) {
            self.on_channel_destroy_by_addr_info_and_live(broker_addr_info, live_info);
            return;
        }
        let mut unregister_request = UnRegisterBrokerRequestHeader::default();
        let need_unregister = self.setup_unregister_request(&mut unregister_request, &broker_addr_info);

        if need_unregister {
            let result = self.submit_unregister_broker_request(unregister_request.clone());
            info!(
                "the broker's channel destroyed, submit the unregister request at once, broker info: {}, submit \
                 result: {}",
                unregister_request, result
            );
        }
    }

    fn on_channel_destroy_by_addr_info_and_live(
        &self,
        broker_addr_info: Arc<BrokerAddrInfo>,
        live_info: Arc<BrokerLiveInfo>,
    ) {
        let mut unregister_request = UnRegisterBrokerRequestHeader::default();
        if !self.setup_unregister_request_from_live(&mut unregister_request, &broker_addr_info, &live_info) {
            return;
        }
        let result = self.submit_unregister_broker_request_guarded(
            unregister_request.clone(),
            live_info.channel_id.clone(),
            live_info.generation(),
        );
        info!(
            "the broker's channel destroyed, submit guarded unregister request, broker info: {}, submit result: {}",
            unregister_request, result
        );
    }

    fn setup_unregister_request_from_live(
        &self,
        unregister_request: &mut UnRegisterBrokerRequestHeader,
        broker_addr_info: &BrokerAddrInfo,
        live_info: &BrokerLiveInfo,
    ) -> bool {
        unregister_request.cluster_name = broker_addr_info.cluster_name.clone();
        unregister_request.broker_addr = broker_addr_info.broker_addr.clone();
        match (&live_info.broker_name, live_info.broker_id) {
            (Some(broker_name), Some(broker_id)) => {
                unregister_request.broker_name = broker_name.clone();
                unregister_request.broker_id = broker_id;
                true
            }
            _ => self.setup_unregister_request(unregister_request, broker_addr_info),
        }
    }

    /// Setup unregister request from broker address info (instance method)
    ///
    /// Finds the broker name and broker ID from broker_addr_table
    /// and populates the unregister request header.
    ///
    /// Returns true if the broker was found and request was setup successfully.
    fn setup_unregister_request(
        &self,
        unregister_request: &mut UnRegisterBrokerRequestHeader,
        broker_addr_info: &BrokerAddrInfo,
    ) -> bool {
        Self::setup_unregister_request_static(unregister_request, broker_addr_info, &self.broker_addr_table)
    }

    /// Static helper to setup unregister request from broker address info
    ///
    /// This is a static method that doesn't hold &self to allow calling from async contexts.
    /// Finds the broker name and broker ID from broker_addr_table
    /// and populates the unregister request header.
    ///
    /// Returns true if the broker was found and request was setup successfully.
    fn setup_unregister_request_static(
        unregister_request: &mut UnRegisterBrokerRequestHeader,
        broker_addr_info: &BrokerAddrInfo,
        broker_addr_table: &BrokerAddrTable,
    ) -> bool {
        unregister_request.cluster_name = broker_addr_info.cluster_name.clone();
        unregister_request.broker_addr = broker_addr_info.broker_addr.clone();

        if let Some((broker_name, broker_id)) = broker_addr_table.find_broker_by_addr_in_cluster(
            broker_addr_info.cluster_name.as_str(),
            broker_addr_info.broker_addr.as_str(),
        ) {
            unregister_request.broker_name = broker_name;
            unregister_request.broker_id = broker_id;
            return true;
        }

        false
    }

    /// Check if broker topic config has changed
    ///
    /// Compares the provided data version with the broker's current data version
    /// to determine if the topic configuration has changed.
    ///
    /// # Arguments
    /// * `cluster_name` - Name of the cluster
    /// * `broker_addr` - Broker network address
    /// * `data_version` - Data version to compare against
    ///
    /// # Returns
    /// `true` if configuration has changed or broker not found, `false` otherwise
    pub fn is_broker_topic_config_changed(
        &self,
        cluster_name: &CheetahString,
        broker_addr: &CheetahString,
        data_version: &DataVersion,
    ) -> bool {
        // Find broker using addr info
        let find_data_version = self.query_broker_topic_config(cluster_name.clone(), broker_addr.clone());
        if let Some(existing_version) = find_data_version {
            return &existing_version != data_version; // Compare values, not references
        }
        true // If broker not found, assume changed
    }

    /// Update broker info update timestamp
    ///
    /// This method updates the last update timestamp for a broker in the live table.
    ///
    /// # Arguments
    /// * `cluster_name` - Name of the cluster the broker belongs to
    /// * `broker_addr` - Network address of the broker
    pub fn update_broker_info_update_timestamp(&self, cluster_name: CheetahString, broker_addr: CheetahString) {
        let broker_addr_info = BrokerAddrInfo::new(cluster_name, broker_addr);
        self.broker_live_table
            .update_last_update_timestamp_by_addr_info(&broker_addr_info);
    }

    /// Refresh a broker only when the heartbeat came from its current session.
    pub fn update_broker_info_update_timestamp_for_session(
        &self,
        cluster_name: CheetahString,
        broker_addr: CheetahString,
        session_id: SessionId,
    ) -> bool {
        let broker_addr_info = BrokerAddrInfo::new(cluster_name, broker_addr);
        self.broker_live_table
            .update_heartbeat_for_session(&broker_addr_info, session_id, current_millis())
    }

    /// Query broker topic config data version
    ///
    /// This method retrieves the data version for a broker's topic configuration
    /// by looking up the broker in the live table using cluster name and broker address.
    ///
    /// # Arguments
    /// * `cluster_name` - Name of the cluster the broker belongs to
    /// * `broker_addr` - Network address of the broker
    ///
    /// # Returns
    /// Returns a clone of the stored `DataVersion` if the live table contains
    /// an entry for this cluster and broker address, or `None` if it is absent.
    /// This lookup does not check the heartbeat timeout or session state.
    pub fn query_broker_topic_config(
        &self,
        cluster_name: CheetahString,
        broker_addr: CheetahString,
    ) -> Option<DataVersion> {
        let broker_addr_info = BrokerAddrInfo::new(cluster_name, broker_addr);
        self.broker_live_table
            .get(&broker_addr_info)
            .map(|info| info.data_version.clone())
    }

    /// Wipe write permission of broker by lock
    ///
    /// This method removes write permission from all topics that contain queue data
    /// for the specified broker:
    /// 1. Acquiring the route mutation gate
    /// 2. Directly looking up the broker in each topic's queue map
    /// 3. Removing write permission from matched queue data
    ///
    /// # Arguments
    /// * `broker_name` - Name of the broker whose write permission should be wiped
    ///
    /// # Returns
    /// Number of topics whose queue data was updated
    pub fn wipe_write_perm_of_broker_by_lock(&self, broker_name: String) -> i32 {
        use rocketmq_model::common::constant::PermName;

        let route_mutation = self.route_mutations.begin_mutation();

        let topic_queue_pairs = self.topic_queue_table.topic_queue_pairs_for_broker(&broker_name);
        let affected_topics: HashSet<TopicName> = topic_queue_pairs.iter().map(|(topic, _)| topic.clone()).collect();

        for (topic, queue_data) in &topic_queue_pairs {
            let perm = queue_data.perm() & !PermName::PERM_WRITE;
            self.topic_queue_table
                .update_queue_data_perm(topic, &broker_name, perm as i32);
        }

        self.publish_topic_route_snapshots(&route_mutation, affected_topics);
        topic_queue_pairs.len() as i32
    }

    /// Add write permission of broker by lock.
    ///
    /// This method adds write permission to all topics that contain queue data
    /// for the specified broker:
    /// 1. Acquiring the route mutation gate
    /// 2. Directly looking up the broker in each topic's queue map
    /// 3. Setting permission to READ | WRITE (not just adding write flag)
    ///
    /// # Arguments
    /// * `broker_name` - Name of the broker whose write permission should be added
    ///
    /// # Returns
    /// Number of topics whose queue data was updated
    pub fn add_write_perm_of_broker_by_lock(&self, broker_name: String) -> i32 {
        use rocketmq_model::common::constant::PermName;

        let route_mutation = self.route_mutations.begin_mutation();

        let topic_queue_pairs = self.topic_queue_table.topic_queue_pairs_for_broker(&broker_name);
        let affected_topics: HashSet<TopicName> = topic_queue_pairs.iter().map(|(topic, _)| topic.clone()).collect();

        for (topic, _) in &topic_queue_pairs {
            let perm = PermName::PERM_READ | PermName::PERM_WRITE;
            self.topic_queue_table
                .update_queue_data_perm(topic, &broker_name, perm as i32);
        }

        self.publish_topic_route_snapshots(&route_mutation, affected_topics);
        topic_queue_pairs.len() as i32
    }
}

fn build_min_broker_id_change_request(
    command_factory: &RemotingCommandFactory,
    request_header: NotifyMinBrokerIdChangeRequestHeader,
) -> RemotingCommand {
    command_factory.create_request_command(RequestCode::NotifyMinBrokerIdChange, request_header)
}

#[cfg(test)]
mod tests {
    use std::sync::Barrier;
    use std::sync::OnceLock;

    use rocketmq_model::common::config::TopicConfig;
    use rocketmq_observability::TelemetryHandle;
    use rocketmq_protocol::protocol::static_topic::topic_queue_mapping_info::TopicQueueMappingInfo;
    use rocketmq_runtime::RuntimeConfig;
    use rocketmq_runtime::RuntimeContext;
    use rocketmq_runtime::RuntimeOwner;
    use rocketmq_transport::test_support::session_id_for_test;
    use rocketmq_transport::test_support::LocalChannelHarness;

    use super::*;
    use crate::bootstrap::Builder;

    mod unregistration;

    fn expect_found<T>(result: RouteResult<TopicRouteLookupStatus<T>>, expectation: &str) -> T {
        match result.expect(expectation) {
            TopicRouteLookupStatus::Found(value) => value,
            TopicRouteLookupStatus::NotFound => panic!("{expectation}"),
        }
    }

    #[test]
    fn min_broker_notification_request_keeps_factory_defaults() {
        let factory = rocketmq_protocol::protocol::remoting_command_defaults::RemotingCommandFactory::new(
            rocketmq_protocol::protocol::remoting_command_defaults::RemotingCommandDefaults::new(
                659,
                rocketmq_protocol::protocol::SerializeType::ROCKETMQ,
            ),
        );
        let header = NotifyMinBrokerIdChangeRequestHeader::new(Some(0), None, None, None, None);

        let request = build_min_broker_id_change_request(&factory, header);

        assert_eq!(request.version(), 659);
        assert_eq!(
            request.serialize_type(),
            rocketmq_protocol::protocol::SerializeType::ROCKETMQ
        );
    }

    fn test_route_manager() -> (crate::bootstrap::NameServerBootstrap, Arc<RouteInfoManager>) {
        test_route_manager_with_config(crate::NamesrvConfig::default())
    }

    #[test]
    fn management_queries_return_empty_views_for_a_fresh_manager() {
        let (_bootstrap, manager) = test_route_manager();
        assert!(manager.get_all_topics().is_empty());
        let info = manager.get_all_cluster_info();
        assert_eq!(info.broker_addr_table, Some(HashMap::new()));
        assert_eq!(info.cluster_addr_table, Some(HashMap::new()));
        let system = manager.get_system_topic_list();
        assert!(system.topic_list.is_empty());
        assert_eq!(system.broker_addr, None);
        assert!(manager.get_unit_topics().topic_list.is_empty());
        assert!(manager.get_has_unit_sub_topic_list().topic_list.is_empty());
        assert!(manager.get_has_unit_sub_ununit_topic_list().topic_list.is_empty());

        let error = manager.get_topics_by_cluster("missing").unwrap_err();
        assert_eq!(error.code(), rocketmq_error::ROUTE_CLUSTER_NOT_FOUND.code());
        let group = manager
            .get_broker_member_group("cluster".into(), "missing".into())
            .unwrap();
        assert_eq!(group.cluster, "cluster");
        assert_eq!(group.broker_name, "missing");
        assert!(group.broker_addrs.is_empty());
    }

    #[test]
    fn management_topic_queries_filter_by_cluster_and_include_all_registered_topics() {
        let (_bootstrap, manager) = test_route_manager();
        for (cluster, broker, topic) in [
            ("cluster-a", "broker-a1", "topic-a1"),
            ("cluster-a", "broker-a2", "topic-a2"),
            ("cluster-b", "broker-b", "topic-b"),
        ] {
            manager.cluster_addr_table.add_broker(cluster.into(), broker.into());
            manager.broker_addr_table.insert(
                broker.into(),
                BrokerData::new(
                    cluster.into(),
                    broker.into(),
                    HashMap::from([(mix_all::MASTER_ID, "127.0.0.1:10911".into())]),
                    None,
                ),
            );
            manager.register_topic(topic.into(), vec![QueueData::new(broker.into(), 4, 4, 6, 0)]);
        }

        let mut topics = manager.get_all_topics();
        topics.sort();
        assert_eq!(
            topics,
            vec![CheetahString::from("topic-a1"), "topic-a2".into(), "topic-b".into()]
        );
        let mut cluster_a = manager.get_topics_by_cluster("cluster-a").unwrap();
        cluster_a.sort();
        assert_eq!(cluster_a, vec![CheetahString::from("topic-a1"), "topic-a2".into()]);
        assert_eq!(
            manager.get_topics_by_cluster("cluster-b").unwrap(),
            vec![CheetahString::from("topic-b")]
        );
    }

    #[test]
    fn management_cluster_and_member_queries_include_registered_brokers() {
        let (_bootstrap, manager) = test_route_manager();
        let cluster = CheetahString::from("cluster");
        let broker = CheetahString::from("broker");
        let addresses = HashMap::from([(mix_all::MASTER_ID, CheetahString::from("127.0.0.1:10911"))]);
        let data = BrokerData::new(cluster.clone(), broker.clone(), addresses.clone(), None);
        manager.cluster_addr_table.add_broker(cluster.clone(), broker.clone());
        manager.broker_addr_table.insert(broker.clone(), data.clone());

        let group = manager
            .get_broker_member_group(cluster.clone(), broker.clone())
            .unwrap();
        assert_eq!(group.cluster, cluster);
        assert_eq!(group.broker_name, broker);
        assert_eq!(group.broker_addrs, addresses);
        let info = manager.get_all_cluster_info();
        assert_eq!(info.broker_addr_table, Some(HashMap::from([(broker.clone(), data)])));
        assert_eq!(
            info.cluster_addr_table,
            Some(HashMap::from([(cluster.clone(), HashSet::from([broker.clone()]))]))
        );
        let mut system = manager.get_system_topic_list();
        system.topic_list.sort();
        assert_eq!(system.topic_list, vec![broker.clone(), cluster.clone()]);
        assert_eq!(system.broker_addr, addresses.get(&mix_all::MASTER_ID).cloned());
    }

    #[test]
    fn management_unit_queries_distinguish_all_flag_combinations() {
        use rocketmq_model::common::TopicSysFlag;

        let (_bootstrap, manager) = test_route_manager();
        manager.cluster_addr_table.add_broker("cluster".into(), "broker".into());
        manager.broker_addr_table.insert(
            "broker".into(),
            BrokerData::new(
                "cluster".into(),
                "broker".into(),
                HashMap::from([(mix_all::MASTER_ID, "127.0.0.1:10911".into())]),
                None,
            ),
        );
        for (topic, unit, unit_sub) in [
            ("plain", false, false),
            ("unit", true, false),
            ("sub", false, true),
            ("both", true, true),
        ] {
            manager.register_topic(
                topic.into(),
                vec![QueueData::new(
                    "broker".into(),
                    4,
                    4,
                    6,
                    TopicSysFlag::build_sys_flag(unit, unit_sub),
                )],
            );
        }

        let mut units = manager.get_unit_topics();
        units.topic_list.sort();
        assert_eq!(units.topic_list, vec![CheetahString::from("both"), "unit".into()]);
        assert_eq!(units.broker_addr, None);
        let mut subscriptions = manager.get_has_unit_sub_topic_list();
        subscriptions.topic_list.sort();
        assert_eq!(
            subscriptions.topic_list,
            vec![CheetahString::from("both"), "sub".into()]
        );
        assert_eq!(subscriptions.broker_addr, None);
        let nonunit_subscriptions = manager.get_has_unit_sub_ununit_topic_list();
        assert_eq!(nonunit_subscriptions.topic_list, vec![CheetahString::from("sub")]);
        assert_eq!(nonunit_subscriptions.broker_addr, None);
    }

    fn test_route_manager_with_config(
        config: crate::NamesrvConfig,
    ) -> (crate::bootstrap::NameServerBootstrap, Arc<RouteInfoManager>) {
        static OWNER: OnceLock<RuntimeOwner> = OnceLock::new();
        let service_context = OWNER
            .get_or_init(|| {
                RuntimeOwner::plan(RuntimeConfig::server_default("namesrv-route-snapshot-test"))
                    .expect("runtime configuration is valid")
                    .build()
                    .expect("test runtime owner should build")
            })
            .root_context()
            .component("namesrv");
        let bootstrap = Builder::new(service_context, TelemetryHandle::noop())
            .set_name_server_config(config)
            .build();
        let manager = bootstrap.runtime_inner().route_info_manager();
        (bootstrap, manager)
    }

    fn registration_wrapper(topic: &CheetahString, version: i64, queues: u32) -> TopicConfigAndMappingSerializeWrapper {
        registration_wrapper_with_topics(version, &[(topic, queues)])
    }

    fn test_broker_session(remote_addr: SocketAddr) -> BrokerSession {
        static NEXT_SESSION_OWNER: AtomicU64 = AtomicU64::new(20_000);
        let owner_id = NEXT_SESSION_OWNER.fetch_add(1, Ordering::Relaxed);
        BrokerSession::for_test(
            session_id_for_test(owner_id),
            CheetahString::from_string(format!("transport-session-{owner_id}")),
            remote_addr,
        )
    }

    fn registration_wrapper_with_topics(
        version: i64,
        topics: &[(&CheetahString, u32)],
    ) -> TopicConfigAndMappingSerializeWrapper {
        let mut wrapper = TopicConfigAndMappingSerializeWrapper::default();
        wrapper.topic_config_serialize_wrapper.data_version = DataVersion::with_values(version, version, version);
        for (topic, queues) in topics {
            wrapper.topic_config_serialize_wrapper.topic_config_table.insert(
                (*topic).clone(),
                TopicConfig::with_perm((*topic).clone(), *queues, *queues, 6),
            );
        }
        wrapper
    }

    // NOTE: Integration tests for RouteInfoManager require complex setup.
    // Unit tests for underlying components are in their respective modules:
    // - TopicQueueTable: route::tables::topic_table::tests (8 tests)
    // - BrokerAddrTable: route::tables::broker_table::tests (7 tests)
    // - ClusterAddrTable: route::tables::cluster_table::tests (7 tests)
    // - BrokerLiveTable: route::tables::live_table::tests (7 tests)
    // - Error handling: route::error::tests (5 tests)
    //
    // Total: 34 tests covering all table operations.

    fn delta_route_manager() -> (crate::bootstrap::NameServerBootstrap, Arc<RouteInfoManager>) {
        test_route_manager_with_config(crate::NamesrvConfig {
            enable_registration_delta: true,
            ..Default::default()
        })
    }

    fn master_registration(
        cluster_name: &CheetahString,
        broker_name: &CheetahString,
        topic_config_wrapper: TopicConfigAndMappingSerializeWrapper,
    ) -> BrokerRegistration {
        let broker_addr = CheetahString::from_static_str("127.0.0.1:10911");
        BrokerRegistration {
            cluster_name: cluster_name.clone(),
            broker_addr: broker_addr.clone(),
            broker_name: broker_name.clone(),
            broker_id: mix_all::MASTER_ID,
            ha_server_addr: broker_addr,
            zone_name: None,
            timeout_millis: Some(60_000),
            enable_acting_master: Some(false),
            topic_config_wrapper: routing_topics_from_fixture(topic_config_wrapper),
            filter_server_list: Vec::new(),
            broker_session: test_broker_session(SocketAddr::from(([127, 0, 0, 1], 10911))),
        }
    }

    #[tokio::test]
    async fn unchanged_registration_adds_the_topics_its_presence_check_found_missing() {
        let (_bootstrap, manager) = delta_route_manager();
        let cluster_name = CheetahString::from_static_str("presence-cluster");
        let broker_name = CheetahString::from_static_str("presence-broker");
        let present = CheetahString::from_static_str("presence-present");
        let missing = CheetahString::from_static_str("presence-missing");
        manager
            .register_broker_cooperatively(master_registration(
                &cluster_name,
                &broker_name,
                registration_wrapper_with_topics(1, &[(&present, 4)]),
            ))
            .await
            .expect("first registration should succeed");
        let present_version = manager.topic_route_snapshot_version(present.as_str());

        // Same data version, one more topic: only the presence check can find it.
        let unchanged = master_registration(
            &cluster_name,
            &broker_name,
            registration_wrapper_with_topics(1, &[(&present, 4), (&missing, 4)]),
        );
        let presence = manager
            .topic_queue_presence(&unchanged)
            .await
            .expect("an unchanged master registration checks topic presence");
        assert_eq!(presence.missing_topics(), std::slice::from_ref(&missing));
        manager
            .register_broker_cooperatively(unchanged)
            .await
            .expect("unchanged registration should succeed");

        assert!(manager.topic_queue_table.contains_queue(&missing, &broker_name));
        assert!(manager.topic_route_snapshot_version(missing.as_str()).is_some());
        assert_eq!(
            manager.topic_route_snapshot_version(present.as_str()),
            present_version,
            "a topic the broker already had is not republished"
        );
    }

    #[tokio::test]
    async fn unchanged_registration_rechecks_every_topic_when_a_mutation_overtakes_its_presence_check() {
        let (_bootstrap, manager) = delta_route_manager();
        let cluster_name = CheetahString::from_static_str("overtaken-cluster");
        let broker_name = CheetahString::from_static_str("overtaken-broker");
        let kept = CheetahString::from_static_str("overtaken-kept");
        let deleted = CheetahString::from_static_str("overtaken-deleted");
        let wrapper = || registration_wrapper_with_topics(1, &[(&kept, 4), (&deleted, 4)]);
        manager
            .register_broker_cooperatively(master_registration(&cluster_name, &broker_name, wrapper()))
            .await
            .expect("first registration should succeed");

        let mut unchanged = master_registration(&cluster_name, &broker_name, wrapper());
        let presence = manager
            .topic_queue_presence(&unchanged)
            .await
            .expect("an unchanged master registration checks topic presence");
        assert!(presence.missing_topics().is_empty());
        // Completes between the presence check and the registration's hold of the gate.
        manager.delete_topic(deleted.clone(), Some(cluster_name.clone()));
        assert!(!manager.topic_queue_table.contains_queue(&deleted, &broker_name));

        let apply_result = {
            let route_mutation = manager.route_mutations.begin_mutation();
            manager
                .apply_broker_registration(
                    &route_mutation,
                    &tracing::Span::none(),
                    &mut unchanged,
                    Some(&presence),
                    None,
                )
                .expect("unchanged registration should apply")
        };
        let BrokerRegistrationApplyResult::Applied(applied) = apply_result else {
            panic!("an unchanged registration is not refused");
        };
        assert!(
            manager.topic_queue_table.contains_queue(&deleted, &broker_name),
            "the stale presence check must not hide the queue the delete removed"
        );
        assert!(applied.dirty_topics.contains(&deleted));
    }

    #[tokio::test]
    async fn unchanged_registration_with_a_verified_topic_set_rechecks_after_a_queue_removal() {
        let (_bootstrap, manager) = delta_route_manager();
        let cluster_name = CheetahString::from_static_str("verified-cluster");
        let broker_name = CheetahString::from_static_str("verified-broker");
        let kept = CheetahString::from_static_str("verified-kept");
        let deleted = CheetahString::from_static_str("verified-deleted");
        let wrapper = || registration_wrapper_with_topics(1, &[(&kept, 4), (&deleted, 4)]);
        manager
            .register_broker_cooperatively(master_registration(&cluster_name, &broker_name, wrapper()))
            .await
            .expect("first registration should succeed");
        let topic_set = manager.verified_topic_sets.fingerprint([&deleted, &kept]);
        let removal_epoch = manager.topic_queue_table.queue_removal_epoch();
        assert!(
            manager
                .verified_topic_sets
                .is_verified(&broker_name, topic_set, removal_epoch),
            "the first registration verifies its topic set"
        );
        assert!(!manager.verified_topic_sets.is_verified(
            &broker_name,
            manager.verified_topic_sets.fingerprint([&kept]),
            removal_epoch
        ));

        // The delete keeps the broker's data version, so only the removal epoch tells the next
        // registration that a queue of its verified topic set is gone.
        manager.delete_topic(deleted.clone(), Some(cluster_name.clone()));
        assert!(!manager.topic_queue_table.contains_queue(&deleted, &broker_name));
        let unchanged = master_registration(&cluster_name, &broker_name, wrapper());
        let presence = manager
            .topic_queue_presence(&unchanged)
            .await
            .expect("an unchanged master registration checks topic presence");
        assert_eq!(presence.missing_topics(), std::slice::from_ref(&deleted));
        manager
            .register_broker_cooperatively(unchanged)
            .await
            .expect("unchanged registration should succeed");
        assert!(manager.topic_queue_table.contains_queue(&deleted, &broker_name));
        assert!(manager.topic_route_snapshot_version(deleted.as_str()).is_some());
        assert!(manager.verified_topic_sets.is_verified(
            &broker_name,
            topic_set,
            manager.topic_queue_table.queue_removal_epoch()
        ));
    }

    #[tokio::test]
    async fn a_registration_dropped_between_publication_chunks_still_publishes_every_route() {
        let (_bootstrap, manager) = delta_route_manager();
        let cluster_name = CheetahString::from_static_str("chunked-cluster");
        let broker_name = CheetahString::from_static_str("chunked-broker");
        let topics = (0..cooperative::ROUTE_PUBLISH_CHUNK * 3)
            .map(|index| CheetahString::from_string(format!("chunked-topic-{index}")))
            .collect::<Vec<_>>();
        let topic_queues = topics.iter().map(|topic| (topic, 4)).collect::<Vec<_>>();
        let registration = master_registration(
            &cluster_name,
            &broker_name,
            registration_wrapper_with_topics(1, &topic_queues),
        );
        let published = |manager: &RouteInfoManager| {
            topics
                .iter()
                .filter(|topic| manager.topic_route_snapshot_version(topic.as_str()).is_some())
                .count()
        };

        let mut registration = Box::pin(manager.register_broker_cooperatively(registration));
        let mut context = std::task::Context::from_waker(futures::task::noop_waker_ref());
        assert!(
            std::future::Future::poll(registration.as_mut(), &mut context).is_pending(),
            "publication yields between chunks"
        );
        let published_before_drop = published(&manager);
        assert!(
            published_before_drop > 0 && published_before_drop < topics.len(),
            "one chunk is published before the first yield, got {published_before_drop}"
        );

        drop(registration);
        assert_eq!(published(&manager), topics.len());
    }

    #[test]
    fn test_default_broker_timeout() {
        assert_eq!(DEFAULT_BROKER_CHANNEL_EXPIRED_TIME, 1000 * 60 * 2);
    }

    #[tokio::test]
    async fn unchanged_and_split_registrations_publish_only_missing_routes() {
        let runtime_context = RuntimeContext::from_current("namesrv-registration-delta-test");
        let config = crate::NamesrvConfig {
            enable_registration_delta: true,
            ..Default::default()
        };
        let bootstrap = Builder::new(runtime_context.service_context("namesrv"), TelemetryHandle::noop())
            .set_name_server_config(config)
            .build();
        let manager = bootstrap.runtime_inner().route_info_manager();
        let harness = LocalChannelHarness::new(
            runtime_context
                .service_context("namesrv-registration-channel")
                .task_group()
                .clone(),
        )
        .await
        .expect("test channel should build");
        let cluster_name = CheetahString::from_static_str("delta-cluster");
        let broker_name = CheetahString::from_static_str("delta-broker");
        let broker_addr = CheetahString::from_static_str("127.0.0.1:10911");
        let topic = CheetahString::from_static_str("delta-topic");
        let second_topic = CheetahString::from_static_str("delta-topic-two");
        let broker_addr_info = BrokerAddrInfo::new(cluster_name.clone(), broker_addr.clone());
        let broker_session = test_broker_session(harness.remote_address());

        manager
            .register_broker_session(
                cluster_name.clone(),
                broker_addr.clone(),
                broker_name.clone(),
                mix_all::MASTER_ID,
                broker_addr.clone(),
                None,
                Some(60_000),
                Some(false),
                registration_wrapper(&topic, 1, 4),
                Vec::new(),
                broker_session.clone(),
            )
            .expect("first registration should succeed");
        let first_version = manager
            .topic_route_snapshot_version(topic.as_str())
            .expect("first registration should publish the route");
        let first_live = manager
            .broker_live_table
            .get(&broker_addr_info)
            .expect("first registration should create live info");

        manager
            .register_broker_session(
                cluster_name.clone(),
                broker_addr.clone(),
                broker_name.clone(),
                mix_all::MASTER_ID,
                broker_addr.clone(),
                None,
                Some(60_000),
                Some(false),
                registration_wrapper(&topic, 1, 4),
                Vec::new(),
                broker_session.clone(),
            )
            .expect("unchanged registration should succeed");

        assert_eq!(
            manager.topic_route_snapshot_version(topic.as_str()),
            Some(first_version)
        );
        let second_live = manager
            .broker_live_table
            .get(&broker_addr_info)
            .expect("unchanged registration should retain live info");
        assert!(Arc::ptr_eq(&first_live, &second_live));
        assert_eq!(second_live.heartbeat_generation(), 1);

        manager
            .register_broker_session(
                cluster_name,
                broker_addr.clone(),
                broker_name,
                mix_all::MASTER_ID,
                broker_addr,
                None,
                Some(60_000),
                Some(false),
                registration_wrapper(&second_topic, 1, 8),
                Vec::new(),
                broker_session,
            )
            .expect("changed registration should succeed");
        assert_eq!(
            manager.topic_route_snapshot_version(topic.as_str()),
            Some(first_version)
        );
        assert!(manager
            .topic_route_snapshot_version(second_topic.as_str())
            .is_some_and(|version| version > first_version));

        harness.channel().connection_ref().close();
        drop(manager);
        drop(bootstrap);
        drop(harness);
        tokio::task::yield_now().await;
        let _ = runtime_context.shutdown_tasks(std::time::Duration::from_secs(1)).await;
    }

    #[tokio::test]
    async fn slave_learns_the_master_only_while_the_master_is_live() {
        let (_bootstrap, manager) = test_route_manager();
        let runtime_context = RuntimeContext::from_current("namesrv-slave-master-test");
        // Each broker registers over its own connection, as in a real cluster.
        let mut harnesses = Vec::new();
        for channel in ["namesrv-master-channel", "namesrv-slave-channel"] {
            harnesses.push(
                LocalChannelHarness::new(runtime_context.service_context(channel).task_group().clone())
                    .await
                    .expect("test channel should build"),
            );
        }
        let cluster_name = CheetahString::from_static_str("ha-cluster");
        let broker_name = CheetahString::from_static_str("ha-broker");
        let master_addr = CheetahString::from_static_str("127.0.0.1:10911");
        let master_ha_addr = CheetahString::from_static_str("127.0.0.1:10912");
        let slave_addr = CheetahString::from_static_str("127.0.0.1:20911");
        // A first registration that carries a single topic is refused under an existing broker
        // name (Java does the same), so the brokers register two topics.
        let topics = [
            CheetahString::from_static_str("ha-topic"),
            CheetahString::from_static_str("ha-topic-two"),
        ];
        let register = |broker_addr: &CheetahString, broker_id: u64, ha_server_addr: &CheetahString| {
            manager
                .register_broker_session(
                    cluster_name.clone(),
                    broker_addr.clone(),
                    broker_name.clone(),
                    broker_id,
                    ha_server_addr.clone(),
                    None,
                    Some(60_000),
                    Some(false),
                    registration_wrapper_with_topics(1, &[(&topics[0], 4), (&topics[1], 4)]),
                    Vec::new(),
                    test_broker_session(harnesses[usize::from(broker_id != mix_all::MASTER_ID)].remote_address()),
                )
                .expect("registration should succeed")
                .expect("registration should be accepted")
        };

        let before_master = register(&slave_addr, 1, &slave_addr);
        assert!(before_master.master_addr.is_empty());
        assert!(before_master.ha_server_addr.is_empty());

        register(&master_addr, mix_all::MASTER_ID, &master_ha_addr);
        let master_live = register(&slave_addr, 1, &slave_addr);
        assert_eq!(master_live.master_addr, master_addr);
        assert_eq!(master_live.ha_server_addr, master_ha_addr);

        // The master stays in the broker table but has stopped heartbeating.
        manager
            .broker_live_table
            .remove(&BrokerAddrInfo::new(cluster_name.clone(), master_addr.clone()))
            .expect("the master should be live before removal");
        let master_not_live = register(&slave_addr, 1, &slave_addr);
        assert!(master_not_live.master_addr.is_empty());
        assert!(master_not_live.ha_server_addr.is_empty());
    }

    #[test]
    fn route_views_share_base_data_and_preserve_the_owned_api() {
        let (_bootstrap, manager) = test_route_manager();
        let cluster_name = CheetahString::from_static_str("shared-view-cluster");
        let broker_name = CheetahString::from_static_str("shared-view-broker");
        let broker_addr = CheetahString::from_static_str("127.0.0.1:20911");
        let topic = CheetahString::from_static_str("shared-view-topic");

        manager
            .cluster_addr_table
            .add_broker(cluster_name.clone(), broker_name.clone());
        manager.broker_addr_table.insert(
            broker_name.clone(),
            BrokerData::new(
                cluster_name,
                broker_name.clone(),
                HashMap::from([(mix_all::MASTER_ID, broker_addr)]),
                None,
            ),
        );
        manager.register_topic(topic.clone(), vec![QueueData::new(broker_name, 4, 4, 6, 0)]);

        let first = expect_found(
            manager.load_topic_route_view(topic.as_str()),
            "first shared view should exist",
        );
        let second = expect_found(
            manager.load_topic_route_view(topic.as_str()),
            "second shared view should exist",
        );
        let owned = expect_found(
            manager.pickup_topic_route_data(topic.as_str()),
            "the owned API should return a route",
        );

        assert_eq!(first.variant(), crate::route::topic_route_snapshot::RouteVariant::Base);
        assert_eq!(first.version(), second.version());
        assert!(Arc::ptr_eq(first.route_data(), second.route_data()));
        assert_eq!(first.route_data().as_ref(), &owned);
    }

    #[test]
    fn route_snapshot_hides_unregister_intermediate_state() {
        let (_bootstrap, manager) = test_route_manager();
        let cluster_name = CheetahString::from_static_str("snapshot-cluster");
        let broker_name = CheetahString::from_static_str("snapshot-broker");
        let broker_addr = CheetahString::from_static_str("127.0.0.1:10911");
        let topic = CheetahString::from_static_str("snapshot-topic");

        manager
            .cluster_addr_table
            .add_broker(cluster_name.clone(), broker_name.clone());
        manager.broker_addr_table.insert(
            broker_name.clone(),
            BrokerData::new(
                cluster_name.clone(),
                broker_name.clone(),
                HashMap::from([(mix_all::MASTER_ID, broker_addr.clone())]),
                None,
            ),
        );
        manager.register_topic(topic.clone(), vec![QueueData::new(broker_name.clone(), 4, 4, 6, 0)]);

        let first_version = manager
            .topic_route_snapshot_version(topic.as_str())
            .expect("registering the topic should publish a snapshot");
        let route_before_rejected_update = expect_found(
            manager.pickup_topic_route_data(topic.as_str()),
            "registered topic should have a route",
        );
        manager.register_topic(
            topic.clone(),
            vec![QueueData::new(
                CheetahString::from_static_str("missing-broker"),
                8,
                8,
                6,
                0,
            )],
        );
        assert_eq!(
            manager.topic_route_snapshot_version(topic.as_str()),
            Some(first_version)
        );
        assert_eq!(
            expect_found(
                manager.pickup_topic_route_data(topic.as_str()),
                "rejected update must preserve the old snapshot",
            ),
            route_before_rejected_update
        );

        assert_eq!(manager.wipe_write_perm_of_broker_by_lock(broker_name.to_string()), 1);
        let second_version = manager
            .topic_route_snapshot_version(topic.as_str())
            .expect("permission mutation should republish the topic");
        assert!(second_version > first_version);

        let initial_route = expect_found(
            manager.pickup_topic_route_data(topic.as_str()),
            "registered topic should have a complete route",
        );
        assert_eq!(initial_route.queue_datas.len(), 1);
        assert_eq!(initial_route.broker_datas.len(), 1);
        assert!(!PermName::is_writeable(initial_route.queue_datas[0].perm()));

        let mutation_paused = Arc::new(Barrier::new(2));
        let resume_mutation = Arc::new(Barrier::new(2));
        let management_cluster = cluster_name.clone();
        manager.set_before_topic_cleanup_hook({
            let mutation_paused = Arc::clone(&mutation_paused);
            let resume_mutation = Arc::clone(&resume_mutation);
            Arc::new(move || {
                mutation_paused.wait();
                resume_mutation.wait();
            })
        });

        let unregister_manager = Arc::clone(&manager);
        let unregister_thread = std::thread::spawn(move || {
            unregister_manager.un_register_broker(vec![UnRegisterBrokerRequestHeader {
                cluster_name,
                broker_addr,
                broker_name,
                broker_id: mix_all::MASTER_ID,
            }]);
        });

        mutation_paused.wait();
        let route_while_unregistration_is_paused = manager.pickup_topic_route_data(topic.as_str());
        let (management_result_tx, management_result_rx) = std::sync::mpsc::sync_channel(1);
        let management_manager = Arc::clone(&manager);
        let management_thread = std::thread::spawn(move || {
            management_result_tx
                .send(management_manager.get_topics_by_cluster(management_cluster.as_str()))
                .expect("management result receiver should remain available");
        });
        assert!(matches!(
            management_result_rx.recv_timeout(std::time::Duration::from_millis(25)),
            Err(std::sync::mpsc::RecvTimeoutError::Timeout)
        ));
        resume_mutation.wait();
        unregister_thread.join().expect("unregister thread should not panic");
        let management_result = management_result_rx
            .recv_timeout(std::time::Duration::from_secs(1))
            .expect("management read should complete after mutation publication");
        management_thread.join().expect("management thread should not panic");

        let route_while_unregistration_is_paused = expect_found(
            route_while_unregistration_is_paused,
            "an unpublished unregister mutation must leave the complete old route visible",
        );
        assert_eq!(route_while_unregistration_is_paused, initial_route);
        assert_eq!(
            management_result.expect_err("cluster should not exist").code(),
            rocketmq_error::ROUTE_CLUSTER_NOT_FOUND.code()
        );
        assert!(matches!(
            manager.pickup_topic_route_data(topic.as_str()),
            Ok(TopicRouteLookupStatus::NotFound)
        ));
    }

    #[test]
    fn route_snapshot_republishes_filter_mapping_and_delete_changes() {
        let (_bootstrap, manager) = test_route_manager();
        let cluster_name = CheetahString::from_static_str("snapshot-metadata-cluster");
        let broker_name = CheetahString::from_static_str("snapshot-metadata-broker");
        let broker_addr = CheetahString::from_static_str("127.0.0.2:10911");
        let filter_server = CheetahString::from_static_str("127.0.0.2:12000");
        let topic = CheetahString::from_static_str("snapshot-metadata-topic");

        manager
            .cluster_addr_table
            .add_broker(cluster_name.clone(), broker_name.clone());
        manager.broker_addr_table.insert(
            broker_name.clone(),
            BrokerData::new(
                cluster_name.clone(),
                broker_name.clone(),
                HashMap::from([(mix_all::MASTER_ID, broker_addr.clone())]),
                None,
            ),
        );
        manager.register_topic(topic.clone(), vec![QueueData::new(broker_name.clone(), 4, 4, 6, 0)]);
        let initial_version = manager
            .topic_route_snapshot_version(topic.as_str())
            .expect("topic registration should publish a snapshot");

        {
            let mutation = manager.route_mutations.begin_mutation();
            manager.filter_server_table.register(
                Arc::new(BrokerAddrInfo::new(cluster_name, broker_addr.clone())),
                vec![filter_server.clone()],
            );
            manager.topic_queue_mapping_info_table.register(
                topic.clone(),
                broker_name.clone(),
                Arc::new(TopicQueueMappingInfo::new(topic.clone(), 4, broker_name.clone(), 1)),
            );
            manager.publish_topic_route_snapshots(&mutation, HashSet::from([topic.clone()]));
        }

        let metadata_version = manager
            .topic_route_snapshot_version(topic.as_str())
            .expect("metadata mutation should republish the snapshot");
        assert!(metadata_version > initial_version);
        let route = expect_found(
            manager.pickup_topic_route_data(topic.as_str()),
            "metadata update should keep a complete route",
        );
        assert_eq!(route.filter_server_table.get(&broker_addr), Some(&vec![filter_server]));
        assert!(route
            .topic_queue_mapping_by_broker
            .as_ref()
            .is_some_and(|mapping| mapping.contains_key(&broker_name)));

        manager.delete_topic(topic.clone(), None);
        assert!(matches!(
            manager.pickup_topic_route_data(topic.as_str()),
            Ok(TopicRouteLookupStatus::NotFound)
        ));
    }

    #[test]
    fn missing_topic_is_an_explicit_normal_lookup_status() {
        let (_bootstrap, manager) = test_route_manager();

        assert!(matches!(
            manager.pickup_topic_route_data("missing-topic"),
            Ok(TopicRouteLookupStatus::NotFound)
        ));
        assert!(matches!(
            manager.load_topic_route_view("missing-topic"),
            Ok(TopicRouteLookupStatus::NotFound)
        ));
    }

    #[tokio::test]
    async fn mass_expiry_uses_known_identity() {
        let (_bootstrap, manager) = test_route_manager();
        let cluster_name = CheetahString::from_static_str("mass-expiry-cluster");
        const BROKER_COUNT: usize = 128;

        for index in 0..BROKER_COUNT {
            let broker_name = CheetahString::from_string(format!("mass-expiry-broker-{index}"));
            let broker_addr = CheetahString::from_string(format!("127.0.1.1:{}", 10_000 + index));
            manager
                .cluster_addr_table
                .add_broker(cluster_name.clone(), broker_name.clone());
            manager.broker_addr_table.insert(
                broker_name.clone(),
                BrokerData::new(
                    cluster_name.clone(),
                    broker_name.clone(),
                    HashMap::from([(mix_all::MASTER_ID, broker_addr.clone())]),
                    None,
                ),
            );
            let broker_addr_info = Arc::new(BrokerAddrInfo::new(cluster_name.clone(), broker_addr));
            manager.broker_live_table.register(
                broker_addr_info,
                BrokerLiveInfo::new(
                    0,
                    DataVersion::default(),
                    SocketAddr::from(([127, 0, 1, 1], (10_000 + index) as u16)),
                    CheetahString::from_string(format!("mass-expiry-channel-{index}")),
                )
                .with_timeout(1)
                .with_broker_identity(broker_name, mix_all::MASTER_ID),
            );
        }

        assert_eq!(manager.scan_not_active_broker(), BROKER_COUNT);
        assert_eq!(manager.un_register_service.queue_length(), BROKER_COUNT);
    }

    #[tokio::test]
    async fn active_expiry_index_finds_deadlines_without_safety_scan() {
        let config = crate::NamesrvConfig {
            expiry_index_mode: crate::config::ExpiryIndexMode::Active,
            ..Default::default()
        };
        let (_bootstrap, manager) = test_route_manager_with_config(config);
        let cluster_name = CheetahString::from_static_str("indexed-expiry-cluster");
        let broker_name = CheetahString::from_static_str("indexed-expiry-broker");
        let broker_addr = CheetahString::from_static_str("127.0.3.1:10911");
        manager
            .cluster_addr_table
            .add_broker(cluster_name.clone(), broker_name.clone());
        manager.broker_addr_table.insert(
            broker_name.clone(),
            BrokerData::new(
                cluster_name.clone(),
                broker_name.clone(),
                HashMap::from([(mix_all::MASTER_ID, broker_addr.clone())]),
                None,
            ),
        );
        manager.broker_live_table.register(
            Arc::new(BrokerAddrInfo::new(cluster_name, broker_addr)),
            BrokerLiveInfo::new(
                0,
                DataVersion::default(),
                SocketAddr::from(([127, 0, 3, 1], 10911)),
                CheetahString::from_static_str("indexed-expiry-channel"),
            )
            .with_timeout(1)
            .with_broker_identity(broker_name, mix_all::MASTER_ID),
        );
        manager
            .last_expiry_safety_scan
            .store(current_millis(), Ordering::Release);

        assert_eq!(manager.scan_not_active_broker(), 1);
        assert_eq!(manager.un_register_service.queue_length(), 1);
    }

    #[test]
    fn duplicate_channel_destroy_is_idempotent_and_stale_event_cannot_delete_new_registration() {
        let (_bootstrap, manager) = test_route_manager();
        let cluster_name = CheetahString::from_static_str("channel-fence-cluster");
        let broker_name = CheetahString::from_static_str("channel-fence-broker");
        let broker_addr = CheetahString::from_static_str("127.0.2.1:10911");
        let broker_addr_info = Arc::new(BrokerAddrInfo::new(cluster_name.clone(), broker_addr.clone()));
        let new_channel_id = CheetahString::from_static_str("new-channel");
        manager
            .cluster_addr_table
            .add_broker(cluster_name.clone(), broker_name.clone());
        manager.broker_addr_table.insert(
            broker_name.clone(),
            BrokerData::new(
                cluster_name.clone(),
                broker_name.clone(),
                HashMap::from([(mix_all::MASTER_ID, broker_addr.clone())]),
                None,
            ),
        );
        manager.broker_live_table.register(
            Arc::clone(&broker_addr_info),
            BrokerLiveInfo::new(
                current_millis(),
                DataVersion::default(),
                SocketAddr::from(([127, 0, 2, 1], 10911)),
                new_channel_id.clone(),
            )
            .with_broker_identity(broker_name.clone(), mix_all::MASTER_ID),
        );
        let header = UnRegisterBrokerRequestHeader {
            cluster_name: cluster_name.clone(),
            broker_addr: broker_addr.clone(),
            broker_name: broker_name.clone(),
            broker_id: mix_all::MASTER_ID,
        };
        let current_generation = manager
            .broker_live_table
            .get(&broker_addr_info)
            .expect("registered broker should be live")
            .generation();

        manager.un_register_broker_requests(vec![BrokerUnregistrationRequest::channel_guarded(
            header.clone(),
            CheetahString::from_static_str("old-channel"),
            current_generation,
        )]);
        assert!(manager.broker_live_table.contains(&broker_addr_info));
        assert!(manager.broker_addr_table.contains(&broker_name));

        assert!(manager
            .broker_live_table
            .update_heartbeat(&broker_addr_info, current_millis().saturating_add(1)));
        manager.un_register_broker_requests(vec![BrokerUnregistrationRequest::channel_guarded(
            header.clone(),
            new_channel_id.clone(),
            current_generation,
        )]);
        assert!(manager.broker_live_table.contains(&broker_addr_info));
        let refreshed_generation = manager
            .broker_live_table
            .get(&broker_addr_info)
            .expect("refreshed broker should still be live")
            .generation();

        manager.un_register_broker_requests(vec![
            BrokerUnregistrationRequest::channel_guarded(header.clone(), new_channel_id.clone(), refreshed_generation),
            BrokerUnregistrationRequest::channel_guarded(header, new_channel_id, refreshed_generation),
        ]);
        assert!(!manager.broker_live_table.contains(&broker_addr_info));
        assert!(!manager.broker_addr_table.contains(&broker_name));
    }

    #[test]
    fn test_choose_broker_addrs_to_notify_single_broker() {
        let mut broker_addrs = HashMap::new();
        broker_addrs.insert(0, CheetahString::from_static_str("broker0:10911"));

        let result = RouteInfoManager::choose_broker_addrs_to_notify(&broker_addrs, &None);

        // Single broker: notify all (itself)
        assert_eq!(result.len(), 1);
        assert_eq!(result[0].as_str(), "broker0:10911");
    }

    #[test]
    fn test_choose_broker_addrs_to_notify_multiple_brokers_no_offline() {
        let mut broker_addrs = HashMap::new();
        broker_addrs.insert(0, CheetahString::from_static_str("broker0:10911"));
        broker_addrs.insert(1, CheetahString::from_static_str("broker1:10911"));
        broker_addrs.insert(2, CheetahString::from_static_str("broker2:10911"));

        let result = RouteInfoManager::choose_broker_addrs_to_notify(&broker_addrs, &None);

        // Multiple brokers, no offline: notify all except min broker ID (0)
        assert_eq!(result.len(), 2);
        assert!(result.iter().any(|s| s.as_str() == "broker1:10911"));
        assert!(result.iter().any(|s| s.as_str() == "broker2:10911"));
        assert!(!result.iter().any(|s| s.as_str() == "broker0:10911"));
    }

    #[test]
    fn test_choose_broker_addrs_to_notify_with_offline() {
        let mut broker_addrs = HashMap::new();
        broker_addrs.insert(0, CheetahString::from_static_str("broker0:10911"));
        broker_addrs.insert(1, CheetahString::from_static_str("broker1:10911"));
        broker_addrs.insert(2, CheetahString::from_static_str("broker2:10911"));

        let offline = Some(CheetahString::from_static_str("broker1:10911"));
        let result = RouteInfoManager::choose_broker_addrs_to_notify(&broker_addrs, &offline);

        // With offline broker: notify all brokers (including min broker ID)
        assert_eq!(result.len(), 3);
        assert!(result.iter().any(|s| s.as_str() == "broker0:10911"));
        assert!(result.iter().any(|s| s.as_str() == "broker1:10911"));
        assert!(result.iter().any(|s| s.as_str() == "broker2:10911"));
    }

    #[test]
    fn test_choose_broker_addrs_to_notify_empty() {
        let broker_addrs = HashMap::new();
        let result = RouteInfoManager::choose_broker_addrs_to_notify(&broker_addrs, &None);

        // Empty map: no notifications
        assert_eq!(result.len(), 0);
    }
}
