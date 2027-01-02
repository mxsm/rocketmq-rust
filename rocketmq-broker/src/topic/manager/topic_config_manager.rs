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
#[cfg(feature = "rocksdb_store")]
use std::path::Path;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Instant;

use crate::config::broker_config::BrokerConfig;
use crate::config::config_manager::ConfigManager;
use arc_swap::ArcSwap;
use cheetah_string::CheetahString;
use dashmap::DashMap;
use rocketmq_model::common::attribute::attribute_util::AttributeUtil;
use rocketmq_model::common::attribute::topic_attributes::TopicAttributes;
use rocketmq_model::common::attribute::Attribute;
use rocketmq_model::common::config::TopicConfig;
use rocketmq_model::common::constant::PermName;
use rocketmq_model::common::mix_all;
use rocketmq_model::common::pop_ack_constants::PopAckConstants;
use rocketmq_model::common::topic::TopicValidator;
use rocketmq_model::utils::serde_json_utils::SerdeJsonUtils;
use rocketmq_protocol::protocol::body::kv_table::KVTable;
use rocketmq_protocol::protocol::body::supervised_mutation::ExpectedState;
use rocketmq_protocol::protocol::body::topic_info_wrapper::topic_config_wrapper::TopicConfigAndMappingSerializeWrapper;
use rocketmq_protocol::protocol::body::topic_info_wrapper::TopicConfigSerializeWrapper;
use rocketmq_protocol::protocol::data_version_facade::DataVersionExt;
use rocketmq_protocol::protocol::static_topic::topic_queue_mapping_info::TopicQueueMappingInfo;
use rocketmq_protocol::protocol::DataVersion;
use rocketmq_protocol::protocol::RemotingSerializable;
use rocketmq_runtime::common::file_utils;
use rocketmq_store::MessageStoreConfig;
use rocketmq_store::TIMER_TOPIC;
use tracing::error;
use tracing::info;
use tracing::warn;

use crate::broker_path_config_helper::get_topic_config_path;
#[cfg(feature = "rocksdb_store")]
use crate::config::rocksdb_manager::RocksDbBrokerConfigManager;
use crate::metrics::broker_metrics_manager::BrokerMetricsManager;
use crate::topic::manager::full_registration::FullRegistrationSnapshot;

#[cfg(feature = "tieredstore")]
use rocketmq_model::common::attribute::topic_attributes::TieredTopicPolicy;

#[cfg(feature = "tieredstore")]
type TieredTopicUpdate = dyn Fn(&str, i64, TieredTopicPolicy) -> bool + Send + Sync;

pub(crate) struct TopicConfigManager {
    #[cfg(feature = "tieredstore")]
    tiered_update: parking_lot::RwLock<Option<Box<TieredTopicUpdate>>>,
    topic_config_table: Arc<DashMap<CheetahString, Arc<TopicConfig>>>,
    topic_config_snapshot: ArcSwap<HashMap<CheetahString, Arc<TopicConfig>>>,
    metadata_transition: parking_lot::Mutex<DataVersion>,
    supervised_dirty_topics: DashMap<CheetahString, u64>,
    persist_lock: Arc<parking_lot::Mutex<()>>,
    config_file_path: String,
    cluster_reply_topic: Option<CheetahString>,
    real_time_persist_rocksdb_config: AtomicBool,
    broker_metrics_manager: Option<Arc<BrokerMetricsManager>>,
    #[cfg(feature = "rocksdb_store")]
    rocksdb_config_manager: Option<Arc<RocksDbBrokerConfigManager>>,
}

#[derive(Clone, Debug)]
pub(crate) struct TopicConfigUpdate {
    pub(crate) topic_config: Arc<TopicConfig>,
    pub(crate) data_version: DataVersion,
    pub(crate) changed: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum TopicConfigCasError {
    VersionUnavailable,
    VersionExhausted,
    PersistenceDirty { actual_version: u64 },
}

#[derive(Clone, Debug)]
pub(crate) enum TopicConfigCompareAndSetStatus {
    Applied(TopicConfigUpdate),
    TopicNotFound,
    VersionConflict { expected_version: u64, actual_version: u64 },
    NoChange,
    StateConflict { actual_version: Option<u64> },
}

pub(crate) struct TopicConfigCreation {
    pub(crate) topic_config: Arc<TopicConfig>,
    pub(crate) update: Option<TopicConfigUpdate>,
    pub(crate) register: bool,
    pub(crate) created: bool,
}

impl TopicConfigManager {
    #[inline]
    pub(crate) fn record_topic_create_latency(&self, start_time: Instant) {
        if let Some(metrics) = self.broker_metrics_manager.as_ref() {
            metrics.record_topic_create_time(start_time.elapsed().as_millis().min(u64::MAX as u128) as u64);
        }
    }

    const SCHEDULE_TOPIC_QUEUE_NUM: u32 = 18;

    /// Reconciles topic metadata after the runtime policy generation is committed.
    ///
    /// This operation intentionally runs after the atomic policy publication: topic
    /// persistence and NameServer registration are distributed side effects and are
    /// not presented as part of the configuration CAS. Disabling automatic or trace
    /// topic creation remains non-destructive.
    pub(crate) fn apply_committed_runtime_broker_config(
        &self,
        current: &BrokerConfig,
        candidate: &BrokerConfig,
        state_machine_version: i64,
    ) -> bool {
        let registration_changed = current.auto_create_topic_enable != candidate.auto_create_topic_enable
            || current.broker_permission != candidate.broker_permission
            || current.topic_queue_config.default_topic_queue_nums
                != candidate.topic_queue_config.default_topic_queue_nums
            || current.trace_topic_enable != candidate.trace_topic_enable;
        if !registration_changed {
            return false;
        }

        let mut data_version = self.metadata_transition.lock();

        let auto_create_topic = CheetahString::from_static_str(TopicValidator::AUTO_CREATE_TOPIC_KEY_TOPIC);
        if candidate.auto_create_topic_enable {
            let queue_nums = candidate.topic_queue_config.default_topic_queue_nums;
            let current_topic = self
                .topic_config_table
                .get(&auto_create_topic)
                .map(|entry| entry.value().clone());
            let replacement = match current_topic.as_ref() {
                Some(current_topic)
                    if current_topic.read_queue_nums != queue_nums || current_topic.write_queue_nums != queue_nums =>
                {
                    let mut replacement = current_topic.as_ref().clone();
                    replacement.read_queue_nums = queue_nums;
                    replacement.write_queue_nums = queue_nums;
                    Some(Arc::new(replacement))
                }
                None => Some(Arc::new(TopicConfig::with_perm(
                    TopicValidator::AUTO_CREATE_TOPIC_KEY_TOPIC,
                    queue_nums,
                    queue_nums,
                    PermName::PERM_INHERIT | PermName::PERM_READ | PermName::PERM_WRITE,
                ))),
                _ => None,
            };
            if let Some(replacement) = replacement {
                self.topic_config_table.insert(auto_create_topic, replacement);
            }
        }

        if candidate.trace_topic_enable {
            let trace_topic = candidate.msg_trace_topic_name.clone();
            if !self.topic_config_table.contains_key(&trace_topic) {
                let replacement = Arc::new(TopicConfig::with_queues(trace_topic.clone(), 1, 1));
                self.topic_config_table.insert(trace_topic.clone(), replacement);
            }
            TopicValidator::add_system_topic(trace_topic);
        }

        data_version.next_version_with(state_machine_version);
        self.rebuild_topic_config_snapshot_locked();
        true
    }

    pub fn new(
        broker_config: &BrokerConfig,
        message_store_config: &MessageStoreConfig,
        init: bool,
        broker_metrics_manager: Option<Arc<BrokerMetricsManager>>,
    ) -> Self {
        let mut manager = Self {
            #[cfg(feature = "tieredstore")]
            tiered_update: parking_lot::RwLock::new(None),
            topic_config_table: Arc::new(DashMap::with_capacity(1024)),
            topic_config_snapshot: ArcSwap::from_pointee(HashMap::new()),
            metadata_transition: parking_lot::Mutex::new(DataVersion::default()),
            supervised_dirty_topics: DashMap::new(),
            persist_lock: Arc::new(parking_lot::Mutex::new(())),
            config_file_path: get_topic_config_path(broker_config.store_path_root_dir.as_str()),
            cluster_reply_topic: None,
            real_time_persist_rocksdb_config: AtomicBool::new(message_store_config.real_time_persist_rocksdb_config),
            broker_metrics_manager,
            #[cfg(feature = "rocksdb_store")]
            rocksdb_config_manager: None,
        };
        if init {
            manager.init(broker_config, message_store_config);
        }
        manager
    }

    #[cfg(feature = "rocksdb_store")]
    pub(crate) fn new_with_rocksdb_config_manager(
        broker_config: &BrokerConfig,
        message_store_config: &MessageStoreConfig,
        init: bool,
        rocksdb_config_manager: Arc<RocksDbBrokerConfigManager>,
        broker_metrics_manager: Option<Arc<BrokerMetricsManager>>,
    ) -> Self {
        let mut manager = Self::new(broker_config, message_store_config, init, broker_metrics_manager);
        manager.rocksdb_config_manager = Some(rocksdb_config_manager);
        manager
    }

    #[cfg(feature = "rocksdb_store")]
    pub(crate) fn is_rocksdb_config_enabled(&self) -> bool {
        self.rocksdb_config_manager.is_some()
    }

    #[cfg(feature = "rocksdb_store")]
    pub(crate) fn rocksdb_config_path(&self) -> Option<&Path> {
        self.rocksdb_config_manager.as_ref().map(|manager| manager.path())
    }

    #[cfg(feature = "rocksdb_store")]
    pub(crate) fn export_to_json(&self) -> crate::broker_error::BrokerResult<()> {
        let json = self.encode_pretty(true);
        if json.is_empty() {
            return Ok(());
        }
        file_utils::string_to_file(json.as_str(), self.config_file_path().as_str())
            .map_err(crate::broker_error::storage_write_source)
    }

    fn init(&mut self, broker_config: &BrokerConfig, message_store_config: &MessageStoreConfig) {
        //SELF_TEST_TOPIC
        {
            self.put_topic_config(TopicConfig::with_queues(TopicValidator::RMQ_SYS_SELF_TEST_TOPIC, 1, 1));
        }

        //auto create topic setting
        {
            if broker_config.auto_create_topic_enable {
                let default_topic_queue_nums = broker_config.topic_queue_config.default_topic_queue_nums;
                self.put_topic_config(TopicConfig::with_perm(
                    TopicValidator::AUTO_CREATE_TOPIC_KEY_TOPIC,
                    default_topic_queue_nums,
                    default_topic_queue_nums,
                    PermName::PERM_INHERIT | PermName::PERM_READ | PermName::PERM_WRITE,
                ));
            }
        }
        {
            self.put_topic_config(TopicConfig::with_queues(
                TopicValidator::RMQ_SYS_BENCHMARK_TOPIC,
                1024,
                1024,
            ));
        }
        {
            let topic = broker_config.broker_identity.broker_cluster_name.to_string();
            TopicValidator::add_system_topic(topic.as_str());
            let mut config = TopicConfig::new(topic);
            let mut perm = PermName::PERM_INHERIT;
            if broker_config.cluster_topic_enable {
                perm |= PermName::PERM_READ | PermName::PERM_WRITE;
            }
            config.perm = perm;
            self.put_topic_config(config);
        }

        {
            let topic = broker_config.broker_identity.broker_name.to_string();
            TopicValidator::add_system_topic(topic.as_str());
            let mut config = TopicConfig::new(topic);
            config.write_queue_nums = 1;
            config.read_queue_nums = 1;
            let mut perm = PermName::PERM_INHERIT;
            if broker_config.broker_topic_enable {
                perm |= PermName::PERM_READ | PermName::PERM_WRITE;
            }
            config.perm = perm;
            self.put_topic_config(config);
        }

        {
            self.put_topic_config(TopicConfig::with_queues(
                TopicValidator::RMQ_SYS_OFFSET_MOVED_EVENT,
                1,
                1,
            ));
        }

        {
            self.put_topic_config(TopicConfig::with_queues(
                TopicValidator::RMQ_SYS_SCHEDULE_TOPIC,
                Self::SCHEDULE_TOPIC_QUEUE_NUM,
                Self::SCHEDULE_TOPIC_QUEUE_NUM,
            ));
        }

        {
            if broker_config.trace_topic_enable {
                let topic = broker_config.msg_trace_topic_name.clone();
                TopicValidator::add_system_topic(topic.as_str());
                self.put_topic_config(TopicConfig::with_queues(topic, 1, 1));
            }
        }

        {
            let topic = CheetahString::from(mix_all::get_reply_topic(
                &broker_config.broker_identity.broker_cluster_name,
            ));
            self.cluster_reply_topic = Some(topic.clone());
            TopicValidator::add_system_topic(topic.clone());
            self.put_topic_config(TopicConfig::with_queues(topic, 1, 1));
        }

        {
            let topic =
                PopAckConstants::build_cluster_revive_topic(broker_config.broker_identity.broker_cluster_name.as_str());
            TopicValidator::add_system_topic(topic.as_str());
            self.put_topic_config(TopicConfig::with_queues(
                topic,
                broker_config.revive_queue_num,
                broker_config.revive_queue_num,
            ));
        }

        {
            let topic = format!(
                "{}_{}",
                TopicValidator::SYNC_BROKER_MEMBER_GROUP_PREFIX,
                broker_config.broker_identity.broker_name,
            );
            TopicValidator::add_system_topic(topic.as_str());
            self.put_topic_config(TopicConfig::with_perm(topic, 1, 1, PermName::PERM_INHERIT));
        }

        {
            self.put_topic_config(TopicConfig::with_queues(TopicValidator::RMQ_SYS_TRANS_HALF_TOPIC, 1, 1));
        }

        {
            self.put_topic_config(TopicConfig::with_queues(
                TopicValidator::RMQ_SYS_TRANS_OP_HALF_TOPIC,
                1,
                1,
            ));
        }

        {
            if message_store_config.timer_wheel_enable {
                TopicValidator::add_system_topic(TIMER_TOPIC);
                self.put_topic_config(TopicConfig::with_queues(TIMER_TOPIC, 1, 1));
            }
        }
    }

    #[inline]
    pub fn select_topic_config(&self, topic: &CheetahString) -> Option<Arc<TopicConfig>> {
        self.topic_config_snapshot.load().get(topic).cloned()
    }

    pub(crate) fn select_topic_config_with_version(
        &self,
        topic: &CheetahString,
    ) -> Result<Option<(Arc<TopicConfig>, u64)>, TopicConfigCasError> {
        let data_version = self.metadata_transition.lock();
        let Some(topic_config) = self.topic_config_table.get(topic).map(|entry| entry.value().clone()) else {
            return Ok(None);
        };
        let version = u64::try_from(data_version.counter()).map_err(|_| TopicConfigCasError::VersionUnavailable)?;
        Ok(Some((topic_config, version)))
    }

    fn rebuild_topic_config_snapshot_locked(&self) {
        let snapshot = self
            .topic_config_table
            .iter()
            .map(|entry| (entry.key().clone(), entry.value().clone()))
            .collect::<HashMap<CheetahString, Arc<TopicConfig>>>();
        // All creation, CAS, batch and replica replacement paths publish
        // here. Compare immutable generations so an unrelated update never
        // rewrites another topic's retention.
        let previous = self.topic_config_snapshot.load();
        for (topic, config) in &snapshot {
            if !previous.get(topic).is_some_and(|old| Arc::ptr_eq(old, config)) {
                self.publish_tiered_topic(topic, config);
            }
        }
        self.topic_config_snapshot.store(Arc::new(snapshot));
    }

    fn publish_tiered_topic(&self, topic: &str, config: &TopicConfig) {
        let attribute = TopicAttributes::topic_reserve_time_attribute();
        let value = config.attributes.get(attribute.name());
        #[cfg(feature = "tieredstore")]
        if let Some(update) = self.tiered_update.read().as_ref() {
            let hours = value
                .and_then(|raw| raw.parse::<i64>().ok())
                .unwrap_or_else(|| attribute.default_value());
            if update(topic, hours, TopicAttributes::tiered_policy(&config.attributes)) {
                return;
            }
        }
        if value.is_some() {
            tracing::debug!(topic, "accepted reserve.time without an active tiered store");
        }
    }

    /// Serialize the initial replay with generation publication so an update
    /// cannot be lost or overwritten by an older startup snapshot.
    #[cfg(feature = "tieredstore")]
    pub(crate) fn bind_tiered_topics(
        &self,
        update: impl Fn(&str, i64, TieredTopicPolicy) -> bool + Send + Sync + 'static,
    ) {
        let _transition = self.metadata_transition.lock();
        *self.tiered_update.write() = Some(Box::new(update));
        for (topic, config) in self.topic_config_snapshot.load().iter() {
            self.publish_tiered_topic(topic, config);
        }
    }

    pub(crate) fn metadata_snapshot(&self) -> (HashMap<CheetahString, TopicConfig>, DataVersion) {
        let data_version = self.metadata_transition.lock();
        let topic_config_table = self
            .topic_config_table
            .iter()
            .map(|entry| (entry.key().clone(), entry.value().as_ref().clone()))
            .collect();
        (topic_config_table, data_version.clone())
    }

    pub(crate) fn topic_registration_snapshot(
        &self,
        topic_names: &[CheetahString],
    ) -> (Vec<Arc<TopicConfig>>, DataVersion) {
        let data_version = self.metadata_transition.lock();
        let topic_configs = topic_names
            .iter()
            .filter_map(|topic_name| {
                self.topic_config_table
                    .get(topic_name)
                    .map(|entry| entry.value().clone())
            })
            .collect();
        (topic_configs, data_version.clone())
    }

    /// Captures every topic configuration and reserves the versions of one full registration.
    ///
    /// With split registration enabled, one version is reserved for each full batch and one for
    /// the final request, matching the Java Broker.
    pub(crate) fn full_registration_snapshot(
        &self,
        split_registration: bool,
        split_registration_size: i32,
    ) -> FullRegistrationSnapshot {
        let mut data_version = self.metadata_transition.lock();
        let topic_configs = self
            .topic_config_table
            .iter()
            .map(|entry| entry.value().as_ref().clone())
            .collect();
        let current_data_version = data_version.clone();
        FullRegistrationSnapshot::reserve(
            topic_configs,
            split_registration,
            split_registration_size,
            current_data_version,
            || {
                data_version.next_version();
                data_version.clone()
            },
        )
    }

    pub(crate) fn update_message_store_policy(&self, message_store_config: &MessageStoreConfig) {
        self.real_time_persist_rocksdb_config
            .store(message_store_config.real_time_persist_rocksdb_config, Ordering::Release);
    }

    pub fn build_serialize_wrapper(
        &self,
        topic_config_table: HashMap<CheetahString, TopicConfig>,
        data_version: DataVersion,
    ) -> TopicConfigAndMappingSerializeWrapper {
        self.build_serialize_wrapper_with_topic_queue_map(topic_config_table, HashMap::new(), data_version)
    }

    pub fn build_serialize_wrapper_with_topic_queue_map(
        &self,
        topic_config_table: HashMap<CheetahString, TopicConfig>,
        topic_queue_mapping_info_map: HashMap<CheetahString, TopicQueueMappingInfo>,
        data_version: DataVersion,
    ) -> TopicConfigAndMappingSerializeWrapper {
        TopicConfigAndMappingSerializeWrapper {
            topic_config_serialize_wrapper: rocketmq_protocol::protocol::body::topic_info_wrapper::topic_config_wrapper::TopicConfigSerializeWrapper {
                topic_config_table,
                data_version,
            },
            topic_queue_mapping_info_map,
            ..TopicConfigAndMappingSerializeWrapper::default()
        }
    }

    #[inline]
    pub fn is_order_topic(&self, topic: &str) -> bool {
        match self.get_topic_config(topic) {
            None => false,
            Some(value) => value.order,
        }
    }

    pub fn get_topic_config(&self, topic_name: &str) -> Option<Arc<TopicConfig>> {
        self.topic_config_table.get(topic_name).as_deref().cloned()
    }

    pub(crate) fn put_topic_config(&self, topic_config: TopicConfig) -> Option<Arc<TopicConfig>> {
        let Some(topic_name) = topic_config.topic_name.clone() else {
            error!("refuse to publish topic config without a topic name");
            return None;
        };
        let _transition = self.metadata_transition.lock();
        let old = self.topic_config_table.insert(topic_name, Arc::new(topic_config));
        self.rebuild_topic_config_snapshot_locked();
        old
    }

    pub fn create_topic_in_send_message_method(
        &self,
        topic: &CheetahString,
        default_topic: &CheetahString,
        remote_address: SocketAddr,
        client_default_topic_queue_nums: i32,
        topic_sys_flag: u32,
        state_machine_version: i64,
        auto_create_topic_enable: bool,
        broker_default_topic_queue_nums: u32,
    ) -> Option<TopicConfigCreation> {
        if let Some(config) = self.get_topic_config(topic.as_str()) {
            return Some(TopicConfigCreation {
                topic_config: config,
                update: None,
                register: false,
                created: false,
            });
        }

        let update = {
            let mut data_version = self.metadata_transition.lock();
            if let Some(config) = self.topic_config_table.get(topic).map(|entry| entry.value().clone()) {
                return Some(TopicConfigCreation {
                    topic_config: config,
                    update: None,
                    register: false,
                    created: false,
                });
            }

            // Clone the default generation before writing the same DashMap so no shard guard is re-entered.
            let mut default_topic_config = match self
                .topic_config_table
                .get(default_topic)
                .map(|entry| entry.value().as_ref().clone())
            {
                Some(config) => config,
                None => {
                    warn!(
                        "Create new topic failed, because the default topic[{}] not exist. producer:[{}]",
                        default_topic, remote_address
                    );
                    return None;
                }
            };

            if default_topic == TopicValidator::AUTO_CREATE_TOPIC_KEY_TOPIC && !auto_create_topic_enable {
                default_topic_config.perm = PermName::PERM_READ | PermName::PERM_WRITE;
            }
            if default_topic == TopicValidator::AUTO_CREATE_TOPIC_KEY_TOPIC {
                default_topic_config.read_queue_nums = broker_default_topic_queue_nums;
                default_topic_config.write_queue_nums = broker_default_topic_queue_nums;
            }

            if !PermName::is_inherited(default_topic_config.perm) {
                warn!(
                    "Create new topic failed, because the default topic[{}] has no perm [{}] producer:[{}]",
                    default_topic, default_topic_config.perm, remote_address
                );
                return None;
            }

            let mut topic_config = TopicConfig::new(topic);
            let queue_nums = client_default_topic_queue_nums
                .min(default_topic_config.write_queue_nums as i32)
                .max(0);
            topic_config.write_queue_nums = queue_nums as u32;
            topic_config.read_queue_nums = queue_nums as u32;
            topic_config.perm = default_topic_config.perm & !PermName::PERM_INHERIT;
            topic_config.topic_sys_flag = topic_sys_flag;
            topic_config.topic_filter_type = default_topic_config.topic_filter_type;

            info!(
                "Create new topic by default topic:[{}] config:[{:?}] producer:[{}]",
                default_topic, topic_config, remote_address
            );

            let topic_config = Arc::new(topic_config);
            self.topic_config_table.insert(topic.clone(), topic_config.clone());
            data_version.next_version_with(state_machine_version);
            self.rebuild_topic_config_snapshot_locked();
            TopicConfigUpdate {
                topic_config,
                data_version: data_version.clone(),
                changed: true,
            }
        };

        Some(TopicConfigCreation {
            topic_config: update.topic_config.clone(),
            update: Some(update),
            register: true,
            created: true,
        })
    }

    pub fn create_topic_in_send_message_back_method(
        &self,
        topic: &CheetahString,
        client_default_topic_queue_nums: i32,
        perm: u32,
        is_order: bool,
        topic_sys_flag: u32,
        state_machine_version: i64,
    ) -> Option<TopicConfigCreation> {
        if let Some(config) = self.get_topic_config(topic) {
            if is_order != config.order {
                if let Some(update) = self.update_existing_topic(topic, state_machine_version, |replacement| {
                    replacement.order = is_order;
                }) {
                    return Some(TopicConfigCreation {
                        topic_config: update.topic_config.clone(),
                        update: Some(update),
                        register: false,
                        created: false,
                    });
                }
            } else {
                return Some(TopicConfigCreation {
                    topic_config: config,
                    update: None,
                    register: false,
                    created: false,
                });
            }
        }

        let update = {
            let mut data_version = self.metadata_transition.lock();
            if let Some(config) = self.topic_config_table.get(topic).map(|entry| entry.value().clone()) {
                return Some(TopicConfigCreation {
                    topic_config: config,
                    update: None,
                    register: false,
                    created: false,
                });
            }

            let mut config = TopicConfig::new(topic);
            config.read_queue_nums = client_default_topic_queue_nums as u32;
            config.write_queue_nums = client_default_topic_queue_nums as u32;
            config.perm = perm;
            config.topic_sys_flag = topic_sys_flag;
            config.order = is_order;

            let topic_config = Arc::new(config);
            self.topic_config_table.insert(topic.clone(), topic_config.clone());
            data_version.next_version_with(state_machine_version);
            self.rebuild_topic_config_snapshot_locked();
            TopicConfigUpdate {
                topic_config,
                data_version: data_version.clone(),
                changed: true,
            }
        };

        Some(TopicConfigCreation {
            topic_config: update.topic_config.clone(),
            update: Some(update),
            register: true,
            created: true,
        })
    }

    pub fn update_topic_config_list(
        &self,
        topic_config_list: &mut [TopicConfig],
        state_machine_version: i64,
    ) -> (Vec<Arc<TopicConfig>>, DataVersion) {
        let (published, data_version) = {
            let mut data_version = self.metadata_transition.lock();
            let mut published = Vec::with_capacity(topic_config_list.len());
            for topic_config in topic_config_list {
                self.apply_topic_attributes_locked(topic_config);
                let topic_name = topic_config
                    .topic_name
                    .clone()
                    .expect("TopicConfigManager batch updates require topic_name");
                let generation = Arc::new(topic_config.clone());
                self.topic_config_table.insert(topic_name, generation.clone());
                data_version.next_version_with(state_machine_version);
                published.push(generation);
            }
            self.rebuild_topic_config_snapshot_locked();
            (published, data_version.clone())
        };
        (published, data_version)
    }

    pub fn delete_topic_config(&self, topic: &CheetahString, state_machine_version: i64) {
        let old = {
            let mut data_version = self.metadata_transition.lock();
            let old = self.topic_config_table.remove(topic).map(|(_, value)| value);
            if old.is_some() {
                data_version.next_version_with(state_machine_version);
                self.rebuild_topic_config_snapshot_locked();
            }
            old
        };
        if let Some(old) = old {
            info!("delete topic config OK, topic: {:?}", old);
        } else {
            warn!("delete topic config failed, topic: {} not exists", topic);
        }
    }

    pub fn update_topic_config(&self, mut topic_config: TopicConfig, state_machine_version: i64) -> TopicConfigUpdate {
        let start_time = Instant::now();
        let topic_name = topic_config
            .topic_name
            .clone()
            .expect("TopicConfigManager updates require topic_name");
        let (update, old) = {
            let mut data_version = self.metadata_transition.lock();
            self.apply_topic_attributes_locked(&mut topic_config);
            let topic_config = Arc::new(topic_config);
            let old = self.topic_config_table.insert(topic_name.clone(), topic_config.clone());
            data_version.next_version_with(state_machine_version);
            self.rebuild_topic_config_snapshot_locked();
            (
                TopicConfigUpdate {
                    topic_config,
                    data_version: data_version.clone(),
                    changed: true,
                },
                old,
            )
        };
        match old {
            None => {
                info!("create new topic [{:?}]", update.topic_config)
            }
            Some(ref old) => {
                info!("update topic config, old:[{:?}] new:[{:?}]", old, update.topic_config);
            }
        }
        if old.is_none() {
            self.record_topic_create_latency(start_time);
        }
        update
    }

    pub(crate) fn update_topic_config_if_version(
        &self,
        topic: &CheetahString,
        expected_version: u64,
        read_queue_nums: Option<u32>,
        write_queue_nums: Option<u32>,
        order: Option<bool>,
        state_machine_version: i64,
    ) -> Result<TopicConfigCompareAndSetStatus, TopicConfigCasError> {
        let mut data_version = self.metadata_transition.lock();
        let Some(current) = self
            .topic_config_table
            .get(topic)
            .map(|entry| entry.value().as_ref().clone())
        else {
            return Ok(TopicConfigCompareAndSetStatus::TopicNotFound);
        };
        let counter = data_version.counter();
        let actual_version = u64::try_from(counter).map_err(|_| TopicConfigCasError::VersionUnavailable)?;
        if actual_version != expected_version {
            return Ok(TopicConfigCompareAndSetStatus::VersionConflict {
                expected_version,
                actual_version,
            });
        }
        if counter == i64::MAX {
            return Err(TopicConfigCasError::VersionExhausted);
        }

        let mut replacement = current.clone();
        if let Some(value) = read_queue_nums {
            replacement.read_queue_nums = value;
        }
        if let Some(value) = write_queue_nums {
            replacement.write_queue_nums = value;
        }
        if let Some(value) = order {
            replacement.order = value;
        }
        if replacement == current {
            return Ok(TopicConfigCompareAndSetStatus::NoChange);
        }

        let topic_config = Arc::new(replacement);
        self.topic_config_table.insert(topic.clone(), topic_config.clone());
        data_version.next_version_with(state_machine_version);
        self.rebuild_topic_config_snapshot_locked();
        Ok(TopicConfigCompareAndSetStatus::Applied(TopicConfigUpdate {
            topic_config,
            data_version: data_version.clone(),
            changed: true,
        }))
    }

    /// Atomically creates or fully replaces one supervised Topic state.
    pub(crate) fn replace_topic_config_if_state(
        &self,
        topic: &CheetahString,
        expected_state: ExpectedState,
        mut replacement: TopicConfig,
        state_machine_version: i64,
    ) -> Result<TopicConfigCompareAndSetStatus, TopicConfigCasError> {
        let mut data_version = self.metadata_transition.lock();
        let counter = data_version.counter();
        let actual_version = u64::try_from(counter).map_err(|_| TopicConfigCasError::VersionUnavailable)?;
        let current = self
            .topic_config_table
            .get(topic)
            .map(|entry| entry.value().as_ref().clone());
        let matches = match expected_state {
            ExpectedState::Absent => current.is_none(),
            ExpectedState::Present { version } => current.is_some() && version == actual_version,
        };
        if !matches {
            return Ok(TopicConfigCompareAndSetStatus::StateConflict {
                actual_version: current.as_ref().map(|_| actual_version),
            });
        }
        if let Some(version) = self.supervised_dirty_topics.get(topic).map(|entry| *entry.value()) {
            return Err(TopicConfigCasError::PersistenceDirty {
                actual_version: version,
            });
        }
        if counter == i64::MAX {
            return Err(TopicConfigCasError::VersionExhausted);
        }
        replacement.topic_name = Some(topic.clone());
        if let Some(current) = current.as_ref() {
            replacement.topic_filter_type = current.topic_filter_type;
            replacement.topic_sys_flag = current.topic_sys_flag;
        }
        self.apply_topic_attributes_locked(&mut replacement);
        if current.as_ref() == Some(&replacement) {
            return Ok(TopicConfigCompareAndSetStatus::Applied(TopicConfigUpdate {
                topic_config: Arc::new(replacement),
                data_version: data_version.clone(),
                changed: false,
            }));
        }

        let topic_config = Arc::new(replacement);
        self.topic_config_table.insert(topic.clone(), Arc::clone(&topic_config));
        data_version.next_version_with(state_machine_version);
        let version = u64::try_from(data_version.counter()).map_err(|_| TopicConfigCasError::VersionUnavailable)?;
        self.supervised_dirty_topics.insert(topic.clone(), version);
        self.rebuild_topic_config_snapshot_locked();
        Ok(TopicConfigCompareAndSetStatus::Applied(TopicConfigUpdate {
            topic_config,
            data_version: data_version.clone(),
            changed: true,
        }))
    }

    /// Releases the per-topic marker only for a conclusion known to be durable.
    ///
    /// A supervised compare and set must not build a newer state on one whose
    /// durability is unknown, so every other conclusion keeps the marker. A
    /// registration failure is not a persistence failure and is reported
    /// through the command outcome instead, because the snapshot was already
    /// written when the callback ran.
    pub(crate) fn complete_supervised_persistence(
        &self,
        topic: &CheetahString,
        version: u64,
        conclusion: &crate::broker::metadata_reconciliation::MetadataWriteConclusion,
    ) {
        if conclusion.retains_dirty_marker() {
            return;
        }
        if self
            .supervised_dirty_topics
            .get(topic)
            .is_some_and(|current| *current.value() == version)
        {
            self.supervised_dirty_topics.remove(topic);
        }
    }

    #[cfg(test)]
    pub(crate) fn supervised_dirty_version(&self, topic: &CheetahString) -> Option<u64> {
        self.supervised_dirty_topics.get(topic).map(|entry| *entry.value())
    }

    fn apply_topic_attributes_locked(&self, topic_config: &mut TopicConfig) {
        let topic_name = topic_config
            .topic_name
            .as_ref()
            .expect("TopicConfigManager attribute updates require topic_name");
        let new_attributes = Self::request(topic_config);
        let current = self
            .topic_config_table
            .get(topic_name)
            .map(|config| config.value().clone());
        let create = current.is_none();
        let current_attributes = current.map_or_else(HashMap::new, |config| config.attributes.clone());
        match AttributeUtil::alter_current_attributes(
            create,
            TopicAttributes::all(),
            &current_attributes,
            &new_attributes,
        ) {
            Ok(final_attributes) => topic_config.attributes = final_attributes,
            Err(error) => {
                error!("Failed to alter current attributes: {:?}", error);
                topic_config.attributes = current_attributes;
            }
        }
    }

    fn update_existing_topic(
        &self,
        topic: &str,
        state_machine_version: i64,
        update: impl FnOnce(&mut TopicConfig),
    ) -> Option<TopicConfigUpdate> {
        let mut data_version = self.metadata_transition.lock();
        let current = self
            .topic_config_table
            .get(topic)
            .map(|entry| entry.value().as_ref().clone())?;
        let mut replacement = current;
        update(&mut replacement);
        let topic_config = Arc::new(replacement);
        self.topic_config_table
            .insert(CheetahString::from_slice(topic), topic_config.clone());
        data_version.next_version_with(state_machine_version);
        self.rebuild_topic_config_snapshot_locked();
        Some(TopicConfigUpdate {
            topic_config,
            data_version: data_version.clone(),
            changed: true,
        })
    }

    fn request(topic_config: &TopicConfig) -> HashMap<CheetahString, CheetahString> {
        topic_config.attributes.clone()
    }

    /// Returns the live table for Store composition inside the broker crate.
    pub(crate) fn shared_topic_config_table(&self) -> Arc<DashMap<CheetahString, Arc<TopicConfig>>> {
        self.topic_config_table.clone()
    }

    /// Returns an owned snapshot of all topic configurations.
    pub fn topic_config_snapshot(&self) -> HashMap<CheetahString, TopicConfig> {
        self.metadata_snapshot().0
    }

    pub fn topic_config_table_hash_map(&self) -> HashMap<CheetahString, TopicConfig> {
        self.topic_config_snapshot()
    }

    /// Returns the number of topics in the current immutable generation.
    pub fn topic_count(&self) -> usize {
        self.topic_config_snapshot.load().len()
    }

    pub fn create_topic_of_tran_check_max_time(
        &self,
        client_default_topic_queue_nums: i32,
        perm: u32,
        state_machine_version: i64,
    ) -> Option<TopicConfigCreation> {
        if let Some(config) = self
            .topic_config_table
            .get(TopicValidator::RMQ_SYS_TRANS_CHECK_MAX_TIME_TOPIC)
        {
            return Some(TopicConfigCreation {
                topic_config: config.value().clone(),
                update: None,
                register: false,
                created: false,
            });
        }

        let update = {
            let mut data_version = self.metadata_transition.lock();
            let topic_key = CheetahString::from_static_str(TopicValidator::RMQ_SYS_TRANS_CHECK_MAX_TIME_TOPIC);
            if let Some(config) = self
                .topic_config_table
                .get(&topic_key)
                .map(|entry| entry.value().clone())
            {
                return Some(TopicConfigCreation {
                    topic_config: config,
                    update: None,
                    register: false,
                    created: false,
                });
            }

            let mut config = TopicConfig::new(TopicValidator::RMQ_SYS_TRANS_CHECK_MAX_TIME_TOPIC);
            config.read_queue_nums = client_default_topic_queue_nums as u32;
            config.write_queue_nums = client_default_topic_queue_nums as u32;
            config.perm = perm;
            config.topic_sys_flag = 0;
            info!("create new topic {:?}", config);
            let topic_config = Arc::new(config);
            self.topic_config_table.insert(topic_key, topic_config.clone());
            data_version.next_version_with(state_machine_version);
            self.rebuild_topic_config_snapshot_locked();
            TopicConfigUpdate {
                topic_config,
                data_version: data_version.clone(),
                changed: true,
            }
        };

        Some(TopicConfigCreation {
            topic_config: update.topic_config.clone(),
            update: Some(update),
            register: true,
            created: true,
        })
    }

    pub fn contains_topic(&self, topic: &CheetahString) -> bool {
        self.topic_config_table.contains_key(topic)
    }

    pub fn data_version(&self) -> DataVersion {
        self.metadata_transition.lock().clone()
    }

    fn assign_data_version(&self, data_version: &DataVersion) {
        self.metadata_transition.lock().assign_new_one(data_version);
    }

    pub(super) fn replace_topic_config_table(
        &self,
        mut topic_config_table: HashMap<CheetahString, TopicConfig>,
        data_version: &DataVersion,
    ) {
        // Older files and RocksDB snapshots may contain only a broker-named reply topic.
        if let Some(topic) = &self.cluster_reply_topic {
            topic_config_table
                .entry(topic.clone())
                .or_insert_with_key(|name| TopicConfig::with_queues(name.clone(), 1, 1));
        }
        let mut current_version = self.metadata_transition.lock();
        self.install_topic_config_table_locked(topic_config_table);
        current_version.assign_new_one(data_version);
        self.rebuild_topic_config_snapshot_locked();
    }

    fn install_topic_config_table_locked(&self, topic_config_table: HashMap<CheetahString, TopicConfig>) {
        self.topic_config_table.clear();
        for (topic, config) in topic_config_table {
            self.topic_config_table.insert(topic, Arc::new(config));
        }
    }

    pub(crate) fn replace_topic_config_table_from_master(
        &self,
        topic_config_table: HashMap<CheetahString, TopicConfig>,
        data_version: &DataVersion,
    ) -> bool {
        let mut current_version = self.metadata_transition.lock();
        if *current_version == *data_version {
            return false;
        }
        self.install_topic_config_table_locked(topic_config_table);
        current_version.assign_new_one(data_version);
        self.rebuild_topic_config_snapshot_locked();
        true
    }

    pub fn update_order_topic_config(&self, order_kv_table_from_ns: &KVTable, state_machine_version: i64) -> bool {
        if !order_kv_table_from_ns.table.is_empty() {
            let is_change = {
                let mut data_version = self.metadata_transition.lock();
                let mut is_change = false;
                for topic in order_kv_table_from_ns.table.keys() {
                    if let Some(current) = self
                        .topic_config_table
                        .get(topic)
                        .map(|entry| entry.value().as_ref().clone())
                    {
                        if !current.order {
                            let mut replacement = current;
                            replacement.order = true;
                            self.topic_config_table.insert(topic.clone(), Arc::new(replacement));
                            is_change = true;
                            info!("update order topic config, topic={}, order=true", topic);
                        }
                    }
                }
                if is_change {
                    data_version.next_version_with(state_machine_version);
                    self.rebuild_topic_config_snapshot_locked();
                }
                is_change
            };
            return is_change;
        }
        false
    }

    #[cfg(feature = "rocksdb_store")]
    fn load_from_rocksdb_or_migrate_from_file(&self) -> bool {
        let Some(rocksdb_config_manager) = &self.rocksdb_config_manager else {
            return false;
        };
        match rocksdb_config_manager.default_cf_is_empty() {
            Ok(false) => self.load_from_rocksdb(),
            Ok(true) => self.migrate_config_file_to_rocksdb(),
            Err(error) => {
                error!("check topic rocksdb config records failed: {}", error);
                false
            }
        }
    }

    #[cfg(feature = "rocksdb_store")]
    fn migrate_config_file_to_rocksdb(&self) -> bool {
        if !self.config_file_or_backup_exists() {
            return true;
        }
        if !self.load_from_config_file() {
            return false;
        }
        let (topic_config_table, data_version) = self.metadata_snapshot();
        if let Err(error) = self.persist_all_topics_to_rocksdb(&topic_config_table, &data_version) {
            error!("migrate topic config file to rocksdb failed: {}", error);
            return false;
        }
        true
    }

    #[cfg(feature = "rocksdb_store")]
    fn config_file_or_backup_exists(&self) -> bool {
        let file_name = self.config_file_path();
        Path::new(&file_name).exists() || Path::new(format!("{file_name}.bak").as_str()).exists()
    }

    #[cfg(feature = "rocksdb_store")]
    fn load_from_rocksdb(&self) -> bool {
        let Some(rocksdb_config_manager) = &self.rocksdb_config_manager else {
            return false;
        };

        let data_version = match rocksdb_config_manager.load_data_version() {
            Ok(Some(data_version)) => data_version,
            Ok(None) => DataVersion::default(),
            Err(error) => {
                error!("load topic rocksdb dataVersion failed: {}", error);
                return false;
            }
        };

        let records = match rocksdb_config_manager.load_data() {
            Ok(records) => records,
            Err(error) => {
                error!("load topic config from rocksdb failed: {}", error);
                return false;
            }
        };
        let mut topic_config_table = HashMap::with_capacity(records.len());
        for (key, body) in records {
            match self.decode_topic_config_record(&key, &body) {
                Ok((topic, config)) => {
                    topic_config_table.insert(topic, config);
                }
                Err(error) => {
                    error!("decode topic config from rocksdb failed: {}", error);
                    return false;
                }
            }
        }
        self.replace_topic_config_table(topic_config_table, &data_version);
        true
    }

    #[cfg(feature = "rocksdb_store")]
    fn decode_topic_config_record(
        &self,
        key: &[u8],
        body: &[u8],
    ) -> crate::broker_error::BrokerResult<(CheetahString, TopicConfig)> {
        let topic_name = String::from_utf8(key.to_vec())
            .map_err(|error| crate::broker_error::serialization_failed("decode_topic_key", "utf8", error))?;
        let mut topic_config = serde_json::from_slice::<TopicConfig>(body)
            .map_err(|error| crate::broker_error::serialization_failed("decode_topic_config", "json", error))?;
        if topic_config.topic_name.is_none() {
            topic_config.topic_name = Some(CheetahString::from_string(topic_name.clone()));
        }
        Ok((CheetahString::from_string(topic_name), topic_config))
    }

    #[cfg(feature = "rocksdb_store")]
    fn persist_all_topics_to_rocksdb(
        &self,
        topic_config_table: &HashMap<CheetahString, TopicConfig>,
        data_version: &DataVersion,
    ) -> crate::broker_error::BrokerResult<()> {
        let Some(rocksdb_config_manager) = &self.rocksdb_config_manager else {
            return Ok(());
        };
        let records = topic_config_table
            .iter()
            .map(|(topic, config)| serde_json::to_vec(config).map(|body| (topic.as_bytes().to_vec(), body)))
            .collect::<Result<Vec<_>, _>>()
            .map_err(crate::broker_error::storage_write_source)?;
        rocksdb_config_manager.replace_snapshot_with_version(&records, data_version)?;
        self.flush_rocksdb_config_if_needed(rocksdb_config_manager)
    }

    #[cfg(feature = "rocksdb_store")]
    fn flush_rocksdb_config_if_needed(
        &self,
        rocksdb_config_manager: &RocksDbBrokerConfigManager,
    ) -> crate::broker_error::BrokerResult<()> {
        if self.real_time_persist_rocksdb_config.load(Ordering::Acquire) {
            rocksdb_config_manager.flush_wal()?;
        }
        Ok(())
    }

    fn persist_topic_config(&self, _topic_name: &str) -> crate::broker_error::BrokerResult<()> {
        self.persist_latest_snapshot().map(|_| ())
    }

    pub(crate) fn persist_latest_snapshot(&self) -> crate::broker_error::BrokerResult<DataVersion> {
        let _persist = self.persist_lock.lock();
        let (topic_config_table, data_version) = self.metadata_snapshot();
        #[cfg(feature = "rocksdb_store")]
        if self.rocksdb_config_manager.is_some() {
            self.persist_all_topics_to_rocksdb(&topic_config_table, &data_version)?;
            return Ok(data_version);
        }

        let json = TopicConfigSerializeWrapper::new(Some(topic_config_table), Some(data_version.clone()))
            .serialize_json_pretty()
            .map_err(crate::broker_error::storage_write_source)?;
        if !json.is_empty() {
            let file_name = self.config_file_path();
            file_utils::string_to_file(json.as_str(), file_name.as_str())
                .map_err(crate::broker_error::storage_write_source)?;
        }
        Ok(data_version)
    }

    pub(crate) fn encoded_persistence_snapshot(
        &self,
    ) -> crate::broker_error::BrokerResult<(DataVersion, String, Vec<u8>)> {
        let _persist = self.persist_lock.lock();
        let (topic_config_table, data_version) = self.metadata_snapshot();
        let content = TopicConfigSerializeWrapper::new(Some(topic_config_table), Some(data_version.clone()))
            .serialize_json_pretty()
            .map_err(crate::broker_error::storage_write_source)?;
        Ok((data_version, self.config_file_path(), content.into_bytes()))
    }

    fn load_from_config_file(&self) -> bool {
        let file_name = self.config_file_path();
        match file_utils::file_to_string(file_name.as_str()) {
            Ok(content) if content.is_empty() => self.load_from_backup_config_file(file_name.as_str()),
            Ok(content) => {
                self.decode(&content);
                info!("load Config file: {} -----OK", file_name);
                true
            }
            Err(_) => self.load_from_backup_config_file(file_name.as_str()),
        }
    }

    fn load_from_backup_config_file(&self, file_name: &str) -> bool {
        let backup_file_name = format!("{file_name}.bak");
        match file_utils::file_to_string(backup_file_name.as_str()) {
            Ok(content) if !content.is_empty() => {
                self.decode(&content);
                info!("load Config file: {} -----OK", backup_file_name);
                true
            }
            Ok(_) => true,
            Err(error) => {
                error!("load Config file: {} -----Failed: {:?}", backup_file_name, error);
                false
            }
        }
    }
}

impl ConfigManager for TopicConfigManager {
    fn supports_metadata_io_actor(&self) -> bool {
        #[cfg(feature = "rocksdb_store")]
        {
            self.rocksdb_config_manager.is_none()
        }
        #[cfg(not(feature = "rocksdb_store"))]
        true
    }

    fn load(&self) -> bool {
        #[cfg(feature = "rocksdb_store")]
        if self.rocksdb_config_manager.is_some() {
            return self.load_from_rocksdb_or_migrate_from_file();
        }
        self.load_from_config_file()
    }

    fn persist_with_topic(
        &mut self,
        topic_name: &str,
        _t: Box<dyn std::any::Any>,
    ) -> crate::broker_error::BrokerResult<()> {
        self.persist_topic_config(topic_name)
    }

    fn persist(&self) -> crate::broker_error::BrokerResult<()> {
        self.persist_latest_snapshot().map(|_| ())
    }

    fn stop(&mut self) -> bool {
        true
    }

    fn config_file_path(&self) -> String {
        self.config_file_path.clone()
    }

    fn encode_pretty(&self, pretty_format: bool) -> String {
        let (topic_config_table, version) = self.metadata_snapshot();
        match pretty_format {
            true => TopicConfigSerializeWrapper::new(Some(topic_config_table), Some(version))
                .serialize_json_pretty()
                .expect("Encode TopicConfigSerializeWrapper to json failed"),
            false => TopicConfigSerializeWrapper::new(Some(topic_config_table), Some(version))
                .serialize_json()
                .expect("Encode TopicConfigSerializeWrapper to json failed"),
        }
    }

    fn decode(&self, json_string: &str) {
        info!("decode topic config from json string:{}", json_string);
        if json_string.is_empty() {
            return;
        }
        let mut wrapper = SerdeJsonUtils::from_json_str::<TopicConfigSerializeWrapper>(json_string)
            .expect("Decode TopicConfigSerializeWrapper from json failed");
        let data_version = wrapper.data_version().cloned().unwrap_or_default();
        if let Some(map) = wrapper.take_topic_config_table() {
            self.replace_topic_config_table(map, &data_version);
        } else {
            self.assign_data_version(&data_version);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;
    use std::sync::Barrier;

    fn persisted_conclusion() -> crate::broker::metadata_reconciliation::MetadataWriteConclusion {
        crate::broker::metadata_reconciliation::MetadataWriteConclusion::BlockingPersisted
    }

    fn unconfirmed_conclusion() -> crate::broker::metadata_reconciliation::MetadataWriteConclusion {
        crate::broker::metadata_reconciliation::MetadataWriteConclusion::unconfirmed_for_test()
    }

    use crate::config::broker_config::BrokerConfig;
    use crate::config::config_manager::ConfigManager;
    use cheetah_string::CheetahString;
    use rocketmq_model::common::config::TopicConfig;
    use rocketmq_model::common::constant::PermName;
    use rocketmq_model::common::topic::TopicValidator;
    use rocketmq_protocol::protocol::body::supervised_mutation::ExpectedState;
    use rocketmq_protocol::protocol::static_topic::topic_queue_mapping_info::TopicQueueMappingInfo;
    use rocketmq_protocol::protocol::DataVersion;
    use rocketmq_store::MessageStoreConfig;
    use tempfile::TempDir;

    use crate::topic::manager::topic_config_manager::TopicConfigCasError;
    use crate::topic::manager::topic_config_manager::TopicConfigCompareAndSetStatus;
    use crate::topic::manager::topic_config_manager::TopicConfigManager;
    use crate::topic::manager::topic_config_manager::TopicConfigUpdate;

    fn test_topic_config_manager() -> (TempDir, TopicConfigManager) {
        let temp_dir = TempDir::new().expect("temp dir should be created");
        let root = CheetahString::from_string(temp_dir.path().to_string_lossy().to_string());
        let broker_config = BrokerConfig {
            store_path_root_dir: root.clone(),
            ..BrokerConfig::default()
        };
        let message_store_config = MessageStoreConfig {
            store_path_root_dir: root,
            ..MessageStoreConfig::default()
        };
        let manager = TopicConfigManager::new(&broker_config, &message_store_config, false, None);
        (temp_dir, manager)
    }

    fn expect_applied(outcome: TopicConfigCompareAndSetStatus) -> TopicConfigUpdate {
        match outcome {
            TopicConfigCompareAndSetStatus::Applied(update) => update,
            other => panic!("expected applied Topic CAS outcome, got {other:?}"),
        }
    }

    #[test]
    fn committed_runtime_topic_metadata_updates_defaults_and_preserves_existing_topics() {
        let (_temp_dir, manager) = test_topic_config_manager();
        let mut broker = BrokerConfig {
            auto_create_topic_enable: false,
            trace_topic_enable: false,
            ..BrokerConfig::default()
        };
        let auto_topic = CheetahString::from_static_str(TopicValidator::AUTO_CREATE_TOPIC_KEY_TOPIC);
        let trace_topic = broker.msg_trace_topic_name.clone();

        assert!(manager.select_topic_config(&auto_topic).is_none());
        assert!(manager.select_topic_config(&trace_topic).is_none());

        let disabled = broker.clone();
        broker.auto_create_topic_enable = true;
        broker.topic_queue_config.default_topic_queue_nums = 16;
        broker.trace_topic_enable = true;
        assert!(manager.apply_committed_runtime_broker_config(&disabled, &broker, 0));
        let auto_config = manager.select_topic_config(&auto_topic).expect("auto-create topic");
        assert_eq!((auto_config.read_queue_nums, auto_config.write_queue_nums), (16, 16));
        assert!(manager.select_topic_config(&trace_topic).is_some());
        let created_topic = CheetahString::from_static_str("RUNTIME_DEFAULT_QUEUE_TOPIC");
        let created = manager
            .create_topic_in_send_message_method(
                &created_topic,
                &auto_topic,
                "127.0.0.1:10911".parse().expect("test peer"),
                32,
                0,
                0,
                true,
                16,
            )
            .expect("runtime auto-create should use the projected default");
        assert_eq!(
            (
                created.topic_config.read_queue_nums,
                created.topic_config.write_queue_nums
            ),
            (16, 16)
        );

        let enabled = broker.clone();
        broker.auto_create_topic_enable = false;
        broker.trace_topic_enable = false;
        assert!(manager.apply_committed_runtime_broker_config(&enabled, &broker, 0));
        assert!(manager.select_topic_config(&auto_topic).is_some());
        assert!(manager.select_topic_config(&trace_topic).is_some());

        manager.delete_topic_config(&auto_topic, 0);
        manager.delete_topic_config(&trace_topic, 0);
        assert!(manager.select_topic_config(&auto_topic).is_none());
        assert!(manager.select_topic_config(&trace_topic).is_none());
    }

    #[test]
    fn committed_runtime_topic_metadata_is_durable_and_disable_is_non_destructive() {
        let (temp_dir, manager) = test_topic_config_manager();
        let current = BrokerConfig {
            store_path_root_dir: temp_dir.path().to_string_lossy().into_owned().into(),
            auto_create_topic_enable: false,
            trace_topic_enable: false,
            ..BrokerConfig::default()
        };
        let trace_topic = CheetahString::from_string(format!(
            "RuntimeTraceCommitted{}",
            rocketmq_model::time::current_millis()
        ));
        assert!(!TopicValidator::is_system_topic(trace_topic.as_str()));
        let mut candidate = current.clone();
        candidate.auto_create_topic_enable = true;
        candidate.topic_queue_config.default_topic_queue_nums = 16;
        candidate.trace_topic_enable = true;
        candidate.msg_trace_topic_name = trace_topic.clone();

        assert!(manager.apply_committed_runtime_broker_config(&current, &candidate, 0));
        manager
            .persist_latest_snapshot()
            .expect("committed route metadata should persist");

        let restarted = TopicConfigManager::new(&current, &MessageStoreConfig::default(), false, None);
        assert!(restarted.load());
        let auto_topic = CheetahString::from_static_str(TopicValidator::AUTO_CREATE_TOPIC_KEY_TOPIC);
        assert_eq!(
            restarted
                .select_topic_config(&auto_topic)
                .map(|topic| (topic.read_queue_nums, topic.write_queue_nums)),
            Some((16, 16))
        );
        assert!(restarted.select_topic_config(&trace_topic).is_some());

        assert!(manager.apply_committed_runtime_broker_config(&candidate, &current, 0));
        manager
            .persist_latest_snapshot()
            .expect("disabled runtime metadata should persist");
        assert!(manager.select_topic_config(&auto_topic).is_some());
        assert!(manager.select_topic_config(&trace_topic).is_some());
        assert!(TopicValidator::is_system_topic(trace_topic.as_str()));
    }

    #[test]
    fn broker_permission_change_advances_registration_data_version() {
        let (_temp_dir, manager) = test_topic_config_manager();
        let current = BrokerConfig::default();
        let mut candidate = current.clone();
        candidate.broker_permission = PermName::PERM_READ;
        let before = manager.data_version();

        assert!(manager.apply_committed_runtime_broker_config(&current, &candidate, 0));
        assert_ne!(manager.data_version(), before);

        let changed = manager.data_version();
        assert!(manager.apply_committed_runtime_broker_config(&candidate, &current, 0));
        assert_ne!(manager.data_version(), changed);
    }

    #[test]
    fn serialize_wrapper_preserves_owned_topic_queue_mapping_info() {
        let (_temp_dir, manager) = test_topic_config_manager();
        let topic = CheetahString::from_static_str("OwnedMappingTopic");
        let mapping = TopicQueueMappingInfo::new(topic.clone(), 8, CheetahString::from_static_str("broker-a"), 7);
        let wrapper = manager.build_serialize_wrapper_with_topic_queue_map(
            HashMap::new(),
            HashMap::from([(topic.clone(), mapping.clone())]),
            DataVersion::default(),
        );

        assert_eq!(wrapper.topic_queue_mapping_info_map.get(&topic), Some(&mapping));
    }

    #[test]
    fn select_topic_config_reads_snapshot_after_put_and_delete() {
        let (_temp_dir, manager) = test_topic_config_manager();
        let topic = CheetahString::from_static_str("SnapshotTopic");

        assert!(manager.select_topic_config(&topic).is_none());

        manager.put_topic_config(TopicConfig::with_queues(topic.clone(), 2, 3));
        let config = manager
            .select_topic_config(&topic)
            .expect("topic should be visible through snapshot");
        assert_eq!(config.read_queue_nums, 2);
        assert_eq!(config.write_queue_nums, 3);

        manager.delete_topic_config(&topic, 0);
        assert!(manager.select_topic_config(&topic).is_none());
    }

    #[test]
    fn owned_topic_snapshot_cannot_mutate_manager_state() {
        let (_temp_dir, manager) = test_topic_config_manager();
        let topic = CheetahString::from_static_str("OwnedSnapshotTopic");
        manager.put_topic_config(TopicConfig::with_queues(topic.clone(), 2, 3));

        let mut snapshot = manager.topic_config_snapshot();
        snapshot.clear();

        assert_eq!(manager.topic_count(), 1);
        assert!(manager.contains_topic(&topic));
        assert!(manager.select_topic_config(&topic).is_some());
    }

    #[test]
    fn select_topic_config_reads_snapshot_after_table_replacement() {
        let (_temp_dir, manager) = test_topic_config_manager();
        let topic = CheetahString::from_static_str("ReplacementTopic");
        manager.replace_topic_config_table(
            HashMap::from([(topic.clone(), TopicConfig::with_queues(topic.clone(), 4, 5))]),
            &DataVersion::default(),
        );
        let config = manager
            .select_topic_config(&topic)
            .expect("replacement table should rebuild snapshot");
        assert_eq!(config.read_queue_nums, 4);
        assert_eq!(config.write_queue_nums, 5);

        manager.replace_topic_config_table(HashMap::new(), &DataVersion::default());
        assert!(manager.select_topic_config(&topic).is_none());
    }

    #[test]
    fn decode_rebuilds_topic_config_snapshot() {
        let (_temp_dir, manager) = test_topic_config_manager();
        let topic = CheetahString::from_static_str("LoadedTopic");
        manager.put_topic_config(TopicConfig::with_queues(topic.clone(), 6, 7));
        let encoded = manager.encode_pretty(false);

        let (_restart_temp_dir, restarted_manager) = test_topic_config_manager();
        restarted_manager.decode(&encoded);

        let config = restarted_manager
            .select_topic_config(&topic)
            .expect("decoded topic should be visible through snapshot");
        assert_eq!(config.read_queue_nums, 6);
        assert_eq!(config.write_queue_nums, 7);
    }

    #[test]
    fn cluster_reply_topic_survives_loading_legacy_and_configured_routes() {
        let mut broker = BrokerConfig::default();
        broker.broker_identity.broker_name = "ReplyBrokerA".into();
        broker.broker_identity.broker_cluster_name = "ReplyRouteCluster".into();
        let manager = TopicConfigManager::new(&broker, &MessageStoreConfig::default(), true, None);
        let cluster_topic = CheetahString::from("ReplyRouteCluster_REPLY_TOPIC");
        let broker_topic = CheetahString::from("ReplyBrokerA_REPLY_TOPIC");
        assert!(TopicValidator::is_system_topic(&cluster_topic));
        assert!(manager.select_topic_config(&cluster_topic).is_some());
        assert!(manager.select_topic_config(&broker_topic).is_none());

        let (_dir, persisted) = test_topic_config_manager();
        persisted.put_topic_config(TopicConfig::with_queues(broker_topic.clone(), 2, 2));
        manager.decode(&persisted.encode_pretty(false));
        let required = manager.select_topic_config(&cluster_topic).unwrap();
        assert_eq!((required.read_queue_nums, required.write_queue_nums), (1, 1));
        assert_eq!(manager.select_topic_config(&broker_topic).unwrap().write_queue_nums, 2);

        persisted.put_topic_config(TopicConfig::with_queues(cluster_topic.clone(), 3, 4));
        manager.decode(&persisted.encode_pretty(false));
        let configured = manager.select_topic_config(&cluster_topic).unwrap();
        assert_eq!((configured.read_queue_nums, configured.write_queue_nums), (3, 4));
    }

    #[test]
    fn source_has_no_runtime_or_arc_mut_owner_back_reference() {
        let source = include_str!("topic_config_manager.rs");

        for forbidden in [
            ["Arc", "Mut"].concat(),
            ["Broker", "Runtime", "Inner"].concat(),
            ["broker", "_runtime", "_inner"].concat(),
            ["TopicConfigManager", "<"].concat(),
        ] {
            assert!(!source.contains(&forbidden), "forbidden owner carrier: {forbidden}");
        }
    }

    #[test]
    fn update_publishes_immutable_generation_with_matching_version() {
        let (_temp_dir, manager) = test_topic_config_manager();
        let topic = CheetahString::from_static_str("GenerationTopic");

        let first = manager.update_topic_config(TopicConfig::with_queues(topic.clone(), 2, 3), 0);
        let first_reader = manager
            .select_topic_config(&topic)
            .expect("first generation should be visible");
        assert!(Arc::ptr_eq(&first.topic_config, &first_reader));

        let second = manager.update_topic_config(TopicConfig::with_queues(topic.clone(), 5, 7), 0);
        let second_reader = manager
            .select_topic_config(&topic)
            .expect("second generation should be visible");

        assert_eq!(first_reader.read_queue_nums, 2);
        assert_eq!(first_reader.write_queue_nums, 3);
        assert_eq!(second_reader.read_queue_nums, 5);
        assert_eq!(second_reader.write_queue_nums, 7);
        assert!(!Arc::ptr_eq(&first_reader, &second_reader));
        assert!(Arc::ptr_eq(&second.topic_config, &second_reader));
        assert_eq!(manager.data_version(), second.data_version);
        assert_eq!(second.data_version.counter(), 2);
    }

    #[cfg(feature = "tieredstore")]
    #[test]
    fn tiered_topic_switch_replays_before_applying_updates_and_removal() {
        use super::TieredTopicPolicy::*;
        let (_dir, manager) = test_topic_config_manager();
        let mut initial = TopicConfig::with_queues("Orders", 1, 1);
        initial.attributes.insert("tiered.enable".into(), "false".into());
        manager.put_topic_config(initial);
        let seen = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let capture = seen.clone();
        manager.bind_tiered_topics(move |topic, _, policy| {
            if topic == "Orders" {
                capture.lock().push(policy);
            }
            true
        });
        for (name, value) in [("+tiered.disable.policy", "delete"), ("-tiered.enable", "")] {
            let mut config = TopicConfig::with_queues("Orders", 1, 1);
            config.attributes.insert(name.into(), value.into());
            manager.update_topic_config(config, 0);
        }
        assert_eq!(seen.lock().as_slice(), &[Retain, Delete, Enabled]);
    }

    #[test]
    fn tiered_retention_accepts_reserve_time_without_an_active_store() {
        let (_dir, manager) = test_topic_config_manager();
        let mut config = TopicConfig::with_queues("Orders", 1, 1);
        config.attributes.insert("+reserve.time".into(), "2".into());
        manager.update_topic_config(config, 0);
        let published = manager.get_topic_config("Orders").unwrap();
        assert_eq!(published.attributes.get("reserve.time").unwrap().as_str(), "2");
    }

    #[cfg(feature = "tieredstore")]
    #[test]
    fn tiered_retention_replays_loaded_topics_and_tracks_creation_updates_and_removal() {
        let (_dir, manager) = test_topic_config_manager();
        let mut initial = TopicConfig::with_queues("Existing", 1, 1);
        initial.attributes.insert("reserve.time".into(), "8".into());
        manager.put_topic_config(initial);
        manager.put_topic_config(TopicConfig::with_queues("Global", 1, 1));
        let changes = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let captured = changes.clone();
        manager.bind_tiered_topics(move |topic, hours, _| {
            captured.lock().push((topic.to_owned(), hours));
            true
        });
        let mut startup = std::mem::take(&mut *changes.lock());
        startup.sort();
        assert_eq!(startup, vec![("Existing".to_owned(), 8), ("Global".to_owned(), -1)]);
        for (key, value) in [("+reserve.time", "1"), ("+reserve.time", "5"), ("-reserve.time", "")] {
            let mut config = TopicConfig::with_queues("Orders", 1, 1);
            config.attributes.insert(key.into(), value.into());
            manager.update_topic_config(config, 0);
        }
        assert_eq!(
            *changes.lock(),
            vec![
                ("Orders".to_owned(), 1),
                ("Orders".to_owned(), 5),
                ("Orders".to_owned(), -1)
            ]
        );
    }

    #[cfg(feature = "tieredstore")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn tiered_retention_startup_restores_missing_metadata_in_the_live_store() {
        use rocketmq_store::BrokerStorePort;
        use rocketmq_store::LocalFileMessageStore;
        use rocketmq_store::MessageStore;
        use rocketmq_store::MicroBatchPolicy;
        use rocketmq_store::StoreRuntimeConfig;

        let (dir, manager) = test_topic_config_manager();
        let mut topic = TopicConfig::with_queues("Loaded", 1, 1);
        topic.attributes.insert("reserve.time".into(), "11".into());
        manager.put_topic_config(topic);
        let tiered = dir.path().join("tiered");
        let metadata = tiered.join("config/tieredStoreMetadata.json");
        let config: MessageStoreConfig = serde_json::from_value(serde_json::json!({
            "storePathRootDir": dir.path(),
            "mappedFileSizeCommitLog": 65536,
            "haListenPort": 0,
            "timerWheelEnable": false,
            "tieredStoreConfig": {
                "storageLevel": "force",
                "storageProviderId": "memory",
                "storePathRootDir": tiered,
                "deleteFileEnable": false
            }
        }))
        .unwrap();
        let mut local = LocalFileMessageStore::new(
            Arc::new(config),
            MicroBatchPolicy::disabled(1).unwrap(),
            Arc::new(StoreRuntimeConfig::default()),
            manager.shared_topic_config_table(),
            None,
            false,
            crate::test_service_context("topic-retention").component("store"),
        )
        .unwrap()
        .unwrap();
        local.wire_owned_root_dependencies().unwrap();
        let mut store = MessageStore::local_file(local);
        assert!(!metadata.exists());
        store.init().await.unwrap();
        assert!(store.load().await);
        store.start().await.unwrap();
        let store = Arc::new(store);
        let weak = Arc::downgrade(&store);
        manager.bind_tiered_topics(move |name, hours, policy| {
            weak.upgrade().unwrap().update_tiered_topic(name, hours, policy)
        });
        let mut created = TopicConfig::with_queues("Created", 1, 1);
        created.attributes.insert("+reserve.time".into(), "6".into());
        manager.update_topic_config(created, 0);
        let mut store = Arc::into_inner(store).unwrap();
        store.shutdown().await;
        let snapshot: serde_json::Value = serde_json::from_slice(&std::fs::read(metadata).unwrap()).unwrap();
        assert_eq!(snapshot["topics"]["Loaded"]["reserve_time_millis"], 39_600_000);
        assert_eq!(snapshot["topics"]["Created"]["reserve_time_millis"], 21_600_000);
    }

    #[test]
    fn invalid_attribute_update_preserves_existing_topic_attributes() {
        let (_temp_dir, manager) = test_topic_config_manager();
        let topic = CheetahString::from_static_str("FifoTopic");
        let mut initial = TopicConfig::with_queues(topic.clone(), 2, 2);
        initial.attributes.insert("message.type".into(), "FIFO".into());
        manager.put_topic_config(initial.clone());

        let mut update = TopicConfig::with_queues(topic.clone(), 2, 2);
        update.attributes.insert("+reserve.time".into(), "invalid".into());
        manager.update_topic_config(update, 0);

        assert_eq!(
            manager.select_topic_config(&topic).unwrap().attributes,
            initial.attributes
        );
    }

    #[test]
    fn topic_config_cas_preserves_unlisted_fields_and_rejects_stale_writes() {
        let (_temp_dir, manager) = test_topic_config_manager();
        let topic = CheetahString::from_static_str("CasTopic");
        let mut initial = TopicConfig::with_queues(topic.clone(), 2, 3);
        initial.perm = 4;
        initial.topic_sys_flag = 17;
        initial.attributes.insert("message.type".into(), "FIFO".into());
        manager.put_topic_config(initial.clone());
        let expected_version = 0;

        let updated = expect_applied(
            manager
                .update_topic_config_if_version(&topic, expected_version, Some(5), Some(7), Some(true), 0)
                .expect("matching version should update"),
        );
        let updated_version = u64::try_from(updated.data_version.counter()).expect("non-negative version");
        assert_eq!(updated_version, expected_version + 1);
        assert_eq!(updated.topic_config.read_queue_nums, 5);
        assert_eq!(updated.topic_config.write_queue_nums, 7);
        assert!(updated.topic_config.order);
        assert_eq!(updated.topic_config.perm, initial.perm);
        assert_eq!(updated.topic_config.topic_filter_type, initial.topic_filter_type);
        assert_eq!(updated.topic_config.topic_sys_flag, initial.topic_sys_flag);
        assert_eq!(updated.topic_config.attributes, initial.attributes);

        let stale = manager
            .update_topic_config_if_version(&topic, expected_version, Some(9), None, None, 0)
            .expect("stale version is a closed CAS outcome");
        assert!(matches!(
            stale,
            TopicConfigCompareAndSetStatus::VersionConflict {
                expected_version: observed_expected,
                actual_version,
            } if observed_expected == expected_version && actual_version == updated_version
        ));
        let (after_stale, observed_version) = manager
            .select_topic_config_with_version(&topic)
            .expect("topic version should remain readable")
            .expect("topic should remain present");
        assert_eq!(observed_version, updated_version);
        assert_eq!(after_stale.as_ref(), updated.topic_config.as_ref());
    }

    #[test]
    fn topic_config_cas_rejects_missing_and_no_effect_updates() {
        let (_temp_dir, manager) = test_topic_config_manager();
        let missing = CheetahString::from_static_str("MissingCasTopic");
        assert!(manager
            .select_topic_config_with_version(&missing)
            .expect("missing topic lookup should not fail")
            .is_none());
        assert!(matches!(
            manager
                .update_topic_config_if_version(&missing, 0, Some(2), None, None, 0)
                .expect("missing topic is a closed CAS outcome"),
            TopicConfigCompareAndSetStatus::TopicNotFound
        ));

        let topic = CheetahString::from_static_str("NoEffectCasTopic");
        let created = manager.update_topic_config(TopicConfig::with_queues(topic.clone(), 4, 6), 0);
        let version = u64::try_from(created.data_version.counter()).expect("non-negative version");
        assert!(matches!(
            manager
                .update_topic_config_if_version(&topic, version, Some(4), None, None, 0)
                .expect("no-effect patch is a closed CAS outcome"),
            TopicConfigCompareAndSetStatus::NoChange
        ));
        assert_eq!(manager.data_version().counter(), created.data_version.counter());
    }

    #[test]
    fn topic_config_cas_keeps_version_exhaustion_in_the_error_channel() {
        let (_temp_dir, manager) = test_topic_config_manager();
        let topic = CheetahString::from_static_str("ExhaustedCasTopic");
        manager.put_topic_config(TopicConfig::with_queues(topic.clone(), 4, 4));
        manager.metadata_transition.lock().set_counter(i64::MAX);

        assert_eq!(
            manager
                .update_topic_config_if_version(&topic, i64::MAX as u64, Some(5), None, None, 0)
                .expect_err("exhausted version must remain operational"),
            TopicConfigCasError::VersionExhausted
        );
    }

    #[test]
    fn topic_state_cas_supports_absent_create_present_replace_and_conflict() {
        let (_temp_dir, manager) = test_topic_config_manager();
        let topic = CheetahString::from_static_str("StateCasTopic");
        let created = expect_applied(
            manager
                .replace_topic_config_if_state(
                    &topic,
                    ExpectedState::Absent,
                    TopicConfig::with_queues(topic.clone(), 2, 3),
                    0,
                )
                .expect("absent state should create"),
        );
        let created_version = u64::try_from(created.data_version.counter()).expect("non-negative version");

        assert!(matches!(
            manager
                .replace_topic_config_if_state(
                    &topic,
                    ExpectedState::Absent,
                    TopicConfig::with_queues(topic.clone(), 8, 8),
                    0,
                )
                .expect("state conflict is a closed CAS outcome"),
            TopicConfigCompareAndSetStatus::StateConflict {
                actual_version: Some(actual_version),
            } if actual_version == created_version
        ));
        manager.complete_supervised_persistence(&topic, created_version, &persisted_conclusion());

        let replaced = expect_applied(
            manager
                .replace_topic_config_if_state(
                    &topic,
                    ExpectedState::Present {
                        version: created_version,
                    },
                    TopicConfig::with_queues(topic.clone(), 4, 6),
                    0,
                )
                .expect("matching present state should replace"),
        );
        assert_eq!(replaced.topic_config.read_queue_nums, 4);
        assert_eq!(replaced.topic_config.write_queue_nums, 6);
        assert!(replaced.changed);
        manager.complete_supervised_persistence(&topic, created_version + 1, &persisted_conclusion());
        let unchanged = expect_applied(
            manager
                .replace_topic_config_if_state(
                    &topic,
                    ExpectedState::Present {
                        version: created_version + 1,
                    },
                    replaced.topic_config.as_ref().clone(),
                    0,
                )
                .expect("identical Topic replacement should be an accepted no-op"),
        );
        assert!(!unchanged.changed);
        assert_eq!(unchanged.data_version.counter(), replaced.data_version.counter());
        assert!(matches!(
            manager
                .replace_topic_config_if_state(
                    &topic,
                    ExpectedState::Present {
                        version: created_version,
                    },
                    TopicConfig::with_queues(topic.clone(), 7, 9),
                    0,
                )
                .expect("state conflict is a closed CAS outcome"),
            TopicConfigCompareAndSetStatus::StateConflict {
                actual_version: Some(actual_version),
            } if actual_version == created_version + 1
        ));
    }

    #[test]
    fn topic_state_cas_preserves_internal_filter_and_system_flags() {
        let (_temp_dir, manager) = test_topic_config_manager();
        let topic = CheetahString::from_static_str("PreserveStateCasTopic");
        let mut initial = TopicConfig::with_queues(topic.clone(), 2, 3);
        initial.topic_filter_type = rocketmq_model::topic::TopicFilterType::MultiTag;
        initial.topic_sys_flag = 17;
        manager.put_topic_config(initial);

        let update = expect_applied(
            manager
                .replace_topic_config_if_state(
                    &topic,
                    ExpectedState::Present { version: 0 },
                    TopicConfig::with_queues(topic.clone(), 4, 6),
                    0,
                )
                .expect("matching replacement should preserve internal fields"),
        );
        assert_eq!(
            update.topic_config.topic_filter_type,
            rocketmq_model::topic::TopicFilterType::MultiTag
        );
        assert_eq!(update.topic_config.topic_sys_flag, 17);
    }

    #[test]
    fn topic_state_cas_stays_fail_closed_after_persistence_failure() {
        let (temp_dir, manager) = test_topic_config_manager();
        manager.persist().expect("persist clean baseline");
        let topic = CheetahString::from_static_str("DirtyStateCasTopic");
        let created = expect_applied(
            manager
                .replace_topic_config_if_state(
                    &topic,
                    ExpectedState::Absent,
                    TopicConfig::with_queues(topic.clone(), 2, 2),
                    0,
                )
                .expect("create"),
        );
        let version = u64::try_from(created.data_version.counter()).expect("version");
        manager.complete_supervised_persistence(&topic, version, &unconfirmed_conclusion());
        assert_eq!(manager.supervised_dirty_version(&topic), Some(version));
        for replacement in [
            created.topic_config.as_ref().clone(),
            TopicConfig::with_queues(topic.clone(), 4, 4),
        ] {
            assert_eq!(
                manager
                    .replace_topic_config_if_state(&topic, ExpectedState::Present { version }, replacement, 0,)
                    .expect_err("dirty state must reject same and different replacements"),
                TopicConfigCasError::PersistenceDirty {
                    actual_version: version,
                }
            );
        }
        assert_eq!(manager.data_version().counter(), created.data_version.counter());

        let root = CheetahString::from_string(temp_dir.path().to_string_lossy().to_string());
        let broker_config = BrokerConfig {
            store_path_root_dir: root.clone(),
            ..BrokerConfig::default()
        };
        let message_store_config = MessageStoreConfig {
            store_path_root_dir: root,
            ..MessageStoreConfig::default()
        };
        let restarted = TopicConfigManager::new(&broker_config, &message_store_config, false, None);
        assert!(restarted.load());
        assert!(restarted.select_topic_config(&topic).is_none());
    }

    #[test]
    fn concurrent_absent_topic_state_cas_has_exactly_one_winner() {
        let (_temp_dir, manager) = test_topic_config_manager();
        let manager = Arc::new(manager);
        let barrier = Arc::new(Barrier::new(3));
        let topic = CheetahString::from_static_str("ConcurrentStateCasTopic");

        std::thread::scope(|scope| {
            let handles = [2_u32, 4_u32].map(|queues| {
                let manager = Arc::clone(&manager);
                let barrier = Arc::clone(&barrier);
                let topic = topic.clone();
                scope.spawn(move || {
                    barrier.wait();
                    manager.replace_topic_config_if_state(
                        &topic,
                        ExpectedState::Absent,
                        TopicConfig::with_queues(topic.clone(), queues, queues),
                        0,
                    )
                })
            });
            barrier.wait();
            let results = handles.map(|handle| handle.join().expect("worker should not panic"));
            assert_eq!(
                results
                    .iter()
                    .filter(|result| matches!(result, Ok(TopicConfigCompareAndSetStatus::Applied(_))))
                    .count(),
                1
            );
            assert_eq!(
                results
                    .iter()
                    .filter(|result| matches!(result, Ok(TopicConfigCompareAndSetStatus::StateConflict { .. })))
                    .count(),
                1
            );
        });
    }

    #[test]
    fn concurrent_updates_publish_complete_snapshot_and_serialize_persistence() {
        let (_temp_dir, manager) = test_topic_config_manager();
        let manager = Arc::new(manager);
        let barrier = Arc::new(Barrier::new(3));

        std::thread::scope(|scope| {
            for topic in ["ConcurrentTopicA", "ConcurrentTopicB"] {
                let manager = Arc::clone(&manager);
                let barrier = Arc::clone(&barrier);
                scope.spawn(move || {
                    barrier.wait();
                    manager.update_topic_config(TopicConfig::with_queues(topic, 1, 1), 0);
                });
            }
            barrier.wait();
        });

        assert!(manager
            .select_topic_config(&CheetahString::from_static_str("ConcurrentTopicA"))
            .is_some());
        assert!(manager
            .select_topic_config(&CheetahString::from_static_str("ConcurrentTopicB"))
            .is_some());
        assert_eq!(manager.data_version().counter(), 2);
    }

    #[test]
    fn master_replacement_removes_stale_topics_and_assigns_exact_version() {
        let (_temp_dir, manager) = test_topic_config_manager();
        let stale_topic = CheetahString::from_static_str("StaleTopic");
        let current_topic = CheetahString::from_static_str("CurrentTopic");
        manager.put_topic_config(TopicConfig::with_queues(stale_topic.clone(), 1, 1));
        let remote_version = DataVersion::with_values(17, 23, 5);
        let remote_table = HashMap::from([(
            current_topic.clone(),
            TopicConfig::with_queues(current_topic.clone(), 4, 6),
        )]);

        assert!(manager.replace_topic_config_table_from_master(remote_table, &remote_version));
        assert!(manager.select_topic_config(&stale_topic).is_none());
        let current = manager
            .select_topic_config(&current_topic)
            .expect("remote generation should be visible");
        assert_eq!(current.read_queue_nums, 4);
        assert_eq!(current.write_queue_nums, 6);
        assert_eq!(manager.data_version(), remote_version);
        assert!(!manager.replace_topic_config_table_from_master(HashMap::new(), &remote_version));
        assert!(manager.select_topic_config(&current_topic).is_some());
    }

    #[test]
    fn split_registration_reserves_versions_with_the_captured_table() {
        let (_temp_dir, manager) = test_topic_config_manager();
        manager.put_topic_config(TopicConfig::with_queues("SplitTopic", 1, 1));
        let base = manager.data_version().counter();

        let batches = manager
            .full_registration_snapshot(true, 1)
            .into_batches(|config| {
                let name = config.topic_name.clone().ok_or("missing topic name")?;
                Ok::<_, &str>((name, config))
            })
            .expect("captured topics are named");

        assert_eq!(batches.split.len(), 1);
        assert_eq!(batches.split[0].0.len(), 1);
        assert_eq!(batches.split[0].1.counter(), base + 1);
        assert!(batches.remaining.is_empty());
        assert_eq!(batches.final_data_version.counter(), base + 2);
        assert_eq!(manager.data_version(), batches.final_data_version);
    }

    #[test]
    fn registration_snapshot_resamples_current_generation() {
        let (_temp_dir, manager) = test_topic_config_manager();
        let topic = CheetahString::from_static_str("RegistrationTopic");
        let stale = manager.update_topic_config(TopicConfig::with_queues(topic.clone(), 1, 1), 0);
        let current = manager.update_topic_config(TopicConfig::with_queues(topic.clone(), 7, 9), 0);

        let (configs, data_version) = manager.topic_registration_snapshot(std::slice::from_ref(&topic));

        assert_eq!(configs.len(), 1);
        assert_eq!(configs[0].read_queue_nums, 7);
        assert_eq!(configs[0].write_queue_nums, 9);
        assert!(!Arc::ptr_eq(&configs[0], &stale.topic_config));
        assert!(Arc::ptr_eq(&configs[0], &current.topic_config));
        assert_eq!(data_version, current.data_version);
    }
}

#[cfg(all(test, feature = "rocksdb_store"))]
mod rocksdb_config_tests {
    use std::sync::Arc;

    use crate::config::broker_config::BrokerConfig;
    use crate::config::config_manager::ConfigManager;
    use cheetah_string::CheetahString;
    use rocketmq_model::common::config::TopicConfig;
    use rocketmq_store::MessageStoreConfig;
    use tempfile::TempDir;

    use crate::config::rocksdb_manager::RocksDbBrokerConfigManager;
    use crate::config::rocksdb_manager::RocksDbBrokerConfigManagerConfig;
    use crate::topic::manager::topic_config_manager::TopicConfigManager;

    #[tokio::test]
    async fn topic_config_manager_persists_single_topic_to_rocksdb_and_loads_after_restart() {
        let temp_dir = TempDir::new().expect("temp dir should be created");
        let (broker_config, message_store_config) = test_configs(&temp_dir);
        let rocksdb_path = temp_dir.path().join("config").join("topics");
        let rocksdb_manager = Arc::new(
            RocksDbBrokerConfigManager::open(RocksDbBrokerConfigManagerConfig::topic(rocksdb_path.clone()))
                .expect("rocksdb config manager should open"),
        );
        let topic_manager = TopicConfigManager::new_with_rocksdb_config_manager(
            &broker_config,
            &message_store_config,
            false,
            rocksdb_manager,
            None,
        );
        topic_manager.update_topic_config(TopicConfig::with_queues("TopicA", 4, 5), 0);
        topic_manager.persist().unwrap();
        drop(topic_manager);

        let restarted_rocksdb_manager = Arc::new(
            RocksDbBrokerConfigManager::open(RocksDbBrokerConfigManagerConfig::topic(rocksdb_path))
                .expect("rocksdb config manager should reopen"),
        );
        let restarted_manager = TopicConfigManager::new_with_rocksdb_config_manager(
            &broker_config,
            &message_store_config,
            false,
            restarted_rocksdb_manager,
            None,
        );

        assert!(restarted_manager.load());
        let loaded = restarted_manager
            .get_topic_config("TopicA")
            .expect("topic config should load from rocksdb");
        assert_eq!(loaded.read_queue_nums, 4);
        assert_eq!(loaded.write_queue_nums, 5);
        assert_eq!(restarted_manager.data_version().counter(), 1);
    }

    #[tokio::test]
    async fn topic_config_manager_delete_removes_topic_from_rocksdb() {
        let temp_dir = TempDir::new().expect("temp dir should be created");
        let (broker_config, message_store_config) = test_configs(&temp_dir);
        let rocksdb_path = temp_dir.path().join("config").join("topics-delete");
        let rocksdb_manager = Arc::new(
            RocksDbBrokerConfigManager::open(RocksDbBrokerConfigManagerConfig::topic(rocksdb_path.clone()))
                .expect("rocksdb config manager should open"),
        );
        let topic_manager = TopicConfigManager::new_with_rocksdb_config_manager(
            &broker_config,
            &message_store_config,
            false,
            rocksdb_manager,
            None,
        );
        let topic_name = CheetahString::from_static_str("TopicDelete");
        topic_manager.update_topic_config(TopicConfig::with_queues(topic_name.clone(), 1, 1), 0);
        topic_manager.persist().unwrap();
        topic_manager.delete_topic_config(&topic_name, 0);
        topic_manager.persist().unwrap();
        drop(topic_manager);

        let restarted_rocksdb_manager = Arc::new(
            RocksDbBrokerConfigManager::open(RocksDbBrokerConfigManagerConfig::topic(rocksdb_path))
                .expect("rocksdb config manager should reopen"),
        );
        let restarted_manager = TopicConfigManager::new_with_rocksdb_config_manager(
            &broker_config,
            &message_store_config,
            false,
            restarted_rocksdb_manager,
            None,
        );

        assert!(restarted_manager.load());
        assert!(restarted_manager.get_topic_config(topic_name.as_str()).is_none());
    }

    fn test_configs(temp_dir: &TempDir) -> (BrokerConfig, MessageStoreConfig) {
        let root = CheetahString::from_string(temp_dir.path().to_string_lossy().to_string());
        (
            BrokerConfig {
                store_path_root_dir: root.clone(),
                ..BrokerConfig::default()
            },
            MessageStoreConfig {
                store_path_root_dir: root,
                real_time_persist_rocksdb_config: true,
                ..MessageStoreConfig::default()
            },
        )
    }
}
