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

use std::collections::HashSet;
use std::collections::VecDeque;
use std::hash::Hash;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::sync::Arc;

use crate::config::broker_config::BrokerConfig;
use crate::config::config_manager::ConfigManager;
use crate::config::config_manager::MetadataLoadState;
use cheetah_string::CheetahString;
use dashmap::DashMap;
use rocketmq_filter::expression::Expression;
use rocketmq_filter::filter::FilterBindingError;
use rocketmq_filter::filter::FilterRegistryId;
use rocketmq_filter::filter::FilterRegistrySnapshot;
use rocketmq_filter::utils::bloom_filter::BloomFilter;
use rocketmq_filter::utils::bloom_filter_data::BloomFilterData;
use rocketmq_model::common::filter::expression_type::ExpressionType;
use rocketmq_protocol::protocol::fastjson;
use rocketmq_protocol::protocol::heartbeat::subscription_data::SubscriptionData;
use rocketmq_protocol::protocol::RemotingSerializable;
use rocketmq_runtime::common::time_utils::current_millis;
use rocketmq_store::MessageStoreConfig;

use crate::broker_path_config_helper::get_consumer_filter_path;
use crate::filter::consumer_filter_data::ConsumerFilterData;
use crate::filter::manager::consumer_filter_wrapper::ConsumerFilterWrapper;
use crate::filter::manager::consumer_filter_wrapper::FilterDataMapByTopic;

const MS_24_HOUR: u64 = 24 * 60 * 60 * 1000;
const LOAD_DEAD_MARKER_MS: u64 = 30 * 1000;
const DEFAULT_COMPILED_EXPRESSION_CACHE_MAX_ENTRIES: usize = 4096;
const DEFAULT_FAILED_EXPRESSION_CACHE_MAX_ENTRIES: usize = 1024;
const DEFAULT_BLOOM_FILTER_DATA_CACHE_MAX_ENTRIES: usize = 4096;

struct CachedExpressionEntry {
    compiled: Arc<dyn Expression + 'static>,
    sequence: u64,
}

#[derive(Clone, PartialEq, Eq, Hash)]
struct ExpressionCacheKey {
    registry: FilterRegistryId,
    expression_type: String,
    expression: String,
}

struct CachedFailureEntry {
    error: FilterBindingError,
    sequence: u64,
}

struct CachedBloomFilterDataEntry {
    data: BloomFilterData,
    sequence: u64,
}

struct ConsumerFilterManagerStats {
    compile_requests: AtomicU64,
    compiled_cache_hits: AtomicU64,
    compiled_cache_misses: AtomicU64,
    failed_cache_hits: AtomicU64,
    compile_successes: AtomicU64,
    compile_failures: AtomicU64,
    compiled_cache_evictions: AtomicU64,
    failed_cache_evictions: AtomicU64,
    bloom_filter_data_cache_hits: AtomicU64,
    bloom_filter_data_cache_misses: AtomicU64,
    bloom_filter_data_cache_evictions: AtomicU64,
}

impl Default for ConsumerFilterManagerStats {
    fn default() -> Self {
        Self {
            compile_requests: AtomicU64::new(0),
            compiled_cache_hits: AtomicU64::new(0),
            compiled_cache_misses: AtomicU64::new(0),
            failed_cache_hits: AtomicU64::new(0),
            compile_successes: AtomicU64::new(0),
            compile_failures: AtomicU64::new(0),
            compiled_cache_evictions: AtomicU64::new(0),
            failed_cache_evictions: AtomicU64::new(0),
            bloom_filter_data_cache_hits: AtomicU64::new(0),
            bloom_filter_data_cache_misses: AtomicU64::new(0),
            bloom_filter_data_cache_evictions: AtomicU64::new(0),
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ConsumerFilterManagerStatsSnapshot {
    pub compile_requests: u64,
    pub compiled_cache_hits: u64,
    pub compiled_cache_misses: u64,
    pub failed_cache_hits: u64,
    pub compile_successes: u64,
    pub compile_failures: u64,
    pub compiled_cache_evictions: u64,
    pub failed_cache_evictions: u64,
    pub bloom_filter_data_cache_hits: u64,
    pub bloom_filter_data_cache_misses: u64,
    pub bloom_filter_data_cache_evictions: u64,
    pub compiled_cache_entries: usize,
    pub failed_cache_entries: usize,
    pub bloom_filter_data_cache_entries: usize,
}

#[derive(Clone)]
pub(crate) struct ConsumerFilterManager {
    registry: Arc<FilterRegistrySnapshot>,
    _broker_config: Arc<BrokerConfig>,
    message_store_config: Arc<MessageStoreConfig>,
    consumer_filter_wrapper: Arc<parking_lot::RwLock<ConsumerFilterWrapper>>,
    load_state: MetadataLoadState,
    bloom_filter: Option<BloomFilter>,
    compiled_expression_cache: Arc<DashMap<ExpressionCacheKey, CachedExpressionEntry>>,
    failed_expression_cache: Arc<DashMap<ExpressionCacheKey, CachedFailureEntry>>,
    bloom_filter_data_cache: Arc<DashMap<String, CachedBloomFilterDataEntry>>,
    compiled_expression_cache_order: Arc<parking_lot::Mutex<VecDeque<(u64, ExpressionCacheKey)>>>,
    failed_expression_cache_order: Arc<parking_lot::Mutex<VecDeque<(u64, ExpressionCacheKey)>>>,
    bloom_filter_data_cache_order: Arc<parking_lot::Mutex<VecDeque<(u64, String)>>>,
    compiled_expression_cache_max_entries: usize,
    failed_expression_cache_max_entries: usize,
    bloom_filter_data_cache_max_entries: usize,
    cache_sequence: Arc<AtomicU64>,
    stats: Arc<ConsumerFilterManagerStats>,
}

impl ConsumerFilterManager {
    /// Creates a manager for SQL92 expressions.
    ///
    /// # Errors
    ///
    /// Returns an error when `max_error_rate_of_bloom_filter` is outside 1 to 99 or
    /// `expect_consumer_num_use_filter` is below 1.
    pub fn new(
        broker_config: Arc<BrokerConfig>,
        message_store_config: Arc<MessageStoreConfig>,
    ) -> rocketmq_error::Result<Self> {
        Self::with_registry(broker_config, message_store_config, FilterRegistrySnapshot::sql92())
    }

    pub(crate) fn with_registry(
        broker_config: Arc<BrokerConfig>,
        message_store_config: Arc<MessageStoreConfig>,
        registry: Arc<FilterRegistrySnapshot>,
    ) -> rocketmq_error::Result<Self> {
        Self::new_with_cache_capacity(
            broker_config,
            message_store_config,
            registry,
            DEFAULT_COMPILED_EXPRESSION_CACHE_MAX_ENTRIES,
            DEFAULT_FAILED_EXPRESSION_CACHE_MAX_ENTRIES,
            DEFAULT_BLOOM_FILTER_DATA_CACHE_MAX_ENTRIES,
        )
    }

    fn new_with_cache_capacity(
        mut broker_config: Arc<BrokerConfig>,
        message_store_config: Arc<MessageStoreConfig>,
        registry: Arc<FilterRegistrySnapshot>,
        compiled_expression_cache_max_entries: usize,
        failed_expression_cache_max_entries: usize,
        bloom_filter_data_cache_max_entries: usize,
    ) -> rocketmq_error::Result<Self> {
        let consumer_filter_wrapper = Arc::new(parking_lot::RwLock::new(ConsumerFilterWrapper::default()));
        let bloom_filter = BloomFilter::create_by_fn(
            broker_config.max_error_rate_of_bloom_filter,
            broker_config.expect_consumer_num_use_filter,
        )?;
        let broker_config_mut = Arc::make_mut(&mut broker_config);
        broker_config_mut.bit_map_length_consume_queue_ext = bloom_filter.m();
        Ok(ConsumerFilterManager {
            registry,
            _broker_config: broker_config,
            message_store_config,
            consumer_filter_wrapper,
            load_state: MetadataLoadState::new("consumer_filter"),
            bloom_filter: Some(bloom_filter),
            compiled_expression_cache: Arc::new(DashMap::new()),
            failed_expression_cache: Arc::new(DashMap::new()),
            bloom_filter_data_cache: Arc::new(DashMap::new()),
            compiled_expression_cache_order: Arc::new(parking_lot::Mutex::new(VecDeque::new())),
            failed_expression_cache_order: Arc::new(parking_lot::Mutex::new(VecDeque::new())),
            bloom_filter_data_cache_order: Arc::new(parking_lot::Mutex::new(VecDeque::new())),
            compiled_expression_cache_max_entries,
            failed_expression_cache_max_entries,
            bloom_filter_data_cache_max_entries,
            cache_sequence: Arc::new(AtomicU64::new(0)),
            stats: Arc::new(ConsumerFilterManagerStats::default()),
        })
    }

    pub fn resolve(
        &self,
        topic: CheetahString,
        consumer_group: CheetahString,
        expression: Option<CheetahString>,
        type_: Option<CheetahString>,
        client_version: u64,
    ) -> Option<ConsumerFilterData> {
        if ExpressionType::is_tag_type(type_.as_deref()) {
            return None;
        }

        if let Some(existing) = self
            .get_consumer_filter_data(&topic, &consumer_group)
            .filter(|filter_data| !filter_data.is_dead())
            .filter(|filter_data| filter_data.expression() == expression.as_ref())
            .filter(|filter_data| filter_data.expression_type() == type_.as_ref())
            .filter(|filter_data| filter_data.client_version() >= client_version)
        {
            return Some(existing);
        }

        let bloom_filter_data = self.generate_bloom_filter_data(consumer_group.as_str(), topic.as_str())?;
        self.build_with_compiled_expression(
            topic,
            consumer_group,
            expression,
            type_,
            client_version,
            Some(bloom_filter_data),
        )
    }

    pub fn register(&self, consumer_group: &str, subscriptions: &HashSet<SubscriptionData>) {
        let mut active_topics = HashSet::with_capacity(subscriptions.len());
        for subscription in subscriptions {
            active_topics.insert(subscription.topic.to_string());
            self.register_subscription(consumer_group, subscription);
        }

        let now = current_millis();
        let mut wrapper = self.consumer_filter_wrapper.write();
        for by_topic in wrapper.filter_data_by_topic.values_mut() {
            if let Some(filter_data) = by_topic.filter_data_map.get_mut(consumer_group) {
                if !active_topics.contains(filter_data.topic().as_str()) && !filter_data.is_dead() {
                    filter_data.set_dead_time(now);
                }
            }
        }
    }

    pub fn unregister(&self, consumer_group: &str) {
        let now = current_millis();
        let mut wrapper = self.consumer_filter_wrapper.write();
        for by_topic in wrapper.filter_data_by_topic.values_mut() {
            if let Some(filter_data) = by_topic.filter_data_map.get_mut(consumer_group) {
                if !filter_data.is_dead() {
                    filter_data.set_dead_time(now);
                }
            }
        }
    }

    pub fn get_consumer_filter_data(
        &self,
        topic: &CheetahString,
        consumer_group: &CheetahString,
    ) -> Option<ConsumerFilterData> {
        self.consumer_filter_wrapper
            .read()
            .filter_data_by_topic
            .get(topic.as_str())
            .and_then(|by_topic| by_topic.filter_data_map.get(consumer_group.as_str()))
            .cloned()
    }

    pub fn bloom_filter(&self) -> Option<&BloomFilter> {
        self.bloom_filter.as_ref()
    }

    pub fn get(&self, topic: &CheetahString) -> Option<Vec<ConsumerFilterData>> {
        let wrapper = self.consumer_filter_wrapper.read();
        let by_topic = wrapper.filter_data_by_topic.get(topic.as_str())?;
        if by_topic.filter_data_map.is_empty() {
            None
        } else {
            Some(by_topic.filter_data_map.values().cloned().collect())
        }
    }

    fn register_subscription(&self, consumer_group: &str, subscription: &SubscriptionData) -> bool {
        self.register_entry(
            subscription.topic.as_str(),
            consumer_group,
            subscription.sub_string.as_str(),
            subscription.expression_type.as_str(),
            subscription.sub_version as u64,
        )
    }

    fn register_entry(
        &self,
        topic: &str,
        consumer_group: &str,
        expression: &str,
        type_: &str,
        client_version: u64,
    ) -> bool {
        if ExpressionType::is_tag_type(Some(type_)) || expression.is_empty() {
            return false;
        }

        let Some(bloom_filter_data) = self.generate_bloom_filter_data(consumer_group, topic) else {
            return false;
        };

        let mut wrapper = self.consumer_filter_wrapper.write();
        let by_topic = wrapper
            .filter_data_by_topic
            .entry(topic.to_string())
            .or_insert_with(|| FilterDataMapByTopic {
                filter_data_map: Default::default(),
                topic: topic.to_string(),
            });

        let existing = by_topic.filter_data_map.get(consumer_group).cloned();
        match existing {
            None => {
                let filter_data = match self.build_with_compiled_expression(
                    CheetahString::from_slice(topic),
                    CheetahString::from_slice(consumer_group),
                    Some(CheetahString::from_slice(expression)),
                    Some(CheetahString::from_slice(type_)),
                    client_version,
                    Some(bloom_filter_data.clone()),
                ) {
                    Some(filter_data) => filter_data,
                    None => return false,
                };
                by_topic.filter_data_map.insert(consumer_group.to_string(), filter_data);
                true
            }
            Some(old) if client_version <= old.client_version() => {
                if client_version == old.client_version() && old.is_dead() {
                    if let Some(old) = by_topic.filter_data_map.get_mut(consumer_group) {
                        old.set_dead_time(0);
                    }
                    return true;
                }
                false
            }
            Some(old) => {
                let changed = old.expression().map(|value| value.as_str()) != Some(expression)
                    || old.expression_type().map(|value| value.as_str()) != Some(type_)
                    || old.bloom_filter_data() != Some(&bloom_filter_data);

                if changed {
                    let filter_data = match self.build_with_compiled_expression(
                        CheetahString::from_slice(topic),
                        CheetahString::from_slice(consumer_group),
                        Some(CheetahString::from_slice(expression)),
                        Some(CheetahString::from_slice(type_)),
                        client_version,
                        Some(bloom_filter_data.clone()),
                    ) {
                        Some(filter_data) => filter_data,
                        None => {
                            by_topic.filter_data_map.remove(consumer_group);
                            return false;
                        }
                    };
                    by_topic.filter_data_map.insert(consumer_group.to_string(), filter_data);
                    true
                } else {
                    if let Some(old) = by_topic.filter_data_map.get_mut(consumer_group) {
                        old.set_client_version(client_version);
                        if old.is_dead() {
                            old.set_dead_time(0);
                        }
                    }
                    true
                }
            }
        }
    }

    fn generate_bloom_filter_data(&self, consumer_group: &str, topic: &str) -> Option<BloomFilterData> {
        let cache_key = format!("{consumer_group}#{topic}");
        if let Some(entry) = self.bloom_filter_data_cache.get(&cache_key) {
            self.stats.bloom_filter_data_cache_hits.fetch_add(1, Ordering::Relaxed);
            return Some(entry.data.clone());
        }

        self.stats
            .bloom_filter_data_cache_misses
            .fetch_add(1, Ordering::Relaxed);
        let bloom_filter_data = self
            .bloom_filter
            .as_ref()
            .map(|filter| filter.generate(cache_key.as_str()))?;

        if self.bloom_filter_data_cache_max_entries == 0 {
            return Some(bloom_filter_data);
        }
        if let Some(existing) = self.bloom_filter_data_cache.get(&cache_key) {
            return Some(existing.data.clone());
        }

        let sequence = self.next_cache_sequence();
        self.bloom_filter_data_cache.insert(
            cache_key.clone(),
            CachedBloomFilterDataEntry {
                data: bloom_filter_data.clone(),
                sequence,
            },
        );
        self.bloom_filter_data_cache_order
            .lock()
            .push_back((sequence, cache_key));
        let evicted = Self::evict_if_needed(
            &self.bloom_filter_data_cache,
            &self.bloom_filter_data_cache_order,
            self.bloom_filter_data_cache_max_entries,
            |entry, sequence| entry.sequence == sequence,
        );
        self.stats
            .bloom_filter_data_cache_evictions
            .fetch_add(evicted, Ordering::Relaxed);

        Some(bloom_filter_data)
    }

    fn cache_key(&self, expression_type: &str, expression: &str) -> ExpressionCacheKey {
        ExpressionCacheKey {
            registry: self.registry.id(),
            expression_type: expression_type.to_owned(),
            expression: expression.to_owned(),
        }
    }

    fn clear_compile_caches(&self) {
        self.compiled_expression_cache.clear();
        self.failed_expression_cache.clear();
        self.bloom_filter_data_cache.clear();
        self.compiled_expression_cache_order.lock().clear();
        self.failed_expression_cache_order.lock().clear();
        self.bloom_filter_data_cache_order.lock().clear();
    }

    #[cfg(test)]
    fn cached_expression_count(&self) -> usize {
        self.compiled_expression_cache.len()
    }

    #[cfg(test)]
    fn cached_compile_failure_count(&self) -> usize {
        self.failed_expression_cache.len()
    }

    fn next_cache_sequence(&self) -> u64 {
        self.cache_sequence.fetch_add(1, Ordering::Relaxed) + 1
    }

    pub fn stats_snapshot(&self) -> ConsumerFilterManagerStatsSnapshot {
        ConsumerFilterManagerStatsSnapshot {
            compile_requests: self.stats.compile_requests.load(Ordering::Relaxed),
            compiled_cache_hits: self.stats.compiled_cache_hits.load(Ordering::Relaxed),
            compiled_cache_misses: self.stats.compiled_cache_misses.load(Ordering::Relaxed),
            failed_cache_hits: self.stats.failed_cache_hits.load(Ordering::Relaxed),
            compile_successes: self.stats.compile_successes.load(Ordering::Relaxed),
            compile_failures: self.stats.compile_failures.load(Ordering::Relaxed),
            compiled_cache_evictions: self.stats.compiled_cache_evictions.load(Ordering::Relaxed),
            failed_cache_evictions: self.stats.failed_cache_evictions.load(Ordering::Relaxed),
            bloom_filter_data_cache_hits: self.stats.bloom_filter_data_cache_hits.load(Ordering::Relaxed),
            bloom_filter_data_cache_misses: self.stats.bloom_filter_data_cache_misses.load(Ordering::Relaxed),
            bloom_filter_data_cache_evictions: self.stats.bloom_filter_data_cache_evictions.load(Ordering::Relaxed),
            compiled_cache_entries: self.compiled_expression_cache.len(),
            failed_cache_entries: self.failed_expression_cache.len(),
            bloom_filter_data_cache_entries: self.bloom_filter_data_cache.len(),
        }
    }

    fn evict_if_needed<K: Eq + Hash + Clone, T>(
        cache: &DashMap<K, T>,
        order: &parking_lot::Mutex<VecDeque<(u64, K)>>,
        max_entries: usize,
        entry_is_current: impl Fn(&T, u64) -> bool,
    ) -> u64 {
        if max_entries == 0 {
            cache.clear();
            order.lock().clear();
            return 0;
        }

        let mut evicted = 0;
        let mut order = order.lock();
        while cache.len() > max_entries {
            let Some((sequence, key)) = order.pop_front() else {
                break;
            };
            let should_remove = cache
                .get(&key)
                .is_some_and(|entry| entry_is_current(entry.value(), sequence));
            if should_remove {
                cache.remove(&key);
                evicted += 1;
            }
        }
        evicted
    }

    fn cache_compiled_expression(
        &self,
        cache_key: ExpressionCacheKey,
        compiled: Arc<dyn Expression + 'static>,
    ) -> Arc<dyn Expression + 'static> {
        if self.compiled_expression_cache_max_entries == 0 {
            return compiled;
        }
        if let Some(existing) = self.compiled_expression_cache.get(&cache_key) {
            return existing.compiled.clone();
        }

        let sequence = self.next_cache_sequence();
        self.compiled_expression_cache.insert(
            cache_key.clone(),
            CachedExpressionEntry {
                compiled: compiled.clone(),
                sequence,
            },
        );
        self.compiled_expression_cache_order
            .lock()
            .push_back((sequence, cache_key));
        let evicted = Self::evict_if_needed(
            &self.compiled_expression_cache,
            &self.compiled_expression_cache_order,
            self.compiled_expression_cache_max_entries,
            |entry, sequence| entry.sequence == sequence,
        );
        self.stats
            .compiled_cache_evictions
            .fetch_add(evicted, Ordering::Relaxed);
        compiled
    }

    fn cache_compile_failure(&self, cache_key: ExpressionCacheKey, error: FilterBindingError) {
        if self.failed_expression_cache_max_entries == 0 {
            return;
        }
        if self.failed_expression_cache.contains_key(&cache_key) {
            return;
        }

        let sequence = self.next_cache_sequence();
        self.failed_expression_cache
            .insert(cache_key.clone(), CachedFailureEntry { error, sequence });
        self.failed_expression_cache_order
            .lock()
            .push_back((sequence, cache_key));
        let evicted = Self::evict_if_needed(
            &self.failed_expression_cache,
            &self.failed_expression_cache_order,
            self.failed_expression_cache_max_entries,
            |entry, sequence| entry.sequence == sequence,
        );
        self.stats.failed_cache_evictions.fetch_add(evicted, Ordering::Relaxed);
    }

    pub(crate) fn compile_with_cache(
        &self,
        expression_type: &str,
        expression: &str,
    ) -> Result<Arc<dyn Expression + 'static>, FilterBindingError> {
        let cache_key = self.cache_key(expression_type, expression);
        self.stats.compile_requests.fetch_add(1, Ordering::Relaxed);
        if let Some(entry) = self.failed_expression_cache.get(&cache_key) {
            self.stats.failed_cache_hits.fetch_add(1, Ordering::Relaxed);
            return Err(entry.error);
        }
        if let Some(entry) = self.compiled_expression_cache.get(&cache_key) {
            self.stats.compiled_cache_hits.fetch_add(1, Ordering::Relaxed);
            return Ok(entry.compiled.clone());
        }
        self.stats.compiled_cache_misses.fetch_add(1, Ordering::Relaxed);

        let compiled = match self.registry.compile(expression_type, expression) {
            Ok(compiled) => Arc::new(compiled) as Arc<dyn Expression>,
            Err(error) => {
                self.stats.compile_failures.fetch_add(1, Ordering::Relaxed);
                self.cache_compile_failure(cache_key, error);
                return Err(error);
            }
        };

        self.stats.compile_successes.fetch_add(1, Ordering::Relaxed);
        self.failed_expression_cache.remove(&cache_key);
        Ok(self.cache_compiled_expression(cache_key, compiled))
    }

    fn build_with_compiled_expression(
        &self,
        topic: CheetahString,
        consumer_group: CheetahString,
        expression: Option<CheetahString>,
        type_: Option<CheetahString>,
        client_version: u64,
        bloom_filter_data: Option<BloomFilterData>,
    ) -> Option<ConsumerFilterData> {
        if ExpressionType::is_tag_type(type_.as_deref()) {
            return None;
        }

        let expression_text = expression.as_ref().filter(|value| !value.is_empty())?;
        let expression_type = type_.as_ref()?;
        let compiled = self
            .compile_with_cache(expression_type.as_str(), expression_text.as_str())
            .ok()?;

        let mut consumer_filter_data = ConsumerFilterData::default();
        consumer_filter_data.set_topic(topic);
        consumer_filter_data.set_consumer_group(consumer_group);
        consumer_filter_data.set_born_time(current_millis());
        consumer_filter_data.set_dead_time(0);
        consumer_filter_data.set_expression(expression);
        consumer_filter_data.set_expression_type(type_);
        consumer_filter_data.set_client_version(client_version);
        consumer_filter_data.set_bloom_filter_data(bloom_filter_data);
        consumer_filter_data.set_compiled_expression_arc(compiled);

        Some(consumer_filter_data)
    }

    fn compile_filter_data(&self, filter_data: &mut ConsumerFilterData) -> bool {
        let Some(expression) = filter_data.expression() else {
            return false;
        };
        let Some(expression_type) = filter_data.expression_type() else {
            return false;
        };
        let Ok(compiled) = self.compile_with_cache(expression_type.as_str(), expression.as_str()) else {
            return false;
        };
        filter_data.set_compiled_expression_arc(compiled);
        true
    }

    fn clean(&self) {
        let mut wrapper = self.consumer_filter_wrapper.write();
        wrapper.filter_data_by_topic.retain(|_, by_topic| {
            by_topic.filter_data_map.retain(|_, filter_data| {
                filter_data
                    .how_long_after_death()
                    .map(|elapsed| elapsed < MS_24_HOUR)
                    .unwrap_or(true)
            });
            !by_topic.filter_data_map.is_empty()
        });
    }
}

impl ConfigManager for ConsumerFilterManager {
    fn load_state(&self) -> &MetadataLoadState {
        &self.load_state
    }

    fn stop(&mut self) -> bool {
        self.clear_compile_caches();
        true
    }

    fn config_file_path(&self) -> String {
        get_consumer_filter_path(self.message_store_config.store_path_root_dir.as_str())
    }

    fn encode_pretty(&self, pretty_format: bool) -> String {
        self.clean();
        let wrapper = self.consumer_filter_wrapper.read().clone();
        if pretty_format {
            wrapper.serialize_json_pretty().unwrap_or_default()
        } else {
            wrapper.serialize_json().unwrap_or_default()
        }
    }

    fn decode(&self, json_string: &str) -> serde_json::Result<()> {
        let mut wrapper = fastjson::from_str::<ConsumerFilterWrapper>(json_string)?;

        let mut bloom_changed = false;
        let now = current_millis();
        wrapper.filter_data_by_topic.retain(|_, by_topic| {
            by_topic.filter_data_map.retain(|_, filter_data| {
                if !self.compile_filter_data(filter_data) {
                    return false;
                }

                if !self
                    .bloom_filter
                    .as_ref()
                    .is_some_and(|bloom_filter| bloom_filter.is_valid(filter_data.bloom_filter_data()))
                {
                    bloom_changed = true;
                    return false;
                }

                if filter_data.dead_time() == 0 {
                    let dead_time = now.saturating_sub(LOAD_DEAD_MARKER_MS).max(filter_data.born_time());
                    filter_data.set_dead_time(dead_time);
                }

                true
            });

            !by_topic.filter_data_map.is_empty()
        });

        if !bloom_changed {
            *self.consumer_filter_wrapper.write() = wrapper;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    use super::*;
    use crate::config::config_manager::ConfigManager;
    use rocketmq_filter::expression::EvaluationContext;
    use rocketmq_filter::expression::EvaluationError;
    use rocketmq_filter::expression::Expression;
    use rocketmq_filter::expression::MessageEvaluationContext;
    use rocketmq_filter::expression::Value as ExprValue;
    use rocketmq_filter::expression::Value;
    use rocketmq_filter::filter::Filter;
    use rocketmq_filter::filter::FilterCompileError;
    use rocketmq_filter::filter::FilterCompileErrorKind;
    use rocketmq_filter::filter::FilterCompileStage;
    use rocketmq_filter::filter::FilterRegistryBuilder;

    fn new_manager() -> ConsumerFilterManager {
        ConsumerFilterManager::new(
            Arc::new(BrokerConfig::default()),
            Arc::new(MessageStoreConfig::default()),
        )
        .unwrap()
    }

    fn new_manager_with_registry(registry: Arc<FilterRegistrySnapshot>) -> ConsumerFilterManager {
        ConsumerFilterManager::with_registry(
            Arc::new(BrokerConfig::default()),
            Arc::new(MessageStoreConfig::default()),
            registry,
        )
        .unwrap()
    }

    #[test]
    fn settings_out_of_range_are_an_error_instead_of_a_panic() {
        let create = |error_rate, consumers| {
            let broker_config = BrokerConfig {
                max_error_rate_of_bloom_filter: error_rate,
                expect_consumer_num_use_filter: consumers,
                ..BrokerConfig::default()
            };
            ConsumerFilterManager::new(Arc::new(broker_config), Arc::new(MessageStoreConfig::default()))
                .map(drop)
                .map_err(|error| error.descriptor())
        };
        // Everything that the configuration checks let through.
        for error_rate in 1..=99 {
            assert_eq!(create(error_rate, 1), Ok(()), "{error_rate}");
        }
        for (error_rate, consumers) in [(0, 32), (100, 32), (20, 0), (20, -1)] {
            assert_eq!(
                create(error_rate, consumers),
                Err(&rocketmq_error::PROTOCOL_FILTER_INVALID)
            );
        }
    }

    fn temp_test_root(label: &str) -> PathBuf {
        let mut path = std::env::temp_dir();
        path.push(format!(
            "rocketmq-rust-consumer-filter-manager-{}-{}",
            std::process::id(),
            label
        ));
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(&path).expect("create temp test root");
        path
    }

    fn sql_subscription(topic: &str, expression: &str, version: i64) -> SubscriptionData {
        SubscriptionData {
            topic: CheetahString::from_slice(topic),
            sub_string: CheetahString::from_slice(expression),
            expression_type: CheetahString::from_static_str(ExpressionType::SQL92),
            sub_version: version,
            ..Default::default()
        }
    }

    #[test]
    fn resolve_compiles_sql_expression() {
        let filter_data = new_manager()
            .resolve(
                CheetahString::from_slice("TopicTest"),
                CheetahString::from_slice("GroupTest"),
                Some(CheetahString::from_slice(
                    "region IN ('hz', 'sh') AND name CONTAINS 'rocket' AND score BETWEEN 0 AND 100",
                )),
                Some(CheetahString::from_static_str(ExpressionType::SQL92)),
                7,
            )
            .expect("SQL filter should be built");

        let mut context = MessageEvaluationContext::default();
        context.put("region", "sh");
        context.put("name", "rocketmq-rust");
        context.put("score", "99");

        assert_eq!(
            filter_data
                .compiled_expression()
                .as_ref()
                .unwrap()
                .evaluate(&context)
                .unwrap(),
            Value::Boolean(true)
        );
    }

    #[test]
    fn register_and_get_consumer_filter_data() {
        let manager = new_manager();
        let subscriptions = HashSet::from([sql_subscription("TopicTest", "color = 'blue'", 9)]);

        manager.register("GroupTest", &subscriptions);

        let filter_data = manager
            .get_consumer_filter_data(
                &CheetahString::from_slice("TopicTest"),
                &CheetahString::from_slice("GroupTest"),
            )
            .expect("registered filter data should be stored");

        assert!(filter_data.compiled_expression().is_some());
        assert!(filter_data.bloom_filter_data().is_some());
    }

    #[test]
    fn resolve_reuses_registered_filter_data_for_matching_subscription() {
        let manager = new_manager();
        let subscriptions = HashSet::from([sql_subscription("TopicTest", "color = 'blue'", 9)]);
        manager.register("GroupTest", &subscriptions);

        let registered = manager
            .get_consumer_filter_data(
                &CheetahString::from_slice("TopicTest"),
                &CheetahString::from_slice("GroupTest"),
            )
            .expect("registered filter data should exist");

        let resolved = manager
            .resolve(
                CheetahString::from_slice("TopicTest"),
                CheetahString::from_slice("GroupTest"),
                Some(CheetahString::from_slice("color = 'blue'")),
                Some(CheetahString::from_static_str(ExpressionType::SQL92)),
                9,
            )
            .expect("resolved filter data should exist");

        assert!(resolved.bloom_filter_data().is_some());
        assert!(std::sync::Arc::ptr_eq(
            registered.compiled_expression().as_ref().unwrap(),
            resolved.compiled_expression().as_ref().unwrap()
        ));
    }

    #[test]
    fn resolve_builds_request_scoped_filter_data_with_bloom_and_cached_expression() {
        let manager = new_manager();

        let first = manager
            .resolve(
                CheetahString::from_slice("TopicTest"),
                CheetahString::from_slice("GroupTest"),
                Some(CheetahString::from_slice("color = 'blue'")),
                Some(CheetahString::from_static_str(ExpressionType::SQL92)),
                9,
            )
            .expect("resolved filter data should exist");
        let second = manager
            .resolve(
                CheetahString::from_slice("TopicTest"),
                CheetahString::from_slice("GroupTest"),
                Some(CheetahString::from_slice("color = 'blue'")),
                Some(CheetahString::from_static_str(ExpressionType::SQL92)),
                10,
            )
            .expect("resolved filter data should exist");

        assert!(manager
            .get_consumer_filter_data(
                &CheetahString::from_slice("TopicTest"),
                &CheetahString::from_slice("GroupTest"),
            )
            .is_none());
        assert!(first.bloom_filter_data().is_some());
        assert!(second.bloom_filter_data().is_some());
        assert!(std::sync::Arc::ptr_eq(
            first.compiled_expression().as_ref().unwrap(),
            second.compiled_expression().as_ref().unwrap()
        ));
    }

    #[derive(Debug)]
    struct FailingFilter {
        filter_type: String,
        compile_count: Arc<AtomicUsize>,
    }

    impl Filter for FailingFilter {
        fn try_compile(&self, _expr: &str) -> Result<Box<dyn Expression>, FilterCompileError> {
            self.compile_count.fetch_add(1, Ordering::Relaxed);
            Err(FilterCompileError::new(
                FilterCompileErrorKind::UnexpectedToken,
                FilterCompileStage::Parse,
                None,
            ))
        }

        fn of_type(&self) -> &str {
            self.filter_type.as_str()
        }
    }

    #[derive(Debug)]
    struct LiteralTrueExpression;

    impl std::fmt::Display for LiteralTrueExpression {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "true")
        }
    }

    impl Expression for LiteralTrueExpression {
        fn evaluate(&self, _context: &dyn EvaluationContext) -> Result<ExprValue, EvaluationError> {
            Ok(ExprValue::Boolean(true))
        }
    }

    #[derive(Debug)]
    struct PassingFilter {
        filter_type: String,
    }

    impl Filter for PassingFilter {
        fn try_compile(&self, _expr: &str) -> Result<Box<dyn Expression>, FilterCompileError> {
            Ok(Box::new(LiteralTrueExpression))
        }

        fn of_type(&self) -> &str {
            self.filter_type.as_str()
        }
    }

    #[derive(Debug)]
    struct CountingPassingFilter {
        filter_type: String,
        compile_count: Arc<AtomicUsize>,
    }

    impl Filter for CountingPassingFilter {
        fn try_compile(&self, _expr: &str) -> Result<Box<dyn Expression>, FilterCompileError> {
            self.compile_count.fetch_add(1, Ordering::Relaxed);
            Ok(Box::new(LiteralTrueExpression))
        }

        fn of_type(&self) -> &str {
            self.filter_type.as_str()
        }
    }

    #[test]
    fn resolve_negative_cache_avoids_recompiling_same_invalid_expression() {
        let filter_type = format!("COUNT_FAIL_{}", current_millis());
        let compile_count = Arc::new(AtomicUsize::new(0));
        let mut registry = FilterRegistryBuilder::with_sql92();
        registry
            .register(Arc::new(FailingFilter {
                filter_type: filter_type.clone(),
                compile_count: compile_count.clone(),
            }))
            .unwrap();

        let manager = new_manager_with_registry(registry.build().unwrap());
        let first = manager.resolve(
            CheetahString::from_slice("TopicTest"),
            CheetahString::from_slice("GroupTest"),
            Some(CheetahString::from_slice("bad expression")),
            Some(CheetahString::from_string(filter_type.clone())),
            9,
        );
        let second = manager.resolve(
            CheetahString::from_slice("TopicTest"),
            CheetahString::from_slice("GroupTest"),
            Some(CheetahString::from_slice("bad expression")),
            Some(CheetahString::from_string(filter_type.clone())),
            10,
        );

        assert!(first.is_none());
        assert!(second.is_none());
        assert_eq!(compile_count.load(Ordering::Relaxed), 1);
        assert_eq!(manager.cached_compile_failure_count(), 1);
    }

    #[test]
    fn instance_compilations_and_negative_caches_are_isolated() {
        let filter_type = "INSTANCE_FILTER";
        let failures = Arc::new(AtomicUsize::new(0));
        let mut rejected_registry = FilterRegistryBuilder::with_sql92();
        rejected_registry
            .register(Arc::new(FailingFilter {
                filter_type: filter_type.into(),
                compile_count: failures.clone(),
            }))
            .unwrap();
        let rejected = new_manager_with_registry(rejected_registry.build().unwrap());
        let mut accepted_registry = FilterRegistryBuilder::with_sql92();
        accepted_registry
            .register(Arc::new(PassingFilter {
                filter_type: filter_type.into(),
            }))
            .unwrap();
        let accepted_registry = accepted_registry.build().unwrap();
        let retained_registry = Arc::downgrade(&accepted_registry);
        let accepted = new_manager_with_registry(accepted_registry);
        for _ in 0..2 {
            assert!(matches!(
                rejected.compile_with_cache(filter_type, "same input"),
                Err(FilterBindingError::Compile(_))
            ));
        }
        assert_eq!(failures.load(Ordering::Relaxed), 1);
        let data = accepted
            .resolve(
                "TopicTest".into(),
                "GroupTest".into(),
                Some("same input".into()),
                Some(filter_type.into()),
                1,
            )
            .unwrap();
        assert_eq!(accepted.cached_compile_failure_count(), 0);
        assert_eq!(rejected.cached_expression_count(), 0);
        let cloned = data.clone();
        assert!(Arc::ptr_eq(
            data.compiled_expression().as_ref().unwrap(),
            cloned.compiled_expression().as_ref().unwrap()
        ));
        let serialized = serde_json::to_value(&data).unwrap();
        let restored: ConsumerFilterData = serde_json::from_value(serialized.clone()).unwrap();
        assert!(restored.compiled_expression().is_none());
        assert_eq!(serde_json::to_value(restored).unwrap(), serialized);
        let fields: std::collections::BTreeSet<_> =
            serialized.as_object().unwrap().keys().map(String::as_str).collect();
        assert_eq!(
            fields,
            std::collections::BTreeSet::from([
                "consumerGroup",
                "topic",
                "expression",
                "expressionType",
                "bornTime",
                "deadTime",
                "bloomFilterData",
                "clientVersion",
            ])
        );
        drop(data);
        drop(accepted);
        assert!(retained_registry.upgrade().is_some());
        assert_eq!(
            cloned
                .compiled_expression()
                .as_ref()
                .unwrap()
                .evaluate(&MessageEvaluationContext::default())
                .unwrap(),
            ExprValue::Boolean(true),
        );
        drop(cloned);
        assert!(retained_registry.upgrade().is_none());
    }

    #[test]
    fn stats_snapshot_tracks_compiled_cache_hits_and_successes() {
        let filter_type = format!("COUNT_STATS_PASS_{}", current_millis());
        let compile_count = Arc::new(AtomicUsize::new(0));
        let mut registry = FilterRegistryBuilder::with_sql92();
        registry
            .register(Arc::new(CountingPassingFilter {
                filter_type: filter_type.clone(),
                compile_count: compile_count.clone(),
            }))
            .unwrap();

        let manager = new_manager_with_registry(registry.build().unwrap());
        let _ = manager.resolve(
            CheetahString::from_slice("TopicTest"),
            CheetahString::from_slice("GroupTest"),
            Some(CheetahString::from_slice("expr-1")),
            Some(CheetahString::from_string(filter_type.clone())),
            1,
        );
        let _ = manager.resolve(
            CheetahString::from_slice("TopicTest"),
            CheetahString::from_slice("GroupTest"),
            Some(CheetahString::from_slice("expr-1")),
            Some(CheetahString::from_string(filter_type.clone())),
            2,
        );

        let stats = manager.stats_snapshot();
        assert_eq!(compile_count.load(Ordering::Relaxed), 1);
        assert_eq!(stats.compile_requests, 2);
        assert_eq!(stats.compiled_cache_hits, 1);
        assert_eq!(stats.compiled_cache_misses, 1);
        assert_eq!(stats.failed_cache_hits, 0);
        assert_eq!(stats.compile_successes, 1);
        assert_eq!(stats.compile_failures, 0);
        assert_eq!(stats.compiled_cache_entries, 1);
        assert_eq!(stats.failed_cache_entries, 0);
    }

    #[test]
    fn stats_snapshot_tracks_failed_cache_hits_and_evictions() {
        let filter_type = format!("COUNT_STATS_FAIL_{}", current_millis());
        let compile_count = Arc::new(AtomicUsize::new(0));
        let mut registry = FilterRegistryBuilder::with_sql92();
        registry
            .register(Arc::new(FailingFilter {
                filter_type: filter_type.clone(),
                compile_count: compile_count.clone(),
            }))
            .unwrap();

        let manager = ConsumerFilterManager::new_with_cache_capacity(
            Arc::new(BrokerConfig::default()),
            Arc::new(MessageStoreConfig::default()),
            registry.build().unwrap(),
            2,
            1,
            2,
        )
        .unwrap();
        let _ = manager.resolve(
            CheetahString::from_slice("TopicTest"),
            CheetahString::from_slice("GroupTest"),
            Some(CheetahString::from_slice("bad-1")),
            Some(CheetahString::from_string(filter_type.clone())),
            1,
        );
        let _ = manager.resolve(
            CheetahString::from_slice("TopicTest"),
            CheetahString::from_slice("GroupTest"),
            Some(CheetahString::from_slice("bad-1")),
            Some(CheetahString::from_string(filter_type.clone())),
            2,
        );
        let _ = manager.resolve(
            CheetahString::from_slice("TopicTest"),
            CheetahString::from_slice("GroupTest"),
            Some(CheetahString::from_slice("bad-2")),
            Some(CheetahString::from_string(filter_type.clone())),
            3,
        );
        let _ = manager.resolve(
            CheetahString::from_slice("TopicTest"),
            CheetahString::from_slice("GroupTest"),
            Some(CheetahString::from_slice("bad-1")),
            Some(CheetahString::from_string(filter_type.clone())),
            4,
        );

        let stats = manager.stats_snapshot();
        assert_eq!(compile_count.load(Ordering::Relaxed), 3);
        assert_eq!(stats.compile_requests, 4);
        assert_eq!(stats.compiled_cache_hits, 0);
        assert_eq!(stats.compiled_cache_misses, 3);
        assert_eq!(stats.failed_cache_hits, 1);
        assert_eq!(stats.compile_successes, 0);
        assert_eq!(stats.compile_failures, 3);
        assert_eq!(stats.failed_cache_evictions, 2);
        assert_eq!(stats.failed_cache_entries, 1);
    }

    #[test]
    fn stats_snapshot_tracks_bloom_filter_cache_hits_and_misses() {
        let manager = new_manager();
        let _ = manager.resolve(
            CheetahString::from_slice("TopicTest"),
            CheetahString::from_slice("GroupTest"),
            Some(CheetahString::from_slice("color = 'blue'")),
            Some(CheetahString::from_static_str(ExpressionType::SQL92)),
            1,
        );
        let _ = manager.resolve(
            CheetahString::from_slice("TopicTest"),
            CheetahString::from_slice("GroupTest"),
            Some(CheetahString::from_slice("color = 'blue'")),
            Some(CheetahString::from_static_str(ExpressionType::SQL92)),
            2,
        );

        let stats = manager.stats_snapshot();
        assert_eq!(stats.bloom_filter_data_cache_hits, 1);
        assert_eq!(stats.bloom_filter_data_cache_misses, 1);
        assert_eq!(stats.bloom_filter_data_cache_entries, 1);
    }

    #[test]
    fn bloom_filter_data_cache_evicts_oldest_entries_when_capacity_is_exceeded() {
        let manager = ConsumerFilterManager::new_with_cache_capacity(
            Arc::new(BrokerConfig::default()),
            Arc::new(MessageStoreConfig::default()),
            FilterRegistrySnapshot::sql92(),
            2,
            2,
            1,
        )
        .unwrap();
        let _ = manager.resolve(
            CheetahString::from_slice("TopicA"),
            CheetahString::from_slice("GroupA"),
            Some(CheetahString::from_slice("color = 'blue'")),
            Some(CheetahString::from_static_str(ExpressionType::SQL92)),
            1,
        );
        let _ = manager.resolve(
            CheetahString::from_slice("TopicB"),
            CheetahString::from_slice("GroupA"),
            Some(CheetahString::from_slice("color = 'blue'")),
            Some(CheetahString::from_static_str(ExpressionType::SQL92)),
            2,
        );
        let _ = manager.resolve(
            CheetahString::from_slice("TopicA"),
            CheetahString::from_slice("GroupA"),
            Some(CheetahString::from_slice("color = 'blue'")),
            Some(CheetahString::from_static_str(ExpressionType::SQL92)),
            3,
        );

        let stats = manager.stats_snapshot();
        assert_eq!(stats.bloom_filter_data_cache_entries, 1);
        assert_eq!(stats.bloom_filter_data_cache_evictions, 2);
        assert_eq!(stats.bloom_filter_data_cache_misses, 3);
        assert_eq!(stats.bloom_filter_data_cache_hits, 0);
    }

    #[test]
    fn stop_clears_compile_caches() {
        let passing_type = format!("COUNT_PASS_{}", current_millis());
        let mut registry = FilterRegistryBuilder::with_sql92();
        registry
            .register(Arc::new(PassingFilter {
                filter_type: passing_type.clone(),
            }))
            .unwrap();

        let mut manager = new_manager_with_registry(registry.build().unwrap());
        let _ = manager.resolve(
            CheetahString::from_slice("TopicTest"),
            CheetahString::from_slice("GroupTest"),
            Some(CheetahString::from_slice("ok")),
            Some(CheetahString::from_string(passing_type.clone())),
            9,
        );
        let _ = manager.resolve(
            CheetahString::from_slice("TopicTest"),
            CheetahString::from_slice("GroupTest"),
            Some(CheetahString::from_slice("bad")),
            Some(CheetahString::from_string("UNKNOWN_FILTER_TYPE".to_string())),
            10,
        );

        assert_eq!(manager.cached_expression_count(), 1);
        assert_eq!(manager.cached_compile_failure_count(), 1);

        assert!(manager.stop());
        assert_eq!(manager.cached_expression_count(), 0);
        assert_eq!(manager.cached_compile_failure_count(), 0);
    }

    #[test]
    fn compiled_expression_cache_evicts_oldest_entries_when_capacity_is_exceeded() {
        let filter_type = format!("COUNT_BOUNDED_PASS_{}", current_millis());
        let compile_count = Arc::new(AtomicUsize::new(0));
        let mut registry = FilterRegistryBuilder::with_sql92();
        registry
            .register(Arc::new(CountingPassingFilter {
                filter_type: filter_type.clone(),
                compile_count: compile_count.clone(),
            }))
            .unwrap();

        let manager = ConsumerFilterManager::new_with_cache_capacity(
            Arc::new(BrokerConfig::default()),
            Arc::new(MessageStoreConfig::default()),
            registry.build().unwrap(),
            2,
            2,
            2,
        )
        .unwrap();

        let _ = manager.resolve(
            CheetahString::from_slice("TopicTest"),
            CheetahString::from_slice("GroupTest"),
            Some(CheetahString::from_slice("expr-1")),
            Some(CheetahString::from_string(filter_type.clone())),
            1,
        );
        let _ = manager.resolve(
            CheetahString::from_slice("TopicTest"),
            CheetahString::from_slice("GroupTest"),
            Some(CheetahString::from_slice("expr-2")),
            Some(CheetahString::from_string(filter_type.clone())),
            2,
        );
        let _ = manager.resolve(
            CheetahString::from_slice("TopicTest"),
            CheetahString::from_slice("GroupTest"),
            Some(CheetahString::from_slice("expr-3")),
            Some(CheetahString::from_string(filter_type.clone())),
            3,
        );
        let _ = manager.resolve(
            CheetahString::from_slice("TopicTest"),
            CheetahString::from_slice("GroupTest"),
            Some(CheetahString::from_slice("expr-1")),
            Some(CheetahString::from_string(filter_type.clone())),
            4,
        );

        assert_eq!(manager.cached_expression_count(), 2);
        assert_eq!(compile_count.load(Ordering::Relaxed), 4);
    }

    #[test]
    fn failed_expression_cache_evicts_oldest_entries_when_capacity_is_exceeded() {
        let filter_type = format!("COUNT_BOUNDED_FAIL_{}", current_millis());
        let compile_count = Arc::new(AtomicUsize::new(0));
        let mut registry = FilterRegistryBuilder::with_sql92();
        registry
            .register(Arc::new(FailingFilter {
                filter_type: filter_type.clone(),
                compile_count: compile_count.clone(),
            }))
            .unwrap();

        let manager = ConsumerFilterManager::new_with_cache_capacity(
            Arc::new(BrokerConfig::default()),
            Arc::new(MessageStoreConfig::default()),
            registry.build().unwrap(),
            2,
            1,
            2,
        )
        .unwrap();

        let _ = manager.resolve(
            CheetahString::from_slice("TopicTest"),
            CheetahString::from_slice("GroupTest"),
            Some(CheetahString::from_slice("bad-1")),
            Some(CheetahString::from_string(filter_type.clone())),
            1,
        );
        let _ = manager.resolve(
            CheetahString::from_slice("TopicTest"),
            CheetahString::from_slice("GroupTest"),
            Some(CheetahString::from_slice("bad-2")),
            Some(CheetahString::from_string(filter_type.clone())),
            2,
        );
        let _ = manager.resolve(
            CheetahString::from_slice("TopicTest"),
            CheetahString::from_slice("GroupTest"),
            Some(CheetahString::from_slice("bad-1")),
            Some(CheetahString::from_string(filter_type.clone())),
            3,
        );

        assert_eq!(manager.cached_compile_failure_count(), 1);
        assert_eq!(compile_count.load(Ordering::Relaxed), 3);
    }

    #[test]
    fn decode_restores_compiled_expression() {
        let manager = new_manager();
        let subscriptions = HashSet::from([sql_subscription("TopicTest", "color = 'blue'", 9)]);
        manager.register("GroupTest", &subscriptions);

        let encoded = manager.encode_pretty(false);

        let restored = new_manager();
        restored.decode(&encoded).unwrap();
        let filter_data = restored
            .get_consumer_filter_data(
                &CheetahString::from_slice("TopicTest"),
                &CheetahString::from_slice("GroupTest"),
            )
            .expect("decoded filter data should exist");

        let mut context = MessageEvaluationContext::default();
        context.put("color", "blue");

        assert!(filter_data.dead_time() >= filter_data.born_time());
        assert_eq!(
            filter_data
                .compiled_expression()
                .as_ref()
                .unwrap()
                .evaluate(&context)
                .unwrap(),
            Value::Boolean(true)
        );
    }

    #[test]
    fn register_same_version_revives_dead_filter_data() {
        let manager = new_manager();
        let subscriptions = HashSet::from([sql_subscription("TopicTest", "color = 'blue'", 9)]);
        manager.register("GroupTest", &subscriptions);
        manager.unregister("GroupTest");

        let dead = manager
            .get_consumer_filter_data(
                &CheetahString::from_slice("TopicTest"),
                &CheetahString::from_slice("GroupTest"),
            )
            .expect("dead filter data should still exist before cleanup");
        assert!(dead.is_dead());

        manager.register("GroupTest", &subscriptions);

        let revived = manager
            .get_consumer_filter_data(
                &CheetahString::from_slice("TopicTest"),
                &CheetahString::from_slice("GroupTest"),
            )
            .expect("filter data should be revived");
        assert!(!revived.is_dead());
        assert_eq!(revived.client_version(), 9);
        assert!(revived.compiled_expression().is_some());
    }

    #[test]
    fn encode_pretty_cleans_filters_dead_for_more_than_24_hours() {
        let manager = new_manager();
        let subscriptions = HashSet::from([sql_subscription("TopicTest", "color = 'blue'", 9)]);
        manager.register("GroupTest", &subscriptions);

        {
            let mut wrapper = manager.consumer_filter_wrapper.write();
            let filter_data = wrapper
                .filter_data_by_topic
                .get_mut("TopicTest")
                .and_then(|by_topic| by_topic.filter_data_map.get_mut("GroupTest"))
                .expect("registered filter data should exist");
            let dead_time = current_millis().saturating_sub(MS_24_HOUR + 1);
            filter_data.set_born_time(dead_time.saturating_sub(1));
            filter_data.set_dead_time(dead_time);
        }

        let encoded = manager.encode_pretty(false);
        assert!(encoded.is_empty() || !encoded.contains("GroupTest"));
        assert!(manager
            .get_consumer_filter_data(
                &CheetahString::from_slice("TopicTest"),
                &CheetahString::from_slice("GroupTest"),
            )
            .is_none());
    }

    #[test]
    fn persist_and_load_round_trip_restores_compiled_expression() {
        let temp_root = temp_test_root("persist-load");
        let broker_config = Arc::new(BrokerConfig {
            store_path_root_dir: temp_root.to_string_lossy().into_owned().into(),
            ..BrokerConfig::default()
        });
        let message_store_config = Arc::new(MessageStoreConfig {
            store_path_root_dir: temp_root.to_string_lossy().into_owned().into(),
            ..MessageStoreConfig::default()
        });
        let manager = ConsumerFilterManager::new(broker_config.clone(), message_store_config.clone()).unwrap();
        manager.load().unwrap();
        manager.register(
            "GroupTest",
            &HashSet::from([sql_subscription("TopicTest", "color = 'blue'", 9)]),
        );
        manager.persist().unwrap();

        let restored = ConsumerFilterManager::new(broker_config, message_store_config).unwrap();
        restored.load().unwrap();

        let filter_data = restored
            .get_consumer_filter_data(
                &CheetahString::from_slice("TopicTest"),
                &CheetahString::from_slice("GroupTest"),
            )
            .expect("loaded filter data should exist");
        assert!(filter_data.is_dead());
        assert!(filter_data.compiled_expression().is_some());

        let mut context = MessageEvaluationContext::default();
        context.put("color", "blue");
        assert_eq!(
            filter_data
                .compiled_expression()
                .as_ref()
                .unwrap()
                .evaluate(&context)
                .expect("compiled expression should evaluate after load"),
            Value::Boolean(true)
        );

        let _ = std::fs::remove_dir_all(temp_root);
    }
}
