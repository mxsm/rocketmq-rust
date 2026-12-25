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

//! Topic queue table with concurrent access
//!
//! Manages topic -> broker -> queue data mappings: a DashMap of topics, each holding a small
//! vector of brokers.

use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::sync::Arc;

use dashmap::DashMap;
use rocketmq_protocol::protocol::route::route_data_view::QueueData;

use super::broker_entries::BrokerEntries;

use crate::route::types::public_name_from_route;
use crate::route::types::route_broker_name;
use crate::route::types::route_topic_name;
use crate::route::types::BrokerName;
use crate::route::types::RouteBrokerName;
use crate::route::types::RouteTopicName;
use crate::route::types::TopicName;

/// Topic queue table: Topic -> (Broker -> QueueData)
///
/// This table maintains the mapping of topics to their queue configurations
/// across different brokers. Topics live in a sharded `DashMap`; each topic's brokers are a
/// small vector, see [`BrokerEntries`].
///
/// # Performance
/// - Lookups: O(1) average for the topic, then linear in the topic's route width
/// - Memory: one vector allocation per topic, independent of the core count
///
/// # Example
/// ```no_run
/// use std::sync::Arc;
///
/// use rocketmq_namesrv::route::tables::TopicQueueTable;
///
/// let table = TopicQueueTable::new();
/// // Operations are thread-safe without explicit locking
/// ```
pub struct TopicQueueTable {
    /// Outer map: Topic name -> Broker map
    /// Inner map: Broker name -> Queue data
    inner: DashMap<RouteTopicName, BrokerEntries<Arc<QueueData>>>,
    /// Reverse index: Broker name -> topic set
    broker_topics: DashMap<RouteBrokerName, HashSet<RouteTopicName>>,
    /// Raised after every removal of a broker's queue, see [`Self::queue_removal_epoch`].
    queue_removal_epoch: AtomicU64,
}

#[derive(Default)]
pub(crate) struct QueueChanges {
    pub(crate) inserted: usize,
    pub(crate) updated: usize,
}

impl Clone for TopicQueueTable {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            broker_topics: self.broker_topics.clone(),
            queue_removal_epoch: AtomicU64::new(self.queue_removal_epoch()),
        }
    }
}

impl TopicQueueTable {
    /// Create a new topic queue table
    pub fn new() -> Self {
        Self {
            inner: DashMap::new(),
            broker_topics: DashMap::new(),
            queue_removal_epoch: AtomicU64::new(0),
        }
    }

    /// Create with estimated capacity
    ///
    /// Pre-allocates space to avoid rehashing for better performance.
    ///
    /// # Arguments
    /// * `capacity` - Expected number of topics
    pub fn with_capacity(capacity: usize) -> Self {
        Self {
            inner: DashMap::with_capacity(capacity),
            broker_topics: DashMap::with_capacity(capacity),
            queue_removal_epoch: AtomicU64::new(0),
        }
    }

    /// Insert or update queue data for a topic-broker pair
    ///
    /// # Arguments
    /// * `topic` - Topic name
    /// * `broker` - Broker name
    /// * `queue_data` - Queue configuration
    ///
    /// # Returns
    /// Previous queue data if existed
    pub fn insert(&self, topic: TopicName, broker: BrokerName, queue_data: QueueData) -> Option<Arc<QueueData>> {
        let route_topic = route_topic_name(topic);
        let route_broker = route_broker_name(broker);
        let index_topic = route_topic.clone();
        let previous = self
            .inner
            .entry(route_topic)
            .or_default()
            .insert(route_broker.clone(), Arc::new(queue_data));
        self.broker_topics.entry(route_broker).or_default().insert(index_topic);
        previous
    }

    /// Applies one broker's registration, acquiring the reverse-index entry once. The caller
    /// serializes the batch with the route mutation gate. Equal queues keep their existing Arc.
    pub(crate) fn upsert_broker_queues<'a>(
        &self,
        broker: &BrokerName,
        queues: impl Iterator<Item = (&'a TopicName, QueueData)>,
        mut changed: impl FnMut(&'a TopicName),
    ) -> QueueChanges {
        let mut queues = queues.peekable();
        let mut changes = QueueChanges::default();
        if queues.peek().is_none() {
            return changes;
        }
        let mut indexed = self.broker_topics.entry(broker.clone()).or_default();
        if indexed.is_empty() {
            indexed.reserve(queues.size_hint().0);
        }
        let mut previous_value: Option<Arc<QueueData>> = None;
        for (topic, queue) in queues {
            let mut brokers = self.inner.entry(topic.clone()).or_default();
            let previous = brokers.get_mut(broker.as_str());
            if previous.as_deref().is_some_and(|current| **current == queue) {
                continue;
            }
            // Identical queue settings for neighbouring input entries can share immutable
            // storage. Permission changes replace an Arc in just the affected table entry.
            let shared = match &previous_value {
                Some(shared) if **shared == queue => Arc::clone(shared),
                _ => {
                    let shared = Arc::new(queue);
                    previous_value = Some(Arc::clone(&shared));
                    shared
                }
            };
            if let Some(previous) = previous {
                tracing::debug!("topic changed, {} OLD: {:?} NEW: {:?}", topic, previous, shared);
                *previous = shared;
                changes.updated += 1;
            } else {
                tracing::debug!("new topic registered, {} {:?}", topic, shared);
                brokers.insert(broker.clone(), shared);
                indexed.insert(topic.clone());
                changes.inserted += 1;
            }
            changed(topic);
        }
        changes
    }

    /// Get queue data for a specific topic-broker pair
    ///
    /// # Arguments
    /// * `topic` - Topic name
    /// * `broker` - Broker name
    ///
    /// # Returns
    /// Cloned Arc to queue data if exists
    pub fn get(&self, topic: &str, broker: &str) -> Option<Arc<QueueData>> {
        self.inner
            .get(topic)
            .and_then(|brokers| brokers.get(broker).map(Arc::clone))
    }

    /// Whether `broker` has queue data for `topic`, without cloning it.
    pub fn contains_queue(&self, topic: &str, broker: &str) -> bool {
        self.inner
            .get(topic)
            .is_some_and(|brokers| brokers.contains_key(broker))
    }

    /// Returns the queue removal epoch, a counter that signals possible queue removals.
    ///
    /// An operation that removes queue data advances it once, however many queues it removes.
    /// An advance does not prove that data was removed: [`Self::clear`] advances it even on an
    /// empty table. Inserts and permission updates leave it unchanged.
    ///
    /// While it is unchanged, every queue that was present when it was read is still present.
    /// A removal that runs concurrently with the read may not be counted yet; callers that
    /// rely on the counter serialize removals with their own check, as the route mutation gate
    /// does.
    pub fn queue_removal_epoch(&self) -> u64 {
        self.queue_removal_epoch.load(Ordering::Acquire)
    }

    fn note_queue_removal(&self) {
        self.queue_removal_epoch.fetch_add(1, Ordering::Release);
    }

    /// Get all queue data for a topic
    ///
    /// # Arguments
    /// * `topic` - Topic name
    ///
    /// # Returns
    /// Vector of (broker_name, queue_data) pairs
    pub fn get_topic_queues(&self, topic: &str) -> Vec<(BrokerName, Arc<QueueData>)> {
        self.inner
            .get(topic)
            .map(|brokers| {
                brokers
                    .iter()
                    .map(|(broker, queue_data)| (public_name_from_route(broker), Arc::clone(queue_data)))
                    .collect()
            })
            .unwrap_or_default()
    }

    /// Returns an owned map of public broker names to queue data for `topic`.
    ///
    /// Each value is a cloned `Arc` that shares the corresponding queue data
    /// with the table. Returns `None` if the topic is absent.
    ///
    /// # Arguments
    /// * `topic` - A string slice representing the name of the topic to look up.
    pub fn get_topic_queues_map(&self, topic: &str) -> Option<HashMap<BrokerName, Arc<QueueData>>> {
        self.inner.get(topic).map(|brokers| {
            brokers
                .iter()
                .map(|(broker, queue_data)| (public_name_from_route(broker), Arc::clone(queue_data)))
                .collect()
        })
    }

    /// Remove a broker from a topic
    ///
    /// # Arguments
    /// * `topic` - Topic name
    /// * `broker` - Broker name
    ///
    /// # Returns
    /// Removed queue data if existed
    pub fn remove_broker(&self, topic: &str, broker: &str) -> Option<Arc<QueueData>> {
        let removed = self.inner.get_mut(topic).and_then(|mut brokers| brokers.remove(broker));
        if removed.is_some() {
            self.remove_topic_from_broker_index(topic, broker);
            self.note_queue_removal();
        }
        removed
    }

    /// Removes the broker's queues and returns the topics to republish. The caller serializes
    /// route mutations while the reverse index is detached from the forward table.
    pub(crate) fn remove_broker_queues(&self, broker: &str) -> HashSet<TopicName> {
        let Some((_, mut topics)) = self.broker_topics.remove(broker) else {
            return HashSet::new();
        };
        topics.retain(|topic| {
            let mut removed = false;
            self.inner.remove_if_mut(topic.as_str(), |_, queues| {
                removed = queues.remove(broker).is_some();
                queues.is_empty()
            });
            removed
        });
        if !topics.is_empty() {
            self.note_queue_removal();
        }
        topics
    }

    /// Remove entire topic
    ///
    /// # Arguments
    /// * `topic` - Topic name
    ///
    /// # Returns
    /// true if topic existed and was removed
    pub fn remove_topic(&self, topic: &str) -> bool {
        if let Some((_, brokers)) = self.inner.remove(topic) {
            for (broker, _) in brokers.iter() {
                self.remove_topic_from_broker_index(topic, broker.as_str());
            }
            self.note_queue_removal();
            true
        } else {
            false
        }
    }

    /// Check if topic exists
    pub fn contains_topic(&self, topic: &str) -> bool {
        self.inner.contains_key(topic)
    }

    /// Get all topic names
    ///
    /// # Returns
    /// Vector of public topic names.
    pub fn get_all_topics(&self) -> Vec<TopicName> {
        self.inner
            .iter()
            .map(|entry| public_name_from_route(entry.key()))
            .collect()
    }

    /// Get number of topics
    pub fn topic_count(&self) -> usize {
        self.inner.len()
    }

    /// Get total number of topic-broker pairs
    pub fn total_queue_count(&self) -> usize {
        self.inner.iter().map(|entry| entry.value().len()).sum()
    }

    /// Clear all data
    pub fn clear(&self) {
        self.inner.clear();
        self.broker_topics.clear();
        self.note_queue_removal();
    }

    /// Clean up empty topic entries
    ///
    /// Removes topics that have no brokers registered.
    /// Returns number of topics removed.
    pub fn cleanup_empty_topics(&self) -> usize {
        let mut removed = 0;
        self.inner.retain(|_, brokers| {
            let is_empty = brokers.is_empty();
            if is_empty {
                removed += 1;
            }
            !is_empty
        });
        removed
    }

    /// Update queue data permission for a specific topic-broker.
    ///
    /// # Arguments
    /// * `topic` - Topic name
    /// * `broker_name` - Broker name
    /// * `perm` - New permission value
    ///
    /// # Returns
    /// true if update succeeded, false if topic-broker not found
    pub fn update_queue_data_perm(&self, topic: &str, broker_name: &str, perm: i32) -> bool {
        if let Some(mut brokers) = self.inner.get_mut(topic) {
            if let Some(entry) = brokers.get_mut(broker_name) {
                // Create new QueueData with updated permission
                let old_data = &*entry;
                let new_data = QueueData::new(
                    old_data.broker_name().clone(),
                    old_data.read_queue_nums(),
                    old_data.write_queue_nums(),
                    perm as u32,
                    old_data.topic_sys_flag(),
                );
                *entry = Arc::new(new_data);
                return true;
            }
        }
        false
    }

    /// Collects queue data for all topics into a vector.
    ///
    /// Each entry contains an owned topic name and a vector of cloned
    /// `Arc<QueueData>` handles. The underlying queue data is shared with the table.
    /// Use `.iter()` to borrow the entries or `.into_iter()` to consume them.
    pub fn iter_all_with_data(&self) -> Vec<(String, Vec<Arc<QueueData>>)> {
        self.inner
            .iter()
            .map(|entry| {
                let topic = entry.key().as_str().to_string();
                let queue_datas: Vec<Arc<QueueData>> = entry
                    .value()
                    .iter()
                    .map(|(_, queue_data)| Arc::clone(queue_data))
                    .collect();
                (topic, queue_datas)
            })
            .collect()
    }

    /// Filter topics by inspecting only the first queue entry for each topic.
    ///
    /// This avoids cloning the full per-topic queue vector on read-heavy paths that
    /// only care about a single representative queue flag.
    pub fn filter_topics_by_first_queue<F>(&self, mut predicate: F) -> Vec<TopicName>
    where
        F: FnMut(&QueueData) -> bool,
    {
        self.inner
            .iter()
            .filter_map(|entry| {
                let first_queue = entry.value().first()?;
                predicate(first_queue.as_ref()).then(|| public_name_from_route(entry.key()))
            })
            .collect()
    }

    /// Collect all topics that contain queue data for a specific broker.
    pub fn topics_for_broker(&self, broker_name: &str) -> Vec<TopicName> {
        self.broker_topics
            .get(broker_name)
            .map(|topics| {
                topics
                    .iter()
                    .filter(|topic| self.get(topic.as_str(), broker_name).is_some())
                    .map(public_name_from_route)
                    .collect()
            })
            .unwrap_or_default()
    }

    /// Collect topics for a broker set, preserving duplicate hits per matching broker.
    ///
    /// This matches Java NameServer semantics for `getTopicsByCluster`, where the same
    /// topic can appear multiple times if multiple brokers in the cluster host it.
    pub fn topics_for_brokers_with_duplicates(&self, broker_names: &HashSet<BrokerName>) -> Vec<TopicName> {
        let mut topics = Vec::new();

        for broker_name in broker_names {
            if let Some(broker_topics) = self.broker_topics.get(broker_name.as_str()) {
                for topic in broker_topics.iter() {
                    if self.get(topic.as_str(), broker_name.as_str()).is_some() {
                        topics.push(public_name_from_route(topic));
                    }
                }
            }
        }

        topics
    }

    /// Collect exact topic-broker pairs that match a broker set.
    ///
    /// This is useful for cleanup paths that only need to touch the queue entries
    /// belonging to a broker subset, without scanning every broker name for every topic.
    pub fn topic_broker_pairs_for_brokers(&self, broker_names: &HashSet<BrokerName>) -> Vec<(TopicName, BrokerName)> {
        let mut pairs = Vec::new();

        for broker_name in broker_names {
            if let Some(broker_topics) = self.broker_topics.get(broker_name.as_str()) {
                for topic in broker_topics.iter() {
                    if self.get(topic.as_str(), broker_name.as_str()).is_some() {
                        pairs.push((public_name_from_route(topic), broker_name.clone()));
                    }
                }
            }
        }

        pairs
    }

    /// Collect exact topic-queue pairs for a specific broker.
    pub fn topic_queue_pairs_for_broker(&self, broker_name: &str) -> Vec<(TopicName, Arc<QueueData>)> {
        self.broker_topics
            .get(broker_name)
            .map(|topics| {
                topics
                    .iter()
                    .filter_map(|topic| {
                        self.get(topic.as_str(), broker_name)
                            .map(|queue_data| (public_name_from_route(topic), queue_data))
                    })
                    .collect()
            })
            .unwrap_or_default()
    }

    fn remove_topic_from_broker_index(&self, topic: &str, broker: &str) {
        if let Some(mut broker_topics) = self.broker_topics.get_mut(broker) {
            broker_topics.remove(topic);
            let is_empty = broker_topics.is_empty();
            drop(broker_topics);
            if is_empty {
                self.broker_topics.remove(broker);
            }
        }
    }
}

impl Default for TopicQueueTable {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use cheetah_string::CheetahString;
    use rocketmq_model::common::TopicSysFlag;

    use super::*;

    fn create_test_queue_data(read_count: u32, write_count: u32) -> QueueData {
        QueueData::new("test-broker".into(), read_count, write_count, 6, 0)
    }

    fn create_test_queue_data_with_flag(read_count: u32, write_count: u32, topic_sys_flag: u32) -> QueueData {
        QueueData::new("test-broker".into(), read_count, write_count, 6, topic_sys_flag)
    }

    #[test]
    fn removing_a_brokers_queues_matches_individual_removals() {
        let bulk = TopicQueueTable::new();
        for (topic, broker) in [("only-a", "a"), ("shared", "a"), ("shared", "b"), ("only-b", "b")] {
            bulk.insert(topic.into(), broker.into(), create_test_queue_data(4, 8));
        }
        let individual = bulk.clone();
        let expected: HashSet<_> = individual.topics_for_broker("a").into_iter().collect();
        for topic in &expected {
            individual.remove_broker(topic, "a");
        }
        individual.cleanup_empty_topics();

        let old_epoch = bulk.queue_removal_epoch();
        assert_eq!(bulk.remove_broker_queues("a"), expected);
        assert!(bulk.queue_removal_epoch() > old_epoch);
        for topic in ["only-a", "shared", "only-b"] {
            assert_eq!(bulk.get_topic_queues_map(topic), individual.get_topic_queues_map(topic));
        }
        for broker in ["a", "b"] {
            let topics: HashSet<_> = bulk.topics_for_broker(broker).into_iter().collect();
            assert_eq!(topics, individual.topics_for_broker(broker).into_iter().collect());
        }
        let after_removal = bulk.queue_removal_epoch();
        assert!(bulk.remove_broker_queues("a").is_empty());
        assert_eq!(bulk.queue_removal_epoch(), after_removal);
    }

    #[test]
    fn test_insert_and_get() {
        let table = TopicQueueTable::new();
        let topic: TopicName = CheetahString::from_string("TestTopic".to_string());
        let broker: BrokerName = CheetahString::from_string("broker-a".to_string());
        let queue_data = create_test_queue_data(8, 8);

        // Insert
        let old = table.insert(topic.clone(), broker.clone(), queue_data);
        assert!(old.is_none());

        // Get
        let retrieved = table.get("TestTopic", "broker-a").unwrap();
        assert_eq!(retrieved.read_queue_nums(), 8);
        assert_eq!(retrieved.write_queue_nums(), 8);
    }

    #[test]
    fn registration_batch_matches_individual_inserts_and_keeps_equal_queues() {
        let individual = TopicQueueTable::new();
        let batch = TopicQueueTable::new();
        let broker = BrokerName::from_static_str("test-broker");
        let other = BrokerName::from_static_str("other");
        for table in [&individual, &batch] {
            table.insert(
                "shared".into(),
                other.clone(),
                QueueData::new(other.clone(), 3, 3, 6, 0),
            );
            for topic in ["unchanged", "changed", "removed"] {
                table.insert(topic.into(), broker.clone(), create_test_queue_data(2, 2));
            }
            table.remove_broker("removed", &broker);
        }
        let epoch = batch.queue_removal_epoch();
        let retained = batch.get("unchanged", &broker).unwrap();
        let topics: Vec<(TopicName, u32)> = [("unchanged", 2), ("changed", 3), ("shared", 3), ("new", 3)]
            .into_iter()
            .map(|(topic, count)| (topic.into(), count))
            .collect();
        let mut dirty = HashSet::new();
        let counts = batch.upsert_broker_queues(
            &broker,
            topics
                .iter()
                .map(|(topic, count)| (topic, create_test_queue_data(*count, *count))),
            |topic| {
                dirty.insert(topic.clone());
            },
        );
        assert_eq!((counts.inserted, counts.updated), (2, 1));
        assert_eq!(dirty, HashSet::from(["changed".into(), "new".into(), "shared".into()]));
        assert!(Arc::ptr_eq(&retained, &batch.get("unchanged", &broker).unwrap()));
        for (topic, count) in &topics {
            individual.insert(topic.clone(), broker.clone(), create_test_queue_data(*count, *count));
            assert_eq!(batch.get_topic_queues(topic), individual.get_topic_queues(topic));
        }
        for name in [&broker, &other] {
            assert_eq!(
                batch.topics_for_broker(name).into_iter().collect::<HashSet<_>>(),
                individual.topics_for_broker(name).into_iter().collect::<HashSet<_>>()
            );
        }
        assert_eq!(batch.queue_removal_epoch(), epoch);
        assert!(batch.update_queue_data_perm("new", &broker, 4));
        assert_eq!(batch.get("shared", &broker).unwrap().perm(), 6);
    }

    #[test]
    fn test_get_topic_queues() {
        let table = TopicQueueTable::new();
        let topic: TopicName = CheetahString::from_string("TestTopic".to_string());

        // Insert multiple brokers
        table.insert(
            topic.clone(),
            CheetahString::from_string("broker-a".to_string()),
            create_test_queue_data(8, 8),
        );
        table.insert(
            topic.clone(),
            CheetahString::from_string("broker-b".to_string()),
            create_test_queue_data(16, 16),
        );

        let queues = table.get_topic_queues("TestTopic");
        assert_eq!(queues.len(), 2);
    }

    #[test]
    fn test_update_queue_data_perm_updates_only_target() {
        let table = TopicQueueTable::new();

        table.insert(
            CheetahString::from_static_str("topic-a"),
            CheetahString::from_static_str("broker-a"),
            create_test_queue_data(8, 8),
        );
        table.insert(
            CheetahString::from_static_str("topic-a"),
            CheetahString::from_static_str("broker-b"),
            create_test_queue_data(16, 16),
        );
        table.insert(
            CheetahString::from_static_str("topic-b"),
            CheetahString::from_static_str("broker-a"),
            create_test_queue_data(32, 32),
        );

        assert!(table.update_queue_data_perm("topic-a", "broker-a", 4));

        let updated = table.get("topic-a", "broker-a").expect("updated queue data");
        assert_eq!(updated.read_queue_nums(), 8);
        assert_eq!(updated.write_queue_nums(), 8);
        assert_eq!(updated.perm(), 4);
        assert_eq!(table.get("topic-a", "broker-b").expect("broker-b queue data").perm(), 6);
        assert_eq!(table.get("topic-b", "broker-a").expect("topic-b queue data").perm(), 6);
    }

    #[test]
    fn test_update_queue_data_perm_returns_false_for_missing_entry() {
        let table = TopicQueueTable::new();
        table.insert(
            CheetahString::from_static_str("topic-a"),
            CheetahString::from_static_str("broker-a"),
            create_test_queue_data(8, 8),
        );

        assert!(!table.update_queue_data_perm("missing-topic", "broker-a", 4));
        assert!(!table.update_queue_data_perm("topic-a", "missing-broker", 4));
        assert_eq!(table.get("topic-a", "broker-a").expect("queue data").perm(), 6);
    }

    #[test]
    fn test_get_topic_queues_map_returns_public_snapshot() {
        let table = TopicQueueTable::new();
        let broker_a = CheetahString::from_static_str("broker-a");
        let broker_b = CheetahString::from_static_str("broker-b");

        table.insert(
            CheetahString::from_static_str("topic-a"),
            broker_a.clone(),
            create_test_queue_data(8, 8),
        );
        table.insert(
            CheetahString::from_static_str("topic-a"),
            broker_b.clone(),
            create_test_queue_data(16, 16),
        );
        table.insert(
            CheetahString::from_static_str("topic-b"),
            CheetahString::from_static_str("broker-c"),
            create_test_queue_data(32, 32),
        );
        let queue_a = table.get("topic-a", "broker-a").expect("broker-a queue data");
        let queue_b = table.get("topic-a", "broker-b").expect("broker-b queue data");

        let queues = table.get_topic_queues_map("topic-a").expect("topic snapshot");

        assert_eq!(queues.len(), 2);
        assert!(Arc::ptr_eq(
            queues.get(&broker_a).expect("public broker-a key"),
            &queue_a
        ));
        assert!(Arc::ptr_eq(
            queues.get(&broker_b).expect("public broker-b key"),
            &queue_b
        ));
    }

    #[test]
    fn test_iter_all_with_data_returns_all_entries() {
        let table = TopicQueueTable::new();

        table.insert(
            CheetahString::from_static_str("topic-a"),
            CheetahString::from_static_str("broker-a"),
            create_test_queue_data(8, 8),
        );
        table.insert(
            CheetahString::from_static_str("topic-a"),
            CheetahString::from_static_str("broker-b"),
            create_test_queue_data(16, 16),
        );
        table.insert(
            CheetahString::from_static_str("topic-b"),
            CheetahString::from_static_str("broker-c"),
            create_test_queue_data(32, 32),
        );

        let all_entries = table.iter_all_with_data();

        assert_eq!(all_entries.len(), 2);
        let topic_a = all_entries
            .iter()
            .find(|(topic, _)| topic == "topic-a")
            .expect("topic-a entries");
        assert_eq!(
            topic_a
                .1
                .iter()
                .map(|queue_data| queue_data.read_queue_nums())
                .collect::<HashSet<_>>(),
            HashSet::from([8, 16])
        );
        let topic_b = all_entries
            .iter()
            .find(|(topic, _)| topic == "topic-b")
            .expect("topic-b entries");
        assert_eq!(topic_b.1.len(), 1);
        assert_eq!(topic_b.1[0].read_queue_nums(), 32);
    }

    #[test]
    fn test_remove_broker() {
        let table = TopicQueueTable::new();
        let topic: TopicName = CheetahString::from_string("TestTopic".to_string());

        table.insert(
            topic.clone(),
            CheetahString::from_string("broker-a".to_string()),
            create_test_queue_data(8, 8),
        );

        // Remove
        let removed = table.remove_broker("TestTopic", "broker-a");
        assert!(removed.is_some());
        assert_eq!(removed.unwrap().read_queue_nums(), 8);

        // Verify removed
        assert!(table.get("TestTopic", "broker-a").is_none());
    }

    #[test]
    fn queue_removal_epoch_counts_removals_only() {
        let table = TopicQueueTable::new();
        table.insert(
            CheetahString::from_static_str("topic-a"),
            CheetahString::from_static_str("broker-a"),
            create_test_queue_data(4, 4),
        );
        table.insert(
            CheetahString::from_static_str("topic-b"),
            CheetahString::from_static_str("broker-a"),
            create_test_queue_data(4, 4),
        );
        table.update_queue_data_perm("topic-a", "broker-a", 4);
        assert_eq!(table.queue_removal_epoch(), 0);

        assert!(table.remove_broker("topic-a", "broker-missing").is_none());
        assert!(!table.remove_topic("topic-missing"));
        assert_eq!(table.queue_removal_epoch(), 0);

        assert!(table.remove_broker("topic-a", "broker-a").is_some());
        assert_eq!(table.queue_removal_epoch(), 1);
        assert!(table.remove_topic("topic-b"));
        assert_eq!(table.queue_removal_epoch(), 2);
        table.clear();
        assert_eq!(table.queue_removal_epoch(), 3);
    }

    #[test]
    fn test_cleanup_empty_topics() {
        let table = TopicQueueTable::new();

        // Insert and then remove broker, leaving empty topic
        let topic: TopicName = CheetahString::from_string("EmptyTopic".to_string());
        table.insert(
            topic.clone(),
            CheetahString::from_string("broker-a".to_string()),
            create_test_queue_data(8, 8),
        );
        table.remove_broker("EmptyTopic", "broker-a");

        // Cleanup
        let removed = table.cleanup_empty_topics();
        assert_eq!(removed, 1);
        assert!(!table.contains_topic("EmptyTopic"));
    }

    #[test]
    fn test_filter_topics_by_first_queue_predicate() {
        let table = TopicQueueTable::new();

        table.insert(
            CheetahString::from_static_str("unit-topic"),
            CheetahString::from_static_str("broker-a"),
            create_test_queue_data_with_flag(8, 8, TopicSysFlag::build_sys_flag(true, false)),
        );
        table.insert(
            CheetahString::from_static_str("normal-topic"),
            CheetahString::from_static_str("broker-b"),
            create_test_queue_data_with_flag(8, 8, 0),
        );

        let topics =
            table.filter_topics_by_first_queue(|queue_data| TopicSysFlag::has_unit_flag(queue_data.topic_sys_flag()));

        assert_eq!(topics, vec![CheetahString::from_static_str("unit-topic")]);
    }

    #[test]
    fn test_topics_for_broker_returns_matching_topics() {
        let table = TopicQueueTable::new();

        table.insert(
            CheetahString::from_static_str("topic-a"),
            CheetahString::from_static_str("broker-a"),
            create_test_queue_data(8, 8),
        );
        table.insert(
            CheetahString::from_static_str("topic-b"),
            CheetahString::from_static_str("broker-b"),
            create_test_queue_data(8, 8),
        );
        table.insert(
            CheetahString::from_static_str("topic-c"),
            CheetahString::from_static_str("broker-a"),
            create_test_queue_data(8, 8),
        );

        let topics = table.topics_for_broker("broker-a");

        assert_eq!(topics.len(), 2);
        assert!(topics.contains(&CheetahString::from_static_str("topic-a")));
        assert!(topics.contains(&CheetahString::from_static_str("topic-c")));
    }

    #[test]
    fn test_topics_for_brokers_with_duplicates_preserves_match_count() {
        let table = TopicQueueTable::new();
        let broker_a = CheetahString::from_static_str("broker-a");
        let broker_b = CheetahString::from_static_str("broker-b");

        table.insert(
            CheetahString::from_static_str("shared-topic"),
            broker_a.clone(),
            create_test_queue_data(8, 8),
        );
        table.insert(
            CheetahString::from_static_str("shared-topic"),
            broker_b.clone(),
            create_test_queue_data(8, 8),
        );
        table.insert(
            CheetahString::from_static_str("broker-a-only"),
            broker_a.clone(),
            create_test_queue_data(8, 8),
        );

        let broker_names = HashSet::from([broker_a, broker_b]);
        let topics = table.topics_for_brokers_with_duplicates(&broker_names);

        assert_eq!(
            topics.iter().filter(|topic| topic.as_str() == "shared-topic").count(),
            2
        );
        assert!(topics.contains(&CheetahString::from_static_str("broker-a-only")));
    }

    #[test]
    fn test_topic_broker_pairs_for_brokers_returns_exact_matches() {
        let table = TopicQueueTable::new();
        let broker_a = CheetahString::from_static_str("broker-a");
        let broker_b = CheetahString::from_static_str("broker-b");

        table.insert(
            CheetahString::from_static_str("shared-topic"),
            broker_a.clone(),
            create_test_queue_data(8, 8),
        );
        table.insert(
            CheetahString::from_static_str("shared-topic"),
            broker_b.clone(),
            create_test_queue_data(8, 8),
        );
        table.insert(
            CheetahString::from_static_str("broker-a-only"),
            broker_a.clone(),
            create_test_queue_data(8, 8),
        );

        let broker_names = HashSet::from([broker_a.clone(), broker_b.clone()]);
        let pairs = table.topic_broker_pairs_for_brokers(&broker_names);

        assert_eq!(pairs.len(), 3);
        assert!(pairs.contains(&(CheetahString::from_static_str("shared-topic"), broker_a)));
        assert!(pairs.contains(&(CheetahString::from_static_str("shared-topic"), broker_b)));
        assert!(pairs.contains(&(
            CheetahString::from_static_str("broker-a-only"),
            CheetahString::from_static_str("broker-a"),
        )));
    }

    #[test]
    fn test_topic_queue_pairs_for_broker_returns_exact_matches() {
        let table = TopicQueueTable::new();

        table.insert(
            CheetahString::from_static_str("topic-a"),
            CheetahString::from_static_str("broker-a"),
            create_test_queue_data(8, 8),
        );
        table.insert(
            CheetahString::from_static_str("topic-b"),
            CheetahString::from_static_str("broker-b"),
            create_test_queue_data(4, 4),
        );
        table.insert(
            CheetahString::from_static_str("topic-c"),
            CheetahString::from_static_str("broker-a"),
            create_test_queue_data(16, 16),
        );

        let pairs = table.topic_queue_pairs_for_broker("broker-a");

        assert_eq!(pairs.len(), 2);
        assert!(pairs
            .iter()
            .any(|(topic, queue_data)| topic.as_str() == "topic-a" && queue_data.read_queue_nums() == 8));
        assert!(pairs
            .iter()
            .any(|(topic, queue_data)| topic.as_str() == "topic-c" && queue_data.read_queue_nums() == 16));
    }

    #[test]
    fn test_remove_topic_updates_broker_topic_view() {
        let table = TopicQueueTable::new();

        table.insert(
            CheetahString::from_static_str("topic-a"),
            CheetahString::from_static_str("broker-a"),
            create_test_queue_data(8, 8),
        );
        table.insert(
            CheetahString::from_static_str("topic-b"),
            CheetahString::from_static_str("broker-a"),
            create_test_queue_data(16, 16),
        );

        assert!(table.remove_topic("topic-a"));

        let topics = table.topics_for_broker("broker-a");
        assert_eq!(topics, vec![CheetahString::from_static_str("topic-b")]);
    }

    #[test]
    fn test_clear_removes_broker_topic_view() {
        let table = TopicQueueTable::new();

        table.insert(
            CheetahString::from_static_str("topic-a"),
            CheetahString::from_static_str("broker-a"),
            create_test_queue_data(8, 8),
        );

        table.clear();

        assert!(table.topics_for_broker("broker-a").is_empty());
        assert!(table.topic_queue_pairs_for_broker("broker-a").is_empty());
    }

    #[test]
    fn test_concurrent_access() {
        use std::thread;

        let table = Arc::new(TopicQueueTable::new());
        let mut handles = vec![];

        // Spawn multiple threads
        for i in 0..10 {
            let table_clone = table.clone();
            handles.push(thread::spawn(move || {
                let topic: TopicName = CheetahString::from_string(format!("Topic{}", i % 3));
                let broker: BrokerName = CheetahString::from_string(format!("broker-{}", i));
                table_clone.insert(topic, broker, create_test_queue_data(8, 8));
            }));
        }

        // Wait for completion
        for handle in handles {
            handle.join().unwrap();
        }

        // Verify data
        assert!(table.topic_count() <= 3); // At most 3 topics
        assert_eq!(table.total_queue_count(), 10); // 10 total entries
    }
}
