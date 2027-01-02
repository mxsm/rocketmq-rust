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
use std::sync::Arc;
use std::time::Duration;

use crate::broker_error::BrokerResult as Result;
use crate::config::broker_config::BrokerConfig;
use crate::config::config_manager::ConfigManager;
use crate::config::config_manager::MetadataLoadState;
use cheetah_string::CheetahString;
use dashmap::mapref::entry::Entry;
use dashmap::DashMap;
use rocketmq_error::SharedError;
use rocketmq_protocol::code::response_code::ResponseCode;
use rocketmq_protocol::protocol::body::topic_info_wrapper::topic_queue_wrapper::TopicQueueMappingSerializeWrapper;
use rocketmq_protocol::protocol::data_version_facade::DataVersionExt;
use rocketmq_protocol::protocol::fastjson;
use rocketmq_protocol::protocol::header::message_operation_header::TopicRequestHeaderTrait;
use rocketmq_protocol::protocol::remoting_command::RemotingCommand;
use rocketmq_protocol::protocol::remoting_command_defaults::RemotingCommandFactory;
use rocketmq_protocol::protocol::static_topic::logic_queue_mapping_item::LogicQueueMappingItem;
use rocketmq_protocol::protocol::static_topic::topic_queue_mapping_context::TopicQueueMappingContext;
use rocketmq_protocol::protocol::static_topic::topic_queue_mapping_detail::TopicQueueMappingDetail;
use rocketmq_protocol::protocol::static_topic::topic_queue_mapping_utils::TopicQueueMappingUtils;
use rocketmq_protocol::protocol::DataVersion;
use rocketmq_protocol::protocol::RemotingSerializable;
use rocketmq_runtime::BlockingExecutor;
use rocketmq_runtime::ChildServiceContext;
use rocketmq_runtime::MetadataDeadline;
use rocketmq_runtime::MetadataIoActor;
use rocketmq_runtime::MetadataWriteSubmissionStatus;
use tracing::error;
use tracing::info;
use tracing::warn;

use crate::broker_path_config_helper::get_topic_queue_mapping_path;

pub(crate) struct TopicQueueMappingManager {
    pub(crate) data_version: Arc<parking_lot::Mutex<DataVersion>>,
    pub(crate) topic_queue_mapping_table: DashMap<CheetahString /* topic */, Arc<TopicQueueMappingDetail>>,
    pub(crate) broker_config: Arc<BrokerConfig>,
    blocking_executor: BlockingExecutor,
    metadata_io: Option<MetadataIoActor>,
    load_state: MetadataLoadState,
}

impl TopicQueueMappingManager {
    #[cfg(test)]
    pub(crate) fn new(broker_config: Arc<BrokerConfig>) -> Self {
        Self::new_with_service_context(broker_config, crate::test_service_context("topic-queue-mapping"))
    }

    pub(crate) fn new_with_service_context(
        broker_config: Arc<BrokerConfig>,
        service_context: ChildServiceContext,
    ) -> Self {
        Self {
            data_version: Arc::new(parking_lot::Mutex::new(DataVersion::default())),
            topic_queue_mapping_table: DashMap::new(),
            broker_config,
            blocking_executor: service_context.metadata_io().clone(),
            metadata_io: None,
            load_state: MetadataLoadState::new("topic_queue_mapping"),
        }
    }

    pub(crate) fn set_metadata_io_actor(&mut self, metadata_io: MetadataIoActor) {
        self.metadata_io = Some(metadata_io);
    }

    fn persist_after_mutation(&self, operation: &'static str) {
        let Some(metadata_io) = self.metadata_io.as_ref() else {
            if let Err(error) = self.persist() {
                error!(%error, operation, "Failed to persist topic queue mapping mutation");
            }
            return;
        };
        if let Err(error) = self.load_state.require_loaded() {
            error!(%error, operation, "Failed to persist topic queue mapping mutation");
            return;
        }
        let content = self.encode_pretty(true);
        if content.is_empty() {
            return;
        }
        match metadata_io.submit_next(
            "broker.topic-queue-mapping",
            self.config_file_path(),
            content.into_bytes(),
            MetadataDeadline::after(Duration::from_secs(5)),
        ) {
            Ok(MetadataWriteSubmissionStatus::Accepted(_)) => {}
            Ok(MetadataWriteSubmissionStatus::TargetConflict(_request)) => {
                warn!(
                    operation,
                    "Metadata target conflict rejected topic queue mapping snapshot"
                );
            }
            Err(error) => {
                error!(%error, operation, "Failed to admit topic queue mapping snapshot");
            }
        }
    }

    pub fn data_version(&self) -> DataVersion {
        self.data_version.lock().clone()
    }

    pub(crate) fn rewrite_request_for_static_topic(
        command_factory: &RemotingCommandFactory,
        request_header: &mut impl TopicRequestHeaderTrait,
        mapping_context: &TopicQueueMappingContext,
    ) -> Option<RemotingCommand> {
        let mapping_detail = mapping_context.mapping_detail.as_ref()?;

        if !mapping_context.is_leader() {
            return Some(command_factory.create_response_command_with_code_remark(
                ResponseCode::NotLeaderForQueue,
                format!(
                    "{}-{:?} does not exit in request process of current broker {}",
                    request_header.topic(),
                    request_header.queue_id(),
                    mapping_detail
                        .topic_queue_mapping_info
                        .bname
                        .clone()
                        .unwrap_or_default()
                ),
            ));
        }
        if let Some(mapping_item) = mapping_context.leader_item.as_ref() {
            request_header.set_queue_id(mapping_item.queue_id);
        }
        None
    }
}

impl TopicQueueMappingManager {
    /// Tells whether `mapping` names this Broker, as every mapping that it serves has to.
    pub(crate) fn is_own_mapping(&self, mapping: &TopicQueueMappingDetail) -> bool {
        mapping.topic_queue_mapping_info.bname.as_ref() == Some(self.broker_config.broker_name())
    }

    /// Reports a stored or replicated mapping that no request can use.
    ///
    /// It stays in the table: without it, the topic would accept messages like any other topic.
    fn warn_about_foreign_mapping(&self, topic: &CheetahString, mapping: &TopicQueueMappingDetail) {
        if !self.is_own_mapping(mapping) {
            warn!(
                %topic,
                mapping_broker_name = mapping.topic_queue_mapping_info.bname.as_deref().unwrap_or_default(),
                broker_name = %self.broker_config.broker_name(),
                "The static topic mapping does not name this Broker. Requests for the topic get NOT_LEADER_FOR_QUEUE"
            );
        }
    }

    pub(crate) fn build_topic_queue_mapping_context(
        &self,
        request_header: &impl TopicRequestHeaderTrait,
        select_one_when_miss: bool,
    ) -> TopicQueueMappingContext {
        if let Some(value) = request_header.lo() {
            if !value {
                return TopicQueueMappingContext::new(request_header.topic().clone(), None, None, vec![], None);
            }
            //do
        }
        let topic = request_header.topic();
        let mut global_id = request_header.queue_id();
        let tqmd = self.topic_queue_mapping_table.get(topic);
        if tqmd.is_none() {
            return TopicQueueMappingContext {
                topic: topic.clone(),
                global_id: None,
                mapping_detail: None,
                mapping_item_list: vec![],
                leader_item: None,
                current_item: None,
            };
        }
        let mapping_detail = tqmd.unwrap();

        // If not find mappingItem, it encounters some errors. The same goes for a mapping of another
        // Broker. The callers answer NOT_LEADER_FOR_QUEUE when there is no leader item.
        if !self.is_own_mapping(&mapping_detail) || (global_id < 0 && !select_one_when_miss) {
            return TopicQueueMappingContext {
                topic: topic.clone(),
                global_id: Some(global_id),
                mapping_detail: Some(mapping_detail.as_ref().clone()),
                mapping_item_list: vec![],
                leader_item: None,
                current_item: None,
            };
        }

        if global_id < 0 {
            if let Some(hosted_queues) = &mapping_detail.hosted_queues {
                if !hosted_queues.is_empty() {
                    // do not check
                    global_id = *hosted_queues.keys().next().unwrap_or(&-1);
                }
            }
        }
        //}
        // if let Some(global_id_value) = global_id {
        if global_id < 0 {
            return TopicQueueMappingContext {
                topic: topic.clone(),
                global_id: Some(global_id),
                mapping_detail: Some(mapping_detail.as_ref().clone()),
                mapping_item_list: vec![],
                leader_item: None,
                current_item: None,
            };
        }
        // }
        let (leader_item, mapping_item_list) = if let Some(mapping_item_list) =
            TopicQueueMappingDetail::get_mapping_info(mapping_detail.as_ref(), global_id)
        {
            if !mapping_item_list.is_empty() {
                (
                    Some(mapping_item_list[mapping_item_list.len() - 1].clone()),
                    mapping_item_list.clone(),
                )
            } else {
                (None, vec![])
            }
        } else {
            (None, vec![])
        };
        TopicQueueMappingContext {
            topic: topic.clone(),
            global_id: Some(global_id),
            mapping_detail: Some(mapping_detail.as_ref().clone()),
            mapping_item_list,
            leader_item,
            current_item: None,
        }
    }

    pub fn get_topic_queue_mapping(&self, topic: &str) -> Option<Arc<TopicQueueMappingDetail>> {
        self.topic_queue_mapping_table.get(topic).as_deref().cloned()
    }

    /// Installs the mapping an administrator sent for a static topic.
    ///
    /// Unless `force` is set, the new mapping has to be a successor of the current one: its epoch may
    /// not go back and the items already published for a queue may not change. Queues that the new
    /// mapping leaves out keep their current items, so an incomplete request never drops them.
    ///
    /// # Errors
    ///
    /// Returns an error and changes nothing when the mapping names another Broker, `force` or not, when
    /// it is no successor, or when the offsets of its items contradict each other.
    pub fn update_topic_queue_mapping(
        &self,
        mut topic_queue_mapping_detail: TopicQueueMappingDetail,
        force: bool,
    ) -> Result<()> {
        let topic = topic_queue_mapping_detail
            .topic_queue_mapping_info
            .topic
            .clone()
            .unwrap_or_default();
        if topic.is_empty() {
            return Ok(());
        }

        if topic_queue_mapping_detail.topic_queue_mapping_info.bname.is_none() {
            topic_queue_mapping_detail.topic_queue_mapping_info.bname = Some(self.broker_config.broker_name().clone());
        }
        if !self.is_own_mapping(&topic_queue_mapping_detail) {
            return Err(crate::broker_error::invalid_argument(
                "The static topic mapping names another Broker",
            ));
        }
        for items in topic_queue_mapping_detail
            .hosted_queues
            .get_or_insert_default()
            .values()
        {
            TopicQueueMappingUtils::check_logic_queue_mapping_item_offset(items)?;
        }

        {
            let mut version = self.data_version.lock();
            match self.topic_queue_mapping_table.entry(topic) {
                Entry::Vacant(entry) => {
                    entry.insert(Arc::new(topic_queue_mapping_detail));
                }
                Entry::Occupied(mut entry) => {
                    let current = Arc::clone(entry.get());
                    if !force {
                        ensure_mapping_successor(&current, &topic_queue_mapping_detail)?;
                    }
                    let hosted_queues = topic_queue_mapping_detail.hosted_queues.get_or_insert_default();
                    for (queue_id, items) in current.hosted_queues.iter().flatten() {
                        hosted_queues.entry(*queue_id).or_insert_with(|| items.clone());
                    }
                    entry.insert(Arc::new(topic_queue_mapping_detail));
                }
            }
            version.next_version();
        }
        self.persist_after_mutation("update");
        Ok(())
    }

    pub(super) fn metadata_snapshot(&self) -> (HashMap<CheetahString, TopicQueueMappingDetail>, DataVersion) {
        let version = self.data_version.lock();
        let table = self
            .topic_queue_mapping_table
            .iter()
            .map(|entry| (entry.key().clone(), entry.value().as_ref().clone()))
            .collect();
        (table, version.clone())
    }

    pub(super) fn replace_replica_table(
        &self,
        table: HashMap<CheetahString, TopicQueueMappingDetail>,
        version: &DataVersion,
    ) {
        let mut current = self.data_version.lock();
        self.topic_queue_mapping_table
            .retain(|topic, _| table.contains_key(topic));
        for (topic, detail) in table {
            self.topic_queue_mapping_table.insert(topic, Arc::new(detail));
        }
        current.assign_new_one(version);
    }

    pub(crate) fn snapshot_topic_queue_mapping_table(&self) -> Vec<(CheetahString, TopicQueueMappingDetail)> {
        self.topic_queue_mapping_table
            .iter()
            .map(|entry| (entry.key().clone(), entry.value().as_ref().clone()))
            .collect()
    }

    pub(crate) fn replace_cleaned_queue_items(
        &self,
        topic: &CheetahString,
        expected_epoch: i64,
        expected_bname: &CheetahString,
        replacements: &HashMap<i32, (Vec<LogicQueueMappingItem>, Vec<LogicQueueMappingItem>)>,
    ) -> bool {
        if replacements.is_empty() {
            return false;
        }

        let Some(current_ref) = self.topic_queue_mapping_table.get(topic) else {
            return false;
        };
        let observed = Arc::clone(current_ref.value());
        let current = observed.as_ref();
        if current.topic_queue_mapping_info.epoch != expected_epoch
            || current.topic_queue_mapping_info.bname.as_ref() != Some(expected_bname)
        {
            return false;
        }

        let Some(current_hosted_queues) = current.hosted_queues.as_ref() else {
            return false;
        };

        let mut new_detail = current.clone();
        let mut changed = false;
        {
            let new_hosted_queues = new_detail.hosted_queues.get_or_insert_with(HashMap::new);
            for (qid, (expected_items, new_items)) in replacements {
                if new_items.is_empty() {
                    continue;
                }
                let Some(current_items) = current_hosted_queues.get(qid) else {
                    continue;
                };
                if current_items != expected_items || current_items == new_items {
                    continue;
                }
                new_hosted_queues.insert(*qid, new_items.clone());
                changed = true;
            }
        }
        drop(current_ref);

        changed && self.publish_if_current(topic, &observed, new_detail)
    }

    pub(crate) fn remove_cleaned_hosted_queues(
        &self,
        topic: &CheetahString,
        expected_epoch: i64,
        expected_bname: &CheetahString,
        expected_items_by_qid: &HashMap<i32, Vec<LogicQueueMappingItem>>,
    ) -> bool {
        if expected_items_by_qid.is_empty() {
            return false;
        }

        let Some(current_ref) = self.topic_queue_mapping_table.get(topic) else {
            return false;
        };
        let observed = Arc::clone(current_ref.value());
        let current = observed.as_ref();
        if current.topic_queue_mapping_info.epoch != expected_epoch
            || current.topic_queue_mapping_info.bname.as_ref() != Some(expected_bname)
        {
            return false;
        }

        let Some(current_hosted_queues) = current.hosted_queues.as_ref() else {
            return false;
        };

        let mut new_detail = current.clone();
        let mut changed = false;
        if let Some(new_hosted_queues) = new_detail.hosted_queues.as_mut() {
            for (qid, expected_items) in expected_items_by_qid {
                let Some(current_items) = current_hosted_queues.get(qid) else {
                    continue;
                };
                if current_items != expected_items {
                    continue;
                }
                if new_hosted_queues.remove(qid).is_some() {
                    changed = true;
                }
            }
        }
        drop(current_ref);

        changed && self.publish_if_current(topic, &observed, new_detail)
    }

    fn publish_if_current(
        &self,
        topic: &CheetahString,
        observed: &Arc<TopicQueueMappingDetail>,
        replacement: TopicQueueMappingDetail,
    ) -> bool {
        let _transition = self.data_version.lock();
        let Some(mut current) = self.topic_queue_mapping_table.get_mut(topic) else {
            return false;
        };
        if !Arc::ptr_eq(current.value(), observed) {
            return false;
        }
        *current.value_mut() = Arc::new(replacement);
        true
    }

    pub(crate) async fn persist_clean_result(&self) -> Result<()> {
        self.data_version.lock().next_version();
        self.persist_current().await
    }

    pub(crate) async fn persist_current(&self) -> Result<()> {
        self.load_state.require_loaded()?;
        let json = self.encode_pretty(true);
        if json.is_empty() {
            return Ok(());
        }

        let file_name = self.config_file_path();
        if let Some(metadata_io) = self.metadata_io.as_ref() {
            let observation = metadata_io
                .submit_next_observed(
                    "broker.topic-queue-mapping",
                    file_name,
                    json.into_bytes(),
                    MetadataDeadline::after(Duration::from_secs(5)),
                )
                .await
                .map_err(crate::runtime_to_rocketmq_error)?;
            crate::require_metadata_conclusion("broker.topic-queue-mapping", observation)?;
            return Ok(());
        }
        let error_path = file_name.clone();
        self.blocking_executor
            .spawn_io("broker.topic_queue_mapping.persist_clean_result", move || {
                rocketmq_runtime::common::file_utils::string_to_file(json.as_str(), file_name.as_str())
            })
            .await
            .map_err(|err| topic_queue_mapping_persist_failed(error_path.as_str(), err))?
            .map_err(crate::runtime_to_rocketmq_error)
    }

    /// Takes over the mappings of the master, unless the slave already has this version of the same
    /// mappings.
    ///
    /// Returns whether the table was replaced and has to be persisted.
    pub(crate) fn replace_from_master(
        &self,
        mappings: HashMap<CheetahString, TopicQueueMappingDetail>,
        master_version: &DataVersion,
    ) -> bool {
        let mut data_version = self.data_version.lock();
        // Older slaves saved the version of the master without its mappings, so compare those too.
        if *data_version == *master_version
            && self.topic_queue_mapping_table.len() == mappings.len()
            && mappings.iter().all(|(topic, mapping)| {
                self.topic_queue_mapping_table
                    .get(topic)
                    .is_some_and(|current| current.as_ref() == mapping)
            })
        {
            return false;
        }
        self.topic_queue_mapping_table
            .retain(|topic, _| mappings.contains_key(topic));
        for (topic, mapping) in mappings {
            self.warn_about_foreign_mapping(&topic, &mapping);
            self.topic_queue_mapping_table.insert(topic, Arc::new(mapping));
        }
        data_version.assign_new_one(master_version);
        true
    }

    pub fn delete(&self, topic: &CheetahString) {
        if self.delete_without_persist(topic) {
            self.persist_after_mutation("delete");
        }
    }

    pub(crate) fn delete_without_persist(&self, topic: &CheetahString) -> bool {
        let removed = {
            let mut version = self.data_version.lock();
            let removed = self.topic_queue_mapping_table.remove(topic).is_some();
            if removed {
                version.next_version();
            }
            removed
        };
        if removed {
            info!("delete topic queue mapping OK, static topic: {}", topic);
        } else {
            warn!("delete topic queue mapping failed, static topic: {} not exists", topic);
        }
        removed
    }
}

fn ensure_mapping_successor(current: &TopicQueueMappingDetail, new: &TopicQueueMappingDetail) -> Result<()> {
    let current_info = &current.topic_queue_mapping_info;
    let new_info = &new.topic_queue_mapping_info;
    if new_info.epoch < current_info.epoch {
        return Err(crate::broker_error::invalid_argument(format!(
            "Can't accept data with small epoch {} < {}",
            new_info.epoch, current_info.epoch
        )));
    }
    if new_info.scope != current_info.scope {
        return Err(crate::broker_error::invalid_argument(format!(
            "Can't accept data with unmatched scope {:?} != {:?}",
            new_info.scope, current_info.scope
        )));
    }

    let epoch_equal = new_info.epoch == current_info.epoch;
    for (queue_id, current_items) in current.hosted_queues.iter().flatten() {
        match new.hosted_queues.as_ref().and_then(|queues| queues.get(queue_id)) {
            Some(new_items) => ensure_mapping_items_unchanged(current_items, new_items, epoch_equal)?,
            None if epoch_equal => {
                return Err(crate::broker_error::invalid_argument(
                    "Cannot accept equal epoch with null data",
                ));
            }
            None => {}
        }
    }
    Ok(())
}

fn ensure_mapping_items_unchanged(
    current_items: &[LogicQueueMappingItem],
    new_items: &[LogicQueueMappingItem],
    epoch_equal: bool,
) -> Result<()> {
    let Some(current_leader) = current_items.last() else {
        return Ok(());
    };
    let Some(new_leader) = new_items.last() else {
        return Err(crate::broker_error::invalid_argument(
            "The new item list is null or empty",
        ));
    };

    // Items missing on one side are fine: the oldest ones are cleaned up over time, and a queue can
    // be mapped back to a broker that hosted it before.
    let same_segment = |left: &LogicQueueMappingItem, right: &LogicQueueMappingItem| {
        left.bname == right.bname && left.queue_id == right.queue_id && left.start_offset == right.start_offset
    };
    for current in current_items {
        let Some(new) = new_items.iter().find(|item| item.gen == current.gen) else {
            continue;
        };
        if !same_segment(current, new) || (current.logic_offset != -1 && current.logic_offset != new.logic_offset) {
            return Err(crate::broker_error::invalid_argument(format!(
                "The published mapping item of generation {} can't be changed",
                current.gen
            )));
        }
    }

    if epoch_equal && (new_leader.gen != current_leader.gen || !same_segment(current_leader, new_leader)) {
        return Err(crate::broker_error::invalid_argument(
            "The new leader is different but epoch equal",
        ));
    }
    Ok(())
}

fn topic_queue_mapping_persist_failed(
    _path: &str,
    error: impl std::error::Error + Send + Sync + 'static,
) -> SharedError {
    crate::broker_error::storage_write_source(error)
}

//Fully implemented will be removed
impl ConfigManager for TopicQueueMappingManager {
    fn load_state(&self) -> &MetadataLoadState {
        &self.load_state
    }

    fn config_file_path(&self) -> String {
        get_topic_queue_mapping_path(self.broker_config.store_path_root_dir.as_str())
    }

    fn encode_pretty(&self, pretty_format: bool) -> String {
        let (table, version) = self.metadata_snapshot();
        let wrapper = TopicQueueMappingSerializeWrapper::new(Some(table), Some(version));
        match pretty_format {
            true => wrapper
                .serialize_json_pretty()
                .expect("encode topic queue mapping pretty failed"),
            false => wrapper.serialize_json().expect("encode topic queue mapping failed"),
        }
    }

    fn decode(&self, json_string: &str) -> serde_json::Result<()> {
        let mut wrapper = fastjson::from_str::<TopicQueueMappingSerializeWrapper>(json_string)?;
        if let Some(value) = wrapper.data_version() {
            self.data_version.lock().assign_new_one(value);
        }
        if let Some(map) = wrapper.take_topic_queue_mapping_info_map() {
            for (key, value) in map {
                self.warn_about_foreign_mapping(&key, &value);
                self.topic_queue_mapping_table.insert(key, Arc::new(value));
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use crate::config::broker_config::BrokerConfig;
    use rocketmq_runtime::RuntimeContext;

    use super::*;

    #[test]
    fn new_creates_default_manager() {
        let broker_config = Arc::new(BrokerConfig::default());
        let manager = TopicQueueMappingManager::new(broker_config.clone());

        assert!(Arc::ptr_eq(&manager.broker_config, &broker_config));
        assert_eq!(manager.data_version.lock().get_state_version(), 0);
        assert_eq!(manager.topic_queue_mapping_table.len(), 0);
    }

    #[test]
    fn topic_queue_mapping_persist_failed_uses_storage_write_error_kind() {
        let error = topic_queue_mapping_persist_failed("topic_queue_mapping.json", std::io::Error::other("disk full"));

        assert_eq!(error.descriptor(), &rocketmq_error::STORAGE_WRITE_FAILED);
        assert!(std::error::Error::source(error.as_ref()).is_some());
    }

    #[tokio::test]
    async fn new_with_service_context_uses_parent_metadata_io_lane() {
        let context = RuntimeContext::from_current("broker-topic-queue-mapping-context-test");
        let broker_service = context.service_context("broker-service");
        let broker_config = Arc::new(BrokerConfig::default());
        let manager = TopicQueueMappingManager::new_with_service_context(broker_config, broker_service.clone());

        assert_eq!(
            manager.blocking_executor.snapshot().name,
            broker_service.metadata_io().snapshot().name
        );
        assert_eq!(
            manager.blocking_executor.policy().max_concurrency,
            broker_service.metadata_io().policy().max_concurrency
        );

        let broker_report = context.shutdown_tasks(std::time::Duration::from_secs(1)).await;
        assert!(broker_report.is_healthy(), "{}", broker_report.to_json());
    }

    #[test]
    fn get_topic_queue_mapping_returns_none_for_non_existent_topic() {
        let broker_config = Arc::new(BrokerConfig::default());
        let manager = TopicQueueMappingManager::new(broker_config);

        assert!(manager.get_topic_queue_mapping("non_existent_topic").is_none());
    }

    #[test]
    fn get_topic_queue_mapping_returns_mapping_for_existing_topic() {
        let broker_config = Arc::new(BrokerConfig::default());
        let manager = TopicQueueMappingManager::new(broker_config);
        let detail = Arc::new(TopicQueueMappingDetail::default());
        manager
            .topic_queue_mapping_table
            .insert(CheetahString::from_static_str("existing_topic"), detail);

        assert!(manager.get_topic_queue_mapping("existing_topic").is_some());
    }

    #[test]
    fn delete_removes_existing_topic() {
        let broker_config = Arc::new(BrokerConfig::default());
        let manager = TopicQueueMappingManager::new(broker_config);
        let detail = Arc::new(TopicQueueMappingDetail::default());
        manager
            .topic_queue_mapping_table
            .insert("existing_topic".into(), detail);

        manager.delete(&CheetahString::from_static_str("existing_topic"));

        assert!(manager.get_topic_queue_mapping("existing_topic").is_none());
    }

    #[test]
    fn update_topic_queue_mapping_inserts_detail_and_defaults_broker_name() {
        let broker_config = Arc::new(BrokerConfig::default());
        let manager = TopicQueueMappingManager::new(broker_config.clone());
        let mut detail = TopicQueueMappingDetail::default();
        detail.topic_queue_mapping_info.topic = Some(CheetahString::from_static_str("static-topic"));

        manager
            .update_topic_queue_mapping(detail, false)
            .expect("the first mapping should be accepted");

        let mapping = manager
            .get_topic_queue_mapping("static-topic")
            .expect("mapping should exist after update");
        assert_eq!(
            mapping.topic_queue_mapping_info.bname.as_deref(),
            Some(broker_config.broker_name().as_str())
        );
        assert!(mapping.hosted_queues.is_some());
    }

    #[test]
    fn update_topic_queue_mapping_only_accepts_successors_unless_forced() {
        let broker_config = Arc::new(BrokerConfig::default());
        let broker_name = broker_config.broker_name().clone();
        let manager = TopicQueueMappingManager::new(broker_config);
        let item = |gen, logic_offset| LogicQueueMappingItem {
            gen,
            bname: Some("broker-a".into()),
            logic_offset,
            end_offset: -1,
            ..Default::default()
        };
        let detail = |epoch, hosted_queues: Vec<(i32, Vec<LogicQueueMappingItem>)>| {
            let mut detail = TopicQueueMappingDetail::default();
            detail.topic_queue_mapping_info.topic = Some("static-topic".into());
            detail.topic_queue_mapping_info.bname = Some(broker_name.clone());
            detail.topic_queue_mapping_info.epoch = epoch;
            detail.hosted_queues = Some(hosted_queues.into_iter().collect());
            detail
        };
        let hosted = || {
            manager
                .get_topic_queue_mapping("static-topic")
                .and_then(|mapping| mapping.hosted_queues.clone())
                .expect("mapping should exist")
        };
        let original = vec![(0, vec![item(0, 0)]), (1, vec![item(0, 0)])];
        manager
            .update_topic_queue_mapping(detail(5, original.clone()), false)
            .expect("the first mapping should be accepted");

        // A delayed request, a request that lost a queue and one that rewrites published history.
        for rejected in [
            detail(4, original.clone()),
            detail(5, vec![(0, vec![item(0, 0)])]),
            detail(6, vec![(0, vec![item(0, 100)]), (1, vec![item(0, 0)])]),
        ] {
            manager
                .update_topic_queue_mapping(rejected, false)
                .expect_err("a mapping that is no successor should be rejected");
            assert_eq!(hosted(), original.iter().cloned().collect::<HashMap<_, _>>());
        }

        // A newer epoch may leave a queue out, which keeps its items.
        manager
            .update_topic_queue_mapping(detail(6, vec![(0, vec![item(0, 0), item(1, 50)])]), false)
            .expect("a newer mapping should be accepted");
        assert_eq!(hosted()[&0], vec![item(0, 0), item(1, 50)]);
        assert_eq!(hosted()[&1], vec![item(0, 0)]);

        manager
            .update_topic_queue_mapping(detail(1, vec![(0, vec![item(0, 100)])]), true)
            .expect("a forced mapping should be accepted");
        assert_eq!(hosted()[&0], vec![item(0, 100)]);
        assert_eq!(hosted()[&1], vec![item(0, 0)]);
    }

    #[test]
    fn a_mapping_of_another_broker_is_not_installed() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let manager = TopicQueueMappingManager::new(Arc::new(BrokerConfig {
            store_path_root_dir: temp_dir.path().to_string_lossy().into_owned().into(),
            ..BrokerConfig::default()
        }));
        manager.load().unwrap();
        let mut own = TopicQueueMappingDetail::default();
        own.topic_queue_mapping_info.topic = Some("static-topic".into());
        manager.update_topic_queue_mapping(own.clone(), false).unwrap();
        let file = manager.config_file_path();
        let stored = std::fs::read(&file).expect("the first mapping is stored");
        let version = manager.data_version();

        for topic in ["static-topic", "new-topic"] {
            let mut foreign = own.clone();
            foreign.topic_queue_mapping_info.topic = Some(topic.into());
            foreign.topic_queue_mapping_info.bname = Some("another-broker".into());
            foreign.topic_queue_mapping_info.epoch = 9;
            for force in [false, true] {
                let error = manager.update_topic_queue_mapping(foreign.clone(), force).unwrap_err();
                assert_eq!(error.descriptor(), &rocketmq_error::CORE_ARGUMENT_INVALID);
            }
        }

        assert_eq!(manager.topic_queue_mapping_table.len(), 1);
        assert_eq!(
            manager
                .get_topic_queue_mapping("static-topic")
                .unwrap()
                .topic_queue_mapping_info
                .epoch,
            0
        );
        assert!(manager.data_version() == version);
        assert_eq!(std::fs::read(&file).unwrap(), stored);
    }

    #[test]
    fn replace_cleaned_queue_items_rechecks_expected_items() {
        let broker_config = Arc::new(BrokerConfig::default());
        let broker_name = broker_config.broker_name().clone();
        let manager = TopicQueueMappingManager::new(broker_config);
        let topic = CheetahString::from_static_str("static-topic");
        let item0 = LogicQueueMappingItem {
            gen: 0,
            queue_id: 0,
            bname: Some(broker_name.clone()),
            end_offset: 10,
            ..Default::default()
        };
        let item1 = LogicQueueMappingItem {
            gen: 1,
            queue_id: 1,
            bname: Some(broker_name.clone()),
            logic_offset: 10,
            ..Default::default()
        };
        let mut hosted_queues = HashMap::new();
        hosted_queues.insert(0, vec![item0.clone(), item1.clone()]);
        manager.topic_queue_mapping_table.insert(
            topic.clone(),
            Arc::new(TopicQueueMappingDetail {
                topic_queue_mapping_info:
                    rocketmq_protocol::protocol::static_topic::topic_queue_mapping_info::TopicQueueMappingInfo {
                        topic: Some(topic.clone()),
                        bname: Some(broker_name.clone()),
                        epoch: 1,
                        ..Default::default()
                    },
                hosted_queues: Some(hosted_queues),
            }),
        );
        let mut replacements = HashMap::new();
        replacements.insert(0, (vec![item0, item1.clone()], vec![item1.clone()]));
        let original = manager.get_topic_queue_mapping(topic.as_str()).unwrap();

        assert!(manager.replace_cleaned_queue_items(&topic, 1, &broker_name, &replacements));

        let mapping = manager.get_topic_queue_mapping(topic.as_str()).unwrap();
        assert!(!Arc::ptr_eq(&original, &mapping));
        assert_eq!(original.hosted_queues.as_ref().unwrap().get(&0).unwrap().len(), 2);
        assert_eq!(mapping.hosted_queues.as_ref().unwrap().get(&0).unwrap(), &vec![item1]);
        assert_eq!(manager.data_version.lock().get_state_version(), 0);
    }

    #[test]
    fn stale_cleanup_cannot_overwrite_a_newer_mapping_generation() {
        let broker_config = Arc::new(BrokerConfig::default());
        let manager = TopicQueueMappingManager::new(broker_config);
        let topic = CheetahString::from_static_str("static-topic");
        let original = Arc::new(TopicQueueMappingDetail::default());
        manager
            .topic_queue_mapping_table
            .insert(topic.clone(), original.clone());

        let mut newer_detail = TopicQueueMappingDetail::default();
        newer_detail.topic_queue_mapping_info.epoch = 2;
        let newer = Arc::new(newer_detail);
        manager.topic_queue_mapping_table.insert(topic.clone(), newer.clone());

        let mut stale_replacement = TopicQueueMappingDetail::default();
        stale_replacement.topic_queue_mapping_info.epoch = 1;
        assert!(!manager.publish_if_current(&topic, &original, stale_replacement));

        let current = manager.get_topic_queue_mapping(topic.as_str()).unwrap();
        assert!(Arc::ptr_eq(&current, &newer));
        assert_eq!(current.topic_queue_mapping_info.epoch, 2);
    }

    #[test]
    fn remove_cleaned_hosted_queues_skips_when_current_items_changed() {
        let broker_config = Arc::new(BrokerConfig::default());
        let broker_name = broker_config.broker_name().clone();
        let manager = TopicQueueMappingManager::new(broker_config);
        let topic = CheetahString::from_static_str("static-topic");
        let old_item = LogicQueueMappingItem {
            gen: 0,
            queue_id: 0,
            bname: Some(CheetahString::from_static_str("old-broker")),
            ..Default::default()
        };
        let current_item = LogicQueueMappingItem {
            gen: 1,
            queue_id: 1,
            bname: Some(broker_name.clone()),
            ..Default::default()
        };
        let mut hosted_queues = HashMap::new();
        hosted_queues.insert(0, vec![current_item]);
        manager.topic_queue_mapping_table.insert(
            topic.clone(),
            Arc::new(TopicQueueMappingDetail {
                topic_queue_mapping_info:
                    rocketmq_protocol::protocol::static_topic::topic_queue_mapping_info::TopicQueueMappingInfo {
                        topic: Some(topic.clone()),
                        bname: Some(broker_name.clone()),
                        epoch: 1,
                        ..Default::default()
                    },
                hosted_queues: Some(hosted_queues),
            }),
        );
        let mut expected_items = HashMap::new();
        expected_items.insert(0, vec![old_item]);

        assert!(!manager.remove_cleaned_hosted_queues(&topic, 1, &broker_name, &expected_items));
        assert!(manager
            .get_topic_queue_mapping(topic.as_str())
            .unwrap()
            .hosted_queues
            .as_ref()
            .unwrap()
            .contains_key(&0));
    }

    #[test]
    fn clean_mutation_skips_when_epoch_or_broker_mismatch() {
        let broker_config = Arc::new(BrokerConfig::default());
        let broker_name = broker_config.broker_name().clone();
        let manager = TopicQueueMappingManager::new(broker_config);
        let topic = CheetahString::from_static_str("static-topic");
        let item0 = LogicQueueMappingItem {
            gen: 0,
            queue_id: 0,
            bname: Some(broker_name.clone()),
            ..Default::default()
        };
        let item1 = LogicQueueMappingItem {
            gen: 1,
            queue_id: 1,
            bname: Some(broker_name.clone()),
            logic_offset: 10,
            ..Default::default()
        };
        let mut hosted_queues = HashMap::new();
        hosted_queues.insert(0, vec![item0.clone(), item1.clone()]);
        manager.topic_queue_mapping_table.insert(
            topic.clone(),
            Arc::new(TopicQueueMappingDetail {
                topic_queue_mapping_info:
                    rocketmq_protocol::protocol::static_topic::topic_queue_mapping_info::TopicQueueMappingInfo {
                        topic: Some(topic.clone()),
                        bname: Some(broker_name.clone()),
                        epoch: 7,
                        ..Default::default()
                    },
                hosted_queues: Some(hosted_queues),
            }),
        );

        let mut replacements = HashMap::new();
        replacements.insert(0, (vec![item0.clone(), item1.clone()], vec![item1.clone()]));
        assert!(!manager.replace_cleaned_queue_items(&topic, 8, &broker_name, &replacements));
        assert!(!manager.replace_cleaned_queue_items(
            &topic,
            7,
            &CheetahString::from_static_str("other-broker"),
            &replacements
        ));

        let mut expected_items = HashMap::new();
        expected_items.insert(0, vec![item0, item1]);
        assert!(!manager.remove_cleaned_hosted_queues(&topic, 8, &broker_name, &expected_items));
        assert!(!manager.remove_cleaned_hosted_queues(
            &topic,
            7,
            &CheetahString::from_static_str("other-broker"),
            &expected_items
        ));

        let mapping = manager.get_topic_queue_mapping(topic.as_str()).unwrap();
        assert!(mapping.hosted_queues.as_ref().unwrap().contains_key(&0));
        assert_eq!(manager.data_version.lock().get_state_version(), 0);
    }

    #[test]
    fn remove_cleaned_hosted_queues_deletes_expected_qid_without_bumping_version() {
        let broker_config = Arc::new(BrokerConfig::default());
        let broker_name = broker_config.broker_name().clone();
        let manager = TopicQueueMappingManager::new(broker_config);
        let topic = CheetahString::from_static_str("static-topic");
        let item = LogicQueueMappingItem {
            gen: 0,
            queue_id: 0,
            bname: Some(CheetahString::from_static_str("old-broker")),
            ..Default::default()
        };
        let mut hosted_queues = HashMap::new();
        hosted_queues.insert(0, vec![item.clone()]);
        manager.topic_queue_mapping_table.insert(
            topic.clone(),
            Arc::new(TopicQueueMappingDetail {
                topic_queue_mapping_info:
                    rocketmq_protocol::protocol::static_topic::topic_queue_mapping_info::TopicQueueMappingInfo {
                        topic: Some(topic.clone()),
                        bname: Some(broker_name.clone()),
                        epoch: 1,
                        ..Default::default()
                    },
                hosted_queues: Some(hosted_queues),
            }),
        );
        let mut expected_items = HashMap::new();
        expected_items.insert(0, vec![item]);

        assert!(manager.remove_cleaned_hosted_queues(&topic, 1, &broker_name, &expected_items));

        let mapping = manager.get_topic_queue_mapping(topic.as_str()).unwrap();
        assert!(!mapping.hosted_queues.as_ref().unwrap().contains_key(&0));
        assert_eq!(manager.data_version.lock().get_state_version(), 0);
    }

    #[test]
    fn replace_from_master_takes_over_mappings_and_version() {
        let manager_with = |mappings: &[(&'static str, i64)]| {
            let manager = TopicQueueMappingManager::new(Arc::new(BrokerConfig::default()));
            for (topic, epoch) in mappings {
                let mut mapping = TopicQueueMappingDetail::default();
                mapping.topic_queue_mapping_info.epoch = *epoch;
                manager
                    .topic_queue_mapping_table
                    .insert(CheetahString::from_static_str(topic), Arc::new(mapping));
            }
            manager
        };
        let master = manager_with(&[("kept", 2), ("added", 1)]);
        master.data_version.lock().next_version();
        let synchronize = |slave: &TopicQueueMappingManager| {
            slave.replace_from_master(
                master.snapshot_topic_queue_mapping_table().into_iter().collect(),
                &master.data_version(),
            )
        };
        let assert_same_as_master = |slave: &TopicQueueMappingManager| {
            assert!(slave.data_version() == master.data_version());
            assert_eq!(slave.topic_queue_mapping_table.len(), 2);
            for topic in ["kept", "added"] {
                assert_eq!(
                    slave.get_topic_queue_mapping(topic),
                    master.get_topic_queue_mapping(topic)
                );
            }
        };

        let slave = manager_with(&[("kept", 1), ("removed", 1)]);
        assert!(synchronize(&slave));
        assert_same_as_master(&slave);
        assert!(!synchronize(&slave));

        // An older slave has the version of the master but not its mappings.
        slave.topic_queue_mapping_table.clear();
        assert!(synchronize(&slave));
        assert_same_as_master(&slave);

        // It may also have that version with as many mappings as the master, one of them stale.
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let broker_config = Arc::new(BrokerConfig {
            store_path_root_dir: temp_dir.path().to_string_lossy().into_owned().into(),
            ..BrokerConfig::default()
        });
        let slave = TopicQueueMappingManager::new(Arc::clone(&broker_config));
        slave.load().unwrap();
        for (topic, epoch) in [("kept", 1), ("added", 1)] {
            let mut mapping = TopicQueueMappingDetail::default();
            mapping.topic_queue_mapping_info.epoch = epoch;
            slave
                .topic_queue_mapping_table
                .insert(CheetahString::from_static_str(topic), Arc::new(mapping));
        }
        slave.data_version.lock().assign_new_one(&master.data_version());

        assert!(synchronize(&slave));
        assert_same_as_master(&slave);
        slave.persist().expect("persist");
        let restarted = TopicQueueMappingManager::new(broker_config);
        restarted.load().unwrap();
        assert_same_as_master(&restarted);
        assert!(!synchronize(&slave));
    }
}
