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

use std::cmp::Ordering;
use std::collections::HashMap;
use std::collections::HashSet;

use cheetah_string::CheetahString;
use rand::seq::SliceRandom;
use rocketmq_model::common::config::TopicConfig;
use rocketmq_model::common::mix_all;
use rocketmq_model::time::current_millis;

use rocketmq_error::Error;
use rocketmq_error::Result;

use crate::protocol::static_topic::logic_queue_mapping_item::LogicQueueMappingItem;
use crate::protocol::static_topic::topic_config_and_queue_mapping::TopicConfigAndQueueMapping;
use crate::protocol::static_topic::topic_queue_mapping_detail::TopicQueueMappingDetail;
use crate::protocol::static_topic::topic_queue_mapping_info::TopicQueueMappingInfo;
use crate::protocol::static_topic::topic_queue_mapping_one::TopicQueueMappingOne;
use crate::protocol::static_topic::topic_remapping_detail_wrapper;
use crate::protocol::static_topic::topic_remapping_detail_wrapper::TopicRemappingDetailWrapper;
use crate::protocol::RemotingSerializable;

pub struct TopicQueueMappingUtils;

fn static_topic_mapping_invalid_item(reason: impl Into<String>) -> Error {
    crate::error::invalid_argument(reason)
}

fn static_topic_mapping_inconsistent(reason: impl Into<String>) -> Error {
    crate::error::route_inconsistent("static_topic_mapping", reason)
}

// Mapping details use i64 while the exported plan uses u64. The epoch must fit both.
fn next_mapping_epoch(previous: Option<i64>) -> Result<i64> {
    let now = i64::try_from(current_millis())
        .map_err(|_| static_topic_mapping_inconsistent("Current time exceeds the mapping epoch range"))?;
    previous
        .unwrap_or(now)
        .checked_add(1000)
        .map(|next| next.max(now))
        .ok_or_else(|| static_topic_mapping_inconsistent("Mapping epoch exceeds the supported range"))
}

fn initial_broker_counts(target_brokers: &HashSet<CheetahString>) -> Result<HashMap<CheetahString, i32>> {
    if target_brokers.is_empty() {
        return Err(static_topic_mapping_inconsistent(
            "A static topic requires a target broker",
        ));
    }
    Ok(target_brokers.iter().cloned().map(|broker| (broker, 0)).collect())
}

fn allocate_physical_queue(config: &mut TopicConfig) -> Result<i32> {
    // Both counts must still fit the signed queue range after adding a queue.
    let increment = |count: u32| {
        count
            .checked_add(1)
            .and_then(|next| i32::try_from(next).ok())
            .ok_or_else(|| static_topic_mapping_inconsistent("Physical queue count exceeds the supported range"))
    };
    let write = increment(config.write_queue_nums)?;
    let read = increment(config.read_queue_nums)?;
    config.write_queue_nums = write as u32;
    config.read_queue_nums = read as u32;
    Ok(write - 1)
}

impl TopicQueueMappingUtils {
    pub fn find_logic_queue_mapping_item(
        mapping_items: &[LogicQueueMappingItem],
        logic_offset: i64,
        ignore_negative: bool,
    ) -> Option<&LogicQueueMappingItem> {
        if mapping_items.is_empty() {
            return None;
        }
        // Could use binary search to improve performance
        for i in (0..mapping_items.len()).rev() {
            let item = &mapping_items[i];
            if ignore_negative && item.logic_offset < 0 {
                continue;
            }
            if logic_offset >= item.logic_offset {
                return Some(item);
            }
        }
        // If not found, maybe out of range, return the first one
        for item in mapping_items.iter() {
            if ignore_negative && item.logic_offset < 0 {
                continue;
            } else {
                return Some(item);
            }
        }
        None
    }

    pub fn find_next<'a>(
        items: &'a [LogicQueueMappingItem],
        current_item: Option<&'a LogicQueueMappingItem>,
        ignore_negative: bool,
    ) -> Option<&'a LogicQueueMappingItem> {
        if items.is_empty() || current_item.is_none() {
            return None;
        }
        let current_item = current_item?;
        for i in 0..items.len() {
            let item = &items[i];
            if ignore_negative && item.logic_offset < 0 {
                continue;
            }
            if item.gen == current_item.gen {
                if i < items.len() - 1 {
                    let next_item = &items[i + 1];
                    if ignore_negative && next_item.logic_offset < 0 {
                        return None;
                    } else {
                        return Some(next_item);
                    }
                } else {
                    return None;
                }
            }
        }
        None
    }

    pub fn get_mock_broker_name(scope: &str) -> CheetahString {
        assert!(!scope.is_empty(), "Scope cannot be null");

        if scope == mix_all::METADATA_SCOPE_GLOBAL {
            format!("{}{}", mix_all::LOGICAL_QUEUE_MOCK_BROKER_PREFIX, &scope[2..]).into()
        } else {
            format!("{}{}", mix_all::LOGICAL_QUEUE_MOCK_BROKER_PREFIX, scope).into()
        }
    }
    pub fn get_mapping_detail_from_config(
        configs: Vec<TopicConfigAndQueueMapping>,
    ) -> Result<Vec<TopicQueueMappingDetail>> {
        let mut detail_list = vec![];
        for config_mapping in &configs {
            if let Some(detail) = &config_mapping.topic_queue_mapping_detail {
                detail_list.push(detail.clone());
            }
        }
        Ok(detail_list)
    }
    pub fn check_name_epoch_num_consistence(
        topic: &CheetahString,
        broker_config_map: &HashMap<CheetahString, TopicConfigAndQueueMapping>,
    ) -> Result<(i64, i32)> {
        let mut expected = None;
        for (broker, config) in broker_config_map {
            let detail = config.topic_queue_mapping_detail.as_ref().ok_or_else(|| {
                static_topic_mapping_inconsistent(format!("Mapping info should not be null in broker {broker}"))
            })?;
            let info = &detail.topic_queue_mapping_info;
            let (Some(name), Some(mapping_topic), Some(scope)) = (&info.bname, &info.topic, &info.scope) else {
                return Err(static_topic_mapping_inconsistent(format!(
                    "Incomplete mapping info in broker {broker}"
                )));
            };
            if broker != name {
                return Err(static_topic_mapping_inconsistent(format!(
                    "The broker name is not equal {broker} != {name} "
                )));
            }
            if info.epoch < 0 || info.total_queues < 0 {
                return Err(static_topic_mapping_inconsistent(format!(
                    "Negative mapping epoch or queue count in broker {broker}"
                )));
            }
            if info.dirty {
                return Err(static_topic_mapping_inconsistent(format!(
                    "The mapping info is dirty in broker  {broker}"
                )));
            }
            if config.topic_config.topic_name.as_ref() != Some(mapping_topic) {
                return Err(static_topic_mapping_inconsistent(format!(
                    "The topic name is inconsistent in broker  {broker}"
                )));
            }
            if topic != mapping_topic {
                return Err(static_topic_mapping_inconsistent(format!(
                    "The topic name is not match for broker  {broker}"
                )));
            }

            let Some((expected_scope, epoch, total_queues)) = expected else {
                expected = Some((scope, info.epoch, info.total_queues));
                continue;
            };
            if scope != expected_scope {
                return Err(static_topic_mapping_inconsistent(format!(
                    "scope does not match {scope} != {expected_scope} in {broker}"
                )));
            }
            if info.epoch != epoch {
                return Err(static_topic_mapping_inconsistent(format!(
                    "epoch does not match {epoch} != {} in {broker}",
                    info.epoch
                )));
            }
            if info.total_queues != total_queues {
                return Err(static_topic_mapping_inconsistent(format!(
                    "total queue number does not match {total_queues} != {} in {broker}",
                    info.total_queues
                )));
            }
        }

        expected
            .map(|(_, epoch, total_queues)| (epoch, total_queues))
            .ok_or_else(|| static_topic_mapping_inconsistent("check_name_epoch_num_consistence get empty config map"))
    }

    pub fn check_if_reuse_physical_queue(mapping_ones: &Vec<TopicQueueMappingOne>) -> Result<()> {
        let mut physical_queue_id_map: HashMap<String, TopicQueueMappingOne> = HashMap::new();
        for mapping_one in mapping_ones {
            for item in mapping_one.items() {
                if let Some(bname) = &item.bname {
                    let physical_queue_id = format!("{} - {}", bname, item.queue_id);
                    if let Some(id) = physical_queue_id_map.get(&physical_queue_id) {
                        return Err(static_topic_mapping_inconsistent(format!(
                            "Topic {} global queue id {} and {} shared the same physical queue {}",
                            mapping_one.topic(),
                            mapping_one.global_id(),
                            id.global_id(),
                            physical_queue_id
                        )));
                    }
                    physical_queue_id_map.insert(physical_queue_id, mapping_one.clone());
                }
            }
        }
        Ok(())
    }

    pub fn check_logic_queue_mapping_item_offset(items: &[LogicQueueMappingItem]) -> Result<()> {
        if items.is_empty() {
            return Ok(());
        }
        let mut last_gen = -1;
        let mut last_offset = -1;
        for i in (0..items.len()).rev() {
            let item = &items[i];
            if item.start_offset < 0 || item.gen < 0 || item.queue_id < 0 {
                return Err(static_topic_mapping_invalid_item(
                    "The field is illegal, should not be negative",
                ));
            }
            if items.len() >= 2 && i <= items.len() - 2 && items[i].logic_offset < 0 {
                return Err(static_topic_mapping_invalid_item(
                    "The non-latest item has negative logic offset",
                ));
            }
            if last_gen != -1 && item.gen >= last_gen {
                return Err(static_topic_mapping_invalid_item(
                    "The gen does not increase monotonically",
                ));
            }

            if item.end_offset != -1 && item.end_offset < item.start_offset {
                return Err(static_topic_mapping_invalid_item(
                    "The endOffset is smaller than the start offset",
                ));
            }

            // An open segment has no known length. Subtract the validated start before adding the span.
            let span = if item.end_offset == -1 {
                0
            } else {
                item.end_offset - item.start_offset
            };
            let max_offset = item.logic_offset.checked_add(span).ok_or_else(|| {
                static_topic_mapping_invalid_item("The maximum logical offset exceeds the supported range")
            })?;
            if last_offset != -1 && item.logic_offset != -1 {
                if item.logic_offset >= last_offset {
                    return Err(static_topic_mapping_invalid_item(
                        "The base logic offset does not increase monotonically",
                    ));
                }
                if max_offset >= last_offset {
                    return Err(static_topic_mapping_invalid_item(
                        "The max logic offset does not increase monotonically",
                    ));
                }
            }
            last_gen = item.gen;
            last_offset = item.logic_offset;
        }
        Ok(())
    }

    pub fn check_if_leader(items: &[LogicQueueMappingItem], mapping_detail: &TopicQueueMappingDetail) -> bool {
        let Some(item) = items.last() else {
            return false;
        };
        item.bname.as_ref() == mapping_detail.topic_queue_mapping_info.bname.as_ref()
    }

    pub fn get_leader_item(items: &[LogicQueueMappingItem]) -> Result<LogicQueueMappingItem> {
        if items.is_empty() {
            return Err(static_topic_mapping_inconsistent(
                "get_leader_item failed with empty items",
            ));
        }
        if let Some(i) = items.last() {
            return Ok(i.clone());
        }
        Err(static_topic_mapping_inconsistent(
            "get_leader_item failed with empty items",
        ))
    }
    pub fn get_leader_broker(items: &[LogicQueueMappingItem]) -> Result<CheetahString> {
        let item = TopicQueueMappingUtils::get_leader_item(items)?;
        if let Some(bname) = &item.bname {
            return Ok(bname.to_string().into());
        }
        Err(static_topic_mapping_inconsistent(
            "get_leader_broker fn get Item with None bname",
        ))
    }
    pub fn check_and_build_mapping_items(
        mut mapping_detail_list: Vec<TopicQueueMappingDetail>,
        replace: bool,
        check_consistence: bool,
    ) -> Result<HashMap<i32, TopicQueueMappingOne>> {
        mapping_detail_list.sort_by(|o1, o2| {
            let sub = o1.topic_queue_mapping_info.epoch - o2.topic_queue_mapping_info.epoch;
            if sub > 0 {
                return std::cmp::Ordering::Greater;
            } else if sub < 0 {
                return std::cmp::Ordering::Less;
            }
            std::cmp::Ordering::Equal
        });

        let mut max_num = 0;
        let mut global_id_map = HashMap::new();
        for mapping_detail in &mapping_detail_list {
            if mapping_detail.topic_queue_mapping_info.total_queues > max_num {
                max_num = mapping_detail.topic_queue_mapping_info.total_queues;
            }
            if let Some(queue) = &mapping_detail.hosted_queues {
                for entry in queue {
                    let global_id = entry.0;
                    TopicQueueMappingUtils::check_logic_queue_mapping_item_offset(entry.1)?;
                    let leader_broker_name = TopicQueueMappingUtils::get_leader_broker(entry.1)?;
                    if let Some(broker_name) = &mapping_detail.topic_queue_mapping_info.bname {
                        if !leader_broker_name.eq(broker_name) {
                            //not the leader
                            continue;
                        }

                        if global_id_map.contains_key(global_id) {
                            if !replace {
                                return Err(static_topic_mapping_inconsistent(format!(
                                    "The queue id is duplicated in broker {} {}",
                                    leader_broker_name, broker_name
                                )));
                            }
                        } else if let Some(top) = &mapping_detail.topic_queue_mapping_info.topic {
                            global_id_map.insert(
                                *global_id,
                                TopicQueueMappingOne::new(
                                    mapping_detail.clone(),
                                    top.clone().into(),
                                    broker_name.clone().into(),
                                    *global_id,
                                    entry.1.clone(),
                                ),
                            );
                        }
                    }
                }
            }
        }

        if check_consistence {
            if max_num as usize != global_id_map.len() {
                return Err(static_topic_mapping_inconsistent(format!(
                    "The total queue number in config does not match the real hosted queues {} != {}",
                    max_num,
                    global_id_map.len()
                )));
            }
            for i in 0..max_num {
                if !global_id_map.contains_key(&i) {
                    return Err(static_topic_mapping_inconsistent(format!(
                        "The queue number {} is not in globalIdMap",
                        i
                    )));
                }
            }
        }
        let values = global_id_map.values().cloned().collect();
        TopicQueueMappingUtils::check_if_reuse_physical_queue(&values)?;
        Ok(global_id_map)
    }
    pub fn write_to_temp(wrapper: &TopicRemappingDetailWrapper, after: bool) -> Result<CheetahString> {
        let topic = wrapper.topic();
        let data = wrapper.serialize_json()?;
        let mut suffix = topic_remapping_detail_wrapper::SUFFIX_BEFORE;
        if after {
            suffix = topic_remapping_detail_wrapper::SUFFIX_AFTER;
        }
        if let Ok(tmpdir) = std::env::var("java.io.tmpdir") {
            let file_name = format!("{}/{}-{}{}", tmpdir, topic, wrapper.get_epoch(), suffix);
            std::fs::write(&file_name, data)
                .map_err(|source| crate::error::io_source("write_static_topic_mapping", source))?;
            return Ok(file_name.into());
        }

        Err(crate::error::missing_configuration("java.io.tmpdir"))
    }
    pub fn check_target_brokers_complete(
        target_brokers: &HashSet<CheetahString>,
        broker_config_map: &HashMap<CheetahString, TopicConfigAndQueueMapping>,
    ) -> Result<()> {
        for broker in broker_config_map.keys() {
            if let Some(mapping) = broker_config_map.get(broker) {
                if let Some(detail) = mapping.get_topic_queue_mapping_detail() {
                    if let Some(queues) = &detail.hosted_queues {
                        if queues.is_empty() {
                            continue;
                        }
                    }
                }
            }
            if !target_brokers.contains(broker) {
                return Err(static_topic_mapping_inconsistent(format!(
                    "The existed broker {} does not in target brokers ",
                    broker
                )));
            }
        }

        Ok(())
    }
    pub fn check_physical_queue_consistence(
        broker_config_map: &HashMap<CheetahString, TopicConfigAndQueueMapping>,
    ) -> Result<()> {
        for entry in broker_config_map {
            let config_mapping = entry.1;
            if let Some(detail) = config_mapping.get_topic_queue_mapping_detail() {
                if config_mapping.topic_config.read_queue_nums < config_mapping.topic_config.write_queue_nums {
                    return Err(static_topic_mapping_inconsistent(
                        "Read queues is smaller than write queues",
                    ));
                }
                // The broker request carries both counts as signed integers, including on the source broker.
                if config_mapping.topic_config.read_queue_nums > i32::MAX as u32 {
                    return Err(static_topic_mapping_inconsistent("Invalid physical read queue count"));
                }
                if let Some(queues) = &detail.hosted_queues {
                    for items in queues.values() {
                        for item in items {
                            if item.start_offset != 0 {
                                return Err(static_topic_mapping_inconsistent(
                                    "The start offset does not begin from 0",
                                ));
                            }
                            if let Some(bname) = &item.bname {
                                let broker = broker_config_map.get(bname.as_str()).ok_or_else(|| {
                                    static_topic_mapping_inconsistent("The broker of item does not exist")
                                })?;
                                let write_count =
                                    i32::try_from(broker.topic_config.write_queue_nums).map_err(|_| {
                                        static_topic_mapping_inconsistent("Invalid physical write queue count")
                                    })?;
                                if item.queue_id >= write_count {
                                    return Err(static_topic_mapping_inconsistent(
                                        "The physical queue id is overflow the write queues",
                                    ));
                                }
                            }
                        }
                    }
                }
            }
        }
        Ok(())
    }

    pub fn create_topic_config_mapping(
        topic: &str,
        queue_num: i32,
        target_brokers: &HashSet<CheetahString>,
        broker_config_map: &mut HashMap<CheetahString, TopicConfigAndQueueMapping>,
    ) -> Result<TopicRemappingDetailWrapper> {
        TopicQueueMappingUtils::check_target_brokers_complete(target_brokers, broker_config_map)?;
        let mut global_id_map = HashMap::new();
        let previous_epoch = if broker_config_map.is_empty() {
            None
        } else {
            let (epoch, _) = TopicQueueMappingUtils::check_name_epoch_num_consistence(
                &CheetahString::from(topic),
                broker_config_map,
            )?;
            let mut detail_list = vec![];
            detail_list.extend(TopicQueueMappingUtils::get_mapping_detail_from_config(
                broker_config_map.values().cloned().collect(),
            )?);
            global_id_map = TopicQueueMappingUtils::check_and_build_mapping_items(detail_list, false, true)?;
            TopicQueueMappingUtils::check_if_reuse_physical_queue(&global_id_map.values().cloned().collect())?;
            TopicQueueMappingUtils::check_physical_queue_consistence(broker_config_map)?;
            Some(epoch)
        };
        let requested = usize::try_from(queue_num)
            .map_err(|_| static_topic_mapping_inconsistent("The requested queue count must not be negative"))?;
        if requested < global_id_map.len() {
            return Err(static_topic_mapping_inconsistent(format!(
                "Cannot decrease the queue num for static topic {} < {}",
                queue_num,
                global_id_map.len()
            )));
        }
        if requested == global_id_map.len() {
            return Err(static_topic_mapping_inconsistent(
                "The topic queue num is equal the existed queue num, do nothing",
            ));
        }

        let new_epoch = next_mapping_epoch(previous_epoch)?;
        let mut broker_num_map = initial_broker_counts(target_brokers)?;
        let mut old_id_to_broker = HashMap::new();
        for entry in &global_id_map {
            let leader_broker = entry.1.bname();
            old_id_to_broker.insert(*entry.0, CheetahString::from(leader_broker));
            if !broker_num_map.contains_key(leader_broker) {
                broker_num_map.insert(leader_broker.into(), 1);
            } else {
                broker_num_map.insert(leader_broker.into(), broker_num_map[leader_broker] + 1);
            }
        }
        let mut allocator = MappingAllocator::new(old_id_to_broker, broker_num_map, HashMap::new());
        allocator.up_to_num(queue_num);
        let new_id_to_broker = allocator.id_to_broker();

        // Keep the original mapping intact if any broker runs out of physical queues.
        let mut updated = broker_config_map.clone();
        for (queue_id, broker) in new_id_to_broker {
            if global_id_map.contains_key(queue_id) {
                continue;
            }
            let config_mapping = updated.entry(broker.clone()).or_insert_with(|| {
                TopicConfigAndQueueMapping::new(
                    TopicConfig::with_queues(topic, 0, 0),
                    Some(TopicQueueMappingDetail {
                        topic_queue_mapping_info: TopicQueueMappingInfo::new(topic.into(), 0, broker.into(), new_epoch),
                        hosted_queues: None,
                    }),
                )
            });
            let mapping_item = LogicQueueMappingItem {
                gen: 0,
                queue_id: allocate_physical_queue(&mut config_mapping.topic_config)?,
                bname: Some(broker.clone()),
                logic_offset: 0,
                start_offset: 0,
                end_offset: -1,
                time_of_start: -1,
                time_of_end: -1,
            };
            if let Some(detail) = config_mapping.topic_queue_mapping_detail.as_mut() {
                TopicQueueMappingDetail::put_mapping_info(detail, *queue_id, vec![mapping_item]);
            }
        }

        for config_mapping in updated.values_mut() {
            if let Some(detail) = &mut config_mapping.topic_queue_mapping_detail {
                detail.topic_queue_mapping_info.epoch = new_epoch;
                detail.topic_queue_mapping_info.total_queues = queue_num;
            }
        }
        //double check the config

        TopicQueueMappingUtils::check_name_epoch_num_consistence(&CheetahString::from(topic), &updated)?;
        global_id_map = TopicQueueMappingUtils::check_and_build_mapping_items(
            TopicQueueMappingUtils::get_mapping_detail_from_config(updated.values().cloned().collect())?,
            false,
            true,
        )?;
        TopicQueueMappingUtils::check_if_reuse_physical_queue(&global_id_map.values().cloned().collect())?;
        TopicQueueMappingUtils::check_physical_queue_consistence(&updated)?;
        *broker_config_map = updated;
        Ok(TopicRemappingDetailWrapper::new(
            CheetahString::from_slice(topic),
            topic_remapping_detail_wrapper::TYPE_CREATE_OR_UPDATE.to_string().into(),
            new_epoch as u64,
            broker_config_map.clone(),
            HashSet::new(),
            HashSet::new(),
        ))
    }
}
pub struct MappingAllocator {
    broker_num_map: HashMap<CheetahString, i32>,
    id_to_broker: HashMap<i32, CheetahString>,
    //used for remapping
    broker_num_map_before_remapping: HashMap<CheetahString, i32>,
    current_index: i32,
    least_brokers: Vec<CheetahString>,
}
impl MappingAllocator {
    pub fn new(
        id_to_broker: HashMap<i32, CheetahString>,
        broker_num_map: HashMap<CheetahString, i32>,
        broker_num_map_before_remapping: HashMap<CheetahString, i32>,
    ) -> Self {
        Self {
            id_to_broker,
            broker_num_map,
            broker_num_map_before_remapping,
            current_index: 0,
            least_brokers: vec![],
        }
    }

    fn fresh_state(&mut self) {
        let mut min_num = i32::MAX;
        for entry in &self.broker_num_map {
            if *entry.1 < min_num {
                self.least_brokers.clear();
                self.least_brokers.push(entry.0.clone());
                min_num = *entry.1;
            } else if *entry.1 == min_num {
                self.least_brokers.push(entry.0.clone());
            }
        }
        //reduce the remapping
        if !self.broker_num_map_before_remapping.is_empty() {
            self.least_brokers.sort_by(|o1, o2| {
                let mut i1 = 0;
                let mut i2 = 0;
                if self.broker_num_map_before_remapping.contains_key(o1) {
                    if let Some(s) = self.broker_num_map_before_remapping.get(o1) {
                        i1 = *s;
                    }
                }
                if self.broker_num_map_before_remapping.contains_key(o2) {
                    if let Some(s) = self.broker_num_map_before_remapping.get(o2) {
                        i2 = *s;
                    }
                }
                if i1 - i2 > 0 {
                    return std::cmp::Ordering::Greater;
                } else if i1 - i2 < 0 {
                    return Ordering::Less;
                }
                Ordering::Equal
            });
        } else {
            //reduce the imbalance
            let mut rng = rand::rng();
            self.least_brokers.shuffle(&mut rng);
        }
        self.current_index = (self.least_brokers.len() - 1) as i32;
    }
    fn next_broker(&mut self) -> CheetahString {
        if self.least_brokers.is_empty() {
            self.fresh_state();
        }
        let tmp_index = self.current_index as usize % self.least_brokers.len();
        self.least_brokers.remove(tmp_index)
    }

    pub fn broker_num_map(&self) -> &HashMap<CheetahString, i32> {
        &self.broker_num_map
    }

    pub fn up_to_num(&mut self, max_queue_num: i32) {
        let curr_size = self.id_to_broker.len();
        if (max_queue_num as usize) <= curr_size {
            return;
        }
        for i in curr_size..(max_queue_num as usize) {
            let next_broker = self.next_broker();
            if self.broker_num_map.contains_key(&next_broker) {
                self.broker_num_map
                    .insert(next_broker.clone(), self.broker_num_map[&next_broker] + 1);
            } else {
                self.broker_num_map.insert(next_broker.clone(), 1);
            }
            self.id_to_broker.insert(i as i32, next_broker);
        }
    }

    pub fn id_to_broker(&self) -> &HashMap<i32, CheetahString> {
        &self.id_to_broker
    }
}

impl TopicQueueMappingUtils {
    pub fn check_leader_in_target_brokers(
        mapping_ones: &[TopicQueueMappingOne],
        target_brokers: &HashSet<CheetahString>,
    ) -> Result<()> {
        for mapping_one in mapping_ones {
            if !target_brokers.contains(&CheetahString::from(mapping_one.bname())) {
                return Err(static_topic_mapping_inconsistent(
                    "The leader broker is not in target brokers",
                ));
            }
        }
        Ok(())
    }

    pub fn block_seq_round_up(offset: i64, block_seq_size: i64) -> i64 {
        let num = offset / block_seq_size;
        let left = offset % block_seq_size;
        if left < block_seq_size / 2 {
            (num + 1) * block_seq_size
        } else {
            (num + 2) * block_seq_size
        }
    }

    pub fn remapping_static_topic(
        topic: &str,
        broker_config_map: &mut HashMap<CheetahString, TopicConfigAndQueueMapping>,
        target_brokers: &HashSet<CheetahString>,
    ) -> Result<TopicRemappingDetailWrapper> {
        let (epoch, max_num) =
            TopicQueueMappingUtils::check_name_epoch_num_consistence(&CheetahString::from(topic), broker_config_map)?;

        let mut global_id_map = TopicQueueMappingUtils::check_and_build_mapping_items(
            TopicQueueMappingUtils::get_mapping_detail_from_config(broker_config_map.values().cloned().collect())?,
            false,
            true,
        )?;

        TopicQueueMappingUtils::check_physical_queue_consistence(broker_config_map)?;
        TopicQueueMappingUtils::check_if_reuse_physical_queue(&global_id_map.values().cloned().collect())?;

        let new_epoch = next_mapping_epoch(Some(epoch))?;
        let broker_num_map = initial_broker_counts(target_brokers)?;

        let mut broker_num_map_before_remapping: HashMap<CheetahString, i32> = HashMap::new();
        for mapping_one in global_id_map.values() {
            let bname = CheetahString::from(mapping_one.bname());
            if broker_num_map_before_remapping.contains_key(&bname) {
                broker_num_map_before_remapping.insert(bname.clone(), broker_num_map_before_remapping[&bname] + 1);
            } else {
                broker_num_map_before_remapping.insert(bname, 1);
            }
        }

        let mut allocator = MappingAllocator::new(HashMap::new(), broker_num_map, broker_num_map_before_remapping);
        allocator.up_to_num(max_num);
        let expected_broker_num_map = allocator.broker_num_map().clone();

        let mut wait_assign_queues = std::collections::VecDeque::new();
        let mut expected_id_to_broker: HashMap<i32, CheetahString> = HashMap::new();
        let mut expected_broker_num_map_mut = expected_broker_num_map;
        for (queue_id, mapping_one) in &global_id_map {
            let leader_broker = CheetahString::from(mapping_one.bname());
            if expected_broker_num_map_mut.contains_key(&leader_broker) {
                if expected_broker_num_map_mut[&leader_broker] > 0 {
                    expected_id_to_broker.insert(*queue_id, leader_broker.clone());
                    expected_broker_num_map_mut
                        .insert(leader_broker.clone(), expected_broker_num_map_mut[&leader_broker] - 1);
                } else {
                    wait_assign_queues.push_back(*queue_id);
                    expected_broker_num_map_mut.remove(&leader_broker);
                }
            } else {
                wait_assign_queues.push_back(*queue_id);
            }
        }

        for (broker, queue_num) in &expected_broker_num_map_mut {
            for _ in 0..*queue_num {
                if let Some(queue_id) = wait_assign_queues.pop_front() {
                    expected_id_to_broker.insert(queue_id, broker.clone());
                }
            }
        }

        let mut updated = broker_config_map.clone();
        let mut brokers_to_map_out: HashSet<CheetahString> = HashSet::new();
        let mut brokers_to_map_in: HashSet<CheetahString> = HashSet::new();

        for (queue_id, broker) in &expected_id_to_broker {
            let Some(topic_queue_mapping_one) = global_id_map.get(queue_id) else {
                continue;
            };
            if topic_queue_mapping_one.bname() == broker.as_str() {
                continue;
            }

            // remapping
            let map_in_broker = broker.clone();
            let map_out_broker = CheetahString::from(topic_queue_mapping_one.bname());
            brokers_to_map_in.insert(map_in_broker.clone());
            brokers_to_map_out.insert(map_out_broker.clone());

            let map_in_config = updated.entry(map_in_broker.clone()).or_insert_with(|| {
                TopicConfigAndQueueMapping::new(
                    TopicConfig::with_queues(topic, 0, 0),
                    Some(TopicQueueMappingDetail {
                        topic_queue_mapping_info: TopicQueueMappingInfo::new(
                            topic.into(),
                            max_num,
                            map_in_broker.clone(),
                            new_epoch,
                        ),
                        hosted_queues: Some(HashMap::new()),
                    }),
                )
            });
            let physical_id = allocate_physical_queue(&mut map_in_config.topic_config)?;

            let mut items: Vec<LogicQueueMappingItem> = topic_queue_mapping_one.items().clone();
            let last = items.last().cloned();
            if let Some(last) = last {
                items.push(LogicQueueMappingItem {
                    gen: last.gen.checked_add(1).ok_or_else(|| {
                        static_topic_mapping_inconsistent("Mapping generation exceeds the supported range")
                    })?,
                    queue_id: physical_id,
                    bname: Some(map_in_broker.clone()),
                    logic_offset: -1,
                    start_offset: 0,
                    end_offset: -1,
                    time_of_start: -1,
                    time_of_end: -1,
                });
            }

            // use the same object
            if let Some(detail) = &mut map_in_config.topic_queue_mapping_detail {
                if detail.hosted_queues.is_none() {
                    detail.hosted_queues = Some(HashMap::new());
                }
                if let Some(queues) = &mut detail.hosted_queues {
                    queues.insert(*queue_id, items.clone());
                }
            }

            let map_out_config = updated.get_mut(&map_out_broker);
            if let Some(map_out_config) = map_out_config {
                if let Some(detail) = &mut map_out_config.topic_queue_mapping_detail {
                    if detail.hosted_queues.is_none() {
                        detail.hosted_queues = Some(HashMap::new());
                    }
                    if let Some(queues) = &mut detail.hosted_queues {
                        queues.insert(*queue_id, items);
                    }
                }
            }
        }

        for config_mapping in updated.values_mut() {
            if let Some(detail) = &mut config_mapping.topic_queue_mapping_detail {
                detail.topic_queue_mapping_info.epoch = new_epoch;
                detail.topic_queue_mapping_info.total_queues = max_num;
            }
        }

        // double check
        TopicQueueMappingUtils::check_name_epoch_num_consistence(&CheetahString::from(topic), &updated)?;
        global_id_map = TopicQueueMappingUtils::check_and_build_mapping_items(
            TopicQueueMappingUtils::get_mapping_detail_from_config(updated.values().cloned().collect())?,
            false,
            true,
        )?;
        TopicQueueMappingUtils::check_physical_queue_consistence(&updated)?;
        TopicQueueMappingUtils::check_if_reuse_physical_queue(&global_id_map.values().cloned().collect())?;
        TopicQueueMappingUtils::check_leader_in_target_brokers(
            &global_id_map.values().cloned().collect::<Vec<_>>(),
            target_brokers,
        )?;

        *broker_config_map = updated;

        Ok(TopicRemappingDetailWrapper::new(
            CheetahString::from_slice(topic),
            topic_remapping_detail_wrapper::TYPE_REMAPPING.to_string().into(),
            new_epoch as u64,
            broker_config_map.clone(),
            brokers_to_map_in,
            brokers_to_map_out,
        ))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use rocketmq_error::fields;
    use rocketmq_error::ViewValueRef;

    use super::*;

    /// Serializes every environment mutation in this module so concurrent
    /// `cargo test` threads cannot race on the same process-wide env block.
    static ENV_LOCK: Mutex<()> = Mutex::new(());

    #[test]
    fn check_logic_queue_mapping_item_offset_accepts_monotonic_items() {
        let items = vec![
            LogicQueueMappingItem {
                gen: 0,
                logic_offset: 0,
                start_offset: 0,
                end_offset: 9,
                ..Default::default()
            },
            LogicQueueMappingItem {
                gen: 1,
                logic_offset: 10,
                start_offset: 0,
                end_offset: -1,
                ..Default::default()
            },
        ];

        assert!(TopicQueueMappingUtils::check_logic_queue_mapping_item_offset(&items).is_ok());
    }

    #[test]
    fn check_logic_queue_mapping_item_offset_rejects_negative_fields_as_illegal_argument() {
        let items = vec![LogicQueueMappingItem {
            gen: -1,
            logic_offset: 0,
            start_offset: 0,
            end_offset: -1,
            queue_id: 0,
            ..Default::default()
        }];

        let error = TopicQueueMappingUtils::check_logic_queue_mapping_item_offset(&items)
            .expect_err("negative gen should be rejected");

        assert_eq!(error.descriptor(), &rocketmq_error::CORE_ARGUMENT_INVALID);
    }

    #[test]
    fn static_topic_creation_and_expansion_use_zero_based_physical_queues() {
        let brokers = HashSet::from([CheetahString::from("broker-a")]);
        let mut configs = HashMap::new();
        for count in [1, 3] {
            let plan = TopicQueueMappingUtils::create_topic_config_mapping("orders", count, &brokers, &mut configs)
                .expect("a valid static topic should pass its final checks");
            let detail = plan.broker_config_map()["broker-a"]
                .topic_queue_mapping_detail
                .as_ref()
                .unwrap();
            let ids = TopicQueueMappingDetail::build_id_map(detail);
            assert_eq!(ids[&0], 0);
            let mut physical_ids: Vec<_> = ids.into_values().collect();
            physical_ids.sort_unstable();
            assert_eq!(physical_ids, (0..count).collect::<Vec<_>>());
        }
    }

    fn single_queue_mapping(epoch: i64, generation: i32) -> HashMap<CheetahString, TopicConfigAndQueueMapping> {
        let brokers = HashSet::from([CheetahString::from("broker-0")]);
        let mut configs = HashMap::new();
        TopicQueueMappingUtils::create_topic_config_mapping("orders", 1, &brokers, &mut configs).unwrap();
        let detail = configs
            .get_mut("broker-0")
            .unwrap()
            .topic_queue_mapping_detail
            .as_mut()
            .unwrap();
        detail.topic_queue_mapping_info.epoch = epoch;
        detail.hosted_queues.as_mut().unwrap().get_mut(&0).unwrap()[0].gen = generation;
        configs
    }

    #[test]
    fn static_topic_expansion_and_remapping_reject_invalid_epochs_without_changes() {
        let current = HashSet::from([CheetahString::from("broker-0")]);
        let target = HashSet::from([CheetahString::from("broker-1")]);
        for epoch in [-1, i64::MIN, i64::MAX - 999, i64::MAX] {
            let mut configs = single_queue_mapping(epoch, 0);
            let before = configs.clone();
            let error =
                TopicQueueMappingUtils::create_topic_config_mapping("orders", 2, &current, &mut configs).unwrap_err();
            assert_eq!(error.descriptor(), &rocketmq_error::ROUTE_TOPIC_INCONSISTENT);
            assert_eq!(configs, before);

            let error = TopicQueueMappingUtils::remapping_static_topic("orders", &mut configs, &target).unwrap_err();
            assert_eq!(error.descriptor(), &rocketmq_error::ROUTE_TOPIC_INCONSISTENT);
            assert_eq!(configs, before);
        }
    }

    #[test]
    fn static_topic_remapping_rejects_generation_overflow_without_changes() {
        let target = HashSet::from([CheetahString::from("broker-1")]);
        let mut configs = single_queue_mapping(7, i32::MAX);
        let before = configs.clone();
        let error = TopicQueueMappingUtils::remapping_static_topic("orders", &mut configs, &target).unwrap_err();
        assert_eq!(error.descriptor(), &rocketmq_error::ROUTE_TOPIC_INCONSISTENT);
        assert_eq!(configs, before);
    }

    #[test]
    fn static_topic_updates_accept_the_last_representable_epoch_and_generation() {
        let current = HashSet::from([CheetahString::from("broker-0")]);
        let mut configs = single_queue_mapping(i64::MAX - 1000, i32::MAX);
        let plan = TopicQueueMappingUtils::create_topic_config_mapping("orders", 2, &current, &mut configs).unwrap();
        assert_eq!(plan.get_epoch(), i64::MAX as u64);
        assert_eq!(
            configs["broker-0"]
                .get_topic_queue_mapping_detail()
                .unwrap()
                .topic_queue_mapping_info
                .epoch,
            i64::MAX
        );

        let target = HashSet::from([CheetahString::from("broker-1")]);
        let mut configs = single_queue_mapping(i64::MAX - 1000, i32::MAX - 1);
        let plan = TopicQueueMappingUtils::remapping_static_topic("orders", &mut configs, &target).unwrap();
        assert_eq!(plan.get_epoch(), i64::MAX as u64);
        for config in configs.values() {
            let detail = config.get_topic_queue_mapping_detail().unwrap();
            assert_eq!(detail.topic_queue_mapping_info.epoch, i64::MAX);
            assert_eq!(detail.hosted_queues.as_ref().unwrap()[&0].last().unwrap().gen, i32::MAX);
        }
    }

    #[test]
    fn static_topic_allocation_rejects_invalid_counts_and_missing_targets() {
        let brokers = HashSet::from([CheetahString::from("broker-0")]);
        let mut configs = single_queue_mapping(7, 0);
        let before = configs.clone();
        let error =
            TopicQueueMappingUtils::create_topic_config_mapping("orders", -1, &brokers, &mut configs).unwrap_err();
        assert_eq!(error.descriptor(), &rocketmq_error::ROUTE_TOPIC_INCONSISTENT);
        assert_eq!(configs, before);

        let error =
            TopicQueueMappingUtils::remapping_static_topic("orders", &mut configs, &HashSet::new()).unwrap_err();
        assert_eq!(error.descriptor(), &rocketmq_error::ROUTE_TOPIC_INCONSISTENT);
        assert_eq!(configs, before);
    }

    #[test]
    fn static_topic_remapping_checks_the_source_broker_before_moving_queues() {
        let target = HashSet::from([CheetahString::from("broker-1")]);
        let mut configs = single_queue_mapping(7, 0);
        configs.get_mut("broker-0").unwrap().topic_config.read_queue_nums = u32::MAX;
        let before = configs.clone();
        let error = TopicQueueMappingUtils::remapping_static_topic("orders", &mut configs, &target).unwrap_err();
        assert_eq!(error.descriptor(), &rocketmq_error::ROUTE_TOPIC_INCONSISTENT);
        assert_eq!(configs, before);
    }

    #[test]
    fn static_topic_expansion_rejects_overflowing_historical_offsets_without_changes() {
        let brokers = HashSet::from([CheetahString::from("broker-0")]);
        let mut configs = single_queue_mapping(7, 0);
        let broker = configs.get_mut("broker-0").unwrap();
        broker.topic_config.read_queue_nums = 2;
        broker.topic_config.write_queue_nums = 2;
        let detail = broker.topic_queue_mapping_detail.as_mut().unwrap();
        let items = detail.hosted_queues.as_mut().unwrap().get_mut(&0).unwrap();
        items[0].logic_offset = 1;
        items[0].end_offset = i64::MAX;
        items.push(LogicQueueMappingItem {
            gen: 1,
            queue_id: 1,
            bname: Some("broker-0".into()),
            logic_offset: 2,
            ..Default::default()
        });
        let before = configs.clone();
        let error =
            TopicQueueMappingUtils::create_topic_config_mapping("orders", 2, &brokers, &mut configs).unwrap_err();
        assert_eq!(error.descriptor(), &rocketmq_error::CORE_ARGUMENT_INVALID);
        assert_eq!(configs, before);
    }

    #[test]
    fn static_topic_expansion_rejects_unrepresentable_physical_queue_counts() {
        let brokers = HashSet::from([CheetahString::from("broker-a")]);
        let max = i32::MAX as u32;
        for (read, write, target) in [
            (max, max, 2),
            (max, 1, 2),
            (u32::MAX, 1, 2),
            (u32::MAX, u32::MAX, 2),
            (max - 1, max - 1, 3),
        ] {
            let mut configs = HashMap::new();
            TopicQueueMappingUtils::create_topic_config_mapping("orders", 1, &brokers, &mut configs).unwrap();
            let config = &mut configs.get_mut("broker-a").unwrap().topic_config;
            config.read_queue_nums = read;
            config.write_queue_nums = write;
            let before = configs.clone();

            let error = TopicQueueMappingUtils::create_topic_config_mapping("orders", target, &brokers, &mut configs)
                .unwrap_err();
            assert_eq!(error.descriptor(), &rocketmq_error::ROUTE_TOPIC_INCONSISTENT);
            assert_eq!(configs, before);
        }
    }

    #[test]
    fn static_topic_expansion_accepts_the_last_supported_physical_queue() {
        let brokers = HashSet::from([CheetahString::from("broker-a")]);
        let mut configs = HashMap::new();
        TopicQueueMappingUtils::create_topic_config_mapping("orders", 1, &brokers, &mut configs).unwrap();
        let config = &mut configs.get_mut("broker-a").unwrap().topic_config;
        config.read_queue_nums = i32::MAX as u32 - 1;
        config.write_queue_nums = i32::MAX as u32 - 1;

        let plan = TopicQueueMappingUtils::create_topic_config_mapping("orders", 2, &brokers, &mut configs).unwrap();
        assert_eq!(plan.broker_config_map(), &configs);
        let broker = &plan.broker_config_map()["broker-a"];
        assert_eq!(broker.topic_config.write_queue_nums, i32::MAX as u32);
        assert_eq!(broker.topic_config.read_queue_nums, i32::MAX as u32);
        let ids = TopicQueueMappingDetail::build_id_map(broker.topic_queue_mapping_detail.as_ref().unwrap());
        assert_eq!(ids[&1], i32::MAX - 1);
    }

    #[test]
    fn static_topic_remapping_preserves_both_brokers_when_the_second_move_exceeds_capacity() {
        let brokers = HashSet::from([CheetahString::from("broker-a"), CheetahString::from("broker-b")]);
        let mut configs = HashMap::new();
        TopicQueueMappingUtils::create_topic_config_mapping("orders", 4, &brokers, &mut configs).unwrap();
        let config = &mut configs.get_mut("broker-b").unwrap().topic_config;
        config.read_queue_nums = i32::MAX as u32 - 1;
        config.write_queue_nums = i32::MAX as u32 - 1;
        let before = configs.clone();

        let targets = HashSet::from([CheetahString::from("broker-b")]);
        let error = TopicQueueMappingUtils::remapping_static_topic("orders", &mut configs, &targets).unwrap_err();
        assert_eq!(error.descriptor(), &rocketmq_error::ROUTE_TOPIC_INCONSISTENT);
        assert_eq!(configs, before);
    }

    #[test]
    fn static_topic_creation_checks_all_brokers_against_the_same_scope_epoch_and_count() {
        let topic = CheetahString::from("orders");
        let config = |broker: &str, scope: &str, epoch, count| {
            let mut info = TopicQueueMappingInfo::new(topic.clone(), count, broker.into(), epoch);
            info.scope = Some(scope.into());
            TopicConfigAndQueueMapping::new(
                TopicConfig::new(topic.clone()),
                Some(TopicQueueMappingDetail {
                    topic_queue_mapping_info: info,
                    ..Default::default()
                }),
            )
        };
        let mut configs = HashMap::from([
            ("broker-a".into(), config("broker-a", "region", 7, 2)),
            ("broker-b".into(), config("broker-b", "region", 7, 2)),
        ]);
        assert_eq!(
            TopicQueueMappingUtils::check_name_epoch_num_consistence(&topic, &configs).unwrap(),
            (7, 2)
        );

        for (epoch, count) in [(-1, 2), (7, -1)] {
            let invalid = HashMap::from([("broker-a".into(), config("broker-a", "region", epoch, count))]);
            let error = TopicQueueMappingUtils::check_name_epoch_num_consistence(&topic, &invalid).unwrap_err();
            assert_eq!(error.descriptor(), &rocketmq_error::ROUTE_TOPIC_INCONSISTENT);
        }

        for (scope, epoch, count) in [("other", 7, 2), ("region", 8, 2), ("region", 7, 3)] {
            configs.insert("broker-b".into(), config("broker-b", scope, epoch, count));
            let error = TopicQueueMappingUtils::check_name_epoch_num_consistence(&topic, &configs).unwrap_err();
            assert_eq!(error.descriptor(), &rocketmq_error::ROUTE_TOPIC_INCONSISTENT);
        }
    }

    #[test]
    fn check_name_epoch_num_consistence_rejects_empty_config_as_route_inconsistent() {
        let broker_config_map = HashMap::<CheetahString, TopicConfigAndQueueMapping>::new();

        let error = TopicQueueMappingUtils::check_name_epoch_num_consistence(
            &CheetahString::from_static_str("TopicA"),
            &broker_config_map,
        )
        .expect_err("empty static topic config map should be rejected");

        assert_eq!(error.descriptor(), &rocketmq_error::ROUTE_TOPIC_INCONSISTENT);
    }

    #[test]
    fn check_if_reuse_physical_queue_reports_duplicate_physical_queue_as_route_inconsistent() {
        let broker = CheetahString::from_static_str("broker-a");
        let topic = CheetahString::from_static_str("TopicA");
        let mapping_detail = TopicQueueMappingDetail {
            topic_queue_mapping_info: TopicQueueMappingInfo::new(topic.clone(), 2, broker.clone(), 1),
            hosted_queues: None,
        };
        let shared_physical_queue = LogicQueueMappingItem {
            bname: Some(broker.clone()),
            queue_id: 0,
            ..Default::default()
        };
        let mapping_ones = vec![
            TopicQueueMappingOne::new(
                mapping_detail.clone(),
                topic.to_string(),
                broker.to_string(),
                0,
                vec![shared_physical_queue.clone()],
            ),
            TopicQueueMappingOne::new(
                mapping_detail,
                topic.to_string(),
                broker.to_string(),
                1,
                vec![shared_physical_queue],
            ),
        ];

        let error = TopicQueueMappingUtils::check_if_reuse_physical_queue(&mapping_ones)
            .expect_err("duplicate physical queue should be rejected");

        assert_eq!(error.descriptor(), &rocketmq_error::ROUTE_TOPIC_INCONSISTENT);
    }

    #[test]
    fn write_to_temp_reports_missing_temp_dir_as_config_missing() {
        struct EnvVarGuard {
            key: &'static str,
            original: Option<std::ffi::OsString>,
        }

        impl EnvVarGuard {
            fn remove(key: &'static str) -> Self {
                let original = std::env::var_os(key);
                // SAFETY: ENV_LOCK serializes every environment mutation in
                // this module, and the guard restores the original value
                // before the lock is released.
                unsafe {
                    std::env::remove_var(key);
                }
                Self { key, original }
            }
        }

        impl Drop for EnvVarGuard {
            fn drop(&mut self) {
                // SAFETY: ENV_LOCK is held by the `_lock` guard in the
                // enclosing test for the whole time this guard is alive.
                unsafe {
                    match &self.original {
                        Some(value) => std::env::set_var(self.key, value),
                        None => std::env::remove_var(self.key),
                    }
                }
            }
        }

        let _lock = ENV_LOCK.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        let _guard = EnvVarGuard::remove("java.io.tmpdir");

        let error = TopicQueueMappingUtils::write_to_temp(&TopicRemappingDetailWrapper::empty(), false)
            .expect_err("missing temp directory property should be rejected");

        assert_eq!(error.descriptor(), &rocketmq_error::CORE_CONFIGURATION_MISSING);
    }

    #[test]
    fn get_leader_broker_reports_missing_broker_as_route_inconsistent() {
        let items = vec![LogicQueueMappingItem {
            gen: 0,
            logic_offset: 0,
            start_offset: 0,
            end_offset: -1,
            queue_id: 0,
            bname: None,
            ..Default::default()
        }];

        let error = TopicQueueMappingUtils::get_leader_broker(&items)
            .expect_err("leader item without broker should be rejected");

        assert_eq!(error.descriptor(), &rocketmq_error::ROUTE_TOPIC_INCONSISTENT);
    }

    #[test]
    fn check_if_leader_requires_last_item_broker_to_match_detail_broker() {
        let broker_a = CheetahString::from_static_str("broker-a");
        let broker_b = CheetahString::from_static_str("broker-b");
        let detail = TopicQueueMappingDetail {
            topic_queue_mapping_info: TopicQueueMappingInfo {
                bname: Some(broker_a.clone()),
                ..Default::default()
            },
            hosted_queues: None,
        };
        let leader_items = vec![LogicQueueMappingItem {
            bname: Some(broker_a),
            ..Default::default()
        }];
        let follower_items = vec![LogicQueueMappingItem {
            bname: Some(broker_b),
            ..Default::default()
        }];

        assert!(TopicQueueMappingUtils::check_if_leader(&leader_items, &detail));
        assert!(!TopicQueueMappingUtils::check_if_leader(&follower_items, &detail));
        assert!(!TopicQueueMappingUtils::check_if_leader(&[], &detail));
    }

    #[test]
    fn find_next_returns_none_without_current_item() {
        let items = vec![LogicQueueMappingItem {
            gen: 1,
            ..Default::default()
        }];

        assert!(TopicQueueMappingUtils::find_next(&items, None, true).is_none());
    }

    fn item(gen: i32, logic_offset: i64) -> LogicQueueMappingItem {
        LogicQueueMappingItem {
            gen,
            logic_offset,
            ..Default::default()
        }
    }

    #[test]
    fn find_next_returns_following_item_and_none_after_last() {
        let items = vec![item(0, 0), item(1, 10), item(2, -1)];

        assert_eq!(
            TopicQueueMappingUtils::find_next(&items, Some(&items[0]), true),
            Some(&items[1])
        );
        assert!(TopicQueueMappingUtils::find_next(&items, Some(&items[2]), true).is_none());
        assert!(TopicQueueMappingUtils::find_next(&items, Some(&items[1]), true).is_none());
        assert_eq!(
            TopicQueueMappingUtils::find_next(&items, Some(&items[1]), false),
            Some(&items[2])
        );
    }

    #[test]
    fn find_logic_queue_mapping_item_scans_from_end_for_covering_item() {
        let items = vec![item(0, 0), item(1, 100), item(2, -1)];

        assert_eq!(
            TopicQueueMappingUtils::find_logic_queue_mapping_item(&items, 150, true),
            Some(&items[1])
        );
        assert_eq!(
            TopicQueueMappingUtils::find_logic_queue_mapping_item(&items, 100, true),
            Some(&items[1])
        );
        assert_eq!(
            TopicQueueMappingUtils::find_logic_queue_mapping_item(&items, 99, true),
            Some(&items[0])
        );
        assert_eq!(
            TopicQueueMappingUtils::find_logic_queue_mapping_item(&items, 150, false),
            Some(&items[2])
        );
    }

    #[test]
    fn find_logic_queue_mapping_item_falls_back_to_first_non_negative_item() {
        let items = vec![item(0, -1), item(1, 10), item(2, 20)];

        assert_eq!(
            TopicQueueMappingUtils::find_logic_queue_mapping_item(&items, 5, true),
            Some(&items[1])
        );
        assert!(TopicQueueMappingUtils::find_logic_queue_mapping_item(&items[..1], 5, true).is_none());
    }

    #[test]
    fn find_logic_queue_mapping_item_returns_none_for_empty_items() {
        assert!(TopicQueueMappingUtils::find_logic_queue_mapping_item(&[], 0, true).is_none());
        assert!(TopicQueueMappingUtils::find_logic_queue_mapping_item(&[], 0, false).is_none());
    }

    #[test]
    fn get_leader_item_returns_last_item_and_rejects_empty_items() {
        let items = vec![item(0, 0), item(1, 10)];

        let leader = TopicQueueMappingUtils::get_leader_item(&items).expect("non-empty items have a leader");
        assert_eq!(leader, items[1]);

        let error = TopicQueueMappingUtils::get_leader_item(&[]).expect_err("empty items should be rejected");
        assert_eq!(error.descriptor(), &rocketmq_error::ROUTE_TOPIC_INCONSISTENT);
    }

    #[test]
    fn check_leader_in_target_brokers_requires_every_leader_broker_in_targets() {
        let mapping_one = |bname: &str| {
            TopicQueueMappingOne::new(
                TopicQueueMappingDetail {
                    topic_queue_mapping_info: TopicQueueMappingInfo::default(),
                    hosted_queues: None,
                },
                "TopicA".to_string(),
                bname.to_string(),
                0,
                vec![],
            )
        };
        let mapping_ones = vec![mapping_one("broker-a"), mapping_one("broker-b")];
        let broker_a = CheetahString::from_static_str("broker-a");
        let broker_b = CheetahString::from_static_str("broker-b");

        let complete = HashSet::from([broker_a.clone(), broker_b]);
        assert!(TopicQueueMappingUtils::check_leader_in_target_brokers(&mapping_ones, &complete).is_ok());

        let missing_b = HashSet::from([broker_a]);
        let error = TopicQueueMappingUtils::check_leader_in_target_brokers(&mapping_ones, &missing_b)
            .expect_err("leader broker outside target brokers should be rejected");
        assert_eq!(error.descriptor(), &rocketmq_error::ROUTE_TOPIC_INCONSISTENT);
        // Canonical rendering discards the free-form reason ("The leader broker is not in target
        // brokers"): the rejected leader broker only surfaces through the mapping scope the helper
        // attaches to the inconsistency.
        assert_eq!(
            error
                .diagnostic_view()
                .expect("valid diagnostic error context")
                .fields()
                .find(|field| field.name() == fields::TOPIC.schema().name())
                .map(|field| field.value()),
            Some(ViewValueRef::Text("static_topic_mapping"))
        );
    }

    #[test]
    fn get_mock_broker_name_prefixes_scope() {
        let prefix = mix_all::LOGICAL_QUEUE_MOCK_BROKER_PREFIX;

        assert_eq!(
            TopicQueueMappingUtils::get_mock_broker_name("scope-a").as_str(),
            format!("{prefix}scope-a")
        );
        assert_eq!(
            TopicQueueMappingUtils::get_mock_broker_name(mix_all::METADATA_SCOPE_GLOBAL).as_str(),
            format!("{prefix}{}", &mix_all::METADATA_SCOPE_GLOBAL[2..])
        );
    }

    #[test]
    #[should_panic(expected = "Scope cannot be null")]
    fn get_mock_broker_name_panics_on_empty_scope() {
        TopicQueueMappingUtils::get_mock_broker_name("");
    }

    #[test]
    fn block_seq_round_up_rounds_by_half_block() {
        for (offset, expected) in [(0, 8), (1, 8), (4, 16), (8, 16), (11, 16), (12, 24)] {
            assert_eq!(
                TopicQueueMappingUtils::block_seq_round_up(offset, 8),
                expected,
                "offset {offset}"
            );
        }
    }
}
