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

use cheetah_string::CheetahString;
use rocketmq_model::common::filter::expression_type::ExpressionType;
use rocketmq_protocol::message::frame::frame_properties;
use rocketmq_protocol::protocol::heartbeat::subscription_data::SubscriptionData;
use rocketmq_store::CqExtUnit;
use rocketmq_store::MessageFilter;

use crate::filter::consumer_filter_data::ConsumerFilterData;
use crate::filter::manager::consumer_filter_manager::ConsumerFilterManager;
use crate::filter::message_evaluation_context::MessageEvaluationContext;

pub struct ExpressionMessageFilter {
    subscription_data: Option<SubscriptionData>,
    consumer_filter_data: Option<ConsumerFilterData>,
    consumer_filter_manager: Arc<ConsumerFilterManager>,
    bloom_data_valid: bool,
}

impl ExpressionMessageFilter {
    pub fn new(
        subscription_data: Option<SubscriptionData>,
        consumer_filter_data: Option<ConsumerFilterData>,
        consumer_filter_manager: Arc<ConsumerFilterManager>,
    ) -> Self {
        let bloom_data_valid = match consumer_filter_data {
            None => false,
            Some(ref filter) => match consumer_filter_manager.bloom_filter() {
                None => false,
                Some(bloom_filter) => bloom_filter.is_valid(filter.bloom_filter_data()),
            },
        };

        ExpressionMessageFilter {
            subscription_data,
            consumer_filter_data,
            consumer_filter_manager,
            bloom_data_valid,
        }
    }
}

#[allow(unused_variables)]
impl MessageFilter for ExpressionMessageFilter {
    fn requires_commit_log_payload(&self) -> bool {
        let Some(subscription_data) = self.subscription_data.as_ref() else {
            return false;
        };
        if subscription_data.class_filter_mode
            || ExpressionType::is_tag_type(Some(subscription_data.expression_type.as_str()))
        {
            return false;
        }
        self.consumer_filter_data.as_ref().is_some_and(|filter| {
            filter.expression().is_some()
                && filter.expression_type().is_some()
                && filter.compiled_expression().is_some()
        })
    }

    fn is_matched_by_consume_queue(&self, tags_code: Option<i64>, cq_ext_unit: Option<&CqExtUnit>) -> bool {
        if self.subscription_data.is_none() {
            return true;
        }
        let subscription_data = self.subscription_data.as_ref().unwrap();
        if subscription_data.class_filter_mode {
            return true;
        }
        if ExpressionType::is_tag_type(Some(subscription_data.expression_type.as_str())) {
            if tags_code.is_none() {
                return true;
            }
            if subscription_data.sub_string.as_str() == SubscriptionData::SUB_ALL {
                return true;
            }
            subscription_data.code_set.contains(&(tags_code.unwrap() as i32))
        } else {
            let Some(filter_data) = self.consumer_filter_data.as_ref() else {
                return true;
            };

            if filter_data.expression().is_none()
                || filter_data.expression_type().is_none()
                || filter_data.compiled_expression().is_none()
                || filter_data.bloom_filter_data().is_none()
            {
                return true;
            }

            let Some(cq_ext_unit) = cq_ext_unit else {
                return true;
            };

            if !filter_data.is_msg_in_live(cq_ext_unit.msg_store_time() as u64) {
                return true;
            }

            let Some(filter_bit_map) = cq_ext_unit.filter_bit_map() else {
                return true;
            };

            if !self.bloom_data_valid
                || filter_bit_map.len() * u8::BITS as usize
                    != filter_data.bloom_filter_data().unwrap().bit_num() as usize
            {
                return true;
            }

            self.consumer_filter_manager
                .bloom_filter()
                .and_then(|bloom_filter| {
                    bloom_filter
                        .is_hit_bytes(filter_data.bloom_filter_data().unwrap(), filter_bit_map)
                        .ok()
                })
                .unwrap_or(true)
        }
    }

    fn is_matched_by_commit_log(
        &self,
        msg_buffer: Option<&[u8]>,
        properties: Option<&HashMap<CheetahString, CheetahString>>,
    ) -> bool {
        if self.subscription_data.is_none() {
            return true;
        }
        let subscription_data = self.subscription_data.as_ref().unwrap();
        if subscription_data.class_filter_mode {
            return true;
        }
        if ExpressionType::is_tag_type(Some(subscription_data.expression_type.as_str())) {
            return true;
        }
        if self.consumer_filter_data.is_none() {
            return true;
        }
        let real_filter_data = self.consumer_filter_data.as_ref().unwrap();
        if real_filter_data.expression().is_none()
            || real_filter_data.expression_type().is_none()
            || real_filter_data.compiled_expression().is_none()
        {
            return true;
        }

        let context = match properties {
            Some(map) => MessageEvaluationContext::new(Some(map)),
            None => MessageEvaluationContext::from_wire(msg_buffer.and_then(|bytes| frame_properties(bytes).ok())),
        };
        if let Some(filter) = real_filter_data.compiled_expression() {
            match filter.evaluate(&context) {
                Ok(rocketmq_filter::expression::Value::Boolean(b)) => b,
                Ok(_) => false, // Non-boolean values are treated as false
                Err(_) => false,
            }
        } else {
            true
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::collections::HashSet;
    use std::path::Path;
    use std::sync::Arc;

    use super::*;
    use crate::config::broker_config::BrokerConfig;
    use bytes::Bytes;
    use cheetah_string::CheetahString;
    use dashmap::DashMap;
    use rocketmq_model::common::config::TopicConfig;
    use rocketmq_protocol::protocol::filter::filter_api::FilterAPI;
    use rocketmq_store::append::AppendMessage;
    use rocketmq_store::BrokerReadStore;
    use rocketmq_store::BrokerReplicationStore;
    use rocketmq_store::BrokerStorePort;
    use rocketmq_store::BrokerWriteStore;
    use rocketmq_store::GetMessageStatus;
    use rocketmq_store::LocalFileMessageStore;
    use rocketmq_store::MessageFilter;
    use rocketmq_store::MessageStoreConfig;
    use rocketmq_store::PutMessageStatus;

    fn new_manager() -> ConsumerFilterManager {
        ConsumerFilterManager::new(
            Arc::new(BrokerConfig::default()),
            Arc::new(MessageStoreConfig::default()),
        )
        .unwrap()
    }

    fn sql_subscription(topic: &str, expression: &str) -> SubscriptionData {
        SubscriptionData {
            topic: CheetahString::from_slice(topic),
            sub_string: CheetahString::from_slice(expression),
            expression_type: CheetahString::from_static_str(ExpressionType::SQL92),
            sub_version: 11,
            ..Default::default()
        }
    }

    fn new_store(temp_root: &Path, topic: &CheetahString) -> LocalFileMessageStore {
        let topic_table: Arc<DashMap<CheetahString, Arc<TopicConfig>>> = Arc::new(DashMap::new());
        topic_table.insert(topic.clone(), Arc::new(TopicConfig::with_queues(topic.as_str(), 1, 1)));

        let mut store = LocalFileMessageStore::new(
            Arc::new(MessageStoreConfig {
                store_path_root_dir: temp_root.to_string_lossy().to_string().into(),
                read_uncommitted: true,
                mapped_file_size_commit_log: 4096,
                mapped_file_size_consume_queue: 200,
                timer_wheel_enable: false,
                enable_async_reput: false,
                ..MessageStoreConfig::default()
            }),
            rocketmq_store::MicroBatchPolicy::disabled(1).expect("valid test policy"),
            Arc::new(rocketmq_store::StoreRuntimeConfig::default()),
            topic_table,
            None,
            false,
            crate::test_service_context("message-store"),
        )
        .expect("create expression-filter test Store")
        .expect("test Timer Store configuration is valid");
        store
            .wire_owned_root_dependencies()
            .expect("expression filter tests should wire owned Store capabilities");
        store
    }

    fn build_tagged_message(topic: &CheetahString, tag: &str, body: &'static [u8]) -> AppendMessage {
        let mut msg = crate::test_support::append_message(topic.clone(), Bytes::from_static(body));
        msg.message_mut().set_wait_store_msg_ok(false).unwrap();
        msg.message_mut().set_tags(tag).unwrap();
        msg
    }

    #[test]
    fn sql_consume_queue_path_checks_bloom_bitmap() {
        let manager = new_manager();
        let subscriptions = HashSet::from([sql_subscription("TopicTest", "color = 'blue'")]);
        manager.register("GroupTest", &subscriptions);

        let filter_data = manager
            .get_consumer_filter_data(
                &CheetahString::from_slice("TopicTest"),
                &CheetahString::from_slice("GroupTest"),
            )
            .unwrap();

        let mut bits =
            rocketmq_filter::utils::bits_array::BitsArray::create(manager.bloom_filter().unwrap().m() as usize);
        manager
            .bloom_filter()
            .unwrap()
            .hash_to(filter_data.bloom_filter_data().unwrap(), &mut bits)
            .unwrap();

        let cq_ext_unit = CqExtUnit::new(0, filter_data.born_time() as i64 + 1, Some(bits.bytes().to_vec()));
        let filter = ExpressionMessageFilter::new(
            Some(sql_subscription("TopicTest", "color = 'blue'")),
            Some(filter_data.clone()),
            Arc::new(manager.clone()),
        );

        assert!(filter.is_matched_by_consume_queue(None, Some(&cq_ext_unit)));

        let miss = CqExtUnit::new(0, filter_data.born_time() as i64 + 1, Some(vec![0; bits.byte_length()]));
        assert!(!filter.is_matched_by_consume_queue(None, Some(&miss)));
    }

    #[test]
    fn commit_log_uses_provided_properties_without_decoding_buffer() {
        let manager = new_manager();
        let filter_data = manager
            .resolve(
                CheetahString::from_slice("TopicTest"),
                CheetahString::from_slice("GroupTest"),
                Some(CheetahString::from_slice("color = 'blue'")),
                Some(CheetahString::from_static_str(ExpressionType::SQL92)),
                11,
            )
            .expect("resolved request-scoped filter data should exist");
        let filter = ExpressionMessageFilter::new(
            Some(sql_subscription("TopicTest", "color = 'blue'")),
            Some(filter_data),
            Arc::new(manager),
        );
        let properties = HashMap::from([(CheetahString::from_slice("color"), CheetahString::from_slice("blue"))]);

        assert!(filter.requires_commit_log_payload());
        assert!(filter.is_matched_by_commit_log(Some(&[]), Some(&properties)));
        let mut message = rocketmq_model::message::StoredMessage {
            topic: "TopicTest".into(),
            body: Some(Bytes::new()),
            properties: rocketmq_model::message::Properties::from_text(
                "ignored\u{2}color\u{1}red\u{2}empty\u{1}\u{2}color\u{1}blue".into(),
            )
            .unwrap(),
            ..Default::default()
        };
        let mut frame = bytes::BytesMut::new();
        rocketmq_protocol::message::frame::encode_frame(&message, &mut frame).unwrap();
        assert!(filter.is_matched_by_commit_log(Some(&frame), None));
        assert!(!filter.is_matched_by_commit_log(Some(&frame[..8]), None));
        message.properties.remove("color");
        frame.clear();
        rocketmq_protocol::message::frame::encode_frame(&message, &mut frame).unwrap();
        assert!(!filter.is_matched_by_commit_log(Some(&frame), None));
    }

    #[test]
    fn request_scoped_sql_filter_data_still_uses_consume_queue_bloom_filtering() {
        let manager = new_manager();
        let filter_data = manager
            .resolve(
                CheetahString::from_slice("TopicTest"),
                CheetahString::from_slice("GroupTest"),
                Some(CheetahString::from_slice("color = 'blue'")),
                Some(CheetahString::from_static_str(ExpressionType::SQL92)),
                11,
            )
            .expect("resolved request-scoped filter data should exist");

        let mut bits =
            rocketmq_filter::utils::bits_array::BitsArray::create(manager.bloom_filter().unwrap().m() as usize);
        manager
            .bloom_filter()
            .unwrap()
            .hash_to(filter_data.bloom_filter_data().unwrap(), &mut bits)
            .unwrap();

        let cq_ext_unit = CqExtUnit::new(0, filter_data.born_time() as i64 + 1, Some(bits.bytes().to_vec()));
        let filter = ExpressionMessageFilter::new(
            Some(sql_subscription("TopicTest", "color = 'blue'")),
            Some(filter_data.clone()),
            Arc::new(manager.clone()),
        );

        assert!(filter.is_matched_by_consume_queue(None, Some(&cq_ext_unit)));

        let miss = CqExtUnit::new(0, filter_data.born_time() as i64 + 1, Some(vec![0; bits.byte_length()]));
        assert!(!filter.is_matched_by_consume_queue(None, Some(&miss)));
    }

    #[tokio::test]
    async fn tag_filter_skips_non_matching_messages_in_store_read_path() {
        let topic = CheetahString::from_static_str("TopicTest");
        let group = CheetahString::from_static_str("GroupTest");
        let temp_root = tempfile::tempdir().expect("create temp test root");
        let subscription = FilterAPI::build_subscription_data(&topic, &CheetahString::from_static_str("blue"))
            .expect("tag subscription should build");
        let filter = ExpressionMessageFilter::new(Some(subscription), None, Arc::new(new_manager()));
        assert!(!filter.requires_commit_log_payload());

        let mut store = new_store(temp_root.path(), &topic);
        store.init().await.expect("init store");
        assert!(store.load().await, "load store");

        let first_put = store
            .append_message(build_tagged_message(&topic, "red", b"phase6-red"))
            .await;
        assert_eq!(first_put.put_message_status(), PutMessageStatus::PutOk);
        let second_put = store
            .append_message(build_tagged_message(&topic, "blue", b"phase6-blue"))
            .await;
        assert_eq!(second_put.put_message_status(), PutMessageStatus::PutOk);
        // Reput must return when the next CommitLog record is not complete yet.
        let partial_frame = [0, 0, 0, 16, 0, 0, 0, 0, 0, 0, 0, 0];
        let append_offset = store.get_commit_log().get_max_offset();
        assert!(store
            .append_to_commit_log(append_offset, &partial_frame, 0, partial_frame.len() as i32)
            .await
            .expect("append incomplete trailing record"));
        store.reput_once().await;

        let result = store
            .get_message(&group, &topic, 0, 0, 32, Some(Arc::new(filter)))
            .await
            .expect("get message result");

        assert_eq!(result.status(), Some(GetMessageStatus::Found));
        assert_eq!(result.message_count(), 1);
        assert_eq!(result.message_queue_offset(), &vec![1]);
        assert_eq!(result.next_begin_offset(), 2);

        drop(result);
        drop(store);
    }
}
