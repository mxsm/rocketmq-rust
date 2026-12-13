// Copyright 2026 The RocketMQ Rust Authors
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

//! Benchmark fixture for the per-message property work of the send processor.

use cheetah_string::CheetahString;
use rocketmq_model::common::message::message_client_id_setter::MessageClientIDSetter;
use rocketmq_model::common::message::message_single::Message;
use rocketmq_model::common::message::MessageConst;
use rocketmq_store::MessageStoreConfig;

use super::build_recall_handle;
use super::enrich_send_message_properties;
use super::should_create_uniq_key;
use super::SendMessagePolicy;
use crate::broker::broker_runtime_config_state::BrokerPermissionState;
use crate::config::broker_config::BrokerConfig;

/// Runs the Broker-owned property steps a single-message send takes, in the processor's order,
/// with the send policy of a default Broker.
#[doc(hidden)]
pub struct SendEnrichFixture {
    policy: SendMessagePolicy,
}

impl Default for SendEnrichFixture {
    fn default() -> Self {
        let broker_config = BrokerConfig::default();
        let policy = SendMessagePolicy::from_configs(
            &broker_config,
            &MessageStoreConfig::default(),
            ([127, 0, 0, 1], 10911).into(),
            BrokerPermissionState::new(broker_config.broker_permission),
        );
        Self { policy }
    }
}

impl SendEnrichFixture {
    /// A message as a Java or Rust producer sends it: client unique key, tags, keys and the
    /// wait-store flag.
    pub fn plain_message() -> Message {
        let mut message = Message::default();
        message.set_topic(CheetahString::from_static_str("BenchSendTopic"));
        message.set_body(Some(bytes::Bytes::from(vec![b'x'; 1024])));
        let properties = message.properties_mut();
        for (key, value) in [
            (
                MessageConst::PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX,
                "7F00000100002A9F0000000000000001",
            ),
            (MessageConst::PROPERTY_TAGS, "TagA"),
            (MessageConst::PROPERTY_KEYS, "order-1"),
            (MessageConst::PROPERTY_WAIT_STORE_MSG_OK, "true"),
        ] {
            properties
                .set(key, value)
                .expect("benchmark property names and values are valid");
        }
        message
    }

    /// [`Self::plain_message`] delivered after a 10 second timer delay.
    pub fn timer_message() -> Message {
        let mut message = Self::plain_message();
        message
            .properties_mut()
            .set(MessageConst::PROPERTY_TIMER_DELAY_SEC, "10")
            .expect("benchmark timer property is valid");
        message
    }

    /// Writes the Broker region and trace switch, the unique key when the client sent none and the
    /// cluster name, then reads the transaction id and builds the recall handle, as the processor
    /// does for one message. Returns the recall handle.
    ///
    /// # Panics
    ///
    /// Panics if a property cannot be written, which the processor would answer with
    /// `MESSAGE_ILLEGAL`.
    pub fn enrich(&self, message: &mut Message) -> Option<CheetahString> {
        let policy = &self.policy;
        let properties = message.properties_mut();
        enrich_send_message_properties(properties, policy.region_id.clone(), policy.trace_on)
            .expect("the region and trace switch are valid properties");
        if should_create_uniq_key(properties) {
            properties
                .set(
                    MessageConst::PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX,
                    MessageClientIDSetter::create_uniq_id_cheetah().as_str(),
                )
                .expect("a generated unique key is a valid property");
        }
        properties
            .set(MessageConst::PROPERTY_CLUSTER, &policy.broker_cluster_name)
            .expect("the cluster name is a valid property");
        std::hint::black_box(MessageClientIDSetter::get_uniq_id(message));
        build_recall_handle(
            message,
            policy.timer_route.max_delay_sec,
            policy.timer_precision_ms,
            &policy.broker_name,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn plain_messages_get_no_recall_handle_and_timer_messages_get_one() {
        let fixture = SendEnrichFixture::default();
        let mut plain = SendEnrichFixture::plain_message();
        assert_eq!(fixture.enrich(&mut plain), None);
        assert!(plain.property(MessageConst::PROPERTY_CLUSTER).is_some());
        assert!(plain.property(MessageConst::PROPERTY_MSG_REGION).is_some());

        let mut timer = SendEnrichFixture::timer_message();
        let handle = fixture.enrich(&mut timer).expect("a timer message has a recall handle");
        assert!(!handle.is_empty());
    }
}
