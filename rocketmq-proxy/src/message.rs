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

use bytes::Bytes;
use cheetah_string::CheetahString;
use rocketmq_model::common::message::MessageConst;
use rocketmq_model::message::{Properties, PropertyError};
use rocketmq_proxy_core::ProxyMessage;

pub(crate) fn remoting_message(
    topic: CheetahString,
    flag: i32,
    body: Bytes,
    properties: Properties,
    producer_group: &str,
) -> Result<ProxyMessage, PropertyError> {
    let mut message = ProxyMessage::new(topic, body);
    message.set_flag(flag);
    message.set_properties(properties);
    if message.property(MessageConst::PROPERTY_TRANSACTION_PREPARED) == Some("true") {
        message.put_property(MessageConst::PROPERTY_PRODUCER_GROUP, producer_group)?;
    }
    Ok(message)
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use cheetah_string::CheetahString;
    use rocketmq_model::message::Properties;

    use rocketmq_proxy_core::ProxyMessageExt;

    use super::remoting_message;

    #[test]
    fn remoting_projection_keeps_message_fields_and_shares_body_and_topic() {
        let topic = CheetahString::from("a-topic-longer-than-twenty-three-bytes");
        let unique_key = CheetahString::from("0A0B0C0D1F2E3D4C5B6A00001234ABCD");
        let properties =
            Properties::from_text(format!("UNIQ_KEY\x01{unique_key}\x02TRAN_MSG\x01true\x02").into()).unwrap();
        let core = remoting_message(topic.clone(), 7, Bytes::from_static(b"body"), properties, "producer-A").unwrap();
        assert_eq!(core.property("PGROUP"), Some("producer-A"));
        assert_eq!(core.property("UNIQ_KEY"), Some(unique_key.as_str()));
        let proxy = ProxyMessageExt {
            message: core,
            queue_offset: 21,
            commit_log_offset: 198,
            ..Default::default()
        };
        let body_ptr = proxy.body_bytes().unwrap().as_ptr();
        let stored = proxy.into_stored();
        assert_eq!(stored.topic.as_ptr(), topic.as_ptr());
        assert_eq!(stored.meta.flag, 7);
        assert_eq!(stored.body.as_deref(), Some(&b"body"[..]));
        assert_eq!(stored.body.as_ref().unwrap().as_ptr(), body_ptr);
        assert_eq!(stored.properties.get("UNIQ_KEY"), Some(unique_key.as_str()));
        assert_eq!(stored.meta.queue_offset, 21);
        assert_eq!(stored.meta.commit_log_offset, 198);
    }
}
