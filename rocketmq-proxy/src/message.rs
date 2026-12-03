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

use rocketmq_model::common::message::message_single::Message;
use rocketmq_model::message::{Properties, PropertyError, StoreMeta, StoredMessage, SysFlag};
use rocketmq_proxy_core::ProxyMessage;
use rocketmq_proxy_core::ProxyMessageExt;

pub(crate) fn message_to_core(message: &Message) -> ProxyMessage {
    let mut core = ProxyMessage::default();
    core.set_topic(message.topic().clone());
    core.set_body_bytes(message.body());
    core.set_flag(message.flag());
    core.set_properties(message.properties().as_map().clone());
    core.set_transaction_id(message.transaction_id());
    core
}

pub(crate) fn stored_from_core(message: &ProxyMessageExt) -> Result<StoredMessage, PropertyError> {
    let mut properties = Properties::new();
    for (key, value) in message.properties() {
        properties.set(key, value)?;
    }
    Ok(StoredMessage {
        topic: message.topic().clone(),
        body: message.body_bytes().cloned(),
        properties,
        meta: StoreMeta {
            queue_id: message.queue_id,
            store_size: message.store_size,
            queue_offset: message.queue_offset,
            sys_flag: SysFlag::from_bits(message.sys_flag),
            born_timestamp: message.born_timestamp,
            born_host: message.born_host.into(),
            store_timestamp: message.store_timestamp,
            store_host: message.store_host.into(),
            commit_log_offset: message.commit_log_offset,
            body_crc: message.body_crc,
            reconsume_times: message.reconsume_times,
            prepared_transaction_offset: message.prepared_transaction_offset,
            flag: message.flag(),
        },
    })
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use bytes::Bytes;
    use cheetah_string::CheetahString;
    use rocketmq_model::common::message::message_single::Message;

    use rocketmq_proxy_core::ProxyMessageExt;

    use super::message_to_core;
    use super::stored_from_core;

    #[test]
    fn remoting_projection_keeps_message_fields_and_shares_body_and_topic() {
        let topic = CheetahString::from("a-topic-longer-than-twenty-three-bytes");
        let unique_key = CheetahString::from("0A0B0C0D1F2E3D4C5B6A00001234ABCD");
        let mut message = Message::default();
        message.set_topic(topic.clone());
        message.set_flag(7);
        message.set_body(Some(Bytes::from_static(b"body")));
        message.set_properties(HashMap::from([
            (CheetahString::from_static_str("UNIQ_KEY"), unique_key.clone()),
            (CheetahString::from_static_str("TAGS"), CheetahString::from("TagA")),
        ]));
        *message.transaction_id_mut() = Some(CheetahString::from("transaction-1"));

        let core = message_to_core(&message);
        assert_eq!(core.transaction_id(), Some("transaction-1"));
        assert_eq!(core.properties()["UNIQ_KEY"].as_ptr(), unique_key.as_ptr());
        let proxy = ProxyMessageExt {
            message: core,
            queue_offset: 21,
            commit_log_offset: 198,
            ..Default::default()
        };
        let stored = stored_from_core(&proxy).unwrap();
        assert_eq!(stored.topic.as_ptr(), topic.as_ptr());
        assert_eq!(stored.meta.flag, 7);
        assert_eq!(stored.body.as_deref(), Some(&b"body"[..]));
        assert_eq!(
            stored.body.as_ref().unwrap().as_ptr(),
            proxy.body_bytes().unwrap().as_ptr()
        );
        assert_eq!(stored.properties.get("UNIQ_KEY"), Some(unique_key.as_str()));
        assert_eq!(stored.meta.queue_offset, 21);
        assert_eq!(stored.meta.commit_log_offset, 198);
    }
}
