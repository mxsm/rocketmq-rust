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

use std::sync::LazyLock;

use bytes::Bytes;
use cheetah_string::CheetahString;
use rocketmq_model::common::message::message_single::Message;
use rocketmq_model::common::message::MessageConst;
use rocketmq_model::common::mix_all;

use crate::common::client_error_code::ClientErrorCode;

// Cached static strings to avoid repeated allocations
static PROPERTY_CLUSTER: LazyLock<CheetahString> =
    LazyLock::new(|| CheetahString::from_static_str(MessageConst::PROPERTY_CLUSTER));
static PROPERTY_MESSAGE_TYPE: LazyLock<CheetahString> =
    LazyLock::new(|| CheetahString::from_static_str(MessageConst::PROPERTY_MESSAGE_TYPE));
static REPLY_MESSAGE_FLAG: LazyLock<CheetahString> =
    LazyLock::new(|| CheetahString::from_static_str(mix_all::REPLY_MESSAGE_FLAG));
static PROPERTY_MESSAGE_REPLY_TO_CLIENT: LazyLock<CheetahString> =
    LazyLock::new(|| CheetahString::from_static_str(MessageConst::PROPERTY_MESSAGE_REPLY_TO_CLIENT));
static PROPERTY_CORRELATION_ID: LazyLock<CheetahString> =
    LazyLock::new(|| CheetahString::from_static_str(MessageConst::PROPERTY_CORRELATION_ID));
static PROPERTY_MESSAGE_TTL: LazyLock<CheetahString> =
    LazyLock::new(|| CheetahString::from_static_str(MessageConst::PROPERTY_MESSAGE_TTL));

pub struct MessageUtil;

impl MessageUtil {
    pub fn create_reply_message(request_message: &Message, body: &[u8]) -> crate::ClientResult<Message> {
        Self::reply_message(body, |key| request_message.property(key))
    }

    /// Creates a reply using the received message's cluster, correlation and expiry fields.
    ///
    /// # Errors
    ///
    /// Returns the reply-creation error when the request has no cluster property.
    pub fn create_reply_message_from_stored(
        request: &rocketmq_model::message::StoredMessage,
        body: &[u8],
    ) -> crate::ClientResult<Message> {
        Self::reply_message(body, |key| request.properties.get(key.as_str()))
    }

    fn reply_message<'a>(
        body: &[u8],
        property: impl Fn(&CheetahString) -> Option<&'a str>,
    ) -> crate::ClientResult<Message> {
        // Early return: check required cluster property
        let Some(cluster) = property(&PROPERTY_CLUSTER) else {
            return Err(mq_client_err!(
                ClientErrorCode::CREATE_REPLY_MESSAGE_EXCEPTION,
                format!(
                    "create reply message fail, requestMessage error, property[{}] is null.",
                    MessageConst::PROPERTY_CLUSTER
                )
            ));
        };

        let mut reply_message = Message::default();
        reply_message.set_body(Some(Bytes::copy_from_slice(body)));

        let reply_topic = mix_all::get_reply_topic(cluster);
        reply_message.set_topic(CheetahString::from_string(reply_topic));

        // Set message type using cached static string
        reply_message
            .put_property(PROPERTY_MESSAGE_TYPE.as_str(), REPLY_MESSAGE_FLAG.as_str())
            .map_err(crate::base::validators::Validators::invalid_properties)?;

        // Copy optional properties if present
        if let Some(reply_to) = property(&PROPERTY_MESSAGE_REPLY_TO_CLIENT) {
            reply_message
                .put_property(PROPERTY_MESSAGE_REPLY_TO_CLIENT.as_str(), reply_to)
                .map_err(crate::base::validators::Validators::invalid_properties)?;
        }

        if let Some(correlation_id) = property(&PROPERTY_CORRELATION_ID) {
            reply_message
                .put_property(PROPERTY_CORRELATION_ID.as_str(), correlation_id)
                .map_err(crate::base::validators::Validators::invalid_properties)?;
        }

        if let Some(ttl) = property(&PROPERTY_MESSAGE_TTL) {
            reply_message
                .put_property(PROPERTY_MESSAGE_TTL.as_str(), ttl)
                .map_err(crate::base::validators::Validators::invalid_properties)?;
        }

        Ok(reply_message)
    }

    pub fn get_reply_to_client(reply_message: &Message) -> Option<CheetahString> {
        reply_message
            .property(&PROPERTY_MESSAGE_REPLY_TO_CLIENT)
            .map(CheetahString::from_slice)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::error_assertions::client_exception;
    use rocketmq_model::common::message::message_accessor::MessageAccessor;

    #[test]
    fn create_reply_message_uses_java_reply_topic_and_copies_request_properties() {
        let mut request = Message::default();
        MessageAccessor::put_property(
            &mut request,
            PROPERTY_CLUSTER.clone(),
            CheetahString::from_static_str("ClusterA"),
        )
        .unwrap();
        MessageAccessor::put_property(
            &mut request,
            PROPERTY_MESSAGE_REPLY_TO_CLIENT.clone(),
            CheetahString::from_static_str("client-1"),
        )
        .unwrap();
        MessageAccessor::put_property(
            &mut request,
            PROPERTY_CORRELATION_ID.clone(),
            CheetahString::from_static_str("corr-1"),
        )
        .unwrap();
        MessageAccessor::put_property(
            &mut request,
            PROPERTY_MESSAGE_TTL.clone(),
            CheetahString::from_static_str("3000"),
        )
        .unwrap();

        let reply =
            MessageUtil::create_reply_message(&request, b"reply-body").expect("reply message should be created");

        assert_eq!(reply.topic().as_str(), "ClusterA_REPLY_TOPIC");
        assert_eq!(
            reply.body().as_ref().map(|body| body.as_ref()),
            Some(b"reply-body".as_slice())
        );
        assert_eq!(
            reply.property(&PROPERTY_MESSAGE_TYPE),
            Some(mix_all::REPLY_MESSAGE_FLAG)
        );
        assert_eq!(reply.property(&PROPERTY_MESSAGE_REPLY_TO_CLIENT), Some("client-1"));
        assert_eq!(reply.property(&PROPERTY_CORRELATION_ID), Some("corr-1"));
        assert_eq!(reply.property(&PROPERTY_MESSAGE_TTL), Some("3000"));
    }

    #[test]
    fn create_reply_message_requires_cluster_property_like_java() {
        let request = Message::default();

        let error =
            MessageUtil::create_reply_message(&request, b"reply-body").expect_err("missing cluster should fail");

        let exception = client_exception(&error);
        assert_eq!(
            exception.response_code(),
            ClientErrorCode::CREATE_REPLY_MESSAGE_EXCEPTION
        );
        assert!(exception.to_string().contains(MessageConst::PROPERTY_CLUSTER));
    }

    fn request_with_cluster_only() -> Message {
        let mut request = Message::default();
        MessageAccessor::put_property(
            &mut request,
            PROPERTY_CLUSTER.clone(),
            CheetahString::from_static_str("ClusterA"),
        )
        .unwrap();
        request
    }

    #[test]
    fn create_reply_message_with_only_cluster_leaves_optional_properties_absent() {
        let request = request_with_cluster_only();

        let reply = MessageUtil::create_reply_message(&request, b"body").expect("reply should be created");

        assert_eq!(reply.property(&PROPERTY_MESSAGE_REPLY_TO_CLIENT), None);
        assert_eq!(reply.property(&PROPERTY_CORRELATION_ID), None);
        assert_eq!(reply.property(&PROPERTY_MESSAGE_TTL), None);
        assert_eq!(MessageUtil::get_reply_to_client(&reply), None);
    }

    #[test]
    fn create_reply_message_copies_each_optional_property_independently() {
        let mut reply_to_only = request_with_cluster_only();
        MessageAccessor::put_property(
            &mut reply_to_only,
            PROPERTY_MESSAGE_REPLY_TO_CLIENT.clone(),
            CheetahString::from_static_str("client-1"),
        )
        .unwrap();
        let reply = MessageUtil::create_reply_message(&reply_to_only, b"body").expect("reply should be created");
        assert_eq!(
            MessageUtil::get_reply_to_client(&reply),
            Some(CheetahString::from_static_str("client-1"))
        );
        assert_eq!(reply.property(&PROPERTY_CORRELATION_ID), None);
        assert_eq!(reply.property(&PROPERTY_MESSAGE_TTL), None);

        let mut correlation_only = request_with_cluster_only();
        MessageAccessor::put_property(
            &mut correlation_only,
            PROPERTY_CORRELATION_ID.clone(),
            CheetahString::from_static_str("corr-1"),
        )
        .unwrap();
        let reply = MessageUtil::create_reply_message(&correlation_only, b"body").expect("reply should be created");
        assert_eq!(MessageUtil::get_reply_to_client(&reply), None);
        assert_eq!(reply.property(&PROPERTY_CORRELATION_ID), Some("corr-1"));
        assert_eq!(reply.property(&PROPERTY_MESSAGE_TTL), None);

        let mut ttl_only = request_with_cluster_only();
        MessageAccessor::put_property(
            &mut ttl_only,
            PROPERTY_MESSAGE_TTL.clone(),
            CheetahString::from_static_str("5000"),
        )
        .unwrap();
        let reply = MessageUtil::create_reply_message(&ttl_only, b"body").expect("reply should be created");
        assert_eq!(MessageUtil::get_reply_to_client(&reply), None);
        assert_eq!(reply.property(&PROPERTY_CORRELATION_ID), None);
        assert_eq!(reply.property(&PROPERTY_MESSAGE_TTL), Some("5000"));
    }

    #[test]
    fn create_reply_message_uses_supplied_body_and_ignores_unrelated_request_properties() {
        let mut request = request_with_cluster_only();
        request.set_body(Some(Bytes::copy_from_slice(b"request-body")));
        MessageAccessor::put_property(
            &mut request,
            CheetahString::from_static_str("customKey"),
            CheetahString::from_static_str("customValue"),
        )
        .unwrap();

        let reply = MessageUtil::create_reply_message(&request, b"reply-body-supplied")
            .expect("reply message should be created");

        assert_eq!(
            reply.body().as_ref().map(|body| body.as_ref()),
            Some(b"reply-body-supplied".as_slice())
        );
        assert_eq!(reply.property(&CheetahString::from_static_str("customKey")), None);
    }

    #[test]
    fn create_reply_message_copies_body_independently_of_caller_buffer_and_supports_empty_body() {
        let request = request_with_cluster_only();

        let mut buffer = vec![1u8, 2, 3];
        let reply = MessageUtil::create_reply_message(&request, &buffer).expect("reply should be created");
        buffer[0] = 99;
        buffer.push(4);
        assert_eq!(
            reply.body().as_ref().map(|body| body.as_ref()),
            Some([1u8, 2, 3].as_slice())
        );

        let empty_reply = MessageUtil::create_reply_message(&request, &[]).expect("empty body reply should be created");
        assert_eq!(
            empty_reply.body().as_ref().map(|body| body.as_ref()),
            Some([].as_slice())
        );
    }
}
