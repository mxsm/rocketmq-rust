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

//! Producer message content and checked construction.

mod builder;
mod flag;

pub use builder::MessageBuilder;
pub use flag::MessageFlag;

use std::collections::HashMap;
use std::fmt;
use std::fmt::Display;
use std::fmt::Formatter;

use bytes::Bytes;
use cheetah_string::CheetahString;

use crate::common::hasher::string_hasher::JavaStringHasher;
use crate::common::message::MessageConst;
use crate::message::Properties;
use crate::message::PropertyError;
use crate::message::SystemKey;

use crate::common::sys_flag::message_sys_flag::MessageSysFlag;
use crate::common::TopicFilterType;

/// A message as a producer builds it: topic, application flag, body and wire properties.
///
/// The properties are the only copy of the message's property text, so every setter that can
/// produce text the wire format cannot carry returns the error instead of storing it. A transaction
/// ID is not a field: [`Self::transaction_id`] derives it from the properties, as Java's producer
/// does after sending a half message.
#[derive(Clone, Default)]
pub struct Message {
    topic: CheetahString,
    flag: MessageFlag,
    body: Option<Bytes>,
    properties: Properties,
}

impl Message {
    fn from_builder(topic: CheetahString, body: Option<Bytes>, properties: Properties, flag: MessageFlag) -> Self {
        Self {
            topic,
            flag,
            body,
            properties,
        }
    }

    /// Creates a new message builder.
    ///
    /// This is the recommended way to create messages.
    ///
    /// # Examples
    ///
    /// ```
    /// use rocketmq_model::message::Message;
    ///
    /// let msg = Message::builder()
    ///     .topic("test-topic")
    ///     .body_slice(b"hello world")
    ///     .tags("important")
    ///     .build_unchecked();
    /// ```
    pub fn builder() -> MessageBuilder {
        MessageBuilder::new()
    }

    /// Sets the tags. An empty value removes them.
    ///
    /// # Errors
    ///
    /// Returns an error if the value contains a property separator or the properties would exceed
    /// 65,535 bytes. The message is unchanged on error.
    #[inline]
    pub fn set_tags(&mut self, tags: impl AsRef<str>) -> Result<(), PropertyError> {
        self.properties.set(SystemKey::Tags, tags.as_ref())
    }

    /// Sets the space-separated keys. An empty value removes them.
    ///
    /// # Errors
    ///
    /// Same as [`Self::set_tags`].
    #[inline]
    pub fn set_keys(&mut self, keys: impl AsRef<str>) -> Result<(), PropertyError> {
        self.properties.set(SystemKey::Keys, keys.as_ref())
    }

    #[inline]
    pub fn clear_property(&mut self, name: impl AsRef<str>) {
        self.properties.remove(name);
    }

    /// Replaces all properties with the entries of `properties`.
    ///
    /// # Errors
    ///
    /// Returns an error for an invalid name or value, or more than 65,535 encoded bytes. The
    /// message keeps its previous properties on error.
    #[inline]
    pub fn set_properties(&mut self, properties: HashMap<CheetahString, CheetahString>) -> Result<(), PropertyError> {
        self.properties = Properties::try_from_map(&properties)?;
        Ok(())
    }

    #[inline]
    pub fn get_property(&self, key: &CheetahString) -> Option<CheetahString> {
        self.properties.get(key).map(CheetahString::from_slice)
    }

    #[inline]
    pub fn body(&self) -> Option<Bytes> {
        self.body.clone()
    }

    #[inline]
    pub fn flag(&self) -> i32 {
        self.flag.bits()
    }

    #[inline]
    pub fn topic(&self) -> &CheetahString {
        &self.topic
    }

    #[inline]
    pub fn properties(&self) -> &Properties {
        &self.properties
    }

    /// Returns the ID the local transaction listener sees: the producer's `UNIQ_KEY` once the
    /// message is a prepared transaction message.
    #[inline]
    pub fn transaction_id(&self) -> Option<&str> {
        self.properties.prepared_transaction_id()
    }

    #[inline]
    pub fn get_tags(&self) -> Option<CheetahString> {
        self.properties.tags().map(CheetahString::from_slice)
    }

    #[inline]
    pub fn is_wait_store_msg_ok(&self) -> bool {
        self.properties.wait_store_msg_ok()
    }

    #[inline]
    pub fn delay_time_level(&self) -> i32 {
        self.properties.delay_level().unwrap_or(0)
    }

    /// Sets the delay level.
    ///
    /// # Errors
    ///
    /// Returns `TooLong` if the properties would exceed 65,535 bytes.
    #[inline]
    pub fn set_delay_time_level(&mut self, level: i32) -> Result<(), PropertyError> {
        self.properties
            .set(SystemKey::DelayTimeLevel, itoa::Buffer::new().format(level))
    }

    #[inline]
    pub fn get_user_property(&self, name: impl AsRef<str>) -> Option<CheetahString> {
        self.properties.get(name).map(CheetahString::from_slice)
    }

    /// Sets the instance ID. An empty value removes it.
    ///
    /// # Errors
    ///
    /// Same as [`Self::set_tags`].
    #[inline]
    pub fn set_instance_id(&mut self, instance_id: impl AsRef<str>) -> Result<(), PropertyError> {
        self.properties.set(SystemKey::InstanceId, instance_id.as_ref())
    }

    // ===== New Rust-idiomatic API methods =====

    /// Returns the message body as a byte slice (borrows).
    ///
    /// This is the recommended way to access the message body.
    #[inline]
    pub fn body_slice(&self) -> &[u8] {
        self.body.as_deref().unwrap_or_default()
    }

    /// Consumes the message and returns the body.
    #[inline]
    pub fn into_body(self) -> Option<Bytes> {
        self.body
    }

    /// Returns the message tags.
    #[inline]
    pub fn tags(&self) -> Option<&str> {
        self.properties.tags()
    }

    /// Returns the message keys as a vector.
    #[inline]
    pub fn keys(&self) -> Option<Vec<String>> {
        self.properties.keys()
    }

    /// Returns a property value by key.
    #[inline]
    pub fn property(&self, key: &str) -> Option<&str> {
        self.properties.get(key)
    }

    /// Returns the message flag as a type-safe MessageFlag.
    #[inline]
    pub fn message_flag(&self) -> MessageFlag {
        self.flag
    }

    /// Returns whether to wait for store confirmation.
    #[inline]
    pub fn wait_store_msg_ok(&self) -> bool {
        self.is_wait_store_msg_ok()
    }

    /// Returns the delay time level.
    #[inline]
    pub fn delay_level(&self) -> i32 {
        self.delay_time_level()
    }

    /// Returns the buyer ID.
    #[inline]
    pub fn buyer_id(&self) -> Option<&str> {
        self.properties.buyer_id()
    }

    /// Returns the message priority, or `-1` if not set or not parseable.
    #[inline]
    pub fn priority(&self) -> i32 {
        self.properties.priority()
    }

    /// Sets the message priority with Java-compatible non-negative validation.
    #[inline]
    pub fn try_set_priority(&mut self, priority: i32) -> rocketmq_error::Result<()> {
        if priority < 0 {
            return Err(crate::error::invalid_argument(
                "The priority must be greater than or equal to 0",
            ));
        }
        self.properties
            .set(SystemKey::Priority, itoa::Buffer::new().format(priority))
            .map_err(|error| crate::error::invalid_property(error.to_string()))
    }

    /// Returns the instance ID.
    #[inline]
    pub fn instance_id(&self) -> Option<&str> {
        self.properties.instance_id()
    }

    // ===== Internal accessors for other modules =====

    /// Returns a mutable reference to the topic (internal use only).
    #[doc(hidden)]
    #[inline]
    pub fn topic_mut(&mut self) -> &mut CheetahString {
        &mut self.topic
    }

    /// Returns a mutable reference to the flag (internal use only).
    #[doc(hidden)]
    #[inline]
    pub fn flag_mut(&mut self) -> &mut MessageFlag {
        &mut self.flag
    }

    /// Returns a mutable reference to properties (internal use only).
    #[doc(hidden)]
    #[inline]
    pub fn properties_mut(&mut self) -> &mut Properties {
        &mut self.properties
    }

    /// Sets the topic (internal use only).
    #[doc(hidden)]
    #[inline]
    pub fn set_topic(&mut self, topic: CheetahString) {
        self.topic = topic;
    }

    /// Sets the flag (internal use only).
    #[doc(hidden)]
    #[inline]
    pub fn set_flag(&mut self, flag: i32) {
        self.flag = MessageFlag::from_bits(flag);
    }

    /// Sets the body. The properties stop sharing the buffer they were decoded from, since a
    /// replaced body no longer keeps it alive.
    #[doc(hidden)]
    #[inline]
    pub fn set_body(&mut self, body: impl Into<Option<Bytes>>) {
        self.properties.detach();
        self.body = body.into();
    }

    /// Takes the body, leaving none. The properties stop sharing their decoded buffer.
    #[doc(hidden)]
    #[inline]
    pub fn take_body(&mut self) -> Option<Bytes> {
        self.properties.detach();
        self.body.take()
    }
}

impl fmt::Debug for Message {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("Message")
            .field("topic", &self.topic)
            .field("flag", &self.flag.bits())
            .field("body_len", &self.body_slice().len())
            .field("property_count", &self.properties.len())
            .field("transaction_id_present", &self.transaction_id().is_some())
            .finish()
    }
}

impl Display for Message {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "Message{{topic='{}', flag={}, bodyLen={}, propertyCount={}, transactionIdPresent={}}}",
            self.topic,
            self.flag.bits(),
            self.body_slice().len(),
            self.properties.len(),
            self.transaction_id().is_some()
        )
    }
}

impl Message {
    /// Sets the producer message ID when the message has no nonempty `UNIQ_KEY`.
    ///
    /// # Errors
    ///
    /// Returns a property error if the existing fields and the ID cannot fit the wire format.
    pub fn ensure_client_id(&mut self) -> Result<(), PropertyError> {
        let key = MessageConst::PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX;
        if self.property(key).is_none_or(str::is_empty) {
            self.properties
                .set(key, crate::message::UniqIdGenerator::next_id().as_str())?;
        }
        Ok(())
    }

    /// Returns a reference to the body when present.
    pub fn get_body(&self) -> Option<&Bytes> {
        self.body.as_ref()
    }

    /// Sets whether the producer waits for the store to confirm the write.
    ///
    /// # Errors
    ///
    /// Returns `TooLong` if the properties would exceed 65,535 bytes.
    pub fn set_wait_store_msg_ok(&mut self, wait: bool) -> Result<(), PropertyError> {
        self.properties
            .set(SystemKey::WaitStoreMsgOk, if wait { "true" } else { "false" })
    }

    /// Sets a property, replacing earlier values. An empty value removes it.
    ///
    /// # Errors
    ///
    /// Returns an error for an empty name, a wire separator in the name, a property separator in
    /// the value, or more than 65,535 encoded bytes. The message is unchanged on error.
    pub fn put_property(&mut self, key: impl AsRef<str>, value: impl AsRef<str>) -> Result<(), PropertyError> {
        self.properties.set(key, value.as_ref())
    }

    /// Adds a user property while checking reserved names, separators and wire capacity.
    ///
    /// # Errors
    ///
    /// Returns a validation error for blank names or values, reserved names or unrepresentable inputs.
    pub fn put_user_property(&mut self, name: CheetahString, value: CheetahString) -> rocketmq_error::Result<()> {
        // Match Java String.trim().isEmpty() without changing the stored text.
        let is_blank = |text: &str| text.bytes().all(|byte| byte <= b' ');
        if is_blank(name.as_str()) || is_blank(value.as_str()) {
            return Err(crate::error::invalid_property(
                "The name or value of property can not be null or blank string!",
            ));
        }
        let key = crate::message::UserKey::new(name).map_err(|e| crate::error::invalid_property(e.to_string()))?;
        self.properties
            .set_user(&key, &value)
            .map_err(|e| crate::error::invalid_property(e.to_string()))
    }
}

pub fn parse_topic_filter_type(sys_flag: i32) -> TopicFilterType {
    if (sys_flag & MessageSysFlag::MULTI_TAGS_FLAG) == MessageSysFlag::MULTI_TAGS_FLAG {
        TopicFilterType::MultiTag
    } else {
        TopicFilterType::SingleTag
    }
}

pub fn tags_string2tags_code(tags: Option<&CheetahString>) -> i64 {
    match tags {
        Some(tags) if !tags.is_empty() => JavaStringHasher::hash_str(tags.as_str()) as i64,
        _ => 0,
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::*;

    #[test]
    fn preparing_a_client_id_reuses_existing_values_and_preserves_full_properties_on_error() {
        let mut message = Message::default();
        message.ensure_client_id().unwrap();
        let first = message
            .get_property(&MessageConst::PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX.into())
            .unwrap();
        message.ensure_client_id().unwrap();
        assert_eq!(
            message.property(MessageConst::PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX),
            Some(first.as_str())
        );

        let full = format!("x\x01{}\x02", "v".repeat(usize::from(u16::MAX) - 3));
        *message.properties_mut() = crate::message::Properties::from_text(full.clone().into()).unwrap();
        assert_eq!(message.ensure_client_id(), Err(crate::message::PropertyError::TooLong));
        assert_eq!(message.properties().to_wire_string().as_str(), full);
    }

    #[test]
    fn test_message_builder_with_vec() {
        let body = vec![1u8, 2, 3, 4, 5];
        let msg = Message::builder()
            .topic("test_topic")
            .body(body.clone())
            .build()
            .unwrap();
        assert_eq!(msg.topic().as_str(), "test_topic");
        assert_eq!(msg.body().unwrap().as_ref(), body.as_slice());
    }

    #[test]
    fn test_message_priority_matches_java_semantics() {
        let mut msg = Message::builder()
            .topic("test_topic")
            .body_slice(b"test_body")
            .build()
            .unwrap();
        assert_eq!(msg.priority(), -1);

        msg.try_set_priority(3).unwrap();
        assert_eq!(msg.priority(), 3);
        assert_eq!(msg.properties().get(MessageConst::PROPERTY_PRIORITY), Some("3"));

        let error = msg
            .try_set_priority(-1)
            .expect_err("negative priority should be rejected");
        assert_eq!(error.descriptor(), &rocketmq_error::CORE_ARGUMENT_INVALID);
    }

    #[test]
    fn transaction_id_is_the_client_id_of_a_prepared_message() {
        let mut msg = Message::builder()
            .topic("test_topic")
            .body_slice(b"test_body")
            .build()
            .unwrap();
        msg.put_property(MessageConst::PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX, "client-id")
            .unwrap();
        assert_eq!(msg.transaction_id(), None, "not a transaction message");

        msg.put_property(MessageConst::PROPERTY_TRANSACTION_PREPARED, "true")
            .unwrap();
        assert_eq!(msg.transaction_id(), Some("client-id"));
    }

    #[test]
    fn rejected_property_writes_leave_the_message_unchanged() {
        let mut msg = Message::builder().topic("TopicA").tags("TagA").build().unwrap();
        let before = msg.properties().to_wire_string();

        assert_eq!(msg.set_tags("a\u{2}b"), Err(PropertyError::InvalidValue));
        assert_eq!(msg.put_property("", "v"), Err(PropertyError::InvalidName));
        assert_eq!(
            msg.put_property("big", "v".repeat(usize::from(u16::MAX))),
            Err(PropertyError::TooLong)
        );
        let invalid = HashMap::from([(
            CheetahString::from_static_str("K"),
            CheetahString::from_static_str("x\u{2}y"),
        )]);
        assert_eq!(msg.set_properties(invalid), Err(PropertyError::InvalidValue));
        assert_eq!(msg.properties().to_wire_string(), before);
    }

    #[test]
    fn message_holds_only_its_wire_fields() {
        assert_eq!(std::mem::size_of::<Message>(), 224);
    }

    #[test]
    fn message_display_redacts_body_properties_and_transaction_id() {
        let mut msg = Message::builder()
            .topic("TopicA")
            .tags("TagA")
            .body_slice(&[1, 255])
            .build()
            .unwrap();
        msg.set_flag(7);
        msg.put_property(MessageConst::PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX, "tx-1")
            .unwrap();
        msg.put_property(MessageConst::PROPERTY_TRANSACTION_PREPARED, "true")
            .unwrap();

        assert_eq!(
            msg.to_string(),
            "Message{topic='TopicA', flag=7, bodyLen=2, propertyCount=4, transactionIdPresent=true}"
        );
    }

    #[test]
    fn empty_message_display_contains_only_safe_metadata() {
        let msg = Message::default();

        assert_eq!(
            msg.to_string(),
            "Message{topic='', flag=0, bodyLen=0, propertyCount=0, transactionIdPresent=false}"
        );
    }

    #[test]
    fn test_builder_properties() {
        // Test with no tags or keys
        let msg1 = Message::builder()
            .topic("topic")
            .body(Bytes::from_static(b"body"))
            .build()
            .unwrap();
        assert_eq!(msg1.properties().len(), 1);
        assert_eq!(
            msg1.properties().get(MessageConst::PROPERTY_WAIT_STORE_MSG_OK),
            Some("true")
        );

        // Test with tags
        let msg2 = Message::builder()
            .topic("topic")
            .tags("tag1")
            .body(Bytes::from_static(b"body"))
            .build()
            .unwrap();
        assert_eq!(msg2.properties().len(), 2);

        // Test with tags and keys
        let msg3 = Message::builder()
            .topic("topic")
            .tags("tag1")
            .key("key1")
            .body(Bytes::from_static(b"body"))
            .build()
            .unwrap();
        assert_eq!(msg3.properties().len(), 3);

        // Test with wait_store_msg_ok = false
        let msg4 = Message::builder()
            .topic("topic")
            .tags("tag1")
            .key("key1")
            .body(Bytes::from_static(b"body"))
            .wait_store_msg_ok(false)
            .build()
            .unwrap();
        assert_eq!(msg4.properties().len(), 3);
        assert_eq!(
            msg4.properties().get(MessageConst::PROPERTY_WAIT_STORE_MSG_OK),
            Some("false")
        );
    }

    #[test]
    fn test_zero_copy_bytes() {
        let original_bytes = Bytes::from_static(b"test_data");
        let bytes_clone = original_bytes.clone();

        // Creating message with Bytes should not copy
        let msg = Message::builder().topic("topic").body(bytes_clone).build().unwrap();

        // The body should share the same underlying data
        let body = msg.body().unwrap();
        assert_eq!(body.as_ptr(), original_bytes.as_ptr());
    }

    #[test]
    fn blank_user_properties_leave_the_message_unchanged() {
        let mut message = Message::default();
        message.put_user_property("key".into(), " original ".into()).unwrap();

        assert!(message.put_user_property("key".into(), " \t".into()).is_err());
        assert!(message.put_user_property("\r\n".into(), "value".into()).is_err());
        assert_eq!(message.get_user_property("key").unwrap(), " original ");

        message.put_user_property("key".into(), "\u{a0}".into()).unwrap();
        assert_eq!(message.get_user_property("key").unwrap(), "\u{a0}");
    }

    #[test]
    fn test_put_user_property_error_handling() {
        let mut msg = Message::builder()
            .topic("test_topic")
            .body_slice(b"test body")
            .build()
            .unwrap();

        // Test empty name
        let result = msg.put_user_property(CheetahString::empty(), CheetahString::from_slice("value"));
        assert_eq!(
            result.expect_err("empty property name must fail").descriptor(),
            &rocketmq_error::PROTOCOL_MESSAGE_PROPERTY_INVALID
        );

        // Test empty value
        let result = msg.put_user_property(CheetahString::from_slice("name"), CheetahString::empty());
        assert_eq!(
            result.expect_err("empty property value must fail").descriptor(),
            &rocketmq_error::PROTOCOL_MESSAGE_PROPERTY_INVALID
        );

        // Test system reserved property
        let result = msg.put_user_property(CheetahString::from_slice("KEYS"), CheetahString::from_slice("value"));
        assert_eq!(
            result.expect_err("reserved property must fail").descriptor(),
            &rocketmq_error::PROTOCOL_MESSAGE_PROPERTY_INVALID
        );

        // Test Java-reserved priority property
        let result = msg.put_user_property(
            CheetahString::from_static_str(MessageConst::PROPERTY_PRIORITY),
            CheetahString::from_slice("value"),
        );
        assert_eq!(
            result.expect_err("priority property must fail").descriptor(),
            &rocketmq_error::PROTOCOL_MESSAGE_PROPERTY_INVALID
        );

        // Test Java-reserved origin group property
        let result = msg.put_user_property(
            CheetahString::from_static_str(MessageConst::PROPERTY_ORIGIN_GROUP),
            CheetahString::from_slice("value"),
        );
        assert_eq!(
            result.expect_err("origin group property must fail").descriptor(),
            &rocketmq_error::PROTOCOL_MESSAGE_PROPERTY_INVALID
        );

        // Test valid user property
        let result = msg.put_user_property(
            CheetahString::from_slice("my_custom_key"),
            CheetahString::from_slice("my_value"),
        );
        assert!(result.is_ok());
        assert_eq!(
            msg.get_user_property(CheetahString::from_slice("my_custom_key"))
                .unwrap()
                .as_str(),
            "my_value"
        );
    }
}
