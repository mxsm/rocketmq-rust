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
use rocketmq_error::Result;

use super::MessageFlag;
use crate::common::message::MessageConst;
use crate::message::Properties;
use crate::message::PropertyError;
use crate::message::SystemKey;

/// Builder for constructing messages.
///
/// Setters such as [`Self::tags`] save the first error encountered while
/// setting a system property. [`Self::build`] checks that a topic is present
/// before reporting a saved error. [`Self::raw_property`] reports errors
/// from setting a user property immediately. [`Self::try_priority`] rejects
/// a negative priority immediately.
///
/// # Examples
///
/// ```
/// use rocketmq_model::message::MessageBuilder;
///
/// let msg = MessageBuilder::new()
///     .topic("test-topic")
///     .body_slice(b"hello world")
///     .tags("important")
///     .keys(vec!["key1".to_string(), "key2".to_string()])
///     .build();
/// ```
#[derive(Default)]
pub struct MessageBuilder {
    topic: Option<CheetahString>,
    body: Option<Bytes>,
    properties: Properties,
    flag: MessageFlag,
    error: Option<PropertyError>,
}

impl MessageBuilder {
    /// Creates a new message builder.
    #[inline]
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the topic name (required).
    #[inline]
    pub fn topic(mut self, topic: impl Into<CheetahString>) -> Self {
        self.topic = Some(topic.into());
        self
    }

    /// Sets the message body from bytes.
    #[inline]
    pub fn body(mut self, body: impl Into<Bytes>) -> Self {
        self.body = Some(body.into());
        self
    }

    /// Sets the message body from a byte slice.
    #[inline]
    pub fn body_slice(mut self, body: &[u8]) -> Self {
        self.body = Some(Bytes::copy_from_slice(body));
        self
    }

    /// Clears any previously set body. The built message returns `None` from `into_body()`.
    /// Use `body_slice(&[])` to store a present, zero-length body.
    ///
    /// # Examples
    ///
    /// ```
    /// use rocketmq_model::message::MessageBuilder;
    ///
    /// let builder = || MessageBuilder::new().topic("demo");
    /// let cleared = builder().body_slice(b"hello").empty_body().build().unwrap();
    /// let present = builder().body_slice(&[]).build().unwrap();
    /// assert!(cleared.into_body().is_none());
    /// assert_eq!(present.into_body().unwrap().len(), 0);
    /// ```
    #[inline]
    pub fn empty_body(mut self) -> Self {
        self.body = None;
        self
    }

    /// Sets the message tags.
    #[inline]
    pub fn tags(self, tags: impl AsRef<str>) -> Self {
        self.insert(SystemKey::Tags, tags.as_ref())
    }

    /// Sets the message keys from a vector.
    #[inline]
    pub fn keys(self, keys: Vec<String>) -> Self {
        if keys.is_empty() {
            return self;
        }
        self.insert(SystemKey::Keys, &keys.join(MessageConst::KEY_SEPARATOR))
    }

    /// Sets a single message key.
    #[inline]
    pub fn key(self, key: impl AsRef<str>) -> Self {
        self.insert(SystemKey::Keys, key.as_ref())
    }

    /// Sets the message flag.
    #[inline]
    pub fn flag(mut self, flag: MessageFlag) -> Self {
        self.flag = flag;
        self
    }

    /// Sets the message flag from raw bits.
    #[inline]
    pub fn flag_bits(mut self, bits: i32) -> Self {
        self.flag = MessageFlag::from_bits(bits);
        self
    }

    /// Sets the delay time level (1-18 for predefined levels).
    #[inline]
    pub fn delay_level(self, level: i32) -> Self {
        self.insert(SystemKey::DelayTimeLevel, itoa::Buffer::new().format(level))
    }

    /// Sets the delay time in seconds.
    #[inline]
    pub fn delay_secs(self, secs: u64) -> Self {
        self.insert(SystemKey::DelayTimeSec, itoa::Buffer::new().format(secs))
    }

    /// Sets the delay time in milliseconds.
    #[inline]
    pub fn delay_millis(self, millis: u64) -> Self {
        self.insert(SystemKey::DelayTimeMs, itoa::Buffer::new().format(millis))
    }

    /// Sets the delivery time in milliseconds.
    #[inline]
    pub fn deliver_time_ms(self, time_ms: u64) -> Self {
        self.insert(SystemKey::DeliverTimeMs, itoa::Buffer::new().format(time_ms))
    }

    /// Sets the message priority. [`Self::build`] returns an error if the value exceeds
    /// [`i32::MAX`], the largest priority supported by Java and [`super::Message::priority`].
    #[inline]
    pub fn priority(mut self, priority: u32) -> Self {
        let Ok(priority) = i32::try_from(priority) else {
            self.error.get_or_insert(PropertyError::InvalidValue);
            return self;
        };
        self.insert(SystemKey::Priority, itoa::Buffer::new().format(priority))
    }

    /// Tries to set the message priority with Java-compatible non-negative validation.
    pub fn try_priority(self, priority: i32) -> Result<Self> {
        if priority < 0 {
            return Err(crate::error::invalid_argument(
                "The priority must be greater than or equal to 0",
            ));
        }
        Ok(self.insert(SystemKey::Priority, itoa::Buffer::new().format(priority)))
    }

    /// Sets whether to wait for store confirmation.
    #[inline]
    pub fn wait_store_msg_ok(self, wait: bool) -> Self {
        self.insert(SystemKey::WaitStoreMsgOk, if wait { "true" } else { "false" })
    }

    /// Sets the buyer ID.
    #[inline]
    pub fn buyer_id(self, buyer_id: impl AsRef<str>) -> Self {
        self.insert(SystemKey::BuyerId, buyer_id.as_ref())
    }

    /// Sets the instance ID.
    #[inline]
    pub fn instance_id(self, instance_id: impl AsRef<str>) -> Self {
        self.insert(SystemKey::InstanceId, instance_id.as_ref())
    }

    /// Sets the correlation ID.
    #[inline]
    pub fn correlation_id(self, correlation_id: impl AsRef<str>) -> Self {
        self.insert(SystemKey::CorrelationId, correlation_id.as_ref())
    }

    /// Sets the sharding key.
    #[inline]
    pub fn sharding_key(self, sharding_key: impl AsRef<str>) -> Self {
        self.insert(SystemKey::ShardingKey, sharding_key.as_ref())
    }

    /// Sets the trace switch.
    #[inline]
    pub fn trace_switch(self, enabled: bool) -> Self {
        self.insert(SystemKey::TraceSwitch, if enabled { "true" } else { "false" })
    }

    /// Sets the RocketMQ system property selected by `key`.
    ///
    /// Use [`Self::raw_property`] to set an application-defined property by name.
    #[inline]
    pub fn property(self, key: SystemKey, value: impl AsRef<str>) -> Self {
        self.insert(key, value.as_ref())
    }

    /// Sets a user property by name. An empty value removes the property.
    ///
    /// # Errors
    ///
    /// Returns an error for an empty or reserved name, a wire separator in the name or value,
    /// or property text exceeding 65,535 bytes.
    pub fn raw_property(mut self, key: impl Into<CheetahString>, value: impl AsRef<str>) -> Result<Self> {
        let key =
            crate::message::UserKey::new(key).map_err(|error| crate::error::invalid_property(error.to_string()))?;
        self.properties
            .set_user(&key, value.as_ref())
            .map_err(|error| crate::error::invalid_property(error.to_string()))?;
        Ok(self)
    }

    fn insert(mut self, key: SystemKey, value: &str) -> Self {
        self.record(key, value);
        self
    }

    /// Sets a system property, or keeps the error for [`Self::build`] after the first failure.
    fn record(&mut self, key: SystemKey, value: &str) {
        if self.error.is_none() {
            self.error = self.properties.set(key, value).err();
        }
    }

    /// Builds the message.
    ///
    /// # Errors
    ///
    /// Returns an error if the topic is missing, a system property setter recorded an error,
    /// or the complete properties, including the default wait-store flag, cannot be encoded.
    pub fn build(mut self) -> Result<super::Message> {
        let topic = self
            .topic
            .take()
            .ok_or_else(|| crate::error::invalid_property("Topic is required for message"))?;
        if self.properties.get(SystemKey::WaitStoreMsgOk).is_none() {
            self.record(SystemKey::WaitStoreMsgOk, "true");
        }
        if let Some(error) = self.error {
            return Err(crate::error::invalid_property(error.to_string()));
        }
        Ok(super::Message::from_builder(
            topic,
            self.body,
            self.properties,
            self.flag,
        ))
    }

    /// Builds the message when the caller knows the input is valid.
    ///
    /// # Panics
    ///
    /// Panics if [`Self::build`] would return an error.
    #[track_caller]
    pub fn build_unchecked(self) -> super::Message {
        self.build().expect("message validation failed")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_builder_basic() {
        let msg = MessageBuilder::new()
            .topic("test-topic")
            .body_slice(b"hello world")
            .build_unchecked();

        assert_eq!(msg.topic().as_str(), "test-topic");
        assert_eq!(msg.body_slice(), b"hello world");
        assert_eq!(msg.properties().get(SystemKey::WaitStoreMsgOk), Some("true"));
    }

    #[test]
    fn test_builder_with_tags_and_keys() {
        let msg = MessageBuilder::new()
            .topic("test-topic")
            .body_slice(b"test")
            .tags("tag1")
            .keys(vec!["key1".to_string(), "key2".to_string()])
            .build_unchecked();

        assert_eq!(msg.tags(), Some("tag1"));
        assert_eq!(msg.keys(), Some(vec!["key1".to_string(), "key2".to_string()]));
    }

    #[test]
    fn test_builder_with_delay() {
        let msg = MessageBuilder::new()
            .topic("test-topic")
            .body_slice(b"test")
            .delay_level(3)
            .build_unchecked();

        assert_eq!(msg.delay_time_level(), 3);
    }

    #[test]
    fn test_builder_with_priority_matches_java_property() {
        let msg = MessageBuilder::new()
            .topic("test-topic")
            .body_slice(b"test")
            .priority(7)
            .build_unchecked();

        assert_eq!(msg.priority(), 7);
        assert_eq!(msg.properties().get(SystemKey::Priority), Some("7"));
    }

    #[test]
    fn builder_priority_must_fit_the_message_getter() {
        let builder = || MessageBuilder::new().topic("orders");
        let message = builder().priority(i32::MAX as u32).build().unwrap();
        assert_eq!(message.priority(), i32::MAX);

        for value in [i32::MAX as u32 + 1, u32::MAX] {
            let error = builder().priority(value).build().unwrap_err();
            assert_eq!(error.descriptor(), &rocketmq_error::PROTOCOL_MESSAGE_PROPERTY_INVALID);
        }
    }

    #[test]
    fn test_builder_try_priority_rejects_negative_like_java() {
        match MessageBuilder::new().topic("test-topic").try_priority(-1) {
            Ok(_) => panic!("negative priority should be rejected"),
            Err(error) => assert_eq!(error.descriptor(), &rocketmq_error::CORE_ARGUMENT_INVALID),
        }
    }

    #[test]
    fn test_builder_missing_topic() {
        let result = MessageBuilder::new().body_slice(b"test").build();

        assert!(result.is_err());
    }

    #[test]
    fn build_returns_the_first_property_error() {
        let result = MessageBuilder::new()
            .topic("test-topic")
            .tags("a\u{2}b")
            .key("valid")
            .build();

        assert_eq!(
            result.expect_err("a separator in the tags must fail").descriptor(),
            &rocketmq_error::PROTOCOL_MESSAGE_PROPERTY_INVALID
        );
    }

    #[test]
    fn test_builder_wait_store_msg_ok_writes_java_boolean_property() {
        let wait_msg = MessageBuilder::new()
            .topic("test-topic")
            .body_slice(b"test")
            .wait_store_msg_ok(true)
            .build_unchecked();
        assert!(wait_msg.wait_store_msg_ok());
        assert_eq!(wait_msg.properties().get(SystemKey::WaitStoreMsgOk), Some("true"));

        let no_wait_msg = MessageBuilder::new()
            .topic("test-topic")
            .body_slice(b"test")
            .wait_store_msg_ok(false)
            .build_unchecked();
        assert!(!no_wait_msg.wait_store_msg_ok());
        assert_eq!(no_wait_msg.properties().get(SystemKey::WaitStoreMsgOk), Some("false"));
    }
}
