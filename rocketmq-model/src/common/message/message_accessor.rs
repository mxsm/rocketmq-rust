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

use cheetah_string::CheetahString;

use crate::common::message::message_single::Message;
use crate::common::message::MessageConst;
use crate::message::PropertyError;

/// Java-style property helpers for [`Message`]. Each setter fails like
/// [`Message::put_property`] and leaves the message unchanged on error.
pub struct MessageAccessor;

impl MessageAccessor {
    /// Sets the properties of a message.
    ///
    /// # Arguments
    ///
    /// * `msg` - A mutable reference to the message.
    /// * `properties` - A `HashMap` containing the properties to set.
    #[inline]
    pub fn set_properties(
        msg: &mut Message,
        properties: HashMap<CheetahString, CheetahString>,
    ) -> Result<(), PropertyError> {
        msg.set_properties(properties)
    }

    /// Puts a property into a message.
    ///
    /// # Arguments
    ///
    /// * `msg` - A mutable reference to the message.
    /// * `name` - The name of the property.
    /// * `value` - The value of the property.
    #[inline]
    pub fn put_property(msg: &mut Message, name: CheetahString, value: CheetahString) -> Result<(), PropertyError> {
        msg.put_property(name, value)
    }

    /// Clears a property from a message.
    ///
    /// # Arguments
    ///
    /// * `msg` - A mutable reference to the message.
    /// * `name` - The name of the property to clear.
    #[inline]
    pub fn clear_property(msg: &mut Message, name: &str) {
        msg.clear_property(name);
    }

    /// Sets the transfer flag of a message.
    ///
    /// # Arguments
    ///
    /// * `msg` - A mutable reference to the message.
    /// * `unit` - The transfer flag value.
    #[inline]
    pub fn set_transfer_flag(msg: &mut Message, unit: CheetahString) -> Result<(), PropertyError> {
        msg.put_property(MessageConst::PROPERTY_TRANSFER_FLAG, unit)
    }

    /// Gets the transfer flag of a message.
    ///
    /// # Arguments
    ///
    /// * `msg` - A reference to the message.
    ///
    /// # Returns
    ///
    /// * `Option<CheetahString>` - The transfer flag value if it exists.
    #[inline]
    pub fn get_transfer_flag(msg: &Message) -> Option<CheetahString> {
        msg.get_property(&CheetahString::from_static_str(MessageConst::PROPERTY_TRANSFER_FLAG))
    }

    /// Sets the correction flag of a message.
    ///
    /// # Arguments
    ///
    /// * `msg` - A mutable reference to the message.
    /// * `unit` - The correction flag value.
    #[inline]
    pub fn set_correction_flag(msg: &mut Message, unit: CheetahString) -> Result<(), PropertyError> {
        msg.put_property(MessageConst::PROPERTY_CORRECTION_FLAG, unit)
    }

    /// Gets the correction flag of a message.
    ///
    /// # Arguments
    ///
    /// * `msg` - A reference to the message.
    ///
    /// # Returns
    ///
    /// * `Option<CheetahString>` - The correction flag value if it exists.
    #[inline]
    pub fn get_correction_flag(msg: &Message) -> Option<CheetahString> {
        msg.get_property(&CheetahString::from_static_str(MessageConst::PROPERTY_CORRECTION_FLAG))
    }

    /// Sets the origin message ID of a message.
    ///
    /// # Arguments
    ///
    /// * `msg` - A mutable reference to the message.
    /// * `origin_message_id` - The origin message ID value.
    #[inline]
    pub fn set_origin_message_id(msg: &mut Message, origin_message_id: CheetahString) -> Result<(), PropertyError> {
        msg.put_property(MessageConst::PROPERTY_ORIGIN_MESSAGE_ID, origin_message_id)
    }

    /// Gets the origin message ID of a message.
    ///
    /// # Arguments
    ///
    /// * `msg` - A reference to the message.
    ///
    /// # Returns
    ///
    /// * `Option<CheetahString>` - The origin message ID value if it exists.
    #[inline]
    pub fn get_origin_message_id(msg: &Message) -> Option<CheetahString> {
        msg.get_property(&CheetahString::from_static_str(
            MessageConst::PROPERTY_ORIGIN_MESSAGE_ID,
        ))
    }

    /// Sets the MQ2 flag of a message.
    ///
    /// # Arguments
    ///
    /// * `msg` - A mutable reference to the message.
    /// * `flag` - The MQ2 flag value.
    #[inline]
    pub fn set_mq2_flag(msg: &mut Message, flag: CheetahString) -> Result<(), PropertyError> {
        msg.put_property(MessageConst::PROPERTY_MQ2_FLAG, flag)
    }

    /// Gets the MQ2 flag of a message.
    ///
    /// # Arguments
    ///
    /// * `msg` - A reference to the message.
    ///
    /// # Returns
    ///
    /// * `Option<CheetahString>` - The MQ2 flag value if it exists.
    #[inline]
    pub fn get_mq2_flag(msg: &Message) -> Option<CheetahString> {
        msg.get_property(&CheetahString::from_static_str(MessageConst::PROPERTY_MQ2_FLAG))
    }

    /// Sets the reconsume time of a message.
    ///
    /// # Arguments
    ///
    /// * `msg` - A mutable reference to the message.
    /// * `reconsume_times` - The reconsume time value.
    #[inline]
    pub fn set_reconsume_time(msg: &mut Message, reconsume_times: CheetahString) -> Result<(), PropertyError> {
        msg.put_property(MessageConst::PROPERTY_RECONSUME_TIME, reconsume_times)
    }

    /// Gets the reconsume time of a message.
    ///
    /// # Arguments
    ///
    /// * `msg` - A reference to the message.
    ///
    /// # Returns
    ///
    /// * `Option<CheetahString>` - The reconsume time value if it exists.
    #[inline]
    pub fn get_reconsume_time(msg: &Message) -> Option<CheetahString> {
        msg.get_property(&CheetahString::from_static_str(MessageConst::PROPERTY_RECONSUME_TIME))
    }

    /// Sets the maximum reconsume times of a message.
    ///
    /// # Arguments
    ///
    /// * `msg` - A mutable reference to the message.
    /// * `max_reconsume_times` - The maximum reconsume times value.
    #[inline]
    pub fn set_max_reconsume_times(msg: &mut Message, max_reconsume_times: CheetahString) -> Result<(), PropertyError> {
        msg.put_property(MessageConst::PROPERTY_MAX_RECONSUME_TIMES, max_reconsume_times)
    }

    /// Gets the maximum reconsume times of a message.
    ///
    /// # Arguments
    ///
    /// * `msg` - A reference to the message.
    ///
    /// # Returns
    ///
    /// * `Option<CheetahString>` - The maximum reconsume times value if it exists.
    #[inline]
    pub fn get_max_reconsume_times(msg: &Message) -> Option<CheetahString> {
        msg.get_property(&CheetahString::from_static_str(
            MessageConst::PROPERTY_MAX_RECONSUME_TIMES,
        ))
    }

    /// Sets the consume start timestamp of a message.
    ///
    /// # Arguments
    ///
    /// * `msg` - A mutable reference to the message.
    /// * `property_consume_start_time_stamp` - The consume start timestamp value.
    #[inline]
    pub fn set_consume_start_time_stamp(
        msg: &mut Message,
        property_consume_start_time_stamp: CheetahString,
    ) -> Result<(), PropertyError> {
        msg.put_property(
            MessageConst::PROPERTY_CONSUME_START_TIMESTAMP,
            property_consume_start_time_stamp,
        )
    }

    /// Gets the consume start timestamp of a message.
    ///
    /// # Arguments
    ///
    /// * `msg` - A reference to the message.
    ///
    /// # Returns
    ///
    /// Returns the stored timestamp as `Option<CheetahString>` without parsing
    /// the text. Leading zeros are preserved. Returns `None` if the property is absent.
    ///
    /// # Examples
    ///
    /// ```rust
    /// use cheetah_string::CheetahString;
    /// use rocketmq_model::common::message::message_accessor::MessageAccessor;
    /// use rocketmq_model::message::Message;
    ///
    /// let mut message = Message::default();
    /// assert!(MessageAccessor::get_consume_start_time_stamp(&message).is_none());
    ///
    /// MessageAccessor::set_consume_start_time_stamp(&mut message, "00123".into()).unwrap();
    /// let value: Option<CheetahString> = MessageAccessor::get_consume_start_time_stamp(&message);
    /// assert_eq!(value.unwrap().as_str(), "00123");
    /// ```
    #[inline]
    pub fn get_consume_start_time_stamp(msg: &Message) -> Option<CheetahString> {
        msg.get_property(&CheetahString::from_static_str(
            MessageConst::PROPERTY_CONSUME_START_TIMESTAMP,
        ))
    }

    /// Clones a message.
    pub fn clone_message(message: &Message) -> Message {
        let mut copy = Message::default();
        copy.set_topic(message.topic().clone());
        copy.set_flag(message.flag());
        copy.set_body(message.body());
        *copy.properties_mut() = message.properties().clone();
        copy
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;

    #[test]
    fn clone_message_preserves_fields_and_copies_properties() {
        let mut source = Message::default();
        source.set_topic("topic".into());
        source.set_body(Some(Bytes::from_static(b"body")));
        source.set_flag(7);
        source.put_property("key", "value").unwrap();
        source.put_property("other", "retained").unwrap();

        let cloned = MessageAccessor::clone_message(&source);
        assert_eq!(cloned.topic(), source.topic());
        assert_eq!(cloned.get_body(), source.get_body());
        assert_eq!(cloned.flag(), source.flag());
        assert!(cloned.properties().iter().eq(source.properties().iter()));

        source.put_property("key", "changed").unwrap();
        assert_eq!(cloned.property("key"), Some("value"));
    }

    #[test]
    fn clone_message_without_body_retains_topic_and_properties() {
        let mut source = Message::default();
        source.set_topic("topic".into());
        source.put_property("key", "value").unwrap();

        let cloned = MessageAccessor::clone_message(&source);
        assert_eq!(cloned.get_body(), None);
        assert_eq!(cloned.topic(), source.topic());
        assert!(cloned.properties().iter().eq(source.properties().iter()));
    }
}
