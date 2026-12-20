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

//! Single and batch messages submitted by a producer.

use std::fmt;
use std::fmt::Debug;

use super::Message;

use crate::common::mix_all;

#[derive(Clone, Default, Debug)]
pub struct MessageBatch {
    /// The batch envelope.
    ///
    /// Its body is unset after construction by [`MessageBatch::generate_from_messages`].
    /// The producer encodes the member messages and populates the envelope body
    /// during send preparation.
    pub final_message: Message,

    /// The owned member messages, in their original order.
    pub messages: Vec<Message>,
}

fn validate_batch_message(message: &Message) -> rocketmq_error::Result<()> {
    let properties = message.properties();
    if message.delay_time_level() > 0
        || properties.delay_time_ms().unwrap_or(0) > 0
        || properties.delay_time_sec().unwrap_or(0) > 0
        || properties.deliver_time_ms().unwrap_or(0) > 0
    {
        return Err(crate::error::invalid_argument(
            "Delayed messages are not supported for batching",
        ));
    }
    if message.topic().starts_with(mix_all::RETRY_GROUP_TOPIC_PREFIX) {
        return Err(crate::error::invalid_argument(
            "Retry group topic is not supported for batching",
        ));
    }
    Ok(())
}

impl MessageBatch {
    /// Get an iterator over the messages in the batch.
    #[inline]
    pub fn iter(&self) -> std::slice::Iter<'_, Message> {
        self.messages.iter()
    }

    /// Get the number of messages in the batch.
    #[inline]
    pub fn len(&self) -> usize {
        self.messages.len()
    }

    /// Check if the batch is empty.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.messages.is_empty()
    }

    pub fn generate_from_vec(messages: Vec<Message>) -> rocketmq_error::Result<MessageBatch> {
        Self::generate_from_messages(messages)
    }

    /// Build a batch from owned [`Message`] values without cloning each message again.
    ///
    /// Validates the members with [`Self::validate_members`], preserves their order,
    /// and moves the vector into the batch. The envelope is initialized with the
    /// common topic and wait-store setting, leaving its body unset. The producer
    /// encodes the members and sets the envelope body during send preparation.
    ///
    /// This keeps the same Java-compatible validation as [`Self::generate_from_vec`], but it is
    /// the preferred hot path when callers already normalized inputs to concrete `Message`s.
    pub fn generate_from_messages(messages: Vec<Message>) -> rocketmq_error::Result<MessageBatch> {
        let first = Self::validate_members(&messages)?;
        let mut final_message = Message::default();
        final_message.set_topic(first.topic().clone());
        final_message
            .set_wait_store_msg_ok(first.is_wait_store_msg_ok())
            .map_err(|error| crate::error::invalid_property(error.to_string()))?;
        Ok(MessageBatch {
            final_message,
            messages,
        })
    }
    /// Validates the member invariants required by the broker's single batch envelope.
    ///
    /// # Errors
    ///
    /// Returns an error for an empty batch, a delayed or retry message, or mixed topics or wait modes.
    pub fn validate_members(messages: &[Message]) -> rocketmq_error::Result<&Message> {
        let (first, rest) = messages
            .split_first()
            .ok_or_else(|| crate::error::invalid_argument("MessageBatch::generate_from_vec: messages is empty"))?;
        validate_batch_message(first)?;
        let wait_store_msg_ok = first.is_wait_store_msg_ok();
        for message in rest {
            validate_batch_message(message)?;
            if first.topic() != message.topic() {
                return Err(crate::error::invalid_argument(
                    "The topic of the messages in one batch should be the same",
                ));
            }
            if wait_store_msg_ok != message.is_wait_store_msg_ok() {
                return Err(crate::error::invalid_argument(
                    "The waitStoreMsgOK of the messages in one batch should the same",
                ));
            }
        }
        Ok(first)
    }
}

impl IntoIterator for MessageBatch {
    type Item = Message;
    type IntoIter = std::vec::IntoIter<Message>;

    fn into_iter(self) -> Self::IntoIter {
        self.messages.into_iter()
    }
}

impl<'a> IntoIterator for &'a MessageBatch {
    type Item = &'a Message;
    type IntoIter = std::slice::Iter<'a, Message>;

    fn into_iter(self) -> Self::IntoIter {
        self.messages.iter()
    }
}

impl fmt::Display for MessageBatch {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let messages_str = self
            .messages
            .iter()
            .map(|msg| msg.to_string())
            .collect::<Vec<_>>()
            .join(", ");

        write!(
            f,
            "MessageBatch {{ final_message: {}, messages: {} }}",
            self.final_message, messages_str
        )
    }
}

/// Determines the wire request and whether the body contains a sequence of batch members.
#[derive(Debug, Clone)]
pub enum Outgoing {
    Single(Message),
    Batch(MessageBatch),
}

impl Outgoing {
    pub fn message(&self) -> &Message {
        match self {
            Self::Single(message) => message,
            Self::Batch(batch) => &batch.final_message,
        }
    }

    pub fn message_mut(&mut self) -> &mut Message {
        match self {
            Self::Single(message) => message,
            Self::Batch(batch) => &mut batch.final_message,
        }
    }
}

impl From<Message> for Outgoing {
    fn from(message: Message) -> Self {
        Self::Single(message)
    }
}

impl From<MessageBatch> for Outgoing {
    fn from(batch: MessageBatch) -> Self {
        Self::Batch(batch)
    }
}

impl TryFrom<Vec<Message>> for MessageBatch {
    type Error = rocketmq_error::Error;

    fn try_from(messages: Vec<Message>) -> Result<Self, Self::Error> {
        Self::generate_from_messages(messages)
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use cheetah_string::CheetahString;

    use super::*;

    fn create_test_message(topic: &str) -> Message {
        let mut msg = Message::default();
        msg.set_topic(CheetahString::from_slice(topic));
        msg.set_body(Some(Bytes::from_static(b"test body")));
        msg
    }

    #[test]
    fn test_generate_from_vec_ok() {
        let messages = vec![create_test_message("topic1"), create_test_message("topic1")];
        let result = MessageBatch::generate_from_vec(messages);
        assert!(result.is_ok());
        let batch = result.unwrap();
        assert_eq!(batch.messages.len(), 2);
        assert_eq!(batch.len(), 2);
        assert!(!batch.is_empty());
    }

    #[test]
    fn generate_from_vec_moves_concrete_message_body_storage() {
        let mut message = create_test_message("topic1");
        let body = Bytes::from(vec![b'x'; 128]);
        let body_ptr = body.as_ptr();
        message.set_body(Some(body));

        let batch = MessageBatch::generate_from_vec(vec![message]).expect("batch should build");

        assert_eq!(batch.messages[0].get_body().expect("message body").as_ptr(), body_ptr);
    }

    #[test]
    fn test_generate_from_messages_ok() {
        let messages = vec![create_test_message("topic1"), create_test_message("topic1")];
        let batch = MessageBatch::generate_from_messages(messages).unwrap();

        assert_eq!(batch.messages.len(), 2);
        assert_eq!(batch.final_message.topic().as_str(), "topic1");
    }

    #[test]
    fn test_generate_from_vec_empty() {
        let messages: Vec<Message> = vec![];
        let result = MessageBatch::generate_from_vec(messages);
        assert!(result.is_err());
        let err = result.unwrap_err();
        assert_eq!(err.descriptor(), &rocketmq_error::CORE_ARGUMENT_INVALID);
    }

    #[test]
    fn test_generate_from_vec_different_topic() {
        let messages = vec![
            create_test_message("topic1"),
            create_test_message("topic2"), // Different topic
        ];
        let result = MessageBatch::generate_from_vec(messages);
        assert!(result.is_err());
        let err = result.unwrap_err();
        assert_eq!(err.descriptor(), &rocketmq_error::CORE_ARGUMENT_INVALID);
    }

    #[test]
    fn test_generate_from_vec_delay_message() {
        let msg1 = create_test_message("topic1");
        let mut msg2 = create_test_message("topic1");
        msg2.set_delay_time_level(1).unwrap(); // Set delay level

        let messages = vec![msg1, msg2];
        let result = MessageBatch::generate_from_vec(messages);
        assert!(result.is_err());
        let err = result.unwrap_err();
        assert_eq!(err.descriptor(), &rocketmq_error::CORE_ARGUMENT_INVALID);
    }

    #[test]
    fn test_generate_from_vec_delay_millis_message_matches_java_rejection() {
        let msg1 = create_test_message("topic1");
        let msg2 = Message::builder()
            .topic("topic1")
            .body(Bytes::from_static(b"test body"))
            .delay_millis(1000)
            .build_unchecked();

        let result = MessageBatch::generate_from_vec(vec![msg1, msg2]);
        assert!(result.is_err());
        let err = result.unwrap_err();
        assert_eq!(err.descriptor(), &rocketmq_error::CORE_ARGUMENT_INVALID);
    }

    #[test]
    fn test_generate_from_vec_delay_secs_message_matches_java_rejection() {
        let msg1 = create_test_message("topic1");
        let msg2 = Message::builder()
            .topic("topic1")
            .body(Bytes::from_static(b"test body"))
            .delay_secs(1)
            .build_unchecked();

        let result = MessageBatch::generate_from_vec(vec![msg1, msg2]);
        assert!(result.is_err());
        let err = result.unwrap_err();
        assert_eq!(err.descriptor(), &rocketmq_error::CORE_ARGUMENT_INVALID);
    }

    #[test]
    fn test_generate_from_vec_deliver_time_message_matches_java_rejection() {
        let msg1 = create_test_message("topic1");
        let msg2 = Message::builder()
            .topic("topic1")
            .body(Bytes::from_static(b"test body"))
            .deliver_time_ms(1000)
            .build_unchecked();

        let result = MessageBatch::generate_from_vec(vec![msg1, msg2]);
        assert!(result.is_err());
        let err = result.unwrap_err();
        assert_eq!(err.descriptor(), &rocketmq_error::CORE_ARGUMENT_INVALID);
    }

    #[test]
    fn test_generate_from_vec_retry_group() {
        let messages = vec![
            create_test_message("topic1"),
            create_test_message("%RETRY%topic1"), // Retry group
        ];
        let result = MessageBatch::generate_from_vec(messages);
        assert!(result.is_err());
        let err = result.unwrap_err();
        assert_eq!(err.descriptor(), &rocketmq_error::CORE_ARGUMENT_INVALID);
    }

    #[test]
    fn test_generate_from_vec_different_wait_store_msg_ok() {
        let mut msg1 = create_test_message("topic1");
        let mut msg2 = create_test_message("topic1");
        msg1.set_wait_store_msg_ok(true).unwrap();
        msg2.set_wait_store_msg_ok(false).unwrap(); // Different waitStoreMsgOK

        let messages = vec![msg1, msg2];
        let result = MessageBatch::generate_from_vec(messages);
        assert!(result.is_err());
        let err = result.unwrap_err();
        assert_eq!(err.descriptor(), &rocketmq_error::CORE_ARGUMENT_INVALID);
    }

    #[test]
    fn test_iterator_slice() {
        let messages = vec![
            create_test_message("topic1"),
            create_test_message("topic1"),
            create_test_message("topic1"),
        ];
        let batch = MessageBatch::generate_from_vec(messages).unwrap();

        let count = batch.iter().count();
        assert_eq!(count, 3);
    }

    #[test]
    fn test_into_iterator() {
        let messages = vec![
            create_test_message("topic1"),
            create_test_message("topic1"),
            create_test_message("topic1"),
        ];
        let batch = MessageBatch::generate_from_vec(messages).unwrap();

        let count = batch.into_iter().count();
        assert_eq!(count, 3);
    }

    #[test]
    fn test_into_iterator_ref() {
        let messages = vec![
            create_test_message("topic1"),
            create_test_message("topic1"),
            create_test_message("topic1"),
        ];
        let batch = MessageBatch::generate_from_vec(messages).unwrap();

        let count = (&batch).into_iter().count();
        assert_eq!(count, 3);

        // Can still use batch after borrowing
        assert_eq!(batch.len(), 3);
    }

    #[test]
    fn test_batch_properties_inherited() {
        let mut msg1 = create_test_message("topic1");
        msg1.set_wait_store_msg_ok(true).unwrap();

        let messages = vec![msg1.clone(), msg1];
        let batch = MessageBatch::generate_from_vec(messages).unwrap();

        assert_eq!(batch.final_message.topic().as_str(), "topic1");
        assert!(batch.final_message.is_wait_store_msg_ok());
    }

    #[test]
    fn test_display_format() {
        let messages = vec![create_test_message("topic1"), create_test_message("topic1")];
        let batch = MessageBatch::generate_from_vec(messages).unwrap();

        let display = format!("{}", batch);
        assert!(display.contains("MessageBatch"));
        assert!(display.contains("topic1"));
    }
}
