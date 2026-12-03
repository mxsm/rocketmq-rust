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

use super::Message;
pub use crate::common::message::message_batch::MessageBatch;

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
