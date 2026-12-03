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

//! Borrowed access to message content used by filters, hooks and tracing.

use super::{Message, MessageFlag, Outgoing, StoredMessage};

/// Describes the logical content common to an outgoing message and a stored record.
/// A metadata-only read has an empty body in this view. Inspect the stored record's
/// optional body when the difference between unread and empty matters.
pub trait MessageView {
    fn topic(&self) -> &str;
    fn flag(&self) -> MessageFlag;
    fn body(&self) -> &[u8];
    fn property(&self, key: &str) -> Option<&str>;
}

impl MessageView for Message {
    fn topic(&self) -> &str {
        self.topic().as_str()
    }
    fn flag(&self) -> MessageFlag {
        self.message_flag()
    }
    fn body(&self) -> &[u8] {
        self.body_slice()
    }
    fn property(&self, key: &str) -> Option<&str> {
        self.property(key)
    }
}

impl MessageView for StoredMessage {
    fn topic(&self) -> &str {
        self.topic.as_str()
    }
    fn flag(&self) -> MessageFlag {
        MessageFlag::from_bits(self.meta.flag)
    }
    fn body(&self) -> &[u8] {
        self.body.as_deref().unwrap_or_default()
    }
    fn property(&self, key: &str) -> Option<&str> {
        self.properties.get(key)
    }
}

impl MessageView for Outgoing {
    fn topic(&self) -> &str {
        self.message().topic().as_str()
    }
    fn flag(&self) -> MessageFlag {
        self.message().message_flag()
    }
    fn body(&self) -> &[u8] {
        self.message().body_slice()
    }
    fn property(&self, key: &str) -> Option<&str> {
        self.message().property(key)
    }
}
