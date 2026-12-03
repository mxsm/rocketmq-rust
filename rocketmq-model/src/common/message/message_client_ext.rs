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

use std::fmt::Display;
use std::fmt::Formatter;

use cheetah_string::CheetahString;

use crate::common::message::message_client_id_setter::MessageClientIDSetter;
use crate::common::message::message_ext::MessageExt;

#[derive(Clone, Debug, Default)]
pub struct MessageClientExt {
    pub message_ext_inner: MessageExt,
}

impl MessageClientExt {
    pub fn new(message: MessageExt) -> Self {
        Self {
            message_ext_inner: message,
        }
    }

    pub fn get_offset_msg_id(&self) -> &str {
        self.message_ext_inner.msg_id()
    }

    pub fn set_offset_msg_id(&mut self, offset_msg_id: impl Into<CheetahString>) {
        self.message_ext_inner.set_msg_id(offset_msg_id.into());
    }

    pub fn get_msg_id(&self) -> CheetahString {
        let uniq_id = MessageClientIDSetter::get_uniq_id(&self.message_ext_inner);
        if let Some(uniq_id) = uniq_id {
            uniq_id
        } else {
            self.message_ext_inner.msg_id().clone()
        }
    }
}

impl Display for MessageClientExt {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "MessageClientExt {{ message_ext_inner: {:?} }}",
            self.message_ext_inner
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::message::MessageConst;

    #[test]
    fn unique_message_id_takes_precedence_over_offset_id() {
        let mut message = MessageClientExt::new(MessageExt::default());
        message.set_offset_msg_id("offset-1");
        assert_eq!(message.get_msg_id(), "offset-1");

        message.message_ext_inner.put_property(
            MessageConst::PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX.into(),
            "client-id".into(),
        );
        assert_eq!(message.get_msg_id(), "client-id");
        assert_eq!(message.get_offset_msg_id(), "offset-1");

        message.set_offset_msg_id("offset-2");
        assert_eq!(message.get_msg_id(), "client-id");
        assert_eq!(message.get_offset_msg_id(), "offset-2");

        message
            .message_ext_inner
            .clear_property(MessageConst::PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX);
        assert_eq!(message.get_msg_id(), "offset-2");
    }
}
