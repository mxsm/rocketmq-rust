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

use cheetah_string::CheetahString;
use rocketmq_model::message::{Message, MessageView, StoredMessage};

use crate::producer::local_transaction_state::LocalTransactionState;

/// Message observed when ending a local transaction or answering a broker check.
#[derive(Clone, Copy)]
pub enum EndTransactionMessage<'a> {
    /// A half message this producer sent. `transaction_id` is the ID its local transaction
    /// listener saw, which Java sets only after `SEND_OK`.
    Outgoing {
        message: &'a Message,
        transaction_id: Option<&'a str>,
    },
    Stored(&'a StoredMessage),
}

impl<'a> EndTransactionMessage<'a> {
    pub(crate) fn as_view(self) -> &'a (dyn MessageView + Send + Sync) {
        match self {
            Self::Outgoing { message, .. } => message,
            Self::Stored(message) => message,
        }
    }
}

pub struct EndTransactionContext<'a> {
    pub producer_group: CheetahString,
    pub broker_addr: CheetahString,
    pub message: &'a (dyn MessageView + Send + Sync),
    pub msg_id: CheetahString,
    pub transaction_id: CheetahString,
    pub transaction_state: LocalTransactionState,
    pub from_transaction_check: bool,
}
