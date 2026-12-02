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
use rocketmq_error::Error as CanonicalError;
use rocketmq_model::common::message::message_single::Message;
use rocketmq_model::common::message::MessageTrait;
use rocketmq_proxy_core::error::canonical;
use rocketmq_proxy_core::ProxyMessage;

pub(crate) fn message_properties_from_core(message: &ProxyMessage) -> HashMap<CheetahString, CheetahString> {
    message.properties().clone()
}

pub(crate) fn message_from_core(message: &ProxyMessage) -> Result<Message, CanonicalError> {
    let body = message.body_bytes().cloned().ok_or_else(|| {
        canonical::request_body_invalid(
            "sendMessage",
            format!("message body is missing for topic '{}'", message.topic()),
        )
    })?;
    let mut model = Message::builder()
        .topic(message.topic().clone())
        .body(body)
        .flag_bits(message.flag())
        .build()?;
    model.set_properties(message_properties_from_core(message));
    if let Some(transaction_id) = message.transaction_id() {
        model.set_transaction_id(CheetahString::from(transaction_id));
    }
    Ok(model)
}
