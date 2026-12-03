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
use rocketmq_model::common::message::message_single::Message;
use rocketmq_proxy_core::ProxyMessage;

pub(crate) fn message_from_core(message: &ProxyMessage) -> Message {
    let mut client = Message::default();
    client.set_topic(message.topic().clone());
    client.set_flag(message.flag());
    client.set_properties(message.properties().clone());
    client.set_body(message.body_bytes().cloned());
    *client.transaction_id_mut() = message.transaction_id().map(CheetahString::from);
    client
}
