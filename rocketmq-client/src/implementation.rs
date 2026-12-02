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

pub(crate) mod client_remoting_processor;
pub(crate) mod communication_mode;
pub(crate) mod find_broker_result;
pub(crate) mod mq_admin_impl;
pub(crate) mod mq_client_api_factory;
pub(crate) mod mq_client_api_impl;
pub mod mq_client_manager;

pub(crate) fn decode_stored_batch(
    input: &bytes::Bytes,
    read_body: bool,
    decompress_body: bool,
) -> crate::ClientResult<Vec<rocketmq_model::message::StoredMessage>> {
    use rocketmq_protocol::message::frame::{decode_batch_with_policy, ReadPolicy};
    decode_batch_with_policy(
        input,
        ReadPolicy {
            read_body,
            decompress_body,
            check_crc: false,
        },
    )
    .map_err(crate::ClientError::decode_stored_message)
}

pub(crate) fn decode_stored(input: &bytes::Bytes) -> crate::ClientResult<rocketmq_model::message::StoredMessage> {
    use rocketmq_protocol::message::frame::{FrameView, ReadPolicy};
    FrameView::parse(input)
        .and_then(|view| {
            view.materialize(ReadPolicy {
                decompress_body: true,
                ..ReadPolicy::default()
            })
        })
        .map_err(crate::ClientError::decode_stored_message)
}
