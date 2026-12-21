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

use rocketmq_model::message::MessageQueue;

use crate::protocol::admin::consume_stats::write_json;

pub mod get_consumer_status_body;
pub mod lock_batch_response_body;
pub mod reset_offset_body;

fn append_offset_map(output: &mut Vec<u8>, offsets: &HashMap<MessageQueue, i64>) -> rocketmq_error::Result<()> {
    // Reserve space for a typical queue object and its signed offset.
    output.reserve(offsets.len().saturating_mul(80));
    let mut buffer = itoa::Buffer::new();
    for (index, (queue, offset)) in offsets.iter().enumerate() {
        if index > 0 {
            output.push(b',');
        }
        write_json(output, queue)?;
        output.push(b':');
        output.extend_from_slice(buffer.format(*offset).as_bytes());
    }
    Ok(())
}
