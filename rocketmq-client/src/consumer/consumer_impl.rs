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

use std::sync::LazyLock;

use cheetah_string::CheetahString;
use rocketmq_model::message::StoredMessage;
use rocketmq_protocol::common::wire_constants::KEY_SEPARATOR;

pub(crate) mod assigned_message_queue;
pub(crate) mod bounded_consume_scheduler;
pub(crate) mod consume_message_concurrently_service;
pub(crate) mod consume_message_orderly_service;
pub(crate) mod consume_message_pop_concurrently_service;
pub(crate) mod consume_message_pop_orderly_service;
pub mod consume_message_service;
pub(crate) mod default_lite_pull_consumer_impl;
pub(crate) mod default_mq_pull_consumer_impl;
pub(crate) mod default_mq_push_consumer_impl;
pub(crate) mod lite_pull_consume_request;
pub(crate) mod message_request;
pub(crate) mod observability;
pub mod pop_process_queue;
pub(crate) mod pop_request;
pub mod process_queue;
pub(crate) mod process_queue_store;
pub(crate) mod pull_api_wrapper;
pub mod pull_message_service;
pub mod pull_request;
pub(crate) mod pull_request_ext;
#[cfg(any(test, feature = "test-support"))]
pub(crate) mod push_consume_bench_support;
pub(crate) mod re_balance;

// Timeout checks only need the second and third receipt fields. A missing
// or malformed time keeps its zero timeout sentinel independently of the other.
fn pop_receipt_times(receipt: &str) -> (i64, i64) {
    let mut fields = receipt.split(KEY_SEPARATOR).skip(1);
    let mut next_time = || fields.next().and_then(|value| value.parse().ok()).unwrap_or_default();
    (next_time(), next_time())
}

fn retry_origin_message_id(msg: &StoredMessage) -> CheetahString {
    msg.properties
        .origin_message_id()
        .filter(|id| !id.trim().is_empty())
        .map(CheetahString::from_slice)
        .unwrap_or_else(|| CheetahString::from_slice(msg.client_msg_id().as_str()))
}

pub(crate) static PULL_MAX_IDLE_TIME: LazyLock<u64> = LazyLock::new(|| {
    std::env::var("rocketmq.client.pull.pullMaxIdleTime")
        .unwrap_or_else(|_| "120000".into())
        .parse()
        .unwrap_or(120000)
});
