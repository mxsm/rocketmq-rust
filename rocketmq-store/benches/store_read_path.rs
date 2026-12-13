// Copyright 2026 The RocketMQ Rust Authors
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

//! The pull read path of a real store: one `get_message` call reads 32 or 256 consecutive 1 KiB
//! messages of one queue, all in the same CommitLog file. Results are reported per message.

use std::sync::OnceLock;

use cheetah_string::CheetahString;
use criterion::criterion_group;
use criterion::criterion_main;
use criterion::BenchmarkId;
use criterion::Criterion;
use criterion::Throughput;
use rocketmq_model::common::message::message_single::Message;
use rocketmq_runtime::RuntimeConfig;
use rocketmq_runtime::RuntimeOwner;
use rocketmq_store::append::AppendMessage;
use rocketmq_store::append::AppendMetadata;
use rocketmq_store::test_support::BenchLocalStore;
use rocketmq_store::BrokerReadStore;

const STORED_MESSAGES: i64 = 16_384;
const BODY_SIZE: usize = 1024;

fn runtime_owner() -> &'static RuntimeOwner {
    static OWNER: OnceLock<RuntimeOwner> = OnceLock::new();
    OWNER.get_or_init(|| {
        RuntimeOwner::plan(RuntimeConfig::server_default("store-read-path-bench"))
            .expect("benchmark runtime configuration is valid")
            .build()
            .expect("benchmark runtime should start")
    })
}

/// A store whose queue 0 of `topic` holds `STORED_MESSAGES` messages, all in one CommitLog file.
fn filled_store(topic: &CheetahString) -> BenchLocalStore {
    let owner = runtime_owner();
    owner.block_on(async {
        let mut store =
            BenchLocalStore::new(owner.root_context().component("store-read-path"), 256 * 1024 * 1024).await;
        let body = bytes::Bytes::from(vec![b'x'; BODY_SIZE]);
        for index in 0..STORED_MESSAGES {
            let mut message = Message::default();
            message.set_topic(topic.clone());
            message.set_body(Some(body.clone()));
            message.set_tags("TagA").expect("benchmark tags are a valid property");
            message
                .set_keys(format!("order-{index}"))
                .expect("benchmark keys are a valid property");
            let message =
                AppendMessage::from_request(message, AppendMetadata::default()).expect("benchmark message is valid");
            store.append(message).await.expect("append succeeds");
        }
        store.store_mut().reput_once().await;
        assert_eq!(store.store().get_max_offset_in_queue(topic, 0), STORED_MESSAGES);
        store
    })
}

fn bench_get_messages(c: &mut Criterion) {
    let mut group = c.benchmark_group("store_read_path/get_messages");
    let topic = CheetahString::from_static_str("BenchReadTopic");
    let group_name = CheetahString::from_static_str("BenchReadGroup");
    let store = filled_store(&topic);
    for count in [32i32, 256] {
        group.throughput(Throughput::Elements(count as u64));
        group.bench_function(BenchmarkId::from_parameter(count), |b| {
            let mut offset = 0i64;
            b.iter(|| {
                let result = runtime_owner()
                    .block_on(store.store().get_message(&group_name, &topic, 0, offset, count, None))
                    .expect("the queue exists");
                assert_eq!(result.message_count(), count);
                offset = (offset + i64::from(count)) % (STORED_MESSAGES - i64::from(count));
                result
            });
        });
    }
    group.finish();
}

criterion_group!(benches, bench_get_messages);
criterion_main!(benches);
