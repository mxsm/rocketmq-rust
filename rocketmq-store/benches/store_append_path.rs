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

//! Per-message work the CommitLog append path does outside the writer lock.
//!
//! `resolve_queue_offset` resolves the queue offset slot of each append, rotating over 1, 64 or
//! 1024 queues of one topic. `put_topic_stats` counts each append in the per-topic statistics,
//! rotating over 1 or 64 topics. Both use the components of a real store in a temporary directory.

use std::hint::black_box;
use std::sync::OnceLock;

use cheetah_string::CheetahString;
use criterion::criterion_group;
use criterion::criterion_main;
use criterion::BenchmarkId;
use criterion::Criterion;
use criterion::Throughput;
use rocketmq_runtime::ChildServiceContext;
use rocketmq_runtime::RuntimeConfig;
use rocketmq_runtime::RuntimeOwner;
use rocketmq_store::test_support::BenchLocalStore;
use rocketmq_store::test_support::PutTopicStatsRecorder;
use rocketmq_store::test_support::QueueOffsetResolver;

fn runtime_owner() -> &'static RuntimeOwner {
    static OWNER: OnceLock<RuntimeOwner> = OnceLock::new();
    OWNER.get_or_init(|| {
        RuntimeOwner::plan(RuntimeConfig::server_default("store-append-path-bench"))
            .expect("benchmark runtime configuration is valid")
            .build()
            .expect("benchmark runtime should start")
    })
}

fn service_context(name: &'static str) -> ChildServiceContext {
    runtime_owner().root_context().component(name)
}

fn bench_store(name: &'static str) -> BenchLocalStore {
    runtime_owner().block_on(BenchLocalStore::new(service_context(name), 64 * 1024 * 1024))
}

fn bench_resolve_queue_offset(c: &mut Criterion) {
    let mut group = c.benchmark_group("store_append_path/resolve_queue_offset");
    group.throughput(Throughput::Elements(1));
    let store = bench_store("store-append-resolve");
    let resolver = QueueOffsetResolver::new(store.store());
    let topic = CheetahString::from_static_str("BenchAppendTopic");
    for queues in [1i32, 64, 1024] {
        for queue_id in 0..queues {
            resolver.resolve(&topic, queue_id);
        }
        group.bench_with_input(BenchmarkId::from_parameter(queues), &queues, |b, &queues| {
            let mut queue_id = 0;
            b.iter(|| {
                queue_id = (queue_id + 1) % queues;
                resolver.resolve(black_box(&topic), queue_id)
            });
        });
    }
    group.finish();
}

fn bench_put_topic_stats(c: &mut Criterion) {
    let mut group = c.benchmark_group("store_append_path/put_topic_stats");
    group.throughput(Throughput::Elements(1));
    let store = bench_store("store-append-stats");
    for topics in [1usize, 64] {
        let names: Vec<CheetahString> = (0..topics)
            .map(|index| CheetahString::from_string(format!("BenchStatsTopic{index}")))
            .collect();
        let stats = PutTopicStatsRecorder::new(store.store(), &names);
        group.bench_with_input(BenchmarkId::from_parameter(topics), &topics, |b, &topics| {
            let mut index = 0;
            b.iter(|| {
                index = (index + 1) % topics;
                stats.record(black_box(index), 1, 1_284);
            });
        });
    }
    group.finish();
}

criterion_group!(benches, bench_resolve_queue_offset, bench_put_topic_stats);
criterion_main!(benches);
