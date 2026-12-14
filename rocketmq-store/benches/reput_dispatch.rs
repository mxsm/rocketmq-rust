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

//! Reput dispatch of one batch through the index and consume queue dispatchers of a real store.
//!
//! Each request carries a unique key, a `KEYS` value and tags. `index` dispatches batches of 32 or
//! 256 requests; `consume_queue` dispatches batches of 256 requests spread over 1, 16 or 256
//! queues. Offsets continue across batches as they would behind a growing CommitLog; results are
//! reported per request.

use std::sync::Arc;
use std::sync::OnceLock;
use std::time::Duration;
use std::time::Instant;

use criterion::criterion_group;
use criterion::criterion_main;
use criterion::BenchmarkId;
use criterion::Criterion;
use criterion::Throughput;
use rocketmq_runtime::RuntimeConfig;
use rocketmq_runtime::RuntimeOwner;
use rocketmq_store::test_support::consume_queue_dispatcher;
use rocketmq_store::test_support::index_dispatcher;
use rocketmq_store::test_support::BenchLocalStore;
use rocketmq_store::test_support::DispatchRequestSource;
use rocketmq_store::CommitLogDispatcher;

const MESSAGE_SIZE: i32 = 1_284;

fn runtime_owner() -> &'static RuntimeOwner {
    static OWNER: OnceLock<RuntimeOwner> = OnceLock::new();
    OWNER.get_or_init(|| {
        RuntimeOwner::plan(RuntimeConfig::server_default("reput-dispatch-bench"))
            .expect("benchmark runtime configuration is valid")
            .build()
            .expect("benchmark runtime should start")
    })
}

fn bench_store(name: &'static str) -> BenchLocalStore {
    runtime_owner().block_on(BenchLocalStore::new(
        runtime_owner().root_context().component(name),
        64 * 1024 * 1024,
    ))
}

/// Times `dispatcher` over fresh batches, excluding the time to build them.
fn dispatch_batches(
    dispatcher: &Arc<dyn CommitLogDispatcher>,
    source: &mut DispatchRequestSource,
    batch_size: usize,
    iters: u64,
) -> Duration {
    let mut elapsed = Duration::ZERO;
    for _ in 0..iters {
        let mut batch = source.next_batch(batch_size);
        let started = Instant::now();
        dispatcher.dispatch_batch(&mut batch);
        elapsed += started.elapsed();
    }
    elapsed
}

fn bench_index(c: &mut Criterion) {
    let mut group = c.benchmark_group("reput_dispatch/index");
    for batch_size in [32usize, 256] {
        let store = bench_store("reput-dispatch-index");
        let dispatcher = index_dispatcher(store.store());
        let mut source = DispatchRequestSource::new("BenchIndexTopic", 8, MESSAGE_SIZE);
        group.throughput(Throughput::Elements(batch_size as u64));
        group.bench_function(BenchmarkId::from_parameter(batch_size), |b| {
            b.iter_custom(|iters| dispatch_batches(&dispatcher, &mut source, batch_size, iters));
        });
    }
    group.finish();
}

fn bench_consume_queue(c: &mut Criterion) {
    const BATCH_SIZE: usize = 256;
    let mut group = c.benchmark_group("reput_dispatch/consume_queue");
    group.throughput(Throughput::Elements(BATCH_SIZE as u64));
    for queues in [1usize, 16, 256] {
        let store = bench_store("reput-dispatch-consume-queue");
        let dispatcher = consume_queue_dispatcher(store.store());
        let mut source = DispatchRequestSource::new("BenchConsumeQueueTopic", queues, MESSAGE_SIZE);
        group.bench_function(BenchmarkId::from_parameter(queues), |b| {
            b.iter_custom(|iters| dispatch_batches(&dispatcher, &mut source, BATCH_SIZE, iters));
        });
    }
    group.finish();
}

criterion_group!(benches, bench_index, bench_consume_queue);
criterion_main!(benches);
