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

#![recursion_limit = "256"]

//! Push concurrent consumption through the real consume service, without a Broker.
//!
//! `noop_listener` submits 256 pulled 1 KiB messages and waits until the listener saw them and the
//! result handling emptied the process queue; it reports the time per message for listener batches
//! of 1 and 32. `mark_and_attach` measures the step before the listener that marks messages
//! consuming and writes the consume start time, which copies each queued message.

use std::time::Duration;
use std::time::Instant;

use criterion::criterion_group;
use criterion::criterion_main;
use criterion::BenchmarkId;
use criterion::Criterion;
use criterion::Throughput;
use rocketmq_client_rust::test_support::PushConsumePathFixture;
use rocketmq_runtime::RuntimeConfig;
use rocketmq_runtime::RuntimeOwner;

const WORKER_THREADS: usize = 8;
const MESSAGES_PER_PULL: usize = 256;
const BODY_SIZE: usize = 1024;

fn runtime_owner() -> RuntimeOwner {
    RuntimeOwner::plan(RuntimeConfig {
        worker_threads: WORKER_THREADS,
        thread_name: "push-consume-bench".to_string(),
        ..RuntimeConfig::default()
    })
    .expect("benchmark runtime configuration is valid")
    .build()
    .expect("benchmark runtime should start")
}

fn bench_noop_listener(c: &mut Criterion) {
    let mut group = c.benchmark_group("client_push_consume_path/noop_listener");
    group.throughput(Throughput::Elements(MESSAGES_PER_PULL as u64));
    group.measurement_time(Duration::from_secs(5));
    for batch in [1u32, 32] {
        let owner = runtime_owner();
        let mut fixture = PushConsumePathFixture::start(owner.root_context().component("push-consume"), batch);
        group.bench_function(BenchmarkId::from_parameter(format!("batch{batch}")), |b| {
            b.iter_custom(|iters| {
                owner.block_on(async {
                    let mut elapsed = Duration::ZERO;
                    for _ in 0..iters {
                        let pulled = fixture.pull(MESSAGES_PER_PULL, BODY_SIZE).await;
                        let started = Instant::now();
                        fixture.consume(pulled).await;
                        elapsed += started.elapsed();
                    }
                    elapsed
                })
            });
        });
        owner.block_on(fixture.shutdown());
    }
    group.finish();
}

fn bench_mark_and_attach(c: &mut Criterion) {
    let mut group = c.benchmark_group("client_push_consume_path/mark_and_attach");
    for count in [1usize, 32] {
        let owner = runtime_owner();
        let mut fixture = PushConsumePathFixture::start(owner.root_context().component("push-consume-mark"), 1);
        group.throughput(Throughput::Elements(count as u64));
        group.bench_function(BenchmarkId::from_parameter(count), |b| {
            b.iter_custom(|iters| {
                owner.block_on(async {
                    let mut elapsed = Duration::ZERO;
                    for _ in 0..iters {
                        let mut pulled = fixture.pull(count, BODY_SIZE).await;
                        let started = Instant::now();
                        pulled.mark_and_attach(1_700_000_000_000).await;
                        elapsed += started.elapsed();
                        std::hint::black_box(pulled.messages());
                    }
                    elapsed
                })
            });
        });
        owner.block_on(fixture.shutdown());
    }
    group.finish();
}

criterion_group!(benches, bench_noop_listener, bench_mark_and_attach);
criterion_main!(benches);
