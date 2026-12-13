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

//! Async send admission and callback execution through the real client code, without a Broker.
//!
//! `submit_noop` goes through the producer's backpressure semaphores, task spawn and completion,
//! and the callback executor; the send itself does no I/O. Each sample reports the time per send
//! with 1, 4 or 8 tasks submitting at once on an 8-worker runtime.

use std::sync::Arc;
use std::time::Duration;
use std::time::Instant;

use criterion::criterion_group;
use criterion::criterion_main;
use criterion::BenchmarkId;
use criterion::Criterion;
use criterion::Throughput;
use rocketmq_client_rust::test_support::AsyncSendPathFixture;
use rocketmq_client_rust::test_support::CallbackExecutorBenchProbe;
use rocketmq_runtime::RuntimeConfig;
use rocketmq_runtime::RuntimeOwner;

const WORKER_THREADS: usize = 8;
const MESSAGE_LEN: usize = 1024;

fn runtime_owner(name: &str) -> RuntimeOwner {
    RuntimeOwner::plan(RuntimeConfig {
        worker_threads: WORKER_THREADS,
        thread_name: name.to_string(),
        ..RuntimeConfig::default()
    })
    .expect("benchmark runtime configuration is valid")
    .build()
    .expect("benchmark runtime should start")
}

/// Splits `total` operations over `tasks` submitters as evenly as possible.
fn share(total: u64, tasks: usize, index: usize) -> u64 {
    let tasks = tasks as u64;
    total / tasks + u64::from((index as u64) < total % tasks)
}

fn bench_submit_noop(c: &mut Criterion) {
    let mut group = c.benchmark_group("client_async_send_path");
    group.throughput(Throughput::Elements(1));
    group.measurement_time(Duration::from_secs(5));
    for tasks in [1usize, 4, 8] {
        let owner = runtime_owner("async-send-bench");
        let fixture = Arc::new(AsyncSendPathFixture::new(owner.root_context().component("async-send")));
        group.bench_with_input(BenchmarkId::new("submit_noop", tasks), &tasks, |b, &tasks| {
            b.iter_custom(|iters| {
                let fixture = Arc::clone(&fixture);
                owner.block_on(async move {
                    let target = fixture.completed() + iters as usize;
                    let started = Instant::now();
                    let mut submitters = tokio::task::JoinSet::new();
                    for index in 0..tasks {
                        let fixture = Arc::clone(&fixture);
                        let count = share(iters, tasks, index);
                        submitters.spawn(async move {
                            for _ in 0..count {
                                fixture
                                    .submit_noop(MESSAGE_LEN)
                                    .await
                                    .expect("the running producer admits the send");
                            }
                        });
                    }
                    while let Some(result) = submitters.join_next().await {
                        result.expect("submitter task should not panic");
                    }
                    fixture.wait_completed(target).await;
                    started.elapsed()
                })
            });
        });
        owner.block_on(fixture.shutdown());
    }
    group.finish();
}

fn bench_callback(c: &mut Criterion) {
    let mut group = c.benchmark_group("client_async_send_path");
    group.throughput(Throughput::Elements(1));
    for tasks in [1usize, 8] {
        let owner = runtime_owner("callback-bench");
        let probe = CallbackExecutorBenchProbe::new(num_cpus::get());
        group.bench_with_input(BenchmarkId::new("callback", tasks), &tasks, |b, &tasks| {
            b.iter_custom(|iters| {
                let probe = probe.clone();
                owner.block_on(async move {
                    let started = Instant::now();
                    let mut callers = tokio::task::JoinSet::new();
                    for index in 0..tasks {
                        let probe = probe.clone();
                        let count = share(iters, tasks, index);
                        callers.spawn(async move {
                            for _ in 0..count {
                                probe.execute(async {}).await.expect("the executor is running");
                            }
                        });
                    }
                    while let Some(result) = callers.join_next().await {
                        result.expect("callback task should not panic");
                    }
                    started.elapsed()
                })
            });
        });
        owner.block_on(probe.shutdown(Duration::from_secs(5)));
    }
    group.finish();
}

criterion_group!(benches, bench_submit_noop, bench_callback);
criterion_main!(benches);
