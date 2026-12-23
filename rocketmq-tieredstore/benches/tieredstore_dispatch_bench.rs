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

use std::hint::black_box;
use std::sync::Arc;
use std::time::Duration;

use criterion::criterion_group;
use criterion::criterion_main;
use criterion::BenchmarkId;
use criterion::Criterion;
use criterion::Throughput;
use rocketmq_runtime::RuntimeContext;
use rocketmq_tieredstore::TieredLifecycle;
use rocketmq_tieredstore::TieredStore;
use rocketmq_tieredstore::TieredStoreConfig;

#[path = "../tests/support/io_budget.rs"]
pub mod io_budget;

struct Scenario {
    provider: &'static str,
    index: bool,
    queues: u64,
    coalesced: bool,
}

fn scenarios() -> impl Iterator<Item = Scenario> {
    ["memory", "posix"].into_iter().flat_map(|provider| {
        [false, true].into_iter().flat_map(move |index| {
            [1, 16].into_iter().map(move |queues| Scenario {
                provider,
                index,
                queues,
                coalesced: false,
            })
        })
    })
}

async fn run(scenario: &Scenario) -> io_budget::DispatchResult<u64> {
    let directory = tempfile::tempdir()?;
    let context = RuntimeContext::from_current("tieredstore-dispatch-bench");
    let source = Arc::new(io_budget::PullSource {
        messages: io_budget::MESSAGES,
        queues: scenario.queues,
    });
    let config = TieredStoreConfig {
        group_commit_count: io_budget::MESSAGES as usize,
        // 200 is not divisible by 16. Finish partial groups on their deadline.
        group_commit_timeout: if scenario.queues == 1 {
            Duration::from_secs(30)
        } else {
            Duration::from_millis(10)
        },
        store_path_root_dir: directory.path().to_path_buf(),
        storage_provider_id: scenario.provider.to_owned(),
        message_index_enable: scenario.index,
        delete_file_enable: false,
        ..TieredStoreConfig::default()
    };
    let store = TieredStore::new(config, context.root_group().clone())?
        .ok_or("invalid benchmark configuration")?
        .with_local_source(Some(source.clone()))?;
    store.load().await?;
    store.start().await?;
    let result = io_budget::dispatch_pull(
        store.pull_dispatcher().ok_or("missing pull dispatcher")?,
        &store.metrics(),
        &source,
        scenario.coalesced,
    )
    .await;
    store.shutdown().await?;
    result
}

fn bench_dispatch(criterion: &mut Criterion) {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("dispatch benchmark runtime");
    let mut group = criterion.benchmark_group("tieredstore_dispatch");
    group.throughput(Throughput::Elements(io_budget::MESSAGES));
    // Keep the original single-watermark scenario as a like-for-like baseline.
    let pull = Scenario {
        provider: "memory",
        index: false,
        queues: 1,
        coalesced: true,
    };
    for scenario in scenarios().chain([pull]) {
        let index = if scenario.index { "index_on" } else { "index_off" };
        let prefix = if scenario.coalesced { "pull_" } else { "" };
        let id = BenchmarkId::new(format!("{prefix}{}_{index}", scenario.provider), scenario.queues);
        group.bench_with_input(id, &scenario, |bencher, scenario| {
            bencher.iter(|| {
                let committed = runtime.block_on(run(scenario)).expect("committed dispatch batch");
                assert_eq!(committed, io_budget::MESSAGES);
                black_box(committed)
            });
        });
    }
    group.finish();
}

criterion_group! {
    name = benches;
    config = Criterion::default()
        .sample_size(10)
        .warm_up_time(Duration::from_millis(500))
        .measurement_time(Duration::from_secs(1));
    targets = bench_dispatch
}
criterion_main!(benches);
