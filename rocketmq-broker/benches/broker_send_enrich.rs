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

//! The Broker-owned property work of one single-message send: region and trace switch, unique
//! key, cluster name, transaction id and recall handle, for a plain message and for a message
//! with a timer delay. Copying the input message is not measured.

use criterion::criterion_group;
use criterion::criterion_main;
use criterion::BatchSize;
use criterion::Criterion;
use criterion::Throughput;
use rocketmq_broker::test_support::SendEnrichFixture;

fn bench_send_enrich(c: &mut Criterion) {
    let mut group = c.benchmark_group("broker_send_enrich");
    group.throughput(Throughput::Elements(1));
    let fixture = SendEnrichFixture::default();
    for (name, template) in [
        ("plain", SendEnrichFixture::plain_message()),
        ("timer", SendEnrichFixture::timer_message()),
    ] {
        group.bench_function(name, |b| {
            b.iter_batched_ref(
                || template.clone(),
                |message| fixture.enrich(message),
                BatchSize::SmallInput,
            );
        });
    }
    group.finish();
}

criterion_group!(benches, bench_send_enrich);
criterion_main!(benches);
