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

use std::sync::Arc;

use rocketmq_runtime::RuntimeContext;
use rocketmq_tieredstore::DefaultTieredDispatcher;
use rocketmq_tieredstore::JsonMetadataStore;
use rocketmq_tieredstore::PosixProvider;
use rocketmq_tieredstore::PosixProviderIoSnapshot;
use rocketmq_tieredstore::TieredDispatcher;
use rocketmq_tieredstore::TieredFlatFileStore;
use rocketmq_tieredstore::TieredStoreConfig;
use tokio_util::sync::CancellationToken;

#[path = "support/io_budget.rs"]
mod io_budget;

use io_budget::DispatchResult;
use io_budget::IoBudgetReport;

async fn posix_report(index: bool) -> DispatchResult<IoBudgetReport> {
    let root = tempfile::tempdir()?;
    let config = Arc::new(TieredStoreConfig {
        store_path_root_dir: root.path().to_path_buf(),
        storage_provider_id: "posix".into(),
        message_index_enable: index,
        delete_file_enable: false,
        ..TieredStoreConfig::default()
    });
    let context = RuntimeContext::from_current("tieredstore-io-budget");
    let provider = PosixProvider::new(root.path().to_path_buf());
    let metadata = Arc::new(JsonMetadataStore::new(config.clone()));
    let files = Arc::new(TieredFlatFileStore::new(
        config.clone(),
        metadata.clone(),
        provider.clone(),
    ));
    let dispatcher = DefaultTieredDispatcher::new(
        config.clone(),
        files,
        CancellationToken::new(),
        context.root_group().clone(),
    );
    dispatcher.start().await?;
    let result = io_budget::measure(&metadata, &provider, io_budget::dispatch(&dispatcher, &config, 1)).await;
    dispatcher.shutdown().await?;
    result
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "on-demand POSIX I/O measurement"]
async fn io_budget_report() -> DispatchResult<()> {
    for index in [false, true] {
        let report = posix_report(index).await?;
        println!(
            "index={index} n={} metadata_persists/msg={:.2} provider_reads/msg={:.2} provider_writes/msg={:.2} bytes_written/msg={:.2}",
            report.messages, report.metadata_persists_per_message(), report.provider_reads_per_message(),
            report.provider_writes_per_message(),report.provider_bytes_written_per_message()
        );
    }
    Ok(())
}

#[test]
fn report_uses_counter_deltas_and_fractional_per_message_costs() {
    let before = PosixProviderIoSnapshot {
        read_operations: 21,
        write_operations: 15,
        bytes_written: 2048,
        ..Default::default()
    };
    let after = PosixProviderIoSnapshot {
        read_operations: 24,
        write_operations: 24,
        bytes_written: 6656,
        ..Default::default()
    };
    let report = IoBudgetReport::between(4, (100, before), (110, after));
    assert_eq!(
        report,
        IoBudgetReport {
            messages: 4,
            metadata_persists: 10,
            provider_reads: 3,
            provider_writes: 9,
            provider_bytes_written: 4608
        }
    );
    assert_eq!(report.metadata_persists_per_message(), 2.5);
    assert_eq!(report.provider_reads_per_message(), 0.75);
    assert_eq!(report.provider_writes_per_message(), 2.25);
    assert_eq!(report.provider_bytes_written_per_message(), 1152.0);
    assert_eq!(
        IoBudgetReport::between(0, (100, before), (100, before)).provider_reads_per_message(),
        0.0
    );
}
