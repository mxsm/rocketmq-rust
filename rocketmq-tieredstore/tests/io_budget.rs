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

#[tokio::test(start_paused = true)]
async fn a_thousand_messages_need_no_per_message_metadata_writes() -> DispatchResult<()> {
    use rocketmq_store_api::DerivedRecordId;
    use rocketmq_tieredstore::TieredDispatchRequest;

    let root = tempfile::tempdir()?;
    let config = Arc::new(TieredStoreConfig {
        store_path_root_dir: root.path().into(),
        storage_provider_id: "posix".into(),
        message_index_enable: false,
        delete_file_enable: false,
        source_wal_segment_size: 4,
        ..TieredStoreConfig::default()
    });
    let context = RuntimeContext::from_current("tieredstore-io-batch");
    let metadata = Arc::new(JsonMetadataStore::new(config.clone()));
    let files = Arc::new(TieredFlatFileStore::new(
        config.clone(),
        metadata.clone(),
        PosixProvider::new(root.path().into()),
    ));
    let dispatcher = DefaultTieredDispatcher::new(
        config.clone(),
        files.clone(),
        CancellationToken::new(),
        context.root_group().clone(),
    );
    dispatcher.start().await?;
    for i in 0..1_000 {
        let record = DerivedRecordId::try_new(config.source_epoch, i * 4, 4).unwrap();
        dispatcher
            .dispatch_derived(
                record,
                TieredDispatchRequest {
                    topic: "Budget".into(),
                    queue_id: 0,
                    queue_offset: i as i64,
                    commit_log_offset: (i * 4) as i64,
                    message_size: 4,
                    tags_code: 1,
                    store_timestamp: i as i64,
                    keys: None,
                    uniq_key: None,
                    offset_id: None,
                    sys_flag: 0,
                    body: Some(bytes::Bytes::from_static(b"data")),
                },
            )
            .await?;
    }
    while dispatcher
        .health()
        .cursor()
        .is_none_or(|cursor| cursor.next_offset() != 4_000)
    {
        assert!(dispatcher.health().is_ready());
        tokio::task::yield_now().await;
    }
    assert_eq!(dispatcher.metrics().messages_dispatch_total(), 1_000);
    assert_eq!(metadata.successful_persist_count(), 0);
    assert_eq!(dispatcher.health().minimum_pinned_wal_segment(), Some(0));
    let services = rocketmq_tieredstore::service::TieredServiceSet::new(context.root_group().clone());
    services.start_cleanup(config, files, CancellationToken::new()).await?;
    tokio::time::advance(std::time::Duration::from_millis(999)).await;
    tokio::task::yield_now().await;
    assert_eq!(metadata.successful_persist_count(), 0);
    tokio::time::advance(std::time::Duration::from_millis(1)).await;
    while dispatcher.health().minimum_pinned_wal_segment() != Some(4_000) {
        assert!(dispatcher.health().is_ready());
        tokio::task::yield_now().await;
    }
    assert_eq!(metadata.successful_persist_count(), 1);
    tokio::time::advance(std::time::Duration::from_secs(1)).await;
    tokio::task::yield_now().await;
    assert_eq!(metadata.successful_persist_count(), 1);
    dispatcher.shutdown().await?;
    services.shutdown().await?;
    assert_eq!(services.task_count().await, 0);
    assert_eq!(metadata.successful_persist_count(), 1);
    Ok(())
}

#[tokio::test]
async fn single_segment_pull_reads_at_most_two_ranges_without_read_ahead() -> DispatchResult<()> {
    use bytes::Bytes;
    use rocketmq_tieredstore::file::ConsumeQueueUnit;
    use rocketmq_tieredstore::DefaultTieredMessageFetcher;
    use rocketmq_tieredstore::TieredMessageFetcher;

    let root = tempfile::tempdir()?;
    let config = Arc::new(TieredStoreConfig {
        store_path_root_dir: root.path().into(),
        storage_provider_id: "posix".into(),
        read_ahead_cache_enable: false,
        ..Default::default()
    });
    let provider = PosixProvider::new(root.path().into());
    let files = Arc::new(TieredFlatFileStore::new(
        config.clone(),
        Arc::new(JsonMetadataStore::new(config.clone())),
        provider.clone(),
    ));
    let file = files.get_or_create("PullBudget".into(), 0)?;
    for index in 0..32 {
        let offset = file
            .append_commit_log(Bytes::from(vec![index as u8; 1024]), index)
            .await?;
        file.append_consume_queue(
            index,
            ConsumeQueueUnit {
                commit_log_offset: offset as i64,
                size: 1024,
                tags_code: index,
            },
            index,
        )
        .await?;
    }
    file.commit().await?;
    let fetcher = DefaultTieredMessageFetcher::new(config, files);
    let before = provider.io_snapshot();
    let pull = fetcher.get_message("PullBudget".into(), 0, 0, 32).await?;
    let reads = provider.io_snapshot().read_operations - before.read_operations;
    assert_eq!(pull.messages.len(), 32);
    for (index, message) in pull.messages.iter().enumerate() {
        assert_eq!(message.bytes.as_ref(), &[index as u8; 1024]);
        assert_eq!(message.tags_code, index as i64);
    }
    println!("single segment: 32 messages, {reads} provider reads");
    assert!(reads <= 2, "read the CQ and CommitLog once each, got {reads} reads");
    Ok(())
}

#[tokio::test]
async fn pull_group_has_one_write_per_tail_and_no_metadata_persists_during_dispatch() -> DispatchResult<()> {
    use rocketmq_observability::metrics::tiered_store::{TieredStoreMetrics, TieredStoreMetricsRecorder};
    use rocketmq_tieredstore::dispatcher::pull::PullDispatcher;
    use rocketmq_tieredstore::dispatcher::TieredTopicFilter;
    use rocketmq_tieredstore::{DefaultTieredMessageFetcher, TieredMessageFetcher};

    let root = tempfile::tempdir()?;
    let config = Arc::new(TieredStoreConfig {
        store_path_root_dir: root.path().into(),
        message_index_enable: false,
        delete_file_enable: false,
        group_commit_count: io_budget::MESSAGES as usize,
        ..Default::default()
    });
    let provider = PosixProvider::new(root.path().into());
    let metadata = Arc::new(JsonMetadataStore::new(config.clone()));
    let files = Arc::new(TieredFlatFileStore::new(
        config.clone(),
        metadata.clone(),
        provider.clone(),
    ));
    let context = RuntimeContext::from_current("pull-io");
    let metrics = Arc::new(TieredStoreMetrics::new(TieredStoreMetricsRecorder::noop()));
    let pull = PullDispatcher::new(
        config.clone(),
        files.clone(),
        Arc::new(io_budget::PullSource),
        TieredTopicFilter::new(String::new(), String::new()),
        metrics.clone(),
        context.root_group().clone(),
    )?;
    pull.start()?;
    let report = io_budget::measure(&metadata, &provider, io_budget::dispatch_pull(&pull, &metrics)).await?;
    println!("pull index=false {report:?}");
    assert_eq!(
        report,
        IoBudgetReport {
            messages: io_budget::MESSAGES,
            metadata_persists: 0,
            provider_reads: 0,
            provider_writes: 2,
            provider_bytes_written: io_budget::MESSAGES * (1024 + 20)
        }
    );
    assert!(!pull.shutdown().await?.deferred);
    assert_eq!(metadata.successful_persist_count(), 1);
    let fetcher = DefaultTieredMessageFetcher::new(config, files);
    let last = fetcher
        .get_message("TieredDispatch".into(), 0, io_budget::MESSAGES as i64 - 1, 1)
        .await?;
    assert_eq!(last.messages.len(), 1);
    assert_eq!(
        last.messages[0].bytes.as_ref(),
        &[(io_budget::MESSAGES - 1) as u8; 1024]
    );
    Ok(())
}
