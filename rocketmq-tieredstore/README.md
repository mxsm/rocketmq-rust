# rocketmq-tieredstore

[![Crates.io](https://img.shields.io/crates/v/rocketmq-tieredstore.svg)](https://crates.io/crates/rocketmq-tieredstore)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](../LICENSE-APACHE)

`rocketmq-tieredstore` is the tiered storage layer for the
[rocketmq-rust](https://github.com/mxsm/rocketmq-rust) workspace. It provides a
broker-facing dispatch and fetch model for moving older or policy-selected
messages into a secondary storage layer while preserving RocketMQ queue-offset,
timestamp, and key-query semantics.

The crate includes a `TieredStore` composition root, async dispatch pipeline,
logical message fetcher, flat-file segment model, JSON metadata store, POSIX and
in-memory providers, recovery and cleanup services, and an integration boundary
used by `rocketmq-store`.

[中文文档](README-zh_cn.md)

## Architecture

The broker publishes an exclusive end offset for each local ConsumeQueue.
Workers read queue entries and encoded CommitLog records through
`LocalQueueSource`. A slow provider can delay a queue without holding up
local dispatch.

```text
Local reput -> queue watermarks -> pull workers -> tiered CommitLog + ConsumeQueue
                                       |                         |
                                  local source             index + metadata
```

`TieredStore` owns the dispatcher, fetcher, recovery and cleanup services.
`JsonMetadataStore` checkpoints queue ends and segment metadata. Index files
hold the message keys. The bundled providers use POSIX files or memory. A store
binds its provider to its task group, and `PosixProvider` then runs each file
operation as one call on a bounded blocking executor.

## Capabilities

- Dispatch message bodies and queue metadata into tiered CommitLog and
  ConsumeQueue segments.
- Preserve RocketMQ logical queue offsets through fixed-size 20-byte
  ConsumeQueue units.
- Query tiered messages by queue offset, store timestamp boundary, key, or
  unique key.
- Recover topic, queue and segment metadata and reopen key indexes.
- Recover flat files after restart and reconcile half-committed segment sizes
  against the provider's real segment size.
- Clean expired segments and index metadata according to retention settings.
- Choose tiered storage policy with `TieredStorageLevel`.
- Use POSIX file storage for durable local tiered data.
- Use the in-memory provider for tests, examples, and custom embedding.
- Integrate with `rocketmq-store` through the tiered CommitLog dispatcher
  adapter.

## Quick Start

Build the crate from the workspace root:

```bash
cargo build -p rocketmq-tieredstore
```

Use it as a workspace dependency:

```toml
[dependencies]
rocketmq-tieredstore = { path = "../rocketmq-tieredstore" }
```

Configuration migration: rename `tieredStoreConfig.backendProvider` to
`tieredStoreConfig.storageProviderId`. The old key is ignored, leaving the default
`"posix"` provider unless the new key is set.

For an embedded writer, supply a local source before calling `load` and
`start`. The source exposes a queue range, a time lookup, queue units and
encoded records. Notify the dispatcher after making records available locally.

```rust
let store = store.with_local_source(Some(source))?;
store.load().await?;
store.start().await?;
let pull = store.pull_dispatcher().expect("source attached");
pull.watermarks().notify("ExampleTopic", 0, 1);
```

The notification makes offset zero eligible for upload. It returns before
the upload completes. The [complete example](examples/basic_memory_tieredstore.rs)
sets `group_commit_count` to one, waits for the commit and verifies the bytes.

```bash
cargo run -p rocketmq-tieredstore --example basic_memory_tieredstore
```

Use the default POSIX provider for local durable tiered data:

```rust
use rocketmq_runtime::TaskGroup;
use rocketmq_store_api::StoreError;
use rocketmq_tieredstore::{TieredStorageLevel, TieredStore, TieredStoreConfig};

# async fn open(parent_task_group: TaskGroup) -> Result<(), StoreError> {
let Some(store) = TieredStore::new(
    TieredStoreConfig {
        storage_level: TieredStorageLevel::Force,
        storage_provider_id: "posix".to_owned(),
        store_path_root_dir: "./store/tieredstore".into(),
        ..TieredStoreConfig::default()
    },
    parent_task_group,
)? else {
    return Ok(());
};
# let _ = store;
# Ok(())
# }
```

These functions take a `TaskGroup` derived from an application's `RuntimeOwner` child scope.
After store shutdown, the application awaits its owned tasks and shuts down the owner.
`TieredStore::new` returns `Ok(None)` for disabled, invalid or unsupported configurations;
do not treat every `None` as successful initialization. Use `TieredProviderOpenPlan` and
`TieredStoreFactory` to separate deterministic validation from provider I/O.

Storage levels also control `TieredReadPolicy`: `NotInDisk` selects tiered reads when local data
is missing; `NotInMem` selects tiered reads when local data is not memory-resident; `Force` prefers
tiered reads. Explicit `force_local` / `remote_only` contexts override that selection.
Level names alone do not define when local messages are deleted.

## Feature Flags

| Feature | Default | Description |
| --- | --- | --- |
| `posix-provider` | yes | Compatibility flag; the POSIX provider is currently compiled unconditionally. |
| `memory-provider` | yes | Compatibility flag; the memory provider is currently compiled unconditionally. |
| `serde` | yes | Enables JSON metadata serialization and deserialization. |
| `rocketmq-store-integration` | no | Compatibility marker; the store adapter is selected by `rocketmq-store/tieredstore`. |
| `otel-metrics` | no | Enables tiered-store metric instruments. |

The default feature set is `["posix-provider", "memory-provider", "serde"]`.

## Storage Levels

| Level | Meaning |
| --- | --- |
| `Disable` | Tiered storage dispatch is disabled. |
| `NotInDisk` | Tiered storage is enabled for data no longer expected in disk-level local storage. |
| `NotInMem` | Tiered storage is enabled for data no longer expected in memory-level local storage. |
| `Force` | Tiered storage dispatch is forced for eligible requests. |

`TieredStorageLevel::check` compares levels by policy strength, and
`TieredStorageLevel::enabled` determines whether dispatch accepts valid
requests.

## Core API Surface

| Area | Important Types |
| --- | --- |
| Composition | `TieredStore`, `TieredStoreConfig`, `TieredStorageLevel`, `TieredLifecycle` |
| Dispatch | `LocalQueueSource`, `PullDispatcher`, `QueueWatermarks`, `QueueState` |
| Fetch | `TieredMessageFetcher`, `DefaultTieredMessageFetcher`, `TieredGetMessageResult`, `TieredQueryResult` |
| Flat files | `TieredFlatFileStore`, `TieredFlatFile`, `TieredFileSegment`, `FileSegmentType`, `FileSegmentStatus` |
| Segments | `CommitLogSegment`, `ConsumeQueueSegment`, `IndexFileSegment`, `ConsumeQueueUnit`, `TieredIndexEntry` |
| Metadata | `TieredMetadataStore`, `JsonMetadataStore`, `TopicMetadata`, `TopicQueueMetadata`, `FileSegmentMetadata` |
| Providers | `TieredStoreProvider`, `ProviderKind`, `PosixProvider`, `MemoryProvider` |
| Services | `CommitLogRecoverService`, `TieredRecoverResult`, cleanup service set |

FileSegment API migration: the `FileSegment` trait is now declared directly with
`#[trait_variant::make(Send)]`, and the previously generated source trait
`rocketmq_tieredstore::file::file_segment::FileSegmentInner` has been removed. Replace
any import, implementation, or generic-bound reference to `FileSegmentInner` with the
canonical `rocketmq_tieredstore::FileSegment`. The retained trait requires the
implementing type and its asynchronous futures to be `Send`; an implementation that
relied on a non-`Send` future must be adapted, because an alias for the old name would
not preserve that contract.

### Provider API migration (unreleased)

`rocketmq_tieredstore::provider::TieredStoreProviderInner` is removed.
Replace it in imports, `impl` headers, and generic bounds with
`rocketmq_tieredstore::TieredStoreProvider`. This breaks source compatibility: the
retained trait requires implementations and returned futures to be `Send`.
Non-`Send` implementations or futures must be adapted; an alias would not preserve
the old contract. The existing `Sync + Clone + 'static` bounds remain in place.

## Data Model

### Write Path

1. Local reput publishes a queue end. Repeated notifications coalesce.
2. A worker resumes at the committed tiered queue end. A new queue starts
   at the local offset for two minutes ago, bounded by the available range.
3. Workers share `maxBufferedBytes` (64 MiB by default). A single larger
   message is uploaded alone while nothing else is buffered. Each queue commits
   on the first limit reached, 4,096 messages, 4 MiB or 30 seconds by default.
4. The worker appends the CommitLog group and its ConsumeQueue units, then
   indexes the keys when enabled. Group key values share one text and the
   group's topic and queue are supplied to the index once. The slot table of
   the open index file stays in memory: 8 bytes for each of the
   `indexFileMaxHashSlotNum` slots, or 40 MB by default. A checkpoint syncs
   both tails before publishing their metadata.
5. A transient error triggers per-queue backoff. The retry replaces an
   interrupted write and any uncommitted tail left by a crash. An object
   that lost committed bytes, or that another writer extended, blocks that
   queue. A missing local range is recorded as a gap before uploads resume
   in a new segment.

### Broker role changes

Only a master runs upload workers. On demotion the broker stops reading new
messages, drains buffered groups within `shutdownDrainTimeout`, checkpoints
the queue ends and releases its tiered WAL pin. An interrupted group can be
replayed from the local log on promotion. A slave can serve tiered reads from
its local checkpoint. It never discovers queues by scanning shared storage.

A promoted broker resumes from its own tiered metadata. Without that metadata
it starts at the offset for **two minutes ago**, bounded by local retention.
It cannot guarantee continuity with uploads from the previous master. Remote
metadata and writer fencing are deferred to the object storage phase. A role
change alone cannot protect shared objects against a split brain.

### Read Path

`DefaultTieredMessageFetcher` resolves reads through the flat-file store:

- `get_message` reads ConsumeQueue units and then CommitLog ranges.
- `get_message_timestamp` extracts store timestamp data from message bytes.
- `get_offset_by_time` and `get_offset_by_time_with_boundary` resolve lower or
  upper queue-offset boundaries by timestamp.
- `query_message` uses tiered index entries to fetch messages by normal key or
  unique key.

### Segment Layout

Segment paths follow the topic/queue/segment-type/base-offset model:

```text
<topic>/<queue-id>/commitlog/<base-offset>
<topic>/<queue-id>/consumequeue/<base-offset>
```

Metadata is persisted at:

```text
<store_path_root_dir>/config/tieredStoreMetadata.json
```

## Integration With `rocketmq-store`

The store adapter supplies the local queue source and protects the earliest
unuploaded CommitLog segment. Until the first reliable checkpoint it protects
all local segments.
A standalone store without a local source can recover and serve reads.

### Runtime Information

The broker runtime information shows the current state of the queues and counts
faults since the last start. With `otel-metrics`, the metric
`rocketmq_tiered_store_events_total` counts the same faults by its `event` label.

| Runtime key | `event` | Meaning |
| --- | --- | --- |
| `tieredDispatchReady` | | `false` while a queue is blocked. |
| `tieredObjectUnboundQueues` | | Queues that are not copied to object storage because their topic has no binding. |
| `tieredBlockedQueues` | | Queues that wait for an operator. |
| `tieredBackoffQueues` | | Queues that wait for their next retry. |
| `tieredDegradedQueues` | | Queues with a gap in the tiered data. |
| `tieredCommitFailures` | `commit_failure` | Uploads that failed and are retried. |
| `tieredQueueGaps` | `queue_gap` | Local ranges lost before their upload. |
| `tieredReadGapSkips` | `read_gap_skip` | Reads moved past messages that neither store holds. |
| `tieredLineageRepairs` | `lineage_repair` | Queues uploaded again after a fork. |
| `tieredUploadCrcFailures` | `upload_crc_failure` | Corrupted local messages that blocked a queue. |
| `tieredReadCrcFailures` | `read_crc_failure` | Corrupted messages read from the tiered store. |
| `tieredCleanupFailures` | `cleanup_failure` | Cleanup passes with an error. |
| `tieredCleanupConsecutiveFailures` | | Failed passes since the last success. |
| `tieredCleanupLastError` | | Error code of the last failed pass. |

## Reliability and Recovery

- Pull dispatch is the only upload path. Old configuration files still load.
  The keys `dispatchMode`, `maxPendingTasks`, `maxPendingBytes`, `retryLedger*`,
  `sourceEpoch` and `sourceWalSegmentSize` are ignored.
- Startup recovers existing flat files and indexes. After successful recovery
  it removes `config/tieredDispatchProgress.bin` and logs the removal once.
- Shutdown allows up to `shutdownDrainTimeout` for buffered groups and then
  flushes metadata. Known unfinished queues resume from local data on restart.
- The broker protects unuploaded bytes during normal expiry. Forced cleanup
  may create a gap. Reads in a gap move to the next readable offset.

## Crate Layout

```text
rocketmq-tieredstore/
  src/config.rs                 storage policy, provider selection, retention, read-ahead settings
  src/store.rs                  TieredStore composition root and lifecycle wiring
  src/dispatcher/               local source, watermarks and pull workers
  src/fetcher/                  queue-offset, timestamp, and key query fetcher
  src/file/                     flat files, CommitLog, ConsumeQueue, Index segments
  src/metadata/                 JSON metadata store and metadata records
  src/provider/                 POSIX and memory segment providers
  src/service/                  recovery and cleanup background services
  examples/                     runnable in-memory tiered store example
  tests/                        POSIX persistence and recovery tests
  benches/                      tieredstore benchmark target
```

## Development

Useful checks while working on this crate:

```bash
cargo test -p rocketmq-tieredstore --lib
cargo test -p rocketmq-tieredstore --test posix_persistence_tests
cargo fmt -p rocketmq-tieredstore -- --check
```

Run the benchmark target when working on segment IO, dispatch throughput, or
fetch performance:

```bash
cargo bench -p rocketmq-tieredstore --bench tieredstore_bench
cargo bench -p rocketmq-tieredstore --bench tieredstore_dispatch_bench
```

Run broader workspace validation when changing provider traits, dispatch
semantics, or `rocketmq-store` integration behavior.

## Design Boundaries

- This crate implements the tiered storage layer, not the broker process.
- Bundled providers are POSIX files and in-memory storage. Remote object-store
  providers can be added behind `TieredStoreProvider`.
- Metadata currently uses `JsonMetadataStore` when the `serde` feature is
  enabled.
- The local source must keep encoded records available until checkpointed.
- The `rocketmq-store` integration is deliberately an adapter boundary so the
  tiered store remains independently testable.

## License

Licensed under the Apache License, Version 2.0. See
[`LICENSE-APACHE`](../LICENSE-APACHE) for details.
