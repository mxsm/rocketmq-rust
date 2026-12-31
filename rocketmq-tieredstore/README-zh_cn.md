# rocketmq-tieredstore

[![Crates.io](https://img.shields.io/crates/v/rocketmq-tieredstore.svg)](https://crates.io/crates/rocketmq-tieredstore)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](../LICENSE-APACHE)

`rocketmq-tieredstore` 是
[rocketmq-rust](https://github.com/mxsm/rocketmq-rust) 工作区的分级存储层。它提供面向 broker 的
dispatch 与 fetch 模型，用于把较旧消息或符合策略的消息移动到二级存储，同时保持 RocketMQ 的 queue offset、timestamp 和 key query 语义。

该 crate 包含 `TieredStore` 组合根、异步 dispatch 流水线、逻辑消息 fetcher、flat-file segment 模型、JSON metadata store、POSIX 和 memory provider、恢复与清理服务，以及 `rocketmq-store` 使用的集成边界。

[English](README.md)

## 架构

Broker 为每个本地 ConsumeQueue 发布下一条待写消息的位点。后台任务通过
`LocalQueueSource` 读取消费队列条目和完整的 CommitLog 记录。存储端写入变慢时，
受影响的队列独立等待，本地派发可以继续。

```text
本地 reput -> 队列水位 -> 拉取任务 -> 分层 CommitLog 和 ConsumeQueue
                             |                    |
                         本地数据源            索引和元数据
```

`TieredStore` 负责派发、读取、恢复和清理。队列位点和段信息由 `JsonMetadataStore` 持久化，
消息键保存在索引文件中。内置存储后端支持 POSIX 文件和内存。

## 能力

- 将消息体和队列元数据分发到 tiered CommitLog 与 ConsumeQueue segments。
- 通过固定 20 字节的 ConsumeQueue unit 保持 RocketMQ 逻辑 queue offset。
- 按 queue offset、store timestamp boundary、key 或 unique key 查询 tiered messages。
- 恢复 Topic、队列和段的元数据，重新打开索引文件。
- 重启后恢复 flat files，并根据 provider 的真实 segment size 修正半提交 segment metadata。
- 按保留策略清理过期 segment 和 index metadata。
- 通过 `TieredStorageLevel` 选择分级存储策略。
- 使用 POSIX 文件存储本地持久化 tiered data。
- 使用 memory provider 支持测试、示例和自定义嵌入。
- 通过 tiered CommitLog dispatcher adapter 与 `rocketmq-store` 集成。

## 快速开始

在工作区根目录构建该 crate：

```bash
cargo build -p rocketmq-tieredstore
```

作为工作区依赖使用：

```toml
[dependencies]
rocketmq-tieredstore = { path = "../rocketmq-tieredstore" }
```

配置迁移：将 `tieredStoreConfig.backendProvider` 改为
`tieredStoreConfig.storageProviderId`。旧键会被忽略；未设置新键时使用默认的 `"posix"` provider。

嵌入使用时，在 `load` 和 `start` 之前传入本地数据源。数据源提供队列范围、按时间查询位点、
读取消费队列条目和读取完整消息的能力。消息在本地可读后，通知派发器新的队列末尾。

```rust
let store = store.with_local_source(Some(source))?;
store.load().await?;
store.start().await?;
let pull = store.pull_dispatcher().expect("source attached");
pull.watermarks().notify("ExampleTopic", 0, 1);
```

这里的 1 表示位点 0 已可上传。通知返回时，上传可能仍在进行。
[完整示例](examples/basic_memory_tieredstore.rs) 将 `group_commit_count` 设为 1，
等待提交后读回并核对消息。

```bash
cargo run -p rocketmq-tieredstore --example basic_memory_tieredstore
```

使用默认 POSIX provider 保存本地持久化 tiered data：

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

这些函数接收由应用 `RuntimeOwner` 子作用域派生的 `TaskGroup`。
应用负责在存储关闭后等待任务退出并关闭所有者。`TieredStore::new` 返回 `Ok(None)`
不仅可能表示已禁用，还可能表示配置无效或提供程序不受支持；不能将其一律视为初始化成功。
需要区分配置校验与 I/O 的调用方可使用 `TieredProviderOpenPlan` 和 `TieredStoreFactory`。

存储级别还用于 `TieredReadPolicy`：`NotInDisk` 在本地数据缺失时读取分层存储，
`NotInMem` 在本地数据不驻留内存时读取分层存储，`Force` 优先读取分层存储。
显式的 `force_local` / `remote_only` 上下文覆盖该选择；
不能仅依据级别名称推断消息何时从本地删除。

## Feature Flags

| Feature | 默认 | 说明 |
| --- | --- | --- |
| `posix-provider` | 是 | 兼容特性；当前 POSIX 提供程序始终编译。 |
| `memory-provider` | 是 | 兼容特性；当前内存提供程序始终编译。 |
| `serde` | 是 | 启用 JSON metadata 序列化与反序列化。 |
| `rocketmq-store-integration` | 否 | 兼容标记；存储适配器由 `rocketmq-store/tieredstore` 选择。 |
| `otel-metrics` | 否 | 启用分层存储指标工具。 |

默认 feature set 为 `["posix-provider", "memory-provider", "serde"]`。

## Storage Levels

| Level | 含义 |
| --- | --- |
| `Disable` | 禁用 tiered storage dispatch。 |
| `NotInDisk` | 对不再期望存在于本地磁盘层的数据启用 tiered storage。 |
| `NotInMem` | 对不再期望存在于本地内存层的数据启用 tiered storage。 |
| `Force` | 对符合条件的 request 强制执行 tiered storage dispatch。 |

`TieredStorageLevel::check` 按策略强度比较等级，`TieredStorageLevel::enabled` 决定 dispatch 是否接收有效请求。

## 核心 API

| 领域 | 重要类型 |
| --- | --- |
| 组合根 | `TieredStore`, `TieredStoreConfig`, `TieredStorageLevel`, `TieredLifecycle` |
| Dispatch | `LocalQueueSource`, `PullDispatcher`, `QueueWatermarks`, `QueueState` |
| Fetch | `TieredMessageFetcher`, `DefaultTieredMessageFetcher`, `TieredGetMessageResult`, `TieredQueryResult` |
| Flat files | `TieredFlatFileStore`, `TieredFlatFile`, `TieredFileSegment`, `FileSegmentType`, `FileSegmentStatus` |
| Segments | `CommitLogSegment`, `ConsumeQueueSegment`, `IndexFileSegment`, `ConsumeQueueUnit`, `TieredIndexEntry` |
| Metadata | `TieredMetadataStore`, `JsonMetadataStore`, `TopicMetadata`, `TopicQueueMetadata`, `FileSegmentMetadata` |
| Providers | `TieredStoreProvider`, `ProviderKind`, `PosixProvider`, `MemoryProvider` |
| Services | `CommitLogRecoverService`, `TieredRecoverResult`, cleanup service set |

FileSegment API 迁移：`FileSegment` trait 现在直接通过
`#[trait_variant::make(Send)]` 声明，之前生成的源 trait
`rocketmq_tieredstore::file::file_segment::FileSegmentInner` 已被移除。请将对
`FileSegmentInner` 的 import、实现或泛型约束引用替换为规范的
`rocketmq_tieredstore::FileSegment`。保留的 trait 要求实现类型及其异步 future 均为
`Send`；依赖非 `Send` future 的实现需要相应调整，因为为旧名称提供别名无法保留该约定。

### Provider API 迁移（尚未发布）

移除 `rocketmq_tieredstore::provider::TieredStoreProviderInner`。
请将导入、`impl` 声明和泛型约束中的旧名称替换为 `rocketmq_tieredstore::TieredStoreProvider`。
这会破坏源码兼容性：保留的 trait 要求实现类型和返回的 future 满足 `Send`。
依赖非 `Send` 类型或 future 的实现需要适配；保留旧名称的别名也无法维持原有契约。
现有的 `Sync + Clone + 'static` 约束不变。

## 数据模型

### 写入路径

1. 本地 reput 发布队列末尾，同一队列的多次通知可以合并。
2. 后台任务从分层消费队列的已提交末尾继续读取。新队列从两分钟前的本地位点开始，起点限制在本地可用范围内。
3. 所有队列共享 `maxBufferedBytes`，默认 64 MiB。单条消息超过该值时，等缓冲区清空后单独上传。每个队列在条数、字节数或等待时间任一达到上限时提交，默认值分别为 4,096 条、4 MiB 和 30 秒。
4. 按批写入 CommitLog 和 ConsumeQueue，启用索引时再写入消息键。当前索引文件的槽位表保存在内存中，`indexFileMaxHashSlotNum` 中每个槽位占 8 字节，默认共 40 MB。持久化元数据前先同步两类文件。
5. 遇到临时错误时，受影响的队列独立退避。重试会覆盖中断的写入和崩溃后残留的未提交尾部。已提交数据缺失，或对象被其他写入方追加时，该队列停止重试。本地数据缺失时，先记录空洞，再开新段继续上传。

### 读取路径

`DefaultTieredMessageFetcher` 通过 flat-file store 解析读取：

- `get_message` 先读取 ConsumeQueue units，再读取 CommitLog ranges。
- `get_message_timestamp` 从消息字节中提取 store timestamp。
- `get_offset_by_time` 和 `get_offset_by_time_with_boundary` 按 timestamp 解析 lower 或 upper queue-offset boundary。
- `query_message` 使用 tiered index entries 按普通 key 或 unique key 获取消息。

### Segment 布局

Segment 路径遵循 topic/queue/segment-type/base-offset 模型：

```text
<topic>/<queue-id>/commitlog/<base-offset>
<topic>/<queue-id>/consumequeue/<base-offset>
```

Metadata 持久化在：

```text
<store_path_root_dir>/config/tieredStoreMetadata.json
```

## 与 `rocketmq-store` 集成

Store 适配器提供本地数据源，并保护最早一条未上传消息所在的 CommitLog 段。
首次获得可靠位点前，所有本地段均受保护。
没有绑定本地数据源的独立实例仍可恢复数据并提供读取服务。

### 运行时信息

Broker 运行时信息显示队列的当前状态，以及本次启动以来的故障次数。启用 `otel-metrics` 后，指标 `rocketmq_tiered_store_events_total` 按 `event` 标签统计同样的故障。

| 运行时信息键 | `event` | 含义 |
| --- | --- | --- |
| `tieredDispatchReady` | | 有队列阻塞时为 `false`。 |
| `tieredObjectUnboundQueues` | | 主题缺少绑定、因此不会复制到对象存储的队列数。 |
| `tieredBlockedQueues` | | 需要人工处理的队列数。 |
| `tieredBackoffQueues` | | 等待下次重试的队列数。 |
| `tieredDegradedQueues` | | 分层数据中有空洞的队列数。 |
| `tieredCommitFailures` | `commit_failure` | 上传失败并等待重试的次数。 |
| `tieredQueueGaps` | `queue_gap` | 本地消息在上传前丢失的区间数。 |
| `tieredReadGapSkips` | `read_gap_skip` | 读取时跳过两侧都没有的消息的次数。 |
| `tieredLineageRepairs` | `lineage_repair` | 数据分叉后重新上传的队列数。 |
| `tieredUploadCrcFailures` | `upload_crc_failure` | 本地消息损坏并使队列阻塞的次数。 |
| `tieredReadCrcFailures` | `read_crc_failure` | 从分层存储读到损坏消息的次数。 |
| `tieredCleanupFailures` | `cleanup_failure` | 出错的清理轮次数。 |
| `tieredCleanupConsecutiveFailures` | | 上次成功以来连续失败的轮次数。 |
| `tieredCleanupLastError` | | 最近一次失败的错误码。 |

## 可靠性与恢复

- 上传统一使用拉取模式。旧配置文件仍可加载，`dispatchMode`、`maxPendingTasks`、`maxPendingBytes`、`retryLedger*`、`sourceEpoch` 和 `sourceWalSegmentSize` 会被忽略。
- 启动时恢复现有数据段和索引。恢复成功后删除旧的 `config/tieredDispatchProgress.bin`，并记录一次删除日志。
- 关闭时最多等待 `shutdownDrainTimeout` 让缓冲数据完成提交，随后持久化元数据。重启后，已知队列从本地继续读取未上传数据。
- 普通过期清理会保留未上传的本地文件。强制清理可能产生空洞，读取时会跳到下一个可读位点。

## Crate 结构

```text
rocketmq-tieredstore/
  src/config.rs                 storage policy、provider selection、retention、read-ahead settings
  src/store.rs                  TieredStore 组合根和 lifecycle wiring
  src/dispatcher/               本地数据源、队列水位和拉取任务
  src/fetcher/                  queue-offset、timestamp 和 key query fetcher
  src/file/                     flat files、CommitLog、ConsumeQueue、Index segments
  src/metadata/                 JSON metadata store 和 metadata records
  src/provider/                 POSIX 和 memory segment providers
  src/service/                  recovery 和 cleanup background services
  examples/                     可运行的 in-memory tiered store 示例
  tests/                        POSIX persistence 和 recovery tests
  benches/                      tieredstore benchmark target
```

## 开发

修改该 crate 时常用检查：

```bash
cargo test -p rocketmq-tieredstore --lib
cargo test -p rocketmq-tieredstore --test posix_persistence_tests
cargo fmt -p rocketmq-tieredstore -- --check
```

当处理 segment IO、dispatch throughput 或 fetch performance 时可运行 benchmark：

```bash
cargo bench -p rocketmq-tieredstore --bench tieredstore_bench
cargo bench -p rocketmq-tieredstore --bench tieredstore_dispatch_bench
```

当修改 provider trait、dispatch 语义或 `rocketmq-store` 集成行为时，应运行更大范围的工作区验证。

## 设计边界

- 该 crate 实现 tiered storage layer，不是 broker 进程。
- 内置 provider 是 POSIX 文件和 in-memory storage。远端对象存储 provider 可以通过 `TieredStoreProvider` 扩展。
- metadata 当前在启用 `serde` feature 时使用 `JsonMetadataStore`。
- 在对应位点持久化前，本地数据源需要保留完整的消息记录。
- `rocketmq-store` 集成被设计为 adapter boundary，以便 tiered store 保持可独立测试。

## 许可证

本项目使用 Apache License 2.0 许可证。详情请参见
[`LICENSE-APACHE`](../LICENSE-APACHE)。
