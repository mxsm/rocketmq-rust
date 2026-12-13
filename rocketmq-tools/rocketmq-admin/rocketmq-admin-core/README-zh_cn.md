# rocketmq-admin-core

> Runtime 所有权：示例中的 `client_runtime` 是应用持有的 `Arc<ClientRuntime>`，它从 `RuntimeOwner` 的 child scope 创建，并在进程边界显式关闭。

[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](../../../LICENSE-APACHE)

`rocketmq-admin-core` 是 RocketMQ Rust 展示无关的管理边界。它拥有管理请求/结果类型、校验、
类型化错误、安全输入、能力 trait 和会话配置。CLI、TUI、MCP、Dashboard 与 Example 都通过
这条边界访问管理能力，不再从 Client SDK 引入 Admin façade。

[English](README.md)

## 架构

```text
CLI / TUI / MCP / Dashboard / Example
                |
                v
        Admin-owned core contract
                |
                v
      可选 Client adapter + session
                |
                v
          RocketMQ Client SDK
```

默认构建提供管理契约及共享的模型、协议、错误和安全类型，不引入可选的 Client/Transport 适配器依赖。
SDK 集成由特性控制；完整 `client-adapter` 提供 CLI/TUI 使用的会话和服务，
较窄的读取与变更适配器提供各自的能力边界。

## 单次有界队列采样

启用 `read-client-adapter` 后，使用 `core::consumer_observation` 中校验过的
`QueueSampleRequest` 和上下文的 `DoctorRequest` 主节点配置，调用
`ReadAdminSession::sample_queues(&pins, &request, cancelled)`。传入取消信号或
`std::future::pending()`，完成后由调用方关闭会话。原有消费进度接口保持不变。

会话先读取集群信息（106），再分别读取消费组重试路由和业务 Topic 路由（105）。
只有两条路由与受信配置一致的 ID 为 0 的主节点才会收到带 Topic 的 208 请求。
采样拒绝 VIP 地址改写、身份冲突和静态映射。预期队列数按业务路由的读队列数确定，
包含未出现在重试路由中的 Broker。

单次最多 64 个主节点、50,000 行统计解码、10,000 行保留结果和 128 次零值复核，
总限时 8 秒，单次读取限时 2 秒。提交位点为 0 时，用带 `setZeroIfNotFound=false`
的 14 请求复核，仅响应码 22 表示未提交。最大位点为 0 时用 30 复核。复核缺失或
位点已变时，积压保留未知。普通 208 的拉取位点不足以证明在途量。

结合 `state`、分阶段的 `reads_at`、来源及队列覆盖和 `truncated` 判断结果。
空响应、来源失败和实测零分别记录。仅保留前 16 条失败明细，`failure_count` 独立累计。
墙钟记录采样开始时间，单调时钟记录耗时及各来源间的时间偏差。路由标识仅在同一进程、
相同查询范围内比较。结果不含端点或远端错误原文。

## 比较两次队列采样

调用 `core::consumer_observation::compare_queue_samples(&first, &latest)` 无需开启客户端特性。
比较器按集群、消费组、Topic、Broker 和队列 ID 对齐。仅调整行数上限不会改变队列身份。
比较时核对进程内路由标识，使用单调时钟测得的两次采样开始时间之差。

`observed_lag` 只累计已保留且位点可用的队列。只有完整、相互一致的单轮证据才能得出
`total_lag`。在途量单独统计。缺少 Broker 或输入截断时，已测得的队列对仍可有局部速率。
全组趋势、增长排名和当前份额需要两轮都完整。排名按积压增量降序排列，增量相同时按队列身份排序。
份额和相对变化用小数表示，分母为零时保留未知。

查看比较结果、各轮摘要和队列行的 `reasons`。路由变化、采样重叠、Broker 或提交位点回退时，
保留有效快照，隐藏整个窗口的变化量和速率。下一次比较需要新的基线。

## Features

| Feature | 默认开启 | 作用 |
|---|---:|---|
| `read-client-adapter` | 否 | 只读 SDK 适配能力。 |
| `mutation-client-adapter` | 否 | 变更 SDK 适配能力。 |
| `client-adapter` | 否 | 启用基于 RocketMQ Client 的 `AdminSession` 和 adapter 实现。 |
| `tls` | 否 | 为 SDK 适配器会话启用带证书校验的 TLS 传输。 |
| `rocksdb-export` | 否 | 为确实需要的管理工具启用本地 RocksDB 元数据导出。 |

只使用 contract 的 consumer 保持默认配置：

```toml
[dependencies]
rocketmq-admin-core = { path = "rocketmq-tools/rocketmq-admin/rocketmq-admin-core" }
```

需要真实 RPC 能力的 consumer 显式启用 adapter：

```toml
[dependencies.rocketmq-admin-core]
path = "rocketmq-tools/rocketmq-admin/rocketmq-admin-core"
features = ["client-adapter"]
```

## 显式会话生命周期

`AdminSession` 拥有 Client SDK handle。调用方必须显式关闭会话；Drop 不会启动脱离所有权的清理任务。以下示例需要 `client-adapter`。
传入由应用持有的 `Arc<ClientRuntime>`；所有会话关闭后，再关闭共享客户端运行时及其
`RuntimeOwner`。参见[客户端生命周期示例](../../../rocketmq-client/README-zh_cn.md)。

```rust,no_run
use rocketmq_admin_core::core::AdminResult;
use rocketmq_admin_core::client_adapter::AdminBuilder;
use rocketmq_admin_core::core::topic::ListTopicsRequest;
use rocketmq_admin_core::core::topic::TopicAdmin;

async fn list_topics(
    client_runtime: std::sync::Arc<rocketmq_admin_core::client_adapter::ClientRuntime>,
) -> AdminResult<()> {
    let mut session = AdminBuilder::new(client_runtime.clone())
        .namesrv_addr("127.0.0.1:9876")
        .instance_name("admin-core-example")
        .build_and_start()
        .await?;

    let result = session.list_topics(&ListTopicsRequest::default()).await;
    session.shutdown().await;

    for topic in result?.topics {
        println!("{}", topic.topic);
    }
    Ok(())
}
```

认证操作使用 `AdminCredentials`。它的 Debug 输出会脱敏，只有 adapter 内部可以把凭证转换成 Client
RPC hook。

## 源码布局

```text
rocketmq-admin-core/
├── src/
│   ├── lib.rs
│   ├── core/                 # Admin-owned contract；始终可用
│   └── client_adapter/       # Client SDK 集成；feature-gated
│       ├── lifecycle.rs      # AdminSession 所有权
│       └── services/         # CLI/TUI command adapter
└── tests/                    # Contract、model 与边界测试
```

旧 `admin/`、`client_adapter/legacy/`、self alias 和 `legacy-common-compat` feature 已删除。项目尚未
正式发布，因此不保留 compatibility façade。

## 边界规则

- request/result model 和校验属于 `core`。
- SDK 和传输集成遵循适配器特性边界。
- 核心请求/结果契约不暴露 SDK 门面或原始钩子；完整适配器显式导出 `ClientRuntime` 类型供应用注入生命周期。
- 命令解析和渲染属于 CLI/TUI crate。
- 每个已启动的 `AdminSession` 在成功与失败路径都必须显式关闭。

`tests/boundary_source_guard.rs` 保护源码和 feature 边界。

## 错误处理

`AdminError::operation_failed(operation_name, private_detail)` 创建通用管理操作失败错误，
使用 `TOOLS_OPERATION_FAILED` 描述符和 `AdminFailure::OperationFailed` 分类。
私有详情仅在内部保留，不进入格式化输出或公共错误视图。

需要通过 `std::error::Error::source` 保留类型化原因时，使用
`AdminError::operation_failed_with_source(operation_name, source)`。对于已有的规范错误，
使用 `AdminError::from_error` 保留其描述符、上下文、协议映射和类型化源错误链，
避免将其替换成通用操作失败描述符。

### 规范错误提升

适配器模块使用内部 `promote_to_admin_error` 辅助函数。函数先调用
`source.into_canonical_error()`，再调用 `AdminError::from_error(operation_name, ...)`，
保留规范描述符、上下文、协议错误信息、类型化原因链和脱敏行为。
`AdminError::operation()` 记录 Admin 操作标签；提升过程不会添加或覆盖规范上下文中的
`OPERATION_DIAGNOSTIC` 字段。这些函数属于内部实现细节，保持原有的模块内或 crate 内可见性。

## 本地验证

```bash
cargo fmt -p rocketmq-admin-core -- --check
cargo test -p rocketmq-admin-core --features client-adapter
cargo check -p rocketmq-admin-core --no-default-features
cargo check -p rocketmq-admin-core --no-default-features --features read-client-adapter
```

校验只在本地执行。临时日志、报告和一次性校验脚本应存入 `target/` 等已忽略目录，不提交到仓库。

## 相关 Crates

- [`rocketmq-admin-cli`](../rocketmq-admin-cli)
- [`rocketmq-admin-tui`](../rocketmq-admin-tui)
- [`rocketmq-mcp`](../../../rocketmq-ai/rocketmq-mcp)
- [`rocketmq-client`](../../../rocketmq-client)

## License

基于 [Apache License, Version 2.0](../../../LICENSE-APACHE) 发布。
