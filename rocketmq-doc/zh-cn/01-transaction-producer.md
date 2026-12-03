---
title: "Transaction Producer"
permalink: /zh/docs/producer/transaction-producer/
excerpt: "Transaction Producer in RocketMQ Rust"
last_modified_at: 2025-05-31T20:14:05
redirect_from:
  - /theme-setup/
toc: false
classes: wide
---

> Runtime 所有权：示例中的 `client_runtime` 是应用持有的 `Arc<ClientRuntime>`，它从 `RuntimeOwner` 的 child scope 创建，并在进程边界显式关闭。

![Architecture](/assets/images/transaction-message-flow.png)

## ⚙️ RocketMQ 事务消息模型原理

RocketMQ 的事务消息流程分为 **三步**：

### 1. **发送“半消息”（Prepared Message）**

生产者发送一个特殊的“**半消息**”，这个消息：

- 不会对消费者可见。
- 表示消息发送成功，但还未提交。

### 2. **执行本地事务**

在发送半消息成功后，生产者执行本地事务逻辑（如数据库操作等）。

### 3. **提交 or 回滚事务消息**

- 本地事务执行成功 ⇒ 提交事务消息（消息变为可投递状态，消费者可消费）。
- 本地事务失败 ⇒ 回滚事务消息（消息被删除，永远不会投递）。

### ✅ 可靠回查机制（事务状态回查）

如果 Broker **长时间未收到提交或回滚指令**，会 **主动询问生产者** 本地事务状态。

> 防止因生产者宕机或网络抖动，导致半消息悬挂不决。



## 快速开始

以下依赖路径假定示例工程与本仓库的检出目录同级。示例在等待 Broker 回查期间保持生产者运行，监听器用生产者事务 ID（`UNIQ_KEY`）查询本地事务结果。

```toml
[dependencies]
rocketmq-client-rust = { path = "../rocketmq-rust/rocketmq-client" }
rocketmq-model = { path = "../rocketmq-rust/rocketmq-model" }
rocketmq-observability = { path = "../rocketmq-rust/rocketmq-observability" }
rocketmq-runtime = { path = "../rocketmq-rust/rocketmq-runtime" }
tokio = { version = "1", features = ["signal"] }
```

```rust
use std::any::Any;
use std::collections::HashMap;
use std::sync::atomic::{AtomicI32, Ordering};
use std::sync::{Arc, Mutex};

use rocketmq_client_rust::{
    ClientResult, ClientRuntime, ClientRuntimeConfig, LocalTransactionState,
    TransactionListener, TransactionMQProducer,
};
use rocketmq_model::message::{Message, StoredMessage, SystemKey};
use rocketmq_observability::TelemetryRuntimeGuard;
use rocketmq_runtime::RuntimeOwner;

pub const PRODUCER_GROUP: &str = "please_rename_unique_group_name";
pub const DEFAULT_NAMESRVADDR: &str = "127.0.0.1:9876";
pub const TOPIC: &str = "TopicTest";
pub const TAG: &str = "TagA";

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let owner = RuntimeOwner::new()?;
    let telemetry = TelemetryRuntimeGuard::noop();
    let runtime = ClientRuntime::try_new(
        owner.root_context().component("transaction-example"),
        ClientRuntimeConfig::default(),
        telemetry.handle(),
    )?;
    let (result, client_report) = owner.block_on(async {
        let result = run(Arc::clone(&runtime)).await;
        (result, runtime.shutdown().await)
    });
    let runtime_result = owner.shutdown_runtime_blocking();
    let telemetry_result = telemetry.shutdown().into_result();
    result?;
    let runtime_report = runtime_result?;
    telemetry_result?;
    if !client_report.is_healthy() || !runtime_report.is_healthy() {
        return Err(std::io::Error::other("incomplete shutdown").into());
    }
    Ok(())
}

async fn run(runtime: Arc<ClientRuntime>) -> ClientResult<()> {
    let mut producer = TransactionMQProducer::builder(runtime)
        .producer_group(PRODUCER_GROUP)
        .name_server_addr(DEFAULT_NAMESRVADDR)
        .topics(vec![TOPIC])
        .transaction_listener(TransactionListenerImpl::default())
        .build();
    producer.start().await?;

    let result = async {
        for _ in 0..10 {
            let message = Message::builder()
                .topic(TOPIC)
                .tags(TAG)
                .body_slice(b"Hello RocketMQ")
                .build()?;
            let send_result = producer
                .send_message_in_transaction::<()>(message, None)
                .await?;
            println!("send result: {}", send_result);
        }
        let _ = tokio::signal::ctrl_c().await;
        Ok(())
    }.await;
    producer.shutdown().await;
    result
}

#[derive(Default)]
struct TransactionListenerImpl {
    local_trans: Mutex<HashMap<String, i32>>,
    transaction_index: AtomicI32,
}

impl TransactionListener for TransactionListenerImpl {
    fn execute_local_transaction(
        &self,
        msg: &Message,
        _arg: Option<&(dyn Any + Send + Sync)>,
    ) -> LocalTransactionState {
        if let (Some(id), Ok(mut states)) = (msg.transaction_id(), self.local_trans.lock()) {
            let next = self.transaction_index.fetch_add(1, Ordering::Relaxed);
            states.insert(id.to_owned(), next % 3);
        }
        LocalTransactionState::Unknown
    }

    fn check_local_transaction(&self, msg: &StoredMessage) -> LocalTransactionState {
        let Some(id) = msg.property(SystemKey::UniqueClientMsgId).filter(|id| !id.is_empty()) else {
            return LocalTransactionState::Unknown;
        };
        let status = self.local_trans.lock().ok().and_then(|states| states.get(id).copied());
        match status {
            Some(1) => LocalTransactionState::CommitMessage,
            Some(2) => LocalTransactionState::RollbackMessage,
            _ => LocalTransactionState::Unknown,
        }
    }
}
```

