---
title: "Transaction Producer"
permalink: /docs/producer/transaction-producer/
excerpt: "Transaction Producer in RocketMQ Rust"
last_modified_at: 2025-05-31T20:14:05
redirect_from:
  - /theme-setup/
toc: false
classes: wide
---

> Runtime ownership: `client_runtime` in the examples is an application-owned `Arc<ClientRuntime>` created from a `RuntimeOwner` child scope and shut down at the process boundary.

![Architecture](/assets/images/transaction-message-flow.png)

## ⚙️ Principle of RocketMQ Transaction Message Model

The transaction message process of RocketMQ is divided into three steps:

### 1. **Send "Half Message" (Prepared Message)**

The producer sends a special "**half message**", and this message:

- It will not be visible to consumers.
- It indicates that the message has been sent successfully but has not been submitted yet.

### 2. Execute local transactions

After successfully sending a half-message, the producer executes local transaction logic (such as database operations, etc.).

### 3. **Submit or roll back transaction messages**

- Local transaction is executed successfully ⇒ Commit the transaction message (the message becomes deliverable and can be consumed by the consumer).
- Local transaction fails ⇒ Roll back the transaction message (the message is deleted and will never be delivered).

### ✅ Reliable back-check mechanism (transaction status back-check)

If the Broker **has not received a commit or rollback instruction for a long time**, it will **actively inquire about the local transaction status from the producer**.

> Prevent semi - messages from hanging unresolved due to the producer crashing or network jitter.



## How to send transaction messages

The dependency paths assume the example project is next to a checkout of this repository. The producer stays running to handle Broker checks. The listener uses the producer transaction ID (`UNIQ_KEY`) to retrieve the local outcome.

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

