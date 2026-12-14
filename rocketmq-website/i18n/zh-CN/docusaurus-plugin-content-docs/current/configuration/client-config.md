---
title: "客户端配置参考"
---

# 客户端配置参考

客户端配置由 Rust 应用管理。库不会自动加载应用的 TOML 文件，也不会读取任意 `ROCKETMQ_*` 环境变量。应用应显式读取设置，构建客户端配置，并向各客户端外观对象注入应用持有的 `Arc<ClientRuntime>`。[首条消息应用](https://github.com/mxsm/rocketmq-rust/blob/main/rocketmq-website/examples/first-message/src/main.rs)包含运行时所有权、启动、消息收发与清理的完整流程。

## 配置层次与生效时机

`ClientConfig` 保存公共的发现、连接、心跳与偏移量持久化设置。`ClientOptions` 将它与强类型 NameServer 发现配置组合。Producer、Push Consumer 和 LitePull builder 再补充各自的操作参数。这些设置应在 `start()` 前完成；builder 只创建对象，不会启动连接，也不会在 Broker 上建立订阅。

Producer 和 Push builder 接受 `client_config`、`client_options` 和 `nameserver_discovery`。调用 `client_config` 会替换公共配置，并清除此前附加的强类型发现配置，因此 builder 调用顺序会影响结果。其 `name_server_addr` 方法修改当前持有的公共配置。LitePull 接受 `client_options`，并在构建时应用显式设置的外观对象参数；即使传入公共选项，它仍会应用自身的 `use_tls` 值。因此，通过公共选项启用 TLS 时，也应在 LitePull 上设置 `use_tls(true)`。

`ClientConfig::builder().build()?` 会校验公共设置。Producer 和 Push 的 `build()` 直接返回外观对象，启动时再执行进一步检查。LitePull 的 `build()?` 返回结果，且要求提供消费者组；构造成功仍不能证明路由、凭据、订阅或 Broker 兼容性正确。多个外观对象可能已共享运行时基础设施，不能认为修改旧配置值就会动态更新这些基础设施。变更启动设置时，应受控关闭并重新创建受影响的客户端。

## 公共配置

| `ClientConfig` builder 方法 | 类型 / 默认值 | 单位与含义 |
| --- | --- | --- |
| `namesrv_addr` | string 输入 / 见下文地址发现默认规则 | 显式指定 NameServer 端点；多个静态地址用分号分隔。 |
| `poll_name_server_interval` | u32 / `30000` | 路由轮询间隔，单位为毫秒；校验范围 `10000..=600000`。 |
| `heartbeat_broker_interval` | u32 / `30000` | Broker 心跳间隔，单位为毫秒；校验范围 `10000..=600000`。 |
| `persist_consumer_offset_interval` | u32 / `5000` | 偏移量持久化工作间隔，单位为毫秒；校验范围 `1000..=60000`。它不是 Broker 的磁盘持久化间隔。 |
| `mq_client_api_timeout` | u64 / `3000` | 公共 API 超时，单位为毫秒；校验范围 `100..=60000`。具体 API 可以使用独立超时。 |
| `enable_tls` | bool / `false` | 请求建立 TLS 连接；还需要传输层构建包含 TLS 支持，并与服务端配置一致。 |

构造公共配置时若未显式指定地址，会依次检查进程环境键 `rocketmq.namesrv.addr`、旧式 `rocketmq.rocketmq-namesrv.addr`、`NAMESRV_ADDR`。使用旧拼写会产生弃用警告。选择依据是变量是否存在；高优先级变量为空不会继续回退。三者均不存在时，地址字段保持未设置，不会隐式采用 `localhost:9876`。动态发现应使用强类型 `NameServerDiscoveryConfig` 路径，不应在静态地址列表中自行约定 URL 语法。

以下片段位于已持有 `client: Arc<ClientRuntime>`、且返回兼容错误结果的函数中。它仅构造生产者；生命周期处理应参考完整示例补充。

```rust
use rocketmq_client_rust::{ClientConfig, DefaultMQProducer};

let common = ClientConfig::builder()
    .namesrv_addr("127.0.0.1:9876")
    .poll_name_server_interval(30_000)
    .heartbeat_broker_interval(30_000)
    .persist_consumer_offset_interval(5_000)
    .build()?;

let mut producer = DefaultMQProducer::builder(client.clone())
    .client_config(common)
    .producer_group("docs_reference_producer")
    .send_msg_timeout(3_000)
    .retry_times_when_send_failed(2)
    .build();
```

## Producer 配置

以下默认值来自 `ProducerConfig`。builder 接受某个值，并不代表目标 Broker 接受相同大小的消息或支持所请求的行为。

| Producer builder 方法 | 类型 / 默认值 | 含义 |
| --- | --- | --- |
| `producer_group` | string / 初始为空 | 启动前设置有实际意义的生产者组，与消费者组无关。 |
| `send_msg_timeout` | u32 / `3000` ms | 默认发送截止时间；显式的单次调用超时可以为该操作选择其他截止时间。 |
| `send_msg_max_timeout_per_request` | u32 输入 / 未设置 | 可选的单次请求超时上限，单位为毫秒；未设置表示没有附加上限，并非整个发送操作无限等待。 |
| `retry_times_when_send_failed` | u32 / `2` | 同步发送的额外重试次数；每次尝试仍消耗整个操作的时间预算。 |
| `retry_times_when_send_async_failed` | u32 / `2` | 异步发送的额外重试次数；仍需处理回调与最终发送状态。 |
| `retry_another_broker_when_not_store_ok` | bool / `false` | 存储状态非 OK 时是否改向其他 Broker 重试。重试可能重复已经存储的消息。 |
| `max_message_size` | u32 / `4194304` bytes | 客户端大小限制，应与 Broker 限制及所选 API 编码协调。 |
| `compress_msg_body_over_howmuch` | u32 / `4096` bytes | 消息体压缩阈值；接收方必须理解所用压缩格式。 |
| `default_topic_queue_nums` | u32 / `4` | 生产者自动创建主题请求中的队列数设置，与 Broker 默认队列数及已有主题不同。 |
| `auto_batch` | bool / `false` | 选择自动批量发送；批量设置不是普通单条消息的保证。 |
| `batch_max_delay_ms`、`batch_max_bytes`、`total_batch_max_bytes` | u32 / u64 / u64 输入；未设置 | 可选的累积器等待时间和字节数限制，应结合批量路径配置；未设置并不等于零上限。 |
| `enable_backpressure_for_async_mode` | bool / `false` | 启用异步发送接纳限制。 |
| `back_pressure_for_async_send_num` | u32 / `1024` | 待完成异步发送的数量预算。 |
| `back_pressure_for_async_send_size` | u32 / `104857600` bytes | 待完成异步发送的字节数预算，与数量预算独立。 |

应用应选择一个包含发现、连接、发送和重试的总截止时间。增加重试次数不能延长已耗尽的时间预算。除外层 Rust 结果外，还应检查 `SendResult.send_status`；超时不能证明 Broker 未存储消息。具体见[发送方式](../producer/sending-messages.md)及[投递与重试](../guides/delivery-and-retry.md)。

## Push Consumer 配置

| Push builder 方法 | 类型 / 默认值 | 含义与启动约束 |
| --- | --- | --- |
| `consumer_group` | string 输入 | 显式选择消费者组，并保持组内实例的订阅一致。 |
| `message_model` | enum / `Clustering` | 集群或广播语义；变更会影响队列分配与偏移量所有权。 |
| `consume_from_where` | enum / `ConsumeFromLastOffset` | 无可用已提交偏移量时的初始位置，不会重置已有消费者组的进度。 |
| `consume_thread_min` / `consume_thread_max` | u32 / `20` / `64` | 消费并发配置；各自范围为 `1..=1000`，且最小值不能超过最大值。这不是 JVM 线程池配置规则。 |
| `pull_batch_size` | u32 / `32` | 每次拉取请求的消息数，范围 `1..=1024`。 |
| `consume_message_batch_max_size` | u32 / `1` | 监听器批次大小，范围 `1..=1024`，与网络拉取批次不同。 |
| `pull_interval` | u64 / `0` ms | 拉取间隔，范围 `0..=65535`。零值不会绕过流量控制。 |
| `pull_threshold_for_queue` | u32 / `1000` 条消息 | 每队列缓存消息数阈值，范围 `1..=65535`。 |
| `pull_threshold_for_topic` | i32 / `-1` | `-1` 表示不启用主题级数量覆盖，否则范围为 `1..=6553500` 条消息。 |
| `max_reconsume_times` | i32 / `-1` | 遵循所选消费模式的重试约定，不能将 `-1` 理解为统一的固定重试次数。 |
| `consume_timeout` | u64 / `15` 分钟 | 消费超时设置，单位不是毫秒，也不是拉取 RPC 截止时间。 |

应注册适当的监听器、设置订阅，再启动消费者。监听器成功返回必须晚于业务副作用完成；如果仅将处理工作加入调度队列就返回成功，可能过早推进进度。顺序消费、并发消费和 POP 消费具有不同的重试与确认行为，分别见 [Push Consumer](../consumer/push-consumer.md)、[顺序消息](../guides/ordered-messages.md)和 [POP](../consumer/pop.md)。

## LitePull 配置

| LitePull builder 方法 | 类型 / 默认值 | 含义 |
| --- | --- | --- |
| `consumer_group` | string / 构建时必填 | 消费者组身份。 |
| `pull_batch_size` | i32 / `10` | 每次拉取请求的消息数。 |
| `pull_thread_nums` | usize / `20` | 拉取执行配置，与业务处理并发度不同。 |
| `pull_threshold_for_queue` | i64 / `1000` 条消息 | 每队列缓存消息数阈值。 |
| `pull_threshold_for_all` | i64 / `10000` 条消息 | 总缓存消息数阈值。 |
| `poll_timeout_millis` | u64 / `5000` ms | poll 等待本地可用消息的时长。 |
| `broker_suspend_max_time_millis` | u64 / `20000` ms | 请求 Broker 挂起的时间预算。 |
| `consumer_timeout_millis_when_suspend` | u64 / `30000` ms | 挂起拉取的客户端超时，应在 Broker 挂起时间之外留出余量。 |
| `consumer_pull_timeout_millis` | u64 / `10000` ms | 拉取 RPC 超时设置，与本地 poll 等待不同。 |
| `auto_commit` | bool / `true` | 自动提交偏移量行为。需要明确关联业务完成时，应有意识地选择手动提交。 |
| `auto_commit_interval_millis` | u64 / `5000` ms | setter 仅接受至少 `1000` 的值；更小的值会被忽略，并保留此前设置。 |
| `topic_metadata_check_interval_millis` | u64 / `30000` ms | 主题元数据检查间隔。 |

例如，复用同一个由应用持有的 `client`：

```rust
use rocketmq_client_rust::DefaultLitePullConsumer;

let consumer = DefaultLitePullConsumer::builder(client.clone())
    .consumer_group("docs_reference_consumer")
    .name_server_addr("127.0.0.1:9876")
    .pull_batch_size(16)
    .poll_timeout_millis(2_000)
    .auto_commit(false)
    .build()?;
```

构造之后仍需执行订阅或显式分配、启动、poll、业务处理与偏移量管理。`commit_all()` 更新本地偏移量状态，远端提交与 Broker 持久化是后续独立步骤。即使外层操作返回成功，单队列持久化错误仍可能只记录到日志。完整的完成语义见 [LitePull 消费](../consumer/pull-consumer.md)，不要在尚未完成的异步业务处理周围启用自动提交。

## Remoting 请求头编码

每个 remoting 请求与响应都带有请求头，编码方式为 `JSON`（默认值，与 Java 相同）或 Java 同样支持的二进制 `ROCKETMQ` 编码。`ClientRuntime::try_new` 从进程环境读取一次该选择：先读 `rocketmq.serialize.type`，再读 `ROCKETMQ_SERIALIZE_TYPE`。只接受精确的 `JSON` 与 `ROCKETMQ` 两个值；其他值会使运行时创建失败，而不是回退到 JSON。Bash 等 shell 无法导出含点号的变量名，此时请使用 `ROCKETMQ_SERIALIZE_TYPE`。嵌入式应用可以通过 `ClientRuntime::try_new_with_remoting_command_factory` 显式传入编码默认值，该入口不读取环境变量。

```bash
ROCKETMQ_SERIALIZE_TYPE=ROCKETMQ ./my-producer
```

该设置作用于整个进程，覆盖进程发出的请求与它生成的响应。接收方按每帧记录的编码解码，因此设置不同的进程可以互通；响应使用响应方自己的设置，而不是跟随请求。Broker、NameServer、Proxy、Controller 与管理工具在启动时读取同样的键。

二进制请求头用 16 位保存请求码。POP、ACK、修改不可见时间、通知与 Lite Topic 请求的请求码超出该范围，因此 Rust 进程即使设置为 `ROCKETMQ`，也会用 `JSON` 请求头发送它们。设置为 `ROCKETMQ` 的 Java 客户端或 Proxy 会截断这些请求码，所以使用这些功能的 Java 进程应保留 `JSON`。

**如果部署中只有 Rust 组件，建议为所有进程设置 `ROCKETMQ`。** 有 Java 客户端或 Broker 参与时，请保留默认的 `JSON`，除非已测试过它们使用的功能。

Rust 客户端与 Rust Broker 都使用 `ROCKETMQ`（1 KiB 消息，在 Linux 上与两者都用 `JSON` 对比）时，单条发送时 Broker 每条消息的指令数减少 4% 至 6%，批量发送与消费时减少 2% 至 3%。单条发送时每条消息在网络上少 250 至 330 字节（请求与响应合计，占总量的 13% 至 17%）。以上范围包含不启用安全功能、ACL 签名与 TLS 三种连接。客户端使用 `ROCKETMQ` 连接 Java 5.5.0 NameServer 与 Broker 时，以下检查均通过：同步、异步、单向与批量发送，request-reply，事务，撤回，经典拉取，LitePull，并发、顺序与重试的 Push 消费，管理端偏移量与创建 Topic。使用 `ROCKETMQ` 的 Java 5.5.0 客户端可以向 Rust Broker 发送并消费消息，使用 `JSON` 的客户端也可以连接设置为 `ROCKETMQ` 的 Rust Broker。Rust 客户端、Broker 与 Proxy 都使用 `ROCKETMQ` 时，发送、批量发送、LitePull、并发与顺序 Push 以及 POP 消费在不启用安全功能、启用 ACL 签名和启用 TLS 三种情况下均通过，经 Proxy gRPC 端点发送、接收与确认消息也通过。这些检查未覆盖消息轨迹。默认值仍为 `JSON`。

## 每个连接的在途请求

Rust 传输层限制同时在途的请求数。每个上限都是 4,096 个请求或 64 MiB 请求帧，先到者为准：

- 每个连接：Rust Broker 同时最多接受一个连接的 4,096 个请求，Rust 客户端对它在一个连接上排队的请求也采用同样的上限。
- 每个客户端主机：在 Broker 上，来自同一 IP 地址的所有连接共用一个 4,096 的上限，因此同一主机上的多个 Producer 或客户端实例并不能提高它。

超过上限的请求不会排队，Broker 立即以 `SYSTEM_BUSY` 应答，备注为 `transport admission rejected`。异步发送会重试这种响应（`retry_times_when_send_async_failed`），因此结果是一阵重试、部分发送失败以及吞吐大幅下降。这些上限是固定的默认值，Broker 与客户端配置都没有提供对应的配置项。

更深的窗口不会提高吞吐。在 Linux 上，一个 Rust Broker，同一主机以 1 KiB 消息异步发送（客户端基准程序，Broker 与客户端使用不同的 CPU）：

| 该主机的在途请求 | 发送失败 | 吞吐 |
| --- | --- | --- |
| 一个连接 3,000 | 无 | 64k 至 97k msg/s |
| 2 或 4 个连接共 4,000 | 无 | 85k 至 93k msg/s |
| 一个连接 6,000 | 0.7% 至 1.1% | 17k 至 19k msg/s |
| 2 或 4 个连接共 6,000 | 0.3% 至 0.6% | 33k 至 76k msg/s |

每个连接几百个在途请求就已达到 Broker 的吞吐，更大的窗口只会增加延迟（在途 3,000 至 4,000 时 p99 为 85 至 140 ms）。请用 `enable_backpressure_for_async_mode` 与 `back_pressure_for_async_send_num` 限制异步发送，并让同一主机发往同一 Broker 的总在途数远低于 4,096。需要更高并发时，把负载分散到更多主机或更多 Broker，而不是加大窗口。

## 内存分配器

客户端库不选择分配器，由应用的可执行文件决定。Rust 客户端处理每条消息都会分配许多小对象，因此在 Linux 上分配器的开销比较明显。如果应用受客户端 CPU 限制，可以试用 mimalloc，RocketMQ-Rust 的服务镜像也使用它：

```toml
[dependencies]
mimalloc = { version = "0.1.52", default-features = false }
```

```rust
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;
```

编译 mimalloc 需要 C 编译器。下表对比分别使用 glibc 分配器与 mimalloc 构建的客户端压测程序，两者连接同一个 Rust Broker。消息为 1 KiB，数据是交替运行 5 轮的中位数：

| 场景 | 每条消息的客户端 CPU | 每条消息的客户端指令数 |
| --- | --- | --- |
| 并发 Push 消费 | -28% | -15% |
| 顺序 Push 消费 | -28% | -15% |
| POP 消费 | -6% | -13% |
| 异步发送，1 个连接，256 个在途请求 | -17% | -10% |
| 异步发送，4 个连接，各 64 个在途请求 | -7% | -9% |
| 同步发送 | 无变化 | -4% |

并发 Push 消费的吞吐还提高了 32%。发送吞吐没有变化；异步发送时，Broker 已用满分配给它的 CPU。本次对比没有测量内存占用，切换后请检查应用的常驻内存。

## TLS 与应用自定义设置

证书准备、Secret 挂载、服务端策略和 Admin/CLI 边界参阅 [TLS 与 mTLS 指南](../deployment/tls.md#clients)。

通过公共 builder 配置对端验证与可选客户端身份：

```rust
let secure_common = ClientConfig::builder()
    .namesrv_addr("namesrv.internal:9876")
    .enable_tls(true)
    .tls_test_mode_enable(false)
    .tls_client_auth_server(true)
    .tls_client_trust_cert_path("/etc/rocketmq/ca.pem")
    .tls_client_cert_path("/etc/rocketmq/client.pem")
    .tls_client_key_path("/etc/rocketmq/client.key")
    .build()?;
```

客户端证书与私钥用于 mTLS；仅验证服务端身份时应同时省略两项。需要将结果配置应用到实际外观对象，单独构造一个未使用的 `secure_common` 不会改变任何连接。TLS 支持属于传输层依赖，而不是客户端中一个并不存在的 `tls` feature。测试模式或禁用对端验证会改变信任行为，不应将本地实验设置直接复制到安全部署中。

应用配置文件及 `ROCKETMQ_PRODUCER_GROUP` 等变量，只有在应用自行读取时才有效。集成测试使用的 `ROCKETMQ_ENABLE_TLS_SMOKE` 等变量属于测试工具输入，并非通用客户端配置加载器。示例配置输出与诊断信息中不应包含凭据。

来源：[公共默认值](https://github.com/mxsm/rocketmq-rust/blob/main/rocketmq-client/src/base/client_config.rs)、[公共校验](https://github.com/mxsm/rocketmq-rust/blob/main/rocketmq-client/src/base/client_config_validation.rs)、[Producer 默认值](https://github.com/mxsm/rocketmq-rust/blob/main/rocketmq-client/src/producer/default_mq_producer.rs)、[Push 默认值](https://github.com/mxsm/rocketmq-rust/blob/main/rocketmq-client/src/consumer/default_mq_push_consumer.rs)、[LitePull builder](https://github.com/mxsm/rocketmq-rust/blob/main/rocketmq-client/src/consumer/default_lite_pull_consumer_builder.rs)和 [请求头编码选择](https://github.com/mxsm/rocketmq-rust/blob/main/rocketmq-protocol/src/protocol/remoting_command_compat.rs)。
