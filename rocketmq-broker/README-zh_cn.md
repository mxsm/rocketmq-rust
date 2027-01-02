# rocketmq-broker

[English](README.md) | [简体中文](README-zh_cn.md)

[RocketMQ-Rust](../README.md) 的 Broker 运行时、远程请求处理、存储集成与服务编排模块。
该 crate 提供 `rocketmq-broker-rust` 二进制程序，以及通过明确的运行时所有权和经过校验的配置构建 Broker 的库入口。

## 能力边界

| 领域 | 当前实现 |
|------|----------|
| 启动 | 加载 TOML 和 Java properties，执行类型化配置校验、分阶段启动、就绪检查、启动回滚和协调关闭。 |
| 请求处理 | 发送、拉取、peek、pop、确认、不可见时间修改、通知、回复、撤回、查询、客户端与消费者管理、lite 订阅、事务和管理请求。 |
| 存储 | 默认使用本地文件存储；可选 RocksDB 后端和分层存储集成；支持定时/延迟消息与 HA 服务。 |
| 元数据 | 主题配置、队列映射、订阅、消费偏移量、顺序消费、过滤器和路由信息。 |
| 安全 | 通过 `rocketmq-auth` 提供可选的认证与授权、ACL 导入和监听、认证管理，以及独立授权的维护请求。 |
| 运行维护 | 长轮询、延后处理的请求、快速失败、客户端清理、注册、Controller 模式集成和关闭报告。 |
| 可观测性 | 可选的指标、追踪和日志导出器；进程健康探针及可配置的日志。 |

具体能力取决于所选存储后端、Cargo feature、运行时配置和 Broker 角色。该列表不表示已与 Java Broker 的全部功能对齐。

## 架构

![Broker 配置、生命周期、请求分发与存储架构](../resources/rocketmq-broker-architecture.svg)

二进制程序将配置解析为 `ValidatedBrokerConfig`，并将运行时和遥测句柄交给 `Builder`。
`BrokerBootstrap` 按 `Configured`、`Initialized`、`Running` 顺序推进状态；启动失败时回滚已完成的启动工作。
二进制程序通过 `boot_with_lifecycle` 发布就绪状态，并在进程共享的截止时间内关闭服务。

普通和快速远程监听器与 `EmbeddedBroker` 使用同一分发器。分发器执行已配置的安全检查，
将请求路由到使用存储和元数据服务的处理器。NameServer 注册和可选的 Controller 协调独立于客户端请求分发。

| 公共 API | 契约 |
|----------|------|
| `Builder::new` | 接收 `ChildServiceContext` 和 `TelemetryRuntimeGuard`；通过 `with_validated_config` 提供 `ValidatedBrokerConfig`。`build` 返回 `BrokerBootstrap<Configured>`。 |
| `BrokerBootstrap::initialize` / `start` | 消费前一阶段的状态，返回下一阶段的状态或 `BrokerStartupError`。 |
| `BrokerBootstrap<Running>` | 提供 `readiness()` 和消费自身的异步 `shutdown()`。 |
| `BrokerBootstrap::boot_with_lifecycle` | 在 `ServiceLifecycle` 管理下运行，将生命周期和启动错误返回调用方。 |
| `EmbeddedBroker` | 管理内嵌 Broker 的生命周期并分发进程内请求。 |
| `config` | 公开原始配置加载、Java properties 转换、类型化分区和校验后配置的 API。 |

便捷方法 `boot()` 会记录启动错误并返回 `()`；需要处理错误的调用方应使用分阶段方法或 `boot_with_lifecycle`。
`BrokerRuntime` 和大多数实现模块仅在 crate 内部可见。

## 源码导览

| 源码 | 职责 |
|------|------|
| [`src/bin/broker_bootstrap_server.rs`](src/bin/broker_bootstrap_server.rs) | CLI/配置解析、安全引导检查、遥测初始化和进程生命周期。 |
| [`src/config`](src/config) | 规范配置结构、字段归属、配置转换和语义校验。 |
| [`src/broker_bootstrap.rs`](src/broker_bootstrap.rs)、[`src/lifecycle.rs`](src/lifecycle.rs) | Builder、类型化启动状态、错误和就绪依据。 |
| [`src/broker_runtime/composition.rs`](src/broker_runtime/composition.rs) | 构建运行时组件。 |
| [`src/broker_runtime/data_plane.rs`](src/broker_runtime/data_plane.rs)、[`metadata.rs`](src/broker_runtime/metadata.rs) | 存储后端选择和元数据管理器。 |
| [`src/broker_runtime/control_plane.rs`](src/broker_runtime/control_plane.rs)、[`control_plane/auth.rs`](src/broker_runtime/control_plane/auth.rs) | 控制服务、认证运行时和认证管理。 |
| [`src/broker_runtime/request_pipeline.rs`](src/broker_runtime/request_pipeline.rs)、[`request_pipeline/startup.rs`](src/broker_runtime/request_pipeline/startup.rs) | 处理器组装和普通/快速监听器启动。 |
| [`src/processor/dispatcher.rs`](src/processor/dispatcher.rs) | 统一分发、安全检查、快速失败决策和处理器选择。 |
| [`src/broker_runtime/lifecycle.rs`](src/broker_runtime/lifecycle.rs)、[`shutdown_report.rs`](src/broker_runtime/shutdown_report.rs) | 服务启动、回滚、关闭和完成情况报告。 |
| [`src/broker_runtime/deferred.rs`](src/broker_runtime/deferred.rs)、[`deferred_producer.rs`](src/broker_runtime/deferred_producer.rs) | 延后处理请求的准入控制和受生命周期管理的工作任务。 |
| [`src/topic`](src/topic)、[`subscription`](src/subscription)、[`offset`](src/offset)、[`pop`](src/pop)、[`transaction`](src/transaction) | 主题、订阅、消费和事务服务。 |

## 构建与本地启动

在工作区根目录使用仓库固定的 Rust `1.95.0` 工具链执行命令：

```bash
cargo build -p rocketmq-broker --bin rocketmq-broker-rust --release
```

先启动可访问的 [NameServer](../rocketmq-namesrv/README-zh_cn.md)。在普通独立启动模式下，
如果无法向任何已配置的 NameServer 成功注册，Broker 启动会失败。未提供地址时，二进制程序回退到 `127.0.0.1:9876`。

创建 `conf/broker.toml`，使用以下单机本地主节点配置。示例中的所有监听器均绑定回环地址：

```toml
[broker]
namesrvAddr = "127.0.0.1:9876"
brokerIp1 = "127.0.0.1"
listenPort = 10911
storePathRootDir = "./store"

[broker.brokerServerConfig]
bindAddress = "127.0.0.1"

[broker.brokerIdentity]
brokerName = "broker-a"
brokerClusterName = "DefaultCluster"
brokerId = 0

[store]
storeType = "LocalFile"
brokerRole = "ASYNC_MASTER"
storePathRootDir = "./store"
haListenAddress = "127.0.0.1"
haListenPort = 10912
```

显式将 `ROCKETMQ_HOME` 设为已有的安装或配置目录，使配置文件查找位置明确。本例直接使用工作区目录。
下面的开发安全配置会检查已配置的监听器是否使用回环地址；本例仍关闭认证和授权。

Windows PowerShell：

```powershell
$env:ROCKETMQ_HOME = "$PWD"
$env:ROCKETMQ_SECURITY_PROFILE = "development-insecure-loopback"
cargo run -p rocketmq-broker --bin rocketmq-broker-rust -- -c ./conf/broker.toml -n "127.0.0.1:9876"
```

Linux/macOS：

```bash
export ROCKETMQ_HOME="$PWD"
export ROCKETMQ_SECURITY_PROFILE=development-insecure-loopback
cargo run -p rocketmq-broker --bin rocketmq-broker-rust -- -c ./conf/broker.toml -n "127.0.0.1:9876"
```

普通远程端口为 `10911`；快速端口由 `listenPort - 2` 派生，即 `10909`。
HA 端口单独配置，本例为 `10912`。每个 Broker 实例应使用不同的端口和存储目录。
面向远程客户端部署时，需要配置合适的对外公布地址、监听地址和安全材料。

## 命令行

通过 Cargo 运行时，将以下参数放在 `--` 后；也可以直接传给编译后的二进制程序：

| 参数 | 用途 |
|------|------|
| `-c, --configFile <FILE>` | 指定配置文件。`.toml` 使用 TOML；`.conf` 和 `.properties` 使用 Java properties。 |
| `--config-format <toml\|properties>` | 显式指定配置解析器。建议使用与格式匹配的文件扩展名。 |
| `--conversion-report <FILE>` | 指定加载 Java properties 时生成的 JSON 转换报告路径。 |
| `-p, --printConfigItem` | 校验并打印 Broker/存储配置，在启动遥测、存储和服务监听器之前退出。 |
| `-m, --printImportantConfig` | 打印选定的关键配置项，与 `-p` 互斥。 |
| `-n, --namesrvAddr <ADDR>` | 覆盖 NameServer 地址列表；多个地址以分号分隔，并用引号包裹。 |
| `--log-filter <DIRECTIVE>` | 覆盖启动时的日志过滤规则。 |
| `-h, --help` | 打印命令行帮助。 |
| `-V, --version` | 打印包版本。单独使用 `--version --verbose` 时，还会打印构建产物和 feature 元数据。 |

```bash
cargo run -p rocketmq-broker --bin rocketmq-broker-rust -- --help
cargo run -p rocketmq-broker --bin rocketmq-broker-rust -- --version --verbose
cargo run -p rocketmq-broker --bin rocketmq-broker-rust -- -c ./conf/broker.toml -p
```

`-p` 和 `-m` 仍会校验配置及解析后的主目录值。输出为诊断用途的属性列表，
不能直接作为规范 TOML 文件复用。这两种模式不会验证 NameServer 连通性、存储打开过程或完整的安全/遥测启动流程。
打印模式下加载 Java properties 仍会写入转换报告。

| 退出码 | 含义 |
|--------|------|
| `0` | 正常完成，包括帮助、版本和配置打印。 |
| `2` | Clap 参数解析错误，例如未知选项或互斥的打印选项。 |
| `70` | 服务入口返回的错误，包括参数值校验、配置加载/校验、显式为空的 `ROCKETMQ_HOME` 及启动/关闭失败。 |

## 配置契约

配置文件选择顺序为：显式 `-c`、存在时的 `$ROCKETMQ_HOME/conf/broker.toml`、默认值。
自动查找配置文件要求设置 `ROCKETMQ_HOME`。未设置时，主目录校验会回退到当前目录，但这一回退不会触发配置文件自动查找。
显式为空的 `ROCKETMQ_HOME` 会被拒绝。
NameServer 地址选择顺序为：`-n`、`NAMESRV_ADDR`、`broker.namesrvAddr`、`127.0.0.1:9876`。
当前实现中，显式为空的 `NAMESRV_ADDR` 会选择回环地址并覆盖文件值；需要使用文件中的地址时，应移除该环境变量。

规范 TOML 使用 `[broker]`、`[store]`、`[logging]` 和 `[observability]` 分区。
未知字段会被拒绝，旧的 Broker/存储扁平布局不再受支持。构建运行时之前，配置校验会归一化派生字段，
并检查端口、地址、角色约束、资源预算和安全前提条件。

| 规范字段 | 含义或约束 |
|----------|------------|
| `broker.brokerIp1` / `broker.listenPort` | 对外公布的远程地址，以及普通监听器端口的权威配置。 |
| `broker.brokerServerConfig.bindAddress` | 本地监听地址，与对外公布地址分别配置。 |
| `broker.brokerIdentity` | 集群、名称和 ID。在非 Controller 模式下，主节点 ID 必须为 `0`，从节点 ID 必须非零。 |
| `broker.storePathRootDir` | Broker 元数据根目录；启动时的文件日志写入其 `logs` 子目录。 |
| `store.storePathRootDir` / `store.storePathCommitLog` | 消息存储根目录及可选的 commitlog 路径覆盖。commitlog 默认位于存储根目录下。Broker 根目录和存储根目录是独立配置。 |
| `store.storeType` | 默认为 `LocalFile`；选择 `RocksDB` 需要编译时启用 `rocksdb_store`。 |
| `store.brokerRole` | `ASYNC_MASTER`、`SYNC_MASTER` 或 `SLAVE`，受角色与身份校验约束。 |
| `store.haListenAddress` / `store.haListenPort` | HA 监听配置；HA 端口不能与两个远程端口冲突。 |
| `broker.enableControllerMode` / `broker.controllerAddr` | Controller 模式要求有效的 Controller 地址及兼容的心跳配置。 |

不要设置 `broker.brokerServerConfig.listenPort`、`store.enableControllerMode` 或 `store.duplicationEnable`。
它们分别由 `broker.listenPort`、`broker.enableControllerMode` 和 `broker.duplicationEnable` 派生；
即使值一致，在派生字段所属分区重复配置也会被拒绝。

DLedger 模式被明确标记为不支持；启用该模式或提供 DLedger 身份/路径设置都会被拒绝。
启用 `store.coldDataFlowControlEnable` 也会在运行时启动阶段被拒绝，
原因是旧的冷数据队列尚不满足所需的生命周期所有权与关闭契约。

### Java Properties 迁移

转换器将受支持的 Java 配置键映射到规范的 Broker/存储字段，并拒绝未知键、重复赋值、冲突别名、无效值及 DLedger 配置。
Java 的 `storeType=default` 和 `storeType=defaultRocksDB` 会映射为 Rust 后端名称；这两个 Java 值不能直接作为规范 TOML 的值。

```bash
cargo run -p rocketmq-broker --bin rocketmq-broker-rust -- -c ./conf/broker.conf --config-format properties --conversion-report ./conf/broker.conversion.json -p
```

转换报告记录映射关系、警告和脱敏后的值状态。默认路径通过将源文件扩展名替换为 `.conversion.json` 得到，
写入报告失败会阻止启动。转换将配置加载到内存，不会输出新的 TOML 文件，也不会复制引用的 ACL、证书或其他文件。

### 认证与安全引导检查

准备好所引用的认证元数据和 ACL 文件后，将以下字段合并到已有的 `[broker]` 表中：

```toml
[broker]
authConfigPath = "./store/auth"
aclFile = "./conf/plain_acl.yml"
aclFileWatchEnabled = true
authenticationEnabled = true
authorizationEnabled = true
signatureAlgorithm = "HmacSHA1"
```

两个安全开关均默认为 `false`。授权依赖认证；启用任一开关都要求非空的 `authConfigPath`。
Broker 构建认证运行时，并将其共享给分发器和认证管理服务；Broker 出站 RPC 凭据需要单独配置。
ACL 格式、凭据处理、白名单行为、重载和提供程序限制见 [rocketmq-auth](../rocketmq-auth/README-zh_cn.md)。

二进制程序还支持 `ROCKETMQ_SECURITY_PROFILE=secure-enforced`，要求开启两个安全开关，并设置安全引导环境变量：
`ROCKETMQ_SECURITY_TRUST_ANCHOR`、`ROCKETMQ_SECURITY_TLS_CERT`、`ROCKETMQ_SECURITY_TLS_KEY`、
`ROCKETMQ_SECURITY_SECRET_PROVIDER=mounted-files`、`ROCKETMQ_SECURITY_ADMIN_IDENTITY` 和 `ROCKETMQ_SECURITY_REQUEST_POLICY`。
该流程在监听器绑定之前检查启动材料。传输层 TLS 仍需在 `broker.brokerServerConfig.tlsConfig` 下单独配置，
安全引导环境变量不会自动启用 TLS。未设置安全配置模式及其他引导材料时，这一额外的引导检查处于关闭状态。

特权维护请求使用独立授权路径。注册这些路由需要维护配置、已初始化的认证运行时，以及经过校验的维护策略引用；
仅开启认证和授权开关不会启用这些路由。

### Controller HA 下的动态用户、ACL 和 Topic 同步

`broker.authMetadataSyncEnabled` 默认关闭。在新建 Rust Controller HA 组时全组启用，各节点应使用相同版本的内部协议。
请一起备份各节点认证目录、Topic 文件和 Controller 数据，迁移前先核对差异。以当选主节点的动态数据为准，副本上多出的动态记录会被删除。
YAML 账号、初始化账号和内部通信凭据仍由各节点本地管理，请保持配置一致，避免与动态账号重名。

1. 在已有的 `[broker]` 表中将 `enableControllerMode`、`authenticationEnabled`、`authorizationEnabled`
   和 `authMetadataSyncEnabled` 均设为 `true`，配置一致的内部 RPC 凭据和签名算法。
2. 仅在组内 Broker 挂载包含 32 个原始随机字节的密钥文件，不编码、不追加换行。
   将 `ROCKETMQ_AUTH_SYNC_KEY_FILE` 指向该文件。每组使用独立密钥并妥善保留以便恢复，节点时钟偏差控制在 30 秒内。
3. 建议直接向当前主节点写入用户和 ACL。Java 客户端沿用现有 Admin 命令。
   已同步的副本会将签名的集群写请求转给主节点，主节点重新验证原始凭据和权限。重复创建的账号内容必须完全一致。
   并发写入使用过期版本时可能失败。Broker 内部 RPC（6101）同时要求内部签名和组密钥保护。
   Java Broker 无法参与该复制协议。

Rust Admin CLI 的 `-b` 写入绑定指定 Broker。开启同步后请指定主节点，副本会拒绝此类定向写入。
复制和对账修复默认仅允许写入本地管理认证数据的节点。要修改整个复制组，必须明确指定组名和当前主节点。
Broker 在写锁内核对主节点、任期和已发布的版本，并检查目标组。发生冲突后应重新对账。
未提供可选字段 `authWriteScope` 的旧版 Admin 客户端保留原有广播和转发行为。

如果删除用户时中断，请先重试删除再复用用户名。即便用户已不存在，Broker 仍会清理残留 ACL。
残留 ACL 清理完成前，Broker 会拒绝创建同名用户。

副本每 250 毫秒轮询一次。离线副本恢复后重新拉取完整快照，安装并核对本地数据后才向 Controller 上报可参与选主。
HTTP `/readyz` 表示进程已启动，NameServer 中也可能已出现该节点。请结合 Controller 同步集合和逐副本签名读回判断认证数据是否恢复。
组密钥不匹配时，即使 HTTP 返回 200，恢复中的副本仍会拒绝客户端请求，无法重新加入同步集合。

主节点在接受写入、发布快照和确认复制前检查 Controller 写租约和 Store 状态。
每次轮询都需要查询 Controller 主节点的成员视图，并通过登记的 Broker 地址反向确认请求。
请确保组内 Broker 地址双向可达，并使用同一版本的内部复制协议。副本连续 3 秒未获得已认证的同步集合内响应，
或得知自己已移出同步集合后，停止处理客户端请求。已完成持久化的副本仍可申请加入同步集合或参加选主。
Cluster 模式的 Proxy 每次校验均刷新用户和 ACL。

切换角色时，副本先获取与新主任期一致的 CommitLog 历史。如果新主仍在等待租约，
副本会在下一次 Controller 刷新时重试角色切换。日志历史不兼容时继续隔离，认证快照无法修复分叉的消息日志。
Cluster 模式的 Proxy 启动时最多等待 60 秒，直到主路由可用且元数据探测成功。

请将 Topic 管理请求发往当前主节点。单个、批量、静态 Topic、条件更新和删除操作在 Topic 配置与队列映射
完成持久化复制后才返回成功。开启同步的组内，副本按需获取完整 Topic 快照，停用原有的周期 Topic 拉取。
该保证仅适用于成功返回的管理请求。发送消息时隐式创建的 Topic 和周期同步的消费组不受此保证，故障切换前请提前准备好消费组。

整组停机后，Broker 会结合组密钥、本地持久化认证数据、两份 Topic 版本及 Controller 保存的成员和任期，
校验本地 `auth-recovery.v1`。通过校验的节点可以参与选主，旧写租约和复制确认均不会恢复。
请保留原数据卷、注册地址和组密钥。已有组全部缺少有效记录时无法按空组初始化。
旧组尚无恢复记录或需要更换组密钥时，请规划新组迁移并校验数据。切勿清除 Controller 历史来强制选主。

复制写入成功要求主节点已持久化相关快照，同一同步集合中的其余成员均已确认当前版本，并满足
`minInSyncReplicas`。任期、成员或同步集合版本变化会使等待中的确认失效。主节点最多等待 2 秒。
超时（`RpcTimeOut`）时可能已写入本地。Rust Admin 对复制结果未确认的写入报告 `replication_unconfirmed`。
重试前请在当选主节点和所有副本上读回核对。用户和 ACL 仍分别写入原有文件，安装失败后会先重试持久化再确认。
加密通道的请求和响应明文上限分别为 8 KiB 和 8 MiB。认证快照（含 21 字节快照头）和单独传输的
Topic 快照各自必须在一次响应内传完。较大的单次写入请直接发往主节点。

### 日志与可观测性

启动日志过滤规则的优先级依次为：`--log-filter`、`RUST_LOG`、`logging.filter`、旧的根级 `logFilter`、默认过滤规则。
运行时过滤规则重载由 `logging.reload.enabled` 单独控制。

使用 Prometheus 时，以 `--features prometheus` 编译，并添加以下分区：

```toml
[observability.metrics]
exporter = "prometheus"

[observability.prometheus]
host = "127.0.0.1"
port = 5557
path = "/metrics"
```

导出器默认关闭。编译 feature 提供导出器能力，运行时配置决定是否选用。
旧的扁平遥测字段会被拒绝。受支持的环境变量仅在存在时覆盖对应的 `[observability]` 配置，例如
`ROCKETMQ_METRICS_EXPORTER`、`ROCKETMQ_METRICS_BIND_ADDR` 和 `ROCKETMQ_METRICS_PATH`。
完整的信号与导出器配置见 [rocketmq-observability](../rocketmq-observability/README-zh_cn.md)。

## 就绪状态与关闭

将 `ROCKETMQ_HEALTH_BIND_ADDR` 设为 `127.0.0.1:5558` 等地址，可启用共享生命周期 HTTP 监听器。
`/readyz` 报告就绪状态，`/livez` 报告存活状态，返回 HTTP `200` 或 `503`。
未设置该变量时不会启动探针监听器。该监听器还暴露可触发关闭的 `/drainz` 路由，需要限制其访问范围。
`/drainz` 默认只接受 `POST`，对 `GET` 返回 `405`。由 Kubernetes `preStop.httpGet` 钩子调用时，需设置
`ROCKETMQ_HEALTH_DRAIN_METHODS=GET,POST`；仓库提供的 chart 和清单已经设置。

Broker 就绪检查涵盖普通和快速监听器、存储就绪状态、处理器安装情况、安全状态及注册就绪状态。
存储就绪字段不保证当前角色或 Controller 租约允许生产者写入。

共享同一存储的 RocksDB 配置管理器只关闭该存储一次，独立打开的存储则分别关闭。
内部的 `store_instance_id` 辅助方法和 `closed_store_ids` 集合在关闭时对共享核心去重。
指针派生的 ID 只用于核心存活期间的进程内比较；核心释放后可能复用，重新打开或进程重启后不保证稳定。

信号处理和生命周期关闭共享截止时间，由 `ROCKETMQ_SHUTDOWN_TIMEOUT_SECONDS` 配置，
默认 `45` 秒，允许范围为 `1..=300`。启动回滚和关闭报告跟踪所管理服务的完成情况；
关闭结果不健康时，二进制程序返回非零退出码。

### 事务维护

事务检查和操作批处理使用注入的父任务组。
取消会停止新操作的准入，即使批处理任务在首次轮询前就被中止。
协作式关闭会关闭现有队列，等待活跃批次结束，并在 Store 仍可用时写入剩余的不满批次。
队列退役对该服务实例永久生效。兼容构造函数仍然可用；生产组装路径提供所有者。
参见[事务服务](src/transaction/queue/default_transactional_message_service.rs)。

追加写入失败时，保留其消息体和资源预留。Broker 关闭报告保持不健康状态，
并保留服务供检查或重试。共享的 Broker 截止时间限制排空过程；
在截止时间中止不能证明数据已经持久化。
[生命周期协调器](src/broker_runtime/lifecycle.rs) 在释放 Store 前保证上述顺序。

事务指标持久化使用有界串行调度器，并显式配置 `MissedTickPolicy::Skip`：
延迟的刷新不会补跑错过的触发，也不会与另一次刷新重叠。
关闭时还会最终持久化一次已变更的指标。
该使用方策略不改变运行时旧版调度器的默认行为。

## Feature Flags

| Feature | 编译时能力 |
|---------|------------|
| `local_file_store` | 默认 feature，启用本地文件存储路径。 |
| `rocksdb_store` / `rocksdb-store` | 可选的 RocksDB 后端及元数据集成；连字符名称是兼容别名。 |
| `extended_timeline` | 将扩展定时器时间轴支持传递给 `rocketmq-store`。 |
| `tieredstore` | 启用分层存储集成，并包含 `local_file_store`。 |
| `observability` | 组合 `otel-metrics` 和 `otel-traces`。 |
| `otel-metrics` / `otel-traces` / `otel-logs` | 对应信号的插桩或导出支持。 |
| `otlp-metrics` / `otlp-traces` / `otlp-logs` | 对应信号的 OTLP 导出器支持。 |
| `prometheus` / `metrics-prometheus` | Prometheus 导出器支持；`metrics-prometheus` 是别名。 |
| `production-observability` | 组合 Prometheus 指标、OTLP 追踪和 OTLP 日志。 |
| `production` | 组合本地文件存储与 `production-observability`；仍需配置运行时导出器和安全设置。 |
| `test-support` | 测试支持 feature。 |

选择 `RocksDB` 而未编译相应后端时会失败，不会回退到本地文件存储。
仅编译 `tieredstore` 不会激活分层存储；配置为启用的存储级别时，要求 `store.storeType = "LocalFile"`。
存储配置见 [rocketmq-store](../rocketmq-store/README-zh_cn.md)。

## 验证与基准测试

根据受影响的行为选择检查。配置和启动契约测试包括：

```bash
cargo fmt -p rocketmq-broker -- --check
cargo test -p rocketmq-broker --test config_contract --test java_config_conversion
cargo test -p rocketmq-broker --test broker_readiness --test broker_process_startup
```

修改特定存储路径时，启用相应 feature 执行测试。Broker 基准测试目标包括：

```bash
cargo bench -p rocketmq-broker --bench consumer_manager_benchmark
cargo bench -p rocketmq-broker --bench consumer_filter_benchmark
cargo bench -p rocketmq-broker --bench subscription_group_manager_benchmark
cargo bench -p rocketmq-broker --bench schedule_message_service_performance
cargo bench -p rocketmq-broker --bench broker_runtime_lifecycle_bench
```

比较测量结果时，保持工具链、feature、后端和负载一致。全部已声明的基准测试目标见 [`Cargo.toml`](Cargo.toml)。

### Topic 和消费组键的哈希

Broker 的 Topic、队列、消费位点和统计表继续使用随机种子哈希。对提交 `784170426` 的帧指针构建进行采样时，
单连接异步发送使用 1 KiB 消息体，并保持最多 256 个在途请求。在 i7-11700K 上，归入 SipHash 的用户态开销约为
每条消息 1,800 个周期。请求任务每条消息消耗约 143,600 个周期，占该次采样中 Broker 用户态总周期的 63%。
据此估算，SipHash 约占 0.8%。该值汇总了使用默认哈希器的所有表，单张表只占其中一部分。

Topic 和消费组名可以来自客户端。评估某张表的替代哈希器时，应在代表性负载中单独测量该表的开销，
验证端到端收益，并评估输入键的碰撞风险。

## 许可证

RocketMQ-Rust 使用 Apache License 2.0。参见 [LICENSE-APACHE](../LICENSE-APACHE)。
