---
title: "使用 Admin CLI 管理集群"
---

使用 `rocketmq-admin-cli` 观察集群，并执行明确选定的元数据操作。它是本仓库的 Rust CLI，通过 `topic`、`consumer`、`ha` 等领域子命令组织功能。命令已注册代表客户端具备入口，接收请求的服务仍需支持该操作并授予权限。

## 连接目标集群

从仓库根目录构建匹配版本的 CLI：

```bash
cargo build -p rocketmq-admin-cli
```

Unix 下使用 `target/debug/rocketmq-admin-cli`，Windows 下使用 `target/debug/rocketmq-admin-cli.exe`。下文使用 `cargo run -p rocketmq-admin-cli --`，因此不必修改 PATH。原生构建依赖见[源码安装](../getting-started/installation.md)。

在 Admin 终端设置 NameServer 环境：

```powershell
$env:NAMESRV_ADDR = "127.0.0.1:9876"
```

```bash
export NAMESRV_ADDR='127.0.0.1:9876'
```

多个 NameServer 地址用分号分隔，并用引号括起。可以在命令域之前或子命令之后传入
`-n` 或 `--namesrvAddr`，包括 `cluster clusterList` 和 `consumer updateSubGroup`。
地址按子命令、根命令、环境变量 `NAMESRV_ADDR` 的顺序选用。使用命名上下文的命令会拒绝 `-n` 和 `--namesrvAddr`，以保护上下文中固定的端点。

服务启用认证时，通过运维人员受保护的环境成对提供 `ROCKETMQ_ACL_ACCESS_KEY`、`ROCKETMQ_ACL_SECRET_KEY`，以及可选的 `ROCKETMQ_ACL_SECURITY_TOKEN`，详见[部署安全](../deployment/security.md)。变更状态前确认端点与身份。

## 试用 rocketmq-rs 预览入口

这个包会构建两个可执行文件。现有脚本和默认的 `cargo run` 仍使用 `rocketmq-admin-cli`。在仓库根目录运行以下命令即可试用新入口。

```bash
cargo run -p rocketmq-admin-cli --bin rocketmq-rs -- diagnose lag --help
cargo run -p rocketmq-admin-cli --bin rocketmq-rs -- mqadmin-rs help consumerProgress
```

`diagnose lag` 和 `watch lag` 等任务保留原有输出和退出码。使用已有的命令域或扁平命令时，请加 `mqadmin-rs` 前缀。直接运行 `rocketmq-rs consumerProgress` 会以 64 退出，不会连接集群。错误信息会给出兼容写法，并用占位符展示建议的新语法。

将 Linux 归档解压到空目录，在该目录执行 `./install.sh "$HOME/.local/bin"`，安装各命令和预演所需的 `rocketmq-lab`。如果 PATH 中已有 `rocketmq-rs`，安装脚本会保留原程序并给出提示。

### 读懂对象地址

`rocketmq-rs --help` 会列出对象地址的写法 `[env:]kind/name[/facet]`。
例如，`prod:group/order-service/config` 表示 `prod` 环境中消费组
`order-service` 的配置。去掉 `/config` 就指向消费组本身。只写 `prod:` 表示整个环境。

| 地址 | 指向的对象 |
| --- | --- |
| `topic/OrderCreated` | Topic |
| `group/order-service/retry`、`group/order-service/dlq` | 消费组的重试 Topic 或死信 Topic |
| `queue/OrderCreated@broker-b:4` | broker-b 上的 4 号队列 |
| `msg/OrderCreated@broker-b:4#3201`、`msg/7F00ABCD/trace` | 位点 3201 的消息，或指定 ID 的消息轨迹 |
| `broker/broker-b`、`broker/broker-b:1`、`broker/broker-b/replicas` | 主节点、1 号副本或副本集合 |
| `client/host@worker#1`、`proxy/proxy.example:8081` | 客户端 ID 或 Proxy 地址 |
| `lite/Orders/eu` | 父 Topic Orders 下的子 Topic eu |
| `controller/ctrl`、`ns/[::1]:9876`、`cluster/east` | Controller、NameServer 或集群 |
| `user/alice`、`acl/User:alice`、`op/7e91` | 用户、ACL 主体或变更编号 |

用斜杠指定对象的某个侧面，例如 Broker 的 `/replicas`、消息的 `/trace`。
在 Bash 和 PowerShell 中，名字含竖线时要用单引号包住整个地址，如
`'topic/Orders|EU'`。`lite/` 写法避开了内部名称中的美元符号，防止 shell 展开变量。

地址解析器能识别的对象和侧面多于下文实时查询支持的范围。

### 查询前核对目标环境

运行 `rocketmq-rs --show-target [ADDRESS]` 查看环境和集群。
地址带有 `prod:` 前缀时，选择同名的已登记环境。此时可以重复指定
`--context prod`，指定不同的环境或同时使用 `-n` 会报错。

地址没有环境前缀时，按以下顺序选择第一个已提供的来源。

1. 命令行参数 `--context NAME` 或 `-n HOST:PORT`，两者互斥。
2. 环境变量 `ROCKETMQ_ADMIN_CONTEXT` 指定的已登记环境名。
3. 环境变量 `NAMESRV_ADDR` 指定的 NameServer 地址，多个地址用分号隔开。

未提供任何来源时，命令会列出可用的环境名。选中的来源无效时，命令会报错并停止，
不会切换到其他集群。私有配置文件 `contexts.toml` 的格式保持不变，默认环境通过环境变量设置。
可以用 `--context-file` 指定另一份私有配置文件的绝对路径。

```bash
rocketmq-rs --show-target prod:group/order-service/config
rocketmq-rs --show-target --context prod --output json
rocketmq-rs --show-target -n 127.0.0.1:9876 --cluster East
```

对于已登记环境，命令在本地读取配置中的集群名。只提供 NameServer 地址时，
目标是只读的临时环境。命令会向 NameServer 查询集群列表，只有一个集群时自动选择，
有多个集群时需要用 `--cluster` 指定准确名称。JSON 的 `scope.context` 是环境名，
临时环境对应 `null`。`scope.cluster` 是选中的集群名，`scope.registered` 表示环境是否已登记。

已有任务命令和 `mqadmin-rs` 保留原有的环境选择规则。

### 查询实时数据并查看对象关联

用 `ls` 列出选定集群中 Broker 主节点上的对象。第一条命令通过本地 NameServer
发现集群。其余示例使用已登记的 `east-test` 环境，按环境配置固定主节点并使用
配置中引用的凭据对请求签名。请将环境名、对象名和 ID 换成实际值。

```bash
rocketmq-rs ls brokers -n 127.0.0.1:9876
rocketmq-rs ls topics --context east-test --where "queues > 0"
rocketmq-rs ls groups --context east-test --where "lag > 10000" --max-calls 200 --output json
rocketmq-rs ls queues --on group/order-service --context east-test --where "growth > 0"
rocketmq-rs ls clients --on group/order-service --context east-test
```

Topic 的 `queues` 列表示写队列数。列出队列或在线客户端时，用 `--on group/NAME` 指定一个消费组。

在同一环境下，把结果中的地址传给 `get` 即可查看详情。查询单个队列或客户端时无需指定消费组。
如果已知客户端所属的消费组，可加上 `--on group/NAME`，避免逐组查找。
用队列位点或选定主节点上的消息物理 ID 可查看消息元数据，输出不含消息正文。

```bash
rocketmq-rs get east-test:broker/broker-b
rocketmq-rs get east-test:topic/OrderCreated
rocketmq-rs get east-test:group/order-service
rocketmq-rs get east-test:queue/OrderCreated@broker-b:4
rocketmq-rs get 'east-test:client/host@worker#1'
rocketmq-rs get 'client/host@worker#1' --on group/order-service --context east-test
rocketmq-rs get 'east-test:msg/OrderCreated@broker-b:4#3201'
rocketmq-rs get east-test:msg/7F00000100002A9F000000000000002A
```

对 Topic 执行 `refs` 可查看消费组、在线客户端数和已提交位置对应的消息时间。
Broker 返回各队列已提交位点前一条消息的存储时间，`last_commit` 取其中的最新值，
以 Unix 毫秒表示。该值无法说明消费者实际发送提交请求的时刻。
对消费组执行 `refs` 可查看客户端、订阅的 Topic、重试 Topic 和死信 Topic。
后两项按命名规则生成地址，即使 Topic 尚未创建也会列出。
结果中如有 `Next`，可直接执行建议的命令，继续查询同一环境。

```bash
rocketmq-rs refs east-test:topic/OrderCreated
rocketmq-rs refs east-test:group/order-service
```

不带过滤条件的 `ls groups`、`get group/NAME` 和 `refs group/NAME` 各读取每台主节点的
完整组清单一次，能查到尚未连接过客户端的新组，也能避免在 Java Broker 上意外建组。
带过滤条件的消费组列表通过所选集群的重试 Topic 发现消费组。按组配置过滤时还会纳入
主节点配置表中的组。按组列出队列或客户端时，如果未发现重试 Topic，
会在同一预算内额外读取每台主节点的组清单一次。

配置值一致时，结果合并为一行。有差异时，按 Broker 分行列出并标记为 `DIFFERENT`。
未读到的值标记为 `UNKNOWN`。脚本可用 `--output json` 获取结果，即使有数据返回也应检查退出码。
退出码 70 表示读取不完整，66 表示对象不存在，64 表示用法错误或调用次数超出预算。

### 一次查询需要多少次调用？

用 `--columns` 查看 `groups`、`topics`、`queues`、`clients` 或 `brokers` 的列名、类型、
读取方法和调用次数。用 `--explain` 查看查询计划，可以通过 `--where` 指定 SQL92 条件。
两种操作都在本地完成，不访问集群。列名拼错时，命令会在本地报错并提示相近的列名。

```bash
rocketmq-rs ls groups --columns
rocketmq-rs ls groups --explain --where "lag > 10000" --broker-count 10 --object-count 500
rocketmq-rs ls queues --on group/orders --explain --where "growth > 0"
rocketmq-rs ls clients --columns
```

第二条命令的查询计划需要 **11 次调用**。先用 1 次调用列出 500 个消费组，
再向 10 台 Broker 各发 1 次 317 号请求，每台一次返回所有消费组的积压量。

以下可选参数仅适用于 `--explain`，用于计算调用次数上限。未知数量在计划中保留为变量。

- `B`（`--broker-count`）表示已指定的 Broker 主节点数量。显式选择环境时，可从本地配置中读取这一数量。
- `O`（`--object-count`）表示筛选前的候选对象数。
- `C`（`--client-count`）表示所有候选对象涉及的客户端数，按消费组和客户端 ID 的组合去重。

计算带过滤条件的列表调用次数时，除下表所列的调用外，还要加上获取清单的 1 次调用。
例如，列出客户端时，先获取 1 次消费组清单，再向每个主节点各查询 1 次连接。
同一次读取能提供多列数据时，只计 1 次调用。一个消费组或 Topic 可以分布在多台 Broker 上，
所以按对象查询时，要为每个对象在每台 Broker 上各预留 1 次调用（`B × O`）。
队列和客户端列表都按单个消费组计算。

| 对象 | 列 | 调用次数 |
| --- | --- | --- |
| 消费组 | `lag` | `B` |
| 消费组 | `topics`（数量）、`consume_enabled` | 两列共 `B` 次 |
| 消费组 | `clients`、`owner` | 读取连接需要 `B × O` 次，查询归属再加 `C` 次 |
| Topic | `queues`（写队列数）、`perm`、`type` | 三列共 `B` 次 |
| Topic | `groups` | `B × O` |
| Topic | `idle_days`、`rate` | 首次采样需要 `B × O` 次，计算速率共需 `2 × B × O` 次 |
| 队列 | `lag`、`offset`、`idle`、`growth` | 队列查询都需要 `B` 次进度读取。计算增长量需再采样一次，合计最多 `2B` 次 |
| 队列 | `owner` | 读取指定消费组的连接和客户端运行信息，共 `B + C` 次 |
| 客户端 | `client_id`、`group`、`online` | 三列共 `B` 次 |
| Broker | `disk`、`version`、`role` | 三列共 `B` 次 |
| Broker | `in_sync` | 筛选后每台 Broker 再查 1 次，最多增加 `B` 次 |

默认预算为 **200 次调用**，可用 `--max-calls N` 调整。实时查询临时环境时，
通过 NameServer 发现集群会占用 1 次调用。`ls brokers` 直接用这次调用获取清单，
其他查询则在原有计划上增加这 1 次调用。命令在读取前检查已知的调用次数，
取得对象数和客户端数后会再次检查。如果下一步读取将超出预算，命令会停止。
计划优先使用代价较低的列筛选，所以实际调用次数可能更少。
例如，对条件 `lag > 10000 AND clients = 0`，
积压只有 5 条的消费组可以直接排除，无需再查客户端。

### 筛选结果为“未知”是什么意思？

管理查询使用 `rocketmq-filter` 的 SQL92 严格求值模式。消息过滤行为保持不变。

如果 Broker 超时，严格模式会保留未读到的列可能产生的各种结果。
所有结果都为真时，该行匹配。没有一个结果为真时，该行不匹配。其余情况为**未知**。

| 条件 | 查到的数据 | 结果 |
| --- | --- | --- |
| `lag > 10000 AND clients = 0` | 积压 5 条，客户端数未读到 | 不匹配 |
| `lag > 10000 AND clients = 0` | 积压 20,000 条，客户端数未读到 | 未知 |
| `lag > 10000 AND clients = 0` | 积压 20,000 条，确认客户端数为 0 | 匹配 |
| `owner IS NULL` | 确认队列未分配给任何消费者（`owner` 为 `NULL`） | 匹配 |
| `owner IS NULL` | 查询队列分配情况时超时 | 未知 |

同一列多次出现在条件中时，严格模式会分别判断每一处的可能结果。
因此，未读到 `owner` 时，即使是 `owner IS NULL OR owner IS NOT NULL` 也可能返回未知。

### 查看少量消息

`tail` 默认显示线上单个队列最近最多 10 条消息的元数据。`--limit` 允许的范围是 1 到 32。
命令不使用消费组，也不发送 `PULL_MESSAGE` 请求，Broker 的拉取位点和已提交的消费位点均保持不变。

```bash
rocketmq-rs tail topic/OrderCreated --context east-test --broker broker-b --queue 4 --limit 5
rocketmq-rs tail queue/OrderCreated@broker-b:4 --context east-test --offset 3201 --output json
rocketmq-rs tail topic/OrderCreated -n 127.0.0.1:9876 --from 10:30 --to 10:45 --max-calls 20
```

使用 Topic 地址时，默认按 Broker 名、队列 ID 排序后选择第一个队列。
可用 `--broker` 和 `--queue` 缩小范围。如果指定的队列 ID 匹配多个 Broker，
必须同时指定 `--broker`。也可以直接使用队列地址。
线上目标选项与其他查询相同。默认输出为 `--output table`。

有消息可读时，CLI 先向选中的 Broker 发送一次 `QueryConsumeQueue`（321）查询队列索引，
再按每个物理位点向同一个 Broker 发送一次 `ViewMessageById`（33）。
读取 10 条消息需要 11 次 RPC，读取 32 条需要 33 次。逐条查询不会增加 NameServer 请求。
设置 `--max-calls` 时还要计入集群发现、队列统计和按时间查位点的调用。
若剩余预算不足以读取整批消息，`tail` 会在查询索引前停止。

用 `--offset` 指定起始位点，或用 `--from`、`--to` 按消息存储时间筛选。
时间范围包含端点，时间选项不能与 `--offset` 同用。支持本机当天的 `HH:MM` 或
`HH:MM:SS`、带时区偏移的时间戳，也可以用 `-10m` 等负时长从命令启动时刻往前推。
指定 `--from` 时，从该时刻向后读取。否则读取截止时刻之前（含该时刻）的最新消息。
`tail` 不接受 `--at`。

即使设置了 `ROCKETMQ_ADMIN_CEILING=read`，`--body` 也会显示消息正文。
每批消息的存储大小合计上限为 16 MiB。未压缩的 UTF-8 正文会转义控制字符。
压缩数据和二进制正文以 `hex:` 开头，原样显示存储字节的十六进制值，不自动解压。
正文可能包含敏感数据，请先确认可以安全显示，使用 JSON 输出时也一样。

### 诊断消费组积压

运行 `rocketmq-rs why east-test:group/order-service`，命令按已观察到的积压量从高到低
诊断最多三个业务 Topic，并列出诊断和略过的 Topic。可用 `--topic OrderCreated` 指定一个。
整次查询默认最多调用 200 次。

下面的输出来自两个模拟 Broker。`broker-b` 上的消费已关闭，能解释积压集中和消费延迟。
慢消费保护已开启，Broker 有可能自动关闭消费。单凭这个设置无法确定操作来源。
本例中没有匹配的录制。

```text
$ rocketmq-rs why east-test:group/order-service
Environment east-test  Cluster EastTestCluster
Group order-service  Topics OrderCreated
CAUSE      consumption_disabled
           consume_enable is false on 1 of 2 Brokers that hold the configuration of the group: broker-b.
  explains lag_concentrated_on_broker  broker-b holds 27500 of 27600 messages (99.6%, threshold >= 70.0%).
  explains consume_delay  At least half of the backlog sits on queues whose last consumed message was stored 9 min ago or earlier; the threshold is 5 min. The backlog built up at about 52.2 messages per second.
broker-b may have disabled consumption automatically (disableConsumeIfConsumerReadSlowly is on).
RULED OUT  8 (use --all for all exclusions)
           no_online_consumer  online_broker_count = 2, threshold == 0
           read_permission_missing  read_denied_broker_count = 0, threshold >= 1

Note  Compare settings first. Legacy consumer updateSubGroup replaces the full configuration. Omitted fields may reset to defaults.
Next  rocketmq-rs get group/order-service/config --context east-test
```

停掉 `broker-a` 后再次运行，命令保留已确认的根因，退出码变为 70。
下面摘录了重试规则缺失的证据和唯一一条后续读命令。

```text
UNKNOWN  retry_queue_growing  [OrderCreated] retry_topic_stats 1/2 Brokers answered, broker-a (did not return a usable reply)
Next  rocketmq-rs get broker/broker-a --context east-test
```

默认显示两条已排除的规则及其阈值，传入 `--all` 可查看所有已排除的规则。
不满足适用前提的规则会略过。诊断只读。使用旧命令 `consumer updateSubGroup` 或
`topic updateTopic` 前请核对完整配置，省略的字段可能会重置为默认值。

```bash
rocketmq-rs why east-test:group/order-service --topic OrderCreated --all --output json --fail-on cause
```

读取 JSON 时，先看 `data.causes` 和每条根因下的 `explains`，再对照 `data.ruledOut`
与 `data.ruledOutTotal`。采纳 `next[0].argv` 前请检查顶层的 `unknown`。
证据完整时，即使查出根因也退出 0。加上 `--allow-unknown` 会保留未知项并把部分结果的退出码改为 0。
若使用 `--fail-on cause`，查出根因时优先退出 1，无论证据是否完整。

### 从队列积压增长追查到消费恢复

在保存私有滚动录制的目录中运行下列命令。把 `prod` 换成已登记的环境名。
逐条核对并复制 `Next` 后面的命令，CLI 不会自动执行。

```bash
rocketmq-rs ls queues --on prod:group/order-service --where 'growth > 0'
```

1. 如果有队列的积压在增长，按提示用 `why` 诊断消费组。若线上证据完整且根因为
   `consumption_disabled`，CLI 会在当前目录的录制中查找消费关闭前的样本，
   用实际采样时刻填入 `diff` 命令的 `--from flight.rmqrec@TIME`。
   录制的环境、集群、主 Broker 清单和消费组必须匹配，
   且受影响的 Broker 在采样时仍允许消费。缺少这些证据时，按提示查询配置或补查未知项。
2. 如果录制与线上数据的完整对比结果显示 `consume_enabled` 从 true 变为 false，
   在执行变更的机器上运行 `rocketmq-rs ls ops --on prod:group/order-service`。
   如果近期关闭消费的本机操作已通过验证，可按提示用完整操作编号预览 `undo`。
3. 核对预览中的 Broker 和字段。要恢复消费，单独执行 `Apply` 行中带 `--apply`
   的命令，按提示输入消费组名确认。设置 `ROCKETMQ_ADMIN_CEILING=read`
   后，CLI 会隐藏这条命令并阻止写入。
4. CLI 回读确认恢复后，按提示用 `wait` 检查积压量是否连续两分钟低于 100。
   请根据业务需要调整阈值。

```bash
rocketmq-rs wait prod:group/order-service --until 'lag < 100' --hold 2m --timeout 15m
```

### 诊断 Broker 健康状况

```bash
rocketmq-rs why broker/broker-a -n 127.0.0.1:9876 --all
rocketmq-rs why east-test:broker/broker-a --fail-on cause --output json
```

使用 Broker 逻辑名检查主节点和同名副本。可加上 `east-test:` 这样的前缀选择已登记环境。
诊断不接受实例 ID（`broker/broker-a:0`）、侧面（`broker/broker-a/config`）或 `--topic`。

诊断只读，依据包括实例摘要、Broker 诊断信息和 HA 复制状态。配置对比仅检查
`send_message_thread_pool_nums`、`pull_message_thread_pool_nums`、
`flush_delay_offset_interval_ms` 和 `max_client_event_count`。
在已登记环境中，CLI 只向固定的主节点地址发送 Broker 查询。
若必须直接查询副本才能判断，相关规则的结果为未知。

报告同时列出已确认的根因和缺失的证据。用 `--all` 查看所有已排除的规则。
不适用的规则会略过。证据完整时退出 0，部分结果退出 70，加上 `--allow-unknown` 后退出 0。
若使用 `--fail-on cause`，查出根因时优先退出 1。

使用 `-n` 在线诊断时可以识别主节点缺失。开始录制时需要完整的主节点清单。
录制期间主节点消失或换了地址，录制会继续。使用 `-n` 录制时，回放会报告缺失的主节点。
使用已登记环境时，`why` 会提示主节点清单与登记内容不符，与在线诊断的结果一致。
旧录制可能缺少所需的查询，回放时不会连接集群补查。

```bash
rocketmq-rs record broker/broker-a -n 127.0.0.1:9876 --once -o broker.rmqrec
rocketmq-rs why broker/broker-a --at broker.rmqrec --all
```

### 诊断集群健康状况

```bash
rocketmq-rs why cluster/prod-a -n 127.0.0.1:9876 --all
rocketmq-rs why east-test:cluster/prod-a --fail-on cause --output json
```

填写 NameServer 登记的完整集群名。若同时指定 `--cluster` 或已登记的上下文，
集群名必须一致。即使同一 NameServer 登记了多个集群，也只需一次发现请求。
随后，CLI 对每个允许访问的实例读取一次运行状态，对每个主节点读取一次 HA 状态。
例如，两个主节点各有一个副本时，使用 `-n` 共需 7 次调用。若预算不足，
CLI 会在发现拓扑后停止，不向 Broker 发送请求。

报告会列出缺少主节点、实例不活跃、没有副本或存在复制问题的 Broker，
还会检查集群是否为空以及 Broker 版本是否一致。例如，开发环境中的单机 Broker
即使响应正常，也可能命中 `master_without_replica`。可以按报告建议继续检查
指定的 Broker。已登记的上下文仅允许直接查询固定的主节点，依赖副本响应的
判断可能显示为未知。

```bash
rocketmq-rs record cluster/prod-a -n 127.0.0.1:9876 --once -o cluster.rmqrec
rocketmq-rs why cluster/prod-a --at cluster.rmqrec --all
```

录制需要主节点清单。回放时使用录制中的集群名，缺少的读取会明确列出，全程不联网。

### 判断消费组是否已越过某条消息的位点

```bash
rocketmq-rs why msg/7F00000100002A9F0000000000000001 --group order-service -n 127.0.0.1:9876
rocketmq-rs why 'msg/OrderCreated@broker-a:0#0' --group order-service -n 127.0.0.1:9876 --all
```

把示例换成所选主节点上的物理消息 ID 或队列位置。`--group` 后直接写消费组名，
省略 `group/` 前缀。CLI 从消息或队列地址获取 Topic，无需传 `--topic`。
报告只显示消息的逻辑位置，省略物理 ID 和正文。Broker 仍可能通过网络传回整条消息。

消费组提交的位点大于消息位点时，报告给出 `message_delivered`。
这只能证明位点已越过该消息，无法证明业务处理成功。
提交位点等于或小于消息位点时，报告给出 `message_waiting`。
不同 Broker 可以有同号队列。当可能包含该消息的队列给出相互矛盾的结果时，
报告给出 `message_position_undetermined`。查询失败会留下证据缺口，
只有确认查无消息时才会给出 `message_not_found`。

使用 `-n` 时，发现集群需要 1 次调用，查询物理 ID 需要 1 次（队列位置需要 2 次），
查询路由需要 1 次，另对每个主节点各读取一次消费组配置、连接、位点和 Topic 统计。
单主节点共需预留 7 或 8 次调用，确认目标缺失后可省去部分读取。
`--all` 会列出全部排除项。存在未知项时默认退出码为 70，指定
`--fail-on cause` 且有命中项时退出码为 1。

```bash
rocketmq-rs record 'msg/OrderCreated@broker-a:0#0' --group order-service -n 127.0.0.1:9876 --once -o delivery.rmqrec
rocketmq-rs why 'msg/OrderCreated@broker-a:0#0' --group order-service --at delivery.rmqrec --all
```

回放时需指定录制时的消息和消费组。录制会分别采集 `get` 和 `why` 的数据，
`--group` 适用于本次录制中的所有消息。省略该选项时，这些消息只能回放 `get`。
用 `record pack --redact` 脱敏后，请使用打包命令给出的消息和消费组别名。

### 等待恢复或持续观察对象

用 `wait` 确认积压持续低于阈值。用 `watch` 查看该组每轮的积压量。

```bash
rocketmq-rs wait east-test:group/order-service --until "lag < 100" --hold 2m --timeout 15m
rocketmq-rs watch east-test:group/order-service --interval 10s
```

两条命令各自复用一个只读会话。每轮执行一次查询，单独计算 `--max-calls` 预算。
默认每隔 10 秒开始一次查询，`--interval` 最短为 2 秒。时长用整数加单位表示，
例如 `2s`、`2m`、`1h`。断连时本轮记为未知，下一轮重试。

`wait` 用严格 SQL92 模式求值。消费组可用 `ls groups --columns` 列出的字段，
其他地址（包括 `group/order-service/config`）可用 `get` 返回的标量字段。
对象的所有结果行都要满足条件。不成立或未知都会清零计时。
省略 `--hold` 时第一次成立就成功。指定后，连续成立的采样必须覆盖保持时间，
并在必填的 `--timeout` 到期前完成。

| 等待结果 | 退出码 |
| --- | --- |
| 条件成立且保持时间足够 | 0 |
| 到期时条件不成立，或保持时间不足 | 75 |
| 到期时最后一轮未知，或没有任何一轮完成 | 70 |
| 按下 Ctrl+C | 130 |

脚本使用 `wait --output json` 时只收到一个结果，可读取 `data.condition`
（字符串 `true`、`false` 或 `unknown`）和 `data.heldMs`。
`watch` 在终端刷新显示，接入管道或使用 `--output json` 时每轮输出一行
`rocketmq.admin/v1` JSON（NDJSON）。请逐行查看 `data.sample`、`data.rows`
和 `unknown`。按 Ctrl+C 停止观察，退出码为 130。
原有 `watch lag` 任务仍按固定轮数执行。

### 将只读查询录到私有目录

```bash
rocketmq-rs record east-test:group/order-service -o flight.rmqrec --every 10s --keep 2h
rocketmq-rs record group/order-service -n 127.0.0.1:9876 --once -o sample.rmqrec
```

使用已登记的环境或 `-n` 指定目标。父目录必须已存在。CLI 会创建私有目录，
写完首轮后打印实际大小、预计每小时的调用量和磁盘占用，然后在前台继续运行。
按 Ctrl+C 停止，退出码为 130。只录一轮时使用 `--once`。
同一目录只允许一个写入进程。

录制始终使用启动时查到的主节点地址，不会连接其他地址。登记的主节点变化时，
CLI 打印一次 `WARNING` 并列出 Broker 名。要跟随新地址，用同一目录重新执行原命令。
使用已登记环境时，请先更新其中的主节点地址。
每次重启都从新的分段开始，回放使用所读分段中记录的地址。

默认每 10 秒采样一次，保留 2 小时。时长使用正整数，单位为 `s`、`m` 或 `h`。
慢轮次会跳过错过的采样点。多个对象共用一个集群和每轮的 `--max-calls` 预算，
默认 200 次。超过 `--max-size` 时会提前整段删除旧数据。默认上限为 `1GiB`，
可输入字节数，或加 `KiB`、`MiB`、`GiB` 后缀。

v1 格式使用 JSON Lines，默认不记录消息正文、属性值和凭据。
文件仍包含真实对象名、物理消息 ID 和 Broker 地址，请妥善保管原目录。
设置 `ROCKETMQ_ADMIN_CEILING=read` 后也可以将这些只读结果写到本机。

每轮按目标类型执行 `get`、`ls`、`refs`、`why` 适用的取数逻辑。
录制消费组时，包括计算队列增长所需的两次进度读取。
在原目录重启时，请沿用同一环境、集群、对象列表、消息诊断所用的消费组、采样间隔和主节点清单。
每次重启都会新建一段。

#### 录制格式 v1

文件名使用 UTC 起始时间，例如 `20270115T080000.000Z.jsonl`。
每段最长 10 分钟，保留窗口更短或触发大小限制时会提前换段。
按时间清理时，要等整段的最后一个样本过期才会删除。
单个样本超过容量上限时，录制会停止并保留上一份可用样本。

1. 首行记录格式 `format`、CLI 版本 `cli_version`、环境 `environment`、
   集群 `cluster`、间隔 `interval_ms`、目标列表 `targets` 和主节点清单 `masters`。
   录制消息投递诊断时，首行还包含 `message_group`。
2. 每轮先写采样时刻 `t`（Unix 毫秒）、接下来的记录数 `calls`、
   实际调用数 `rpc_calls` 和跳过的采样点数 `skipped`。
3. 之后每次读取一行，包含开始时刻 `t`、方法 `q`、请求 `req`、
   结果 `ok` 或错误码 `err`、耗时 `ms`。目标序号、动词和列表类型
   用于区分重复请求，批量积压查询还会记录实际消耗的调用预算。

写入中断时，读取器忽略未以换行结束的最后一行及其所在的不完整轮次。
完整行损坏会报错。Unix 目录和文件的权限分别为 `0700`、`0600`，
Windows 使用受保护的访问控制列表。不要使用符号链接或共享目录。

#### 估算磁盘用量

实测环境为本地单 Broker Rust 集群，有 100 个带重试主题的业务消费组和 8 个系统组，
没有在线消费者，一个队列的积压为 1。表中的首轮大小为含文件头的实测值。
每小时用量按每 10 秒启动一轮估算。

| 录制目标 | 只读查询数 | 首轮大小 | 预计每小时字节数 |
| --- | ---: | ---: | ---: |
| 单个消费组 | 19 | 145,495 B | 52,315,896 |
| 全部 100 个业务组 | 1,603 | 14,330,191 B | 5,158,175,628 |

同时指定 100 个组时使用了 `--max-calls 5000 --once`，实测耗时约 16 秒。
在这一负载下，10 秒的采样周期会跳过采样点。
单组录制预计每小时约 49.9 MiB，实测连续三轮共用一个文件，占 436,129 字节。
v1 保留未压缩的逐次记录，不做去重。建议先录制受影响的组，
根据首轮估算调整采样间隔或磁盘预算，再扩大范围。

### 离线回放故障现场

`--at` 可以读取录制目录或单个私有 v1 文件。要排查 10:42 时哪些队列的积压在增长、
增长的原因是什么，可以对同一份录制依次执行 `ls` 和 `why`。

```bash
rocketmq-rs ls queues --on group/order-service --at flight.rmqrec@10:42 --where 'growth > 0'
rocketmq-rs why group/order-service --at flight.rmqrec@10:42
rocketmq-rs get group/order-service --at flight.rmqrec@-10m
rocketmq-rs refs group/order-service --at flight.rmqrec --output json
```

省略时刻时使用最新样本。`@-10m` 表示从最后一条读取记录的时刻往前推 10 分钟。
`HH:MM` 和 `HH:MM:SS` 按本机时区解释。如果同一时刻在录制范围内出现多次，
需写明日期和时区偏移，例如 `flight.rmqrec@2026-12-14T10:42:00+08:00`。

表格首行 `AT … (recorded)` 显示实际采样时刻。JSON 输出仍是单个对象，
`scope.recordedAt` 使用 RFC 3339 格式。如果缺少所需的读取记录，
或该记录与指定时刻相隔超过两个采样间隔，CLI 会提示 `not recorded` 并退出 70。
即使指定了 `--allow-unknown` 也一样。回放不会连接线上集群补查。

回放无需凭据，忽略指定线上目标的环境变量。回放时不能使用 `-n`、`--context`、
`--context-file` 或 `--cluster`。地址中的环境前缀必须与录制环境一致。
写命令拒绝 `--at`，旧版快照文件仍由 `snapshot` 读取。

### 分享脱敏后的录制文件

```bash
rocketmq-rs record pack flight.rmqrec -o incident.rmqrec --from 10:30 --to 10:45 --redact
```

`record pack` 从录制目录中选取完整轮次，写成单个私有 v1 文件。原目录继续轮转时，
已打包的文件保持不变。每次打包请指定新路径，命令不会覆盖已有文件。
一个文件只能包含一组主节点地址。所选范围内地址有变化时，CLI 会拒绝打包，
并给出分成两个文件所需的起止时刻。

可选的 `--from` 和 `--to` 按每轮采样时刻筛选，包含两个端点。支持本机时区的
`HH:MM` 或 `HH:MM:SS`、带时区偏移的完整时间戳，也可以用 `-10m` 等负时长
从最后一条读取记录的时刻往前推。打包不接受 `--at`。

分享前请使用 `--redact`。同一文件内，每个 Topic 名、消费组名、Broker 名和地址
都使用一致的代号。命令会再次扫描脱敏结果，如果仍有原名或原地址就丢弃输出并报错。
不加 `--redact` 时会保留原始标识。每次打包都会生成新的别名映射。
复查按字节匹配，如果原名恰好是格式中的固定字段，也会拒绝生成文件。

通过安全渠道只传输脱敏后的文件，确保只有接收用户可访问（Unix 权限为 `0600`）。
接收方无需集群凭据或密钥。将示例中的 `group/GROUP_ALIAS` 替换成 `record pack`
打印的消费组地址，即可在另一台机器上离线查询。

```bash
rocketmq-rs why group/GROUP_ALIAS --at incident.rmqrec
rocketmq-rs ls queues --on group/GROUP_ALIAS --at incident.rmqrec --where 'growth > 0'
```

### 比较两次观测结果

`diff` 使用与 `get` 相同的对象地址。下面依次比较录制与 `prod` 环境的现状、
同一录制中的两个时刻，以及两个已登记环境中的消费组配置。

```bash
rocketmq-rs diff prod:group/order-service --from flight.rmqrec@10:30
rocketmq-rs diff group/order-service --from flight.rmqrec@10:30 --to flight.rmqrec@10:42
rocketmq-rs diff group/order-service/config --from context:east-test --to prod: --output json
```

用必填的 `--from` 指定左侧，用 `--to` 指定右侧。两侧都可使用 `live`、已登记环境
（`context:NAME` 或 `NAME:`）或录制路径。录制路径后可加 `@TIME` 指定时刻。
右侧默认使用地址前缀或目标选项选中的线上环境。右侧使用录制时，
`--to` 和 `--at` 二选一。两侧都使用录制时无需联网。可用 `--max-calls` 限制调用预算。

配置按 Broker 逐字段比较，积压量等数值显示变化前后的值，客户端和订阅按集合列出新增和移除项。
只需对比消费组配置时，在组地址后加上 `/config`。

比较同一份录制中的两个时刻，或将录制与同一集群的现状比较时，`diff` 可以把变化时间
缩小到相邻两次观测之间。缺少中间证据时，变化时间保持未知。

相同退出 0，有差异退出 1。任一侧存在未知值时，`diff` 会提示 `cannot compare`
并退出 70，即使其他字段已有明确差异。该命令不接受 `--allow-unknown`。

对象只在一侧存在时，首行为 `exists`，两侧分别是 `true` 和 `false`，退出码为 1。
两侧都确认对象不存在时退出 70，请核对名称。

### 核对变更计划

`rocketmq-rs set` 通过只读会话预览一个或多个 `字段=值`，设置
`ROCKETMQ_ADMIN_CEILING=read` 后也能运行。预览无需确认，不会写入 Broker 或生成操作记录。
只有加上 `--apply` 才会尝试写入源集群，因此 `catalog` 将 `set` 的操作类型标为 `write`。

```bash
rocketmq-rs set prod:topic/OrderCreated perm=4
rocketmq-rs set prod:group/order-service retry-max-times=8 consume-enable=true --broker broker-a
rocketmq-rs set prod:broker/broker-b/config auto-create-topic-enable=false --output json
rocketmq-rs set prod:group/order-service mode=pop pop-share-queue-num=2 --topic OrderCreated
```

通过地址前缀、`--context NAME` 或 `ROCKETMQ_ADMIN_CONTEXT` 选择已登记的环境。
可用 `--context-file PATH` 指定另一份私有配置文件。若指定 `--cluster NAME`，
集群名必须与登记值一致。不能用 `-n`、`NAMESRV_ADDR` 或录制文件（`--at`）选择目标。

在线上预览或修改 Topic、消费组或消费模式的配置时，默认选择该环境登记的所有主 Broker。
可重复使用 `--broker NAME` 缩小范围，最多指定 64 个不同的主 Broker 名。
Broker 地址只选中该主节点。预览 N 台 Broker 时，身份核对和状态查询需要预留
`1 + 2N` 次调用，预览 Broker 配置只需预留 `1 + N` 次。`--max-calls` 默认为 200。

| 目标 | 字段 |
| --- | --- |
| Topic | `read-queues`、`write-queues`、`perm`、`order`、`message-type` |
| 消费组 | `consume-enable`、`consume-from-min-enable`、`consume-broadcast-enable`、`consume-message-orderly`、`retry-queues`、`retry-max-times`、`broker-id`、`which-broker-when-consume-slowly`、`notify-consumer-ids-changed-enable`、`group-sys-flag`、`consume-timeout-minutes` |
| `broker/NAME/config` | `auto-create-topic-enable`、`auto-create-subscription-group`、`broker-permission`、`default-topic-queues`、`message-index-enable`、`trace-topic-enable` |
| `broker/NAME` | [用 `--logger` 和 `--for` 临时设置 `log-level`](#临时调整-broker-日志级别) |
| 消费组加 `--topic NAME` | `mode`（`pull` 或 `pop`）、`pop-share-queue-num` |
| 消费组加 `--topic NAME` | [单独设置 `offset=时间`，覆盖完整路由](#回退和还原消费位点) |

开关填 `true` 或 `false`，权限取 2 到 7，Topic 队列数取 1 到 128。
消息类型支持 `normal`、`fifo`、`delay`、`transaction` 和 `unspecified`。
消费模式与普通消费组配置分开设置。首次为某个组和 Topic 指定消费模式时，
必须提供 `mode`，省略 `pop-share-queue-num` 时默认为 0。修改已有设置时，省略该字段会保留原值。

例如，`rocketmq-rs set prod:topic/Orders order=true perm=4` 同时预览两个字段。
默认的 `--output table` 显示两台 Broker 的权限不同，目标都是只读。
核对时要看每台的现值、目标值和撤销条件。

```text
PLAN  53d610  nothing has been written
  Context  prod  cluster East
  Object   topic/Orders
  Scope    2 Broker(s)
  broker-a
    order  false -> true
    perm  6 -> 4
  broker-b
    order  false -> true
    perm  2 -> 4
  Undo     available after checking the changed fields
```

`PLAN` 后的六位十六进制字符是 SHA-256 摘要的开头。摘要涵盖环境、集群、对象、
受影响的 Broker、所选字段的现值和目标值、阻止执行的原因及撤销条件。
计算前会对键排序，调整字段顺序或修改无关的消费组不会影响摘要。
表版本号不参与摘要计算。

每台主 Broker 都必须支持所需查询。只要一台 Java 或旧版 Rust Broker 明确回答不支持，
整个计划就会标为 `BLOCKED`。不支持的字段或 Topic 类型、缺失的对象也会阻止整个计划。
若计划提示了对应的旧命令，可用 `rocketmq-rs mqadmin-rs help updateTopic` 等命令
另行核对其影响。预览不会自动切换到旧命令。

预览普通配置字段时，使用 `--output json` 检查 `data.blocked` 和 `data.brokers` 下各台 Broker 的状态。
结果完整时，即使计划标为 `BLOCKED`，预览也会退出 0。
只有计划未被阻止且本机未设置只读限制时，`data.applyAvailable` 才为 `true`。
若某台 Broker 拒绝访问或无法确定其状态，预览返回 `partial`，退出 70。
`set` 不接受 `--allow-unknown`。参数无效或尝试执行不支持的变更时退出 64。

### 在本地 Broker 上预演变更

用 `set --rehearse` 预演一次变更，或用 `lab` 启动本地集群以便反复查询。
两种方式都只从已登记的源环境读取配置，写入只发生在本地临时集群。
由于需要本地写入，`ROCKETMQ_ADMIN_CEILING=read` 会阻止这两种操作。

独立的 `rocketmq-lab` 程序在同一进程中启动真实的 NameServer 和 Broker，
仅监听回环地址。Linux 归档已包含该程序，`install.sh` 会把它和 `rocketmq-rs`
装到同一目录。`cargo install` 不会安装它。从源码构建时，在工作区根目录构建两个包，
并把两个可执行文件放在一起。

```bash
cargo build -p rocketmq-lab -p rocketmq-admin-cli --bins
```

下面使用刚构建的程序，把 `prod` 换成已登记的环境名。复制 Topic 或消费组配置时，
CLI 只读取一台已登记的主 Broker，默认按 Broker 名排序后选第一台。
可用 `--broker broker-b` 指定来源，预演位点变更时也一样。

#### 预演一次变更

```bash
rocketmq-rs set prod:topic/Orders read-queues=8 --rehearse --broker broker-b --output json
```

CLI 启动临时集群，修改本地 Topic，回读后关闭集群。成功时，`status` 为
`complete`，`data.rehearsed` 为 `true`。请核对 `data.sourceBroker`、
`data.before` 和 `data.after`。
预演不能与 `--apply`、`--expect`、`--note` 或 `--review` 一起使用。
若要修改源环境，请另行预览线上变更，逐台核对现值。

#### 保持本地集群运行

```bash
rocketmq-rs lab --from prod:topic/Orders,prod:group/orders --broker broker-b
```

看到 `READY` 后，保持命令运行，另开终端。只运行一个 lab 时，
用 `rocketmq-rs ls topics --on lab:` 列出 Topic。多个 lab 并行运行时，
将 `LAB_CONTEXT` 设为目标 lab 打印的私有配置文件路径。
使用 `--output json` 时，可从 `data.contextFile` 和 `data.sourceBroker`
读取路径和源 Broker。

```bash
rocketmq-rs get lab:topic/Orders --context-file "$LAB_CONTEXT"
rocketmq-rs get lab:group/orders --context-file "$LAB_CONTEXT"
```

在第一个终端按 Ctrl+C，停止 lab 并清理临时文件。

#### 预演能验证什么

- lab 仅复制支持的 Topic 和消费组配置。源环境的消息、消费位点和凭据不会复制到本地。
- 预演顺序消息配置时，lab 可以更新本地 NameServer 的顺序消息配置表。
  在线上执行变更时，源环境的 NameServer 必须已有匹配的配置。
  预演会读取源环境的对应条目，不做修改。条目不匹配时，输出末尾显示 `BLOCKED`，
  JSON 中 `data.orderEntry.matches` 为 `false`。本地结果仍然有效，退出码仍为 0。
- Broker 配置预演覆盖上表中的六个字段。预演消费模式时，指定消费组并用 `--topic` 选择 Topic。
- 位点预演要求读写队列数相同，且在 1 到 16 之间。每个队列都使用本地测试消息，
  初始消费位点为 1。预演无法预测线上位点或重放消息量。
- 临时日志级别预演使用新建的本地账号发送签名请求。到期后，本地 Broker 自动恢复日志过滤器。
- 源端为 Java Broker 时，预演结果仅供参考。单台本地 Rust Broker 无法复现生产环境的性能、
  再均衡、故障转移或磁盘行为。

### 执行已核对的变更

以下确认规则适用于配置字段。修改[消费位点](#回退和还原消费位点)时必须在终端输入组名和摘要。

假设只想把 `broker-a` 上消费组 `order-service` 的最大重试次数改为 8。先预览这项变更。

```bash
rocketmq-rs set prod:group/order-service retry-max-times=8 --broker broker-a --output json
```

核对现值、目标值和 Broker 范围，将预览中的 `data.digest` 存入 Shell 变量
`REVIEWED_DIGEST`。下面的命令会实际修改该消费组。

```bash
rocketmq-rs set prod:group/order-service retry-max-times=8 --broker broker-a \
  --apply --expect "$REVIEWED_DIGEST" --note "CHG-42" --output json
```

- 标准输入连接终端时，标准错误也要连接终端。即使带了 `--expect`，也要输入
  对象名（这里填 `order-service`）。直接回车或名称不符会取消变更，退出 130。
- 标准输入未连接终端时，必须用 `--expect` 提供计划摘要开头的 6 到 64 位十六进制字符。
  缺少摘要或摘要不符时退出 64，不记录意图，也不写入 Broker。
- `--note` 适合填写不含敏感信息的简短工单号。`--note` 和 `--expect` 都必须与
  `--apply` 一起使用。只读限制下使用 `--apply` 会退出 77。

执行前，CLI 根据实时查询结果重新计算计划。所选字段发生变化会使原摘要失效。
修改其他消费组可能改变表版本号，但不会影响摘要。
确认后，CLI 先将意图写入本机私有操作记录，再创建写会话。
它按现有配置对 Broker 分组，逐组核对登记的主节点和现值。
CLI 保留各 Broker 上未选字段的原值，逐台回读验证，最后把结果写入本机记录。
当 Topic 原来没有显式指定消息类型时，Broker 可能将默认值写为 `NORMAL`，实际类型不变。

**Broker 的六项设置只在运行时生效。** 预览和执行结果会显示 `data.runtimeOnly: true`。
回读验证的是当前进程的配置。重启时 Broker 会重新加载启动配置。

`--max-calls` 需覆盖从查询到回读验证的全部调用。预算不足时可用 `--broker` 缩小范围。
如果 Broker 不支持条件写入，CLI 不会自动改用旧命令。
如果变更需要改写 NameServer 中的顺序消息配置表，CLI 会停止执行。

退出 0 表示所有目标均已验证或原本就符合要求。执行中遇到失败时，命令停止并退出 70，
不自动回滚已完成的变更。重试前先查看 `data.changed`（已改）、
`data.unchanged`（未改）、`data.uncertain`（不确定）和 `data.brokers` 中的逐台结果。
“未改”指本次命令未修改该 Broker，包括原值相同、请求被拒或跳过的情况。
如果 `data.receiptSaved` 为 `false`，请保留完整的操作编号，重试前先核对现值。
用 `rocketmq-rs ls ops` 查看记录，或用 `rocketmq-rs get op/7e91` 查看详情，
把 `7e91` 换成 `data.operationId` 或其唯一前缀。若执行时指定了 `--context-file PATH`，
查询记录时也要指定同一文件。

### 临时调整 Broker 日志级别

选择一台已登记的 Rust 主 Broker，省略 `/config`，单独预览 `log-level`。

```bash
rocketmq-rs set prod:broker/broker-b log-level=debug --logger rocketmq_broker::processor --for 15m
```

**这项变更会替换整个日志过滤器**。示例使用 `info,rocketmq_broker::processor=debug`，
所有以该前缀开头的日志目标都会生效，包括子模块。CLI 检查你输入的前缀，
开启调试日志前请先确认它覆盖哪些子模块。未匹配的目标使用 `info`，
到期后由 Broker 恢复启动时的过滤器。
Java Broker 不支持这种临时设置，CLI 也不会改用永久更新命令。

- Broker 必须同时启用认证和授权，并设置 `logging.reload.enabled = true`。
  操作账号需有读取运行时信息和调用 `UpdateBrokerConfig` 的权限。
- 在 `[contexts.prod.credentials]` 中用 `access_key_env` 和 `secret_key_env`
  指定存放签名凭据的环境变量名。请勿将密钥写入文件。Broker 需接受 `HmacSHA256` 签名，
  生产环境请启用验证服务端证书的 TLS。遇到退出码 77 时，检查
  `ROCKETMQ_ADMIN_CEILING=read`、Broker 的认证和授权开关、AccessKey 及账号权限。
- 级别仅支持 `info` 和 `debug`，时长用整秒或整分钟表示，范围为 60 到 900 秒。
  CLI 先在本地检查时长和模块名。模块路径须以 `rocketmq_broker::` 开头，
  采用小写，最长 128 字节，不能包含 `auth`、`message`、`store` 等受保护的名称。

加上 `--output json`，查看预览中的 `data.applyAvailable` 和 `data.reason`。
设置 `--max-calls` 时，预览需 2 次调用，执行需 8 次。确认后加 `--apply`，
在终端按提示输入 `broker-b`。脚本用 `--apply --expect "$REVIEWED_DIGEST"` 传入
已核对的 `data.digest`。`--note` 只能与 `--apply` 一起使用。

请与其他操作人员协调。CLI 只发送一次写请求，发送前会再次检查，发现任何临时设置
仍在生效就停止。Broker 无法原子地完成检查和写入。写入后，CLI 回读并核对操作编号、
完整过滤器和到期时间。结果不确定时退出 70，不会自动重试。重试前先核对 Broker 的实时状态。

用 `rocketmq-rs ls ops --on prod:broker/broker-b` 或 `rocketmq-rs get op/ID` 查看记录。
只有已验证的回执才包含 Broker 返回的到期时间。到期后显示的 `restored automatically`
（已自动恢复）由本机时钟和回执离线推算。若时钟有偏差、Broker 重启或恢复出错，
请重新预览以核对实时日志级别。临时日志设置不支持 `undo`。

### 撤销已验证的变更

撤销[消费位点变更](#回退和还原消费位点)前须先停组。撤销配置变更时，按以下步骤逐字段核对。

在执行原变更的机器上，从 `ls ops` 找到操作编号或其唯一前缀。若原来指定过
`--context-file PATH`，请继续使用同一文件。CLI 会核对记录中的环境、集群和固定的
Broker。可选的 `--context` 和 `--cluster` 必须与记录一致。

```bash
rocketmq-rs undo op/7e91 --output json
```

原变更部分成功时，`undo` 只处理已验证写入成功的 Broker。可在 `data.excluded` 中
查看排除的 Broker。缺少结果文件时无法撤销，请用 `rocketmq-rs get op/7e91` 查看现值。
`data.comparisons` 按 Broker 列出实际改过的字段及三方比较结果。

| 现值 | 处理方式 |
| --- | --- |
| 等于改后值 | 恢复该 Broker 上的改前值。 |
| 等于改前值 | 跳过该字段。 |
| 两者都不相等 | 停止整个计划，列出改前值、改后值和现值。 |

其余字段保留现值。修改其他消费组导致表版本号变化，不会阻止撤销。
确认 `data.applyAvailable` 为 `true`，将本次撤销预览的 `data.digest` 保存为
`UNDO_DIGEST` 后再执行。

```bash
rocketmq-rs undo op/7e91 --apply --expect "$UNDO_DIGEST" --note "CHG-42" --output json
```

脚本必须提供 `--expect`。在终端中需准确输入对象名，例如 `order-service`。
撤销与 `set` 一样使用条件写入并逐台回读验证。用新的操作编号可以撤销这次还原。
`new`、`rm`、`run` 和首次指定消费模式的操作均无法撤销。

#### 缩减队列前先消费完新增队列中的消息

例如，队列数从 8 增至 16 后，8 至 15 号队列里仍有未消费的消息。
用 `rocketmq-rs undo op/8c20` 预览分步计划。检查消费进度时无法锁定写入，
请在整个变更期间暂停生产者。第一步执行后，使用旧路由或显式指定队列 ID 的生产者仍可能向待缩减的队列写入消息。

1. 用 `rocketmq-rs undo op/8c20 --step 1` 预览将写队列数减至 8 的计划。
   执行这一步，让路由公布较小的写队列数。
2. 保持消费者运行，重复执行 `rocketmq-rs undo op/8c20 --output json`，
   查看 `data.queues`，直到所有消费组都读完 8 至 15 号队列中的消息。
3. 用 `rocketmq-rs undo op/8c20 --step 3` 预览恢复读队列数的计划，再单独执行。
   CLI 会再次检查。若仍有未消费的消息或无法确定消费进度，CLI 会拒绝缩减读队列。

每次写入都要在对应的 `--step` 命令上加 `--apply`。脚本还需用 `--expect`
传入该步骤单独核对过的计划摘要。

### 回退和还原消费位点

变更期间请暂停该组的消费者。位点从 11800 回退到 11200 后，消费者可能会重复处理
位点 11200 到 11799 的消息。如果在消费进度追上之前还原到 11800，就可能跳过这段范围内尚未处理的消息。

```bash
rocketmq-rs set group/invoice-worker offset=2026-12-12T10:00:00+08:00 \
  --topic InvoiceIssued --context east-test --output json
```

单独设置 `offset`，指定 `--topic` 和带明确时区的 RFC 3339 时间，小数秒最多三位。使用已登记的环境，
固定完整可读路由上的所有主节点。队列较多时请调高 `--max-calls`，为全部检查预留调用次数。
在线上预览或变更位点时不能用 `--broker` 缩小范围。
只读预览的 `data.preview` 与 `rocketmq-admin-cli plan offset` 的队列计划一致，位点只会回退或保持不变。
任一队列缺少提交值、有待处理的重置、目标已超出保留范围或无法取得证明，整批回退都会被阻止。
Java 或旧版 Rust Broker 可能无法提供所需证明。缺少证明或不支持条件写入时，
预览会返回 `data.legacyCommand`。用 `rocketmq-rs mqadmin-rs help resetOffsetByTime`
查看旧命令的帮助。CLI 不会自动改用无条件重置。用 `data.consequences` 逐队列核对影响。

在预览命令后加上 `--apply` 即可执行。也可以将审阅结果保存到新的私有文件，
在五分钟内用 `--review` 传入，让 CLI 与实时重建的计划比对。

```bash
rocketmq-admin-cli plan offset --context east-test --topic InvoiceIssued \
  --group invoice-worker --rewind-to 2026-12-12T10:00:00+08:00 --save ./review.json
rocketmq-rs set group/invoice-worker offset=2026-12-12T10:00:00+08:00 \
  --topic InvoiceIssued --context east-test --review ./review.json --apply --output json
```

回退和撤销时，`--apply` 都要求标准输入和标准错误连接终端。
按提示准确输入组名、一个空格和当前 `data.digest` 的六位小写十六进制字符，例如 `invoice-worker 7c14e2`。
不接受 `--expect` 或 `--yes`。重定向标准输入或标准错误时直接退出 64，不读取标准输入。
确认时直接回车、按 Ctrl+C 或输错短语均取消操作，退出 130，写入次数为零。

CLI 在写会话中重建计划。开始写入之前，集群身份、路由或任一队列位点有变，整批停止，退出 70。
写入时 Broker 逐队列检查预期位点，CLI 对变更的队列逐一回读。全部队列都未变化或验证通过时退出 0。
**跨队列写入不具有原子性**。发生错误后，CLI 会停止后续写入，之前成功写入的位点仍然生效。请检查 `data.queues`。

| 队列结果 | `applied` | 含义和后续处理 |
| --- | --- | --- |
| `unchanged` | `false` | 不写入，也不回读验证。 |
| `verified` | `true` | 回读值与目标一致。保留操作编号。 |
| `conflict` | `false` | 位点已变，Broker 拒绝写入。请检查新值。退出 70。 |
| `unknown` | `null` | 未收到写入响应。不要重发，先读现值再制定新计划。退出 75。 |
| `unverified` | `true` | Broker 已确认写入。只重试读取。退出 70。 |
| `not_sent` | `false` | 因前序失败或中断而未发送。队列之间中断时退出 130。 |

**撤销前先停止组内所有客户端。** 将 `4a21` 替换为操作编号或唯一前缀。
核对回执、实时位点和撤销预览中的 `data.consequences`，再用本次摘要确认。

```bash
rocketmq-rs get op/4a21
rocketmq-rs ls queues --on group/invoice-worker --context east-test --output json
rocketmq-rs undo op/4a21 --output json
rocketmq-rs undo op/4a21 --apply --output json
```

即使原操作只成功了一部分，撤销也只处理已验证写入的队列。仅凭现值相符不能替代回执。
已还原的队列会跳过。现值与改前和改后值均不符、目标超出保留范围或无法确认消费组已离线，都会阻止整批撤销。
原写入留下的重置标记尚未处理时，CLI 会额外读取一次消费者实际可见的位点。
只有该值与位点表一致且消费组保持离线，才允许撤销。

### 创建 Topic 或消费组

`new`、`rm` 和远程 `run` 命令需要已注册的环境，默认只做预览。要将 `prod` 中
`Orders` 的基本配置复制到 `east-test`，先注册这两个环境。

```bash
rocketmq-rs new east-test:topic/OrdersCopy --like prod:topic/Orders --output json
```

核对 `data.brokers`，确认 `data.applyAvailable` 为 true，将本次预览的
`data.digest` 保存为 `REVIEWED_DIGEST`。以下命令会创建 Topic。

```bash
rocketmq-rs new east-test:topic/OrdersCopy --like prod:topic/Orders \
  --apply --expect "$REVIEWED_DIGEST" --output json
```

脚本必须通过 `--expect` 传入已核对的摘要。终端交互时，即使指定 `--expect`，
仍须准确输入对象名（本例为 `OrdersCopy`）。`new` 和 `rm` 默认选择所有已注册的主
Broker，可重复指定 `--broker NAME` 缩小范围。`new` 要求目标在每个选中的
Broker 上都不存在，按此条件创建后逐个回读验证。

- 新 Topic 默认有 8 个读队列和 8 个写队列，`perm=6`、`order=false`、
  `message-type=normal`。新消费组默认最多重试 16 次。
- `--like` 从同类对象复制 `set` 表中的基本字段，按 Broker 逻辑名称匹配。
  找不到同名 Broker 时，所有可用来源的基本配置必须一致。可用 `FIELD=VALUE`
  覆盖默认值或复制的值。附加属性、消费组重试策略、消息和位点不会复制。
  使用 `order=true` 时，执行前会检查所有有序 Topic 的 NameServer 配置。若需修改配置，整批会在首次写入前停止。

批量创建时，用 `rocketmq-rs new -f objects.yaml --output json` 预览。YAML 或 JSON
列表最多 1 MiB，须包含同一环境下 1 至 64 个不重复的目标。

```yaml
- address: east-test:topic/OrdersCopy
  like: prod:topic/Orders
- address: east-test:group/orders-copy
  fields: {retry-max-times: 8}
```

核对 `data.items` 后使用整批的摘要。每个开始执行的对象单独记录意图和结果，
首个失败会中止后续操作。

### 删除前检查使用情况

```bash
rocketmq-rs rm east-test:topic/OrdersCopy --output json
```

在 `data.usage` 中查看实时引用关系。有消费者在线、Topic 在最近 10 分钟内有写入，
或检查结果不完整时，默认禁止删除。Broker 无法确定生产者写入哪个 Topic，
单独出现 `Producers unknown` 不会阻止删除。如果确实要承担风险，需加上
`--even-if-in-use` 重新预览，使用新摘要执行时也要保留该选项。

**请先停止相关流量。** CLI 在确认后复查使用情况，删除前逐个核对 Broker 配置，
删除后回读确认对象已不存在。Broker 不支持原子条件删除。删除 Topic 会移除消息和
位点，删除消费组会移除该组位点。NameServer 可能仍保留路由。本机计划只可用于重建基本配置。

### 执行一次性操作

用 `rocketmq-rs run send-check east-test:topic/OrdersCopy` 预览。
实际执行会发送真实消息，请核对目标范围。

| `rocketmq-rs run` 后的参数 | 执行效果 |
| --- | --- |
| `clean-cq broker/NAME [--topic TOPIC]` | 清理整个 Broker 上所有符合条件的队列。`--topic` 只校验路由。 |
| `clean-topics broker/NAME` 或 `clean-log broker/NAME` | 清理闲置 Topic 数据或请求清理过期 CommitLog。 |
| `reset-flush-offset broker/NAME:ID --offset N` | 在副本（ID > 0）上设置主节点刷盘位点。消费位点保持不变。 |
| `switch-timer broker/NAME --role F` | 切换到文件时间轮（`F`）或 RocksDB 时间线（`R`）引擎。 |
| `lite-dispatch broker/NAME --topic TOPIC --group GROUP` | 为组内所有客户端触发 Lite 分发，可加 `--client-id ID` 限定单个客户端。`--topic` 仅用于选择路由。 |
| `send topic/NAME --body TEXT` | 发送一条消息。可选 `--keys KEYS`、`--tags TAGS`，也可成对指定 `--broker NAME --queue N`。 |
| `deliver topic/NAME --message-id ID --group GROUP --client-id CID` | 使用物理消息 ID。CLI 会先核对消息所属的 Topic 和 Broker，再请求直投。客户端可能重复处理消息。 |
| `send-check topic/NAME`、`send-check broker/NAME` 或 `send-check cluster/NAME` | 默认 `--count 2 --size 128`（字节）。Topic 至少发两条，集群按每个主 Broker 计数，单个 Broker 额外发送一条预热消息。 |

`run elect broker/NAME` 和 `run clean-metadata controller/NAME` 仅通过
`data.legacyCommand` 预览兼容命令。用户、ACL、Controller 配置、NameServer 配置和键值的变更、
`set topic/NAME/order` 以及删除冷数据限流配置也仅支持预览。
`run clean-ops` 会立即清理过期的本机记录。

上述操作均不自动重试、回滚或撤销。结果未知时，先用 `rocketmq-rs get op/ID`
查看记录并核查目标，再决定是否重试。

### 查看本机操作记录

用 `ls ops` 查看本机记录的变更，加上 `--on` 可只看某个对象。
每次操作都有一个随机生成的 8 位十六进制编号。列表显示能唯一识别这条记录的最短前缀。
请将示例中的 `7e91` 换成列表中的前缀。前缀匹配多条记录时，命令会报错。

```bash
rocketmq-rs ls ops
rocketmq-rs ls ops --on prod:group/order-service
rocketmq-rs get op/7e91
```

记录保存在与 `contexts.toml` 同级的 `ops/` 目录中，默认路径为
`~/.config/rocketmq/ops/`。用 `--context-file PATH` 指定另一份私有配置文件时，
会读取该文件旁的记录。在 Unix 上，目录权限为 `0700`，文件权限为 `0600`。
Windows 使用访问控制列表限制访问。

执行变更前，必须先将意图写入 `<id>.plan.json`，执行后再将结果写入
`<id>.result.json`。位点变更会逐队列记录原位点和目标位点。
记录中的配置仅包含允许的字段，消费组附加属性只保留键名。消息正文不会写入记录。
`--note` 仅用于记录变更的命令。
请勿在备注中填写凭据或消息正文。

即使显示 **result unknown**（结果未知），`ls ops` 也只读本地文件。
缺失的 `run` 和 `log-level` 结果无法从现值推断。配置或位点变更缺少结果文件时，
`get op/…` 会按记录中的环境、集群和固定的 Broker 查询现值，忽略终端中的默认环境。
目标身份核对失败时，现值仍为未知。现值与目标值相符，
也无法据此判断是谁做了修改。查询结果仍为 `partial`，退出码为 70，
加上 `--allow-unknown` 后退出码为 0。

记录不会自动删除。手动运行 `rocketmq-rs run clean-ops` 可清理自写入意图起
已超过 90 天的记录。用 `--keep-days N` 指定其他正整数天数。
`ROCKETMQ_ADMIN_CEILING=read` 会阻止清理。本机记录不包含通过其他工具或机器
所做的变更，不能充当集群审计日志。可用 `diff` 比较两次观测结果。

### 在脚本中读取 JSON 结果

使用 `catalog` 可离线查看当前版本支持的命令。结果的 `data` 对象列出动词及其操作类型、
选项、可筛选的列及其调用开销、单位和退出码。前三条命令在本地运行，
最后一条使用已注册的 `east-test` 上下文。

```bash
rocketmq-rs catalog --output json
rocketmq-rs ls groups --columns --output json
rocketmq-rs ls groups --explain --where "lag > 10000" --output json
rocketmq-rs ls groups --context east-test --where "lag > 10000" --allow-unknown --output json
```

读取 `data` 前，先确认 `schema` 为 [`rocketmq.admin/v1`](https://github.com/mxsm/rocketmq-rust/blob/main/rocketmq-tools/rocketmq-admin/rocketmq-admin-cli/schema/rocketmq.admin-v1.schema.json)，
并核对 `operation` 是否与执行的命令一致。
前三条命令成功时，`status` 均为 `local`，退出码为 0。
`--columns` 将列定义写入 `data.columns`，`--explain` 将调用估算写入 `data.plan`。
使用 `--show-target` 时，从 `scope` 读取所选目标。使用 `ls`、`get` 和 `refs`
实时查询时，应结合 `scope` 解读 `data.rows`。

| 查询结果 | `status` | `exitCode` 和进程退出码 |
| --- | --- | --- |
| 所需数据全部读到 | `complete` | 0 |
| 部分结果无法确定 | `partial` | 70 |
| 同样的部分结果，加上 `--allow-unknown` | `partial` | 0 |

只有脚本能处理不完整的结果时才使用 `--allow-unknown`。
例如，[消费组查询结果](https://github.com/mxsm/rocketmq-rust/blob/main/rocketmq-tools/rocketmq-admin/rocketmq-admin-cli/schema/examples/preview-ls-partial.json)
中无法确定的内容会保留，退出码从 70 变为 0。遇到致命错误时仍返回非零值。
顶层 `unknown` 数组中的每一项都用 `subject` 和 `reason` 标明无法确定的内容和原因。
`next` 数组中的每条建议都包含原因 `why`、操作类型 `effect` 和以 `rocketmq-rs`
开头的参数数组 `argv`。`diff`、`wait` 等查询的 `effect` 为 `read`，
`undo` 预览则为 `preview`。`next` 不包含 `--apply`。采纳建议前请核对目标和参数，
将参数逐个传给可信的可执行文件，切勿将数组拼接成 Shell 代码执行。

### 限制当前终端只能运行只读命令

使用仅有集群读取权限的账号。还可以在运行 CLI 的终端中设置
`ROCKETMQ_ADMIN_CEILING=read`，增加一道本地检查。

```bash
export ROCKETMQ_ADMIN_CEILING=read
rocketmq-rs --show-target --context east-test --output json
```

在 PowerShell 中使用 `$env:ROCKETMQ_ADMIN_CEILING = 'read'`。此时只允许通过
`rocketmq-rs` 预览 `set`、`undo`、`new`、`rm` 和远程 `run` 命令，运行
`ls`、`get`、`refs`、`why`、`wait`、`watch <地址>`、
`record`、`record pack`、`diff`、`tail`、`catalog`、`completion`、`--show-target`
及查看帮助和版本。写操作、原有任务以及 `mqadmin-rs`、`rocketmq-admin-cli` 等兼容入口
都会在建立会话前以 77 退出。变量值只能为 `read`，其他值（包括空字符串）都会返回 64。
未设置该变量时，已有命令保留原有输出和退出码。

### 补全命令和对象名称

每次打开终端后，加载一次由已安装的 `rocketmq-rs` 生成的补全脚本。在 Bash 中执行以下命令。

```bash
source <(rocketmq-rs completion bash)
```

在 PowerShell 中，选择自己管理的目录保存并加载脚本。

```powershell
rocketmq-rs completion powershell | Set-Content -Encoding utf8 .\rocketmq-rs-completion.ps1
. .\rocketmq-rs-completion.ps1
```

`--generate-completion` 是 `completion` 的别名。脚本可在本地补全命令和选项。
设置默认目标后，输入 `rocketmq-rs get group/ord` 并按 Tab 键即可查找匹配的消费组名。
脚本调用内部命令 `__complete`，以只读方式查询消费组、Topic 或 Broker 名称。
查询的时间预算为 300 毫秒。超时时不返回候选项，也不输出提示。

## 复用脚本前核对 Java 命令

Admin CLI 归档里的 `bin/mqadmin-rs` 是 Rust CLI 的硬链接。运行 `mqadmin-rs help topicRoute` 即可查看 `rocketmq-admin-cli topic topicRoute` 的选项。扁平命令名忽略大小写。切换脚本前请核对选项和输出格式。例如，`updateSubGroup` 输出的是 Rust 结构体。归档把 `mqadmin` 这个名称留给 Java 版使用。

`addBroker` 和 `removeBroker` 依赖 Java 的 BrokerContainer。使用 Rust 时，请将每个 Broker 作为独立进程运行。

### 执行前核对操作目标

- `listAcl -s User:alice -r Topic:Orders` 同时按主体和资源过滤，还需指定 Broker 或集群。
- `updateBrokerConfig -c DefaultCluster` 现在默认只选择主节点。加 `-a true` 才包含副本。写入前用 `--dry-run` 逐台核对。使用 `-b` 时只选择指定的 Broker。
- `queryMsgById` 用 `-i` 指定物理消息 ID。指定 `-t` 后，可用 `-c` 校验集群或 LMQ 父 Topic 的路由。用 `-f` 或 `--charset` 指定编码，`-p false` 隐藏正文。

查询逻辑消息队列（LMQ）时，用 `-t '%LMQ%$Orders$vip' -c Orders` 指定队列和父 Topic。CLI 会核对物理位点、父 Topic 和分发列表中的完整队列名。重发时须选定一个 LMQ，副本写入父 Topic，只向所选逻辑队列分发。

**投递消息会产生写入。** 指定 Topic 和消息 ID 后，`-g GROUP -d CLIENT` 将消息直接交给一个在线的推送客户端。`-s true` 将副本重发到原 Topic，`-u UNIT` 指定生产者单元。两种模式均在终端询问，回车取消。重定向标准输入或标准错误的脚本和使用 `-y` 的调用会直接执行。遇到失败时，请先排查重复处理。

## 诊断客户端前先读取路由

以下命令观察[教程集群](../getting-started/local-source.md)：

```bash
cargo run -p rocketmq-admin-cli -- cluster clusterList -c DocsCluster
cargo run -p rocketmq-admin-cli -- topic topicList -n 127.0.0.1:9876
cargo run -p rocketmq-admin-cli -- topic topicRoute -t DocsFirstMessage -n 127.0.0.1:9876
cargo run -p rocketmq-admin-cli -- topic topicStatus -t DocsFirstMessage -n 127.0.0.1:9876
cargo run -p rocketmq-admin-cli -- broker brokerStatus -b 127.0.0.1:10911
```

`clusterList` 展示注册信息；`topicRoute` 展示主题返回的 Broker 地址与队列；`topicStatus` 展示队列偏移量边界；`brokerStatus` 查询指定 Broker 的运行数据。路由可见不能证明持久化、复制或应用消费已成功。

有多个 NameServer 时，分别指定单个地址查询，以定位观察差异。从应用网络测试路由返回的地址。Broker 主机上的 Admin 可能成功，但远端客户端仍无法访问对外公布的回环地址。

## 观察消费者与进度

```bash
cargo run -p rocketmq-admin-cli -- connection consumerConnection -g docs_first_message_consumer -b 127.0.0.1:10911
cargo run -p rocketmq-admin-cli -- consumer consumerProgress -g docs_first_message_consumer -t DocsFirstMessage -n 127.0.0.1:9876
```

连接查询面向一个 Broker，展示该组当前的客户端、订阅观察结果，其领域是 `connection`，不是 `consumer`。进度查询把消费者组已提交的队列位置与 Broker 队列边界关联起来。调查是否推进时，应在已知时间间隔内查询两次，并保持主题、组、Broker 名称和队列 ID 对应一致。

| 观察结果 | 解释与下一步 |
| --- | --- |
| 没有注册客户端 | 检查启动生命周期、组名、心跳/连接、认证，以及所用客户端模式是否产生该观察信息 |
| 有连接但进度不动 | 检查订阅过滤、队列分配、处理结果、重试与偏移量/回执完成 |
| 进度落后于最小保留偏移量 | 数据可能已超出本地保留范围；检查消费者的偏移量修正和业务核对 |
| 显示积压为零 | 该时刻观察到的提交位置已追平，不能证明独立业务数据库已经提交 |
| 重启后重复处理 | 检查业务完成是否早于偏移量/ACK 持久化，并实施[幂等投递处理](../guides/delivery-and-retry.md) |

LitePull 本地 `commit_all` 与随后 Broker 可见的持久化不是同一步。POP 使用回执完成与不可见期，不能把传统组偏移量查询当作所有已取出消息均被 ACK 的证明。

### 消费组查询的退出码

当 `consumer consumerProgress -g GROUP` 没有返回记录，或 `connection consumerConnection -g GROUP`
报告没有在线客户端时，CLI 会读取每个主节点的消费组清单。即使通过 `-b` 指定了 Broker，
也要配置 `NAMESRV_ADDR`，且指定的 Broker 必须在发现结果中。读取清单可避免因组名拼写错误而创建新组。
使用 `-t` 或 `-c` 时，进度查询为空仅表示所选范围内没有返回位点。

| 观察结果 | 退出码 | 下一步 |
| --- | ---: | --- |
| 组存在，尚未提交位点 | `0` | 先核实首次位点提交，再判断积压。 |
| 所有主节点都已应答，清单中均无此组 | `66` | 核对组名和集群。 |
| 组存在，没有在线客户端 | `66` | 检查客户端启动和注册情况。 |
| 主节点发现或清单读取不完整 | `70` | 检查网络和读取清单的权限后重试。 |

原先用退出码 `64` 判断消费者离线的脚本应改为处理 `66`。查询有记录时沿用原表格格式。

## 检查复制与 Controller 权限

在 [HA 教程](../deployment/high-availability.md) 中，选择**当前** Controller Leader 的 remoting 地址：

```bash
cargo run -p rocketmq-admin-cli -- controller getControllerMetaData -a 127.0.0.1:19878
cargo run -p rocketmq-admin-cli -- ha getSyncStateSet -a 127.0.0.1:19878 -c DocsCluster -b docs-ha
cargo run -p rocketmq-admin-cli -- ha haStatus -b 127.0.0.1:10911
```

这些地址是示例，不代表第一个节点始终为 Leader，也不代表 `10911` 始终对应可写 Broker。计划重启前，比较实际 Leader/角色、权限 epoch、同步成员关系与复制进度。副本已注册不等于它能满足当前写入要求。Controller 保存权限元数据，不保存消息正文备份。

## 创建隔离的教程资源

以下命令会**创建或更新元数据**，仅针对隔离的教程资源名和目标集群执行：

```bash
cargo run -p rocketmq-admin-cli -- topic updateTopic -t DocsFirstMessage -c DocsCluster -r 4 -w 4 -n 127.0.0.1:9876
cargo run -p rocketmq-admin-cli -- consumer updateSubGroup -g docs_first_message_consumer -c DocsCluster
```

复用已有主题、组可能修改其配置。操作后查询路由并观察组行为。面向整个集群的操作可能影响多个 Broker，不是跨节点事务；应逐目标检查失败与最终状态。

这两条命令会替换整份配置。例如，`updateTopic` 省略 `-r` 和 `-w` 会把读写队列数都重置为 8。
写入前，请查看标准错误中逐台列出的未指定且会变化的字段。读取失败时会警告当前配置未知，
新建对象时不警告。

出现警告且标准输入和标准错误都是终端时，可按回车取消，补齐要保留的字段后再执行。
输入 `yes` 则接受默认值。指定 `-y` / `--yes` 或重定向任一流时仍会警告，但会跳过确认直接执行。

## 改变消费或移除状态的操作

以下确认规则适用于旧命令。使用 `rocketmq-rs set` 和 `undo` 修改位点时，请参阅[回退和还原消费位点](#回退和还原消费位点)。

删除 Topic、消费组、用户、ACL、键或 Broker 配置前，请在终端提示中核对对象与范围。
清理、重置位点和跳过积压时也会确认。按回车取消，输入 `yes` 继续。取消后命令正常退出，
不发送请求。`cleanExpiredCQ --dry-run` 预览时跳过确认。

只有标准输入和标准错误都是终端时才会提问。可用 `-y` 或 `--yes` 跳过确认。
脚本重定向任一流后会直接执行，请在调用前核对操作目标。只重定向标准输出时仍会确认。

| 命令类别 | 执行前需要明确的影响 |
| --- | --- |
| `offset resetOffsetByTime` | 修改组的队列位置；向前回退会重放保留数据，向后跳转会跳过处理 |
| `offset cloneGroupOffset` | 按另一个组替换目标进度；两组订阅与业务完成情况可能不同 |
| `offset skipAccumulatedMessage` | 跳过积压，不会补做对应业务工作 |
| `consumer deleteSubGroup` / `topic deleteTopic` | 移除应用依赖的元数据；数据清理与路由收敛是其他效果 |
| Broker 配置与清理命令 | 按具体操作影响请求接纳、保留策略或持久化状态 |

重置前停止或协调相关消费者，记录各队列原位置，确认仍保留的数据区间，并决定应用如何处理重放或跳过。可先查询当前帮助，不变更状态：

```bash
cargo run -p rocketmq-admin-cli -- offset resetOffsetByTime --help
```

`-s` / `--timestamp` 接受 epoch 毫秒、帮助中规定的时间格式或 `now`。按 Topic 重置时，用 `-c CLUSTER` 限定集群，回退旧接口时也会保留这个范围。CLI 默认请求 `-f false`。服务端重置可能忽略该标志，请逐个核对位点。

只重置一个物理队列时，用 `-b ADDRESS -q QUEUE` 指定启用了 `useServerSideResetOffset=true` 的主节点和队列。用 `-o OFFSET` 指定位点或用 `-s TIME` 按时间查找，前者优先。命令会先检查队列范围，不会回退到整个 Topic。通知失败时，重试前请核对位点是否已改变。

## 错误与离线检查

参数解析失败时，CLI 返回退出码 `64` 和错误码 `core.argument.invalid`。
选项值不合法时，错误提示会指出选项名和可选值（如有）。选项或子命令拼写错误时，
从可执行文件名后的第一个参数开始计数。CLI 可给出拼写建议，即使加上 `--verbose` 也不回显被拒绝的输入。

记录命令领域、非秘密参数、端点、时间、退出码与稳定错误码。`--verbose` 增加受控诊断字段，不应因此打印完整凭据或消息正文。服务端不支持操作、认证拒绝、参数无效和 Broker 不可达，需要不同处理。

`rocketmq-store-inspect` 是单独的离线工具包，二进制名称为 `rocketmq-cli-rust`，不连接集群。按[备份恢复](backup-recovery.md)与[升级回退](upgrade-rollback.md)的说明，用它检查已停止或一致性复制的存储状态，不把它当作在线 Admin 替代品。

## 源码索引

[CLI 命令注册](https://github.com/mxsm/rocketmq-rust/tree/main/rocketmq-tools/rocketmq-admin/rocketmq-admin-cli/src/commands)、[凭据与错误处理](https://github.com/mxsm/rocketmq-rust/blob/main/rocketmq-tools/rocketmq-admin/rocketmq-admin-cli/src/rocketmq_cli.rs)、[Admin Core](https://github.com/mxsm/rocketmq-rust/tree/main/rocketmq-tools/rocketmq-admin/rocketmq-admin-core)、[离线检查工具](https://github.com/mxsm/rocketmq-rust/blob/main/rocketmq-tools/rocketmq-store-inspect/README.md)。
