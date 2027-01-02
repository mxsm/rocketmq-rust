# rocketmq-admin-cli

[![Crates.io](https://img.shields.io/crates/v/rocketmq-admin-cli.svg)](https://crates.io/crates/rocketmq-admin-cli)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](../../../LICENSE-APACHE)

`rocketmq-admin-cli` 是
[rocketmq-rust](https://github.com/mxsm/rocketmq-rust) 工作区的命令行管理适配器。它提供 Java-compatible
RocketMQ admin 命令面、shell completion 生成、确认提示、进度显示、终端渲染以及 table/JSON/YAML 输出，
同时把可复用的 admin 行为委托给 [`rocketmq-admin-core`](../rocketmq-admin-core)。

该 crate 面向需要使用 CLI 进行 RocketMQ 集群巡检和维护的运维人员，也面向需要迁移或扩展 RocketMQ admin 命令、但不希望把终端 UI 逻辑耦合到共享 admin service 的贡献者。

[English](README.md)

## 架构

![rocketmq-admin-cli architecture](../../../resources/admin-cli-architecture.svg)

CLI 将本地分派和远端执行分开处理。

- 两个二进制都调用 `entry::main`，由它处理发布版本参数，在使用 16 MiB 栈的独立线程上解析命令行。
  `RocketMQCli` 保留 Java 兼容写法，包括 `-bn`、`-pdf` 和以空格分隔的布尔值。
- `show`、`find`、`explain`、`context show`、帮助、用法错误和四种补全脚本的生成在创建运行时前处理完毕。
  远端域命令校验原有 ACL 环境变量。`doctor` 仅使用所选环境的凭据引用。
  远端命令初始化远程通信默认值，退出时先关闭客户端，再关闭运行时。
- 私有命令目录从 Clap 提取规范名称、别名、选项和互斥约束，按完整命令路径记录已核查的副作用。
  17 个命令域共 103 个命令，涵盖 94 个活跃 Java 操作和 9 个 Rust 扩展。别名、自动生成的帮助、独立的 `show`、`find`、`explain`、`context show`、`doctor`
  和两个已排除的 BrokerContainer 操作不计入域命令。
- **命令适配器**：各 subcommand 将 CLI 参数转换为 `rocketmq-admin-core` request DTO，调用 core service，并渲染结构化结果。
- **Core services**：`rocketmq-admin-core` 持有 CLI 和 TUI 复用的 admin request model、service、routing 和 RPC-facing 行为。
- **终端 UX**：formatter、彩色状态输出、确认提示、进度条和 completion script 保留在该 crate 中。

未来的 TUI 或 GUI adapter 应依赖 `rocketmq-admin-core`，而不是依赖 `rocketmq-admin-cli`。

## 能力

- 为 cluster、broker、topic、consumer、message、auth、HA、export 和 controller 操作提供 Java-compatible admin command names。
- 提供 root help、domain help 和分类 `show` 命令表。
- 为 `bash`、`zsh`、`fish` 和 `powershell` 生成 shell completion。
- 在需要访问集群的命令上通过 `-n` / `--namesrvAddr` 输入 NameServer 地址。
- 支持部分 Java admin flag 和 command alias 兼容处理。
- 提供 table、JSON 和 YAML formatter 基础设施。
- 为危险操作提供 confirmation helpers，并在 common args 上支持 `--yes`。
- 为长时间操作提供 progress bar 和 spinner helpers。
- 集成 `rocketmq-admin-core`、`rocketmq-transport`、`rocketmq-model` 和共享 admin RPC stack。

## 快速开始

无需 RocketMQ 集群即可运行本地 help：

```bash
cargo run -p rocketmq-admin-cli -- --help
cargo run -p rocketmq-admin-cli -- topic --help
cargo run -p rocketmq-admin-cli -- show
```

[用两次采样诊断积压](#用两次采样诊断积压)或[在固定窗口内观察积压](#在固定窗口内观察积压)前，请先配置私有上下文。

生成 shell completion：

```bash
cargo run -p rocketmq-admin-cli -- --generate-completion bash
cargo run -p rocketmq-admin-cli -- --generate-completion zsh
cargo run -p rocketmq-admin-cli -- --generate-completion fish
cargo run -p rocketmq-admin-cli -- --generate-completion powershell
```

构建两个发布版二进制：

```bash
cargo build --release -p rocketmq-admin-cli
```

生成的可执行文件位于：

```text
target/release/rocketmq-admin-cli
target/release/rocketmq-rs
```

在 Windows 上，Cargo 会添加 `.exe` 后缀。

## 试用 rocketmq-rs 预览入口

`cargo run -p rocketmq-admin-cli --` 仍默认运行原来的 CLI。加上
`--bin rocketmq-rs` 可以试用新入口。程序按可执行文件名选择语法，使用硬链接时也一样。

```bash
cargo run -p rocketmq-admin-cli --bin rocketmq-rs -- diagnose lag --help
rocketmq-rs find lag --output=json
rocketmq-rs mqadmin-rs help consumerProgress
```

`diagnose`、`watch lag`、`inspect`、`plan`、`snapshot`、`find`、`explain`、
`context` 和 `doctor` 保持原有输出和退出码。使用命令域或 Java 扁平命令时，请加
`mqadmin-rs` 前缀。例如，`rocketmq-rs consumerProgress` 会在连接集群前以 64 退出。
错误信息给出兼容写法，有对应新语法时也用占位符展示建议写法。程序不会自动执行建议。

Linux 归档通过硬链接提供 `rocketmq-rs` 和 `mqadmin-rs`，并包含预演所需的
独立程序 `rocketmq-lab`。将归档解压到空目录，
在该目录执行 `./install.sh "$HOME/.local/bin"`。安装脚本保留已有文件。
如果 PATH 中已有 `rocketmq-rs`，脚本会提示并跳过该名称。Cargo 默认安装两个二进制。
如果已有另一个同名程序，可以执行 `cargo install rocketmq-admin-cli --bin rocketmq-admin-cli`。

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

当前预览版可用 `ls`、`get`、`refs` 和 `why` 读取集群。支持的对象和侧面取决于命令，请用 `--help` 查询。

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
   目录项超过 128 个、录制分段总计超过 64 MiB、采样超过 8192 轮或对比将超出默认调用
   预算时，CLI 会跳过自动查找。仍可用 `diff --from` 手动指定较早的样本。
2. 如果录制与线上数据的完整对比结果显示 `consume_enabled` 从 true 变为 false，
   在执行变更的机器上运行 `rocketmq-rs ls ops --on prod:group/order-service`。
   如果最近一次操作只关闭了消费、回读验证成功，且登记的 Broker 地址仍然匹配，
   可按提示用完整操作编号预览 `undo`。
3. 核对预览中的 Broker 和字段。要恢复消费，单独执行 `Apply` 行中带 `--apply`
   的命令，按提示输入消费组名确认。设置 `ROCKETMQ_ADMIN_CEILING=read`
   后，CLI 会隐藏这条命令并阻止写入。调用预算不足以完成写入时也会隐藏该命令。
4. CLI 回读确认恢复后，按提示用 `wait` 检查积压量是否连续两分钟低于 100。
   请根据业务需要调整阈值。

```bash
rocketmq-rs wait prod:group/order-service --until 'lag < 100' --hold 2m --timeout 15m
```

JSON 输出中，`next` 数组中的每条建议都包含原因 `why`、操作类型 `effect` 和以 `rocketmq-rs`
开头的参数数组 `argv`。`diff`、`wait` 等查询的 `effect` 为 `read`，
`undo` 预览则为 `preview`。`next` 不包含 `--apply`。
请核对目标和参数，将参数逐个传给可信的可执行文件，切勿将数组拼接成 Shell 代码执行。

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
所有实例都没有返回的配置项会跳过，例如 Rust Broker 没有线程池大小这两项。
在已登记环境中，CLI 只向固定的主节点地址发送 Broker 查询。
某条规则在主节点上没有发现问题，但还需要查询副本时，报告把它列在
`REPLICAS   not checked` 下，JSON 中对应 `replicasNotChecked`。
这类规则不算已排除，也不影响退出码。要连同副本一起检查，请使用 `-n`。
固定的主节点没有应答时，相关规则仍为未知。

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

相同退出 0，有差异退出 1。任一侧存在未知值时，`diff` 会提示 `cannot compare`
并退出 70，即使其他字段已有明确差异。该命令不接受 `--allow-unknown`。

对象只在一侧存在时，首行为 `exists`，两侧分别是 `true` 和 `false`，退出码为 1。
两侧都确认对象不存在时退出 70，请核对名称。

### 预览配置变更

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

默认的 `--output table` 逐台列出 Broker 的现值和目标值，并显示计划摘要的前六位十六进制字符。
预览普通配置字段时，使用 `--output json` 检查 `data.blocked` 和 `data.brokers` 下各台 Broker 的状态。
结果完整时，即使计划标为 `BLOCKED`，预览也会退出 0。
字段不受支持或任一 Java、旧版 Rust Broker 明确回复不支持，都会阻止整个计划。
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
  初始消费位点为 1。请选择过去的时间。对于 16 个队列的 Topic，可指定 `--max-calls 400`，
  为队列准备、检查和回读留出足够的调用次数。预演无法预测线上位点或重放消息量。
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

## 用 mqadmin-rs 执行 Java 风格的命令

在发布工作流中选择发布 crate 后，可从 GitHub Actions 构建产物中下载 Linux 归档
`rocketmq-admin-cli-<version>-<host>.tar.gz`。请使用支持保留硬链接的工具解压。

Admin CLI 发行归档包含 `bin/rocketmq-admin-cli` 和它的硬链接 `bin/mqadmin-rs`。
`bin/rocketmq-lab` 是独立程序。
这样就可以和 Java 的 `mqadmin` 共用 PATH。自行改名为 `mqadmin` 也能启用扁平写法，
使用前请确认脚本实际调用的是哪个程序。

```bash
mqadmin-rs consumerProgress -g order-service -n 127.0.0.1:9876
mqadmin-rs help consumerProgress
mqadmin-rs topicRoute --help
```

扁平命令名忽略大小写。帮助里会显示对应的域和命令，例如 `consumer consumerProgress`。
原来的二级写法仍然有效。`consumer` 和 `producer` 默认按扁平命令处理，仅当下一个参数
是该域的子命令时才按域处理。`rocketmq-admin-cli` 保留原有语法。

复用 Java 脚本前，请逐条核对参数和输出格式。例如，`updateSubGroup` 输出的是 Rust
结构体。`addBroker` 和 `removeBroker` 依赖 Java 的 BrokerContainer，使用 Rust 时
请将每个 Broker 作为独立进程运行。

通过 `cargo install` 安装后，在 Cargo 的 bin 目录中为程序创建硬链接。以下示例使用
默认安装位置。在支持硬链接且有写权限的目录中，无需管理员权限。如果升级时替换了
程序文件，请重新创建硬链接。

在 Linux 上执行

```bash
cd "${CARGO_HOME:-$HOME/.cargo}/bin"
ln rocketmq-admin-cli mqadmin-rs
```

在 Windows PowerShell 中执行

```powershell
$bin = Join-Path $HOME ".cargo\bin"
if ($env:CARGO_HOME) { $bin = Join-Path $env:CARGO_HOME "bin" }
New-Item -ItemType HardLink -Path "$bin\mqadmin-rs.exe" -Target "$bin\rocketmq-admin-cli.exe"
```

## 选择 Java 风格命令的操作范围

| 命令 | 选项和实际效果 |
| --- | --- |
| `listAcl` | 用 `-r Topic:Orders` 按资源过滤。可加 `-s User:alice` 同时限定主体。 |
| `updateBrokerConfig` | `-c` 默认只选集群的主节点。加 `-a true` 或单独加 `-a` 才包含副本。`-a false` 仍只选主节点。`-b` 始终只选指定地址。 |
| `resetOffsetByTime` | 用 `-c CLUSTER` 限定集群，或用 `-b ADDRESS -q QUEUE` 选择单个队列。单队列模式可用 `-o OFFSET` 指定位点，省略时按 `-s TIME` 查找。 |
| `queryMsgById` | 多个物理消息 ID 可用逗号分隔或重复传入 `-i`。`-c` 校验集群或 LMQ 父 Topic 的路由。`-f` / `--bodyFormat` 指定字符集。`-p false` 隐藏正文。 |

以下命令只读取信息，可用于核对参数和目标 Broker。

```bash
mqadmin-rs listAcl -c DefaultCluster -s User:alice -r Topic:Orders
mqadmin-rs updateBrokerConfig -c DefaultCluster -a true -k flushDiskType -v ASYNC_FLUSH --dry-run
rocketmq-admin-cli explain message queryMsgById --flags=-g,-d
```

**升级旧脚本时**，若想像以前一样同时更新集群的主节点和副本，请加 `-a true`。
Java 5.5.0 仅检查是否传入 `-a`。如果两种工具都只需更新主节点，请完全省略该选项。

`queryMsgById` 选择集群或投递消息时需指定 `-t TOPIC`。
原生入口的普通查询仍接受 `-c ASCII` 等原有字符集写法。集群与字符集同名时，
请用 `--cluster` 指定集群，`-f` 或 `--charset` 指定编码。Java 风格入口的 `-c` 始终用于选择路由。

查询逻辑消息队列（LMQ）时，请同时指定完整队列名和父 Topic，例如
`mqadmin-rs queryMsgById -t '%LMQ%$Orders$vip' -c Orders -i "$ID" -p false`。
单引号可以防止 Shell 展开队列名中的美元符号。CLI 会核对物理位点、父 Topic 和分发列表中的队列名。
重发分发到逻辑队列的消息时，必须选定一个 LMQ。生产者会写入父 Topic，只向所选逻辑队列分发。

**投递可能触发业务处理或产生重复消息。** `-g GROUP -d CLIENT` 将消息直接交给一个在线的推送客户端。
`-s true` 把原始字节重发到原 Topic，生成新 ID。`-u UNIT` 指定生产者单元。
重发保留业务属性、键和标签，移除原投递记录、事务及定时元数据。`-s false` 不执行操作。
标准输入和标准错误均为终端时，两种写入都会先询问，回车取消。
`-y` 或重定向任一流会跳过确认。多条消息中途失败时，重试前先核对之前的消息。

## 搜索命令并检查副作用

```bash
rocketmq-admin-cli find lag
rocketmq-admin-cli find 消费堆积
rocketmq-admin-cli find topic topicRoute
rocketmq-admin-cli explain message queryMsgByUniqueKey --flags='-g,-d'
rocketmq-admin-cli explain broker updateBrokerConfig --flags='--dry-run,--yes'
```

`find` 只搜索本地目录，优先匹配完整路径和命令名，其次匹配别名、中英文任务词和命令说明。
最多显示三项结果和一条帮助命令。搜索不会执行匹配到的命令。

搜索 `lag` 或“消费堆积”时，给 `consumerProgress -g` 传入非空白组名可核对单个消费组。
省略 `-g` 或传入空白值可能扫描多个组。`startMonitoring` 默认扫描一轮消费组。
`skipAccumulatedMessage` 会改写位点。

`explain` 接收命令域、命令名或别名。可通过 `--flags` 传入用逗号分隔的选项名。
请省略选项值、凭据和消息正文。执行命令所需的必填项可以留空。未知、重复或互斥的选项会报错，错误中不会回显输入。
两个命令均不读取凭据，不连接集群。

选项值会影响操作范围。对于 `consumer consumer` 和 `consumer consumerStatus`，`-i` 为空白时可能查询组内全部客户端。
对于 `export rocksDBConfigToJson`，非空白的远端地址会选择 Broker 导出模式，使用 `-n` 时还需要 `-c`。
如果远端地址均为空白，`-p` 和 `-t` 可能转为读取本地 RocksDB，非空白的 `-e` 可能覆盖 JSON 文件。

对于 `message queryMsgByUniqueKey`，箭头标出所选组合。下表说明实际执行原命令时可能产生的副作用。

| 选项组合 | 可能的副作用 |
| --- | --- |
| 两项都不传 | 查询结果可能将消息正文写入临时文件。 |
| 仅传 `-g` | 查询仍可能写入正文文件。 |
| 仅传 `-d` | 查询仍可能写入正文文件。 |
| 同时传 `-g` 和 `-d` | 消费组和客户端 ID 均非空时，Push 消费者可能直接消费这条消息。 |

消费组或客户端 ID 为空白时，可能退回普通查询路径。正文文件位于系统临时目录下的 `rocketmq/msgbodys`。

### 判断消费组是否存在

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

### PowerShell 补全

在当前会话生成并加载一次补全脚本。

```powershell
rocketmq-admin-cli.exe --generate-completion powershell | Set-Content -Encoding utf8 .\rocketmq-admin-cli.ps1
. .\rocketmq-admin-cli.ps1
```

脚本同时支持 `rocketmq-admin-cli` 和带 `.exe` 的命令名。按 Tab 时使用静态命令、选项和候选值，
例如 `--perm` 的 `2`、`4` 和 `6`。补全过程不会启动 CLI 或查询 Broker。

## 核对环境与读取权限

Linux 默认使用 `~/.config/rocketmq/contexts.toml`，Windows 默认使用 `%USERPROFILE%\.config\rocketmq\contexts.toml`。
两条命令也可通过 `--context-file` 指定本地绝对路径。请将配置放在私有目录中，使用不超过 64 KiB 的 UTF-8 普通文件，
避免使用符号链接或重解析点。

- Unix 上可使用 `0600` 权限。文件所有者须与进程的实际用户和有效用户一致，组和其他用户不能有任何权限。
- Windows 上文件所有者须为进程用户，只能向该用户、SYSTEM 和 Administrators 授予访问权限。
  请在文件的高级安全设置中检查继承的授权。缺少 DACL、存在不支持的访问条目或向其他主体授权时，检查会失败。

请用独立核实过的地址和逻辑主节点名替换示例值，并选择一条路由恰好覆盖这些主节点的现有 Topic。

```toml
[contexts.east-test]
expected_cluster = "EastTestCluster"
nameserver = "ns-a.example.test:9876"
route_topic = "OrderCreated"
tls = "required"
expected_masters = { broker-a = "a.example.test:10911", broker-b = "b.example.test:10911" }

[contexts.east-test.credentials]
access_key_env = "EAST_TEST_ACCESS_KEY"
secret_key_env = "EAST_TEST_SECRET_KEY"
# security_token_env = "EAST_TEST_SECURITY_TOKEN"
```

```bash
rocketmq-admin-cli context show --context east-test
rocketmq-admin-cli doctor --context east-test
```

`context show` 在启动客户端前读取本地配置，只报告凭据引用是否已配置，不读取凭据值。
`doctor` 会连接所选环境。两条命令均拒绝同时指定地址，不改变原有域命令的目标选择规则。

- 可定义 1 至 32 个上下文，名称不能重复，也不能仅大小写不同。选择时须使用准确的名称。
  每个上下文须明确指定一个 NameServer、预期集群、路由 Topic、TLS 策略和 1 至 64 个名称及地址各不重复的主节点。
  任意定义无效时拒绝整个配置文件。
- 设置 `tls = "required"` 时，使用 `cargo build -p rocketmq-admin-cli --features tls` 构建 CLI。
  检查会验证服务器证书，禁用测试模式，忽略默认 TLS 属性文件。TLS 配置不同时，客户端池拒绝复用已有 TLS 连接。
  构建缺少 TLS 支持或握手失败时停止检查。
  只有显式配置 `tls = "disabled"` 才使用明文，不会自动降级。
- 凭据表只接受互不相同的大写环境变量名。需同时提供访问密钥与私密密钥的引用，令牌引用可选。
  任一引用缺失或值为空白，`doctor` 在发送 RPC 前停止。省略整个凭据表表示匿名读取。
  只有显式引用的旧版 ACL 环境变量才会被使用。

只读会话先请求集群成员信息（106）。若任何集群的其他 Broker 或副本也声明使用已配置的主节点地址，
检查会在查询 Topic 路由（105）前停止。只有集群、Broker 名、ID 为 0 的主节点地址和队列归属核对一致，
才会向每个配置的主节点请求一次运行时元数据（28）。响应包含 `brokerRole` 时，只有 `ASYNC_MASTER`
和 `SYNC_MASTER` 计入主节点覆盖率。兼容未提供该字段的旧版 Broker。返回的角色与预期矛盾时，
本次请求计为读取成功，该目标仍为未核实。

请求预算为两次读取加每个主节点一次，单次读取最多 2 秒，整组检查最多 8 秒。报告分别显示尝试次数、成功读取次数、
身份匹配结果和缺失目标，区分权限拒绝、超时及未发出请求的情况。

检查只依据本次会话中 SDK 解码后的响应，不验证原始报文，不发送探测消息，也不测试写权限。
匹配结果不能授权后续操作。身份或覆盖范围核对不完整时，请停止变更。

## 用两次采样诊断积压

按上文配置私有上下文后，指定一个消费组和一个业务 Topic。以下命令可直接用于 Bash 和 PowerShell。

```sh
rocketmq-admin-cli diagnose lag --context east-test --group order-service --topic OrderCreated --samples 2 --interval 10s --why
rocketmq-admin-cli diagnose lag --context east-test --group order-service --topic OrderCreated --output json
```

可用 `--context-file` 指定私有文件的绝对路径。两轮共用同一只读会话，沿用上下文的凭据引用、TLS 策略和主节点绑定。
本次以指定的业务 Topic 取代 doctor 配置的路由 Topic。命令不会额外运行 doctor、发送探测消息、写文件或改变消费位点。

固定采样两次，默认间隔 10s，可指定 1s 到 60s 的整数秒。第二轮须同时满足首轮开始后已达到间隔、首轮已经结束。
速率按单调时钟实测的两轮开始时间差计算。每轮最多 8s，单次请求最多 2s，整个观察窗口为指定间隔加 16s。
收到 Ctrl+C 或发现输出管道关闭时停止继续采样，仍会等待已持有的资源关闭。每轮先核实集群身份和两条路由，
再查询最多 64 个指定主节点，并用最多 128 次附加读取复核存疑的零值。每轮保留至多 10,000 条队列记录。
报告最多列出 16 条失败明细，每轮单独保留失败总数。
`failure_details_truncated` 表示失败明细有省略，与采集行数截断相互独立。首轮明细被省略时停止继续采样，
以免重复可能已被拒绝的读取。仅在有明确拒绝证据时返回 77。

| 读数 | 解读 |
| --- | --- |
| [数据完整](schema/examples/diagnose-lag-complete.json) | 10 秒内总积压从 1,000 降至 900。Broker B 的 4 号队列却从 100 增至 600（+50/s），占当前积压的 66.7%。该队列的 Broker 位点前进 540，消费提交位点只前进 40。 |
| [部分缺测](schema/examples/diagnose-lag-partial.json) | Broker B 超时。最新观测小计为 A 的 300，仍能计算 A 上实测队列的速率。全组总量、速率、排名和份额均未知。 |
| [仅快照](schema/examples/diagnose-lag-snapshot.json) | B 的提交位点从 3,200 回退到 3,100。该队列最新积压为 740，全组为 1,040。请核对重置记录和路由变化，再开始新一轮比较。 |

积压为 Broker 位点减去消费提交位点。缺失或未核实的值保持未知。在途位点需独立证据，无法仅据复制的拉取位点确认在途为零。
`rows` 最多列出三个队列，只有完整比较中正增长的队列才有排名。`omittedRows` 统计展示省略的行数，
`coverage.truncated` 表示采集受限。
`missing_queues` 表示 Broker 返回的队列少于预期，`uncommitted` 表示已返回的队列没有提交记录。
警告汇总两轮情况，不能按数组下标与失败项配对。位点、有符号变化量和合计（最大 u128）使用十进制字符串。
速率按每秒位点数表示，`share` 和 `changeRatio` 为比例。仅凭两次采样无法判定原因。

## 交接脱敏后的积压诊断

在 CLI crate 目录下运行。下列[前一窗口](schema/examples/snapshots/before.json)和
[后一窗口](schema/examples/snapshots/after.json)示例可在没有上下文、凭据、映射密钥和网络的环境中读取。
两个离线命令都支持 `--output json` 和 `--why`。

```sh
rocketmq-admin-cli snapshot diff ./schema/examples/snapshots/before.json ./schema/examples/snapshots/after.json
rocketmq-admin-cli snapshot replay ./schema/examples/snapshots/partial.json --why
```

比较时，CLI 根据脱敏后的集群、消费组、主题、Broker 和队列编号对齐两个窗口的末轮观测。
示例中 `sample-01` 和 `sample-02` 相隔 10 秒，A 的 4 号队列减少 600，B 的 4 号队列增加 500，
总积压从 1,000 降至 900。`data.utcDeltaMs` 是 UTC 时间差。跨文件观测可能来自不同单调时钟，
因此速率及 `intervalSeconds` 保留为 null。将[不兼容示例](schema/examples/snapshots/incompatible.json)
与 `before.json` 比较会返回 64。映射、范围、目标指纹或布局不符，或 UTC 时间未递增时，均拒绝比较。

重放按同一窗口记录的单调起点差重新计算。[部分缺测的窗口](schema/examples/snapshots/partial.json)返回 70。
B 超时，只观测到 A 的 300，全组总量未知。位点回退会隐藏所有变化量及速率。使用前先核对 `warnings` 和 `failures`。

### 保存和交接窗口

1. 通过密钥管理器向写入进程提供 `ROCKETMQ_ADMIN_SNAPSHOT_KEY`。使用独立生成的 32 字节随机数，
   编码为 64 个十六进制字符。切勿复用 ACL 凭据。需要比较的文件应使用同一映射密钥，接收方只需要快照文件。
2. 在支持硬链接的可信本地目录选一个新文件名，配置好私有上下文后执行下列命令。默认不创建任何文件。
3. 核对退出码和 `data.savedWindowId`。部分缺测时也可能保存两轮证据。通过可信渠道仅发送快照文件。
   保留映射密钥和包含原始业务标识的在线报告，不要一同发送。

```sh
rocketmq-admin-cli diagnose lag --context east-test --group order-service --topic OrderCreated --save "./case 01.json" --output json
rocketmq-admin-cli snapshot replay "./case 01.json" --why
```

写入器同步同目录的私有临时文件后发布，不覆盖已有条目。Unix 仅允许所有者访问。
Windows 使用受保护的 DACL，仅允许当前用户、SYSTEM 和管理员访问。取消、检测到断管、缺少第二轮或
两轮都没有可用积压读数时不发布。映射密钥无效会在发起 RPC 前报错。文件读写失败返回 70。
离线读取拒绝符号链接、Windows 重解析点、设备、格式错误或超限的输入，允许读取指向普通文件的硬链接。
仓库内已脱敏的样本允许按普通文件权限读取。

`rocketmq.admin.snapshot/v1` JSON 文件使用 `kind=lag` 和 `rules=queue-lag/v1`，上限 8 MiB，
包含两轮证据，每轮最多 64 个来源、10,000 行及 16 条失败明细。HMAC-SHA256 为各类标识分别生成伪名，
将已核验的主节点地址和路由布局绑定到指纹。文件排除原始名称、地址、凭据、消息 Key、正文和任意属性。
队列编号、时刻与位点仍可能揭示流量规律，应限制访问并按需保留。同一映射内的伪名可关联，
不能证明文件来源或内容真实性。快照不能作为变更审阅文件、回执或写入授权。

## 在固定窗口内观察积压

沿用两次采样诊断的私有上下文、消费组和业务 Topic。以下命令适用于 Bash 和 PowerShell。

```sh
rocketmq-admin-cli watch lag --context east-test --group order-service --topic OrderCreated --rounds 6 --interval 10s --why
rocketmq-admin-cli watch lag --context east-test --group order-service --topic OrderCreated --output json
rocketmq-admin-cli watch lag --context east-test --group order-service --topic OrderCreated --output ndjson
```

默认观察 6 轮，每隔 10 秒开始一轮。可选 2–60 轮，间隔为 1–60 秒的整数，末轮计划开始时间加 8 秒须在
600 秒以内。默认计划在第 0、10、20、30、40、50 秒开始，最后一轮结束后直接收尾。全部轮次共用同一只读会话，
每轮沿用上文的身份核对、请求数和队列数限制。

各轮相对同一单调时钟起点调度。上一轮读取或输出占用了下一时隙时，该轮标为 `missing`，请求次数为零，
不会补发。暂时性失败后可在下个计划时刻继续读取。身份不符、明确拒绝、业务 Topic 不存在或单轮失败明细超限时，
停止后续请求。Ctrl+C 停止新请求，已发出的读取在其原超时和总截止时间内收尾。输出管道关闭后停止派发并返回 70，
不再重试。接收方过慢会延迟交付并造成缺测，请持续读取 stdout。

在[六轮示例](schema/examples/watch-lag-complete.json)中，A 的 4 号队列从 900 降到 120，
B 的 4 号队列从 100 升至 820，五个区间都在增长。总积压先从 1,000 降到 900，随后回升至 940，整体趋势为混合。
各行图形独立缩放，跨行请比较绝对数值。报告按净变化绝对值选出至多三行，相同时优先展示峰值较高的队列。
全窗口最多保留 10,000 个队列的观测序列。后续轮次才首次出现的队列，其早期读数保留为未知。
缺轮、当轮数据不完整、路由变化或位点回退都会阻断整个窗口的趋势判断。使用 `--why` 查看缺口。
各轮快照完整但不宜比较时返回 `snapshot_only`，部分观测返回 70。即使退出码为零也应核对状态。

### 校验观察事件流

只有 `watch lag` 支持 `--output ndjson`。[示例事件流](schema/examples/watch-lag.ndjson)的每个
`round` 事件都会立即刷新，`seq` 和 `round` 从 1 开始。`data.scheduledMs` 和 `startedMs` 相对于首轮开始计时，
`observedAtMs` 是 Unix 时间戳的毫秒十进制字符串，`lagDelta` 仅比较相邻轮次。未知值保留为 `null`。
资源关闭后才输出唯一的 `summary`，序号接续上一条记录，包含已记录的轮数和 `exitCode`。其载荷与单份 JSON 报告一致。
顶层来源计数描述最后一个时隙，截断标志覆盖所有轮次。`data.samples` 逐轮保留状态、覆盖和读数。
初始化失败时可能只有一条轮数为零的摘要。

在 CLI crate 目录下使用 Python 3.9 或更高版本运行[仅依赖标准库的校验脚本](examples/validate_watch.py)。
Bash 可先运行 `set -o pipefail`，同时检查生产端退出状态。PowerShell 可按本机环境将 `python3` 换成 `python`。

```sh
rocketmq-admin-cli watch lag --context east-test --group order-service --topic OrderCreated --output ndjson | python3 -B examples/validate_watch.py
python3 -B tests/test_validate_watch.py
```

校验器只接受完整、一致且读到 EOF 的成功事件流。部分成功、已取消、仅有快照、缺少或重复摘要、顺序错误、
观察范围变化或计数不一致都会被拒绝。最多 61 条记录，单行最多 64 KiB，整个流最多 512 KiB。
校验器退出码 70 表示事件流无法证明完整趋势。脚本不验证生产端身份。

## 检查一条已存储的消息

指定一个上下文和一个业务 Topic。命令只读，不保存正文、不修改位点，也不要求消费者处理消息。

```bash
rocketmq-admin-cli inspect message --context east-test --topic OrderCreated --key ORDER_DEMO --group order-service --since 30m
rocketmq-admin-cli inspect message --context east-test --topic OrderCreated --unique-id PRODUCER_ID --group order-service --output json
rocketmq-admin-cli inspect message --context east-test --topic OrderCreated --physical-id 7F00000100002A9F000000000000002A --why
```

三种标识只选一种。请替换示例值，注意 Shell 历史和进程列表可能保留命令参数。

| 参数 | 核验方式 |
| --- | --- |
| `--key` | 使用 K 索引，精确匹配以空格分隔的一个 KEYS 词项。十六进制形状的 Key 仍按 Key 查询 |
| `--unique-id` | 使用 U 索引，精确匹配生产者的 UNIQ_KEY |
| `--physical-id` | ID 解出的地址必须是上下文固定且已通过路由核验的 ID 0 主节点。示例编码的是 127.0.0.1 的 10911 端口。实际存储的 Topic 和物理 ID 必须一致 |

`--since` 默认 30m，支持从 1s 到 24h 的整秒、整分钟或整小时。窗口截至此次查找开始时。
索引时间精度为秒，客户端将查询下界提前 999 毫秒，再对每条返回记录按实际存储时间核对到毫秒。
发现阶段核对集群、Topic 和固定主节点。每条候选记录的存储 IP 和端口必须与响应请求的固定主节点一致。
如果 DNS 别名或 NAT 映射使地址无法核实，该来源视为未核实，CLI 不会连接返回记录中的地址。
覆盖率统计业务消息查询来源。
每次读取上限 2 秒，命令总时限 60 秒，包含建立会话和等待选择的时间。

### 从本次列表中选择

[候选列表](schema/examples/inspect-message-list.json)按 UTC 存储时间倒序排列。
仅表格模式且标准输入、标准输出都连接终端时出现编号选择提示。

```text
1  msg-01  2026-12-12T10:24:58.000Z  broker-a / Q04  offset 11963
2  msg-02  2026-12-12T10:21:17.000Z  broker-b / Q04  offset 3201
Select a message [1-2] >
```

输入一个编号后按回车，EOF 或 Ctrl+C 可取消。存在多条候选时，JSON 或重定向运行只返回列表，
不读取输入，也不补查进度和 Trace。只有查找覆盖完整且未截断的单条候选才会自动选中。
脚本可用已知的精确标识重新查找。编号和掩码仅对当前列表有效。下表链接分别演示重新查到唯一一条记录的 JSON。

| 选择 | 队列证据 | 含义 |
| --- | --- | --- |
| [1，broker-a](schema/examples/inspect-message-a.json) | 11,963 减 11,800 相差 163 个位点 | 已提交位点尚未到达该记录，消息可能正在处理中 |
| [2，broker-b](schema/examples/inspect-message-b.json) | 3,240 大于 3,201 | 进度已越过该记录，仍需在应用侧核实业务结果 |

提交值等于消息位点时差距为零且 `passed=false`，越过后 `gap=null`。未提交时进度未知。
省略 `--group` 会跳过位点和订阅读取。订阅反映所选 Broker 当前看到的情况。
没有在线消费者的组仍可能有已提交位点。

Trace 依据所选生产者 ID 查询 `RMQ_SYS_TRACE_TOPIC`，消费事件须满足 ID、消费组和时间范围。
任一 Broker 上同一生产者 ID 的发布事件指向其他 Topic 或物理 ID 时，消费事件归属存疑。
Trace 页读取失败后无法确定该页已使用的记录额度，CLI 将停止后续 Trace 请求。
记录过期、未启用 Trace 或采样缺失都可能导致无法核实。
Trace 主题不存在或消费者离线时仍可能获得完整的存储证据，业务结果始终未知。

协议可能传输消息字节。CLI 跳过业务正文解码和解压，使用掩码标识，不输出地址、Key 或任意属性。
单页达到 32 条索引项、候选达到 32 条或 Trace 达到 128 条时保守标记截断。
存储层先限制索引条数，再按物理位点去重。重复 Key，以及普通 Key、生产者 ID 与标签之间的哈希碰撞，
都可能让一条记录占满一页。查询业务消息和 Trace 时，CLI 按存储层归一化的 32 位 Java 哈希估算可能命中的索引条数，
仅将精确匹配的记录纳入候选或 Trace 证据。即使没有精确匹配的记录，也可能标记截断。

传输层的 16 MiB 限制针对包含头部在内的整个响应帧。超限帧可能在检查前被丢弃，
表现为来源超时且 `lookupTruncated=false`。客户端还将 Trace 单页限制为 1 MiB，并跳过压缩的 Trace 数据。
请结合状态、来源覆盖率、失败明细和 `lookupTruncated`、`traceTruncated` 判断证据是否完整。

## 预演消费位点回退

在[私有上下文](#核对环境与读取权限)中指定预期集群并固定所有主节点，命令中显式传入业务 Topic。
可选的 `--expected-cluster` 必须与上下文一致。`--context-file` 沿用 `doctor` 的文件与权限要求。

```bash
rocketmq-admin-cli plan offset --context east-test --topic InvoiceIssued --group invoice-worker --rewind-to 2026-12-12T10:00:00+08:00 --why
rocketmq-admin-cli plan offset --context east-test --topic InvoiceIssued --group invoice-worker --rewind-to 2026-12-12T10:00:00+08:00 --save ./review.json --output json
```

每次调用都会重新读取证据，无需输入或确认，也不会写入位点。时间采用 RFC 3339，必须携带 `Z` 或已知的数字时区偏移，
小数秒最多三位。示例同时记录原始输入、当天 UTC 02:00 和 `1797040800000` 毫秒。
不接受无时区时间、`-00:00`、闰秒或早于 Unix 纪元的时间。

| 队列 | 已核实提交位点 | 按时间下界查询的候选位点 | 计划位点 | 变化 | 动作 |
| --- | ---: | ---: | ---: | ---: | --- |
| broker-a / Q00 | 11,800 | 11,200 | 11,200 | −600 | 回退，检查重复处理风险 |
| broker-b / Q00 | 3,240 | 3,240 | 3,240 | 0 | 不变，跳过 |

回退可能导致业务重复处理。请确认应用能应对重复投递。[示例报告](schema/examples/plan-offset.json)中的 600
表示位点差，无法证明业务处理成功的次数。计划位点取已核实提交值和原始候选值中的较小者。
候选值更大时，报告仍保留它，标记 `forwardBlocked: true` 并跳过该队列。`plan offset` 只做预览。
要通过 `--apply` 执行，请参阅[回退和还原消费位点](#回退和还原消费位点)。

### 读取证据与兼容性

- 需要集群与 Topic 发现（106、105）、消费位点查询（14）和按时间查位点（29）的读取权限。
  客户端初始化还可能发现 NameServer 地址。单个会话最多串行发出 3N + 4 次读取，单次请求限时 2 秒，
  整个命令限时 60 秒，资源清理可能需要额外时间。预演不会发送更新请求来探测权限。
- 扩展查询会显示保留范围。启用 ACL 后，需要 **Topic GET** 和 **Group SUB 或 GET**。
  普通请求 14 的数字白名单不适用于扩展探测。已有的可信来源地址例外仍然有效。
- 使用上下文凭据时，Admin 客户端以 `HmacSHA256` 签名。请核对目标服务的签名算法。
  Rust Broker 默认使用 `HmacSHA1`。算法不一致时，即使账号权限齐全也可能返回 77。
  调整服务端的 `signatureAlgorithm` 前，请确认其他客户端也能兼容。
- 请使用合法的业务 Topic 和非受保护的消费组。读取凭据前会拒绝重试、死信和系统 Topic、
  受保护的组以及带点号的名称。即使关闭授权，Broker 也会检查目标。
- 完整可读路由必须与配置中的主节点集合一致。静态 Topic、代理主节点、路由不完整或变化、目标队列数超出
  1–1,000 均阻止整批计划。每个队列按时间下界查询前后都要复查提交值。范围、主节点实例代次和提交值必须保持一致，
  两个位点必须在保留范围内。读取期间不会锁定队列。
- 请求 14 通过 `setZeroIfNotFound=false` 和 `offsetPlanProbe=v1` 显式请求证明。
  支持该扩展的 Rust Broker 返回独立的 `offsetPlanProof`，读取条件更新 338 使用的同一张提交表。
  真实提交的零有效。待重置、未提交、负数哨兵和按最小位点推定的数值均不能作为计划依据。
  仅固定 ID 为 0 的主节点可证明此版本的能力。动态控制器、DLedger 和允许从节点代理主节点的部署无法提供该证明。
- 时间戳无法读取时，搜索也可能返回最小位点。只有在搜索前后核实最小位点与首条保留消息的存储时间均未变化，
  且该时间不早于请求时间时，才能计划回退到此边界。报告会给出已核实的时间 `minimumTimestampMillis`。
  证据缺失、时间过早或结果不一致时标记 `unverified_minimum` 并阻止该队列。位点不变时不需要此项证明。
- 依赖可审阅结果前，请升级所有目标 Broker。旧 Broker 可能只提供 `observed` 观测值，无法提供证明。
  这时 `current` 和 `effective` 均为未知，整批被阻止。覆盖率统计有响应的主节点，仍需单独检查每条队列的 `blocker`。
  普通位点查询和旧命令保持原有行为。

### 私有审阅文件

只有显式传入 `--save` 才会写文件。证据完整时可新建一个限制访问的本地文件，Unix 使用 0600，Windows 使用受限 DACL。
请选择已有目录和未占用的文件名。拒绝符号链接和重解析点。发布前取消、写入失败或整批计划被阻止时不会发布审阅文件。
请同时检查退出码和 `savedReview`。

[审阅样本](schema/examples/reviews/scene-13.json)使用 `rocketmq.offset-review/v1`，签发后五分钟过期。
文件包含逻辑名称、位点、稳定的目标指纹和有序差异，不含原始地址、实例代次、凭据或会话句柄。请与脱敏快照分开保护。
完整 SHA-256 摘要覆盖追加 `reviewId`、`digest` 前按字段顺序紧凑编码的内容。12 位短 ID 仅供人工核对。
比较摘要涵盖路由、主节点实例、操作意图、已核实提交值和逐队列决策。仅队列高水位自然增长不会改变比较摘要。
考虑变更前务必重新授权、重建计划并重新检查保留范围。摘要不能证明文件来源，也不授予写权限。

## 终端和脚本的任务报告

`find`、`explain`、`context show`、`doctor`、`diagnose lag`、`snapshot diff`、`snapshot replay`、`watch lag`、`inspect message` 和 `plan offset` 支持 `--output table`（默认）、`--output json`
及 `--why`。这些选项仅适用于各自的任务。原有域命令和 `show` 保留各自的输出与退出行为。

```bash
rocketmq-admin-cli find lag --why
rocketmq-admin-cli explain message queryMsgByUniqueKey --flags=-g,-d --output json
rocketmq-admin-cli context show --context east-test --output json
rocketmq-admin-cli doctor --context east-test --output json
```

英文表格在不足 80 列时逐项排列。加上 `--why` 可查看匹配依据、所选选项和跳过的检查。
JSON 始终包含结构化证据，内容不随终端宽度或 `--why` 变化。命令结束后立即用 Bash 的 `$?`
或 PowerShell 的 `$LASTEXITCODE` 保存退出码。

参数解析成功后，JSON 模式向 stdout 写一个[带版本的对象](schema/rocketmq.admin-v1.schema.json)，
即使配置有误、检查失败或关闭异常。语法错误或使用不支持的格式时返回 64，stdout 为空，
stderr 仅给出脱敏诊断。输出管道断开时返回 70，不重试。JSON 缺失或不完整时应视为交付失败。

| 状态 | 退出码 | 含义 |
| --- | ---: | --- |
| `local` / `complete` | 0 | 本地检查完成或所有必需的读取均已核实 |
| `planned` | 0 | 所有目标队列通过预演检查，远端零写入 |
| `blocked` | 70 | 无法确认整批回退的必要条件 |
| `snapshot_only` | 0 | 各轮快照都已测得，无法可靠比较 |
| `invalid` | 64 | 任务输入、上下文、必需凭据或配置无效 |
| `not_found` | 66 | 明确查无所选 Topic，或所有查询的索引均返回 QueryNotFound |
| `partial` / `failed` | 70 | 证据不完整、身份不符、初始化失败或关闭异常 |
| `timeout` | 75 | 检查或采样到期，未取得足够响应 |
| `denied` | 77 | 必需的读取被拒绝，即使其他读取成功 |
| `cancelled` | 130 | 运行中的检查被中断 |

请单独运行 `--generate-completion`。与已解析的任务混用时，CLI 按所选格式返回 `invalid`（64），跳过任务执行。

`doctor` 中断时保留已收到的响应和已核实的主节点。`interrupted` 表示读取已发起，计入尝试次数但尚无结果。
`not_checked` 表示尚未发起读取。发现阶段缺少主节点归入 `identity`，运行时检查发现从节点归入 `runtime`。
Rust 调用方穷举匹配 `DoctorStatus` 时需处理 `DoctorStatus::Interrupted`。

[部分成功的 doctor 示例](schema/examples/doctor-partial.json)中，四次请求都收到响应，但两个主节点中仅一个通过核实。
脚本应检查 `coverage`、`warnings` 和每个失败目标、失败阶段及能否重试。未知计数为 `null`，实测零保留零值。
有界计数使用整数，64 位位点与累计计数使用十进制字符串，速率为有限数值或 `null`。
[只展示前三项](schema/examples/find-lag.json)不代表采集截断。[副作用示例](schema/examples/explain-unique-key.json)
使用规范名称。[场景 10 的积压样本](schema/examples/diagnose-lag-partial.json)展示了部分缺测时的最小报告。

JSON 不包含原始地址、路径、凭据值和环境变量名。报告仍展示逻辑环境、集群、Topic 与 Broker 名，分享前请检查这些名称。
Rust 调用方直接构造 `Commands::Find` 或 `Commands::Explain` 时需从 `rocketmq_admin_cli::commands` 引入
`TaskOutput`，补充 `output: TaskOutput::default()`。匹配枚举时也可用 `..` 忽略该字段。

## 更新消费组或主题前检查哪些字段会被重置

`consumer updateSubGroup` 和 `topic updateTopic` 会发送完整配置。要保留已有设置，请显式传入对应值。
例如，使用 `-s false -r 3 -q 2` 关闭消费并保留 3 次重试、2 个重试队列。
使用 `-p 4 -r 4 -w 4` 把主题设为只读并保留各 4 个读写队列。省略队列数会把它们都设为 8。

写入前，CLI 逐台检查目标 Broker，在标准错误中列出未指定且会变化的字段。
读取失败时会提示当前值未知，未指定的字段将使用默认值。新建对象时不警告。
检查不会锁定配置，其他人仍可同时修改。

使用 `-c` 时，CLI 更新集群中所有已登记的主节点。如果某台 Broker 没有主节点，
CLI 用 `WARNING` 列出它的名称，并照常更新其余 Broker。主节点恢复后请重新执行命令。
`updateTopic -o true` 遇到这种情况会在写入前停止，因为 NameServer 的顺序消息配置
需要每台 Broker 的条目。

出现警告且标准输入和标准错误都是终端时，按回车取消，输入 `yes` 继续。
`-y` / `--yes` 跳过确认，仍显示警告。任一流被重定向时，命令无需确认便会执行，
脚本也应显式传入需要保留的设置。

## 删除、清理或修改位点前的确认

当标准输入和标准错误都是终端时，以下命令会在联系服务前提示操作对象和范围。
按回车即可取消。只有明确输入 `y` 或 `yes` 才会继续。取消后命令正常退出，不发送变更请求。

```text
$ rocketmq-admin-cli topic deleteTopic -t Orders -c east
Delete topic Orders from every Broker of east? [y/N]
```

| 域 | 执行前需要确认的命令 |
| --- | --- |
| `topic` | `deleteTopic` |
| `consumer` | `deleteSubGroup` |
| `auth` | `deleteUser`、`deleteAcl`、`reconcile --apply` |
| `nameserver` | `deleteKvConfig` |
| `broker` | `cleanUnusedTopic`、`cleanExpiredCQ`、`deleteExpiredCommitLog`、`removeColdDataFlowCtrGroupConfig`、`resetMasterFlushOffset` |
| `controller` | `cleanBrokerMetadata` |
| `offset` | `resetOffsetByTime`、`resetOffsetByTimeOld`、`skipAccumulatedMessage` |

可用 `-y` 或 `--yes` 在终端里跳过确认。重定向标准输入或标准错误后，命令会直接执行，
不会读取回答。脚本应在调用前核对目标和权限。只重定向标准输出时，标准错误仍会显示问题。

确认前请核对作用范围。使用 `deleteSubGroup -c` 时，所有主 Broker 删除成功后，
CLI 还会尝试删除该组的重试和死信 Topic。用 `-b` 指定单台 Broker 时会跳过这一步。
在 Rust Broker 上，即使不加 `-r`，删除绑定 Lite Topic 的组也会清理其位点。删除用户
会一并删除其 ACL。删除 Topic 会清理相关位点，还可能删除关联的 POP 重试 Topic。
所有主 Broker 删除成功后，CLI 会从 NameServer 删除该 Topic 的路由。

`cleanExpiredCQ --dry-run` 预览时跳过确认。实际清理时，Topic 参数只用于筛选 Broker，
清理范围覆盖所选 Broker 的全部 Topic。在 Rust Controller 上，`cleanBrokerMetadata -l`
会按 Broker 名称清理整个副本集的元数据，包括存活副本。指定集群或副本 ID 都不会缩小清理范围。

## 预览会检查什么

| 命令 | 预览参数 | 预览允许的读取 | 跳过的操作 |
| --- | --- | --- | --- |
| `topic updateTopicList` | `--dry-run` | 只检查本地 JSON 或 YAML 文件和目标参数，不查询集群。 | 不更新 Topic。 |
| `broker updateBrokerConfig` | `--dryRun`、`--dry-run` | 指定 `-c` 时先读集群成员，再读每个主节点的当前配置。加 `-a true` 时也读取副本。指定 `-b` 时仅读取该 Broker 的配置。 | 即使指定 `--yes` 也不更新或回滚。CLI 隐藏新旧配置值。 |
| `broker cleanExpiredCQ` | `--dryRun`、`--dry-run` | 指定 `-c` 或全局范围时读集群成员，指定 `-t` 时读 Topic 路由。单独指定 `-b` 时仅列出给定地址。 | 不执行清理。Topic 仅筛选 Broker，正式清理作用于**每台选中的 Broker 整体**。 |
| `export exportPopRecord` | `-d`、`--dryRun` | 指定 `-c` 时读集群成员，指定 `-b` 时读取 Broker 配置以解析名称。 | 不导出 POP 记录。 |

`updateTopicList` 的预览和仅指定 `-b` 的 `cleanExpiredCQ` 预览均在本地完成，不启动管理会话。
其他预览需要远端读取，客户端启动时还可能执行 NameServer 地址发现。
远端预览遇到必要读取失败、返回的成员信息不完整或没有匹配目标时会以错误退出。
列出地址不能证明目标可达，也不能证明当前身份有权变更。

## 在 HA 集群中写入和核对用户及 ACL

执行 `auth createUser`、`updateUser`、`deleteUser`、`createAcl`、`updateAcl` 或 `deleteAcl` 时，
`-b HOST:PORT` 直接访问指定 Broker。Rust 认证元数据同步开启时，副本拒绝此类定向写入，
写入主节点的变更会同步到整个组。`-c CLUSTER` 按 NameServer 返回的集群快照，对所有主从 Broker
地址去重后逐一写入。两个更新命令现在也会写入从节点。CLI 复用现有的 Broker RPC，不提供后台自动同步。

`auth` 命令默认使用 `HmacSHA256` 签名。访问要求 `HmacSHA1` 的 Java 5.5 Broker 时，提供 ACL
凭据并为本次命令指定 `--signature-algorithm HmacSHA1`。同一条命令访问的所有节点都使用指定算法，
包括 `reconcile` 的源端和目标端。CLI 不会更换算法重试。显式指定算法必须提供凭据。
传输认证数据时请使用启用证书验证的 TLS。

```bash
rocketmq-admin-cli auth getUser -b java-broker.example:10911 -u alice --signature-algorithm HmacSHA1
```

离线节点可能已从 NameServer 注销。使用 `-c` 时，可多次指定 `--expect-broker HOST:PORT`，
或用逗号分隔多个注册地址，检查是否有节点缺席。CLI 仍会写入所有已注册的节点。
预期地址未出现在快照中时，CLI 将其标为 `missing`，不会向该地址发起请求。

```bash
rocketmq-admin-cli auth updateAcl -c east -s User:alice -r Topic:Orders -a Pub -d Allow \
  --expect-broker broker-a.example:10911,broker-b.example:10911
```

集群写入未全部成功时，标准错误会列出每个 Broker 的状态。`applied` 表示 Broker 已确认写入。
请逐台核对标为 `denied`、`failed` 或 `missing` 的节点。
全部被拒绝时退出码为 `77`，部分失败或结果不完整时为 `70`。已成功的写入不会回滚。

写入结果不确定时，CLI 会查询 Broker 的运行时统计信息。若启用了 Rust 认证元数据同步，
`-b` 和 `-c` 都会报告 `replication_unconfirmed`，退出码为 `70`。变更可能已在主节点生效，
单节点读回无法确认复制结果。请先核对当前主节点和各副本的状态，再决定是否重试。
使用 `-c` 时，只有成功查询统计信息且响应中没有 `authWriteScope` 字段（Java 或独立 Rust 节点），
才会在读回结果匹配时标为 `verified`。查询失败或读回无法确认时，该节点标为 `unconfirmed`。
CLI 不会自动重试写入。

Broker 重新加入集群后，选择状态可信的源节点（`-f`），核对一个用户及其 ACL。
第一条命令只读，发现差异时退出码非零。第二条命令会**修改独立目标节点**（`-t`）。

```bash
rocketmq-admin-cli auth reconcile -f broker-a.example:10911 -t broker-b.example:10911 -u alice
rocketmq-admin-cli auth reconcile -f broker-a.example:10911 -t broker-b.example:10911 -u alice --apply
```

请先检查用户变更类型和 ACL 条目数。如果修复需要删除目标节点独有的用户或 ACL 条目，
CLI 会在写入前停止，除非同时指定 `--apply --prune`。凭据缺失或被掩码时无法确认两端一致。
修复未全部成功时，先重新执行只读核对，再决定是否重试。

`copyUser`、`copyAcl` 和 `reconcile --apply` 默认只允许本地写入。若目标启用了 Rust 认证元数据同步，
请指定当前主节点，并用 `--target-group CLUSTER/BROKER` 明确选择**整个目标组**。
该操作需要读取两端的运行时统计信息。源和目标必须属于不同的组。同组内只做只读核对，由主节点自动同步副本。
角色或已发布版本发生变化可能导致修复中止，请重新核对后再继续。
组内复制未确认时，`reconcile` 会报告 `ReplicationUnconfirmed` 并停止，`confirmedWrites`
不计入本次写入。批量复制到 HA 组时，当前项标为 `replication_unconfirmed`，其余未执行项标为
`not_attempted`。

```bash
rocketmq-admin-cli auth reconcile -f source.example:10911 -t master.example:10911 -u alice --apply --target-group east/broker-a
```

建议使用独立的管理员账号。ACL 存在差异时，修复过程会保持目标用户禁用，直到完成校验。
操作中断后请先检查用户是否仍处于禁用状态。`copyUser` 仅复制用户信息，保留账号状态。
全量复制也会逐个读取完整用户信息，写入后逐个读回核对。密码缺失或被掩码时拒绝复制。
需要同时迁移用户和 ACL 时请使用 `reconcile`。

## 复制用户、ACL 和重置位点

以下命令会**变更远端状态**。执行前请核对源端、目标端和操作范围。

```bash
rocketmq-admin-cli auth copyUser -f source.example:10911 -t target.example:10911 -u alice,bob
rocketmq-admin-cli auth copyAcl -f source.example:10911 -t target.example:10911 -s User:alice,User:bob
rocketmq-admin-cli offset resetOffsetByTime -g orderGroup -t orderTopic -s 1708330800000 -n namesrv.example:9876
```

- 省略 `-u` 或 `-s` 会选择源端全部记录。显式传入空白列表会被拒绝。源端查无用户时跳过该用户，源端为空时不写入。
- 首次写入前先完成整批读取。任何查询失败或身份不明确都会中止本批，写入次数为零。
  目标用户查询成功且明确无记录时才创建。复制 ACL 需要在源端和目标端都具备列举 ACL 的权限。
  每个指定的源端主体必须精确匹配唯一记录。目标端列表查询成功后，精确匹配唯一记录时更新，没有精确匹配时创建。
- 查询被拒或全部写入均被拒时，CLI 以 `77` 退出。写入部分成功时保留逐项结果并以 `70` 退出。
  已成功的写入不会回滚。请先核对目标端，再单独重试失败项。
- 重置单个物理队列时，同时指定 `-b ADDRESS` 和 `-q QUEUE`。用 `-o OFFSET` 直接设置位点，允许为零。
  同时指定 `-s` 时以 `-o` 为准，省略 `-o` 时按时间查找。CLI 写入前读取配置和队列范围，
  请指定启用了 `useServerSideResetOffset=true` 的主节点。配置缺失、读取被拒绝或位点越界时停止。
  单队列模式不会回退到整个 Topic。通知客户端失败时位点可能已提交，重试前请核对实际位置。
- 按 Topic 执行 `resetOffsetByTime` 时，`-c` 在首次重置和回退时都限定目标集群。
  单队列模式不能搭配 `-c` 或 `-f`。NameServer 明确返回 Topic 不存在则退出 `66`。首次重置和回退前都要核对
  全部目标。Broker 名称不得为空白，且必须与队列配置一一匹配。每个 Broker 的主节点（ID 为 0）地址
  必须唯一，不能同时用作副本地址。路由为空或不一致时退出 `70`。以上失败均不打印成功摘要。
  Broker 成功处理请求后，返回的队列表可以为空。原有 SDK 方法 `MQAdminMutationExt::reset_consumer_offset`
  保留原有的目标选择逻辑和空结果语义。
- 仅当 Broker 明确返回 `ConsumerNotOnline`（206）时才回退到旧重置接口。回退前重新查询路由，
  只使用新路由中 ID 为 0 的主节点。Topic 不存在仍退出 `66`。任一 Broker 读队列数为零时，
  在回退路径向 Broker 发送任何请求前退出 `70`。
  单独调用 `resetOffsetByTimeOld` 的行为不变。按 Topic 重置的两条路径默认都发送 `force=false`，Java 5.5 默认发送 true。
  用 `-f true` 请求允许位点前移。服务端重置可能忽略此标志，请核对实际位点。206 只反映一台 Broker 的情况，其他 Broker 可能已执行重置。
  超时或权限拒绝时命令停止，权限拒绝的退出码为 `77`。重试前请先核对各队列位点。

## 集群示例

下面的命令需要可访问的 RocketMQ NameServer 以及对应的集群权限。

```bash
# Topic commands
rocketmq-admin-cli topic topicList -n 127.0.0.1:9876
rocketmq-admin-cli topic topicRoute -t MyTopic -n 127.0.0.1:9876
rocketmq-admin-cli topic updateTopic -t MyTopic -c DefaultCluster -r 8 -w 8 -n 127.0.0.1:9876
rocketmq-admin-cli topic deleteTopic -t MyTopic -c DefaultCluster -n 127.0.0.1:9876

# NameServer commands
rocketmq-admin-cli nameserver getNamesrvConfig -n 127.0.0.1:9876
rocketmq-admin-cli nameserver updateKvConfig -s namespace -k key -v value -n 127.0.0.1:9876
rocketmq-admin-cli nameserver deleteKvConfig -s namespace -k key -n 127.0.0.1:9876

# Broker commands
rocketmq-admin-cli broker getBrokerConfig -c DefaultCluster -n 127.0.0.1:9876
rocketmq-admin-cli broker updateBrokerConfig -c DefaultCluster -k flushDiskType -v ASYNC_FLUSH --dry-run

# Export commands
rocketmq-admin-cli export exportMetrics -c DefaultCluster -f /tmp/rocketmq/export -n 127.0.0.1:9876
rocketmq-admin-cli export rocksDBConfigToJson -p /tmp/rocketmq/config -t topics -j true
```

可以在命令域之前或子命令之后指定 `-n` 或 `--namesrvAddr`。例如，
`rocketmq-admin-cli -n 127.0.0.1:9876 cluster clusterList` 和
`rocketmq-admin-cli cluster clusterList -n 127.0.0.1:9876` 选择同一台 NameServer。
子命令指定的地址优先于根命令。两者都未指定时，SDK 依次检查 `rocketmq.namesrv.addr`、
已弃用的 `rocketmq.rocketmq-namesrv.addr` 和 `NAMESRV_ADDR`。
即使已设置环境变量，`nameserver getNamesrvConfig` 和 `queue checkRocksdbCqWriteProgress`
仍需要在根命令或子命令中显式指定地址。
使用命名上下文的命令会拒绝 `-n` 和 `--namesrvAddr`，以保护上下文中固定的端点。

在 Windows 命令提示符中设置环境变量：

```bat
set NAMESRV_ADDR=127.0.0.1:9876
rocketmq-admin-cli topic topicList
```

在 Unix shell 中：

```bash
export NAMESRV_ADDR=127.0.0.1:9876
rocketmq-admin-cli topic topicList
```

## 命令域

| Domain | 作用 |
| --- | --- |
| `auth` | 创建、更新、删除、列举、查询、复制和核对用户及 ACL。 |
| `broker` | Broker config、status、cleanup、cold-data flow control、timer、epoch 和 CommitLog 操作。 |
| `cluster` | Cluster listing 和 cluster-wide send latency diagnostics。 |
| `connection` | Consumer 和 producer connection inspection。 |
| `consumer` | Subscription group、consumer progress、running info、consume mode 和 monitoring 操作。 |
| `controller` | Controller config、metadata、master election 和 broker metadata cleanup。 |
| `export` | Config、metadata、metrics、POP record 和 RocksDB metadata export。 |
| `ha` | HA runtime status 和 sync-state-set inspection。 |
| `lite` | Lite topic、group、client、broker、parent-topic 和 dispatch 操作。 |
| `message` | Message query、decode、print、consume、trace、send 和 compaction-log diagnostics。 |
| `nameserver` | NameServer config、KV config 和 broker write-permission 操作。 |
| `offset` | Clone、reset、skip 和 inspect consumer offsets。 |
| `producer` | Producer connection 和 status inspection。 |
| `queue` | ConsumeQueue query 和 RocksDB ConsumeQueue write-progress checks。 |
| `release-checkpoint` | 使用本地文件校验能力响应、创建和验证检查点集合、核对恢复证明。 |
| `stats` | Topic 和 consumer TPS statistics。 |
| `topic` | Topic create、update、delete、query、permission、static-topic、route 和 allocation 操作。 |

运行 `rocketmq-admin-cli show` 可查看规范路径、可能的副作用和目标选择约束。
例如，`cluster clusterRT` 会发送消息，`message queryMsgByUniqueKey` 根据参数可能将正文写入本地文件或触发直接消费。
使用 `rocketmq-admin-cli <域> <命令> --help` 查看可用参数。

## 本地命令

下列路径跳过 ACL 凭据和远程通信默认值，即使 `rocketmq.serialize.type` 无效也可以执行。文件操作仍需要相应的本地权限。

- `context show --context <名称>` 仅读取本地私有上下文文件。
- `message decodeMessageId`、`message dumpCompactionLog` 和 `export exportMetadataInRocksDB`。
- 指定本地配置路径和类型的 `export rocksDBConfigToJson`。同时指定 NameServer 或 Broker 地址时优先使用 RPC 模式。
- 仅指定地址且没有 Topic 筛选的 `broker cleanExpiredCQ -b <地址> --dry-run`。
- 全部四个 `release-checkpoint` 命令和 `topic updateTopicList --dry-run`。这些命令使用现有运行时处理异步文件读写，
  不启动客户端。`create-set` 新建输出文件，拒绝覆盖已有文件。

## 输出与交互

参数解析失败时，CLI 返回退出码 `64` 和错误码 `core.argument.invalid`。
选项值不合法时，错误提示会指出选项名和可选值（如有）。选项或子命令拼写错误时，
从可执行文件名后的第一个参数开始计数。CLI 可给出拼写建议，即使加上 `--verbose` 也不回显被拒绝的输入。

该 crate 持有终端专属行为：

- `formatters/` 包含 table、JSON 和 YAML formatting infrastructure。
- `ui/output.rs` 包含彩色 status、header、summary 和 empty-result helpers。
- `ui/prompt.rs` 包含 interactive flow 的 confirmation 和 input helpers。
- `ui/progress.rs` 包含 spinner 和 progress-bar helpers。
- `--generate-completion` 将 shell completion script 写到 stdout。

共享 request、result 和 service 行为应放在 `rocketmq-admin-core`，方便其他 adapter 复用。

## 添加或迁移命令

新增 CLI 命令或迁移 Java command 时使用以下流程：

1. 在 `rocketmq-admin-core/src/core/<domain>.rs` 添加或复用 request/result DTO。
2. 在 `rocketmq-admin-core` 添加或复用 service method。
3. 在 `rocketmq-admin-cli/src/commands/<domain>/` 添加 CLI argument parsing。
4. 将 CLI args 转换为 core request DTO。
5. 调用 core service，并渲染 structured result。
6. 在 `src/commands/catalog.rs` 核查完整命令路径的副作用，并为 core 请求和服务行为添加测试。
7. 为 CLI help output、parsing、alias 或 command smoke behavior 添加测试。

如果 admin RPC orchestration 可以被 TUI 或未来 adapter 复用，不要把它直接放进 CLI command file。

## Crate 结构

```text
rocketmq-admin-cli/
  src/main.rs             默认的 rocketmq-admin-cli 入口
  src/bin/rocketmq_rs.rs  rocketmq-rs 预览入口
  src/entry.rs            共用的发布版本处理、命令分流和错误处理
  src/rocketmq_cli.rs     root parser、completion generation、Java-compatible args
  src/commands.rs         命令域、CommandExecute 和命令分派
  src/commands/catalog.rs Clap 目录和逐项核查的副作用
  src/rocketmq_cli/process.rs 运行时和客户端生命周期
  src/commands/           domain subcommands 和 CLI-to-core adapters
  src/formatters/         table、JSON 和 YAML output formatters
  src/ui/                 output、prompt、progress 和 style helpers
  src/validators.rs       CLI validation helpers
  tests/cli_help.rs       help、completion、alias 和 parser smoke tests
  tests/local_dispatch.rs 本地执行与远端配置边界
  tests/java_parity_inventory.rs  Java command inventory reachability tests
```

## 验证

文档或 CLI 修改后可运行：

```bash
cargo test -p rocketmq-admin-cli
cargo run -p rocketmq-admin-cli -- --help
cargo run -p rocketmq-admin-cli -- show
```

修改 Rust 行为时，从仓库根目录按需选择本包检查：

```bash
cargo fmt -p rocketmq-admin-cli -- --check
cargo clippy -p rocketmq-admin-cli --no-deps -- -D warnings
```

## 设计边界

- 该 crate 是 command-line adapter。可复用 admin 行为属于 `rocketmq-admin-core`。
- Command modules 应将 CLI options 转换为 core request DTO，并渲染 core results；不应复制 admin business logic。
- Prompt、progress、color、output format 和 shell completion 这类终端专属能力属于该 crate。
- TUI 和未来 GUI adapter 应依赖 `rocketmq-admin-core`，而不是 CLI crate。
- 集群示例需要运行中的 RocketMQ cluster；help、completion 和 parser tests 可本地运行。

## 相关 Crates

- [`rocketmq-admin-core`](../rocketmq-admin-core)：可复用 admin request、service 和 operation layer。
- [`rocketmq-admin-tui`](../rocketmq-admin-tui)：基于 core services 构建的 terminal UI adapter。
- [`rocketmq-transport`](../../../rocketmq-transport)：admin operations 使用的 RocketMQ remoting protocol 和 transport foundation。

## 许可证

本项目使用 Apache License 2.0 许可证。详情请参见
[`LICENSE-APACHE`](../../../LICENSE-APACHE)。
