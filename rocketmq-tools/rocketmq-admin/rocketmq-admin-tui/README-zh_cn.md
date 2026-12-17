# rocketmq-admin-tui

[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](../../../LICENSE-APACHE)

`rocketmq-admin-tui` 是 RocketMQ Rust 的交互式终端管理面板。它使用 Ratatui 和 crossterm 构建终端体验，所有 RocketMQ 管理能力都通过
`TuiAdminFacade` 委托给 `rocketmq-admin-core`。

该 crate 面向希望通过可搜索、键盘驱动界面管理 RocketMQ 的运维和开发用户，同时避免重复实现 CLI 解析或 RocketMQ RPC 逻辑。当前命令目录包含 18 个
RocketMQ 管理域，共 105 个 facade-backed 管理命令。

[English](README.md)

## 架构

![rocketmq-admin-tui architecture](../../../resources/admin-tui-architecture.svg)

稳定的运行时流程如下：

```text
terminal event -> app action -> state/form validation -> TuiAdminFacade -> admin-core DTO/service -> result view model -> Ratatui renderer
```

TUI 负责交互、状态、布局和渲染。核心管理请求、校验、RPC 编排和结构化结果由 `rocketmq-admin-core` 负责。

## 预览

![160×48 终端中的队列积压视图，选中的 broker-b 2 号队列积压 127 条消息](../../../resources/admin-tui/consumer-progress-160x48.png)

[复现三种结果视图，对照窄屏下的原始表格](#结果视图)。

## 核心能力

- 可搜索的命令树，按 RocketMQ 管理域分组，每条命令带风险标记，分组可折叠。
- 五个焦点区域：NameServer、Search、Commands、Parameters、Result。底部按键栏始终列出当前焦点区域的按键，`F1` 打开完整的按键说明。
- 键盘与鼠标并用：每个操作都有按键；点击可聚焦面板、选择命令、切换选项或按下 Run，滚轮滚动指针所在的区域。`F2` 把鼠标交还给终端，用于选择文本。
- 类型化参数模型，支持 string、optional string、number、boolean、enum、key/value map 和毫秒时间戳。文本框支持光标处编辑，选项用方向键或 `Space` 切换，凭据类参数以掩码显示，每条命令会记住自己的表单。
- 命令执行前执行表单级校验，焦点会落到第一个不合法的字段上。
- 105 个命令按风险分为三级。
  - **Safe（58 个）** 直接执行。
  - **Mutating（29 个）** 需要输入 `confirm`。
  - **Dangerous（18 个）** 有目标值时需要输入该值。
- `cluster.send_message_rt` 和 `producer.check_message_send_rt` 都会实际发送消息，执行前需要确认。
  集群探测的确认框会显示每个 Broker 的发送量（**Messages per broker**）。默认每个 Broker 发送 2 条，
  3 个 Broker 共发送 6 条。在确认框按 `Esc` 取消，不会发送任何消息。
- 主线程只负责绘制界面和读取输入。每条命令作为进程所持有运行时（`RuntimeOwner`）的一个任务，运行在栈大小按管理调用链配置的工作线程上，并在应用的客户端作用域下使用独立的客户端运行时。取消命令会停止操作，随后该任务关闭这条命令的连接和后台任务，再上报结果；退出时也会等待清理完成。取消不会撤销 Broker 或 NameServer 已接受的请求。
- 长时间工作流支持进度更新，例如 monitoring 和 message pull。
- 支持以 table、key/value、JSON、text、operation summary 渲染结构化结果。表格带行光标、按列横向滚动、数字列右对齐，任意一行都可以打开详情查看全部列；文档可折行或平移，JSON 与调试输出带语法着色。`z` 放大结果面板。
- 用动效表达状态：焦点、命令和结果的变化带过渡动画，运行中的命令有流动的高亮，执行结果以对应颜色闪现。装饰性动效在空闲时自动淡出，空闲的界面完全不重绘，`F3` 可关闭动效。
- 适配终端：24 位真彩色并可回退到 256 色，宽度不足 96 列时一次只显示一个面板，小于 48x12 时给出可读的提示。
- 边界测试确保 `rocketmq-admin-tui -> rocketmq-admin-core`，并拒绝依赖 CLI adapter。

## 快速开始

在仓库根目录的交互式终端中运行：

```bash
cargo run -p rocketmq-admin-tui
```

未指定具名环境时，TUI 启动不要求 NameServer 地址。执行需要访问集群的命令前，可在 NameServer 焦点区域设置地址。

访问启用 ACL 的集群时，在启动 TUI 的终端同时设置 `ROCKETMQ_ACL_ACCESS_KEY` 和 `ROCKETMQ_ACL_SECRET_KEY`。
`ROCKETMQ_ACL_SECURITY_TOKEN` 可选，空白值按未设置处理。凭据不完整时，TUI 在进入终端界面前报错。
标题栏中的 `ACL configured` 仅表示已配置凭据，权限由服务端校验。查询建议使用只读账号，切换账号需重启 TUI。
TUI 和 CLI 均由 Admin Core 使用 HMAC-SHA256 签名。请确认集群接受此算法，客户端不会自动切换算法重试。
使用签名账号执行网络命令前，请先在 TUI 中选择 NameServer。诊断用的 Producer 也会使用所选地址。清空地址后，需要重新选择地址才能运行签名网络命令。
三个变量均未设置时，请求保持不签名。

### 使用具名环境启动

TUI 沿用 [CLI 的环境文件格式与权限要求](../rocketmq-admin-cli/README-zh_cn.md#核对环境与读取权限)。
仅在集群明确允许明文连接时使用 `tls = "disabled"`。需要验证 TLS 的集群请保留 `tls = "required"`。
这类环境需要在构建时启用 `tls` 特性。启动核验、管理请求和诊断 Producer 都会校验服务端证书。
未启用该特性时，TUI 会在连接前拒绝启动。握手失败后不会退回明文连接。

```bash
cargo run -p rocketmq-admin-tui --features tls -- --context east-test
```

Unix 默认读取 `~/.config/rocketmq/contexts.toml`，Windows 默认读取
`%USERPROFILE%\.config\rocketmq\contexts.toml`。可用 `--context-file` 指定其他本地文件的绝对路径。

TUI 只读取该环境引用的凭据变量。引用的变量缺失或为空时，启动会停止。
未声明凭据引用的环境始终匿名连接，即使已设置全局 ACL 变量。
进入界面前，TUI 只向 NameServer 查询一次，核对预期集群以及主节点的名称和地址。
顶部显示环境别名，NameServer 地址固定，切换环境需重启。

`cluster.list` 的两种统计视图在 Cluster 留空时都使用环境中的预期集群。每次执行都会重新向
NameServer 查询拓扑，核对主节点和从节点归属，只向这份拓扑中已核验的实例读取统计。
如果指定了其他集群、主节点发生变化或节点归属不明，TUI 会在访问任何 Broker 前返回
`OUT_OF_SCOPE`。请核对环境文件后重启。

**Diagnostics** 下的命令沿用启动时核验的具名环境、TLS 策略和凭据。按 **Ctrl+F** 搜索命令 ID。
未开启窗口共享时也可手动执行。

| 命令 | 表格证据 |
| --- | --- |
| `doctor` | 环境身份、路由、各主节点的读取检查和请求次数。写权限保持未测试。 |
| `diagnose.lag` | 两次采样的来源与队列覆盖、位点、提交值和积压变化。 |
| `watch.lag` | 2–12 轮（默认 6 轮）的缺测、最多三个队列的积压序列和整个窗口的趋势。 |
| `plan.offset` | 各队列的凭据、当前和生效位点、回退影响及阻断原因。 |
| `inspect.message` | 脱敏候选、可用的消费进度和轨迹覆盖情况。 |

两条积压命令都需要一个消费组和一个业务 Topic。间隔为 1–60 整秒，默认 10 秒。
整个计划包含最后一轮的 8 秒采样预算，最长 10 分钟。CLI 仍支持最多 60 轮。
先查看 **Status**。部分采样可能有已观测小计，总积压仍为 `unknown`。缺失的提交位点或轮次不能按零积压处理。

在 **Plan Offset** 中输入消费组、业务 Topic 和含时区的 RFC 3339 时间，小数秒最多三位。
先检查 **Status**、**Eligible** 和队列明细。计划被阻断时无法转填。预览符合条件后，
按 **r** 聚焦结果，再按 **Shift+P** 将消费组、Topic 和毫秒时间戳填入 `offset.reset_by_time`。
已有草稿会保留。如需替换，先在重置命令的参数区按 **Ctrl+D** 清空草稿。
重置仍需单独发起并输入确认内容，执行前请再次核对目标。预览本身不写入位点、不保存文件。

在 **Inspect Message** 中输入 Topic，从消息 Key、生产者唯一 ID、物理 ID 中选填一项。
消费组可选，回溯范围为 1–86400 秒，默认 1800 秒。多条匹配时，在窗口用 **↑/↓** 移动，
按 **Enter** 选择或 **Esc** 取消，选择时间计入 60 秒任务预算。检查不会投递消息。
提交位点越过该消息不能证明业务处理成功。缺失的进度和轨迹证据保持未知。

未核对目标身份的联网命令会在结果区显示 **Target unverified**（目标未核对）。执行前请核对表单中的
Broker 或集群，多个集群共用 NameServer 时尤其需要注意。环境的 TLS 策略仍然生效。

### 查看人工 Topic 更新结果

选择 `topic.update`，核对完整配置和目标，在窗口中确认。配对 Agent 无权执行此命令。
CLI 仍在遇到第一个错误时停止。

更新集群时，TUI 按 Broker 名称排序，单个目标失败后继续处理其他目标。逐行查看 **Status**
和 **Detail**。全量配置接口收到成功回包就记为 `applied`，即使原配置已经相同。
只有明确的比对证据才能判定 `unchanged` 或版本 `conflict`。

| 汇总状态 | 含义及后续操作 |
| --- | --- |
| `succeeded` | 所有步骤均已确认，或原本就符合目标。 |
| `partial` | 部分写入成功，逐个核对失败目标。 |
| `failed` | 没有写入成功，检查拒绝原因，遇到冲突时刷新版本。 |
| `unknown` | 请求可能已生效，再次写入前先查询现状。 |

结果未知时优先显示 `unknown`。确认前按 **Esc** 不会发出写请求。开始发送后停止，
已确认的结果会保留，等待回复的目标记为 `unknown`，尚未发送的目标会明确标注。
系统不会自动重试或回滚。顺序 Topic 仅在所有 Broker 确认后提交 **NameServer order**，
该步骤的结果单独展示，各 Broker 的回执仍然保留。

### 人工变更前核对差异

按 **F5** 读取目标主节点的状态。用 **PgUp/PgDn** 查看 **Current -> proposed**（当前值与目标值）
及完整表单。按提示输入确认内容，再按 **Enter** 执行本次预检的计划。按 **Esc** 可取消，不会写入。
预检失败时无法提交。

| 命令 | 核对内容 |
| --- | --- |
| `consumer.update_subscription_group` | 全量替换 11 项设置，表单默认值可能覆盖已有值。 |
| `offset.reset_by_time` | 逐队列显示已提交位点和目标位点。非强制重置只允许回退。缺少已提交位点或不支持条件重置时阻止提交。 |
| `broker.config.update_apply` | 逐节点对比本次修改的配置。受监督更新保留成功的写入，即使勾选了 **Rollback Enabled** 也不会自动回滚。 |
| `consumer.set_consume_mode` | 核对 Topic 和消费组的 PULL 或 POP 模式及共享队列数。 |

支持对比的配置键为 `autoCreateTopicEnable`、`autoCreateSubscriptionGroup`、`brokerPermission`、
`defaultTopicQueueNums`、`messageIndexEnable` 和 `traceTopicEnable`。含其他键时，整批沿用原人工流程。
该流程、批量更新消费组和旧版位点重置会标明 **No before/after comparison**（无前后对比），
确认前请仔细核对参数。人工 Topic 更新仍沿用全量配置流程。

请使用具名环境或明确指定 NameServer。具名环境会核对集群及其主节点。未指定环境时，位点重置要求
Topic 路由只能对应一个集群。提交时会再次核对目标和预检状态。发现冲突就跳过对应 Broker，
在结果中展示刷新的差异，并继续处理其他节点。位点按队列分别执行条件写入，后续队列发生竞态时，
已经确认的写入仍然有效。结果为 `unknown` 时请先查询现状。上述操作仅限本机用户执行。默认情况下，Agent 只能提议
`topic.update`。

### 发布本机窗口

`agent-control` 默认关闭。准备一个可信的本机 MCP 宿主和已有查询权限的集群。
初次试用建议选择测试集群，给窗口起一个不重名的别名。

**共享查询窗口使用只读账号。** 配对和批准能减少误操作，无法隔离同一系统账户下有 shell 权限的宿主。
宿主能读取你有权访问的文件，也能直接运行 `rocketmq-admin-cli` 并加上 `--yes`。
请在集群端限制权限。写权限凭据只放在独立的人工操作终端，勿放入宿主、Agent 的 shell、项目文件
或用户级环境变量。结果里的名称即使看起来像指令，也只作为数据处理。

#### 构建并选择环境

在仓库根目录构建 TUI 和独立适配器。

```bash
cargo build --locked -p rocketmq-admin-tui --features agent-control,tls
cargo build --locked --manifest-path rocketmq-ai/rocketmq-tui-mcp/Cargo.toml
```

将以下示例加入[私有环境文件](#使用具名环境启动)，用独立核对过的名称和地址替换示例值。
按逻辑 Broker 名列出全部主节点及其公布的地址，选用路由覆盖这些主节点的已有 Topic。
在 Docker 中运行集群时也要确保 TUI 能访问这些地址。

```toml
[contexts.east-test]
expected_cluster = "EastTestCluster"
nameserver = "ns-a.example.test:9876"
route_topic = "OrderCreated"
tls = "required"
expected_masters = { broker-a = "a.example.test:10911" }

[contexts.east-test.credentials]
access_key_env = "EAST_TEST_ACCESS_KEY"
secret_key_env = "EAST_TEST_SECRET_KEY"
```

文件中只写凭据的**变量名**。Unix 文件权限设为 `0600`。Windows 文件属主应为当前用户，
仅允许本人、SYSTEM 和 Administrators 访问，同时检查继承权限。只在 TUI 终端注入引用的只读凭据。
若隔离的测试集群允许匿名读取，可省略整个凭据表。只有集群明确允许明文时才使用 `tls = "disabled"`。

在仓库根目录启动窗口。Windows 下程序名加 `.exe` 后缀。若设置了 `CARGO_TARGET_DIR`，请调整程序路径。
环境文件不在默认位置时，本次启动和后续重启均需加上 `--context-file` 及文件的绝对路径。

```bash
./target/debug/rocketmq-admin-tui --context east-test --agent-session demo
```

核对顶部的 `east-test` 和状态栏的 **Agent listening**。启动检查通过后，窗口才开始监听。
`demo` 是窗口别名，与环境名分开设置。别名由 1 至 64 个 ASCII 字母、数字、点、下划线或连字符组成，
以字母或数字开头。请勿在别名中填写凭据或地址。

#### 配对并核对首次查询

1. 在同一系统账户下的宿主中[注册适配器并按示例调用工具](../../../rocketmq-ai/rocketmq-tui-mcp/README-zh_cn.md#配置宿主)。
   调用 `tui_list_sessions`，选取 `demo` 的完整 `session_id`。别名可能重复，每次启动都会生成新 ID。
2. 调用 `tui_connect`。确认目标窗口出现 **Agent pending**，两分钟内按 **F6** 核对别名、环境、
   **Query only**（仅查询）权限，并与宿主逐位比对六位短码。显示不全时放大终端。全部一致才按 **F7** 批准。
   **Esc** 仅关闭面板，**F8** 拒绝申请。
3. 查看 **Agent paired**，再次调用 `tui_connect` 确认 `paired`、`east-test` 和 `query_only`。
   调用 `tui_list_commands`，关闭弹层并停止键入 3 秒。
   请宿主[用空参数执行 `cluster.list`](../../../rocketmq-ai/rocketmq-tui-mcp/README-zh_cn.md#首次查询)，
   将 Broker 数、实例数和统计缺失数与本窗口的结果核对。首次试用到这里即可[停止共享](#停止共享)。

每个窗口一次只接受一条连接申请或授权。连接断开、环境变化、空闲 30 分钟或授权满 4 小时都会使授权失效。
重新连接需要重新批准。

#### 复核 Topic 变更提议

需要执行变更时，另开一个窗口，只在该终端配置必要的写权限。需要服务端审计时使用 Control MCP。
配对时按 **F6**，再按 **P** 切换权限，核对 **Queries + topic proposals** 和短码后按 **F7**。
`propose_change` 只对本次连接有效。已配对的只读连接需要重新配对才能增加权限。

1. 让宿主[提议变更 Topic](../../../rocketmq-ai/rocketmq-tui-mcp/README-zh_cn.md#提议变更-topic)。
   默认仅支持 `topic.update`。最多有 3 条待审提议，每条有效期为 10 分钟。
   状态栏显示数量，输入焦点保持不变。按 **F12** 打开复核面板，**F6** 切换，**F9** 拒绝当前提议。
   关闭面板或切换提议会丢弃本地编辑和预检结果。
2. 核对窗口、环境和 Agent 提供的理由。理由仅作纯文本展示。按 **Tab** 或 **Shift+Tab** 切换字段，
   **Enter** 编辑和保存，**Ctrl+U** 清空。目标填写环境内的集群名或 Broker 逻辑名。
   提议不接受密码、路径、`unit` 或 `has_unit_sub`。
3. 按 **F5** 只读预检，用 **PgUp** 和 **PgDn** 浏览全部参数和每个 Broker 的当前值与目标值。
   人工确认面板也支持这两个滚动键。修改参数后需重新预检。已有 Topic 保留各 Broker 未指定字段的原值，
   Broker 可能将隐含的默认消息类型显式记录为 `NORMAL`。新建时面板列出默认值。
   若仅部分节点存在该 Topic，请按 Broker 分别复核。
4. 按 **F7**，输入完整的 Topic 名称，再按 **Enter**。在此之前不会发出写请求。
   窗口会重新核对范围和版本，跳过冲突节点，能重新读取时会展示最新差异。
   Agent 可以撤回待审提议，无法发起或取消用户的写入。按 **F8** 可撤销其访问权限。

使用原执行编号查看最终参数、用户是否修改、各节点结果和单独的 NameServer 顺序配置结果。
回包中断时，即使写入已经生效，结果也可能为 `unknown`。先查询涉及的节点再决定后续操作。
系统不会自动重试或回滚。

#### 试用其他命令的变更提议

同时更新窗口和适配器。首条 Topic 变更流程仍待人工试用反馈，请在隔离环境中为当前窗口显式开启试用。

```sh
rocketmq-admin-tui --context east-test --agent-session demo --agent-proposal-trial
```

开关要求指定具名环境和会话。配对时仍默认为只读。按 **P** 后核对 **Queries + proposal trial**
和短码，按 **F7** 授予提议权限。关闭窗口后试用结束。重新启动时省略开关，提议范围即恢复为 `topic.update`。

- 通过已配对会话的 `tui_list_commands` 获取可提议的命令和公开参数。试用覆盖 Topic、静态 Topic、
  消费组、位点、Broker、认证、NameServer、Controller、集群与生产者探测、Lite、消息查看和导出。
- 试用包含 18 条高危命令。看到 **DANGER** 标识时，请在确认前核对资源名称、每个目标和选项的影响。
  删除消费组会在列出的 Broker 上逐一执行，即使选择整个集群，也会保留重试和死信 Topic。
- 逐项核对目标和批量参数，填写 Broker 逻辑名或选择具名环境中的集群。
  Controller 地址、密码、文件路径、消息正文和配置值由用户在本机填写，勿写入提议理由。
  例如，`auth.user.create` 在 `user_fields` 中列出 `password`，补齐后才能按 **F5** 预检。
  可按 **Ctrl+J** 分隔多个配置项。注意核对覆盖选项和默认值。
- 按 **F5** 后，支持预检的变更会列出前后差异，其他命令列出目标并提示无前后对比。
  Broker 配置提议只支持受监督的六个键。编辑会使预检失效。包括文件操作和 Safe 命令在内，
  都须按 **F7** 并输入面板显示的完整目标名，批量操作按提示输入环境名。按 **F9** 拒绝提议。
  适配器仅接收公开值、本地填写的字段名和逐目标结果。未收到回包时请先查询现状。

`topic updateTopicList` 继续保留在 CLI。它的 JSON 或 YAML 文件可为不同 Topic 分别指定配置，
当前窗口将一份已核准配置绑定到选定目标。需在窗口中复核时，请逐个提交 Topic 提议。

#### 查看查询结果

配对后可直接执行[五条诊断命令](../../../rocketmq-ai/rocketmq-tui-mcp/README-zh_cn.md#运行诊断)，无需逐次批准。
窗口显示证据表，适配器只接收限定字段的摘要。本机 IPC 已升级到 v3，请同时更新窗口和适配器。

基础模式的 `cluster.list` 使用同一份已核验的拓扑生成 Broker 图、表格和计数。
统计缺失的实例仍会显示，缺测值用破折号标记。仅凭缺测无法判断 Broker 是否健康。

用 [`topic.route` 或 `topic.cluster`](../../../rocketmq-ai/rocketmq-tui-mcp/README-zh_cn.md#核对单个-topic)
核对一个确切的 Topic。窗口从环境指定的 NameServer 读取拓扑和完整路由，核验通过后只显示本集群的
Broker、读写队列数和权限值，或显示所属集群名。宿主只收到计数。路由仅属于其他集群、主节点地址变化
或存在静态映射时，查询返回 `OUT_OF_SCOPE`。

`consumer.progress` 必须指定一个 `consumer_group`，可选填 `topic_name`。窗口将消费组重试路由与
环境中的主节点逐一核对，只向匹配的 Broker 读取统计。队列积压图、表格和摘要共用同一份数据，
每条队列由 Topic、Broker 和队列 ID 共同标识。结果区底部会区分缺测、无行与零积压。
此查询不获取客户端 IP，也不会扫描其他消费组。

`consumer.start_monitoring` 每次都要单独批准。状态栏显示 **Scan pending** 时，按 **F6**
核对环境、集群、轮数、间隔和保留事件数量。完整面板显示后停止输入半秒，再按 **F7** 立即开始，
或按 **F9** 拒绝本次扫描。过早按 **F7** 会暂停审批，需按 **F6** 重新查看。**Esc** 只关闭面板，
**F8** 撤销连接。请求等待 5 分钟后过期，批准前不会扫描。

窗口每轮重新核对配置中的主节点，只采集积压。默认采集 3 轮，轮间等待 5 秒，保留 128 个事件。
保留上限只影响历史记录，每轮仍会扫描全部消费组。执行时限从批准开始，包含网络请求耗时：取 120 秒与“累计等待 + 60 秒”中的较大值，最长 180 秒。
宿主只收到统计数字和截断标记，消费组名称留在窗口内。

十种查询都会保留当前表单和焦点。窄屏下若命令树占满窗口，按 **r** 查看结果，再按 **z** 放大。
客户端可通过 `tui_get_result` 等待绘制回执，无需再次发起查询。

配对客户端可用 `tui_set_view` 切换本连接当前可见结果的图表和表格，监控期间也可查看已采集的事件。
窗口返回实际绘制的视图。空间或数据不足时，请求图表也可能显示表格。客户端不能移动焦点、放大窗口、
关闭面板或调回已隐藏的结果。

Agent 结果可见且面板已关闭时，按 **F10** 切回上一次人工结果，保留原有选择，停止正在运行的 Agent 查询并暂停本连接的新查询。
按 **F4** 允许新查询，已停止的查询不会恢复。按 **F8** 断开客户端，重新连接需要再次配对。
按 **F1** 查看快捷键。

手动执行命令或打开执行确认面板会停止当前查询。按 Esc 放弃确认也不会恢复旧查询。
取消只停止本机等待，Broker 可能已经收到请求。

#### 排错

| 现象 | 检查方法 |
| --- | --- |
| 启动失败 | 核对文件属主、引用的变量、TLS 信任根和主节点公布的地址。缺少 TLS 特性或握手失败时无法启动要求 TLS 的环境。 |
| 宿主找不到窗口 | 检查 **Agent listening**、两个启动参数和[本机传输](../rocketmq-tui-transport)。同一系统用户还需能访问同一条本地管道或套接字。 |
| `NOT_PAIRED` 或 `BUSY` | 确认已批准正确的申请。其他连接、正在执行的命令或尚未完成的清理都可能占用窗口。 |
| `USER_BUSY` | 关闭弹层，若已暂停则按 **F4**，停止键入 3 秒。仅保留草稿不影响受理。 |
| `KEY_CONFLICT` | 只有参数相同时才复用原键，参见[回执排错](../../../rocketmq-ai/rocketmq-tui-mcp/README-zh_cn.md#排错)。 |
| `OUT_OF_SCOPE` | 停止操作，对照当前拓扑核查所选集群和主节点。查询积压时也要检查消费组路由。 |

### 停止共享

一旦出现越权或越界查询、误停人工命令、结果显示在错误窗口或误批准，立即停止共享。
关闭会话无法撤销已由人工发出的变更，继续操作前请先核实当前状态。

1. 按 **F8** 撤销授权。此时 **Agent listening** 表示窗口仍可接受新的配对申请。
   关闭弹层，按 **Ctrl+Q** 退出这个 TUI。
2. 趁适配器仍在运行，用 `{}` 调用 `tui_list_sessions`，确认原 `session_id` 已消失，
   并按下方路径核对本实例的端点和记录。移除宿主中的适配器配置，停止适配器进程。
3. 保留原环境，去掉 `--agent-session` 重启。普通 TUI 没有 Agent 标记，不监听，也不生成发现记录。

```bash
./target/debug/rocketmq-admin-tui --context east-test
```

4. 按 **Ctrl+F**，输入 `cluster.list`，按 **Enter**。核对命令为 **Cluster List**，
   **Cluster** 留空（`DefaultCluster` 是占位提示），**More Stats** 保持 `false`。
   按 **F5** 或 **Ctrl+R** 执行，确认预期集群可见、旧会话没有重新出现。

同一系统账户下的其他进程也能看到发现记录。只检查原实例 ID，父目录可以保留。

- Windows 的记录为 `%LOCALAPPDATA%\rocketmq-tui-sessions\<session_id>.json`，命名管道为
  `\\.\pipe\rocketmq-admin-tui-<session_id>`。
- Linux 检查 `/tmp/rocketmq-tui-<uid>/`，macOS 检查 `/private/tmp/rocketmq-tui-<uid>/`。
  Agent 会话已在 Windows 和 Linux 上测试。macOS 使用相同的 Unix 套接字代码，但尚未实际验证。
  正常退出会清除该 ID 的 `.json`、`.sock` 和 `.lease`。异常退出后，再次发现或按 ID 选择时会回收
  可核实的遗留记录。请保留其他窗口的文件。

### 快捷键

单字母快捷键在 **Commands** 和 **Result** 中生效，在文本框中按字母键会输入对应字符。

| 按键 | 行为 |
|---|---|
| `Tab` / `Shift+Tab` | 在 NameServer、Search、Commands、Parameters、Result 之间移动焦点。使用具名环境时跳过 NameServer。 |
| `/` 或 `Ctrl+F` | 搜索命令。`Ctrl+F` 在文本框内输入时同样可用。 |
| `n` / `p` / `r` | 跳到 NameServer 输入框、参数表单或结果。使用具名环境时，按 `n` 会提示地址固定的原因。 |
| `↑` / `↓` | 在命令、字段或结果行之间移动。在 **Commands** 和 **Result** 中也可用 `k` / `j` 上下移动。 |
| `PgUp` / `PgDn` / `Home` / `End` | 在命令或结果中翻页，或跳到首行、末行。 |
| `Left` / `Right` | 折叠命令组、切换选项或横向滚动结果列。 |
| `Space` | 切换 boolean 或 enum 参数。 |
| `Enter` | 打开命令、在表单中执行、确认，或完整查看一行结果。 |
| `Ctrl+R` 或 `F5` | 在任意面板执行当前命令。 |
| `Esc` | 优先关闭弹层。无弹层时取消运行中的命令或返回上一层。在未筛选的命令列表中连按两次退出。 |
| `Ctrl+C` | 优先关闭弹层。无弹层时取消运行中的命令，空闲时退出。 |
| `Ctrl+L` | 清空当前显示。运行中的监控会继续采集，直到完成或取消。 |
| `v` | 命令执行成功且空间足够时，在 **Result** 中切换支持的图表与原表。 |
| `z` / `w` | 按 `z` 放大或还原 **Result**，按 `w` 切换长行折行。 |
| `F1` 或 `?` | 打开或关闭帮助。 |
| `F2` / `F3` | 开关鼠标捕获或动效。 |
| `q` 或 `Ctrl+Q` | 退出。 |

## 结果视图

截图来自一个包含 1 个 NameServer、3 个 Broker 的测试集群。实测环境为 Windows ConPTY 和 xterm.js，
使用 Consolas 18 px、真彩色和字符图标（`ROCKETMQ_TUI_GRAPHICS=text`），已按 `F3` 关闭动效。
复现时请使用自己的 NameServer 地址，并将 `order-service` 换成已有消费位点的消费组。

1. 在 **NameServer** 中输入地址并按 `Enter`。按 `Ctrl+F` 搜索下表中的命令 ID，再按 `Enter` 回到 **Commands**。
2. 选中命令，按 `Enter` 打开 **Parameters**。用 `↑` 和 `↓` 切换字段，按 `Space` 切换开关。表中未列出的字段保留默认值。
3. 按 `Ctrl+R` 或 `F5` 执行，从表单按 `Tab` 聚焦 **Result**。用 `↑`、`↓` 或鼠标点击选行，按 `Enter` 查看详情。

| 命令 | 截图参数 | 160×48 | 80×24 |
|---|---|---|---|
| `consumer.progress` | **Consumer Group** 填 `order-service`，**Show Client IP** 设为 `false`，**Topic** 和 **Cluster** 留空 | [队列柱图](../../../resources/admin-tui/consumer-progress-160x48.png) | [队列表格](../../../resources/admin-tui/consumer-progress-80x24.png) |
| `cluster.list` | **More Stats** 设为 `false`，**Cluster** 留空 | [Broker 归属图](../../../resources/admin-tui/cluster-list-160x48.png) | [实例表格](../../../resources/admin-tui/cluster-list-80x24.png) |
| `consumer.start_monitoring` | **Rounds** 设为 `3`，**Round Interval** 设为 `970` 毫秒，**Max Events** 设为 `128`，**Undone Msgs** 和 **Running Info** 均为 `true` | [积压趋势](../../../resources/admin-tui/consumer-monitoring-160x48.png) | [事件表格](../../../resources/admin-tui/consumer-monitoring-80x24.png) |

### 队列积压

指定消费组且查询返回队列明细时，柱图按 Broker 展示选中行所属 Topic 的队列。点击柱子可选中对应的原始行。
柱高取 `max(Diff, 0)`，峰值标记只比较当前可见的队列。原表保留带符号的 **Diff**、**Inflight** 和两个位点。
示例的 24 行中有 18 行属于 `OrderCreated`，其中 `broker-b` 的 `Q02` 积压 `128 − 1 = 127` 条消息。
清空 **Consumer Group** 后重新执行，即可查看所有消费组的汇总表。

### Broker 归属图

关闭 **More Stats** 且查询返回实例时，图中按集群、Broker 和实例 ID 展示归属关系。
点击实例 ID 或 TPS 方格条即可选中对应的地址。收发两列共用本次查询的最大速率作为满格值。
全空表示速率为零，`—` 表示缺测。按 `Enter` 查看全部八个字段，包括 TPS 的完整附注。
连线只表示归属关系。运行信息缺失也可能导致 `Active=false` 或 TPS 为零，
仅凭这些值无法判断 Broker 健康状况或主从同步状态。打开 **More Stats** 后重新执行，即可查看每日汇总表。

### 实时消费积压

监控通过 `%RETRY%` 主题发现消费组。启用 **Undone Msgs** 且快照包含积压样本时，空间足够的结果区会显示趋势图。
运行中，监控任务在每轮结束或达到事件上限时发布快照。

选中消费组和 Topic 所在行即可查看历史数据。**Rounds** 默认为 `1`，单个样本只画一个点。
横轴按轮次排列，**Round Interval** 是两轮之间的等待时间，默认为 `60000` 毫秒。
缺测处断开，只有相邻两轮都有实测值时才计算变化量。`—` 表示缺测，`0` 表示实测值为零。

打开 **Running Info** 可查看客户端数和订阅一致性。截图中 `order-service` 没有在线客户端，
运行信息查询返回 `error`，但三轮都测得 `OrderCreated` 积压 963 条消息。
执行完成后按 `v` 切换到事件表，选中错误行后按 `Enter` 查看详情。事件表和趋势图各自保留光标。

以下三种限制相互独立。

- **Max Events** 默认保留 `128` 个事件，所有轮次共享，轮次起止和错误也计入总数。达到上限后，
  Core 仍可继续执行，但不再发送新事件。运行中只显示已确认结束的轮数。最终结果显示实际完成轮数，
  只有确实省略了事件才会标注 `truncated`。可提高上限或减少 **Rounds** 后重新执行。
- **趋势历史**按首次出现顺序保留前 64 个消费组与 Topic 组合的最近 60 轮数据，峰值也在此窗口内计算。
  事件表仍包含 Core 保留的全部事件。每次执行都会重新开始记录。
- **文字进度**使用容量为 128 的界面队列。队列满时可能跳过中间提示，最新快照和最终事件表各自单独传递。
  运行中按 `Ctrl+L` 清屏后，下一份快照会恢复显示。

### 原表回退清单

1. 图形难以辨认时，在命令成功后聚焦 **Result**，按 `v` 返回原表，再按一次恢复图形。`v` 和 `z` 都不会重新查询。
2. 如果没有 `v` 提示，先检查表单和查询结果。未收到积压样本时（包括关闭 **Undone Msgs** 的情况），
   监控会先显示文字进度，完成后显示事件表。
3. 检查终端尺寸。低于 48 列或 12 行时，界面会提示调整大小。48–95 列时一次只显示一个面板。
   图形需要双栏布局（至少 96 列）或放大后的 **Result**，结果区连同边框至少为 74×16。
   在 80×24 终端中先按 `z` 放大结果区，再按 `v` 对照图表与原表。再按一次 `z` 还原布局。空间仍不足时请扩大终端窗口。

### Broker 图标

两种颜色的服务器图标已内嵌。可在启动前设置以下环境变量。

| 环境变量 | 作用 |
|---|---|
| `ROCKETMQ_TUI_GRAPHICS` | 默认值 `auto` 根据 Windows Terminal 的环境标记或明确指示 Sixel 的 `TERM` 值选择图标。在兼容的终端中可用 `sixel` 请求显示图片，或用 `text` 使用字符图标。 |
| `ROCKETMQ_TUI_CELL_PIXELS` | 可选，按宽×高指定终端单元格的像素尺寸，例如 `10x20`。仅在图标与字符网格错位时设置。 |

直接使用 Windows Terminal 时，如果设置了 `WT_SESSION` 和 `WT_PROFILE_ID`，且环境未指示旧版本，
自动模式会尝试显示图片。使用 1.22 之前的版本或看不到图标时，请改用 `text`。
其他平台需能测出单元格尺寸，或手动指定像素尺寸。`NO_COLOR` 非空时不显示图片。

## 命令覆盖

命令目录定义在 `src/commands/catalog.rs`，并由测试保护。当前覆盖如下：

| 领域 | 命令数 | 示例 |
|---|---:|---|
| Auth | 12 | user 和 ACL 的 get/list/create/update/delete/copy。 |
| Broker | 15 | config、runtime stats、consume stats、epoch、cleanup、cold data flow control、commitlog read-ahead、timer engine。 |
| Cluster | 3 | cluster list、broker names、send-message RT 诊断。 |
| Connection | 2 | consumer 和 producer connection 检查。 |
| Consumer | 8 | config、running info、progress、monitoring、subscription group、consume mode。 |
| Controller | 5 | config、metadata、elect master、clean metadata。 |
| Diagnostics | 5 | 环境核对、两次积压采样、固定窗口积压趋势、位点预览和消息检查。 |
| Export | 6 | configs、metrics、metadata、RocksDB metadata、RocksDB RPC export、POP records。 |
| HA | 2 | HA status 和 sync-state-set query。 |
| Lite | 6 | broker、parent topic、lite topic、group、client、dispatch。 |
| Message | 12 | decode、query、trace、direct consume、dump compaction log、print、consume。 |
| NameServer | 6 | config、KV config、write permission。 |
| Offset | 5 | clone、consumer status、skip accumulated、reset by time。 |
| Producer | 4 | producer info、send message、send status、send RT。 |
| Queue | 2 | consume queue 和 RocksDB CQ write progress。 |
| Static Topic | 2 | update 和 remap static topic。 |
| Stats | 1 | stats-all query。 |
| Topic | 9 | list、cluster、route、status、update、permission、delete、order config、allocate MQ。 |

## 运行模型

`RocketmqTuiApp` 在主线程上持有事件循环。它每秒 tick 30 次，读取 crossterm 事件，应用内部 action，并绘制当前 `AppState`。
开启动效时，过渡动画可以在每个 tick 绘制，环境动效每两个 tick 绘制一次。按 `F3` 会立即结束过渡动画并停止指示符旋转。
命令进度、耗时和选中项仍会更新。没有命令运行且界面稳定后，事件循环停止绘制，不再向终端写入内容。

命令执行与 UI 处理解耦：

1. 选中的 `CommandSpec` 定义参数、结果视图类型和风险等级。
2. `CommandFormState` 校验用户输入的表单值。
3. `execute_command_with_progress` 根据 command ID 分发，并返回一个 `Send` future。
4. 该 future 作为应用客户端作用域的 `TaskGroup` 任务运行在运行时的工作线程上，主线程从不轮询它。
5. `TuiAdminFacade` 将表单值转换为 `rocketmq-admin-core` request DTO。
6. core service 执行管理操作。
7. `CommandResultViewModel` 将结构化结果转换成适合 TUI 渲染的 table、JSON、text、key/value 或 summary。
8. 已取消任务的迟到结果会通过 execution ID 被忽略。

[实时消费积压](#实时消费积压)的命令任务先聚合结构化事件，再将进度文字放入队列。
运行中只有收到 `EndRound` 才会确认该轮完成。执行成功后，TUI 用保留的事件重建趋势图。
取消时会丢弃临时历史数据。消息拉取继续使用文字进度。

运行时线程以 16 MiB 的栈创建。命令所等待的 admin、client、transport 调用链在未优化的 Windows 构建中大约需要 1.3 MiB 的栈，超过该平台主线程 1 MiB 的栈。让命令不在主线程上运行，它们的栈预算才是运行时的配置项，而不是平台的默认值。

## 边界约定

`rocketmq-admin-tui` 必须保持为终端 UI adapter：

- 依赖 `rocketmq-admin-core`，不依赖 `rocketmq-admin-cli`。
- 不使用 `clap`、`clap_complete`、`tabled`、`colored`、`dialoguer` 或 `indicatif`。
- 不调用 CLI command module，也不解析 CLI command struct。
- 共享 admin request/result/service 行为属于 `rocketmq-admin-core`。
- TUI 专属能力放在本 crate：layout、focus、command catalog、form、result view model、keyboard action、progress display 和 terminal rendering。

这些规则由 `tests/no_cli_dependency.rs` 保护。

## Crate 布局

```text
rocketmq-admin-tui/
├── src/
│   ├── main.rs                 # 运行时所有权和 app 启动
│   ├── rocketmq_tui_app.rs     # 事件循环、action 处理、命令任务、帧节奏
│   ├── rocketmq_tui_app/       # 键盘、鼠标和粘贴处理
│   ├── state.rs                # App state、form state、校验、focus model、动效时钟
│   ├── motion.rs               # 基于 tick 的动画基础设施
│   ├── result_view.rs          # 预处理后的结果：表格、文档、视口、折行
│   ├── terminal.rs             # 终端模式和同步帧输出
│   ├── text.rs                 # 显示宽度、截断和折行
│   ├── text_input.rs           # 文本输入的行编辑
│   ├── ui.rs                   # 帧布局、点击区域映射和渲染入口
│   ├── ui/                     # 面板绘制、主题、动效和组件
│   ├── action.rs               # 内部 action message
│   ├── event.rs                # 键盘辅助函数
│   ├── admin_facade.rs         # TUI 到 admin-core 的 facade
│   ├── admin_facade/           # Core request builders 和 async operations
│   ├── commands.rs             # Command metadata surface
│   ├── commands/               # Catalog 和 executor dispatch
│   └── view_model/             # 终端渲染用结果转换
└── tests/
    └── no_cli_dependency.rs    # Adapter 边界保护
```

## 新增 TUI 命令

1. 在 `rocketmq-admin-core` 中添加或复用 admin request/result/service。
2. 在 `TuiAdminFacade` 中添加 request-builder 和 async operation 方法。
3. 在合适的 catalog domain 中添加 `CommandSpec`。
4. 在 `execute_command_with_progress` 中接入 command ID。
5. 将结果转换为 `CommandResultViewModel`。
6. 为 catalog 覆盖、参数校验、facade 映射和结果渲染添加聚焦测试。

## 验证

如果只修改文档，通常执行本地 Markdown/SVG 检查即可。如果修改本 crate 的 Rust 代码，运行：

```bash
cargo test -p rocketmq-admin-tui
```

新增命令时，须在 [`agent/policy.rs`](src/agent/policy.rs) 中为它指定唯一的分级。
默认目录测试会检查遗漏、重复和已失效的条目。命令分级不会自动授予访问权限。
可选的 `agent-control` 功能会编译[本机协议](../rocketmq-tui-protocol)、传输库和命令分级规则。
监听还需[显式指定启动参数](#发布本机窗口)。

```bash
cargo test -p rocketmq-tui-protocol
cargo test -p rocketmq-tui-transport
cargo test -p rocketmq-admin-tui --features agent-control
```

使用真实集群验证准入时，将 `ROCKETMQ_TUI_TEST_CONTEXT_FILE` 指向权限受限的环境文件。
其中的 `local` 环境应指向可通过身份校验的本地测试集群。下列测试使用仅在测试中生效的
白名单，通过真实本机连接发起限定范围的 `cluster.list` 查询，检查用户草稿是否保留。

```bash
cargo test -p rocketmq-admin-tui --features agent-control --bin rocketmq-admin-tui live_scoped_query -- --ignored
```

修改 Rust 代码时，从仓库根目录按需选择本包检查：

```bash
cargo fmt -p rocketmq-admin-tui -- --check
cargo clippy -p rocketmq-admin-tui --no-deps -- -D warnings
```

在机器空闲时运行以下测试可测量绘制开销。测试使用 160×48 的内存终端和 48 行、10,000 行两组模拟数据，无需集群。
计时不包含真实终端的输入输出。对比时请在同一台机器上使用相同的构建配置，多次运行后比较结果。

```bash
cargo test -p rocketmq-admin-tui --bin rocketmq-admin-tui measure_pulse_rendering -- --ignored --nocapture --test-threads=1
```

### 维护者回退清单

1. 单个图表出现回归时，先撤回对应命令的图形渲染，保留原表转换和命令执行流程。
2. 如果监控影响取消或退出，先关闭趋势视图，再移除快照读取和聚合，恢复文字进度和最终事件表。
3. 按依赖逆序撤回共享改动。重新运行上面的包级测试，覆盖命令生命周期和 `no_cli_dependency` 边界测试。无需迁移存储数据。

## 相关 Crates

- [`rocketmq-admin-core`](../rocketmq-admin-core) - 可复用 admin request、service 和 result 层。
- [`rocketmq-admin-cli`](../rocketmq-admin-cli) - 复用同一个 core 层的命令行适配器。
- [`rocketmq-transport`](../../../rocketmq-transport) - RocketMQ remoting 协议和 RPC 类型。
- [`rocketmq-client`](../../../rocketmq-client) - admin service 使用的 RocketMQ client API。

## License

基于 [Apache License, Version 2.0](../../../LICENSE-APACHE) 发布。
