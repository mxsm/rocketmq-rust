# RocketMQ Admin TUI MCP 适配器

[English](README.md)

MCP 宿主以与 [Admin TUI](../../rocketmq-tools/rocketmq-admin/rocketmq-admin-tui/README-zh_cn.md) 相同的系统账户启动
`rocketmq-tui-mcp --stdio`。适配器通过标准输入输出使用 MCP 2025-11-25，通过本地命名管道或 Unix 套接字连接选中的窗口。
集群连接、授权、命令列表和执行结果均由窗口管理。

请同时升级 TUI 和适配器。本机 IPC v3 新增提议权限、提议工具和逐 Broker 回执。
发现或握手时会拒绝版本不匹配的连接。

## 启动会话

选用与 TUI 共享本地进程间通信环境的可信宿主。例如 Windows 宿主无法直接发现 WSL 或容器里的 Unix 套接字。
会话已在 Windows 和 Linux 上测试。macOS 使用相同的 Unix 套接字代码，但尚未实际验证。
从发现到关闭都要保持同一个适配器进程。如果窗口已显示 **Agent listening**，可直接[配置宿主](#配置宿主)。

**配对无法限制有 shell 权限的宿主。** 它能读取当前系统用户可访问的文件，也能直接运行
`rocketmq-admin-cli` 并加上 `--yes`。查询会话请在集群端限制为只读。测试变更时请使用隔离环境，
仅授予操作员所需的最小权限。只向 TUI 进程提供凭据，勿放入宿主、Agent 的 shell、项目文件或用户级环境变量。
Topic 名和提议理由等文本即使看起来像指令，也只作为不可信数据处理。

按 [TUI 配置说明](../../rocketmq-tools/rocketmq-admin/rocketmq-admin-tui/README-zh_cn.md#发布本机窗口)
准备私有的 `east-test` 环境文件。注入凭据前先在仓库根目录构建两个程序。

```sh
cargo build --locked -p rocketmq-admin-tui --features agent-control,tls
cargo build --locked --manifest-path rocketmq-ai/rocketmq-tui-mcp/Cargo.toml
```

在 TUI 终端设置环境文件引用的变量，再启动窗口。等待状态栏显示 **Agent listening**。
日常人工操作可省略 `--agent-session`。

```sh
./target/debug/rocketmq-admin-tui --context east-test --agent-session demo
```

## 配置宿主

在宿主的 stdio 服务设置里填写适配器的绝对路径和 `--stdio` 参数。以下示例使用 `mcpServers`。
按宿主实际配置格式调整键名，按仓库位置或 `CARGO_TARGET_DIR` 调整路径。Windows 下两个程序名均加
`.exe` 后缀，JSON 中使用正斜杠或转义后的反斜杠。此处无需配置集群或凭据。

```json
{
  "mcpServers": {
    "rocketmq-tui": {
      "command": "/path/to/rocketmq-ai/rocketmq-tui-mcp/target/debug/rocketmq-tui-mcp",
      "args": ["--stdio"]
    }
  }
}
```

## 与指定窗口配对

以下 JSON 均为**工具参数**。尖括号中的 ID 需替换为本次调用实际返回的值。

1. 调用 `tui_list_sessions`。找到 `pairable: true` 的 `demo`，复制完整的 `session_id`。
   别名可能重复，重启窗口后 ID 会变化。

```json
{}
```

2. 调用 `tui_connect`，首次返回 `pairing` 和六位短码 `short_code`。

```json
{"session_id": "<session_id>", "wait_ms": 0}
```

3. 两分钟内在目标窗口按 **F6**，核对别名、`east-test`、**Query only**（仅查询）和全部六位短码。
   面板显示不全时先放大终端。全部一致才按 **F7** 批准。信息不符时按 **F8** 拒绝。不要回传短码。
4. 原样再次调用 `tui_connect`，确认 `status` 为 `paired`、`context` 为 `east-test`、
   `permission` 为 `query_only`。用同一 ID 调用 `tui_list_commands`。可加 `command`
   获取单条命令的 `params_schema`。查询中只有监控需要再次批准。[变更提议](#提议变更-topic)需要额外授权。

```json
{"session_id": "<session_id>"}
```

## 首次查询

关闭弹层并停止键入 3 秒。调用 `tui_execute` 时，每次新查询使用新的 `request_key`。
始终传入 `params` 对象，省略不用的可选字段。`cluster.list` 使用 `{}` 时按基础模式查询配对环境的预期集群。
指定其他 `cluster_name` 返回 `OUT_OF_SCOPE`，传入 `more_stats` 返回 `INVALID_ARGUMENT`，
执行 `topic.delete` 等未开放的命令返回 `NOT_ALLOWED`。

```json
{
  "session_id": "<session_id>",
  "command": "cluster.list",
  "params": {},
  "request_key": "topology-1"
}
```

保存返回的 `execution_id`。调用 `tui_get_result` 读取当前回执。

```json
{"session_id": "<session_id>", "execution_id": "<execution_id>", "wait_ms": 0}
```

查询或绘制尚未完成时，增加 `after_seq` 字段，填入最近一次 `seq` 的数值，省略 `wait_ms` 等待变化。
不带 `after_seq` 按 `execution_id` 读取未完成的执行时，同样会等到下一次变化；按 `request_key`
读取且不带 `after_seq` 时立即返回回执。
在同一连接上用最新序号继续跟进。状态为 `succeeded` 后，将 `summary` 中的 `brokers`、
`instances`、`missing_stats` 与窗口核对。统计缺失的实例仍计入总数。窄屏下若显示命令树，
在树中按 **r** 查看结果。`rendered_seq == result_seq > 0` 表示终端已绘制对应的 `view`，
无法据此确认用户已阅读。首次试用到这里即可[关闭会话](#停止查询或关闭会话)。

## 核对单个 Topic

使用环境中已有的 Topic 调用 `tui_execute`，每条命令使用不同的请求键。

```json
{
  "session_id": "<session_id>",
  "command": "topic.route",
  "params": {"topic": "OrderCreated"},
  "request_key": "topic-route-1"
}
```

```json
{
  "session_id": "<session_id>",
  "command": "topic.cluster",
  "params": {"topic": "OrderCreated"},
  "request_key": "topic-cluster-1"
}
```

唯一参数 `topic` 对应 CLI 的 `topicRoute`、`topicClusterList` 的 `-t` / `--topic`。
去除首尾空白后，名称长度为 1–127 个字符，只允许 ASCII 字母、数字和 `_-%|`。
不接受控制字符和通配符。配对环境已指定 NameServer，不能传入 `-n` 或 CLI 的显示选项
`-l` / `--listFormat`。

窗口先根据拓扑核验完整路由，再从共享 NameServer 的结果中选出配对集群。
`topic.route` 的 `summary` 只含 `brokers`、`read_queues` 和 `write_queues`，
各 Broker 的权限值在窗口中显示。`topic.cluster` 只返回 `clusters`，成功时为 1。
两条命令的回执都不含名称和地址。Topic 不存在时查询失败且没有摘要。
路由仅属于其他集群、拓扑不一致或存在静态映射时返回 `OUT_OF_SCOPE`。

## 核对单个消费组的积压

再次调用 `tui_execute`，将示例中的消费组和 Topic 换成该环境已有的名称。

```json
{
  "session_id": "<session_id>",
  "command": "consumer.progress",
  "params": {"consumer_group": "order-service", "topic_name": "OrderCreated"},
  "request_key": "lag-1"
}
```

消费组必填。省略 `topic_name` 可查询该组的各个 Topic。名称去除首尾空白后须符合 RocketMQ 的命名规则，
长度为 1 到 128 个 UTF-8 字节，不允许控制字符或通配符。窗口拒绝 `cluster` 和 `show_client_ip`，
只向重试路由中已核验的主节点发请求。根据可用空间和用户选择，实际视图为 `queue_lag` 或 `table`。

`summary.queue_count` 按 Topic、Broker 和队列 ID 组合计数。`diff_total` 和 `max_diff` 是精确的十进制字符串。
`max_diff_queue` 用 `topic`、`broker_name` 和 `queue_id` 标识首个达到最大值的队列。
实测零积压返回 `"0"`。任一队列缺测时保留原始行，三个汇总字段都返回 `null`。
没有返回行时还会将 `no_rows` 设为 `true`。

## 运行诊断

每个示例各调用一次 `tui_execute`。三条命令直接读取配对环境，无需逐次批准。调用方不能切换目标或保存文件。

```json
{
  "session_id": "<session_id>",
  "command": "doctor",
  "params": {},
  "request_key": "doctor-1"
}
```

```json
{
  "session_id": "<session_id>",
  "command": "diagnose.lag",
  "params": {
    "group": "order-service",
    "topic": "OrderCreated",
    "interval_seconds": 5
  },
  "request_key": "diagnose-1"
}
```

```json
{
  "session_id": "<session_id>",
  "command": "watch.lag",
  "params": {
    "group": "order-service",
    "topic": "OrderCreated",
    "interval_seconds": 5,
    "rounds": 3
  },
  "request_key": "watch-1"
}
```

`doctor` 核对身份、路由和主节点读取结果，不测试写权限。`diagnose.lag` 对比两次采样。
`watch.lag` 支持 2–12 轮，默认 6 轮。两条积压命令都要求一个消费组和一个业务 Topic，
名称均为 1–127 个 ASCII 字母、数字或 `._-%`，不接受重试 Topic 和死信 Topic。
间隔为 1–60 整秒，默认 10 秒。观察计划必须满足 `(rounds - 1) * interval_seconds + 8 <= 600`。

若等待提前结束，用同一执行编号调用 `tui_get_result`。执行成功时，`summary.status` 仍可能为
`partial` 或 `snapshot_only`。积压值和有符号差值使用十进制字符串。实测为零时返回 `"0"`，
缺测时返回 `null`。诊断可能只得到已观测小计 `observed_lag`，总积压 `total_lag` 仍然未知。
观察摘要列出缺测轮数，证据足够时给出整个窗口的趋势。详细证据保留在窗口表格中。

### 预览位点回退或检查消息

```json
{
  "session_id": "<session_id>",
  "command": "plan.offset",
  "params": {
    "group": "order-service",
    "topic": "OrderCreated",
    "rewind_to": "2026-01-02T03:04:05.123Z"
  },
  "request_key": "plan-1"
}
```

```json
{
  "session_id": "<session_id>",
  "command": "inspect.message",
  "params": {
    "topic": "OrderCreated",
    "key": "order-42",
    "group": "order-service",
    "since_seconds": 1800
  },
  "request_key": "inspect-1"
}
```

回退时间使用含时区的 RFC 3339 格式，精度最高为毫秒。摘要返回 `eligible`、队列数、
十进制字符串或 `null` 形式的 `impact_offsets`，以及值为零的 `remote_writes`。
只有窗口用户能在符合条件的结果区按 **Shift+P** 转填重置表单，执行时仍需单独确认。

`key`、`unique_id` 和 `physical_id` 必须且只能提供一项。消费组可选。
`since_seconds` 默认为 1800，范围为 1–86400。多条匹配时由用户在 TUI 用 **↑/↓** 移动，
按 **Enter** 选择或 **Esc** 取消。等待期间可通过 `tui_get_result` 轮询。
按 **Esc** 时摘要中的诊断状态为 `cancelled`，使用 `tui_cancel` 则会取消整个执行。
选择时间计入 60 秒任务预算。调用方可获得候选数、已选序号（从 1 起）、进度、轨迹和截断标记。
进度缺测时保留 `null`，提交位点不能证明业务处理成功。两条命令均不接受保存路径、候选选择、
重置或投递选项。摘要不含消息标识、正文和客户端地址。

## 监控消费积压

按默认参数采集 3 轮时，使用以下参数调用 `tui_execute`。

```json
{
  "session_id": "<session_id>",
  "command": "consumer.start_monitoring",
  "params": {"round_count": 3, "round_interval_millis": 5000, "max_events": 128},
  "request_key": "monitor-1"
}
```

`params` 中每个字段均可省略。轮数允许 1–10，轮间等待 1000–60000 毫秒，累计等待最多 120 秒，
保留 1–256 个事件。每轮都会重新核对配置中的主节点，达到保留上限后仍采集全部消费组的积压。

请求受理后立即返回 `awaiting_approval`。在选中的窗口按 **F6** 查看扫描详情，停止输入半秒后按
**F7** 立即开始，或按 **F9** 拒绝。待批准请求 5 分钟后过期。执行时限从批准开始，包含 RPC 耗时：取 120 秒与“累计等待 + 60 秒”中的较大值，最长 180 秒。
使用同一个 `execution_id` 调用 `tui_get_result`，将上次的 `seq` 填入 `after_seq` 等待进度。
中间轮次可能合并。最终 `summary` 返回 `rounds_completed`、`error_count` 和 `truncated`，
不包含消费组名称或原始事件。实际视图为 `lag_history` 或 `table`。

## 提议变更 Topic

默认配对权限为 `query_only`。如需允许提议，请按 **F6** 打开配对面板，核对窗口和短码，
按 **p** 切换到提议权限，再按 **F7** 批准。再次调用 `tui_connect`，核对 `permission` 为
`propose_change`。用 `tui_list_commands` 确认 `topic.update` 对应 `tui_propose_change`。
只有操作员能执行变更，MCP 没有确认或执行变更的工具。

调用 `tui_propose_change` 时使用新请求键并提供不超过 512 个字符的单行理由。
将示例中的 `EastTestCluster` 换成环境的预期集群名。
指定单个 Broker 时用 `"target_type": "broker"` 并填写逻辑名称，禁止传地址。

```json
{
  "session_id": "<session_id>",
  "request_key": "topic-review-1",
  "command": "topic.update",
  "params": {
    "topic": "OrderCreated",
    "target_type": "cluster",
    "target": "EastTestCluster",
    "write_queue_nums": 12
  },
  "reason": "Increase write capacity for the next load test"
}
```

Topic 名称为 1–127 个 ASCII 字母、数字或 `_-%|`。
可选变更字段有 `read_queue_nums`、`write_queue_nums`（1–128）、`perm`（2–7）、`order`（布尔值）
和 `message_type`（`normal`、`fifo`、`delay`、`transaction` 或 `unspecified`）。
省略不需要修改的字段会保留每个 Broker 原有的值。请勿传入凭据、路径、`unit` 或 `has_unit_sub`。

新提议返回 `proposed`、`execution_id` 和缺失的目标字段名 `user_fields`。适配器只发送一次。
同时最多有 3 条待处理提议，每条 10 分钟后过期。TUI 在状态栏提示，不打断输入。

1. 按 **F12** 查看环境、理由和全部参数。按 **F6** 切换提议，按 **F9** 拒绝，用 **Tab** 和 **Enter** 编辑。
2. 按 **F5** 预检，用 **PgUp/PgDn** 滚动，逐个核对 Broker 的现值和目标值。编辑后需重新预检。
   新建 Topic 时要核对完整配置。
3. 确定要执行时，按 **F7**，输入完整 Topic 名并按 **Enter** 确认。执行由操作员控制。
   `tui_cancel` 只能撤回待处理的提议。

用同一执行编号调用 `tui_get_result`。未执行的提议可能以 `rejected`、`withdrawn` 或 `expired` 结束。
执行后核对 `executed_by`、`params_changed`、`final_params`、`targets` 各行以及可能单列的
`nameserver_order` 结果。`partial` 表示部分写入成功，`conflict` 表示预检后状态发生变化。
若状态为 `unknown` 或写入时连接中断，请先查询现状，禁止自动重发。

## 试用其他命令的变更提议

默认提议权限只覆盖 `topic.update`。要在隔离环境试用其他操作员命令，请使用已启用
`agent-control` 特性的 TUI，在启动窗口时显式打开试用开关，并按上文的步骤在配对时授予提议权限。

```sh
./target/debug/rocketmq-admin-tui --context east-test --agent-session demo --agent-proposal-trial
```

试用包含 18 条高危命令：`topic.delete`、`static_topic.remap`、
`consumer.delete_subscription_group`、`offset.reset_by_time`、`offset.reset_by_time_old`、
`offset.skip_accumulated`、`namesrv.kv.delete`、`namesrv.write_perm.wipe`、
`auth.user.delete`、`auth.acl.delete`、`broker.clean_expired_cq`、
`broker.delete_expired_commit_log`、`broker.clean_unused_topic`、
`broker.reset_master_flush_offset`、`broker.cold_data_flow_ctr_remove`、
`broker.switch_timer_engine`、`controller.elect_master`、`controller.metadata.clean`。
`tui_list_commands` 不会标出它们。每条仍须由操作员在窗口中审阅、补全并确认，窗口会显示 **DANGER** 标识。

先用 `tui_list_commands` 核对已配对窗口开放的命令，再查询具体命令的 `params_schema`。
例如，若窗口开放了 `auth.user.create`，可用以下参数调用 `tui_propose_change`。

```json
{
  "session_id": "<session_id>",
  "request_key": "user-review-1",
  "command": "auth.user.create",
  "params": {
    "broker_name": "broker-a",
    "username": "billing-reader",
    "user_type": "NORMAL"
  },
  "reason": "请核对账单读取服务的测试账号"
}
```

回执的 `user_fields` 会列出 `password`。操作员必须在窗口中填写密码才能执行。
适配器会拒绝在 `params` 中提交的密码。路径、消息体及消息标识、连接地址和配置值也留在窗口中填写。
理由和请求键不得包含这些信息。Broker 一律填写逻辑名称，`from_broker` 和 `to_broker` 也一样。
重置刷盘位点所需的从节点地址由操作员在本地填写。

按 **F12** 核对所有目标、默认值和本地输入。批量操作要逐项检查，特别注意无前后对比或可能覆盖现有配置的提示。
只有操作员才能完成预检，并输入窗口提示的目标名称或环境别名进行确认。用原执行编号调用
`tui_get_result` 查看结果。新增命令的回执用 `proposal_command` 标明 `final_params` 中的公开参数
属于哪条命令。本地填写的非公开参数只在 `user_fields` 中返回字段名。
同一 Broker 上部分项目生效、其余失败或冲突时，该 Broker 的结果可为 `partial`。

回执最多列出 64 个 Broker。删除 Topic 时可能另有 `nameserver` 行，导出文件时可能另有 `local` 行，需分别核对。

`order_conf`、`broker_controller_ids`、`config_types` 各项之间用英文分号分隔，其他公开列表用英文逗号分隔。
分隔符两侧不要加空格。试用时每个列表最多 64 个互不重复的项目，每个字符串参数最多 4,096 字节，公开字段名与值合计
最多 8,192 字节。操作员编辑公开参数时也适用以下上限。

| 字段 | 上限 |
| --- | ---: |
| `amount`、`count` | 64 条消息 |
| `size`、`message_size` | 4,096 字节 |
| `max_events`、`message_number` | 128 |
| `queue_num`、`retry_queue_nums`、`pop_share_queue_num` | 128 |
| `timeout_millis` | 60,000 毫秒 |

## 切换当前可见的结果

在产生结果的连接上调用 `tui_set_view`，使用回执中的执行编号。`view` 只接受 `chart` 或 `table`。

```json
{
  "session_id": "<session_id>",
  "execution_id": "<execution_id>",
  "view": "chart"
}
```

返回回执中的 `view` 表示实际绘制的视图，可能为 `broker_map`、`queue_lag`、`lag_history` 或 `table`。
空间或数据不足时，请求图表会回退到表格。切换视图不会重新查询集群。结果隐藏、已被替换或已清除时，
窗口返回 `NOT_ALLOWED`，请等待用户自行显示结果。面板打开时返回 `USER_BUSY`。

## 停止查询或关闭会话

用本连接上待批准或正在执行的查询 ID 调用 `tui_cancel`。仅取消 MCP 等待时查询仍会继续。
即使本机已取消，Broker 也可能已经收到读取请求。

```json
{"session_id": "<session_id>", "execution_id": "<execution_id>"}
```

结果可见且弹层已关闭时，按 **F10** 返回上一次人工结果，停止正在执行的 Agent 查询并暂停受理新查询。
按 **F4** 重新允许新查询。

完全停止共享时请完成[人工回退检查](../../rocketmq-tools/rocketmq-admin/rocketmq-admin-tui/README-zh_cn.md#停止共享)。
按 **F8** 撤销授权，窗口仍在监听。关闭弹层，按 **Ctrl+Q** 退出该 TUI。再次调用 `tui_list_sessions`
确认旧 ID 已消失。移除宿主中的配置并停掉适配器。保留原环境，去掉 `--agent-session` 重启 TUI，
人工执行一次 Cluster List。新连接需重新配对，无法读取旧连接的回执。

## 查询流程

只有 `tui_connect`、`tui_execute`、`tui_get_result` 接受 `wait_ms`，默认等待 10,000 毫秒，
最大 20,000 毫秒。设为 0 跳过重试和轮询。只有 `tui_execute` 会在等待时限内自动重试
`BUSY` 和 `USER_BUSY`，受理后只按执行编号轮询。等待到期而执行尚未结束时保留最近一次回执。

请求键由 1 至 64 个 ASCII 字母、数字、下划线或连字符组成。每个连接最多受理 256 个不同的键。
最多保留 16 条已结束的执行回执，每条最多保留 10 分钟。回执过期后键仍占用配额。

文本 JSON 与 `structuredContent` 一致。工具调用失败时返回 `isError` 和稳定错误码。
成功读取回执时，执行本身的 `status` 仍可能为 `failed`。

## 排错

| 现象 | 处理方法 |
| --- | --- |
| 列表为空或 `VERSION_MISMATCH` | 检查 **Agent listening**、系统账户和本地通信环境。用同一版本源码构建两个程序。 |
| `NOT_PAIRED` 或 `SESSION_GONE` | 重新发现当前 ID，在同一个适配器进程中重新配对。检查授权是否已撤销、空闲满 30 分钟或批准满 4 小时。 |
| `USER_BUSY` 或 `BUSY` | 关闭弹层，若已暂停则按 **F4**，停止键入 3 秒，等待当前任务结束。检查是否有其他客户端占用窗口。 |
| `OUT_OF_SCOPE` 或 `CONTEXT_CHANGED` | 停止操作，核对所选环境、集群和主节点公布的地址后再重启。 |
| `KEY_CONFLICT` 或 `ADMISSION_UNKNOWN` | 在原连接上用原 `request_key` 调用 `tui_get_result`，省略 `execution_id`。不要更改原参数，受理状态不明时不要换键重发。 |
| `BACKPRESSURE` 或 `RATE_LIMITED` | 降低调用频率，若有 `retry_after_ms` 则按提示等待。已用完 256 个键时新建连接并重新配对。 |
| `RESULT_EXPIRED` | 原回执已不可用。只有需要重新测量时才发起新查询。 |
