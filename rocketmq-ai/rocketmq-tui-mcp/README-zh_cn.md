# RocketMQ Admin TUI MCP 适配器

[English](README.md)

MCP 宿主以与 [Admin TUI](../../rocketmq-tools/rocketmq-admin/rocketmq-admin-tui) 相同的系统账户启动
`rocketmq-tui-mcp --stdio`。适配器通过标准输入输出使用 MCP 2025-11-25，通过本地命名管道或 Unix 套接字连接选中的窗口。
集群连接、授权、命令列表和执行结果均由窗口管理。

## 启动会话

在仓库根目录构建独立适配器，使用已配置的环境启动 TUI。将 `east-test` 替换为你的环境名，窗口别名不要包含敏感信息。

```sh
cargo build --locked --manifest-path rocketmq-ai/rocketmq-tui-mcp/Cargo.toml
cargo run --locked -p rocketmq-admin-tui --features agent-control,tls -- --context east-test --agent-session demo
```

在 MCP 宿主中填写可执行文件的绝对路径。按实际构建目录调整路径，在 Windows 上添加 `.exe` 后缀。多次调用需保持同一个进程。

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

1. 用 `{}` 调用 `tui_list_sessions`，按 `session_id` 选择窗口。别名可以重复。
2. 用该 ID 调用 `tui_connect`，首次返回核对短码。在选中窗口按 **F6**，检查短码、环境和只读查询权限后按 **F7** 批准。
   再次调用 `tui_connect` 确认配对状态。按 **F8** 拒绝请求或撤销授权。
3. 用同一 ID 调用 `tui_list_commands`，可指定 `command` 获取参数 Schema。当前开放基础模式的 `cluster.list`、
   单组查询 `consumer.progress` 和全域监控 `consumer.start_monitoring`。只有监控返回 `needs_approval: true`。

调用 `tui_execute` 时填入选中的实例 ID，每次新查询使用一个新键。`cluster.list` 的空参数使用配对环境的预期集群。
指定其他 `cluster_name` 返回 `OUT_OF_SCOPE`，传入 `more_stats` 返回 `INVALID_ARGUMENT`。
通过 `tui_execute` 提交 `topic.delete` 等未开放的命令会返回 `NOT_ALLOWED`。

```json
{
  "session_id": "<选中的 session_id>",
  "command": "cluster.list",
  "params": {},
  "request_key": "topology-1"
}
```

结果的 `summary` 包含 `brokers`、`instances` 和 `missing_stats`。统计缺失的实例仍计入总数。
窄屏下查询完成时，用户可能仍在查看命令树。可用执行编号和最新的 `seq` 作为 `after_seq` 调用
`tui_get_result` 等待绘制。达到 `rendered_seq == result_seq > 0` 表示终端收到对应 `view` 的画面，无法据此确认用户已阅读。

## 核对单个消费组的积压

```json
{
  "session_id": "<selected session_id>",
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

## 监控消费积压

按默认参数采集 3 轮时，使用以下参数调用 `tui_execute`。

```json
{
  "session_id": "<selected session_id>",
  "command": "consumer.start_monitoring",
  "params": {"round_count": 3, "round_interval_millis": 5000, "max_events": 128},
  "request_key": "monitor-1"
}
```

`params` 中每个字段均可省略。轮数允许 1–10，轮间等待 1000–60000 毫秒，累计等待最多 120 秒，
保留 1–256 个事件。每轮都会重新核对配置中的主节点，达到保留上限后仍采集全部消费组的积压。

请求受理后立即返回 `awaiting_approval`。在选中的窗口按 **F6** 查看扫描详情，停止输入半秒后按
**F7** 立即开始，或按 **F9** 拒绝。待批准请求 5 分钟后过期。120 秒的执行时限从批准开始，包含 RPC 耗时。
使用同一个 `execution_id` 调用 `tui_get_result`，将上次的 `seq` 填入 `after_seq` 等待进度。
中间轮次可能合并。最终 `summary` 返回 `rounds_completed`、`error_count` 和 `truncated`，
不包含消费组名称或原始事件。实际视图为 `lag_history` 或 `table`。

## 切换当前可见的结果

在产生结果的连接上调用 `tui_set_view`，使用回执中的执行编号。`view` 只接受 `chart` 或 `table`。

```json
{
  "session_id": "<selected session_id>",
  "execution_id": "e_1",
  "view": "chart"
}
```

返回回执中的 `view` 表示实际绘制的视图，可能为 `broker_map`、`queue_lag`、`lag_history` 或 `table`。
空间或数据不足时，请求图表会回退到表格。切换视图不会重新查询集群。结果隐藏、已被替换或已清除时，
窗口返回 `NOT_ALLOWED`，请等待用户自行显示结果。面板打开时返回 `USER_BUSY`。

用户按 **F10** 恢复上一次人工结果并暂停新查询，按 **F4** 允许新查询。正在运行的监控会被取消。
按 **F8** 断开客户端。新连接需要重新配对，不能访问旧连接的回执。

## 查询流程

| 工具 | 用法 |
| --- | --- |
| `tui_execute` | 使用 `session_id`、`command`、`params` 和唯一的 `request_key` 提交窗口已开放的只读查询。 |
| `tui_get_result` | 在同一连接内按 `execution_id` 或 `request_key` 二选一查询回执。可传 `after_seq` 等待状态变化，包括稍后到达的绘制确认。 |
| `tui_cancel` | 按 `execution_id` 显式停止本连接的查询。取消 MCP 请求只结束本次等待。 |
| `tui_set_view` | 使用 `session_id`、`execution_id` 和 `view` 切换本连接当前可见的结果。 |

支持 `wait_ms` 的工具默认等待 10,000 毫秒，最大 20,000 毫秒。设为 0 只取首次回执，跳过重试和轮询。
查询在遇到 `BUSY`、`USER_BUSY` 后的重试与结果轮询共用一次等待预算。受理后仅按执行编号轮询。
等待到期时保留最近一次回执。收到 `ADMISSION_UNKNOWN` 时应在同一连接上按原键查询，切勿换键重发。

文本 JSON 与 `structuredContent` 一致。工具调用失败时返回 `isError` 和稳定错误码。
成功读取失败的执行时，查询本身成功，状态为 `failed`。重启窗口或关闭适配器后授权失效，需要重新发现并配对。
