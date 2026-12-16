# RocketMQ Admin TUI MCP adapter

[简体中文](README-zh_cn.md)

An MCP host starts `rocketmq-tui-mcp --stdio` under the same OS account as the
[Admin TUI](../../rocketmq-tools/rocketmq-admin/rocketmq-admin-tui). The adapter speaks
MCP 2025-11-25 on stdin and stdout. It uses a local named pipe or Unix socket to reach the
selected window. The window owns the cluster connection, permissions, command list and results.

## Start a session

From the repository root, build the standalone adapter and open a TUI with a configured context.
Replace `east-test` with your context. Use a non-sensitive display alias.

```sh
cargo build --locked --manifest-path rocketmq-ai/rocketmq-tui-mcp/Cargo.toml
cargo run --locked -p rocketmq-admin-tui --features agent-control,tls -- --context east-test --agent-session demo
```

Configure your MCP host with the executable's absolute path. Adjust the path for the build
directory and add `.exe` on Windows. Keep the process alive across calls.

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

1. Call `tui_list_sessions` with `{}`. Choose the exact `session_id`. Aliases may repeat.
2. Call `tui_connect` with that ID. The first response shows a comparison code. In the selected
   window press **F6**, check the code, context and query-only permission, then press **F7** to
   approve. Call `tui_connect` again for the paired status. **F8** rejects or revokes access.
3. Call `tui_list_commands` with the same ID. Specify `command` to request its parameter schema.
   The window offers `cluster.list` in base mode, `consumer.progress` for a single group and
   `consumer.start_monitoring` for a cluster scan. Only the scan has `needs_approval: true`.

Call `tui_execute` with the selected ID and a new key for each distinct query. For `cluster.list`, empty parameters
select the paired cluster. A different `cluster_name` returns `OUT_OF_SCOPE` and `more_stats` returns
`INVALID_ARGUMENT`. Submitting a command such as `topic.delete` through `tui_execute` returns `NOT_ALLOWED`.

```json
{
  "session_id": "<selected session_id>",
  "command": "cluster.list",
  "params": {},
  "request_key": "topology-1"
}
```

The result's `summary` contains `brokers`, `instances` and `missing_stats`. An instance with
unavailable runtime statistics still counts. On a narrow terminal the operator may be looking
at the command tree when the query completes. Use `tui_get_result` with the execution ID and
`after_seq` set to the latest `seq` to follow the draw. When `rendered_seq == result_seq > 0`,
the terminal has received the result in the reported `view`. This does not confirm a human read it.

## Check one consumer group's lag

```json
{
  "session_id": "<selected session_id>",
  "command": "consumer.progress",
  "params": {"consumer_group": "order-service", "topic_name": "OrderCreated"},
  "request_key": "lag-1"
}
```

The group is required. Omit `topic_name` to include the group's topics. Names are trimmed
and must be valid RocketMQ names of 1 to 128 UTF-8 bytes without control characters or wildcards.
The window rejects `cluster` and `show_client_ip`. Only verified masters on the retry route receive
requests. The local view is `queue_lag` or `table`, depending on the available space and operator choice.

`summary.queue_count` counts distinct (topic, broker, queue ID) rows. `diff_total` and `max_diff`
are exact decimal strings. `max_diff_queue` identifies the first maximum by `topic`, `broker_name`
and `queue_id`. Measured zero is `"0"`. If any lag is unavailable, the rows remain visible and
all three aggregate fields are `null`. An empty result also sets `no_rows` to `true`.

## Monitor consumer lag

For three rounds with the default settings, call `tui_execute` with these arguments.

```json
{
  "session_id": "<selected session_id>",
  "command": "consumer.start_monitoring",
  "params": {"round_count": 3, "round_interval_millis": 5000, "max_events": 128},
  "request_key": "monitor-1"
}
```

Each field in `params` is optional. Choose 1–10 rounds, 1000–60000 ms between rounds
and 1–256 retained events. Combined waits may total at most 120 seconds. Every round
rechecks the configured masters and scans all groups for lag even after history fills.

Admission returns `awaiting_approval` immediately. In the selected TUI press **F6**,
review the scan and pause typing for half a second. **F7** starts it immediately.
**F9** rejects it. The request expires after five minutes. The 120-second execution
deadline includes RPC time and starts at approval. Follow the same `execution_id`
with `tui_get_result` and the last `seq` as `after_seq`. Intermediate rounds may be
combined. The final `summary` reports `rounds_completed`, `error_count` and `truncated`
without group names or raw events. The displayed view is `lag_history` or `table`.

## Switch the visible result

Call `tui_set_view` on the connection that produced the result. Use the execution ID
from the receipt. The only accepted preferences are `chart` and `table`.

```json
{
  "session_id": "<selected session_id>",
  "execution_id": "e_1",
  "view": "chart"
}
```

Read the actual `view` in the returned execution receipt. The window can draw
`broker_map`, `queue_lag`, `lag_history` or `table`. A chart request falls back to
the table when space or data is limited. Switching does not run another query.
A hidden, replaced or cleared result returns `NOT_ALLOWED`. Wait for the operator to
show the pane before trying again. An open panel returns `USER_BUSY`.

**F10** restores the operator's previous result and pauses new queries until the
operator presses **F4**. An active scan is cancelled. **F8** disconnects the
client. Pair again to start a new session without access to the old receipts.

## Query lifecycle

| Tool | When to use it |
| --- | --- |
| `tui_execute` | Submit a listed read-only command with `session_id`, `command`, `params` and a unique `request_key`. |
| `tui_get_result` | Look up a receipt on this connection using either `execution_id` or `request_key`. Add `after_seq` to wait for a change, including a later draw acknowledgement. |
| `tui_cancel` | Explicitly stop this connection's query by `execution_id`. Cancelling an MCP request ends only that wait. |
| `tui_set_view` | Change this connection's visible result using `session_id`, `execution_id` and `view`. |

For tools that accept `wait_ms`, the default is 10,000 ms and the maximum is 20,000 ms.
Zero requests an immediate receipt without retries or polling. A query shares one budget
across `BUSY` and `USER_BUSY` retries and result polling. Once accepted, only the execution
ID is polled. If the budget runs out, keep the last receipt. On `ADMISSION_UNKNOWN`, look up
the original key on the same connection. Never resubmit under a different key.

Text JSON mirrors `structuredContent`. A failed tool call sets `isError` and carries a stable
code. Reading a failed execution is a successful lookup with `status: "failed"`. Restarting
a window or closing the adapter ends its authorization. Discover and pair again.
