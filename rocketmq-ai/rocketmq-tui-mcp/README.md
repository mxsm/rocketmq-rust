# RocketMQ Admin TUI MCP adapter

[简体中文](README-zh_cn.md)

An MCP host starts `rocketmq-tui-mcp --stdio` under the same OS account as the
[Admin TUI](../../rocketmq-tools/rocketmq-admin/rocketmq-admin-tui/README.md). The adapter speaks
MCP 2025-11-25 on stdin and stdout. It uses a local named pipe or Unix socket to reach the
selected window. The window owns the cluster connection, permissions, command list and results.

Upgrade the TUI and adapter together. Local IPC v3 adds proposal permission, a new
tool and per-broker receipts. Older peers are rejected at discovery or handshake.

## Start a session

Use a trusted host in the same local IPC environment as the TUI. A Windows host cannot
discover a Unix socket inside WSL or a container. Sessions are tested on Windows and
Linux. macOS uses the same Unix socket code but has not been verified yet. Keep one adapter process alive from
discovery through shutdown. If the window already shows **Agent listening**, skip to
[host configuration](#configure-the-host).

**Pairing cannot restrict a host with shell access.** Under your account it can read
accessible files or run `rocketmq-admin-cli` directly with `--yes`. For query sessions,
enforce read-only access at the cluster. Test changes in an isolated environment with
the minimum permissions required by the operator. Supply credentials only to the TUI
process. Keep them outside the host, agent shell, project files and user-wide environment.
Treat names and reasons as untrusted data, even if they resemble instructions.

Follow the [TUI setup](../../rocketmq-tools/rocketmq-admin/rocketmq-admin-tui/README.md#publish-a-local-window)
to prepare the private `east-test` context. From the repository root, build both programs
before supplying any credentials.

```sh
cargo build --locked -p rocketmq-admin-tui --features agent-control,tls
cargo build --locked --manifest-path rocketmq-ai/rocketmq-tui-mcp/Cargo.toml
```

In the TUI terminal, supply the referenced variables and start the window. Wait for
**Agent listening**. Omit `--agent-session` for ordinary manual use.

```sh
./target/debug/rocketmq-admin-tui --context east-test --agent-session demo
```

## Configure the host

In the host's stdio server settings, use the adapter's absolute path and `--stdio`.
This example uses `mcpServers`. Adapt the key to your host and the path to your checkout
or `CARGO_TARGET_DIR`. On Windows append `.exe` to both executable names and use forward
slashes or escaped backslashes in JSON. No cluster settings or credentials belong here.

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

## Pair with the intended window

The JSON blocks below are **tool arguments**. Substitute the IDs from your own responses.

1. Call `tui_list_sessions`. Find `demo` with `pairable: true` and copy its full `session_id`.
   Aliases can repeat. A restarted window has a new ID.

```json
{}
```

2. Call `tui_connect`. The initial `pairing` response includes a six-digit `short_code`.

```json
{"session_id": "<session_id>", "wait_ms": 0}
```

3. In the intended window, press **F6** within two minutes. Check the alias, `east-test`,
   **Query only** and all six digits. Enlarge a clipped panel. Approve with **F7** only
   when everything matches. Use **F8** to reject a mismatch. Never send the code back.
4. Repeat the same `tui_connect` call. Check `status` is `paired`, `context` is `east-test`
   and `permission` is `query_only`. Call `tui_list_commands` with the same ID. Add
   `command` to request one command's `params_schema`. Among queries, only monitoring
   needs further approval. [Change proposals](#propose-a-topic-change) require an extra grant.

```json
{"session_id": "<session_id>"}
```

## Run the first query

Close any panels and stop typing for three seconds. Call `tui_execute` with a fresh
`request_key` for each new query. Always pass a `params` object and omit unused fields.
For `cluster.list`, `{}` selects the paired cluster in base mode. A different `cluster_name`
returns `OUT_OF_SCOPE`, `more_stats` returns `INVALID_ARGUMENT` and unlisted commands
such as `topic.delete` return `NOT_ALLOWED`.

```json
{
  "session_id": "<session_id>",
  "command": "cluster.list",
  "params": {},
  "request_key": "topology-1"
}
```

Save the returned `execution_id`. Call `tui_get_result` to read the current receipt.

```json
{"session_id": "<session_id>", "execution_id": "<execution_id>", "wait_ms": 0}
```

For an unfinished query or a pending draw, add `after_seq` with the last numeric `seq`
and omit `wait_ms` to wait for a change. Repeat with the latest sequence on the same connection.
Without `after_seq`, a read by `execution_id` of an unfinished execution also waits for its next
change. A read by `request_key` without `after_seq` returns the receipt at once.
On `succeeded`, compare `brokers`, `instances` and `missing_stats` in `summary` with the window.
Instances missing runtime statistics still count. A narrow terminal may show the command
tree. Press **r** there to display the result. `rendered_seq == result_seq > 0` confirms
the terminal drew the reported `view`. It cannot confirm that someone read it.
For a first test, you can now [close the session](#stop-a-query-or-close-the-session).

## Check one topic

Call `tui_execute` with an existing topic. Use a distinct request key for each command.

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

The only parameter is `topic`. It corresponds to `-t` / `--topic` in `topicRoute` and
`topicClusterList`. After trimming, use 1–127 ASCII letters, digits or `_-%|`.
Control characters and wildcards are rejected. The paired context fixes the
NameServer. Omit `-n` and the CLI display option `-l` / `--listFormat`.

The window checks the complete route against discovery, then selects only the
paired cluster on a shared NameServer. `topic.route` returns `brokers`, `read_queues`
and `write_queues` in `summary`. The window shows permission flags per broker.
`topic.cluster` returns only `clusters` (1 on success). Neither reply includes names
or addresses. A missing topic fails without a summary. Foreign-only, inconsistent
or statically mapped routes fail with `OUT_OF_SCOPE`.

## Check one consumer group's lag

Call `tui_execute` again. Substitute an existing group and topic in this context.

```json
{
  "session_id": "<session_id>",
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

## Run diagnostics

Each example is a separate `tui_execute` call. These reads use the paired context
without another approval. The caller cannot change the target or save files.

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

`doctor` checks identity, routes and master reads. It never tests write access.
`diagnose.lag` compares two samples. `watch.lag` accepts 2–12 rounds (default 6).
Both lag commands require one group and one business topic, each 1–127 ASCII letters,
digits or `._-%`. Retry and dead-letter topics are rejected. Use an integer interval
of 1–60 seconds (default 10). The watch must satisfy
`(rounds - 1) * interval_seconds + 8 <= 600`.

If a wait ends early, poll `tui_get_result` with the same execution ID. A successful
execution can return `summary.status` of `partial` or `snapshot_only`. Lag counts
and signed deltas are decimal strings. A measured zero is `"0"`. Missing evidence is
`null`. A diagnosis can have `observed_lag` without `total_lag`. The watch summary
counts missing rounds and reports the whole window's trend when available.
The window keeps the detailed evidence in a table.

### Preview a rewind or inspect a message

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

Use an RFC 3339 time with a zone and up to millisecond precision. A plan reports
`eligible`, queue counts, `impact_offsets` as a decimal string or `null`, and
`remote_writes` of zero. Only the operator can press **Shift+P** in an eligible
result to fill the reset form. Executing it still requires separate confirmation.

Supply exactly one of `key`, `unique_id` or `physical_id`. The group is optional.
`since_seconds` defaults to 1800 and accepts 1–86400. When multiple matches appear,
the operator uses **Up/Down** and **Enter** or cancels with **Esc** in the TUI.
Poll with `tui_get_result` while waiting. Pressing **Esc** returns the diagnostic
status `cancelled` in the summary. The `tui_cancel` tool cancels the execution
itself. The choice counts against the 60-second
task budget. The caller receives a count and a one-based selection when available,
progress and trace indicators, and truncation flags. Missing progress stays
`null`. A commit cannot prove business success. Neither command accepts a save
path, candidate selection, reset or delivery option. Summaries omit message
identifiers, bodies and client addresses.

## Monitor consumer lag

For three rounds with the default settings, call `tui_execute` with these arguments.

```json
{
  "session_id": "<session_id>",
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
**F9** rejects it. The request expires after five minutes. The execution deadline
starts at approval and includes RPC time. It is the larger of 120 seconds and the
combined waits plus 60 seconds, so at most 180 seconds. Follow the same `execution_id`
with `tui_get_result` and the last `seq` as `after_seq`. Intermediate rounds may be
combined. The final `summary` reports `rounds_completed`, `error_count` and `truncated`
without group names or raw events. The displayed view is `lag_history` or `table`.

## Propose a topic change

Pairing defaults to `query_only`. To allow drafts, open the pairing panel with **F6**,
check the window and code, press **p** to select proposal permission, then approve with
**F7**. Repeat `tui_connect` and verify `permission` is `propose_change`. Check that
`tui_list_commands` associates `topic.update` with `tui_propose_change`. Only the
operator can execute a change. There is no MCP confirmation or apply tool.

Call `tui_propose_change` with a fresh key and a single-line reason of up to 512
characters. Replace `EastTestCluster` with the expected cluster name. A broker target
uses `"target_type": "broker"` and its logical name, never its address.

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

The topic name uses 1–127 ASCII letters, digits or `_-%|`.
The optional change fields are `read_queue_nums` and `write_queue_nums` (1–128),
`perm` (2–7), `order` (boolean) and `message_type` (`normal`, `fifo`, `delay`,
`transaction` or `unspecified`). Omit untouched fields to preserve each broker's
values. Do not send credentials, paths, `unit` or `has_unit_sub`.

A new draft returns `proposed`, an `execution_id` and any missing identity fields in
`user_fields`. The adapter sends it once. Up to three drafts can wait for ten minutes.
The TUI signals each draft without interrupting typing.

1. Press **F12** to review the environment, reason and all parameters. Use **F6**
   to switch drafts, **F9** to reject, or **Tab** and **Enter** to edit.
2. Press **F5** to preflight. Scroll with **PgUp/PgDn** and compare every broker's
   current and proposed values. Edits invalidate the review. A new topic requires
   review of its entire configuration.
3. Only to execute, press **F7**, type the exact topic name and press **Enter**.
   The operator owns the execution. `tui_cancel` can withdraw a pending draft only.

Follow the same ID with `tui_get_result`. An unexecuted draft can end as `rejected`,
`withdrawn` or `expired`. After execution, inspect `executed_by`, `params_changed`,
`final_params`, each row of `targets` and any separate `nameserver_order` result.
A `partial` result means some writes succeeded. A `conflict` means the reviewed
state changed. If the result is `unknown` or the connection was lost during a write,
check the current state first. Never replay a change automatically.

## Try additional change proposals

The standard proposal grant covers only `topic.update`. To try drafts for additional
operator commands, run the TUI with the `agent-control` feature in an isolated
environment. Enable the trial for that window at startup and grant proposal permission
during pairing as described above.

```sh
./target/debug/rocketmq-admin-tui --context east-test --agent-session demo --agent-proposal-trial
```

The trial includes 18 dangerous commands: `topic.delete`, `static_topic.remap`,
`consumer.delete_subscription_group`, `offset.reset_by_time`, `offset.reset_by_time_old`,
`offset.skip_accumulated`, `namesrv.kv.delete`, `namesrv.write_perm.wipe`,
`auth.user.delete`, `auth.acl.delete`, `broker.clean_expired_cq`,
`broker.delete_expired_commit_log`, `broker.clean_unused_topic`,
`broker.reset_master_flush_offset`, `broker.cold_data_flow_ctr_remove`,
`broker.switch_timer_engine`, `controller.elect_master` and `controller.metadata.clean`.
`tui_list_commands` does not mark them. The operator still reviews, completes and confirms
each one in the window, where it carries a **DANGER** label.

Check the paired window's `tui_list_commands` result first. Request the exact command's
`params_schema` before drafting. For example, if the window offers `auth.user.create`,
submit the following arguments to `tui_propose_change`.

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
  "reason": "Review a test account for the billing reader"
}
```

The receipt lists `password` in `user_fields`. The operator must supply it in the
window before execution. The adapter rejects a password in `params`. Keep paths,
message bodies and identifiers, connection addresses and configuration values in
the window too. Never include them in the reason or request key. Use logical broker
names, including for `from_broker` and `to_broker`. A replica address for a flush
offset reset must be entered locally.

Use **F12** to review all targets, defaults and local inputs. Check every batch item
and any warning about missing comparisons or overwriting existing settings. Only
the operator can complete the preflight and type the displayed target name or
environment alias to confirm. Use `tui_get_result` with the original ID to see the
outcome. For these commands `proposal_command` identifies the public `final_params`.
Local inputs appear only as field names in `user_fields`. A broker can report
`partial` when some of its items applied and others failed or conflicted.

A receipt can list up to 64 brokers. Topic deletion can add a `nameserver` row.
Exports that write a file can add a `local` row. Check these rows separately.

Use semicolons to separate `order_conf`, `broker_controller_ids` and `config_types`
entries. Use commas for other public lists. Omit spaces around separators.
The trial accepts up to 64 distinct list items, 4,096 bytes per string parameter
and 8,192 bytes across public field names and values. The following upper bounds
also apply to operator edits of public parameters.

| Fields | Maximum |
| --- | ---: |
| `amount`, `count` | 64 messages |
| `size`, `message_size` | 4,096 bytes |
| `max_events`, `message_number` | 128 |
| `queue_num`, `retry_queue_nums`, `pop_share_queue_num` | 128 |
| `timeout_millis` | 60,000 ms |

## Switch the visible result

Call `tui_set_view` on the connection that produced the result. Use the execution ID
from the receipt. The only accepted preferences are `chart` and `table`.

```json
{
  "session_id": "<session_id>",
  "execution_id": "<execution_id>",
  "view": "chart"
}
```

Read the actual `view` in the returned execution receipt. The window can draw
`broker_map`, `queue_lag`, `lag_history` or `table`. A chart request falls back to
the table when space or data is limited. Switching does not run another query.
A hidden, replaced or cleared result returns `NOT_ALLOWED`. Wait for the operator to
show the pane before trying again. An open panel returns `USER_BUSY`.

## Stop a query or close the session

To stop a pending or running query on this connection, call `tui_cancel` with its own ID.
Cancelling the MCP wait alone leaves the query running. A broker may already have received
a read request.

```json
{"session_id": "<session_id>", "execution_id": "<execution_id>"}
```

With the result visible and panels closed, **F10** restores the previous manual result,
stops the active agent query and pauses new ones. **F4** allows new queries again.

To stop sharing completely, follow the [manual rollback check](../../rocketmq-tools/rocketmq-admin/rocketmq-admin-tui/README.md#stop-sharing).
Press **F8** to revoke access. The window still listens. Close its panels and press
**Ctrl+Q** to exit. Call `tui_list_sessions` again and verify the old ID is gone.
Remove the host entry and stop the adapter. Reopen the same context without `--agent-session`
and run Cluster List manually. A new connection requires pairing and cannot read old receipts.

## Query lifecycle

Only `tui_connect`, `tui_execute` and `tui_get_result` accept `wait_ms`. The default is
10,000 ms and the maximum is 20,000 ms. Zero skips retries and polling. Only `tui_execute`
retries `BUSY` and `USER_BUSY` within that budget. After admission it polls the execution ID.
Keep the latest receipt if the wait ends before execution finishes.

Use 1–64 ASCII letters, digits, underscores or hyphens for each request key.
A connection accepts up to 256 distinct keys. It retains at most 16 completed receipts
for up to ten minutes. Expiration does not free a key.

Text JSON mirrors `structuredContent`. A failed tool call sets `isError` and carries a stable
code. A successful lookup can return an execution with `status` set to `failed`.

## Troubleshooting

| Symptom | Next step |
| --- | --- |
| No sessions or `VERSION_MISMATCH` | Check **Agent listening**, account and IPC environment. Build both binaries from the same revision. |
| `NOT_PAIRED` or `SESSION_GONE` | Discover the current ID and pair again in the same adapter process. Check for revocation, 30 minutes idle or four hours since approval. |
| `USER_BUSY` or `BUSY` | Close panels, resume with **F4** if paused, stop typing for three seconds and let active work finish. Check for a different paired client. |
| `OUT_OF_SCOPE` or `CONTEXT_CHANGED` | Stop and verify the selected context, cluster and advertised masters before restarting. |
| `KEY_CONFLICT` or `ADMISSION_UNKNOWN` | Look up the original `request_key` with `tui_get_result` on the same connection, omitting `execution_id`. Do not change the parameters or repeat an uncertain submission under a new key. |
| `BACKPRESSURE` or `RATE_LIMITED` | Slow down and respect `retry_after_ms` when present. If all 256 keys are used, start a new connection and pair again. |
| `RESULT_EXPIRED` | The receipt is no longer available. Only start a fresh query if a new measurement is wanted. |
