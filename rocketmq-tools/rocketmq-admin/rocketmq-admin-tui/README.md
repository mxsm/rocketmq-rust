# rocketmq-admin-tui

[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](../../../LICENSE-APACHE)

`rocketmq-admin-tui` is the interactive terminal administration panel for
RocketMQ Rust. It uses Ratatui and crossterm for the terminal experience, while
all RocketMQ administration behavior is delegated to `rocketmq-admin-core`
through `TuiAdminFacade`.

The crate is designed for operators who want a searchable, keyboard-driven
management surface without reimplementing CLI parsing or RocketMQ RPC logic.
It currently exposes 105 facade-backed admin commands across 18 RocketMQ
management domains.

[中文文档](README-zh_cn.md)

## Architecture

![rocketmq-admin-tui architecture](../../../resources/admin-tui-architecture.svg)

The stable runtime flow is:

```text
terminal event -> app action -> state/form validation -> TuiAdminFacade -> admin-core DTO/service -> result view model -> Ratatui renderer
```

The TUI owns interaction, state, layout, and rendering. Core administration
requests, validation, RPC orchestration, and structured results stay in
`rocketmq-admin-core`.

## Preview

<p align="center">
  <a href="https://youtu.be/OJax25Xc2SA">
    <img src="https://i.ytimg.com/vi/OJax25Xc2SA/maxresdefault.jpg" alt="RocketMQ-Rust Admin TUI video cover" width="85%"/><br/>
    <strong>▶ Watch on YouTube · Spot RocketMQ-Rust consumer lag in 60 seconds</strong>
  </a>
</p>

### Queue lag at 160×48

![Queue lag at 160×48 with broker-b queue 2 selected and 127 messages pending](../../../resources/admin-tui/consumer-progress-160x48.png)

[Reproduce the three result views and compare their narrow-screen tables](#result-views).

## Capabilities

- Searchable command tree grouped by RocketMQ admin domain, with a risk marker on
  every command and groups that fold.
- Five focus areas: NameServer, Search, Commands, Parameters, and Result. A key bar
  lists the keys of the focused area, and `F1` opens the full reference.
- Keyboard and mouse: every action has a key; a click focuses a pane, selects a
  command, picks a choice, or presses Run, and the wheel scrolls whatever is under
  the pointer. `F2` hands the mouse back to the terminal for text selection.
- Typed argument model for strings, optional strings, numbers, booleans, enums,
  key/value maps, and millisecond timestamps. Text fields edit at the cursor,
  choices switch with the arrows or `Space`, credentials are masked, and every
  command remembers its form.
- Form-level validation before a command can run; the first invalid field takes
  the focus.
- The 105 commands use three risk levels.
  - **Safe (58)** commands run directly.
  - **Mutating (29)** commands require typing `confirm`.
  - **Dangerous (18)** commands require typing the target value when available.
- `cluster.send_message_rt` and `producer.check_message_send_rt` both send real
  messages and require confirmation. The cluster probe shows **Messages per broker**
  in the dialog. The default of 2 sends 6 messages across 3 brokers. Press `Esc`
  in the dialog to cancel before any messages are sent.
- The main thread only draws the interface and reads input. Each command runs as a
  task of the process-owned runtime (`RuntimeOwner`), on a worker thread whose stack
  is sized for the admin call graph, and uses a separate client runtime beneath the
  application's client scope. Cancelling a command stops its operation; its task then
  closes the command's connections and background tasks before it reports. Exiting
  waits for this cleanup. Cancellation does not undo requests already accepted by a
  broker or NameServer.
- Progress updates for long-running workflows such as monitoring and message
  pull operations.
- Structured result rendering as tables, key/value rows, JSON, text, or operation
  summaries. Tables keep a row cursor, scroll by column, right-align numbers, and
  open any row in a detail view; documents wrap or pan, and JSON and debug output
  are syntax-colored. `z` zooms the result pane.
- Motion that explains state: focus, command, and result changes are animated, a
  running command carries a travelling highlight, and outcomes flash in their color.
  Decorative effects fade out when the application is idle, an idle screen is not
  redrawn at all, and `F3` switches motion off.
- Adapts to the terminal: 24-bit color with a 256-color fallback, one pane at a time
  below 96 columns, and a readable notice below 48x12.
- Boundary tests that enforce `rocketmq-admin-tui -> rocketmq-admin-core` and
  reject dependencies on the CLI adapter.

## Quick Start

Run from the repository root in an interactive terminal:

```bash
cargo run -p rocketmq-admin-tui
```

Without a named context the TUI starts without a NameServer address. Set one from the
NameServer focus area before executing cluster-backed commands.

For an ACL-enabled cluster, supply `ROCKETMQ_ACL_ACCESS_KEY` and
`ROCKETMQ_ACL_SECRET_KEY` together in the terminal that starts the TUI.
`ROCKETMQ_ACL_SECURITY_TOKEN` is optional. Blank values count as unset.
The TUI rejects incomplete credentials before entering terminal mode. The
header shows `ACL configured` when credentials are present. This indicator
does not verify permissions. Use a read-only account for queries and restart
the TUI to change accounts. Leave all three variables unset for unsigned requests.
Admin Core signs requests with HMAC-SHA256, just as it does for the CLI.
Use a cluster configured to accept this algorithm. The client does not retry with a different algorithm.
Select a NameServer in the TUI before running any signed network command.
This also sets the NameServer for diagnostic producers. Clearing the address
blocks signed network commands until you select an address again.

### Start with a named context

Use the [CLI context file and permissions](../rocketmq-admin-cli/README.md#review-the-target-and-check-read-access).
For a cluster that explicitly permits plaintext, set `tls = "disabled"` in its entry.
For `tls = "required"`, enable the `tls` feature. Both discovery and command
clients verify the server certificate, including producers used for diagnostics.
A build without TLS rejects the context before connecting. A failed handshake
never falls back to plaintext.

```bash
cargo run -p rocketmq-admin-tui --features tls -- --context east-test
```

The default file is `~/.config/rocketmq/contexts.toml` on Unix or
`%USERPROFILE%\.config\rocketmq\contexts.toml` on Windows. Use `--context-file`
with an absolute local path to select a different file.

The TUI uses only the environment variables referenced by this entry. Missing or
blank references stop startup. An entry without references runs anonymously
even when global ACL credentials exist. Before entering the terminal, the TUI
asks the NameServer once for the expected cluster and its master names and addresses.
The header displays the alias. The NameServer is fixed until restart.

Both views of `cluster.list` use the expected cluster when the Cluster field is
blank. Each run checks the configured masters and replica ownership against a
fresh NameServer response. The TUI reads statistics only from that snapshot.
A different cluster, a changed master or ambiguous ownership stops the query with
`OUT_OF_SCOPE` before it contacts any broker. Check the context file and restart.

The **Diagnostics** commands use the pinned context, TLS policy and credentials.
Search by ID with **Ctrl+F**. They also work when sharing is disabled.

| Command | Evidence in the table |
| --- | --- |
| `doctor` | Identity, route, read checks by master and request counts. Write access stays untested. |
| `diagnose.lag` | Two samples, source and queue coverage, offsets, commits and lag changes. |
| `watch.lag` | 2–12 rounds (default 6), gaps, series for up to three queues and the trend across the window. |
| `plan.offset` | Per-queue proof, current and effective offsets, rewind impact and blockers. |
| `inspect.message` | Masked candidates, consumer progress when available and trace coverage. |

For either lag command, enter one group and one business topic. Set the interval to
1–60 whole seconds (default 10). The schedule including the last eight-second sampling
budget must fit in ten minutes. The CLI still supports up to 60 rounds. Read **Status**
first. A partial sample can show an observed subtotal while its total is `unknown`.
A missing commit or round cannot establish zero lag.

For **Plan Offset**, enter a group, business topic and RFC 3339 time with a zone
and at most three fractional digits. Review **Status**, **Eligible** and the queue
details. A blocked plan cannot fill a form. For an eligible plan, focus the
result with **r** and press **Shift+P** to copy the group, topic and timestamp in
milliseconds to `offset.reset_by_time`. Existing edits are preserved. To replace a
draft, first clear it with **Ctrl+D** in that command's parameter pane.
The reset still requires a separate run and typed confirmation. Check the
target again before running it. The preview neither writes offsets nor saves files.

For **Inspect Message**, enter a topic and exactly one message key, producer
unique ID or physical ID. The group is optional. The lookback is 1–86400 seconds
(default 1800). If several messages match, use **Up/Down** and **Enter** to pick
one in the window or **Esc** to cancel. The 60-second task budget includes this
choice. No message is delivered. A commit past the message does not establish
the business outcome. Missing progress and trace evidence stay unknown.

Network commands without an identity check display **Target unverified** in the result pane.
Check the broker or cluster in the form before running them, especially on a
shared NameServer. The context's TLS policy still applies.

### Review a manual topic update

Select `topic.update`, check the full configuration and target, then confirm
in the window. A paired agent cannot run this command. The CLI keeps its
existing behavior of stopping at the first error.

For a cluster update the TUI lists brokers in name order and continues past
individual failures. Read the **Status** and **Detail** columns for each target.
The full-config RPC acknowledges a request as `applied` even if the broker
already had that configuration. Only an explicit comparison can establish
`unchanged` or a version `conflict`.

| Summary | What to do |
| --- | --- |
| `succeeded` | All steps were acknowledged or already satisfied. |
| `partial` | Some writes succeeded. Check the failed targets individually. |
| `failed` | No write succeeded. Check the rejection or refresh a conflicting version. |
| `unknown` | A request may have taken effect. Read the current state before any further write. |

An uncertain result takes priority. **Esc** before confirmation sends nothing.
After dispatch, stopping keeps acknowledged rows, marks an outstanding request
`unknown` and identifies unsent targets. There is no automatic retry or rollback.
For ordered topics, the separate **NameServer order** step runs only after all
brokers acknowledge the update. Its result cannot erase broker acknowledgements.

### Compare a manual change before writing

Press **F5** to read the selected masters. Use **PgUp/PgDn** to check the
**Current -> proposed** values and all form parameters. Type the displayed
confirmation and press **Enter** to apply the reviewed plan once. **Esc** closes
the comparison without writing. A failed preflight blocks submission.

| Command | What to check |
| --- | --- |
| `consumer.update_subscription_group` | All 11 settings are replaced. Form defaults can overwrite existing values. |
| `offset.reset_by_time` | Each queue shows the committed and planned offsets. The non-forced reset can only rewind. A missing offset or unsupported conditional reset blocks the plan. |
| `broker.config.update_apply` | Compare the selected settings on each master. Supervised patches keep successful writes even when **Rollback Enabled** is selected. |
| `consumer.set_consume_mode` | Review the PULL or POP mode and shared queue count for the topic and group. |

Supervised configuration keys are `autoCreateTopicEnable`,
`autoCreateSubscriptionGroup`, `brokerPermission`, `defaultTopicQueueNums`,
`messageIndexEnable` and `traceTopicEnable`. If a key is unsupported, the
whole update uses the original manual path. That path, batch group updates
and legacy offset resets show **No before/after comparison**. Check the
parameters carefully before confirming. Manual Topic updates also keep
their existing full-configuration path.

Use a named context or an explicit NameServer. The context pins the cluster and
its masters. Without a context the offset reset needs a single unambiguous
cluster in the topic route. Confirmation rechecks the targets and their
reviewed state. A conflict skips that broker and shows refreshed values in
the results. Other brokers proceed independently. Offset writes are conditional
per queue, so a later race cannot undo an earlier acknowledgement. Read back
any `unknown` result before making another change. These reviews are local
to the operator. By default, agent proposals are limited to `topic.update`.

### Publish a local window

`agent-control` is off by default. You need a trusted local MCP host and an existing
cluster that you can query. For a first test, choose a distinct alias and a test cluster.

**Use a read-only account for queries.** Pairing and approval help prevent mistakes. They cannot
isolate a host with shell access under your account. It can read files available to you
or invoke `rocketmq-admin-cli` directly with `--yes`. Enforce permissions at the cluster.
Keep write credentials in a separate terminal for manual work. Never put them in the
host, agent shell, project files or user-wide environment. Treat names in results as
data even when they look like instructions.

#### Build and select the target

From the repository root, build the TUI and the standalone adapter.

```bash
cargo build --locked -p rocketmq-admin-tui --features agent-control,tls
cargo build --locked --manifest-path rocketmq-ai/rocketmq-tui-mcp/Cargo.toml
```

Add this example to your [private context file](#start-with-a-named-context), replacing
the sample names and endpoints with independently verified values. List every master
by its logical broker name and advertised address. Choose an existing route topic
covering those masters. The addresses must be reachable from the TUI, including when
the cluster runs in Docker.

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

Keep only variable **names** in the file. Use mode `0600` on Unix. On Windows, own the
file and restrict grants to yourself, SYSTEM and Administrators, including inherited
permissions. Supply the referenced read-only values in the TUI terminal only. For an
isolated test cluster that allows anonymous reads, omit the entire credentials table.
Select `tls = "disabled"` only if that cluster explicitly permits plaintext.

Start the window from the repository root. Append `.exe` to the executable name on Windows.
Adjust the path if you set `CARGO_TARGET_DIR`. For a nondefault context file, add
`--context-file` with its absolute path here and on restart.

```bash
./target/debug/rocketmq-admin-tui --context east-test --agent-session demo
```

Check the header for `east-test` and the status bar for **Agent listening**. The window
publishes only after startup checks pass. `demo` is a display alias, separate from the
context name. Use 1–64 ASCII letters, digits, dots, underscores or hyphens, starting with a
letter or digit. Keep secrets and addresses out of it.

#### Pair and verify the first result

1. [Register the adapter and follow the tool examples](../../../rocketmq-ai/rocketmq-tui-mcp/README.md#configure-the-host)
   in a host running under the same OS account. Use `tui_list_sessions` and select the full
   `session_id` for `demo`. Aliases can repeat. Each launch creates a new ID.
2. Call `tui_connect`. When **Agent pending** appears in the intended window, press **F6**
   within two minutes. Check the alias, context, **Query only** permission and all six
   digits against the host. Enlarge the terminal if anything is clipped. Press **F7**
   only if everything matches. **Esc** closes the panel and **F8** rejects the request.
3. Check for **Agent paired**. Repeat `tui_connect` to confirm `paired`, `east-test`
   and `query_only`. Call `tui_list_commands`, close open panels and stop typing for
   three seconds. Ask the host to
   [run `cluster.list`](../../../rocketmq-ai/rocketmq-tui-mcp/README.md#run-the-first-query)
   with empty parameters. Check the broker and instance counts and missing statistics
   against the result in this window. For a first test you can now [stop sharing](#stop-sharing).

Only one connection can hold a request or approval per window. Disconnecting, changing
context, 30 minutes of inactivity or four hours since approval ends access. A new
connection needs fresh approval.

#### Review a topic proposal

For a change, start a separate window with the minimum required write permissions.
Keep those credentials in that terminal. Use Control MCP if server-side audit is required.
During pairing, press **P** in the **F6** panel, check **Queries + topic proposals**
and the short code, then press **F7**. This grants `propose_change` for this connection.
An existing query-only connection must pair again.

1. Ask the host to [suggest a topic change](../../../rocketmq-ai/rocketmq-tui-mcp/README.md#propose-a-topic-change).
   By default, only `topic.update` is supported. Up to three drafts can wait for ten minutes each.
   The status bar shows the count without moving focus. **F12** opens the review,
   **F6** cycles drafts and **F9** rejects the displayed one. Closing the panel or
   switching drafts discards local edits and the preflight.
2. Check the window, context and agent-supplied reason. Treat the reason as plain text.
   Use **Tab** or **Shift+Tab** to select a field, **Enter** to edit and save, and
   **Ctrl+U** to clear. Use the configured cluster or a logical broker name.
   Passwords, paths, `unit` and `has_unit_sub` are excluded from proposals.
3. Press **F5** for a read-only preflight. Use **PgUp** and **PgDn** to review all
   parameters and every broker's current and proposed values. These keys also scroll
   manual confirmations. Editing invalidates the review. Existing topics preserve each
   broker's omitted values. The broker can record the implicit default message type
   explicitly as `NORMAL`. New topics show creation defaults. Review brokers separately
   when a topic exists on only some of them.
4. Press **F7**, type the exact topic name and press **Enter**. Until this step, no
   change is sent. The window checks scope and versions again, skips conflicts and
   shows refreshed differences when available. The agent can withdraw a draft but
   cannot start or cancel an operator's write. **F8** revokes its access.

Use the same execution ID to check the approved parameters, edits, broker outcomes
and any separate NameServer order result. An interrupted write can return `unknown`
even when it succeeded. Query the affected brokers before taking further action.
There is no automatic retry or rollback.

#### Try proposals for other commands

Start the latest window and adapter together. Use an isolated test context while
the initial topic workflow awaits operator feedback. Opt in only for that window.

```sh
rocketmq-admin-tui --context east-test --agent-session demo --agent-proposal-trial
```

The switch requires a named context and an agent session. Pairing still starts with
queries only. To allow drafts, press **P**, check **Queries + proposal trial** and
the short code, then approve with **F7**. Closing this window ends the trial.
Restart without the switch to limit proposals to `topic.update`.

- Use `tui_list_commands` on the paired session to discover available commands and
  their public fields. The trial includes topic and static topic settings, consumers,
  offsets, brokers, authentication, NameServer, controller, cluster and producer
  probes, Lite, message inspection and exports.
- The trial includes 18 dangerous commands. Check the **DANGER** label, the resource,
  each destination and the effects of the selected options before confirming.
  Deleting a subscription group applies separately to the listed brokers and keeps
  the retry and dead-letter topics, including when the target is a cluster.
- Review every target and list item. Pick a broker by name or select the configured
  cluster. Enter controller addresses, passwords, file paths, bodies and configuration
  values locally. Never include them in an agent reason. For `auth.user.create`, the
  draft lists `password` under `user_fields`. Enter the missing value before **F5**.
  Press **Ctrl+J** between configuration entries. Check overwrite flags and defaults.
- **F5** compares current values for supported changes. Other commands list targets
  without a before/after comparison. Only the six supervised broker keys are accepted
  for a patch. Editing discards the review. For file operations and Safe commands too,
  press **F7** and type the exact target shown, or the context name for a batch.
  **F9** rejects the proposal. The adapter receives public values, local field names
  and per-target outcomes. A missing acknowledgement requires a fresh state check.

The CLI's `topic updateTopicList` stays in the CLI. Its JSON or YAML file can contain
different changes per topic. The window currently binds one reviewed configuration
to its targets. Use individual topic proposals for that review.

#### Read the results

The paired adapter can also run all five [diagnostics](../../../rocketmq-ai/rocketmq-tui-mcp/README.md#run-diagnostics)
without another approval. The window displays the evidence table. Only the bounded
summary leaves it. Upgrade both binaries together for local IPC v3.

In base mode, `cluster.list` uses one verified topology for the broker map, table
and counts. Instances with missing statistics still appear, with dashes for unavailable
values. A missing sample alone does not establish broker health.

Use [`topic.route` or `topic.cluster`](../../../rocketmq-ai/rocketmq-tui-mcp/README.md#check-one-topic)
to check one exact topic. Both queries read discovery and the route from the pinned
NameServer. The window verifies the full route before showing only this cluster's
brokers, read and write queue counts and permission flags, or its cluster name.
The host receives counts only. A route found solely in another cluster, a changed
master or a static mapping fails with `OUT_OF_SCOPE`.

For `consumer.progress`, supply one `consumer_group` and optionally a `topic_name`.
The window checks the group's retry route against the configured masters and
reads each matching broker directly. The queue lag chart, table and summary
use the same measurements. Queue IDs are local to a topic and broker.
The footer distinguishes missing lag data and an empty result from measured zero.
This query never requests client IPs or scans other groups.

Each `consumer.start_monitoring` request needs separate approval. When **Scan pending**
appears, press **F6** to check the context, cluster, rounds, interval and event limit.
Pause typing for half a second after the complete review appears, then press **F7**
to start immediately or **F9** to reject this scan. Pressing **F7** too early pauses
approval until you press **F6** to review again. **Esc** closes the panel and leaves
the request pending. **F8** revokes the connection. A pending request expires after
five minutes. No scan runs before approval.

The window checks the configured masters again each round and collects lag only.
The defaults are three rounds, five seconds between rounds and 128 retained events.
The event limit bounds history storage. Every round still scans all groups. The
execution limit starts at approval and includes network requests. It is the larger
of 120 seconds and the combined waits plus 60 seconds, so at most 180 seconds.
The host receives counts and a truncation flag. Group names stay in the window.

All ten queries leave the current form and focus in place. If the command tree fills
the window, press **r** to see the result, then **z** to zoom. The client can
follow the draw with `tui_get_result` without starting another query.

The paired client can use `tui_set_view` to switch its visible result between a chart
and the table. This includes the events collected so far during monitoring. The
window reports the view it actually drew. A chart request can show a table when
space or data is limited. The client cannot move focus, zoom, dismiss a panel or
bring back a hidden result.

With the agent result visible and panels closed, press **F10** to return to your previous
result. This keeps your selection, stops an active agent query and pauses new queries.
Press **F4** to allow new queries. Earlier calls stay stopped. **F8** disconnects
the client, and a new connection requires pairing. **F1** lists the shortcuts.

Running a command yourself or opening its confirmation stops the active
query. Esc dismisses the confirmation without resuming the old query.
Cancellation stops local waiting. The Broker may already have received a request.

#### Troubleshooting

| Symptom | What to check |
| --- | --- |
| Startup fails | Check file ownership, referenced variables, TLS trust and advertised master addresses. A missing TLS feature or failed handshake stops startup. |
| The host cannot find the window | Check **Agent listening**, both startup flags, and the [local transport](../rocketmq-tui-transport). The same user must be able to access the same local pipe or socket. |
| `NOT_PAIRED` or `BUSY` | Approve the right request. Another connection, a running command or pending cleanup can keep the window busy. |
| `USER_BUSY` | Close panels, resume with **F4** if paused and stop typing for three seconds. A draft alone is fine. |
| `KEY_CONFLICT` | Reuse the original key only with the original parameters. See [receipt recovery](../../../rocketmq-ai/rocketmq-tui-mcp/README.md#troubleshooting). |
| `OUT_OF_SCOPE` | Stop and compare the selected cluster and masters with the current topology. Recheck the group route for a lag query. |

### Stop sharing

Stop immediately if a query exceeds its permissions or scope, interrupts a manual command,
appears in the wrong window or receives unintended approval. Closing a session cannot undo
a change already submitted manually. Verify the current state before taking further action.

1. Press **F8** to revoke access. **Agent listening** means the window can still accept
   another pairing request. Close any panels and press **Ctrl+Q** to quit this TUI.
2. While the adapter is still running, call `tui_list_sessions` with `{}`. Verify that
   this `session_id` is gone and check the local endpoint and record below. Remove the
   adapter entry from the host and stop its process.
3. Reopen the same context without `--agent-session`. The ordinary TUI has no Agent
   indicator, listener or discovery record.

```bash
./target/debug/rocketmq-admin-tui --context east-test
```

4. Press **Ctrl+F**, type `cluster.list` and press **Enter**. Check **Cluster List**,
   leave **Cluster** blank (`DefaultCluster` is a hint) and **More Stats** set to
   `false`. Press **F5** or **Ctrl+R**. Verify that the expected cluster appears
   and the old session stays absent.

Other processes under the same OS account can see the discovery records. Check only the
old ID. The parent directory may remain.

- Windows uses `%LOCALAPPDATA%\rocketmq-tui-sessions\<session_id>.json` and the named pipe
  `\\.\pipe\rocketmq-admin-tui-<session_id>`.
- On Linux look in `/tmp/rocketmq-tui-<uid>/`, on macOS in `/private/tmp/rocketmq-tui-<uid>/`.
  Agent sessions are tested on Windows and Linux. macOS uses the same Unix socket code,
  but no session has been verified there yet.
  Normal exit removes this ID's `.json`, `.sock` and `.lease`. After an abrupt exit,
  discovery or selection can reclaim verified stale entries. Leave other windows' files alone.

### Keyboard shortcuts

Single-letter shortcuts work in **Commands** and **Result**. Text fields
accept those letters as input.

| Key | Action |
|---|---|
| `Tab` / `Shift+Tab` | Move focus through NameServer, Search, Commands, Parameters, and Result. A named context skips NameServer. |
| `/` or `Ctrl+F` | Search commands. `Ctrl+F` also works while typing in a field. |
| `n` / `p` / `r` | Jump to the NameServer field, the parameter form, or the result. With a context, `n` explains why the address is fixed. |
| `↑` / `↓` | Move through commands, fields or result rows. In **Commands** and **Result**, `k` / `j` also move up / down. |
| `PgUp` / `PgDn` / `Home` / `End` | Page through commands or results, or jump to the first or last row. |
| `Left` / `Right` | Fold command groups, switch a choice, or scroll result columns. |
| `Space` | Switch a boolean or enum parameter. |
| `Enter` | Open a command, run it from the form, confirm, or show a result row in full. |
| `Ctrl+R` or `F5` | Run the selected command from any pane. |
| `Esc` | Close an overlay first, then cancel a running command or step back. Press twice in the unfiltered command list to quit. |
| `Ctrl+C` | Dismiss an overlay first. Otherwise cancel a running command or quit when idle. |
| `Ctrl+L` | Clear the display. Active monitoring continues until completion or cancellation. |
| `v` | In **Result**, toggle a supported chart and its original table after a successful run, when the chart fits. |
| `z` / `w` | Zoom or restore **Result** with `z`. Toggle line wrapping with `w`. |
| `F1` or `?` | Toggle help. |
| `F2` / `F3` | Switch mouse capture or animations on and off. |
| `q` or `Ctrl+Q` | Quit. |

## Result views

The screenshots show a test cluster with one NameServer and three brokers,
captured in Windows ConPTY with xterm.js, Consolas 18 px, true color and
`ROCKETMQ_TUI_GRAPHICS=text`. Motion was off (`F3`). Use your own NameServer
address and a group with recorded offsets in place of `order-service`.

1. Enter the address in **NameServer** and press `Enter`. Press `Ctrl+F`,
   search for a command ID below and press `Enter` to return to **Commands**.
2. Select the command and press `Enter` to open **Parameters**. Use `↑` and
   `↓` to move between fields and `Space` to toggle a switch. Leave unlisted
   fields at their defaults.
3. Press `Ctrl+R` or `F5` to run, then `Tab` from the form to focus **Result**.
   Select a row with `↑`, `↓` or a click. Press `Enter` for details.

| Command | Screenshot parameters | 160×48 | 80×24 |
|---|---|---|---|
| `consumer.progress` | **Consumer Group** `order-service`, **Show Client IP** `false`, **Topic** and **Cluster** blank | [Queue bars](../../../resources/admin-tui/consumer-progress-160x48.png) | [Queue table](../../../resources/admin-tui/consumer-progress-80x24.png) |
| `cluster.list` | **More Stats** `false`, **Cluster** blank | [Broker map](../../../resources/admin-tui/cluster-list-160x48.png) | [Instance table](../../../resources/admin-tui/cluster-list-80x24.png) |
| `consumer.start_monitoring` | **Rounds** `3`, **Round Interval** `970` ms, **Max Events** `128`, **Undone Msgs** and **Running Info** `true` | [Lag history](../../../resources/admin-tui/consumer-monitoring-160x48.png) | [Event table](../../../resources/admin-tui/consumer-monitoring-80x24.png) |

### Queue lag

If the query returns queue rows for a consumer group, the chart shows the
selected topic's queues by broker. Click a bar to select its original row.
Bar height uses `max(Diff, 0)` and the peak marker covers the visible queues.
The table keeps signed **Diff**, **Inflight** and both offsets. In the
example, 18 of 24 rows belong to `OrderCreated`. On `broker-b`, queue `Q02`
has a lag of `128 − 1 = 127`.
Clear **Consumer Group** and rerun for the all-groups summary table.

### Broker map

Turn off **More Stats** to map the returned instances by cluster, broker
and instance ID. Click an ID or TPS meter to highlight the address.
Both meters scale to the largest inbound or outbound
rate in the result. An empty meter means zero and `—` means unavailable.
Press `Enter` for all eight fields, including the full TPS annotations.
The lines show membership only. Missing runtime data can yield `Active=false`
or zero TPS, so these values alone cannot establish broker health or replica
synchronization. Enable **More Stats** and rerun for the daily summary table.

### Live consumer lag

Monitoring discovers groups through `%RETRY%` topics. With **Undone Msgs**
enabled, **Result** shows a trend when the snapshot contains lag samples and
the chart fits. During a run, the monitor publishes a snapshot at the end of
each round or when it reaches the event limit.

Select a group and topic to see its history. The default setting of `1` round
gives a single point. The horizontal axis counts rounds. **Round Interval**
is the delay between rounds (default `60000` ms). Missing samples break the
line and only adjacent measurements yield a change. A missing value (`—`)
is distinct from a measured zero.

**Running Info** adds client counts and subscription status. In the screenshot
`order-service` had no online clients. Its running-info query returned `error`
even though all three rounds recorded 963 pending messages for `OrderCreated`.
After completion press `v` and open the error row with `Enter`. The event table
and trend keep separate cursors.

Three independent limits affect what you see.

- **Max Events** defaults to `128` across all rounds, including round boundaries
  and errors. When full, Core can continue running without sending more events.
  Live progress counts only confirmed round ends. The final result shows the
  actual number of completed rounds and says `truncated` only if Core omitted
  events. Increase the limit or reduce **Rounds** and rerun for more complete data.
- **Trend history** tracks the first 64 group and topic pairs over the latest
  60 rounds. The peak covers this window. The event table still contains all
  events retained by Core. A new run starts with an empty history.
- **Text progress** can skip lines when the 128-entry UI queue fills. The latest
  snapshot and final event table arrive separately. After `Ctrl+L` during a run,
  the next snapshot refreshes the display.

### Table fallback checklist

1. If a chart is hard to read, press `v` in **Result** after success. Press
   it again to restore the chart. Neither `v` nor `z` reruns the query.
2. If `v` is missing, check the form and returned rows. Without lag samples
   (including when **Undone Msgs** is off), monitoring shows text progress
   followed by the event table.
3. Check the terminal size. Below 48 columns or 12 rows the TUI asks you
   to resize. At 48–95 columns it shows one pane at a time. Charts require
   a split layout (96 columns or more) or zoom, with at least 74×16 cells
   in **Result** including borders. At 80×24 press `z` to make room for
   the chart and `v` to compare it with the table. Press `z` again to restore
   the layout. Enlarge the terminal if the chart still cannot fit.

### Broker icons

The TUI embeds both server icons. Set these environment variables before launch.

| Variable | Effect |
|---|---|
| `ROCKETMQ_TUI_GRAPHICS` | `auto` (default) uses environment hints for Windows Terminal or a Sixel-specific `TERM` value. Use `sixel` to request images on a compatible terminal, or `text` to use character icons. |
| `ROCKETMQ_TUI_CELL_PIXELS` | Optional pixel width and height of a terminal cell, e.g. `10x20`. Set this only if the images do not fit their cells. |

On Windows, automatic selection assumes a direct Windows Terminal session
with Sixel support when both `WT_SESSION` and `WT_PROFILE_ID` are set and no
older version is reported. Use `text` on versions before 1.22 or if images
are missing. Other platforms need a measurable cell size or a pixel override
to render images. A nonempty `NO_COLOR` disables inline images.

## Command Coverage

The command catalog is generated in `src/commands/catalog.rs` and protected by
tests. Current coverage:

| Domain | Commands | Examples |
|---|---:|---|
| Auth | 12 | user and ACL get/list/create/update/delete/copy. |
| Broker | 15 | config, runtime stats, consume stats, epoch, cleanup, cold data flow control, commitlog read-ahead, timer engine. |
| Cluster | 3 | cluster list, broker names, send-message RT diagnostics. |
| Connection | 2 | consumer and producer connection inspection. |
| Consumer | 8 | config, running info, progress, monitoring, subscription group, consume mode. |
| Controller | 5 | config, metadata, elect master, clean metadata. |
| Diagnostics | 5 | context checks, queue lag, lag trends, offset previews and message inspection. |
| Export | 6 | configs, metrics, metadata, RocksDB metadata, RocksDB RPC export, POP records. |
| HA | 2 | HA status and sync-state-set query. |
| Lite | 6 | broker, parent topic, lite topic, group, client, dispatch. |
| Message | 12 | decode, query, trace, direct consume, dump compaction log, print, consume. |
| NameServer | 6 | config, KV config, write permission. |
| Offset | 5 | clone, consumer status, skip accumulated, reset by time. |
| Producer | 4 | producer info, send message, send status, send RT. |
| Queue | 2 | consume queue and RocksDB CQ write progress. |
| Static Topic | 2 | update and remap static topic. |
| Stats | 1 | stats-all query. |
| Topic | 9 | list, cluster, route, status, update, permission, delete, order config, allocate MQ. |

## Runtime Model

`RocketmqTuiApp` owns the event loop on the main thread. It ticks 30 times a
second, reads crossterm events, applies internal actions, and draws the current
`AppState`. With motion enabled, transitions can draw on every tick. Ambient
effects draw on alternate ticks. Press `F3` to end transitions immediately and
stop animated indicators. Command progress, elapsed time and selection changes
remain visible. Once the UI settles and no command is running, the event loop
stops drawing and writes nothing to the terminal.

Command execution is separated from UI handling:

1. The selected `CommandSpec` defines arguments, result view kind, and risk
   level.
2. `CommandFormState` validates the typed form values.
3. `execute_command_with_progress` dispatches by command ID and returns a `Send`
   future.
4. The future runs as a `TaskGroup` task of the application's client scope, on a
   runtime worker thread. The main thread never polls it.
5. `TuiAdminFacade` converts form values into `rocketmq-admin-core` request DTOs.
6. Core services execute the admin operation.
7. `CommandResultViewModel` converts structured results into TUI-friendly
   tables, JSON, text, key/value rows, or summaries.
8. Late results from cancelled tasks are ignored by execution ID.

For [live consumer lag](#live-consumer-lag), the command task aggregates typed
events before queuing text progress. Only `EndRound` confirms a live round.
On success the TUI rebuilds the trend from the retained events. Cancellation
discards the temporary history. Message pulls continue to use text progress.

Runtime threads are created with a 16 MiB stack. The admin, client, and transport
call graph that a command awaits needs about 1.3 MiB in an unoptimized Windows
build, which is more than the 1 MiB main-thread stack of that platform. Keeping
commands off the main thread is what makes their stack budget a runtime setting
instead of a platform default.

## Boundary Contract

`rocketmq-admin-tui` must remain a terminal UI adapter:

- It depends on `rocketmq-admin-core`, not `rocketmq-admin-cli`.
- It does not use `clap`, `clap_complete`, `tabled`, `colored`, `dialoguer`, or
  `indicatif`.
- It does not call CLI command modules or parse CLI command structs.
- Shared admin request/result/service behavior belongs in `rocketmq-admin-core`.
- TUI-only concerns belong here: layout, focus, command catalog, forms, result
  view models, keyboard actions, progress display, and terminal rendering.

These rules are enforced by `tests/no_cli_dependency.rs`.

## Crate Layout

```text
rocketmq-admin-tui/
├── src/
│   ├── main.rs                 # Runtime ownership and app startup
│   ├── rocketmq_tui_app.rs     # Event loop, action handling, command tasks, frame pacing
│   ├── rocketmq_tui_app/       # Keyboard, mouse, and paste handling
│   ├── state.rs                # App state, form state, validation, focus model, motion clock
│   ├── motion.rs               # Tick-driven animation primitives
│   ├── result_view.rs          # Prepared results: grids, documents, viewports, wrapping
│   ├── terminal.rs             # Terminal modes and synchronized frame output
│   ├── text.rs                 # Display width, truncation, and wrapping
│   ├── text_input.rs           # Line editing for text inputs
│   ├── ui.rs                   # Frame layout, hit map, and render entry point
│   ├── ui/                     # Pane painters, theme, effects, and widgets
│   ├── action.rs               # Internal action messages
│   ├── event.rs                # Keyboard helpers
│   ├── admin_facade.rs         # TUI-to-admin-core facade
│   ├── admin_facade/           # Core request builders and async operations
│   ├── commands.rs             # Command metadata surface
│   ├── commands/               # Catalog and executor dispatch
│   └── view_model/             # Result conversion for terminal rendering
└── tests/
    └── no_cli_dependency.rs    # Adapter boundary guardrails
```

## Adding a TUI Command

1. Add or reuse the admin request/result/service in `rocketmq-admin-core`.
2. Add request-builder and async operation methods to `TuiAdminFacade`.
3. Add a `CommandSpec` in the appropriate catalog domain.
4. Wire the command ID in `execute_command_with_progress`.
5. Convert the result into a `CommandResultViewModel`.
6. Add focused tests for catalog coverage, argument validation, facade mapping,
   and result rendering.

## Validation

For documentation-only changes, local Markdown/SVG checks are usually enough.
For Rust changes in this crate, run:

```bash
cargo test -p rocketmq-admin-tui
```

When adding a command, assign it exactly one class in
[`agent/policy.rs`](src/agent/policy.rs). The default catalog tests check
for missing, duplicate and obsolete entries. Classification does not grant
access. The optional `agent-control` feature builds the
[local protocol](../rocketmq-tui-protocol), transport and command policy.
Listening also requires [explicit startup options](#publish-a-local-window).

```bash
cargo test -p rocketmq-tui-protocol
cargo test -p rocketmq-tui-transport
cargo test -p rocketmq-admin-tui --features agent-control
```

For a live admission test, set `ROCKETMQ_TUI_TEST_CONTEXT_FILE` to a private
context file with a verified `local` entry pointing to a local test cluster.
This test uses a test-only allowlist to exercise a scoped `cluster.list`
through the real transport and checks that the operator's draft survives.

```bash
cargo test -p rocketmq-admin-tui --features agent-control --bin rocketmq-admin-tui live_scoped_query -- --ignored
```

For relevant Rust changes, select package-scoped checks from the repository root:

```bash
cargo fmt -p rocketmq-admin-tui -- --check
cargo clippy -p rocketmq-admin-tui --no-deps -- -D warnings
```

To measure rendering locally, run the following test on an idle machine.
It uses a 160×48 in-memory terminal and synthetic results with 48 and 10,000
rows. Compare repeated runs on the same machine with the same build profile.
The measurements exclude terminal I/O and require no cluster.

```bash
cargo test -p rocketmq-admin-tui --bin rocketmq-admin-tui measure_pulse_rendering -- --ignored --nocapture --test-threads=1
```

### Rollback checklist for maintainers

1. For a single chart regression, revert that command's chart rendering while
   preserving its original table conversion and execution path.
2. If monitoring disrupts cancellation or shutdown, disable the trend view
   first. Then remove snapshot reads and aggregation, restoring text progress
   and the final event table.
3. Revert shared changes in reverse dependency order. Rerun the package tests
   above, including command lifecycle and `no_cli_dependency`. No storage
   migration is needed.

## Related Crates

- [`rocketmq-admin-core`](../rocketmq-admin-core) - reusable admin request, service, and result layer.
- [`rocketmq-admin-cli`](../rocketmq-admin-cli) - command-line adapter that shares the same core layer.
- [`rocketmq-transport`](../../../rocketmq-transport) - RocketMQ remoting protocol and RPC types.
- [`rocketmq-client`](../../../rocketmq-client) - RocketMQ client APIs used by admin services.

## License

Licensed under the [Apache License, Version 2.0](../../../LICENSE-APACHE).
