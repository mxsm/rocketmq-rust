# rocketmq-admin-cli

[![Crates.io](https://img.shields.io/crates/v/rocketmq-admin-cli.svg)](https://crates.io/crates/rocketmq-admin-cli)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](../../../LICENSE-APACHE)

`rocketmq-admin-cli` is the command-line administration adapter for the
[rocketmq-rust](https://github.com/mxsm/rocketmq-rust) workspace. It provides a
Java-compatible RocketMQ admin command surface, shell completion generation,
confirmation prompts, progress display, terminal rendering, and table/JSON/YAML
output while delegating reusable admin behavior to
[`rocketmq-admin-core`](../rocketmq-admin-core).

The crate is intended for operators who need a CLI for RocketMQ cluster
inspection and maintenance, and for contributors migrating or extending
RocketMQ admin commands without coupling terminal UI concerns to shared admin
services.

[中文文档](README-zh_cn.md)

## Architecture

![rocketmq-admin-cli architecture](../../../resources/admin-cli-architecture.svg)

The CLI separates local dispatch from remote execution.

- Both binaries call `entry::main`. It handles the release version flags and parses commands on the dedicated 16 MiB stack.
  `RocketMQCli` normalizes Java-compatible options such as `-bn`, `-pdf` and space-separated booleans.
- `show`, `find`, `explain`, `context show`, help, usage errors and all four completion generators run
  before runtime startup. Remote domain commands validate the legacy ACL environment variables.
  `doctor` uses only the selected context's credential references. Remote commands initialize
  remoting defaults and shut down the client before the runtime owner.
- The private catalog reads canonical names, aliases, options and conflicts from Clap. It pairs each
  path with its reviewed effects. The 103 commands in 17 domains cover 94 active Java operations and
  nine Rust additions. Aliases, auto-generated help, `show`, `find`, `explain`, `context show`, `doctor` and the two excluded BrokerContainer
  operations do not count as domain commands.
- **Command adapters**: subcommands convert CLI arguments into
  `rocketmq-admin-core` request DTOs, call core services, and render structured
  results.
- **Core services**: `rocketmq-admin-core` owns reusable admin request models,
  services, routing, and RPC-facing behavior used by CLI and TUI adapters.
- **Terminal UX**: formatters, colored status output, confirmation prompts,
  progress bars, and completion scripts stay in this crate.

Future TUI or GUI adapters should depend on `rocketmq-admin-core`, not on
`rocketmq-admin-cli`.

## Capabilities

- Java-compatible admin command names for cluster, broker, topic, consumer,
  message, auth, HA, export, and controller operations.
- Root help, per-domain help, and a categorized `show` command table.
- Shell completion generation for `bash`, `zsh`, `fish`, and `powershell`.
- NameServer address input through `-n` / `--namesrvAddr` on commands that need
  cluster access.
- Compatibility handling for selected Java admin flags and command aliases.
- Terminal rendering with table, JSON, and YAML formatter infrastructure.
- Confirmation helpers for dangerous operations and `--yes` support on common
  arguments.
- Progress bar and spinner helpers for long-running operations.
- Integration with `rocketmq-admin-core`, `rocketmq-transport`,
  `rocketmq-model`, and the shared admin RPC stack.

## Quick Start

Run local help without a RocketMQ cluster:

```bash
cargo run -p rocketmq-admin-cli -- --help
cargo run -p rocketmq-admin-cli -- topic --help
cargo run -p rocketmq-admin-cli -- show
```

Configure a private context for a [two-sample diagnosis](#diagnose-lag-with-two-samples) or a
[fixed observation window](#watch-lag-over-a-fixed-window).

Generate shell completion:

```bash
cargo run -p rocketmq-admin-cli -- --generate-completion bash
cargo run -p rocketmq-admin-cli -- --generate-completion zsh
cargo run -p rocketmq-admin-cli -- --generate-completion fish
cargo run -p rocketmq-admin-cli -- --generate-completion powershell
```

Build both release binaries:

```bash
cargo build --release -p rocketmq-admin-cli
```

Cargo writes the following executables:

```text
target/release/rocketmq-admin-cli
target/release/rocketmq-rs
```

On Windows, Cargo adds the `.exe` suffix.

## Try the rocketmq-rs preview

`cargo run -p rocketmq-admin-cli --` still selects the original CLI. Choose
`--bin rocketmq-rs` to try the new entry point. The executable name selects
the syntax, including when one executable is a hard link to the other.

```bash
cargo run -p rocketmq-admin-cli --bin rocketmq-rs -- diagnose lag --help
rocketmq-rs find lag --output=json
rocketmq-rs mqadmin-rs help consumerProgress
```

`diagnose`, `watch lag`, `inspect`, `plan`, `snapshot`, `find`, `explain`,
`context` and `doctor` retain their existing output and exit codes. Prefix a
domain command or a Java-style command with `mqadmin-rs`. For example,
`rocketmq-rs consumerProgress` exits with code 64 before connecting. The error
shows the compatible command and, when available, suggested syntax with
placeholders. The preview does not execute these suggestions.

The Linux archive contains hard links for both `rocketmq-rs` and `mqadmin-rs`,
and the separate `rocketmq-lab` program that rehearsals need.
Extract into an empty directory and run `./install.sh "$HOME/.local/bin"` there.
The installer preserves existing files and skips `rocketmq-rs` with a hint if it
is already on PATH. Cargo installs both binaries by default. If you already use
another `rocketmq-rs`, run `cargo install rocketmq-admin-cli --bin rocketmq-admin-cli`.

### Read an object address

`rocketmq-rs --help` shows addresses in the form `[env:]kind/name[/facet]`.
For example, `prod:group/order-service/config` selects the configuration of
the `order-service` consumer group in `prod`. Omit `/config` to name the group
itself. Use `prod:` alone for the whole environment.

| Address | Target |
| --- | --- |
| `topic/OrderCreated` | Topic |
| `group/order-service/retry`, `group/order-service/dlq` | Retry or dead-letter topic for a group |
| `queue/OrderCreated@broker-b:4` | Queue 4 on broker-b |
| `msg/OrderCreated@broker-b:4#3201`, `msg/7F00ABCD/trace` | Message at offset 3201 or trace by ID |
| `broker/broker-b`, `broker/broker-b:1`, `broker/broker-b/replicas` | Master, replica 1 or replica set |
| `client/host@worker#1`, `proxy/proxy.example:8081` | Client ID or Proxy endpoint |
| `lite/Orders/eu` | Child topic eu under Orders |
| `controller/ctrl`, `ns/[::1]:9876`, `cluster/east` | Controller, NameServer or cluster |
| `user/alice`, `acl/User:alice`, `op/7e91` | User, ACL subject or change ID |

Use a slash before a facet. For instance, `/replicas` applies to a Broker
and `/trace` to a message. In Bash and PowerShell, quote the entire address
when a name contains a pipe, as in `'topic/Orders|EU'`. The `lite/` form
keeps the internal dollar signs out of the shell.

The address parser recognizes more objects and facets than the live queries
below support.

### Check the target before a query

Run `rocketmq-rs --show-target [ADDRESS]` to see the environment and cluster.
A prefix such as `prod:` selects that exact registered context. A matching
`--context prod` is allowed. A different context or `-n` conflicts with the prefix.

Without a prefix, selection uses the first available source in this order.

1. `--context NAME` or `-n HOST:PORT`. Choose one.
2. `ROCKETMQ_ADMIN_CONTEXT`, the name of a registered context.
3. `NAMESRV_ADDR`, a NameServer address or a semicolon-separated list.

A missing selection lists the available context names. An invalid selection
stops the command. There is no fallback to another cluster. Keep the existing
private `contexts.toml` format and set the default in the environment.
Use `--context-file` for an absolute path to a different private file.

```bash
rocketmq-rs --show-target prod:group/order-service/config
rocketmq-rs --show-target --context prod --output json
rocketmq-rs --show-target -n 127.0.0.1:9876 --cluster East
```

A registered context reports its configured cluster locally. An address alone
selects a read-only, ad-hoc target. The CLI asks the NameServer for cluster
names. It selects a single result automatically. For multiple results, choose
an exact name with `--cluster`. In JSON, `scope.context` is the context name
or `null` for an ad-hoc target. `scope.cluster` names the chosen cluster and
`scope.registered` identifies a registered context.

Existing task commands and `mqadmin-rs` keep their own selection rules.

### Read live objects and follow their references

Use `ls` to find objects on the selected cluster's master Brokers. The first
example discovers the cluster through a local NameServer. The others use the
registered `east-test` context, which pins the masters and signs requests with
the configured credentials. Substitute your own context, names and IDs.

```bash
rocketmq-rs ls brokers -n 127.0.0.1:9876
rocketmq-rs ls topics --context east-test --where "queues > 0"
rocketmq-rs ls groups --context east-test --where "lag > 10000" --max-calls 200 --output json
rocketmq-rs ls queues --on group/order-service --context east-test --where "growth > 0"
rocketmq-rs ls clients --on group/order-service --context east-test
```

The Topic column `queues` counts write queues. To list queues or connected
clients, select one consumer group with `--on group/NAME`.

Pass an address from the result to `get` on the same target. A queue or
client address works on its own. For clients, add `--on group/NAME` to avoid
searching every group. To read message metadata without displaying the body,
use a queue offset or a physical message ID from a selected master.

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

Use `refs` on a Topic to see each consumer group's online client count and
the timestamp of the last committed message. The Broker reports the store
time of the message just before each committed offset. `last_commit` takes
the latest of these times in Unix milliseconds. It cannot tell you when the
consumer sent the commit. Follow a group to its clients, subscriptions, retry and
dead-letter Topics. The last two addresses are conventional destinations
and can appear before the Topics exist. When a result shows `Next`, you
can run the suggested command on the same target.

```bash
rocketmq-rs refs east-test:topic/OrderCreated
rocketmq-rs refs east-test:group/order-service
```

`ls groups` with or without `--where`, `get group/NAME` and `refs group/NAME`
read the complete group table once per master. This includes groups that have
never connected and avoids a lookup that can create a missing group.
The `lag` column adds up the masters. A master with no committed offsets for
the group adds nothing. With no offsets on any master, `lag` is `NULL`, which
`lag IS NULL` matches. If a master does not answer, the total is `UNKNOWN`.
For a scoped queue or client list, an inventory miss costs one extra
table read per master, within the same call budget.

Matching configuration values share a row. Differences appear per Broker
with `DIFFERENT`. An unread value appears as `UNKNOWN`. Use `--output json`
for scripts and check the exit code even if the command printed rows.
Code 70 indicates an incomplete read, 66 a missing object and 64 invalid
usage or a call budget violation.

`ls brokers` still lists the other Brokers while one has no registered master,
for example during a failover. The affected Broker is marked as unknown and the
command exits 70. With `-n`, the other queries stop instead, because a total
without that Broker would look complete.

Use `--columns` to check the available filters and `--explain` to estimate
calls offline. Only `--explain` accepts the optional counts `--broker-count`,
`--object-count` and `--client-count`. The default limit is 200 calls per
query. Ad-hoc discovery through `-n` uses one call against this limit.
For `ls brokers` it also supplies the inventory. Other queries count it
separately.

```bash
rocketmq-rs ls clients --columns
rocketmq-rs ls groups --explain --where "lag > 10000" --broker-count 10 --object-count 500
```

For one group, the client columns `client_id`, `group` and `online` share one
connection read per master, plus one group inventory call.

### Inspect a small batch of messages

`tail` shows metadata for up to 10 recent messages from one live queue by
default. Set `--limit` to a value from 1 to 32. The command uses no consumer
group and sends no `PULL_MESSAGE` request, so the Broker's pull and
committed consumer offsets stay unchanged.

```bash
rocketmq-rs tail topic/OrderCreated --context east-test --broker broker-b --queue 4 --limit 5
rocketmq-rs tail queue/OrderCreated@broker-b:4 --context east-test --offset 3201 --output json
rocketmq-rs tail topic/OrderCreated -n 127.0.0.1:9876 --from 10:30 --to 10:45 --max-calls 20
```

For a Topic, the default is the first queue in Broker name and queue ID
order. Use `--broker` and `--queue` to narrow the choice. If several Brokers
have the requested queue ID, specify `--broker` as well. A queue address
selects it directly. The usual live target options apply. Output defaults
to `--output table`.

For a nonempty batch, the CLI sends one `QueryConsumeQueue` (321) request
to the selected Broker to read the queue index. It then sends one
`ViewMessageById` (33) request per physical offset to that same Broker.
Reading 10 messages takes 11 RPCs and reading 32 takes 33. The per-message
requests add no NameServer calls. Include discovery, queue statistics and
any timestamp lookups in `--max-calls` as well. If the remaining budget
cannot cover the batch, `tail` stops before reading the index.

Start at `--offset` or filter by message storage time with `--from` or
`--to`. Time bounds are inclusive and cannot be combined with `--offset`.
Use today's local `HH:MM` or `HH:MM:SS`, a timestamp with an explicit offset,
or a duration such as `-10m` relative to the time the command starts.
With `--from`, reads start at that time. Otherwise `tail` returns the newest
messages up to the upper bound. `tail` does not accept `--at`.

Even under `ROCKETMQ_ADMIN_CEILING=read`, `--body` displays message contents.
The stored messages in a batch may total at most 16 MiB. The CLI escapes
control characters in uncompressed UTF-8 text. For compressed or binary
bodies it prints `hex:` followed by the stored bytes in hexadecimal without
decompressing them. Use `--body` only where sensitive data can be shown
safely, including in JSON output.

### Explain lag in a consumer group

Run `rocketmq-rs why east-test:group/order-service` to check up to three
business topics, largest observed backlog first. The report lists the topics
it checked and any it skipped. Use `--topic OrderCreated` to pick one.
All reads share the query budget of 200 calls by default.

In this two-Broker test, consumption is disabled on `broker-b`. That explains
both the concentration of lag and the delay. The slow-consumer setting can
explain how consumption was disabled, but it cannot identify who changed it.
There is no matching recording in this example.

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

With `broker-a` stopped, the same command keeps the positive finding and
exits 70. These lines show the missing retry evidence and the single next read.

```text
UNKNOWN  retry_queue_growing  [OrderCreated] retry_topic_stats 1/2 Brokers answered, broker-a (did not return a usable reply)
Next  rocketmq-rs get broker/broker-a --context east-test
```

The default report shows two exclusions and their thresholds. Use `--all`
to list every exclusion. Rules whose prerequisites do not apply are omitted.
The command runs no updates. Before using `consumer updateSubGroup` or
`topic updateTopic`, review the full configuration. Omitted settings can reset
to defaults.

```bash
rocketmq-rs why east-test:group/order-service --topic OrderCreated --all --output json --fail-on cause
```

In JSON, check `data.causes` and each cause's `explains` list. Compare
`data.ruledOut` with `data.ruledOutTotal` and inspect `unknown` before
using `next[0].argv`. A complete diagnosis exits 0 even when it finds a cause.
`--allow-unknown` preserves missing evidence and changes a partial exit to 0.
With `--fail-on cause`, a cause takes precedence and returns 1 in both cases.

### Follow growing lag through recovery

Start in the parent directory of your private `flight.rmqrec` recording.
Replace `prod` with your registered context. Review and copy each command
after `Next` separately. The CLI never runs it for you.

```bash
rocketmq-rs ls queues --on prod:group/order-service --where 'growth > 0'
```

1. If queues are growing, follow `why` for the group. A complete live
   diagnosis of `consumption_disabled` can suggest `diff` with
   `--from flight.rmqrec@TIME`. The CLI fills in the actual sample time.
   The context, cluster, masters and group must match, and the recording
   must show consumption enabled earlier on the affected Brokers. Without
   that evidence, follow the suggested read to check the configuration
   or fill a gap. Automatic lookup skips recordings with more than 128
   directory entries, 64 MiB of segments or 8,192 rounds, and comparisons
   that exceed the default call budget. You can still choose an earlier
   sample explicitly with `diff --from`.
2. If a complete comparison with live data shows `consume_enabled`
   changed from true to false, run the suggested command on the machine
   that made the change. `rocketmq-rs ls ops --on prod:group/order-service`
   can suggest an `undo` preview with the full ID of a recent verified
   operation that disabled consumption. The newest entry must match
   the registered Broker addresses and change only this field.
3. Check the Brokers and fields in the preview. To restore consumption,
   run the separate `Apply` command with `--apply` and type the group name
   when prompted. Setting `ROCKETMQ_ADMIN_CEILING=read` hides the command
   and blocks writes. A call budget too small for the write also hides
   the example.
4. After the CLI verifies the restore, follow `wait` to check that lag
   stays below 100 for two minutes. Adjust the threshold to your service.

```bash
rocketmq-rs wait prod:group/order-service --until 'lag < 100' --hold 2m --timeout 15m
```

### Diagnose Broker health

```bash
rocketmq-rs why broker/broker-a -n 127.0.0.1:9876 --all
rocketmq-rs why east-test:broker/broker-a --fail-on cause --output json
```

Use a logical Broker name to check the master and its replicas. An optional
prefix such as `east-test:` selects a registered context. Instance IDs
(`broker/broker-a:0`), facets (`broker/broker-a/config`) and `--topic` are
invalid for this diagnosis.

The checks are read-only. They use the instance summary, Broker diagnostics
and HA replication status. The configuration comparison covers only
`send_message_thread_pool_nums`, `pull_message_thread_pool_nums`,
`flush_delay_offset_interval_ms` and `max_client_event_count`. A setting that
no instance reports is skipped. A Rust Broker has no thread pool sizes, for
example. In a registered context the CLI sends Broker queries only to the
pinned masters. If a check finds nothing on them but also needs the replicas,
the report lists it under `REPLICAS   not checked`, or `replicasNotChecked` in
JSON. Such a check is not ruled out and does not change the exit code. Use `-n`
to include the replicas. A pinned master that does not answer still leaves the
check unknown.

The report keeps confirmed causes alongside missing evidence. Use `--all`
to show every ruled-out rule. Inapplicable rules are omitted. A complete
report exits 0. A partial report exits 70, or 0 with `--allow-unknown`.
With `--fail-on cause`, a confirmed cause takes precedence and returns 1.

Live diagnosis with `-n` can identify a missing master. Recording needs
the master inventory when it starts. If a master disappears or moves during
a capture, recording continues. With `-n`, a replay then reports the missing
master. With a named context, `why` reports that the inventory does not match
the context, as it does live. Older recordings may lack the required reads.
Replay never contacts the cluster to fill gaps.

```bash
rocketmq-rs record broker/broker-a -n 127.0.0.1:9876 --once -o broker.rmqrec
rocketmq-rs why broker/broker-a --at broker.rmqrec --all
```

### Wait for recovery or watch a live object

Use `wait` to check that lag stays below a threshold. Use `watch` to see
the same group's lag on each round.

```bash
rocketmq-rs wait east-test:group/order-service --until "lag < 100" --hold 2m --timeout 15m
rocketmq-rs watch east-test:group/order-service --interval 10s
```

Both commands reuse one read-only session. Each round runs one query with
its own `--max-calls` budget. Starts are at least 10 seconds apart by default.
Set `--interval` to 2 seconds or more. Use whole seconds, minutes or hours
(`2s`, `2m`, `1h`). A lost connection makes the sample unknown and the next
round retries.

`wait` evaluates a strict SQL92 condition. Use the columns from
`ls groups --columns` for a group or scalar fields from `get` for other
addresses, including `group/order-service/config`. All rows for the object
must match. A false or unknown result resets the timer. Without `--hold`,
the first match succeeds. Otherwise, matching samples must span the hold
period before the required `--timeout`.

| Wait result | Exit code |
| --- | --- |
| The condition held long enough | 0 |
| The deadline passed with a false result or a hold still in progress | 75 |
| The last sample was unknown at the deadline, or none completed | 70 |
| You pressed Ctrl+C | 130 |

For scripts, `wait --output json` returns one result with `data.condition`
(`true`, `false` or `unknown` as a string) and `data.heldMs`. A running
`watch` refreshes the terminal. In a pipe or with `--output json`, it writes
one `rocketmq.admin/v1` JSON object per line (NDJSON). Check `data.sample`,
`data.rows` and `unknown` on each line. Ctrl+C stops the stream with 130.
The separate `watch lag` task still uses a fixed number of rounds.

### Record reads in a private directory

```bash
rocketmq-rs record east-test:group/order-service -o flight.rmqrec --every 10s --keep 2h
rocketmq-rs record group/order-service -n 127.0.0.1:9876 --once -o sample.rmqrec
```

Use a registered context or `-n`. The directory's parent must exist. The CLI
creates a private directory and prints the first sample's size and projected
hourly load. It then runs in the foreground until Ctrl+C (exit 130).
Use `--once` to stop after one sample. One writer owns a directory at a time.

A capture keeps the master addresses it found at the start and never contacts
others. When the registered masters change, the CLI prints one `WARNING` with
the Broker names. To follow the new addresses, restart the same command with
the same directory. For a named context, update its masters first. Each restart
begins a new segment, and replay uses the addresses recorded in the segment it
reads.

The interval defaults to 10 seconds and retention to two hours. Use positive
whole durations in `s`, `m` or `h`. Slow rounds skip ticks. All targets share one
cluster and the same `--max-calls` budget per round (default 200). The CLI drops
old segments when the directory exceeds `--max-size` (default `1GiB`). Supply
bytes or use the suffix `KiB`, `MiB` or `GiB`.

The v1 JSON Lines files omit message bodies, property values and credentials.
They contain real object names, physical message IDs and Broker addresses.
Keep the original directory private. The read ceiling permits this local write.

### Replay an incident offline

Use `--at` with a recording directory or a single private v1 file. To see
which queues were falling behind at 10:42 and why, run both queries against
the same recording.

```bash
rocketmq-rs ls queues --on group/order-service --at flight.rmqrec@10:42 --where 'growth > 0'
rocketmq-rs why group/order-service --at flight.rmqrec@10:42
rocketmq-rs get group/order-service --at flight.rmqrec@-10m
rocketmq-rs refs group/order-service --at flight.rmqrec --output json
```

Omit the time to use the latest sample. `@-10m` means ten minutes before
the last recorded read. The CLI interprets `HH:MM` and `HH:MM:SS` in the
local time zone. If the time occurs more than once, include the date and
offset, for example `flight.rmqrec@2026-12-14T10:42:00+08:00`.

The first table line, `AT … (recorded)`, shows the actual sample time.
JSON output stays a single object with an RFC 3339 timestamp in
`scope.recordedAt`. If a required read is absent or more than two sampling
intervals old at the requested time, the CLI reports `not recorded` and
exits 70 even with `--allow-unknown`. It never queries a live cluster to
fill a gap.

Replay needs no credentials and ignores live target environment variables.
It rejects `-n`, `--context`, `--context-file` and `--cluster`. An address prefix
must match the recorded context. Write commands reject `--at`. Use
`snapshot` for legacy snapshot files.

### Share a redacted recording

```bash
rocketmq-rs record pack flight.rmqrec -o incident.rmqrec --from 10:30 --to 10:45 --redact
```

`record pack` copies complete rounds from a recording directory into a
single private v1 file. The file stays fixed as the source directory
rotates. Choose a new output path each time. The CLI refuses to overwrite
an existing file. One file holds one set of master addresses. If they changed
within the range, the CLI prints the two bounds to use for separate files.

Optional `--from` and `--to` bounds include both endpoints and apply to
the round's sample time. Use local `HH:MM` or `HH:MM:SS`, a full timestamp
with a time zone offset, or a duration such as `-10m` relative to the last
recorded read. Packing does not accept `--at`.

Use `--redact` before sharing. Each Topic, group, Broker name and address
gets a consistent alias throughout the file. The CLI scans the result again
and discards it if any original name or address remains. Without `--redact`,
the original identifiers remain visible. Each pack gets a fresh mapping.
The scan matches bytes, so a name that also occurs in a fixed schema field
can prevent the file from being published.

Transfer only the redacted file over a private channel. Restrict it to
the receiving user (mode `0600` on Unix). The recipient needs no cluster
credentials or keys. Replace `group/GROUP_ALIAS` with the group address
printed by `record pack` to run these queries offline on the other machine.

```bash
rocketmq-rs why group/GROUP_ALIAS --at incident.rmqrec
rocketmq-rs ls queues --on group/GROUP_ALIAS --at incident.rmqrec --where 'growth > 0'
```

### Compare two observations

Use the same object address as for `get`. The examples compare a recording
with the live `prod` context, two points in one recording, and group
configuration across two registered contexts.

```bash
rocketmq-rs diff prod:group/order-service --from flight.rmqrec@10:30
rocketmq-rs diff group/order-service --from flight.rmqrec@10:30 --to flight.rmqrec@10:42
rocketmq-rs diff group/order-service/config --from context:east-test --to prod: --output json
```

Specify the left side with `--from` (required) and the right with `--to`.
Each accepts `live`, a named context (`context:NAME` or `NAME:`) or a recording
path with an optional `@TIME`.
The right side defaults to the live target selected by the address prefix
or target options. For a recorded right side, use either `--to` or `--at`.
Two recorded sides need no network. Use `--max-calls` to limit the read budget.

Exit 0 means the observations match. Exit 1 means they differ. If either
side has an unknown value, `diff` reports `cannot compare` and exits 70 even
when other fields differ. It does not accept `--allow-unknown`.

If the object exists on one side only, the first row is `exists` with `true`
and `false`, and `diff` exits 1. If both sides confirm that it is missing,
`diff` exits 70. Check the name in that case.

### Preview configuration changes

Use `rocketmq-rs set` to preview one or more `field=value` pairs. It opens
a read-only session and works under `ROCKETMQ_ADMIN_CEILING=read`.
The preview skips confirmation, leaves the cluster unchanged and creates
no operation record. Only `--apply` can change the source cluster, so
`catalog` lists the effect of `set` as `write`.

```bash
rocketmq-rs set prod:topic/OrderCreated perm=4
rocketmq-rs set prod:group/order-service retry-max-times=8 consume-enable=true --broker broker-a
rocketmq-rs set prod:broker/broker-b/config auto-create-topic-enable=false --output json
rocketmq-rs set prod:group/order-service mode=pop pop-share-queue-num=2 --topic OrderCreated
```

Select a registered context with an address prefix, `--context NAME` or
`ROCKETMQ_ADMIN_CONTEXT`. Use `--context-file PATH` for another
private context file. `--cluster NAME` must match the registered cluster.
Neither `-n` nor `NAMESRV_ADDR` can select a target for `set`. The
command reads live state only and rejects `--at`.

For Topic, group and consume mode settings, live previews and changes
default to all registered primary Brokers. To narrow the scope, repeat
`--broker NAME` for up to 64 distinct names. A Broker address selects only
that primary.
To preview N Brokers, allow `1 + 2N` calls for identity and state checks,
or `1 + N` for Broker settings. The default `--max-calls` is 200.

| Target | Fields |
| --- | --- |
| Topic | `read-queues`, `write-queues`, `perm`, `order`, `message-type` |
| Group | `consume-enable`, `consume-from-min-enable`, `consume-broadcast-enable`, `consume-message-orderly`, `retry-queues`, `retry-max-times`, `broker-id`, `which-broker-when-consume-slowly`, `notify-consumer-ids-changed-enable`, `group-sys-flag`, `consume-timeout-minutes` |
| `broker/NAME/config` | `auto-create-topic-enable`, `auto-create-subscription-group`, `broker-permission`, `default-topic-queues`, `message-index-enable`, `trace-topic-enable` |
| `broker/NAME` | [Temporary `log-level` with `--logger` and `--for`](#set-a-temporary-broker-log-level) |
| Group with `--topic NAME` | `mode` (`pull` or `pop`), `pop-share-queue-num` |
| Group with `--topic NAME` | [`offset=TIME` alone, across the full route](#rewind-and-restore-consumer-offsets) |

Use `true` or `false` for switches, 2–7 for permissions and 1–128 for
Topic queue counts. The supported message types are `normal`, `fifo`,
`delay`, `transaction` and `unspecified`. Set the consume mode separately
from group settings. A new override needs `mode` and defaults the share
count to 0. Omit the count on an existing override to keep its value.

The default `--output table` shows each Broker's current and requested
values and the first six hexadecimal digits of the plan digest.
For ordinary configuration fields, check `data.blocked` and the reasons under
`data.brokers`. A complete preview exits 0 even when the plan is `BLOCKED`.
An unsupported field or an explicit unsupported reply from a Java or
older Rust Broker can block the entire plan.
`data.applyAvailable` is `true` only for an unblocked plan with the read
ceiling unset. A denied or inconclusive Broker read returns `partial` and
exits 70. `set` rejects `--allow-unknown`. Invalid arguments or an attempt
to apply an unsupported change return 64.

### Rehearse a change on a local Broker

Use `set --rehearse` to try one change, or `lab` to keep a local cluster
running for inspection. Both read a registered source context and write
only to a disposable local cluster. `ROCKETMQ_ADMIN_CEILING=read` blocks both
commands because they write locally.

The separate `rocketmq-lab` worker runs a real NameServer and Broker in one
process on loopback. The Linux archive contains it and `install.sh` places it
beside `rocketmq-rs`. Cargo does not install it. From source, build both
packages in the workspace root and keep the two executables together.

```bash
cargo build -p rocketmq-lab -p rocketmq-admin-cli --bins
```

Use the newly built binaries for these examples. Replace `prod` with your
registered context. For Topics and groups, the CLI reads one pinned primary,
the first in Broker name order by default. Use `--broker broker-b` to
select a specific source, including for an offset rehearsal.

#### Try a single change

```bash
rocketmq-rs set prod:topic/Orders read-queues=8 --rehearse --broker broker-b --output json
```

The CLI creates a fresh lab, changes the local Topic, reads it back and
closes the lab. On success, `status` is `complete` and `data.rehearsed` is
`true`. Check `data.sourceBroker`, `data.before` and `data.after`.
The CLI rejects `--apply`, `--expect`, `--note` and `--review` with
`--rehearse`. To change the source, start a separate live preview and
review the current values on each target.

#### Keep a lab open

```bash
rocketmq-rs lab --from prod:topic/Orders,prod:group/orders --broker broker-b
```

Wait for `READY`. While the command runs, open another terminal. With a single
lab running, list Topics with `rocketmq-rs ls topics --on lab:`. For concurrent
labs, set `LAB_CONTEXT` to the private context file path printed by the lab
you want. With `--output json`, read `data.contextFile` and `data.sourceBroker`.

```bash
rocketmq-rs get lab:topic/Orders --context-file "$LAB_CONTEXT"
rocketmq-rs get lab:group/orders --context-file "$LAB_CONTEXT"
```

Press Ctrl+C in the first terminal to stop the lab and remove its files.

#### What a rehearsal checks

- A lab copies supported Topic and consumer group settings. It never
  imports source messages, consumer offsets or credentials.
- The worker can update the local NameServer order map for ordered Topics.
  For a live change, the source NameServer entries must already match.
  The rehearsal reads the source entry without changing it. If it differs,
  the output ends with `BLOCKED`, and `data.orderEntry.matches` is `false` in
  JSON. The local result remains valid and the exit code is still 0.
- Broker configuration rehearsals cover the six fields listed above.
  For consume mode, select a group and supply its Topic with `--topic`.
- Offset rehearsals require equal read and write queue counts from 1 to 16.
  Each local queue uses synthetic messages and a starting consumer offset
  of 1. Choose a past time. For a 16-queue Topic, use `--max-calls 400`
  to allow for queue setup, checks and readback. These results cannot
  predict production offsets or replay counts.
- Temporary log levels use signed requests from a fresh local account.
  The lab Broker restores the filter when the TTL expires.
- Treat results for a Java source as advisory. A single local Rust Broker
  cannot reproduce production performance, rebalancing, failover or disk behavior.

### Apply a reviewed change

These confirmation rules apply to configuration fields. [Consumer offsets](#rewind-and-restore-consumer-offsets)
require interactive confirmation with the group name and digest.

To change the retry limit for `order-service` to 8 on `broker-a` only,
start with a preview.

```bash
rocketmq-rs set prod:group/order-service retry-max-times=8 --broker broker-a --output json
```

Check the current value, requested value and Broker selection. Save
`data.digest` from the preview in the shell variable `REVIEWED_DIGEST`.
The next command applies the change.

```bash
rocketmq-rs set prod:group/order-service retry-max-times=8 --broker broker-a \
  --apply --expect "$REVIEWED_DIGEST" --note "CHG-42" --output json
```

- If stdin is a terminal, stderr must also be a terminal. Type the exact
  object name (`order-service` here), even with `--expect`. An empty or
  incorrect answer cancels the change and exits 130.
- If stdin is not a terminal, supply `--expect` with 6–64 hexadecimal digits
  from the start of the reviewed digest. A missing or stale digest exits 64
  before the CLI records an intent or writes to a Broker.
- Use `--note` for a short, non-sensitive ticket reference. Both `--note` and
  `--expect` require `--apply`. The read ceiling rejects `--apply` with exit 77.

The CLI recomputes the plan from live reads. Changing a selected field
invalidates the digest. Changing another group can advance the table
version without invalidating it.
After confirmation, the CLI saves the intent in the private operation log
before opening a write session. It groups Brokers by current configuration
and rechecks the pinned masters and current values for each group. Each
conditional write preserves the other fields on that Broker. The CLI reads
back the result from each Broker and saves the outcomes in the local log.
For a Topic with no explicit message type, the Broker can store the default
`NORMAL` explicitly. The effective type stays the same.

**The six Broker settings affect only the running process.** Preview and
execution reports include `data.runtimeOnly: true`. Read-back verifies the
live configuration. A restart reloads the Broker's startup configuration.

`--max-calls` must cover all checks through verification. Narrow the scope
with `--broker` if needed. The CLI never falls back to a legacy write. It
stops if the change would require rewriting the NameServer order map.

Exit 0 means all targets were verified or already matched. If execution
fails, the CLI stops and exits 70 without rolling back earlier changes.
Check `data.changed`, `data.unchanged`, `data.uncertain` and the per-Broker
results under `data.brokers` before retrying. An unchanged Broker received
no change from this command. It already matched, rejected the change or
was skipped. If `data.receiptSaved` is false, keep the full operation ID
and check the live values before retrying. Use `rocketmq-rs ls ops` or
`rocketmq-rs get op/7e91`, replacing `7e91` with `data.operationId` or a
unique prefix. Repeat `--context-file PATH` if you used a custom file.

### Set a temporary Broker log level

Preview `log-level` alone on a registered Rust primary. Omit `/config`.

```bash
rocketmq-rs set prod:broker/broker-b log-level=debug --logger rocketmq_broker::processor --for 15m
```

**Applying replaces the entire filter** with `info,rocketmq_broker::processor=debug`.
The level applies to all log targets starting with the chosen prefix, including
child modules. The CLI checks the prefix you enter. Review which child modules
it covers before enabling debug logs. Unmatched targets use `info` until the
Broker restores its startup filter.
Java Brokers lack this feature. The CLI never substitutes a permanent update.

- Enable Broker authentication and authorization. Set
  `logging.reload.enabled = true` and grant the operator access to
  runtime information and `UpdateBrokerConfig`.
- In `[contexts.prod.credentials]`, set `access_key_env` and `secret_key_env`
  to environment variable names. Keep secrets out of the file. The Broker
  must accept `HmacSHA256` signatures. Use verified TLS in production.
  For exit 77, check `ROCKETMQ_ADMIN_CEILING=read`, both Broker security
  settings, the AccessKey and the operator's permissions.
- Choose `info` or `debug` for 60–900 seconds in whole seconds or minutes.
  The CLI checks the duration and lower-case `rocketmq_broker::` module path
  locally. Paths may contain up to 128 bytes and must exclude protected
  names such as `auth`, `message` and `store`.

With `--output json`, check `data.applyAvailable` and `data.reason`.
Allow 2 calls for preview or 8 for execution with `--max-calls`. Add
`--apply` and type `broker-b` at the prompt. Scripts use the reviewed
`data.digest` in `--apply --expect "$REVIEWED_DIGEST"`. Use `--note` only
with `--apply`.

Coordinate with other operators. The CLI stops if it sees an active
override, including on its final check before the single write. The Broker
cannot combine this check and write atomically. The CLI reads back the
operation ID, full filter and expiry. If verification is uncertain (exit 70),
check the live filter before retrying. The CLI never retries.

Use `rocketmq-rs ls ops --on prod:broker/broker-b` or `rocketmq-rs get op/ID`.
Only verified receipts include the expiry reported by the Broker. After that time,
`restored automatically` reflects the local clock and receipt. If the clocks
differ, the Broker restarts or a restore fails, repeat the preview to check
the live level. Temporary logging has no `undo`.

### Undo a verified change

For [consumer offsets](#rewind-and-restore-consumer-offsets), stop the group before undo.
For configuration changes, follow the field checks below.

Use the operation ID or a unique prefix from `ls ops`. Run the preview on the
machine that recorded the change, with the same `--context-file PATH` if you
specified one. The CLI checks the recorded context, cluster and pinned
Brokers. Optional `--context` and `--cluster` must match that record.

```bash
rocketmq-rs undo op/7e91 --output json
```

If the change partly succeeded, `undo` targets only Brokers with verified
writes. Check `data.excluded` for the rest. A missing receipt prevents undo.
Inspect the live values with `rocketmq-rs get op/7e91` in that case.
`data.comparisons` shows the three-way check for each field that actually
changed on each Broker.

| Current value | Decision |
| --- | --- |
| Matches the value the operation wrote | Restore that Broker's previous value. |
| Matches the previous value | Skip this field. |
| Matches neither | Stop the entire plan and show the previous, written and current values. |

Other fields retain their current values. An edit to another group can change
the table version without blocking undo. If `data.applyAvailable` is true,
save the undo preview's `data.digest` as `UNDO_DIGEST` before applying.

```bash
rocketmq-rs undo op/7e91 --apply --expect "$UNDO_DIGEST" --note "CHG-42" --output json
```

Scripts require `--expect`. At a terminal, type the exact object name, such as
`order-service`. Like `set`, each undo uses conditional writes and per-Broker
read-back. Use the new operation ID to reverse the undo. You cannot undo
`new`, `rm`, `run` or the creation of a consume mode override.

#### Drain added queues before shrinking

For example, if an expansion from 8 to 16 queues left unread messages in
queues 8–15, preview the staged plan with `rocketmq-rs undo op/8c20`.
Pause producers throughout the change. A producer using a cached route or an
explicit queue ID can still send to a retiring queue after step 1.

1. Preview `rocketmq-rs undo op/8c20 --step 1` to reduce the write queue count to 8.
   Apply that step to advertise the smaller write queue count.
2. Keep consumers running. Repeat `rocketmq-rs undo op/8c20 --output json`
   and check `data.queues` until every group has drained queues 8–15.
3. Preview `rocketmq-rs undo op/8c20 --step 3` and apply it separately to
   restore the read queue count. The CLI checks again and refuses to shrink
   if any messages remain unread or the drain status is unknown.

For each write, repeat the corresponding `--step` command with `--apply`.
In scripts, pass that step's own reviewed digest with `--expect`.

### Rewind and restore consumer offsets

Pause the group's consumers during the change. Rewinding from 11,800 to 11,200
can replay messages at offsets 11,200 through 11,799. Restoring 11,800 before the
group catches up can skip unprocessed messages in that range.

```bash
rocketmq-rs set group/invoice-worker offset=2026-12-12T10:00:00+08:00 \
  --topic InvoiceIssued --context east-test --output json
```

Set `offset` separately with `--topic` and an RFC 3339 time with a known zone
and at most three fractional digits. The registered context must pin the
full readable route. For large plans, raise `--max-calls` to cover all checks.
Live offset previews and changes do not accept `--broker`.
Check `data.consequences` for each queue. The read-only `data.preview` matches
`rocketmq-admin-cli plan offset`. It never advances a committed offset.
A missing commit, pending reset, expired target or missing evidence from
even one Broker blocks the rewind. Java and older Rust Brokers may lack
the required offset proof. If the proof or conditional write support is
missing, the preview includes `data.legacyCommand`. Review the separate
command with `rocketmq-rs mqadmin-rs help resetOffsetByTime`. The CLI
never substitutes an unconditional reset.

Add `--apply` to the preview command to proceed. Optionally, save a private
review to a new file. Pass it to `--review` within five minutes to check it
against a fresh plan.

```bash
rocketmq-admin-cli plan offset --context east-test --topic InvoiceIssued \
  --group invoice-worker --rewind-to 2026-12-12T10:00:00+08:00 --save ./review.json
rocketmq-rs set group/invoice-worker offset=2026-12-12T10:00:00+08:00 \
  --topic InvoiceIssued --context east-test --review ./review.json --apply --output json
```

For rewind and undo, `--apply` requires a terminal on stdin and stderr.
Type the exact group name, one space and the six lowercase hex digits of
the current plan digest (`data.digest`), for example `invoice-worker 7c14e2`.
The CLI rejects `--expect` and `--yes`. If either stream is redirected,
the CLI exits 64 without reading stdin. At the prompt, pressing Enter alone,
pressing Ctrl+C or typing a wrong phrase cancels without writing and exits 130.

The CLI rebuilds the plan in the write session. A change in cluster identity,
route or queue positions before dispatch blocks all writes and exits 70.
Each Broker checks the expected offset on write. The CLI reads back each
changed queue. Exit 0 means every queue was unchanged or verified.
Writes across queues are **not atomic**. A failure stops further writes and
leaves earlier ones in place. Inspect `data.queues` after any error.

| Queue result | `applied` | Meaning and next step |
| --- | --- | --- |
| `unchanged` | `false` | No write or verification read. |
| `verified` | `true` | The read matched the target. Keep the operation ID. |
| `conflict` | `false` | The Broker rejected a stale position. Inspect the new value. Exit 70. |
| `unknown` | `null` | The reply was lost. Do not resend. Read live positions before making a new plan. Exit 75. |
| `unverified` | `true` | The Broker acknowledged the write. Retry only the read. Exit 70. |
| `not_sent` | `false` | An earlier failure or interruption stopped dispatch. An interrupt between queues exits 130. |

**Stop every client in the group before undo.** Replace `4a21` with the
operation ID or a unique prefix. Check the receipt, live offsets and undo
preview's `data.consequences` before confirming with the new digest.

```bash
rocketmq-rs get op/4a21
rocketmq-rs ls queues --on group/invoice-worker --context east-test --output json
rocketmq-rs undo op/4a21 --output json
rocketmq-rs undo op/4a21 --apply --output json
```

Undo covers only verified writes, even after partial success. A matching live
value cannot replace a receipt. The CLI skips queues already restored. It
blocks the whole undo if a position matches neither recorded value, if a
target has expired or if it cannot confirm the group is offline. When a reset
marker is pending, the CLI also reads the position a consumer would see.
It must match the committed table entry for an offline restore to proceed.

### Create a Topic or consumer group

`new`, `rm` and remote `run` commands require a registered context and preview
by default. This example copies the basic settings of `Orders` from `prod`
to `east-test`. Register both contexts first.

```bash
rocketmq-rs new east-test:topic/OrdersCopy --like prod:topic/Orders --output json
```

Review `data.brokers` and check that `data.applyAvailable` is true. Save this
preview's `data.digest` as `REVIEWED_DIGEST`. The next command creates the Topic.

```bash
rocketmq-rs new east-test:topic/OrdersCopy --like prod:topic/Orders \
  --apply --expect "$REVIEWED_DIGEST" --output json
```

Scripts must pass the reviewed digest with `--expect`. At a terminal, type
the exact object name (here `OrdersCopy`) even with `--expect`. Both `new` and
`rm` target all registered primaries by default. Repeat `--broker NAME` to
narrow the selection. `new` requires absence on each selected Broker, creates
conditionally and reads each result back.

- A new Topic defaults to 8 read and 8 write queues, `perm=6`, `order=false`
  and `message-type=normal`. A new group defaults to 16 retries.
- `--like` copies the basic fields listed under `set` from the same object
  kind. It matches Brokers by logical name. Without a match, the available
  sources must agree. Add `FIELD=VALUE` to override a default or copied value.
  Attributes, group retry policies, messages and offsets stay at the source.
  For `order=true`, apply checks the NameServer order map for every ordered
  target before the first write. If it would need changing, the batch stops.

For a batch, preview `rocketmq-rs new -f objects.yaml --output json`. Use a
YAML or JSON list of 1–64 unique targets in one context (up to 1 MiB).

```yaml
- address: east-test:topic/OrdersCopy
  like: prod:topic/Orders
- address: east-test:group/orders-copy
  fields: {retry-max-times: 8}
```

Review `data.items` and use the single batch digest. Each attempted object
gets its own intent and result. The batch stops on the first failure.

### Check usage before deleting

```bash
rocketmq-rs rm east-test:topic/OrdersCopy --output json
```

Check `data.usage` for live references. Online consumers, a Topic write in
the last 10 minutes or incomplete evidence block deletion. Brokers cannot
link producers to Topics, so `Producers unknown` alone does not block it.
To accept the risk, repeat the preview with `--even-if-in-use` and keep the
flag when applying that digest.

**Stop traffic first.** The CLI rechecks usage after confirmation, checks
each Broker's configuration before deletion and verifies absence afterwards.
The Broker has no atomic conditional delete. Deleting a Topic removes its
messages and offsets. Deleting a group removes its offsets. NameServer
routes may remain. Only basic settings can be rebuilt from the local plan.

### Run a one-off operation

Preview with `rocketmq-rs run send-check east-test:topic/OrdersCopy`. Applying
this check sends real messages. Choose the scope carefully.

| Arguments after `rocketmq-rs run` | Effect on apply |
| --- | --- |
| `clean-cq broker/NAME [--topic TOPIC]` | Clean all eligible queues on the Broker. `--topic` only checks the route. |
| `clean-topics broker/NAME` or `clean-log broker/NAME` | Clean unused Topic data or request expired CommitLog cleanup. |
| `reset-flush-offset broker/NAME:ID --offset N` | Set the primary flush offset on a replica (ID > 0). Consumer offsets stay unchanged. |
| `switch-timer broker/NAME --role F` | Switch to the file time wheel (`F`) or RocksDB timeline (`R`). |
| `lite-dispatch broker/NAME --topic TOPIC --group GROUP` | Trigger Lite dispatch for all clients in the group or add `--client-id ID` for one. `--topic` only selects the route. |
| `send topic/NAME --body TEXT` | Send one message. Optional flags include `--keys KEYS`, `--tags TAGS` and the pair `--broker NAME --queue N`. |
| `deliver topic/NAME --message-id ID --group GROUP --client-id CID` | Use the physical message ID. The CLI checks the stored Topic and owner before requesting delivery. The client may process the message again. |
| `send-check topic/NAME`, `send-check broker/NAME` or `send-check cluster/NAME` | Defaults to `--count 2 --size 128` (bytes). Topics require at least two messages. A cluster sends the count per primary. A Broker sends one extra warm-up message. |

`run elect broker/NAME` and `run clean-metadata controller/NAME` only preview
the compatible command in `data.legacyCommand`. Changes to users, ACLs,
Controller settings, NameServer settings or keys, `set topic/NAME/order`
and removing cold data flow limits also stop at the preview.
`run clean-ops` immediately cleans old local records.

There is no automatic retry, rollback or undo. If a result is unknown,
check `rocketmq-rs get op/ID` and the target before repeating a command.

### Read JSON results in scripts

Use `catalog` offline to discover what the installed binary supports. Its
`data` object lists verbs and their effects, options, filter columns and
their call costs, units and exit codes. The first three examples run locally.
The last one uses the registered `east-test` context.

```bash
rocketmq-rs catalog --output json
rocketmq-rs ls groups --columns --output json
rocketmq-rs ls groups --explain --where "lag > 10000" --output json
rocketmq-rs ls groups --context east-test --where "lag > 10000" --allow-unknown --output json
```

Before reading `data`, verify that `schema` is [`rocketmq.admin/v1`](schema/rocketmq.admin-v1.schema.json)
and `operation` matches the command you ran. The first three commands return
`status` of `local` and exit with 0 on success. Look in `data.columns` for
column definitions and `data.plan` for the call estimate. For `--show-target`,
check `scope` for the selected target. For live `ls`, `get` and `refs` queries,
inspect `scope` and `data.rows` together.

| Query result | `status` | `exitCode` and process exit |
| --- | --- | --- |
| All required reads completed | `complete` | 0 |
| Some reads were inconclusive | `partial` | 70 |
| Same partial result with `--allow-unknown` | `partial` | 0 |

Use `--allow-unknown` only if your script can work with incomplete results.
In this [partial group query](schema/examples/preview-ls-partial.json),
the flag would change the exit code from 70 to 0 and preserve the unknowns.
Fatal errors still return a nonzero code.

Each entry in the top-level `unknown` array gives the `subject` and `reason`
for a gap. Each `next` suggestion includes `why`, `effect` and an `argv`
array starting with `rocketmq-rs`. The effect is `read` for queries such
as `diff` or `wait` and `preview` for `undo`. `next` never includes `--apply`.
Review the target and arguments before following a suggestion. Pass each
argument separately to a trusted executable. Never evaluate the array as shell code.

### Restrict a shell to read commands

Use an account with read-only permissions on the cluster. For an additional
local check, set `ROCKETMQ_ADMIN_CEILING=read` in the shell running the CLI.

```bash
export ROCKETMQ_ADMIN_CEILING=read
rocketmq-rs --show-target --context east-test --output json
```

In PowerShell, set `$env:ROCKETMQ_ADMIN_CEILING = 'read'`. Only `rocketmq-rs`
accepts commands in this mode. It allows previews of `set`, `undo`, `new`, `rm` and
remote `run`. You can also use `ls`, `get`, `refs`, `why`, `wait`, `watch <address>`,
`record`, `record pack`, `diff`, `tail`, `catalog`, `completion`, `--show-target`,
help and version information. Writes (including `run clean-ops`), older
tasks and compatibility entry points such as `mqadmin-rs` and
`rocketmq-admin-cli` exit with 77 before opening a session. Any value other
than `read`, including an empty string, returns 64. With the variable unset,
existing commands keep their output and exit codes.

### Complete commands and object names

Load the script generated by your installed `rocketmq-rs` once per shell
session. In Bash, run the following command.

```bash
source <(rocketmq-rs completion bash)
```

In PowerShell, save and load the script in a directory you control.

```powershell
rocketmq-rs completion powershell | Set-Content -Encoding utf8 .\rocketmq-rs-completion.ps1
. .\rocketmq-rs-completion.ps1
```

`--generate-completion` is an alias for `completion`. Command and option
names come from the generated script. With a default target selected, type
`rocketmq-rs get group/ord` and press Tab to look up matching group names.
The script calls the internal `__complete` command for read-only lookups of
group, Topic and Broker names. Each lookup has a 300 ms budget and returns
no candidates or diagnostics on timeout.

## Use Java command names with mqadmin-rs

When the release workflow includes crate publication, its GitHub Actions
artifacts include `rocketmq-admin-cli-<version>-<host>.tar.gz` for the Linux
runner. Extract the tarball with a tool that preserves hard links.

The Admin CLI release archive contains `bin/rocketmq-admin-cli` and a hard link
named `bin/mqadmin-rs`. `bin/rocketmq-lab` is a separate program. Keep Java's
`mqadmin` on your PATH alongside them. A local copy named `mqadmin` also
enables flat commands, so check which executable a script will run before
using that name.

```bash
mqadmin-rs consumerProgress -g order-service -n 127.0.0.1:9876
mqadmin-rs help consumerProgress
mqadmin-rs topicRoute --help
```

Flat command names ignore case. Help shows the corresponding domain and command,
for example `consumer consumerProgress`. The usual domain paths still work.
`consumer` and `producer` select their flat command unless the next word is a
child of that domain. The `rocketmq-admin-cli` executable keeps its existing syntax.

Check each command's flags and output before reusing a Java script. For example,
`updateSubGroup` prints a Rust structure. `addBroker` and `removeBroker` require
Java's BrokerContainer. Run each Rust Broker as its own process.

After `cargo install`, create the link beside the binary in your Cargo bin
directory. These examples assume the default install location and a filesystem
that supports hard links. No administrator rights are needed in a writable
directory. Recreate the link if an upgrade replaces the binary.

On Linux, run the following commands.

```bash
cd "${CARGO_HOME:-$HOME/.cargo}/bin"
ln rocketmq-admin-cli mqadmin-rs
```

On Windows, use PowerShell.

```powershell
$bin = Join-Path $HOME ".cargo\bin"
if ($env:CARGO_HOME) { $bin = Join-Path $env:CARGO_HOME "bin" }
New-Item -ItemType HardLink -Path "$bin\mqadmin-rs.exe" -Target "$bin\rocketmq-admin-cli.exe"
```

## Select the scope of a Java-style command

| Command | Options and effect |
| --- | --- |
| `listAcl` | Filter by resource with `-r Topic:Orders`. Combine with `-s User:alice` to narrow the results further. |
| `updateBrokerConfig` | `-c` selects the cluster's masters. Add `-a true` to include replicas. A bare `-a` means true. `-a false` keeps masters only. `-b` always selects one address. |
| `resetOffsetByTime` | Use `-c CLUSTER` for a cluster or `-b ADDRESS -q QUEUE` for one queue. The single-queue form takes `-o OFFSET` or looks up a position using `-s TIME`. |
| `queryMsgById` | Supply physical IDs with repeated `-i` or a comma-separated list. `-c` checks the cluster or LMQ parent route. `-f` / `--bodyFormat` selects a charset. Use `-p false` to suppress body output. |

Use these read-only examples to inspect the options and check the Broker list before a change.

```bash
mqadmin-rs listAcl -c DefaultCluster -s User:alice -r Topic:Orders
mqadmin-rs updateBrokerConfig -c DefaultCluster -a true -k flushDiskType -v ASYNC_FLUSH --dry-run
rocketmq-admin-cli explain message queryMsgById --flags=-g,-d
```

**Before upgrading scripts**, add `-a true` to keep the previous cluster-wide
configuration update behavior. Java 5.5.0 checks whether `-a` is present, so omit
it entirely for master-only updates across both tools.

For `queryMsgById`, use `-t TOPIC` when selecting a cluster or delivering a
message. Native lookups still accept a legacy charset such as `-c ASCII`.
Use `--cluster` for a cluster named like a charset and `-f` or `--charset` for
the encoding. The Java entry point always interprets `-c` as the route selector.

For a logical message queue (LMQ), specify both the exact queue and its parent,
for example `mqadmin-rs queryMsgById -t '%LMQ%$Orders$vip' -c Orders -i "$ID" -p false`.
Single quotes keep the shell from expanding the dollar signs. The CLI checks
the physical offset, the parent topic and the queue's entry in the dispatch list.
Resending a dispatched message requires selecting one LMQ. The producer writes
to its parent with only that queue as the logical destination.

**Delivery can run application code or create a duplicate.** `-g GROUP -d CLIENT`
delivers to one online push client. `-s true` resends the original bytes to the
topic with a new ID. `-u UNIT` selects the producer unit. The resend retains
business properties, keys and tags and drops stored delivery, transaction and
timer metadata. `-s false` does nothing. Both write modes ask for confirmation
when stdin and stderr are terminals. Enter cancels. `-y` or redirecting either
stream skips the question. After an error, check earlier IDs before retrying.

## Find a command and check its effects

```bash
rocketmq-admin-cli find lag
rocketmq-admin-cli find 消费堆积
rocketmq-admin-cli find topic topicRoute
rocketmq-admin-cli explain message queryMsgByUniqueKey --flags='-g,-d'
rocketmq-admin-cli explain broker updateBrokerConfig --flags='--dry-run,--yes'
```

`find` searches the local catalog. It ranks exact paths and command names first, then aliases,
English and Chinese task terms, and finally descriptions. It shows at most three results and a
help command. Searching never runs a match.

For `lag`, supply a nonblank group name to `consumerProgress -g` to check one group. A blank or
omitted `-g` can scan groups. `startMonitoring` scans groups for one round by default.
`skipAccumulatedMessage` changes offsets.

`explain` accepts a domain, a command or its alias, and optional comma-separated option names.
Omit values, credentials and message bodies. Required execution options may be left out.
Unknown, repeated or conflicting names fail without echoing the input. Neither discovery command
reads credentials or contacts the cluster.

Option values can change the scope. For `consumer consumer` and `consumer consumerStatus`,
a blank `-i` can query every client in the group. For `export rocksDBConfigToJson`, nonblank
remote addresses select broker export (`-n` also requires `-c`). If all remote addresses are blank,
`-p` and `-t` can select a local RocksDB read and a nonblank `-e` can overwrite a JSON file.

For `message queryMsgByUniqueKey` the arrow marks the selected combination. The table describes
what running the underlying command can do.

| Options | Possible effect |
| --- | --- |
| Neither | A query result can write the message body to a temporary file. |
| `-g` only | The query can still write the body file. |
| `-d` only | The query can still write the body file. |
| `-g` and `-d` | With a nonblank group and client ID, a push consumer may process the message directly. |

A blank group or client ID can return to the query path. Temporary body files go under
`rocketmq/msgbodys` in the system temporary directory.

### Check whether a consumer group exists

When `consumer consumerProgress -g GROUP` has no rows or `connection consumerConnection -g GROUP`
reports no online client, the CLI checks the group list on every master. Set `NAMESRV_ADDR`
for discovery even with `-b`. The specified Broker must appear in the discovery results.
Reading the list avoids creating a group when its name is misspelled. With `-t` or `-c`,
an empty progress result applies only to the selected scope.

| Observation | Exit code | Next step |
| --- | ---: | --- |
| Group exists with no committed offsets | `0` | Check the first commit before interpreting lag. |
| Every master answered and none lists the group | `66` | Check the group name and cluster. |
| Group exists with no online client | `66` | Check client startup and registration. |
| Discovery or a master list was incomplete | `70` | Check connectivity and list permissions, then retry. |

Scripts that previously treated exit `64` as an offline consumer should handle `66`.
Non-empty results keep the existing table format.

### PowerShell completion

Generate and load the completion script once per session.

```powershell
rocketmq-admin-cli.exe --generate-completion powershell | Set-Content -Encoding utf8 .\rocketmq-admin-cli.ps1
. .\rocketmq-admin-cli.ps1
```

For `rocketmq-admin-cli`, Tab completes the bare command and its `.exe` form from
static names and choices such as `--perm` values `2`, `4` and `6`. This script
never launches the CLI or queries a Broker.

## Review the target and check read access

Use `~/.config/rocketmq/contexts.toml` on Linux or `%USERPROFILE%\.config\rocketmq\contexts.toml`
on Windows. Both commands also accept an absolute local `--context-file` path. Choose a private
directory. Keep the UTF-8 file at or below 64 KiB and use a regular file without symlinks or
reparse points.

- On Unix, use an owner-only file such as mode `0600`. The real and effective user must match the owner.
- On Windows, the process user must own the file. Allow access only to that user, SYSTEM and
  Administrators. Review inherited grants in the file's Advanced Security settings. A missing
  DACL, an unsupported access entry or a grant to another principal fails the check.

Replace the example hosts and logical master names with independently verified endpoints.
Choose an existing topic whose route includes exactly these masters.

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

`context show` reads the file locally before starting a client. It reports references as configured
without reading credential values. `doctor` contacts the selected environment. Neither command
accepts an address override or changes the selection rules for domain commands.

- Define 1–32 contexts with distinct names, including when compared without case. Select the exact
  name. Each context requires one NameServer, an expected cluster, a route topic, an explicit TLS
  policy and 1–64 distinct master names and endpoints. Invalid definitions reject the entire file.
- Use `tls = "required"` with a CLI built with `cargo build -p rocketmq-admin-cli --features tls`.
  The check verifies the server certificate, disables test mode and ignores the implicit TLS properties
  file. The client pool rejects reuse of a TLS connection under a different TLS configuration.
  A missing feature or failed handshake stops the check. `tls = "disabled"` explicitly selects
  plaintext. It is never a fallback.
- The credentials table accepts only distinct uppercase environment variable names. Set both key
  references and optionally a token reference. A missing or blank referenced value stops `doctor`
  before any RPC. Omit the entire credentials table for anonymous reads. The legacy ACL variables
  are ignored unless explicitly referenced.

The read-only session requests cluster membership (106) first. If another broker or replica in any
cluster claims a configured master address, the check stops before the topic route lookup (105).
Only after both replies agree on cluster, broker names, ID-zero addresses and queue owners does it
request runtime metadata (28) once per configured master. If a reply includes `brokerRole`, only
`ASYNC_MASTER` and `SYNC_MASTER` count toward coverage. Older brokers may omit this field.
A contradictory reply counts as a successful read but leaves the target unverified.

The budget is two reads plus one per master, with a two-second cap per read and eight seconds
overall for the checks.
The report separates attempted and successful reads from identity verification. It shows missing
coverage and distinguishes permission denial, timeout and unattempted reads.

These checks use decoded SDK replies from this session. They do not validate raw wire data,
send probe messages or test write access. A match cannot authorize a later operation.
Stop before making changes if identity or coverage is incomplete.

## Diagnose lag with two samples

After configuring the private context above, pick one consumer group and one business topic.
These examples run unchanged in Bash and PowerShell.

```sh
rocketmq-admin-cli diagnose lag --context east-test --group order-service --topic OrderCreated --samples 2 --interval 10s --why
rocketmq-admin-cli diagnose lag --context east-test --group order-service --topic OrderCreated --output json
```

Use `--context-file` for an alternate absolute path. Both reads use the same session, credential
references, TLS policy and pinned masters as a context check. The requested business topic replaces
the doctor route topic for this run. No doctor probes, messages, file writes or offset changes occur.

Only two samples are supported. The default interval is 10s and accepts whole seconds from 1s to
60s. The second sample waits for both the interval from the first start and the end of that sample.
Rates use the measured monotonic interval. Each round allows 8s, each RPC 2s and the whole observation
the interval plus 16s. Ctrl+C or a detected closed output pipe stops further sampling. Shutdown
still waits for owned resources. Each round verifies discovery and two routes, then queries at most
64 pinned masters and verifies ambiguous zeros with up to 128 extra reads. It retains at most
10,000 queue rows. The report includes at most 16 failure details, with per-round counts. The warning `failure_details_truncated` signals omitted failures
independently of row truncation. When the first round omits details, sampling stops to avoid
repeating a potentially denied read. Only an explicit denial produces exit 77.

| Reading | Interpretation |
| --- | --- |
| [Complete](schema/examples/diagnose-lag-complete.json) | Group lag fell from 1,000 to 900 in 10s. Broker B queue 4 grew from 100 to 600 (+50/s). The broker advanced 540 offsets and the consumer committed 40. This queue holds 66.7% of current lag. |
| [Partial](schema/examples/diagnose-lag-partial.json) | Broker B timed out. The latest subtotal is 300 on A. Its measured queue rate is still useful. The group total, rate, ranking and shares are unknown. |
| [Snapshot only](schema/examples/diagnose-lag-snapshot.json) | B's commit fell from 3,200 to 3,100. Latest lag is 740 there and 1,040 overall. Check for resets or route changes and start a new comparison. |

Lag is the broker offset minus the committed offset. Missing or unverified values stay unknown.
In-flight offsets need independent evidence. A copied pull offset cannot establish zero in flight.
`rows` shows up to three queues. Only positive growth in a complete comparison receives a rank.
`omittedRows` counts display omissions. `coverage.truncated` indicates a collection limit.
`missing_queues` means a broker reply omitted expected queues. `uncommitted` means a returned
queue has no recorded commit. Warnings summarize both rounds and do not map to failures by index.
Offsets, signed deltas and totals (up to u128) are decimal strings. Rates use offsets per second,
and `share` and `changeRatio` are fractions. The observations alone cannot identify a cause.

## Share a redacted lag diagnosis

Run from the CLI crate directory. The [before](schema/examples/snapshots/before.json) and
[after](schema/examples/snapshots/after.json) examples work without a context, credentials,
a mapping key or network access. Both commands accept `--output json` and `--why`.

```sh
rocketmq-admin-cli snapshot diff ./schema/examples/snapshots/before.json ./schema/examples/snapshots/after.json
rocketmq-admin-cli snapshot replay ./schema/examples/snapshots/partial.json --why
```

The diff matches queues by masked cluster, group, topic, broker and queue ID. It compares
the latest observation of each window. In the examples, `sample-01` and `sample-02` are
10 seconds apart. Queue 4 on A recovers by 600, queue 4 on B grows by 500 and total lag
falls from 1,000 to 900. Check `data.utcDeltaMs` for the UTC difference. Cross-file rates
and `intervalSeconds` are null because the two producers need not share a monotonic clock.
The [incompatible example](schema/examples/snapshots/incompatible.json) paired with
`before.json` returns 64. Different mappings, scopes, target fingerprints, layouts or
non-increasing UTC order cannot support a diff.

Replay recalculates both observations using the recorded start difference. The
[partial window](schema/examples/snapshots/partial.json) returns 70. Broker B timed out,
so observed lag is 300 and the group total remains unknown. A backward offset suppresses
all changes and rates. Read `warnings` and `failures` before acting on a result.

### Save and hand off a window

1. Have a secret manager supply `ROCKETMQ_ADMIN_SNAPSHOT_KEY` to the writer process.
   Use 32 independent random bytes encoded as 64 hex digits. Never reuse an ACL credential.
   Writers need the same mapping key for compatible handoffs. Readers need only the files.
2. Choose a new filename in a trusted local directory on a filesystem supporting hard links.
   With the private context configured, run the command below. No file is created by default.
3. Check the exit status and `data.savedWindowId`. A partial diagnosis can still save both
   observations. Share only the snapshot through a trusted channel. The live report includes
   original scope names. Keep the key and live report out of the handoff.

```sh
rocketmq-admin-cli diagnose lag --context east-test --group order-service --topic OrderCreated --save "./case 01.json" --output json
rocketmq-admin-cli snapshot replay "./case 01.json" --why
```

The writer syncs a private file in the destination directory and publishes it without replacing
existing entries. Unix uses owner-only permissions. Windows uses a protected DACL for the user,
SYSTEM and administrators. Cancellation, detected disconnects, a missing second round or a
window without a measured lag prevent publication. Invalid mapping keys fail before any RPC.
File errors return 70. Both readers reject symbolic links, Windows reparse points, devices,
malformed or oversized input. Hard links to regular files are allowed. Redacted examples
can be read with normal repository permissions.

The `rocketmq.admin.snapshot/v1` JSON file uses `kind=lag` and `rules=queue-lag/v1`. The limit
is 8 MiB, two rounds, 64 sources, 10,000 retained rows and 16 failure details per round.
HMAC-SHA256 labels separate identity domains and bind the verified master endpoints and
routing layout. The file excludes original names, addresses, credentials, message keys,
bodies and arbitrary properties. Queue numbers, times and offsets remain visible and can
reveal traffic patterns. Restrict access and retain only as long as needed. Pseudonyms allow
correlation within a mapping. They do not authenticate the file. Snapshots cannot serve as
reviews, receipts or authorization for a change.

## Watch lag over a fixed window

Use the same private context, group and business topic as the two-sample diagnosis.
Both Bash and PowerShell accept these commands.

```sh
rocketmq-admin-cli watch lag --context east-test --group order-service --topic OrderCreated --rounds 6 --interval 10s --why
rocketmq-admin-cli watch lag --context east-test --group order-service --topic OrderCreated --output json
rocketmq-admin-cli watch lag --context east-test --group order-service --topic OrderCreated --output ndjson
```

The defaults are six rounds and 10s. Choose 2–60 rounds and 1–60 whole seconds. The last
scheduled start plus 8s must fit within 600s. Six 10s rounds start at offsets 0, 10, 20, 30,
40 and 50 seconds. There is no final interval wait. All rounds share one read-only session,
the same identity checks and the per-round request and queue limits above.

Each start uses a monotonic baseline. A slot occupied by a previous read or output is marked
`missing` with zero attempts. No catch-up requests run. A temporary read failure can be followed
by another scheduled round. An identity mismatch, explicit denial, missing business topic or
overflow of the round's failure details stops further reads. Ctrl+C stops dispatch and lets the
current read finish within its original timeout and the watch deadline. Closed output stops
dispatch, returns 70 and is never retried. A slow receiver can delay delivery and cause missed
slots. Read stdout continuously.

In the [six-round example](schema/examples/watch-lag-complete.json), queue 4 on A drops from
900 to 120. Queue 4 on B grows from 100 to 820 across all five intervals. The group total
falls from 1,000 to 900 and then rises to 940. Its trend is mixed. Each chart row uses its
own scale. Compare absolute numbers across rows. The report shows up to three queues by
absolute net change, with peak lag as a tie-breaker. It tracks up to 10,000 queue histories
across the window. A queue first seen later keeps its earlier values unknown. A missed or
incomplete round, route change or backward offset suppresses the window trend. Use `--why`
to see gaps. Full snapshots with an unsafe comparison return `snapshot_only`. A partial
observation returns 70. Check the status even when the shell reports success.

### Validate a watch stream

Only `watch lag` accepts `--output ndjson`. Each flushed `round` record in the
[example stream](schema/examples/watch-lag.ndjson) has a one-based `seq` and `round`.
`data.scheduledMs` and `startedMs` are relative to the first start. `observedAtMs` is a
wall-clock timestamp in epoch milliseconds, encoded as a decimal string. `lagDelta` compares
adjacent rounds only. A missing value is `null`. The last record is the sole `summary`, written
after cleanup with the next sequence number, the recorded round count and `exitCode`.
Its payload matches the single JSON report. Top-level source counts describe the last slot.
Truncation covers the entire window. Each entry in `data.samples` preserves one slot's status,
coverage and data. A failed setup can produce a summary with zero rounds.

Run the [standard-library checker](examples/validate_watch.py) from the CLI crate directory
with Python 3.9 or later. In Bash, enable `set -o pipefail` to check the producer as well.
In PowerShell, use `python` if that is your Python 3 launcher.

```sh
rocketmq-admin-cli watch lag --context east-test --group order-service --topic OrderCreated --output ndjson | python3 -B examples/validate_watch.py
python3 -B tests/test_validate_watch.py
```

The checker accepts only a complete, internally consistent stream ending at EOF. It rejects
partial, cancelled and snapshot-only observations, missing or duplicate summaries, reordered
records, scope changes and inconsistent counts. Limits are 61 records, 64 KiB per line and
512 KiB total. Exit 70 means the stream cannot establish a complete trend. The check does
not authenticate the producer.

## Inspect one stored message

Use a named context and one business topic. This read-only command never saves a payload,
changes an offset or asks a consumer to process a message.

```bash
rocketmq-admin-cli inspect message --context east-test --topic OrderCreated --key ORDER_DEMO --group order-service --since 30m
rocketmq-admin-cli inspect message --context east-test --topic OrderCreated --unique-id PRODUCER_ID --group order-service --output json
rocketmq-admin-cli inspect message --context east-test --topic OrderCreated --physical-id 7F00000100002A9F000000000000002A --why
```

Choose exactly one selector. Replace the examples with your own values. Shell history and the
process list can retain command arguments.

| Selector | Verified evidence |
| --- | --- |
| `--key` | One exact space-delimited KEYS token using index K, even for a hexadecimal key |
| `--unique-id` | Exact producer UNIQ_KEY using index U |
| `--physical-id` | Offset ID whose encoded address is a pinned, routed ID-zero master. The example encodes 127.0.0.1 port 10911. The stored topic and physical ID must match. |

`--since` defaults to 30m. Use whole seconds, minutes or hours from 1s through 24h. The
window ends at the start of lookup. Index times are rounded to seconds, so the client
widens the lower bound by 999 ms and checks the exact stored timestamp on every returned
record. Discovery verifies the cluster, topic and pinned masters. Every candidate's stored
IP and port must match the responding pinned master. A DNS alias or NAT mapping that
prevents this check leaves that source unverified. The CLI never follows a returned address.
Coverage counts the business lookup sources. Each read has a two-second limit. The 60-second deadline includes
session startup and user input.

### Choose from the current list

The [candidate list](schema/examples/inspect-message-list.json) is sorted by UTC storage time,
newest first. Only table mode with terminal input and output prompts for a number.

```text
1  msg-01  2026-12-12T10:24:58.000Z  broker-a / Q04  offset 11963
2  msg-02  2026-12-12T10:21:17.000Z  broker-b / Q04  offset 3201
Select a message [1-2] >
```

Enter one number and press Enter. EOF or Ctrl+C cancels. With multiple matches, JSON and
redirected runs return the list without reading input or querying progress and traces.
A single result is selected automatically only with complete, untruncated lookup coverage.
For scripts, repeat the query with a known exact identifier. Numbers and labels are local to
one list. The linked JSON examples below each show a separate single-match lookup.

| Pick | Queue evidence | What it means |
| --- | --- | --- |
| [1 on broker-a](schema/examples/inspect-message-a.json) | 11,963 minus 11,800 leaves 163 offsets | The commit has not reached the record. Processing may be in flight. |
| [2 on broker-b](schema/examples/inspect-message-b.json) | 3,240 is beyond 3,201 | Progress passed the record. Confirm the business result in the application. |

A commit equal to the offset has gap zero and `passed=false`. A later commit has `gap=null`.
An uncommitted queue stays unknown. Without `--group`, the CLI skips the commit and
subscription reads. A subscription is a current observation on the selected broker.
An offline group can still have a commit.

Trace lookup uses the selected producer ID on `RMQ_SYS_TRACE_TOPIC`. An observed consumption
event must match the ID, group and time. A publication with that ID but a different topic
or physical offset ID makes attribution ambiguous, even across brokers. A failed trace
page stops further trace reads because its record count is unknown. Expiry, disabled
tracing and sampling gaps can leave no usable evidence. A missing trace topic and an
offline consumer can accompany a complete storage result. Business success stays unknown.

The protocol may transfer message bytes. The CLI skips application body decoding and
decompression. It masks identifiers and omits addresses, keys and arbitrary properties.
The CLI marks a page reaching 32 index entries, a list reaching 32 matches or a trace
reaching 128 records as truncated. The store caps index entries before deduplicating
physical offsets. Repeated keys and collisions between ordinary keys, producer IDs and tags
can fill this budget even when only one frame comes back. For business and trace reads the
CLI counts possible hits using the store's normalized 32-bit Java hash. It still requires
an exact match to include a candidate or trace. Even a page with no exact matches can
be truncated.

The 16 MiB transport limit includes the entire response frame and its header. A larger
frame can be dropped before inspection, leaving a source timeout with `lookupTruncated=false`.
The client also limits trace pages to 1 MiB and skips compressed trace data. Check status,
source coverage and failures alongside `lookupTruncated` and `traceTruncated` to assess completeness.

## Preview a consumer offset rewind

Use the [private context](#review-the-target-and-check-read-access) to pin the expected cluster
and every master. Supply the business topic explicitly. The optional `--expected-cluster` must
agree with the context. An explicit `--context-file` follows the same rules as `doctor`.

~~~bash
rocketmq-admin-cli plan offset --context east-test --topic InvoiceIssued --group invoice-worker --rewind-to 2026-12-12T10:00:00+08:00 --why
rocketmq-admin-cli plan offset --context east-test --topic InvoiceIssued --group invoice-worker --rewind-to 2026-12-12T10:00:00+08:00 --save ./review.json --output json
~~~

Each invocation takes a fresh set of reads. No offset is written and no input or confirmation
is required. Use RFC 3339 with `Z` or a known numeric offset and up to three fractional digits.
The example records the original value, 02:00 UTC and `1797040800000` ms. Local times, `-00:00`,
leap seconds and times before the Unix epoch are rejected.

| Queue | Verified commit | Lower-bound candidate | Planned | Change | Action |
| --- | ---: | ---: | ---: | ---: | --- |
| broker-a / Q00 | 11,800 | 11,200 | 11,200 | −600 | Rewind, check duplicate processing |
| broker-b / Q00 | 3,240 | 3,240 | 3,240 | 0 | Skip, unchanged |

A rewind can repeat application work. Confirm that handlers can tolerate duplicates. The 600
offsets in this [example report](schema/examples/plan-offset.json) do not establish a count of
successful business operations. The effective offset is the smaller of the verified commit and
the raw candidate. A higher candidate stays visible with `forwardBlocked: true` and the queue is
skipped. `plan offset` is read-only. To use the result with `--apply`, see
[Rewind and restore consumer offsets](#rewind-and-restore-consumer-offsets).

### Read evidence and compatibility

- Allow read access to cluster and topic discovery (106, 105), consumer offsets (14) and the
  timestamp search (29). Client setup can also discover NameServer addresses. Planning uses
  one session and at most 3N + 4 sequential reads, with two seconds per request and a 60-second
  command deadline. Cleanup can take longer. No update is sent to test access.
- The extended offset query reveals retention bounds. With ACLs enabled it needs **Topic GET**
  together with **Group SUB or GET**. A numeric allowlist entry for ordinary request 14 does
  not cover this probe. Existing trusted source-address exceptions still apply.
- With context credentials, the Admin client signs requests using `HmacSHA256`. Check that
  the selected servers use the same algorithm. The Rust Broker defaults to `HmacSHA1`.
  A mismatch can return 77 even when the account has the required permissions. Check the
  server's `signatureAlgorithm` and compatibility with other clients before changing it.
- Use a valid business topic and an unprotected consumer group. Retry, dead-letter and system
  topics, reserved groups and names containing dots are rejected before credential lookup.
  The Broker checks the target even with authorization disabled.
- The complete readable route must match the configured masters. Static topics, acting masters,
  incomplete or changed routes and scopes outside 1–1,000 queues block the batch. Each queue is
  read before and after a lower-bound search. Scope, master generation and commits must stay
  consistent. Both positions must be inside the retained range. A read is not a lock.
- Request 14 opts in with `setZeroIfNotFound=false` and `offsetPlanProbe=v1`. A supporting Rust
  Broker returns separate `offsetPlanProof` evidence for the same table used by conditional update
  338. An actual zero is valid. A pending reset, an absent commit, a negative sentinel or a value
  inferred from the minimum cannot establish a plan. Fixed ID-zero masters can attest support.
  Dynamic controller, DLedger and acting-master deployments cannot attest this version.
- A search can return the minimum if a timestamp cannot be read. A rewind to that boundary
  requires the same minimum and first retained store time before and after the search. The time
  must be at or after the requested instant. A verified boundary rewind includes `minimumTimestampMillis`.
  Missing, earlier or inconsistent evidence blocks the queue with `unverified_minimum`. An
  unchanged queue needs no such evidence.
- Upgrade all target Brokers before relying on eligibility. Older Brokers may provide an
  `observed` value without proof. In that case `current` and `effective` remain unknown and the
  batch is blocked. Coverage counts responding masters. Review each queue's `blocker` separately.
  Ordinary offset queries and legacy commands keep their existing contracts.

### Private review file

Only `--save` writes a file. A complete preview can publish one new owner-restricted local file
(Unix 0600 or a restricted Windows DACL). Choose an existing directory and an unused name.
Links and reparse points are rejected. An interrupted command before publication, a failed
write or a blocked plan cannot publish a review. Check the exit status and `savedReview`.

The [example review](schema/examples/reviews/scene-13.json) uses `rocketmq.offset-review/v1`
and expires five minutes after issue. It contains logical names, positions, stable target
fingerprints and the ordered differences. It excludes raw addresses, process generations,
credentials and live handles. Protect it separately from redacted snapshots. The full SHA-256
digest covers the compact ordered payload before `reviewId` and `digest` are appended.
The 12-character ID is for visual checks only. The comparison digest includes the route, master
generations, intent, verified commits and decisions. Normal high-water growth alone does not
change it. Always reauthorize, rebuild the plan and recheck retention before considering a
change. Neither digest authenticates a file or grants write permission.

## Task reports for terminals and scripts

`find`, `explain`, `context show`, `doctor`, `diagnose lag`, `snapshot diff`, `snapshot replay`, `watch lag`, `inspect message` and `plan offset` accept `--output table` (default), `--output json`
and `--why`. These options are scoped to each task. Existing domain commands and `show` keep their
own output and exit behavior.

```bash
rocketmq-admin-cli find lag --why
rocketmq-admin-cli explain message queryMsgByUniqueKey --flags=-g,-d --output json
rocketmq-admin-cli context show --context east-test --output json
rocketmq-admin-cli doctor --context east-test --output json
```

English tables stack labels below 80 columns. Use `--why` for match evidence, selected options
and skipped checks. JSON always includes the structured evidence, regardless of terminal width
or `--why`. Save the native exit status immediately with `$?` in Bash or `$LASTEXITCODE` in PowerShell.

After successful parsing, JSON mode writes one [versioned document](schema/rocketmq.admin-v1.schema.json)
to stdout even when configuration, checks or teardown fail. Invalid syntax or unsupported formats
such as NDJSON outside `watch lag` exit with 64, leave stdout empty and send a sanitized diagnostic to stderr.
A broken output pipe returns 70 without retry. Treat missing or incomplete JSON as a delivery failure.

| Status | Exit | Meaning |
| --- | ---: | --- |
| `local` / `complete` | 0 | Local inspection or all required reads verified |
| `planned` | 0 | All queues verified for a rewind preview, with zero remote writes |
| `blocked` | 70 | A rewind prerequisite could not be established for the entire batch |
| `snapshot_only` | 0 | Snapshots are known but comparison is unsafe |
| `invalid` | 64 | Invalid task input, context, required credentials or configuration |
| `not_found` | 66 | The topic is explicitly absent or all queried indexes returned QueryNotFound |
| `partial` / `failed` | 70 | Incomplete evidence, identity mismatch, setup or teardown failure |
| `timeout` | 75 | The check or sampling deadline expired without sufficient replies |
| `denied` | 77 | A required read was denied, even if another succeeded |
| `cancelled` | 130 | The running check was interrupted |

Run `--generate-completion` separately. Combining it with a parsed task returns `invalid` (64)
in the selected format and skips execution.

If interrupted, `doctor` keeps completed replies and verified masters. An `interrupted` read counts
as attempted with no result. A `not_checked` read never started. A missing master during discovery
is an `identity` failure. A replica detected by a runtime check is a `runtime` failure.
Rust callers matching `DoctorStatus` exhaustively must handle `DoctorStatus::Interrupted`.

In the [partial doctor example](schema/examples/doctor-partial.json), four replies arrived but
only one of two masters was verified. Inspect `coverage`, `warnings` and each failure's target,
stage and retryability. An unknown count is `null`. A measured zero is retained. Bounded counts
are integers, 64-bit offsets and cumulative counts use decimal strings, and rates are finite numbers
or `null`. Showing the [top three matches](schema/examples/find-lag.json) does not truncate collection.
The [effects example](schema/examples/explain-unique-key.json) uses canonical names. The
[scene 10 lag sample](schema/examples/diagnose-lag-partial.json) shows the minimal partial result.

JSON excludes raw addresses, paths, credential values and variable names. Logical context,
cluster, topic and broker names remain visible. Review these names before sharing a report.
Rust callers constructing `Commands::Find` or `Commands::Explain` now supply
`output: TaskOutput::default()` from `rocketmq_admin_cli::commands`, or include `..` when matching.

## Check for resets before updating a group or topic

`consumer updateSubGroup` and `topic updateTopic` send a full configuration. To keep an existing
setting, pass it explicitly. For example, use `-s false -r 3 -q 2` to disable consumption while
keeping three retries and two retry queues. To make a topic read-only and keep four read and
four write queues, use `-p 4 -r 4 -w 4`. Omitting the queue counts sets both to eight.

Before writing, the CLI checks each target Broker and lists omitted fields that would change on
stderr. If it cannot read a configuration, it warns that the current values are unknown and the
defaults will apply. Creating a missing object needs no warning. The check does not lock the
configuration against concurrent changes.

With `-c`, the CLI updates every registered master. If a Broker in the cluster has no master, a
`WARNING` names it and the others are still updated. Run the command again after its master
returns. `updateTopic -o true` stops before writing in that case, because the NameServer order
configuration needs an entry for every Broker.

When a warning appears and both stdin and stderr are terminals, press Enter to cancel or type
`yes` to continue. `-y` / `--yes` skips the question but keeps the warning. If either stream
is redirected the command proceeds without prompting, so scripts must still supply the settings
they want to keep.

## Confirm a deletion, cleanup or offset change

When both stdin and stderr are terminals, these commands ask about the object and scope
before contacting the service. Press Enter to cancel. Only an explicit `y` or `yes` continues.
Cancellation exits successfully without sending a change.

```text
$ rocketmq-admin-cli topic deleteTopic -t Orders -c east
Delete topic Orders from every Broker of east? [y/N]
```

| Domain | Commands that ask before execution |
| --- | --- |
| `topic` | `deleteTopic` |
| `consumer` | `deleteSubGroup` |
| `auth` | `deleteUser`, `deleteAcl`, `reconcile --apply` |
| `nameserver` | `deleteKvConfig` |
| `broker` | `cleanUnusedTopic`, `cleanExpiredCQ`, `deleteExpiredCommitLog`, `removeColdDataFlowCtrGroupConfig`, `resetMasterFlushOffset` |
| `controller` | `cleanBrokerMetadata` |
| `offset` | `resetOffsetByTime`, `resetOffsetByTimeOld`, `skipAccumulatedMessage` |

Use `-y` or `--yes` to skip the question in a terminal. If stdin or stderr is redirected,
the command proceeds without reading an answer. Check the target and permissions in your
script before invoking it. Redirecting stdout alone still allows the question on stderr.

Check the scope before answering. With `deleteSubGroup -c`, once deletion succeeds on
all masters, the CLI also tries to delete the group's retry and dead-letter topics. A
single-Broker deletion with `-b` skips that step. On a Rust Broker, deleting a group bound
to a Lite topic clears its offsets even without `-r`. Deleting a user also removes its ACL.
Deleting a topic clears its offsets and can remove related POP retry topics. After all
master deletions succeed, the CLI removes the topic route from the NameServer.

`cleanExpiredCQ --dry-run` skips confirmation. For a live cleanup, a topic filter selects
Brokers and cleanup covers all topics on those Brokers. On the Rust Controller,
`cleanBrokerMetadata -l` targets the whole replica set for the named Broker, including
live replicas. Supplying a cluster or replica IDs does not narrow that cleanup.

## What a dry run checks

| Command | Preview flags | Reads allowed during preview | Skipped action |
| --- | --- | --- | --- |
| `topic updateTopicList` | `--dry-run` | Only the local JSON or YAML file and target arguments. No cluster lookup. | No topic updates. |
| `broker updateBrokerConfig` | `--dryRun`, `--dry-run` | Cluster membership for `-c`, then current config on each master. Add `-a true` to include replicas. With `-b`, only that broker's config. | No updates or rollback, even with `--yes`. The CLI hides both old and new values. |
| `broker cleanExpiredCQ` | `--dryRun`, `--dry-run` | Cluster membership for `-c` or global scope, topic route for `-t`. A lone `-b` just lists the supplied address. | No cleanup. The topic filters brokers. A live cleanup affects the **entire selected broker**. |
| `export exportPopRecord` | `-d`, `--dryRun` | Cluster membership for `-c`, or the broker configuration for `-b` to resolve its name. | No POP export. |

The `updateTopicList` preview always runs locally. A `cleanExpiredCQ` preview with only `-b` also skips admin session startup.
For remote previews, the client may also discover NameServer addresses during startup.
Remote previews exit with an error when a required read fails, the reported membership is incomplete, or no targets match.
A listed address alone does not establish reachability or permission to make changes.

## Writing and checking users and ACLs in HA clusters

For `auth createUser`, `updateUser`, `deleteUser`, `createAcl`, `updateAcl` and `deleteAcl`, use
`-b HOST:PORT` to address one Broker directly. With Rust auth metadata synchronization enabled, a
replica rejects this request and a write to the master propagates to the entire group.
With `-c CLUSTER`, the CLI sends one write to each distinct
master and replica address in the NameServer snapshot. Both update commands now include replicas.
The CLI uses the existing Broker RPCs. It does not run a background sync service.

Signed `auth` commands use `HmacSHA256` by default. For a Java 5.5 Broker that requires
`HmacSHA1`, supply the usual ACL credentials and add `--signature-algorithm HmacSHA1` to
that invocation. The algorithm applies to every endpoint in the invocation, including both
ends of `reconcile`. The CLI never retries with a different algorithm. An explicit algorithm
requires credentials. Use verified TLS when transferring authentication data.

```bash
rocketmq-admin-cli auth getUser -b java-broker.example:10911 -u alice --signature-algorithm HmacSHA1
```

NameServer can omit an offline member. With `-c`, pass `--expect-broker HOST:PORT` repeatedly or use
a comma-separated list of advertised addresses to detect missing members. The CLI still writes to all
registered members. It reports an absent address as `missing` without contacting it.

```bash
rocketmq-admin-cli auth updateAcl -c east -s User:alice -r Topic:Orders -a Pub -d Allow \
  --expect-broker broker-a.example:10911,broker-b.example:10911
```

On an incomplete cluster write, stderr lists the status of each Broker. `applied` means the Broker
acknowledged the write. Check `denied`, `failed` and `missing` targets individually. Uniform denial
returns `77`, and mixed or incomplete results return `70`. Successful writes remain in place.

When the write outcome is uncertain, the CLI checks the Broker's runtime statistics. If Rust auth
synchronization is enabled, both `-b` and `-c` report `replication_unconfirmed` and exit with `70`.
The change may already exist on the master. Check the current master and replicas before retrying.
A local read cannot confirm replication. With `-c`, only a successful statistics query without
`authWriteScope` (Java or standalone Rust) allows a matching read to report `verified`. A failed
statistics query or inconclusive read leaves that member `unconfirmed`. The CLI never retries the write.

After a Broker rejoins, compare one user and its ACL against a trusted source (`-f`). The first
command is read-only and exits nonzero on drift. The second **changes a standalone target** (`-t`).

```bash
rocketmq-admin-cli auth reconcile -f broker-a.example:10911 -t broker-b.example:10911 -u alice
rocketmq-admin-cli auth reconcile -f broker-a.example:10911 -t broker-b.example:10911 -u alice --apply
```

Review the user action and ACL counts first. If the repair would remove a user or ACL entries present
only on the target, it stops before writing unless you add `--prune` to `--apply`. Missing or masked
credentials prevent a verified comparison. After any incomplete repair, repeat the read-only check
before retrying.

For `copyUser`, `copyAcl` and `reconcile --apply`, the default scope is local. With Rust auth metadata
synchronization enabled, use the current master and explicitly select the **entire destination group**
with `--target-group CLUSTER/BROKER`. The operation checks runtime statistics on both endpoints.
Use separate groups for the source and target. Within a group, use a read-only comparison and let the
master synchronize replicas. A role or publication change can stop a repair. Compare again before resuming.
If group replication is unconfirmed, `reconcile` stops with `ReplicationUnconfirmed` and excludes
that write from `confirmedWrites`. A group copy marks that item `replication_unconfirmed` and the
rest of the batch `not_attempted`.

```bash
rocketmq-admin-cli auth reconcile -f source.example:10911 -t master.example:10911 -u alice --apply --target-group east/broker-a
```

Use a separate administrative account. When ACLs differ, repair keeps the target user disabled until
the changes have been verified. If the operation stops, check for a disabled user before retrying.
`copyUser` copies type, status and credentials without copying ACLs. It reads each complete account even when listing
all users and verifies the destination after each write. Missing or masked passwords block copying.
Use `reconcile` to transfer the account and its ACL together.

## Copying identities and resetting offsets

These commands **change remote state**. Verify the source, destination and scope before running them.

```bash
rocketmq-admin-cli auth copyUser -f source.example:10911 -t target.example:10911 -u alice,bob
rocketmq-admin-cli auth copyAcl -f source.example:10911 -t target.example:10911 -s User:alice,User:bob
rocketmq-admin-cli offset resetOffsetByTime -g orderGroup -t orderTopic -s 1708330800000 -n namesrv.example:9876
```

- Omitting `-u` or `-s` selects all source records. An explicitly blank selection is rejected.
  A missing source user is skipped. An empty source produces no writes.
- The entire batch is read before the first write. A failed lookup or ambiguous identity stops the batch.
  A successful user lookup returning no record permits creation. ACL copying requires list permission
  on both brokers. Each selected source subject must match exactly one record. A unique exact match on
  the destination selects an update. A successful destination list with no exact match selects creation.
- A denied lookup or denial of every attempted write returns exit code `77`. Partial writes return `70`
  with individual results. Successful writes are not rolled back. Check the destination before retrying
  only failed items.
- For one physical queue, supply both `-b ADDRESS` and `-q QUEUE`. Use `-o OFFSET`
  to set the position directly (including zero). This takes precedence over `-s`.
  Otherwise the Broker looks up the position by timestamp. The CLI checks the Broker
  configuration and queue range before writing. Use a master with
  `useServerSideResetOffset=true`. A missing setting, a denied read or an invalid
  position stops the operation. The single-queue path never falls back to a topic-wide reset.
  Check the position before retrying because the commit can succeed before notification fails.
- For a topic-wide `resetOffsetByTime`, `-c` selects a cluster on both the initial and
  fallback paths. Omit `-c` and `-f` in single-queue mode. A NameServer report that the topic does not exist returns `66`.
  Before either reset path contacts a broker, the route must pair each nonblank broker name with
  exactly one queue configuration. Every broker needs a distinct ID-zero master address that no replica
  claims. An empty or inconsistent route returns `70`. Neither failure prints a success summary.
  A successful broker reset can report zero queues. The original SDK method
  `MQAdminMutationExt::reset_consumer_offset` retains its existing target selection and empty-result behavior.
- Only a broker response of `ConsumerNotOnline` (206) triggers the legacy reset. The fallback refreshes
  the route and uses only the new route's ID-zero masters. A missing topic still returns `66`. The fallback
  also requires a positive read queue count per broker or exits `70` before any legacy broker request.
  The standalone `resetOffsetByTimeOld` command is unchanged.
  Both topic-wide paths request `force=false` by default. Java 5.5 defaults to true.
  Pass `-f true` to request an advance where supported. Server-side resets can ignore
  this flag. Always verify the final offsets. The 206 response describes one broker. Others may already have applied the reset.
  A timeout or permission denial stops the command.
  Permission denial returns `77`. Verify queue offsets before retrying.

## Cluster Examples

The commands below require a reachable RocketMQ NameServer and the relevant
cluster permissions.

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

Use `-n` or `--namesrvAddr` before the command domain or after the subcommand.
For example, `rocketmq-admin-cli -n 127.0.0.1:9876 cluster clusterList` and
`rocketmq-admin-cli cluster clusterList -n 127.0.0.1:9876` select the same NameServer.
The subcommand's address overrides the root address. Without either flag, the SDK
checks `rocketmq.namesrv.addr`, the deprecated `rocketmq.rocketmq-namesrv.addr`, then
`NAMESRV_ADDR`. Commands with a named context reject `-n` and `--namesrvAddr` to protect their pinned endpoints.
Supply an explicit address for `nameserver getNamesrvConfig` and
`queue checkRocksdbCqWriteProgress`, which require one even with the environment set.

In Windows Command Prompt:

```bat
set NAMESRV_ADDR=127.0.0.1:9876
rocketmq-admin-cli topic topicList
```

On Unix shells:

```bash
export NAMESRV_ADDR=127.0.0.1:9876
rocketmq-admin-cli topic topicList
```

## Command Domains

| Domain | Purpose |
| --- | --- |
| `auth` | User and ACL create, update, delete, list, get, copy and reconciliation operations. |
| `broker` | Broker config, status, cleanup, cold-data flow control, timer, epoch, and CommitLog operations. |
| `cluster` | Cluster listing and cluster-wide send latency diagnostics. |
| `connection` | Consumer and producer connection inspection. |
| `consumer` | Subscription group, consumer progress, running info, consume mode, and monitoring operations. |
| `controller` | Controller config, metadata, master election, and broker metadata cleanup. |
| `export` | Config, metadata, metrics, POP record, and RocksDB metadata export. |
| `ha` | HA runtime status and sync-state-set inspection. |
| `lite` | Lite topic, group, client, broker, parent-topic, and dispatch operations. |
| `message` | Message query, decode, print, consume, trace, send, and compaction-log diagnostics. |
| `nameserver` | NameServer config, KV config, and broker write-permission operations. |
| `offset` | Clone, reset, skip, and inspect consumer offsets. |
| `producer` | Producer connection and status inspection. |
| `queue` | ConsumeQueue query and RocksDB ConsumeQueue write-progress checks. |
| `release-checkpoint` | Validate capabilities, create a checkpoint set, verify it and check restore proofs from local files. |
| `stats` | Topic and consumer TPS statistics. |
| `topic` | Topic create, update, delete, query, permission, static-topic, route, and allocation operations. |

Use `rocketmq-admin-cli show` for the canonical paths, possible effects and target constraints.
For example, `cluster clusterRT` sends messages. Depending on its arguments,
`message queryMsgByUniqueKey` can write message bodies to disk or trigger direct consumption.
Use `rocketmq-admin-cli <domain> <command> --help` to inspect the accepted arguments.

## Local commands

The following paths ignore ACL credentials and remoting defaults, including an invalid
`rocketmq.serialize.type`. The file commands still require local filesystem access.

- `context show --context <name>` reads only a private local context file.
- `message decodeMessageId`, `message dumpCompactionLog` and `export exportMetadataInRocksDB`.
- `export rocksDBConfigToJson` with a local config path and type. Specifying a NameServer or broker
  selects RPC mode even if a local path is also supplied.
- `broker cleanExpiredCQ -b <address> --dry-run` without a topic filter.
- All four `release-checkpoint` commands and `topic updateTopicList --dry-run`. These reuse the
  runtime owner for asynchronous file I/O without starting a client. `create-set` creates a new
  file and refuses to overwrite an existing one.

## Output and UX

Argument errors use exit code `64` and `core.argument.invalid`. For a bad value, look for
the option name and its allowed values. For an unknown option or subcommand, count arguments
from one after the executable name. The CLI can suggest a correction without printing the
rejected input, even with `--verbose`.

This crate owns terminal-specific behavior:

- `formatters/` contains table, JSON, and YAML formatting infrastructure.
- `ui/output.rs` contains colored status, headers, summaries, and empty-result
  helpers.
- `ui/prompt.rs` contains confirmation and input helpers for interactive flows.
- `ui/progress.rs` contains spinner and progress-bar helpers.
- `--generate-completion` writes shell completion scripts to stdout.

Shared request, result, and service behavior belongs in `rocketmq-admin-core` so
other adapters can reuse it.

## Adding or Migrating a Command

Use this flow for new CLI commands and Java command migration:

1. Add or reuse request/result DTOs in `rocketmq-admin-core/src/core/<domain>.rs`.
2. Add or reuse the service method in `rocketmq-admin-core`.
3. Add CLI argument parsing under
   `rocketmq-admin-cli/src/commands/<domain>/`.
4. Convert CLI args into the core request DTO.
5. Call the core service and render the structured result.
6. Review the full path in `src/commands/catalog.rs`. Add core tests for request/service behavior.
7. Add CLI tests for help output, parsing, aliases, or command smoke behavior.

Keep shared admin RPC orchestration out of CLI command files when it can be
reused by TUI or future adapters.

## Crate Layout

```text
rocketmq-admin-cli/
  src/main.rs             default rocketmq-admin-cli binary
  src/bin/rocketmq_rs.rs  rocketmq-rs preview binary
  src/entry.rs            shared release version, routing and error handling
  src/rocketmq_cli.rs     root parser, completion generation, Java-compatible args
  src/commands.rs         command domain enum, CommandExecute and dispatch
  src/commands/catalog.rs Clap inventory and reviewed command effects
  src/rocketmq_cli/process.rs runtime and client lifecycle
  src/commands/           domain subcommands and CLI-to-core adapters
  src/formatters/         table, JSON, and YAML output formatters
  src/ui/                 output, prompt, progress, and style helpers
  src/validators.rs       CLI validation helpers
  tests/cli_help.rs       help, completion, aliases, and parser smoke tests
  tests/local_dispatch.rs local execution and remote configuration boundaries
  tests/java_parity_inventory.rs  Java command inventory reachability tests
```

## Validation

Run targeted checks after documentation or CLI changes:

```bash
cargo test -p rocketmq-admin-cli
cargo run -p rocketmq-admin-cli -- --help
cargo run -p rocketmq-admin-cli -- show
```

Select additional package checks from the repository root for Rust behavior changes:

```bash
cargo fmt -p rocketmq-admin-cli -- --check
cargo clippy -p rocketmq-admin-cli --no-deps -- -D warnings
```

## Design Boundaries

- This crate is a command-line adapter. Reusable admin behavior belongs in
  `rocketmq-admin-core`.
- Command modules should convert CLI options into core request DTOs and render
  core results; they should not duplicate admin business logic.
- Terminal-only concerns such as prompts, progress, colors, output format, and
  shell completion belong in this crate.
- TUI and future GUI adapters should depend on `rocketmq-admin-core`, not on the
  CLI crate.
- Cluster examples and live object completion require a running RocketMQ cluster.
  Help, completion script generation and parser tests run locally.

## Related Crates

- [`rocketmq-admin-core`](../rocketmq-admin-core): reusable admin request,
  service, and operation layer.
- [`rocketmq-admin-tui`](../rocketmq-admin-tui): terminal UI adapter built on
  the core services.
- [`rocketmq-transport`](../../../rocketmq-transport): RocketMQ remoting protocol
  and transport foundation used by admin operations.

## License

Licensed under the Apache License, Version 2.0. See
[`LICENSE-APACHE`](../../../LICENSE-APACHE) for details.
