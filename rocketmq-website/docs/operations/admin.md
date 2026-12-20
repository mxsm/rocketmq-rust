---
title: "Operate the cluster with Admin CLI"
---

Use `rocketmq-admin-cli` for cluster observations and explicitly selected metadata operations. It is the Rust CLI in this repository, with domain subcommands such as `topic`, `consumer`, and `ha`. A registered command is a client capability; the contacted service must also support and authorize its request.

## Connect to the intended cluster

From the repository root, build the matching CLI:

```bash
cargo build -p rocketmq-admin-cli
```

Use `target/debug/rocketmq-admin-cli` on Unix or `target/debug/rocketmq-admin-cli.exe` on Windows. The examples below use `cargo run -p rocketmq-admin-cli --` so they work without editing PATH. See [source installation](../getting-started/installation.md) for native build prerequisites.

Set the NameServer environment in the Admin terminal:

```powershell
$env:NAMESRV_ADDR = "127.0.0.1:9876"
```

```bash
export NAMESRV_ADDR='127.0.0.1:9876'
```

For multiple NameServers, quote a semicolon-separated list. Pass `-n` or `--namesrvAddr` before
the domain or after the subcommand, including `cluster clusterList` and `consumer updateSubGroup`.
The subcommand's address overrides the root address, which overrides `NAMESRV_ADDR`.
Commands with a named context reject `-n` and `--namesrvAddr` to protect their pinned endpoints.

For secured services, provide the paired `ROCKETMQ_ACL_ACCESS_KEY` and `ROCKETMQ_ACL_SECRET_KEY`, plus optional `ROCKETMQ_ACL_SECURITY_TOKEN`, through the operator's protected environment. See [deployment security](../deployment/security.md). Confirm the endpoint and identity before changing state.

## Try the rocketmq-rs preview

The package builds two executables. Existing scripts and the default `cargo run` continue to use `rocketmq-admin-cli`. To try the new entry point locally, run these commands from the repository root.

```bash
cargo run -p rocketmq-admin-cli --bin rocketmq-rs -- diagnose lag --help
cargo run -p rocketmq-admin-cli --bin rocketmq-rs -- mqadmin-rs help consumerProgress
```

Tasks such as `diagnose lag` and `watch lag` keep their output and exit codes. Use the `mqadmin-rs` prefix for existing domain or flat commands. Omitting it in `rocketmq-rs consumerProgress` returns 64 without a connection. The diagnostic shows the compatible invocation and suggested syntax with placeholders.

Extract the Linux archive into an empty directory. Run `./install.sh "$HOME/.local/bin"` there to install the commands and the `rocketmq-lab` worker for rehearsals. The installer leaves an existing `rocketmq-rs` on PATH untouched and prints a hint.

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

Plain `ls groups`, `get group/NAME` and `refs group/NAME` read the complete
group table once per master. This includes groups that have never connected
and avoids a lookup that can create a missing group. Filtered listings start
from retry Topics in the selected cluster. Filters on group configuration
also include groups found in the master tables.
For a scoped queue or client list, an inventory miss costs one extra
table read per master, within the same call budget.

Matching configuration values share a row. Differences appear per Broker
with `DIFFERENT`. An unread value appears as `UNKNOWN`. Use `--output json`
for scripts and check the exit code even if the command printed rows.
Code 70 indicates an incomplete read, 66 a missing object and 64 invalid
usage or a call budget violation.

### How many calls would a query make?

Use `--columns` to list column names, types, read methods and costs for
`groups`, `topics`, `queues`, `clients` or `brokers`. Use `--explain` to plan a query
with an optional SQL92 condition. Both work offline. A misspelled column
produces a local error with a suggested name.

```bash
rocketmq-rs ls groups --columns
rocketmq-rs ls groups --explain --where "lag > 10000" --broker-count 10 --object-count 500
rocketmq-rs ls queues --on group/orders --explain --where "growth > 0"
rocketmq-rs ls clients --columns
```

The second command plans **11 calls** for 500 groups on 10 Brokers. One call
lists the groups. Each Broker receives a single request (code 317) for the lag
of all its groups.

Only `--explain` accepts the optional counts below. The plan uses them
to calculate an upper bound and keeps unknown counts as variables.

- `B` (`--broker-count`) counts the pinned master Brokers. An explicit context can
  supply this count from its local configuration.
- `O` (`--object-count`) counts candidate objects before filtering.
- `C` (`--client-count`) counts distinct pairs of consumer group and client ID across those objects.

For a filtered list, add one inventory call to the costs below. A client list
checks the group inventory once and reads connections once per master.
Columns that use the same read share its cost. For a group or Topic that
can span several Brokers, each per-object read reserves up to `B × O` calls.
Queue and client lists cover one consumer group.

| Object | Columns | Calls |
| --- | --- | --- |
| Group | `lag` | `B` |
| Group | `topics` (count), `consume_enabled` | `B` for both |
| Group | `clients`, `owner` | `B × O` for connections, plus `C` for ownership |
| Topic | `queues` (write queues), `perm`, `type` | `B` for all three |
| Topic | `groups` | `B × O` |
| Topic | `idle_days`, `rate` | `B × O` for the first sample, `2 × B × O` total for a rate |
| Queue | `lag`, `offset`, `idle`, `growth` | Every queue plan reads progress in `B` calls. A second sample for growth brings the total to `2B` at most. |
| Queue | `owner` | `B + C` for the selected group's connections and client reports |
| Client | `client_id`, `group`, `online` | `B` for all three |
| Broker | `disk`, `version`, `role` | `B` for all three |
| Broker | `in_sync` | One per remaining Broker, up to `B` more |

The default budget is **200 calls**. Use `--max-calls N` to change it.
On a live ad-hoc target, NameServer discovery uses one call against this
budget. For `ls brokers` it also supplies the inventory. Other queries count
it separately. The CLI checks known costs before reading and checks
again as it learns how many objects and clients exist. If the next read
would exceed the budget, it stops. The plan checks cheaper columns
first, so actual calls can be lower. For example, with
`lag > 10000 AND clients = 0`, a group with lag of 5 needs no client lookup.

### What does an unknown filter result mean?

Admin queries use strict SQL92 evaluation from `rocketmq-filter`.
Message filtering is unchanged.

If a Broker times out, the evaluator keeps the possible outcomes for each
unread column. A row matches if every outcome is true. It fails to match if
none is true. Otherwise the result is **unknown**.

| Condition | Observed data | Result |
| --- | --- | --- |
| `lag > 10000 AND clients = 0` | Lag is 5, client count unread | No match |
| `lag > 10000 AND clients = 0` | Lag is 20,000, client count unread | Unknown |
| `lag > 10000 AND clients = 0` | Lag is 20,000, zero clients confirmed | Match |
| `owner IS NULL` | Queue is unassigned (`owner` confirmed `NULL`) | Match |
| `owner IS NULL` | Owner lookup timed out | Unknown |

The evaluator considers each use of an unread column independently. Even
`owner IS NULL OR owner IS NOT NULL` can therefore return unknown.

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
   or fill a gap.
2. If a complete comparison with live data shows `consume_enabled`
   changed from true to false, run the suggested command on the machine
   that made the change. `rocketmq-rs ls ops --on prod:group/order-service`
   can suggest an `undo` preview with the full ID of a recent verified
   operation that disabled consumption.
3. Check the Brokers and fields in the preview. To restore consumption,
   run the separate `Apply` command with `--apply` and type the group name
   when prompted. Setting `ROCKETMQ_ADMIN_CEILING=read` hides the command
   and blocks writes.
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
`flush_delay_offset_interval_ms` and `max_client_event_count`. In a registered
context the CLI sends Broker queries only to the pinned masters. Checks
that require direct observations from unseen replicas remain unknown.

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

### Diagnose cluster health

```bash
rocketmq-rs why cluster/prod-a -n 127.0.0.1:9876 --all
rocketmq-rs why east-test:cluster/prod-a --fail-on cause --output json
```

Use the exact cluster name advertised by the NameServer. If you also
supply `--cluster` or a registered context, the names must agree.
A single discovery selects the cluster, even when the NameServer lists
several. The CLI then reads runtime data once per permitted instance and
HA status once per master. For two masters with one replica each, an ad
hoc check needs seven calls. If the budget is too small, the CLI stops
after discovery, before it sends any Broker requests.

The report names Brokers with a missing master, an inactive instance,
no replica or a replication problem. It also checks for an empty
cluster and mixed Broker versions. For example, a single development
Broker can report `master_without_replica` even when it answers normally.
Use the suggested read to investigate a named Broker. A registered
context only permits direct reads from pinned masters, so observations
that require a replica can remain unknown.

```bash
rocketmq-rs record cluster/prod-a -n 127.0.0.1:9876 --once -o cluster.rmqrec
rocketmq-rs why cluster/prod-a --at cluster.rmqrec --all
```

Recording requires a master inventory. Offline diagnosis uses the
recorded name and reports any missing reads without connecting.

### Check whether a group passed a message

```bash
rocketmq-rs why msg/7F00000100002A9F0000000000000001 --group order-service -n 127.0.0.1:9876
rocketmq-rs why 'msg/OrderCreated@broker-a:0#0' --group order-service -n 127.0.0.1:9876 --all
```

Replace the example with a physical message ID on a selected master
or a queue position. Give the group name without the `group/` prefix.
The CLI gets the topic from the message or its queue address. Omit
`--topic`. The report shows the logical position and omits the physical
ID and body. The Broker can still send the complete message over the wire.

A committed offset greater than the message offset means the group
passed that position (`message_delivered`). It cannot prove that an
application finished processing the message. An equal or smaller offset
means `message_waiting`. Several Brokers can have the same queue number.
If their eligible offsets disagree, the result is
`message_position_undetermined`. A failed lookup leaves a gap.
Only a confirmed miss yields `message_not_found`.

With `-n`, budget one call for discovery, one for a physical lookup
(two for a queue position), one for the route and four per master for
group configuration, connections, offsets and topic statistics. For one
master that is seven or eight calls. Missing targets can save calls.
Use `--all` for all exclusions. An incomplete diagnosis exits 70 by
default. With `--fail-on cause`, a reported finding exits 1.

```bash
rocketmq-rs record 'msg/OrderCreated@broker-a:0#0' --group order-service -n 127.0.0.1:9876 --once -o delivery.rmqrec
rocketmq-rs why 'msg/OrderCreated@broker-a:0#0' --group order-service --at delivery.rmqrec --all
```

Use the same message and group for playback. The recording includes
separate reads for `get` and `why`. One `--group` applies to every message
in the recording. Without it you can replay only `get` for those messages.
After `record pack --redact`, use both aliases printed by the pack command.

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

Each round runs the read paths of `get`, `ls`, `refs` and `why` that apply to
the target. For a group this includes the two progress samples for queue
growth. Use the same targets, message group, interval and pinned masters when restarting
in an existing directory. Each restart opens a new file.

#### Recording format v1

The filename gives the UTC start time, for example
`20270115T080000.000Z.jsonl`. A segment spans up to ten minutes. A shorter
retention window or the size cap can start the next segment earlier.
The last sample in a segment must expire before age-based deletion.
A single sample larger than the cap stops the recording without evicting
the previous sample.

1. The header records `format`, `cli_version`, `environment`, `cluster`,
   `interval_ms`, `targets` and the pinned `masters`. It also records
   `message_group` when capturing message delivery.
2. A round starts with its observation time `t` in Unix milliseconds,
   `calls` (the number of following records), `rpc_calls` and `skipped`.
3. Each read stores its start `t`, method `q`, request `req`, result `ok` or
   error code `err`, and duration `ms`. The target index, verb and list kind
   disambiguate repeated requests. The batched lag read includes its RPC cost.

After an interrupted write, readers ignore an unterminated last line and
its incomplete round. A damaged complete line fails validation. On Unix the
directory uses mode `0700` and files use `0600`. Windows uses a protected ACL.
Avoid symlinks and shared directories.

#### Estimate disk use

A local Rust cluster had one Broker, 100 application groups with retry topics,
eight system groups and no connected consumers. One queue had a lag of one.
The following are measured first samples, including the header. The hourly
figures assume a sample starts every 10 seconds.

| Targets | Typed reads | First sample | Projected bytes per hour |
| --- | ---: | ---: | ---: |
| One group | 19 | 145,495 B | 52,315,896 |
| All 100 application groups | 1,603 | 14,330,191 B | 5,158,175,628 |

The 100-target run used `--max-calls 5000 --once` and took about 16 seconds.
A 10-second schedule would skip ticks under that load. The single-group
run used about 49.9 MiB per projected hour. Three consecutive 10-second
samples occupied 436,129 bytes in one file. Version 1 keeps uncompressed
records without deduplication. Start with the affected group, check the
estimate and increase the interval or storage budget before widening the scope.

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

The comparison shows configuration changes field by field on each Broker,
before and after values for numbers such as lag, and additions or removals
for clients and subscriptions. Use the `/config` facet on a group to focus
on configuration alone.

When comparing two points in one recording or a recording with the same
live cluster, `diff` can narrow a change to the interval between adjacent
observations. A gap in the evidence leaves the timing unknown.

Exit 0 means the observations match. Exit 1 means they differ. If either
side has an unknown value, `diff` reports `cannot compare` and exits 70 even
when other fields differ. It does not accept `--allow-unknown`.

If the object exists on one side only, the first row is `exists` with `true`
and `false`, and `diff` exits 1. If both sides confirm that it is missing,
`diff` exits 70. Check the name in that case.

### Review a change plan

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

For example, `rocketmq-rs set prod:topic/Orders order=true perm=4`
previews two fields. In the default `--output table` view, the Brokers
start with different permissions. Both would grant read access only.
Check each row and the undo conditions.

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

The six hexadecimal characters after `PLAN` identify the beginning of a
SHA-256 digest. It covers the environment, cluster, object, affected Brokers,
current and requested values for the selected fields, blockers and undo
conditions. The keys are sorted before hashing. Changing the order of
fields or updating an unrelated group leaves the digest alone. Table
versions stay outside the digest.

Each primary must support the required read. An explicit unsupported
reply from even one Java or older Rust Broker blocks the entire plan.
An unsupported field, unsupported Topic type or missing object also blocks
it. When the plan suggests a legacy command, check its effects separately
with a command such as `rocketmq-rs mqadmin-rs help updateTopic`.
The preview never switches to a legacy command.

For ordinary configuration fields, check `data.blocked` and the reasons under
`data.brokers`. A complete preview exits 0 even for a `BLOCKED` plan.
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
  of 1. These results cannot predict production offsets or replay counts.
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

### Inspect the local operation log

Use `ls ops` to find changes recorded on this machine. Add `--on` to narrow
the list to one object. Replace `7e91` with the prefix shown in your list.
Each operation has a random eight-digit hexadecimal ID. The CLI displays
the shortest unique prefix and rejects ambiguous input.

```bash
rocketmq-rs ls ops
rocketmq-rs ls ops --on prod:group/order-service
rocketmq-rs get op/7e91
```

The log lives in `ops/` beside `contexts.toml`, by default in
`~/.config/rocketmq/ops/`. Use `--context-file PATH` to select the log beside
another private file. On Unix, the directory uses mode `0700` and files use
`0600`. Windows uses restricted access control lists.

An operation must save its intent in `<id>.plan.json` before changing the
cluster. It saves the outcome in `<id>.result.json` afterwards.
Offset records include the previous and target positions for each queue.
The log limits configuration details to permitted fields and consumer group
attribute names. It omits message bodies. Keep credentials and message bodies
out of notes.

`ls ops` stays offline, even when it shows **result unknown**. Missing
`run` and `log-level` results cannot be reconstructed from live state.
For configuration or offset changes with a missing result, `get op/…`
checks live values using the recorded context, cluster and pinned Brokers,
ignoring shell defaults.
If the identity check fails, the values remain unknown. A match with the
target shows the current state but cannot establish who changed it. The
result stays `partial` and exits 70, or 0 with `--allow-unknown`.

The CLI keeps entries until you run `rocketmq-rs run clean-ops`. This removes
entries older than 90 days, measured from the intent. Set `--keep-days N`
to keep a different positive number of days. `ROCKETMQ_ADMIN_CEILING=read`
blocks cleanup. Changes made elsewhere are absent from this log, so it
cannot serve as a cluster audit log. Use `diff` to compare observations.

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

Before reading `data`, verify that `schema` is [`rocketmq.admin/v1`](https://github.com/mxsm/rocketmq-rust/blob/main/rocketmq-tools/rocketmq-admin/rocketmq-admin-cli/schema/rocketmq.admin-v1.schema.json)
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
In this [partial group query](https://github.com/mxsm/rocketmq-rust/blob/main/rocketmq-tools/rocketmq-admin/rocketmq-admin-cli/schema/examples/preview-ls-partial.json),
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

## Check a Java command before reusing a script

The Admin CLI archive includes `bin/mqadmin-rs`, a hard link to the Rust CLI. Run `mqadmin-rs help topicRoute` to see the options for `rocketmq-admin-cli topic topicRoute`. Flat command names ignore case. Check flags and parsed output before switching scripts. For example, `updateSubGroup` prints a Rust structure. The archive leaves Java's `mqadmin` name free.

`addBroker` and `removeBroker` depend on Java's BrokerContainer. Run each Rust Broker as a separate process.

### Check the targets before running a command

- `listAcl -s User:alice -r Topic:Orders` combines the subject and resource filters. Supply a Broker or cluster as well.
- `updateBrokerConfig -c DefaultCluster` now selects masters only. Add `-a true` to include replicas. Preview each target with `--dry-run` before applying. With `-b`, only the specified Broker is selected.
- `queryMsgById` takes a physical ID with `-i`. With `-t`, use `-c` to check the cluster or LMQ parent route. Use `-f` or `--charset` for decoding and `-p false` to hide the body.

For a logical message queue (LMQ), use `-t '%LMQ%$Orders$vip' -c Orders` to select the queue and its parent topic. The CLI checks the physical offset, parent and exact dispatch entry. To resend a dispatched message, select one LMQ. The copy goes to its parent and only the selected queue receives it.

**Treat message delivery as a write.** With a topic and message ID, `-g GROUP -d CLIENT` delivers directly to one online push client. `-s true` resends a copy to the same topic. `-u UNIT` selects its producer unit. Both modes prompt in a terminal. Enter cancels. Scripts with redirected stdin or stderr and calls with `-y` proceed without prompting. Check for duplicate processing after a failure.

## Read the route before diagnosing a client

These commands observe the [tutorial cluster](../getting-started/local-source.md):

```bash
cargo run -p rocketmq-admin-cli -- cluster clusterList -c DocsCluster
cargo run -p rocketmq-admin-cli -- topic topicList -n 127.0.0.1:9876
cargo run -p rocketmq-admin-cli -- topic topicRoute -t DocsFirstMessage -n 127.0.0.1:9876
cargo run -p rocketmq-admin-cli -- topic topicStatus -t DocsFirstMessage -n 127.0.0.1:9876
cargo run -p rocketmq-admin-cli -- broker brokerStatus -b 127.0.0.1:10911
```

`clusterList` shows registration information; `topicRoute` identifies the Broker addresses and queues returned for a Topic. `topicStatus` exposes queue offset bounds; `brokerStatus` queries the selected Broker's runtime data. Route visibility does not establish successful persistence, replication, or application consumption.

With multiple NameServers, query each address separately to investigate divergent observations. Test route-returned addresses from the application's network. An Admin process on the Broker host can succeed even when a remote client cannot reach an advertised loopback address.

## Observe consumers and progress

```bash
cargo run -p rocketmq-admin-cli -- connection consumerConnection -g docs_first_message_consumer -b 127.0.0.1:10911
cargo run -p rocketmq-admin-cli -- consumer consumerProgress -g docs_first_message_consumer -t DocsFirstMessage -n 127.0.0.1:9876
```

The connection query targets a Broker and shows the group's current client/subscription observations. Its domain is `connection`, not `consumer`. Progress relates the group's committed queue position to Broker queue bounds. Query twice over a known interval when investigating movement; preserve Topic, group, Broker name, and queue ID in the comparison.

| Observation | Interpretation and next step |
| --- | --- |
| No registered client | Check lifecycle start, group name, heartbeat/connectivity, auth, and whether that client mode registers the expected observation |
| Connection present, progress stationary | Inspect subscription/filter, assignment, processing results, retry, and offset/receipt completion |
| Progress behind the minimum retained offset | Data may have expired from local retention; inspect the consumer's offset correction and business reconciliation |
| Reported lag reaches zero | The observed committed position caught up at that moment; this is not proof that a separate business database committed |
| Duplicate processing after restart | Check whether business completion preceded offset/ACK persistence; apply [idempotent delivery handling](../guides/delivery-and-retry.md) |

LitePull local `commit_all` and a later Broker-visible persistence are distinct. POP uses receipt completion and invisibility rather than interpreting a classic group-offset query as proof that every popped message was ACKed.

### Exit codes for empty consumer queries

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

## Inspect replication and Controller authority

For the [HA tutorial](../deployment/high-availability.md), choose the **current** Controller leader's remoting address:

```bash
cargo run -p rocketmq-admin-cli -- controller getControllerMetaData -a 127.0.0.1:19878
cargo run -p rocketmq-admin-cli -- ha getSyncStateSet -a 127.0.0.1:19878 -c DocsCluster -b docs-ha
cargo run -p rocketmq-admin-cli -- ha haStatus -b 127.0.0.1:10911
```

The addresses are examples, not a claim that ordinal one remains leader or port `10911` remains the writable Broker. Compare actual leader/role, authority epochs, synchronized membership, and replication progress before planning a restart. A registered replica is not necessarily eligible to satisfy the current write requirement. The Controller stores authority metadata, not a backup of message bodies.

## Create isolated tutorial resources

The following commands **create or update metadata**. Use them only for the isolated tutorial resource names and intended cluster:

```bash
cargo run -p rocketmq-admin-cli -- topic updateTopic -t DocsFirstMessage -c DocsCluster -r 4 -w 4 -n 127.0.0.1:9876
cargo run -p rocketmq-admin-cli -- consumer updateSubGroup -g docs_first_message_consumer -c DocsCluster
```

Reusing an existing Topic/group can update its configuration. Query the route and group behavior after the operation. A cluster-targeted operation may affect multiple Brokers and is not a transaction across them; inspect failures and resulting state per target.

Both commands replace the configuration. For example, omitting `-r` and `-w` from `updateTopic`
resets both queue counts to eight. Before writing, check stderr for changes to omitted fields on
each Broker. A failed read produces an unknown-configuration warning. A missing object is created
without a warning.

If a warning appears and both stdin and stderr are terminals, press Enter to cancel and specify
the values you want to keep. Type `yes` to accept the defaults. With `-y` / `--yes` or either
stream redirected, the command still warns and proceeds without confirmation.

## Operations that change consumption or remove state

The following rules apply to legacy commands. For `rocketmq-rs set` and
`undo` on offsets, see [Rewind and restore consumer offsets](#rewind-and-restore-consumer-offsets).

Before deleting a Topic, group, user, ACL, key or Broker configuration, check the object
and scope in the terminal question. Cleanup, offset resets and skipping a backlog use
the same rule. Press Enter to cancel or type `yes` to continue. A cancellation sends no
request and exits successfully. `cleanExpiredCQ --dry-run` skips the question.

The CLI asks only when stdin and stderr are both terminals. `-y` or `--yes` skips the
question. A script that redirects either stream proceeds automatically, so check the target
before calling the command. Redirecting only stdout keeps confirmation active.

| Command family | Effect to plan before execution |
| --- | --- |
| `offset resetOffsetByTime` | Changes the group's queue positions; older positions replay retained data, newer positions skip processing |
| `offset cloneGroupOffset` | Replaces destination progress based on another group; their subscriptions and business completion may differ |
| `offset skipAccumulatedMessage` | Skips backlog; it does not perform the missing business work |
| `consumer deleteSubGroup` / `topic deleteTopic` | Removes metadata used by applications; data cleanup and route convergence are separate effects |
| Broker configuration / cleanup commands | Can affect admission, retention, or persisted state depending on the specific operation |

Before resetting offsets, stop or coordinate affected consumers, record existing per-queue positions, identify the retained data interval, and decide how the application handles replay or skipped work. Inspect the current help without changing state:

```bash
cargo run -p rocketmq-admin-cli -- offset resetOffsetByTime --help
```

`-s` / `--timestamp` accepts epoch milliseconds, the format shown in help or `now`. Use `-c CLUSTER` to restrict a topic-wide reset, including its legacy fallback. The CLI requests `-f false` by default. Server-side resets can ignore the force flag. Verify each resulting position.

For one physical queue, use `-b ADDRESS -q QUEUE` on a master with `useServerSideResetOffset=true`. Supply `-o OFFSET` for a specific position or `-s TIME` to look it up. An explicit offset takes precedence. This mode checks the queue bounds and never falls back to a topic-wide reset. If notification fails, check whether the position changed before retrying.

## Errors and offline inspection

Argument errors use exit code `64` and `core.argument.invalid`. For a bad value, look for
the option name and its allowed values. For an unknown option or subcommand, count arguments
from one after the executable name. The CLI can suggest a correction without printing the
rejected input, even with `--verbose`.

Capture the command domain, non-secret arguments, endpoint, time, exit code, and stable error code. `--verbose` adds controlled diagnostics; it is not a request to print full credentials or message bodies. An unsupported server operation, authentication denial, invalid argument, and unreachable Broker require different responses.

`rocketmq-store-inspect` is a separate offline package with binary `rocketmq-cli-rust`. It does not connect to the cluster. Use it on stopped or consistent copied store state as described in [backup/recovery](backup-recovery.md) and [upgrade/rollback](upgrade-rollback.md), not as an online Admin replacement.

## Source map

[CLI command registration](https://github.com/mxsm/rocketmq-rust/tree/main/rocketmq-tools/rocketmq-admin/rocketmq-admin-cli/src/commands), [credential/error handling](https://github.com/mxsm/rocketmq-rust/blob/main/rocketmq-tools/rocketmq-admin/rocketmq-admin-cli/src/rocketmq_cli.rs), [Admin Core](https://github.com/mxsm/rocketmq-rust/tree/main/rocketmq-tools/rocketmq-admin/rocketmq-admin-core), [offline inspection tool](https://github.com/mxsm/rocketmq-rust/blob/main/rocketmq-tools/rocketmq-store-inspect/README.md).
