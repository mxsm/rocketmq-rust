# Local rehearsal experiment

This disposable branch holds the S5-1 experiment for #15202. The release CLI and both server implementations remain unchanged.

The default worker runs a NameServer and a Broker in one process. It passes the full telemetry runtime guard to `rocketmq_broker::Builder`, which installs the Broker's temporary log filter control. Use `--embedded` to reproduce the original `EmbeddedBroker` path in the same binary. That constructor takes only a telemetry handle. Both paths share the same configuration checks, runtime owner, logging setup and admin client. The harness checks which path reported readiness.

## Reproduce on Linux

Use a development machine with the workspace toolchain, Python 3.11 or newer, pseudo-terminals, and permission to inspect the child processes' TCP sockets in procfs. The harness accepts no upstream addresses or cluster credentials. Choose private temporary storage outside the checkout. Run from the repository root.

```sh
umask 077
scratch=$(mktemp -d)
export CARGO_TARGET_DIR="$scratch/rmq-rs-build/s/5"
export CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0
export XDG_STATE_HOME="$scratch/state"
cargo build --locked -p rocketmq-namesrv --bin rocketmq-namesrv-rust -p rocketmq-broker --bin rocketmq-broker-rust
cargo build --locked -p rocketmq-admin-cli --bins
cargo build --locked -p rocketmq-lab-prototype
cargo test --locked -p rocketmq-lab-prototype
python3 -B -m unittest discover -s rocketmq-lab-prototype/measure
python3 -B rocketmq-lab-prototype/measure/bench.py --runs 10
python3 -B rocketmq-lab-prototype/measure/bench.py --case expiry
```

The default run compares all 26 fields with a standalone Broker, including the active 60-second logger override. The additional `--case expiry` run waits for each Broker's timer in turn. It takes about two minutes. A fresh signed preview must still show an active `debug` override about three seconds before expiry. Within five seconds after expiry another preview must show `info` and permit a new change. The harness sends no restore request.

For the original control run, use `python3 -B rocketmq-lab-prototype/measure/bench.py --embedded --runs 10`. On the tested revision this returns 1 with a single `log-level` mismatch. The signed preview reports `reload-unavailable` and the harness skips that write. Each candidate is compared independently against fresh standalone services.

Each line of standard output is a JSON measurement. Exit 0 requires all selected criteria to pass. A failed comparison returns 1 and lists the mismatches. A setup or assertion error stops the affected run. Use `--case startup`, `--case isolation`, `--case fields`, `--case offset` or `--case logger` for individual checks. If creation, isolation or the startup bound fails, repeat startup and isolation with `--separate` to run the stock server binaries.

## What each check measures

1. A single Rust worker owns one runtime, a NameServer and a Broker. The parent verifies their listener ownership and route. The existing `rocketmq-rs` creates a two-queue Topic, reads it back, previews and applies a change to four queues, then verifies it with a new client.
2. The harness reserves four IPv4 loopback ports together. It checks the primary, its fast listener at primary minus two, a distinct HA port and the NameServer. It holds each candidate port busy in turn. Two labs create the same Topic. Only one expands to six queues. The other must still report four.
3. The timer starts before cleaning up the previous slot, selecting ports, writing configuration and starting the process. It stops after the final Topic read. Building binaries is excluded. Every timed trial must finish below three seconds.
4. The parent flushes the result before signaling its own child. The disposable worker exits directly. The harness measures until the child is reaped and verifies the ports closed. One lab is killed with SIGKILL while a sibling is running. At the next start, an exclusive file lease protects live data while the stale private directory is removed. The final sweep uses the same collector. This measures process exit and deferred cleanup. It provides no timing for durable Broker shutdown.
5. Compare the single-process worker against an independent stock Broker and NameServer with the same settings and fresh data. For 24 configuration fields, require actual changes, verified receipts and new read-only previews. Rewind two real queues with typed group and digest confirmation and read both consumer-visible and committed positions. Test `log-level` separately with authentication, authorization, fresh local credentials and reload enabled on both sides. Compare the effective level, module and duration. An unsupported operation counts as a mismatch.

Only the temporary lab owns the messages, positions and generated credentials. No production state is copied. These checks cover configuration behavior. They make no prediction about production performance, rebalancing, failover or disk behavior.
