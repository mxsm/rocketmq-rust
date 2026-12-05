# rocketmq-namesrv

[English](README.md) | [简体中文](README-zh_cn.md)

RocketMQ NameServer implementation for [RocketMQ-Rust](../README.md).

`rocketmq-namesrv` provides lightweight service discovery and routing for
RocketMQ brokers, clients, and admin tools. It tracks broker liveness, topic
route metadata, broker membership, write permissions, KV configuration,
runtime configuration, and optional embedded controller integration. The
canonical route manager is built around concurrent tables and a serialized
mutation coordinator.

This crate can run as the `rocketmq-namesrv-rust` binary or be embedded through
the `bootstrap::Builder` API for tests and service composition.

## Capabilities

| Area | What it provides |
| ---- | ---------------- |
| Service discovery | Broker registration, unregistration, heartbeat tracking, inactive broker scanning, and channel destroy cleanup. |
| Topic routing | Topic route lookup, standard/legacy JSON route encoding, zone-aware route filtering, filter-server metadata, and order-topic configuration lookup. |
| Route storage | `RouteInfoManager` serializes cross-table mutations and atomically publishes immutable per-topic route snapshots. |
| Broker and topic admin | Cluster info, broker member groups, topic registration/deletion, topic lists by cluster, unit-topic lists, and write-permission updates. |
| KV configuration | Put/get/delete/list KV config namespaces with on-disk persistence through `KVConfigManager`. |
| Runtime configuration | `GetNamesrvConfig` and `UpdateNamesrvConfig` support Java-properties payloads; keys are classified as live, restart-required, or unsupported. |
| Cluster test mode | Optional product-environment route fallback via `TransportClusterTestRouteLookup` when local route data is missing. |
| Embedded controller | Compile with `--features embedded-controller` and set `enableControllerInNamesrv=true` to initialize `rocketmq-controller`, with conflict checks against the NameServer listen address. The default dependency graph excludes Controller. |
| Observability | Low-cardinality metrics cover request admission, route, registration, mutation, expiry, unregister, KV, security, and connection state. |

## Architecture

![rocketmq-namesrv architecture](../resources/rocketmq-namesrv-architecture.svg)

`KVConfigManager` persists namespace config, `BrokerHousekeepingService` reacts
to channel events, scheduled tasks scan inactive brokers, and optional
`ControllerManager` runs only when the `embedded-controller` Cargo feature and
the `enableControllerInNamesrv` runtime setting are both enabled. A default
build rejects the runtime setting with a configuration error instead of
silently starting a partial topology.

Compatibility note: applications that call
`Builder::set_controller_config` or `Builder::set_controller_config_opt` must
enable the `embedded-controller` feature. This deliberate opt-in keeps the
default NameServer dependency graph free of Controller, OpenRaft, and RocksDB
while preserving the existing typed builder API for embedded deployments.

## Protocol Surface

| Category | Request codes |
| -------- | ------------- |
| Client route lookup | `GetRouteinfoByTopic` `105` |
| Broker lifecycle | `RegisterBroker` `103`, `UnregisterBroker` `104`, `BrokerHeartbeat` `904`, `GetBrokerMemberGroup` `901`, `QueryDataVersion` `322` |
| Cluster and broker admin | `GetBrokerClusterInfo` `106`, `WipeWritePermOfBroker` `205`, `AddWritePermOfBroker` `327` |
| Topic metadata | `GetAllTopicListFromNameserver` `206`, `DeleteTopicInNamesrv` `216`, `RegisterTopicInNamesrv` `217`, `GetTopicsByCluster` `224` |
| System and unit topics | `GetSystemTopicListFromNs` `304`, `GetUnitTopicList` `311`, `GetHasUnitSubTopicList` `312`, `GetHasUnitSubUnunitTopicList` `313` |
| KV config | `PutKvConfig` `100`, `GetKvConfig` `101`, `DeleteKvConfig` `102`, `GetKvlistByNamespace` `219` |
| Runtime config | `UpdateNamesrvConfig` `318`, `GetNamesrvConfig` `319` |

Unsupported request codes return `RequestCodeNotSupported` from the default processor.

## Requirements

- Stable Rust `1.95.0`, using the pinned repository toolchain.
- The repository toolchain from [`../rust-toolchain.toml`](../rust-toolchain.toml).
- `ROCKETMQ_HOME` or `--rocketmqHome` must be set for a normal binary startup.
- Port `9876` is the default NameServer listen port.
- A broker is not required to start the NameServer, but broker registration is
  required before client route queries can return topic metadata.

## Installation

Inside this workspace:

```toml
[dependencies]
rocketmq-namesrv = { path = "../rocketmq-namesrv" }
```

For external consumers:

```toml
[dependencies]
rocketmq-namesrv = "1.0.0"
```

Enable NameServer metrics integration:

```toml
[dependencies]
rocketmq-namesrv = { version = "1.0.0", features = ["observability"] }
```

## Quick Start

Show the CLI options:

```bash
cargo run -p rocketmq-namesrv --bin rocketmq-namesrv-rust -- --help
```

Start with command-line overrides:

```bash
cargo run -p rocketmq-namesrv --bin rocketmq-namesrv-rust -- \
  --rocketmqHome /opt/rocketmq \
  --listenPort 9876 \
  --bindAddress 0.0.0.0
```

Start from a config file. Three examples are provided under `resource/`,
depending on what you need (see [Configuration](#configuration) below for the
difference between them):

```bash
# Small dev baseline - only the keys worth overriding locally are set.
cargo run -p rocketmq-namesrv --bin rocketmq-namesrv-rust -- \
  -c rocketmq-namesrv/resource/namesrv.toml

# Every available key, fully annotated with defaults - a reference, not
# meant to be run as-is without reviewing the paths it sets.
cargo run -p rocketmq-namesrv --bin rocketmq-namesrv-rust -- \
  -c rocketmq-namesrv/resource/namesrv-example.toml

# Production-oriented baseline with larger thread pool/queue sizes.
cargo run -p rocketmq-namesrv --bin rocketmq-namesrv-rust -- \
  -c rocketmq-namesrv/resource/namesrv-production.toml
```

Print the merged configuration and exit:

```bash
cargo run -p rocketmq-namesrv --bin rocketmq-namesrv-rust -- \
  -c rocketmq-namesrv/resource/namesrv.toml \
  -p
```

NameServer applies startup configuration in the following order.

1. Load built-in NameServer defaults and, if supplied, the NameServer settings
   from the file passed with `-c` / `--configFile`.
2. Apply `--rocketmqHome` and `--kvConfigPath` if supplied. Then load transport
   and TLS settings from the startup file, if present.
3. Overlay supported values from the Java properties snapshot at
   `configStorePath`, if present. The snapshot can override the previously set
   `rocketmqHome` and `kvConfigPath` values.
4. Apply `--listenPort` and `--bindAddress` if supplied.

NameServer skips the snapshot when the file is absent. If NameServer finds the
file and cannot read or validate it, startup fails.

## Configuration

Three example config files are provided under `resource/`, each serving a
different purpose:

| File | Purpose |
| ---- | ------- |
| [`resource/namesrv.toml`](resource/namesrv.toml) | Small dev baseline - only the keys you're likely to change for a local run; everything else falls back to its built-in default. |
| [`resource/namesrv-example.toml`](resource/namesrv-example.toml) | Fully annotated reference documenting every supported key and its default. Not meant to be run unmodified - review the paths it sets first. |
| [`resource/namesrv-production.toml`](resource/namesrv-production.toml) | Production-oriented baseline with thread-pool and queue sizes raised above the defaults; review against your own capacity plan before deploying. |

The configuration model accepts Java-style camelCase keys and Rust-style
field names where serde aliases are defined.

### Startup-only Tokio runtime overrides

The file selected with `--configFile` may contain an optional `[runtime]` section:

```toml
[runtime]
workerThreads = 2
maxBlockingThreads = 8
```

| Key | Default | Valid values |
| --- | --- | --- |
| `workerThreads` (`worker_threads`) | Available CPU parallelism, falling back to 4 | Positive integer |
| `maxBlockingThreads` (`max_blocking_threads`) | Available CPU parallelism multiplied by 4 and clamped to 3..=512, falling back to 16 | Integer from 3 through 512 |

Without a config file, without this section, or with an omitted key, the corresponding
default is retained. Overriding only `workerThreads` does not recompute the default
blocking limit. Unknown keys in `[runtime]` and duplicate camelCase/snake_case aliases
fail at startup, as do malformed TOML and invalid thread counts, before runtime construction.

These settings control the process runtime, independently of NameServer request pools
such as `clientRequestThreadPoolNums`. The blocking limit controls the managed lanes;
the Tokio blocking pool retains its additional runtime headroom. The thread name remains
`rocketmq-namesrv`, and both I/O and time drivers remain enabled. Runtime overrides are
startup-only and are not accepted by `UpdateNamesrvConfig`.

### NameServer settings

| Key | Default | Purpose |
| --- | ------- | ------- |
| `rocketmqHome` | `ROCKETMQ_HOME` / `ROCKETMQ_HOME_PROPERTY` | RocketMQ home directory used by the runtime. |
| `kvConfigPath` | `~/rocketmq-namesrv/kvConfig.json` | Persisted KV config file. |
| `configStorePath` | `~/rocketmq-namesrv/rocketmq-namesrv.properties` | Runtime config persistence path. |
| `listenPort` | `9876` | Remoting server port, configured through `ServerConfig` or CLI. |
| `bindAddress` | `0.0.0.0` | Remoting server bind address, configured through `ServerConfig` or CLI. |
| `scanNotActiveBrokerInterval` | `5000` | Broker inactivity scan interval in milliseconds. |
| `enableControllerInNamesrv` | `false` | Runs an embedded controller alongside the NameServer. |
| `clusterTest` | `false` | Enables product-environment route fallback. |
| `orderMessageEnable` | `false` | Adds `ORDER_TOPIC_CONFIG` data to route responses. |
| `configBlackList` | `configBlackList;configStorePath;kvConfigPath` | Additional runtime config keys that cannot be updated remotely. |

`UpdateNamesrvConfig` also rejects a fixed protected set that includes `rocketmqHome`, `kvConfigPath`,
`configStorePath`, and `configBlackList`. A successful response means every accepted live key was applied and
persisted. Restart-required keys are persisted but reported as restart-required; startup-only or protected keys
are rejected rather than being reported as applied.

## Embedded Usage

Use `bootstrap::Builder` when embedding the NameServer in tests or higher-level
services:

```rust,no_run
use rocketmq_namesrv::{bootstrap::Builder, NamesrvConfig};
use rocketmq_observability::TelemetryHandle;
use rocketmq_runtime::RuntimeOwner;
use rocketmq_transport::api::ServerConfig;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let owner = RuntimeOwner::new()?;
    let context = owner.root_context().component("namesrv");
    let result = owner.block_on(async {
        Builder::new(context, TelemetryHandle::noop())
            .set_name_server_config(NamesrvConfig {
                rocketmq_home: "/opt/rocketmq".to_string(),
                ..NamesrvConfig::default()
            })
            .set_server_config(ServerConfig {
                listen_port: 9876,
                bind_address: "0.0.0.0".to_string(),
                ..ServerConfig::default()
            })
            .build()
            .boot()
            .await
    });
    let report = owner.shutdown_runtime_blocking()?;
    result?;
    if !report.is_healthy() {
        return Err(std::io::Error::other("runtime shutdown incomplete").into());
    }
    Ok(())
}
```

For deterministic tests, use `boot_with_shutdown(...)` to provide an explicit
shutdown future.

## Crate Layout

| Path | Purpose |
| ---- | ------- |
| [`src/bin/namesrv_bootstrap_server.rs`](src/bin/namesrv_bootstrap_server.rs) | CLI entry point, config merge, embedded-controller config loading, and startup validation. |
| [`src/bootstrap.rs`](src/bootstrap.rs) | Runtime lifecycle, server startup, processor registration, scheduled broker scans, remoting client, and graceful shutdown. |
| [`src/processor.rs`](src/processor.rs) | Request processor dispatcher and route request metrics hook. |
| [`src/processor/default_request_processor.rs`](src/processor/default_request_processor.rs) | Broker, topic, KV, permission, and runtime config request handling. |
| [`src/processor/client_request_processor.rs`](src/processor/client_request_processor.rs) | Client topic-route lookup path. |
| [`src/processor/cluster_test_request_processor.rs`](src/processor/cluster_test_request_processor.rs) | Cluster-test route lookup with product environment fallback. |
| [`src/route`](src/route) | Route managers, route table implementations, unregister service, and zone route hook. |
| [`src/route/tables`](src/route/tables) | Concurrent tables for topic queues, brokers, clusters, live brokers, filter servers, and topic queue mapping. |
| [`src/kvconfig`](src/kvconfig) | KV config manager and persistence. |
| [`../rocketmq-observability/src/metrics/namesrv.rs`](../rocketmq-observability/src/metrics/namesrv.rs) | Low-cardinality NameServer metrics shared by OpenTelemetry and Prometheus exporters. |
| [`tests`](tests) | Network-level and route-table integration coverage. |
| [`benches`](benches) | Route manager, concurrency, and topic-table hot-path benchmarks. |

## Feature Flags

| Feature | Purpose |
| ------- | ------- |
| `observability` | Enables NameServer metrics and traces. |


The default feature is `tls`. `embedded-controller` opts into Controller integration; `otel-metrics`, `otel-traces` and `otel-logs` select signals, while `otlp-metrics`, `otlp-traces` and `otlp-logs` select exporters. Exporters require runtime configuration. Cluster-test fallback uses a transport client and bounded cache, without the full Admin SDK.

## Validation

Start with the smallest command that matches the changed area:

| Change area | Focused validation |
| ------------ | ------------------ |
| Route table implementations under `src/route/tables` | `cargo test -p rocketmq-namesrv route::tables` |
| Default request processor behavior | `cargo test -p rocketmq-namesrv default_request_processor` |
| NameServer configuration parsing | `cargo test -p rocketmq-namesrv namesrv_config_parse` |
| Route manager integration | `cargo test -p rocketmq-namesrv --test route_info_manager_integration` |
| Topic-table index equivalence | `cargo test -p rocketmq-namesrv --test topic_table_index_equivalence` |
| Benchmark code | `cargo test -p rocketmq-namesrv --benches --no-run` |

For changes spanning multiple library areas, run the crate's full library test suite:

```bash
cargo test -p rocketmq-namesrv --lib
```

Select additional checks for this crate from the repository root:
```bash
cargo fmt -p rocketmq-namesrv -- --check
cargo clippy -p rocketmq-namesrv --no-deps -- -D warnings
```

## Benchmarks

Run focused benchmarks from the workspace root:

```bash
cargo bench -p rocketmq-namesrv --bench route_manager_benchmark
cargo bench -p rocketmq-namesrv --bench route_concurrency_bench
cargo bench -p rocketmq-namesrv --bench topic_table_hot_path_bench
```

Keep benchmark comparisons on the same toolchain, hardware, route table size,
broker count, and topic distribution.

## License

RocketMQ-Rust is licensed under the Apache License 2.0. See [../LICENSE-APACHE](../LICENSE-APACHE).
