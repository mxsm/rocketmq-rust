# rocketmq-broker

[English](README.md) | [简体中文](README-zh_cn.md)

Broker runtime, remoting request processing, storage integration, and service orchestration for
[RocketMQ-Rust](../README.md). This crate provides the `rocketmq-broker-rust` binary and library entry points for
constructing a broker with an explicitly owned runtime and validated configuration.

## Capabilities

| Area | Current implementation |
|------|------------------------|
| Bootstrap | TOML and Java-properties loading, typed configuration validation, staged startup, readiness, rollback, and coordinated shutdown. |
| Requests | Send, pull, peek, pop, ack, invisible-time changes, notifications, replies, recall, queries, client/consumer management, lite subscriptions, transactions, and administration. |
| Storage | Local file storage by default; optional RocksDB backend and tiered storage integration; timer/scheduled messages and HA services. |
| Metadata | Topic configuration, queue mapping, subscriptions, consumer offsets, ordering, filters, and route information. |
| Security | Optional authentication and authorization through `rocketmq-auth`, ACL import/watch, auth administration, and separately authorized maintenance requests. |
| Operations | Long polling, deferred requests, fast failure, housekeeping, registration, controller-mode integration, and shutdown reports. |
| Observability | Optional metrics, traces, and log exporters; process health probes and configurable logging. |

Availability depends on the selected storage backend, Cargo features, runtime configuration, and broker role.
This list does not imply complete Java broker feature parity.

## Architecture

![Broker configuration, lifecycle, request dispatch, and storage architecture](../resources/rocketmq-broker-architecture.svg)

The binary resolves configuration into `ValidatedBrokerConfig` and passes runtime and telemetry handles to `Builder`.
`BrokerBootstrap` advances through `Configured`, `Initialized`, and `Running` states. Startup failures trigger rollback
of completed startup work. The binary uses `boot_with_lifecycle` to publish readiness and shut down services under the
shared process deadline.

Normal and fast remoting listeners use the same dispatcher as `EmbeddedBroker`. The dispatcher applies
configured security checks and routes requests to processors backed by storage and metadata services. NameServer
registration and optional controller coordination are separate from client request dispatch.

| Public API | Contract |
|------------|----------|
| `Builder::new` | Requires a `ChildServiceContext` and `TelemetryRuntimeGuard`; `with_validated_config` supplies a `ValidatedBrokerConfig`. `build` returns `BrokerBootstrap<Configured>`. |
| `BrokerBootstrap::initialize` / `start` | Consume the preceding state and return the next state or `BrokerStartupError`. |
| `BrokerBootstrap<Running>` | Exposes `readiness()` and an asynchronous, consuming `shutdown()`. |
| `BrokerBootstrap::boot_with_lifecycle` | Runs under `ServiceLifecycle` and returns lifecycle/startup errors to the caller. |
| `EmbeddedBroker` | Owns the embedded Broker lifecycle and dispatches in-process requests. |
| `config` | Exposes raw loading, Java-properties conversion, typed sections, and validated configuration APIs. |

The convenience `boot()` method logs startup failures and returns `()`; callers that need to handle errors should use
the staged methods or `boot_with_lifecycle`. `BrokerRuntime` and most implementation modules are crate-private.

## Source Map

| Source | Responsibility |
|--------|----------------|
| [`src/bin/broker_bootstrap_server.rs`](src/bin/broker_bootstrap_server.rs) | CLI/config resolution, security bootstrap, telemetry setup, and process lifecycle. |
| [`src/config`](src/config) | Canonical schema, field ownership, conversion, and semantic validation. |
| [`src/broker_bootstrap.rs`](src/broker_bootstrap.rs), [`src/lifecycle.rs`](src/lifecycle.rs) | Builder, typed startup states, errors, and readiness evidence. |
| [`src/broker_runtime/composition.rs`](src/broker_runtime/composition.rs) | Runtime component construction. |
| [`src/broker_runtime/data_plane.rs`](src/broker_runtime/data_plane.rs), [`metadata.rs`](src/broker_runtime/metadata.rs) | Storage backend selection and metadata managers. |
| [`src/broker_runtime/control_plane.rs`](src/broker_runtime/control_plane.rs), [`control_plane/auth.rs`](src/broker_runtime/control_plane/auth.rs) | Control services, auth runtime, and auth administration. |
| [`src/broker_runtime/request_pipeline.rs`](src/broker_runtime/request_pipeline.rs), [`request_pipeline/startup.rs`](src/broker_runtime/request_pipeline/startup.rs) | Processor composition and normal/fast listener startup. |
| [`src/processor/dispatcher.rs`](src/processor/dispatcher.rs) | Shared dispatch, security checks, fast-failure decisions, and processor selection. |
| [`src/broker_runtime/lifecycle.rs`](src/broker_runtime/lifecycle.rs), [`shutdown_report.rs`](src/broker_runtime/shutdown_report.rs) | Service startup, rollback, shutdown, and completion reporting. |
| [`src/broker_runtime/deferred.rs`](src/broker_runtime/deferred.rs), [`deferred_producer.rs`](src/broker_runtime/deferred_producer.rs) | Deferred request admission and owned workers. |
| [`src/topic`](src/topic), [`subscription`](src/subscription), [`offset`](src/offset), [`pop`](src/pop), [`transaction`](src/transaction) | Topic, subscription, consumption, and transaction services. |

## Build and Local Startup

Run commands from the workspace root with the repository's pinned Rust `1.95.0` toolchain:

```bash
cargo build -p rocketmq-broker --bin rocketmq-broker-rust --release
```

Start a reachable [NameServer](../rocketmq-namesrv/README.md) first. In ordinary standalone startup, failure to register
with any configured NameServer fails broker startup. The binary falls back to `127.0.0.1:9876` when no address is supplied.

Create `conf/broker.toml` with this configuration for a single local master. All listeners shown here bind to loopback:

```toml
[broker]
namesrvAddr = "127.0.0.1:9876"
brokerIp1 = "127.0.0.1"
listenPort = 10911
storePathRootDir = "./store"

[broker.brokerServerConfig]
bindAddress = "127.0.0.1"

[broker.brokerIdentity]
brokerName = "broker-a"
brokerClusterName = "DefaultCluster"
brokerId = 0

[store]
storeType = "LocalFile"
brokerRole = "ASYNC_MASTER"
storePathRootDir = "./store"
haListenAddress = "127.0.0.1"
haListenPort = 10912
```

Set `ROCKETMQ_HOME` to an existing installation/configuration directory for predictable configuration discovery.
For this workspace-local example, use the workspace directory. The development security profile below checks that
configured listeners use loopback; authentication and authorization remain disabled in this example.

Windows PowerShell:

```powershell
$env:ROCKETMQ_HOME = "$PWD"
$env:ROCKETMQ_SECURITY_PROFILE = "development-insecure-loopback"
cargo run -p rocketmq-broker --bin rocketmq-broker-rust -- -c ./conf/broker.toml -n "127.0.0.1:9876"
```

Linux/macOS:

```bash
export ROCKETMQ_HOME="$PWD"
export ROCKETMQ_SECURITY_PROFILE=development-insecure-loopback
cargo run -p rocketmq-broker --bin rocketmq-broker-rust -- -c ./conf/broker.toml -n "127.0.0.1:9876"
```

The normal remoting port is `10911`; the fast port is derived as `listenPort - 2` (`10909`). The HA port is configured
separately (`10912` here). Use distinct ports and storage directories for each broker instance. For remote clients,
configure an appropriate advertised address, listener bindings, and security material before deployment.

## Command Line

Append these flags after Cargo's `--`, or pass them directly to the built binary:

| Flag | Purpose |
|------|---------|
| `-c, --configFile <FILE>` | Select a configuration file. `.toml` selects TOML; `.conf` and `.properties` select Java properties. |
| `--config-format <toml\|properties>` | Explicitly select the configuration parser. Prefer the matching file extension. |
| `--conversion-report <FILE>` | Set the JSON report destination when loading Java properties. |
| `-p, --printConfigItem` | Validate and print broker/store properties, then exit before telemetry, storage, and service listener startup. |
| `-m, --printImportantConfig` | Print a selected subset of properties; mutually exclusive with `-p`. |
| `-n, --namesrvAddr <ADDR>` | Override the NameServer list; quote semicolon-separated addresses for multiple servers. |
| `--log-filter <DIRECTIVE>` | Override the startup log filter. |
| `-h, --help` | Print CLI help. |
| `-V, --version` | Print the package version. The standalone `--version --verbose` form also prints build artifact/feature metadata. |

```bash
cargo run -p rocketmq-broker --bin rocketmq-broker-rust -- --help
cargo run -p rocketmq-broker --bin rocketmq-broker-rust -- --version --verbose
cargo run -p rocketmq-broker --bin rocketmq-broker-rust -- -c ./conf/broker.toml -p
```

`-p` and `-m` still validate configuration and the resolved home directory value. Their output is a diagnostic property
listing, not a reusable canonical TOML file. These modes do not test NameServer connectivity, storage opening, or the full
security/telemetry startup path. Java-properties loading still writes its conversion report in printing mode.

| Exit code | Meaning |
|-----------|---------|
| `0` | Successful completion, including help, version, and configuration printing. |
| `2` | Clap argument parsing errors, such as unknown flags or conflicting print modes. |
| `70` | Errors returned by the service entry point, including argument value validation, config loading/validation, an explicitly empty `ROCKETMQ_HOME`, and startup/shutdown failures. |

## Configuration Contract

Configuration file selection is: explicit `-c`, then `$ROCKETMQ_HOME/conf/broker.toml` if present, then defaults.
Automatic file discovery requires `ROCKETMQ_HOME` to be set. When it is unset, home validation falls back to the current
directory, but this fallback does not trigger automatic config-file discovery. An explicitly empty value is rejected.
NameServer selection is: `-n`, then `NAMESRV_ADDR`, then `broker.namesrvAddr`, then `127.0.0.1:9876`.
An explicitly empty `NAMESRV_ADDR` currently selects the loopback fallback, overriding the file value; unset it to use
the file's addresses.

The canonical TOML uses `[broker]`, `[store]`, `[logging]`, and `[observability]` sections. Unknown fields are rejected;
the former flat broker/store layout is not accepted. Validated configuration normalizes derived fields and checks
ports, addresses, role constraints, resource budgets, and security prerequisites before runtime construction.

| Canonical field | Meaning or constraint |
|-----------------|-----------------------|
| `broker.brokerIp1` / `broker.listenPort` | Advertised remoting address and authoritative normal listener port. |
| `broker.brokerServerConfig.bindAddress` | Local listener binding; separate from the advertised address. |
| `broker.brokerIdentity` | Cluster/name/ID. Outside controller mode, master roles require ID `0`, and slaves require a nonzero ID. |
| `broker.storePathRootDir` | Broker metadata root; bootstrap file logs are placed under its `logs` directory. |
| `store.storePathRootDir` / `store.storePathCommitLog` | Message-store root and optional commitlog override. By default, commitlog is under the store root. The broker and store roots are independent settings. |
| `store.storeType` | `LocalFile` by default; selecting `RocksDB` requires the `rocksdb_store` build feature. |
| `store.brokerRole` | `ASYNC_MASTER`, `SYNC_MASTER`, or `SLAVE`, subject to role/identity validation. |
| `store.haListenAddress` / `store.haListenPort` | HA listener configuration; the HA port must not collide with either remoting port. |
| `broker.enableControllerMode` / `broker.controllerAddr` | Controller mode requires valid controller addresses and compatible heartbeat settings. |

Do not set `broker.brokerServerConfig.listenPort`, `store.enableControllerMode`, or `store.duplicationEnable`:
these are derived from `broker.listenPort`, `broker.enableControllerMode`, and `broker.duplicationEnable` respectively.
Supplying them under the derived owner is rejected even if the values agree.

DLedger mode is explicitly unsupported; enabling it or supplying DLedger identity/path settings is rejected.
Enabling `store.coldDataFlowControlEnable` is also rejected at runtime startup because the legacy cold-data queue
lacks the required owned shutdown contract.

### Java Properties Migration

The converter maps supported Java keys to their canonical broker/store owners and rejects unknown keys, duplicate
assignments, conflicting aliases, invalid values, and DLedger settings. Java `storeType=default` and
`storeType=defaultRocksDB` map to the Rust backend names; those Java values are not the canonical TOML values.

```bash
cargo run -p rocketmq-broker --bin rocketmq-broker-rust -- -c ./conf/broker.conf --config-format properties --conversion-report ./conf/broker.conversion.json -p
```

The conversion report records mappings, warnings, and redacted value states. Its default path replaces the source
extension with `.conversion.json`, and report-write failure prevents startup. Conversion loads configuration into
memory; it does not emit a replacement TOML file or copy referenced ACL, certificate, or other files.

### Authentication and Security Bootstrap

Merge these fields into the existing `[broker]` table after provisioning the referenced auth metadata and ACL file:

```toml
[broker]
authConfigPath = "./store/auth"
aclFile = "./conf/plain_acl.yml"
aclFileWatchEnabled = true
authenticationEnabled = true
authorizationEnabled = true
signatureAlgorithm = "HmacSHA1"
```

Both security flags default to `false`. Authorization requires authentication, and enabling either requires a nonempty
`authConfigPath`. The broker builds and shares the auth runtime with its dispatcher and auth admin service; outbound
broker RPC credentials are configured separately. See [rocketmq-auth](../rocketmq-auth/README.md) for ACL format,
credential handling, whitelist behavior, reload, and provider limitations.

The binary also supports `ROCKETMQ_SECURITY_PROFILE=secure-enforced`, which requires both auth flags and the bootstrap
environment settings `ROCKETMQ_SECURITY_TRUST_ANCHOR`, `ROCKETMQ_SECURITY_TLS_CERT`, `ROCKETMQ_SECURITY_TLS_KEY`,
`ROCKETMQ_SECURITY_SECRET_PROVIDER=mounted-files`, `ROCKETMQ_SECURITY_ADMIN_IDENTITY`, and
`ROCKETMQ_SECURITY_REQUEST_POLICY`. This checks startup material before listener binding. Transport TLS still needs
its own configuration under `broker.brokerServerConfig.tlsConfig`; bootstrap environment variables do not enable it.
With no profile or other bootstrap material, this additional bootstrap check is disabled.

Outbound NameServer/Broker RPC TLS is configured separately from the listener.
Build with `--features tls` and use the startup-only canonical field:

```toml
[broker.brokerClientTlsConfig]
enable = true
configFile = ""
testModeEnable = false

[broker.brokerClientTlsConfig.client]
authServer = true
trustCertPath = "/run/secrets/backend-ca.pem"
# Optional mutual TLS: supply both certPath and keyPath.
```

The peer's actual DNS/IP must match the certificate SAN. If `trustCertPath` is
absent, the existing native trust store is used. Private inner-client credentials
still supply RPC authentication. This new field defaults to TLS off; enabling it
requires direct typed settings with no implicit properties file, no test mode and
verified server certificates. It is absent from remote GetBrokerConfig properties
and cannot be changed through runtime or CAS patches. Debug output and validation
errors do not echo its material paths; existing listener TLS and legacy properties
contracts remain separate.

Privileged maintenance requests use a dedicated authorization path. Their routes require maintenance configuration,
an initialized auth runtime, and a validated maintenance policy reference; they are not enabled by the auth flags alone.

### Replicating dynamic users, ACLs and Topics in Controller HA

`broker.authMetadataSyncEnabled` defaults to `false`. Enable it on every Broker in one Rust Controller HA group
when provisioning the group. Use the same private protocol version on all members. Back up the auth directories,
Topic files and Controller data together. Reconcile differences before migrating existing data. The elected master's dynamic records replace the followers' records, including deletions.
Keep YAML accounts, bootstrap users and internal credentials consistent across nodes. They remain local.
Use separate names for static and dynamic accounts.

1. Set `enableControllerMode`, `authenticationEnabled`, `authorizationEnabled` and `authMetadataSyncEnabled` to
   `true` in the existing `[broker]` table. Configure matching internal RPC credentials and signature algorithms.
2. Mount a file containing exactly 32 random bytes, without encoding or a trailing newline. Set
   `ROCKETMQ_AUTH_SYNC_KEY_FILE` to its path on the Brokers only. Use a separate key for each group.
   Preserve that key for recovery. Keep clocks synchronized within 30 seconds.
3. Prefer sending user and ACL writes to the current master. Java clients use the existing Admin commands.
   A synchronized follower relays a signed cluster write to the master, which verifies the original credentials and
   permissions. Duplicate creates must match the existing account exactly. A stale concurrent write may fail.
   The private Broker RPC (6101) requires the internal signature and an authenticated group envelope.
   Java Brokers cannot participate in this replication protocol.

The Rust Admin CLI binds `-b` writes to the addressed Broker. Use the master when synchronization is on.
Replicas reject these direct writes. Copy and repair commands default to a local destination. To apply them
to an entire replicated group, explicitly name the group and target its master. The Broker checks the group,
master, epoch and published revision under the mutation lock. After a conflict, compare again before resuming.
Legacy Admin clients without the optional `authWriteScope` field retain broadcast and forwarding behavior.

Retry an interrupted user deletion before reusing the name. The Broker removes any remaining ACL even when
the user is already absent. A leftover ACL blocks creation of a new user with the same name.

Followers poll every 250 ms. A returning replica fetches a fresh snapshot, installs it and compares its local
view before reporting eligibility to the Controller. HTTP `/readyz` reflects process startup and NameServer
registration may already be visible. Check the Controller's sync state set and a signed read on each replica
to verify auth recovery. A group key mismatch keeps the returning replica out of the sync state set and
blocks client requests even if HTTP returns 200.

The master checks its Controller write lease and Store readiness before accepting writes, publishing
snapshots and confirming replication. Each poll requires the Controller leader's membership view and a reverse
RPC to the follower's registered Broker address. Allow direct connections in both directions within the group.
Use the same private RPC version on every Broker. A follower stops serving client requests after three seconds
without an authenticated in-sync response, or when it learns of its removal from the set. A durable installation
can still qualify it for admission or election. Cluster Proxy refreshes user and ACL data on each check.

On a role change the follower first obtains the new master's matching CommitLog epoch history.
If the master is still waiting for a lease, the next Controller refresh retries the transition. A replica with
incompatible history remains fenced. The authentication snapshot cannot repair a divergent message log.
Cluster Proxy waits up to 60 seconds for a usable master route and a successful metadata probe at startup.

Send Topic administration to the current master. Single, batch, static, conditional and delete operations
require durable replication of Topic configuration and queue mappings before returning success. Followers
fetch the complete Topic snapshot only when needed. This replaces periodic Topic pulls in enabled groups.
The guarantee applies to successful Admin calls. Implicit Topic creation during a send and periodic
subscription group replication do not have this barrier. Provision consumer groups ahead of a failover.

After a complete outage each Broker validates its local `auth-recovery.v1` against the group key, durable
authentication data, both Topic versions and the Controller's retained membership and term. A matching
record can qualify that Broker for election. It never restores a write lease or previous acknowledgements.
Keep the original volumes, registered addresses and group key. An established group with no valid records
cannot bootstrap from empty state. For older groups without records or a key change, plan a migration
to a newly provisioned group with verified data. Never erase Controller history to force an election.

A successful replicated write requires durable local snapshots and fresh acknowledgements from every
other member of the same committed set, subject to `minInSyncReplicas`. A changed term, membership or
set epoch invalidates outstanding confirmations. The master waits up to two seconds for acknowledgements.
A timeout (`RpcTimeOut`) may leave local changes. Rust Admin reports `replication_unconfirmed` for an
unconfirmed replicated write. Verify the elected master and every replica before retrying. Users and ACLs
remain in separate files. Failed installations retry the affected writes before acknowledging the snapshot.
The encrypted channel accepts 8 KiB requests and 8 MiB responses. The authentication snapshot (including
its 21-byte header) and the separate Topic snapshot must each fit within one response. Direct larger
individual writes to the master.

### Logging and Observability

The startup log filter precedence is `--log-filter`, `RUST_LOG`, `logging.filter`, legacy root `logFilter`, then the
default filter. Runtime filter reload is controlled separately by `logging.reload.enabled`.

For Prometheus, build with `--features prometheus` and add these sections:

```toml
[observability.metrics]
exporter = "prometheus"

[observability.prometheus]
host = "127.0.0.1"
port = 5557
path = "/metrics"
```

Exporters are disabled by default. A build feature makes an exporter available; runtime configuration selects it.
Legacy flat telemetry fields are rejected. Supported environment overrides take precedence over matching
`[observability]` values when present, including `ROCKETMQ_METRICS_EXPORTER`, `ROCKETMQ_METRICS_BIND_ADDR`, and
`ROCKETMQ_METRICS_PATH`. See [rocketmq-observability](../rocketmq-observability/README.md) for the complete signal and
exporter configuration.

## Readiness and Shutdown

Set `ROCKETMQ_HEALTH_BIND_ADDR` to an address such as `127.0.0.1:5558` to enable the shared lifecycle HTTP listener.
`/readyz` reports readiness and `/livez` reports liveness using HTTP `200` or `503`. No probe listener is started when
the variable is absent. This listener also exposes the shutdown-triggering `/drainz` route; restrict access accordingly.
`/drainz` accepts only `POST` by default and answers `GET` with `405`. Set
`ROCKETMQ_HEALTH_DRAIN_METHODS=GET,POST` when a Kubernetes `preStop.httpGet` hook calls it; the repository charts
and manifests already set it.

Broker readiness checks the normal and fast listeners, storage readiness, installed processors, resolved security
state, and registration readiness. The storage readiness field is not a guarantee that the current role/controller
lease permits producer writes.

RocksDB configuration managers sharing a store close it once; independently opened stores close separately.
The internal `store_instance_id` helper and `closed_store_ids` set deduplicate shared cores during shutdown.
These pointer-derived IDs are valid for in-process comparison while the cores are alive; they may be reused after
release and are not stable across reopens or process restarts.

Signal handling and lifecycle shutdown share a deadline configured by `ROCKETMQ_SHUTDOWN_TIMEOUT_SECONDS`
(default `45`, accepted range `1..=300`). Startup rollback and shutdown reports account for owned services;
an unhealthy shutdown result propagates to a nonzero binary exit status.

### Transaction Maintenance

Transaction checks and operation batching use an injected parent task group.
Cancellation stops new operation admission even if the batch task is aborted
before its first poll. Cooperative shutdown closes the existing queues, waits
for active batches, and writes remaining partial batches while the Store is
still available. Queue retirement is permanent for that service instance.
Compatibility constructors remain available; production composition supplies
the owner. See the [transaction service](src/transaction/queue/default_transactional_message_service.rs).

A failed append retains its body and resource reservations. The Broker shutdown
report remains unhealthy, and the service is retained for inspection or retry.
The shared Broker deadline bounds the drain; aborting at that deadline cannot
establish durability. The [lifecycle coordinator](src/broker_runtime/lifecycle.rs)
enforces this order before releasing the Store.

Transaction-metrics persistence uses the bounded serial scheduler with explicit
`MissedTickPolicy::Skip`: a delayed flush neither replays missed ticks nor
overlaps another flush. Shutdown also performs a final dirty-metrics persist.
This consumer policy does not change the runtime's legacy scheduler defaults.

## Feature Flags

| Feature | Build-time capability |
|---------|-----------------------|
| `local_file_store` | Default feature; enables the local file storage path. |
| `rocksdb_store` / `rocksdb-store` | Optional RocksDB backend and metadata integration; the hyphenated name is an alias. |
| `extended_timeline` | Forwards extended timer timeline support to `rocketmq-store`. |
| `tieredstore` | Enables tiered storage integration and includes `local_file_store`. |
| `observability` | Groups `otel-metrics` and `otel-traces`. |
| `otel-metrics` / `otel-traces` / `otel-logs` | Instrumentation/export support for the selected signal. |
| `otlp-metrics` / `otlp-traces` / `otlp-logs` | OTLP exporter support for the selected signal. |
| `prometheus` / `metrics-prometheus` | Prometheus exporter support; `metrics-prometheus` is an alias. |
| `production-observability` | Groups Prometheus metrics, OTLP traces, and OTLP logs. |
| `production` | Groups local file storage and `production-observability`; runtime exporters and security still require configuration. |
| `test-support` | Test support feature. |

Selecting `RocksDB` without its compiled backend fails instead of falling back to local files. Tiered storage is not
activated merely by compiling `tieredstore`; when configured with an enabled storage level, it requires
`store.storeType = "LocalFile"`. See [rocketmq-store](../rocketmq-store/README.md) for storage configuration.

## Runtime default Lite event limit

`maxClientEventCount` can change through the existing generation-bound Broker
configuration transaction. Runtime writes accept canonical integers from 1 to
10000. Existing startup validation still accepts its previous positive range;
SRE automation requires the observed before value to be within 1..10000 too,
so its recorded rollback remains representable by the same runtime contract.

The arrival listener, POP Lite owner and Lite manager share the published
configuration source. Positive group overrides keep precedence. Lowering the
default changes subsequent policy selection; it preserves queued/reserved
payloads and their permits, and does not raise the shared count/byte budgets.

The extensible `GetBrokerConfig` response includes
`maxClientEventCountRuntimeVersion:1` only after all three consumers are wired.
Its value and config-generation header refer to the same captured configuration
snapshot. The marker is a read-only capability, absent from startup properties
and runtime patch keys. Old or unrecognized markers do not establish runtime
support merely because the value is visible. The strict `GetBrokerMutationConfig`
body remains unchanged. This capability does not attest software version, target
membership, recovery or execution qualification.

## Validation and Benchmarks

Select checks for the affected behavior. Configuration and startup contract tests include:

```bash
cargo fmt -p rocketmq-broker -- --check
cargo test -p rocketmq-broker --test config_contract --test java_config_conversion
cargo test -p rocketmq-broker --test broker_readiness --test broker_process_startup
```

Run storage-specific tests with the corresponding features when changing those paths. Broker benchmark targets include:

```bash
cargo bench -p rocketmq-broker --bench consumer_manager_benchmark
cargo bench -p rocketmq-broker --bench consumer_filter_benchmark
cargo bench -p rocketmq-broker --bench subscription_group_manager_benchmark
cargo bench -p rocketmq-broker --bench schedule_message_service_performance
cargo bench -p rocketmq-broker --bench broker_runtime_lifecycle_bench
```

Keep toolchain, features, backend, and workload consistent when comparing measurements. See
[`Cargo.toml`](Cargo.toml) for all declared benchmark targets.

### Hashing topic and consumer-group keys

The Broker keeps randomized hashing for its topic, queue, offset and statistics tables. A frame-pointer
profile of commit `784170426` on an i7-11700K measured about 1,800 user cycles per message in
SipHash during single-connection asynchronous sends with 1 KiB bodies and 256 requests in flight.
The request task used 143,600 cycles, or 63% of the sampled Broker total. This puts the attributed
SipHash cost at about 0.8% of Broker user cycles in that run. The sample covers all default-hashed
tables together, and individual tables receive only a share of that cost.

Topic and group names can come from clients. A change to a particular table's hasher needs a
representative profile isolating that table, a measured end-to-end benefit and a review of collision
resistance for its input keys.

## License

RocketMQ-Rust is licensed under the Apache License 2.0. See [LICENSE-APACHE](../LICENSE-APACHE).
