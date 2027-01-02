# rocketmq-proxy

[![Crates.io](https://img.shields.io/crates/v/rocketmq-proxy.svg)](https://crates.io/crates/rocketmq-proxy)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](../LICENSE-APACHE)

`rocketmq-proxy` is the RocketMQ proxy runtime for the
[rocketmq-rust](https://github.com/mxsm/rocketmq-rust) workspace. It exposes
the Apache RocketMQ v2 gRPC `MessagingService`, provides an optional remoting
compatibility ingress, and routes proxy operations to either an existing
RocketMQ cluster or an embedded local broker runtime.

This crate is intended for users who need a Rust-native RocketMQ proxy process
and for contributors working on the proxy, auth, client, broker, and remoting
integration surface.

[中文文档](README-zh_cn.md)

## Capabilities

- gRPC proxy runtime for the Apache RocketMQ v2 `MessagingService` protocol.
- Cluster mode that talks to NameServer and broker nodes through
  `rocketmq-client-rust` and `rocketmq-transport`.
- Local mode that starts an embedded broker-backed service manager for
  development, integration tests, and single-process deployments.
- Optional remoting ingress for common RocketMQ client request codes.
- Authentication and authorization integration through `rocketmq-auth`,
  including gRPC metadata authentication, remoting ACL signatures, ACL file
  reload, and cluster metadata lookup.
- Session management for heartbeats, client settings, receipt handles, lite
  subscriptions, telemetry links, prepared transactions, and client
  termination.
- Request hooks and in-memory metrics snapshots, with optional OpenTelemetry
  metric emission behind the `observability` feature.

## Architecture

![rocketmq-proxy architecture](../resources/proxy-architecture.svg)

The runtime is assembled by `ProxyRuntimeBuilder`:

- `ProxyRuntime` runs its services in the application's injected child scope and starts the gRPC server.
- `ProxyGrpcService` implements the generated v2 `MessagingService` server.
- `ProxyRemotingDispatcher` adapts selected remoting request codes to the same
  processor model when remoting ingress is enabled.
- `DefaultMessagingProcessor` validates requests and delegates route, metadata,
  assignment, message, consumer, and transaction work to a `ServiceManager`.
- `ClusterServiceManager` forwards work to the configured RocketMQ cluster.
- `LocalServiceManager` runs against an embedded broker facade.

Automatically assembled Cluster and Local services use an internal `dependency_service_context` derived from
the application's injected parent context. Injected service managers and custom processors do not create this child
context. Cleanup stops dependency health, the Broker Remoting handler, the dependency task group, authentication,
and the parent Proxy task group, in that order, using one shared deadline and collecting cleanup failures.

### Cluster startup

The built-in Cluster backend checks NameServer for a master in the configured
cluster and reads its runtime metadata before binding gRPC or Remoting. Both
reads share one probe deadline. Java Brokers may omit `authWriteScope`. If a
Broker supplies it, the scope must be available and match the cluster and Broker
group. A successful probe confirms access to this Broker's metadata only.

During a cold start, the Proxy retries transient failures, timeouts and Broker
permission denials for up to 60 seconds in total. An HA Broker awaiting its first
lease can return the same denial as invalid credentials. The Proxy keeps the
configured signer on every attempt, so a permanent denial can delay startup
failure by up to a minute. Shutdown cancels the wait. Local mode keeps its
single initial probe.

## Protocol Surface

### gRPC

The generated gRPC service is built from [`service.proto`](../rocketmq-proxy-core/proto/service.proto)
and currently implements:

| RPC | Purpose |
| --- | --- |
| `QueryRoute` | Resolve topic route data. |
| `Heartbeat` | Register and refresh client session state. |
| `SendMessage` | Send single or batched messages. |
| `QueryAssignment` | Resolve consumer queue assignment. |
| `ReceiveMessage` | Stream pop-style receive responses. |
| `AckMessage` | Acknowledge received messages and clear tracked handles. |
| `ForwardMessageToDeadLetterQueue` | Move messages to DLQ. |
| `PullMessage` | Stream pull responses for queue-based consumption. |
| `UpdateOffset`, `GetOffset`, `QueryOffset` | Manage consumer progress. |
| `EndTransaction` | Commit or roll back prepared transaction state. |
| `Telemetry` | Exchange client settings and server-side commands. |
| `NotifyClientTermination` | Clear session-owned proxy state. |
| `ChangeInvisibleDuration` | Renew or update receipt handles. |
| `RecallMessage` | Recall delayed messages when supported by the backend. |
| `SyncLiteSubscription` | Track lite subscription membership. |

### Remoting Ingress

Remoting ingress is disabled by default. When enabled, the proxy listens on the
configured remoting address and handles the common client-facing request codes:

- route and assignment: `GetRouteinfoByTopic`, `QueryAssignment`
- producer: `SendMessage`, `SendMessageV2`, `SendBatchMessage`
- client lifecycle: `HeartBeat`, `UnregisterClient`, `CheckClientConfig`
- consumer membership and notifications: `GetConsumerListByGroup`,
  `NotifyConsumerIdsChanged`, `NotifyUnsubscribeLite`
- consumer operations: `PullMessage`, `LitePullMessage`, `UpdateConsumerOffset`,
  `QueryConsumerOffset`, `GetMaxOffset`, `GetMinOffset`,
  `SearchOffsetByTimestamp`
- lite metadata: `GetBrokerLiteInfo`, `GetParentTopicInfo`,
  `GetLiteTopicInfo`, `GetLiteGroupInfo`
- local-mode passthrough: `LockBatchMq`, `UnlockBatchMq`

Auth administration request codes are intentionally rejected by the proxy
remoting ingress and should be sent to broker administration endpoints.

## Requirements

- Stable Rust `1.95.0`, matching the pinned workspace toolchain.
- A reachable RocketMQ NameServer for cluster mode.
- Writable local storage for local mode and file-based auth metadata.
- Optional: an OpenTelemetry metrics pipeline when the `observability` feature
  is enabled.

## Installation

From the workspace root:

```bash
cargo build -p rocketmq-proxy
```

The binary target is `rocketmq-proxy-rust`:

```bash
cargo run -p rocketmq-proxy --bin rocketmq-proxy-rust -- --help
```

## Quick Start

### Cluster Mode

Start a proxy that exposes gRPC on `0.0.0.0:8081` and uses an existing
NameServer:

```bash
cargo run -p rocketmq-proxy --bin rocketmq-proxy-rust -- \
  --mode cluster \
  --namesrvAddr 127.0.0.1:9876 \
  --grpcListenAddr 0.0.0.0:8081
```

Print the effective startup configuration without binding sockets:

```bash
cargo run -p rocketmq-proxy --bin rocketmq-proxy-rust -- \
  --namesrvAddr 127.0.0.1:9876 \
  --printConfig
```

### Local Mode

Start the proxy with an embedded broker-backed service manager:

```bash
cargo run -p rocketmq-proxy --bin rocketmq-proxy-rust -- \
  --mode local \
  --grpcListenAddr 127.0.0.1:8081
```

Local mode is useful for development and integration scenarios where a
single-process proxy plus broker runtime is preferred.

### Enable Remoting Ingress

```bash
cargo run -p rocketmq-proxy --bin rocketmq-proxy-rust -- \
  --mode cluster \
  --namesrvAddr 127.0.0.1:9876 \
  --grpcListenAddr 0.0.0.0:8081 \
  --enableRemoting \
  --remotingListenAddr 0.0.0.0:8080
```

## Configuration

The proxy can load a TOML, YAML, JSON, or other format supported by the
[`config`](https://docs.rs/config/) crate:

```bash
cargo run -p rocketmq-proxy --bin rocketmq-proxy-rust -- -c proxy.toml
```

CLI options override the loaded file for the fields they control:

```text
rocketmq-proxy-rust [-c <proxy.toml>] [--mode cluster|local]
  [--grpcListenAddr <host:port>]
  [--enableRemoting] [--remotingListenAddr <host:port>]
  [--remotingAccessAddr <host[:port]>]
  [--namesrvAddr <host:port>] [--printConfig]
```

Example TOML:

```toml
mode = "cluster"
enableAclRpcHookForClusterMode = false

[grpc]
listenAddr = "0.0.0.0:8081"
maxDecodingMessageSize = 8388608
maxEncodingMessageSize = 8388608
concurrencyLimitPerConnection = 256
useEndpointPortFromRequest = false

[remoting]
enabled = true
listenAddr = "0.0.0.0:8080"

[cluster]
namesrvAddr = "127.0.0.1:9876"
brokerClusterName = "DefaultCluster"
instanceName = "rocketmq-proxy-cluster"
mqClientApiTimeoutMs = 3000
queryAssignmentStrategyName = "AVG"
producerGroupPrefix = "PROXY_SEND"
sendMessageTimeoutMs = 3000
routeCacheTtlMs = 5000
metadataCacheTtlMs = 5000

[local]
brokerClusterName = "DefaultCluster"
brokerName = "rocketmq-proxy-local"
brokerIp = "127.0.0.1"
brokerListenPort = 10911
storeRootDir = "store/proxy/local-broker"

[runtime]
routePermits = 512
producerPermits = 1024
consumerPermits = 1024
consumerResponsePermits = 1024
consumerResponseBytes = 67108864
clientManagerPermits = 512
routeRatePerSecond = 0
producerRatePerSecond = 0
consumerRatePerSecond = 0
clientManagerRatePerSecond = 0

[session]
clientTtlMs = 60000
receiptHandleTtlMs = 300000
autoRenewEnabled = true
minLongPollingTimeoutMs = 5000
maxLongPollingTimeoutMs = 20000

[auth]
authenticationEnabled = false
authorizationEnabled = false
authConfigPath = "store/proxy/auth"
aclFile = ""
aclFileWatchEnabled = false
```

### Important Settings

| Setting | Default | Description |
| --- | --- | --- |
| `mode` | `cluster` | `cluster` forwards to a RocketMQ cluster; `local` uses the embedded broker-backed service manager. |
| `grpc.listenAddr` | `0.0.0.0:8081` | gRPC bind address for the v2 `MessagingService`. |
| `remoting.enabled` | `false` | Enables the remoting compatibility ingress. |
| `remoting.listenAddr` | `0.0.0.0:8080` | Remoting bind address when enabled. |
| `remoting.accessAddr` | unset | Address that Remoting route responses return for every Broker, as `host` or `host:port` (a bare host keeps the listen port), so Remoting clients send and pull through the proxy. Unset uses the listen address, or this host's address when listening on all interfaces. Set it behind NAT, in containers, or behind a load balancer. |
| `cluster.namesrvAddr` | unset | NameServer address used by cluster mode. |
| `cluster.brokerClusterName` | `DefaultCluster` | Broker cluster that cluster mode serves; also the ACL `Cluster` resource unless `auth.clusterName` is set. |
| `cluster.routeCacheTtlMs` | `5000` | Route cache TTL used by cluster clients. |
| `runtime.consumerResponsePermits` | `1024` | Maximum concurrent Receive/Pull response streams retaining broker results. |
| `runtime.consumerResponseBytes` | `67108864` | Hard retained-byte budget shared by Receive/Pull response streams. |
| `runtime.*RatePerSecond` | `0` | Optional per-boundary QPS limits; zero disables rate limiting without changing inflight permits. |
| `cluster.metadataCacheTtlMs` | `5000` | Cache lifetime for topic message types and subscription groups. User and ACL lookups bypass this cache. |
| `dependencyHealth.timeoutMs` | `3000` | Timeout for one complete backend probe. Cluster startup also has a 60-second overall probe budget. |
| `enableAclRpcHookForClusterMode` | `false` | Adds the proxy inner credentials as an ACL RPC hook for cluster calls. |
| `runtime.*Permits` | varies | Per-area concurrency guards for route, producer, consumer, and client-manager RPCs. |
| `session.clientTtlMs` | `60000` | Client session TTL. |
| `session.receiptHandleTtlMs` | `300000` | Receipt handle tracking TTL. |
| `auth.authenticationEnabled` | `false` | Enables request authentication. |
| `auth.authorizationEnabled` | `false` | Enables ACL authorization. |
| `auth.clusterName` | blank | Overrides the mode's `brokerClusterName` for Broker selection in cluster mode and for the ACL `Cluster` resource. Blank follows the mode. |

## Authentication

`ProxyAuthRuntime` maps proxy auth settings to `rocketmq-auth` and is shared by
gRPC and remoting ingress:

- gRPC requests use metadata such as `authorization`, `x-mq-date-time`,
  `channel-id`, and `x-mq-client-id`.
- Remoting requests use RocketMQ ACL fields such as `AccessKey` and `Signature`.
- ACL file settings support local metadata and optional watcher-based reload.

For requests that require remote checks, the built-in Cluster backend looks up
the master through NameServer for each user or ACL read. It refreshes the user
before authentication and the user and ACL before authorization. The next
check sees grants and revocations once the master exposes them. If a lookup
fails or no master is available, the request fails even if the Proxy has a
local copy. Proxy drain management continues to use local credentials.

This increases NameServer and Broker traffic. Concurrent checks for the same
user wait for each other across both protocols so a late response cannot
overwrite a newer decision.

Sensitive embedded credentials are redacted from `ProxyAuthConfig` debug output.

## Using as a Library

The runtime can be embedded and customized in tests, tools, or higher-level
servers:

```rust,no_run
use rocketmq_proxy::{ProxyConfig, ProxyResult, ProxyRuntime};
use rocketmq_observability::TelemetryHandle;
use rocketmq_runtime::ChildServiceContext;

async fn run_proxy(config: ProxyConfig, context: ChildServiceContext) -> ProxyResult<()> {
    ProxyRuntime::builder(config, context, TelemetryHandle::noop())
        .build()?
        .serve()
        .await
}
```

Use `ProxyRuntime::builder` to inject a custom `ServiceManager`,
`ClientSessionRegistry`, `ProxyAuthRuntime`, request hooks, metrics, or the
optional broker remoting handler via `with_broker_remoting_handler`. The handler
receives decoded commands for the broker-routed remoting request codes
(`ForwardToBroker` and the queue-lock routes) and returns `EmbeddedDispatchResult`.
Supply it alongside an injected `ServiceManager`; without a custom service manager,
automatic dependency construction selects `LocalBrokerRemotingAdapter` or
`ClusterBrokerRemotingAdapter` for the configured mode and ignores the handler
override. A custom service manager without a handler leaves broker-routed remoting
requests unsupported. `with_remoting_backend(...)` is a deprecated wrapper for
`with_broker_remoting_handler(...)`; migrate by renaming the call.

## Crate Layout

```text
rocketmq-proxy/
  src/bin/               rocketmq-proxy-rust binary entry point
  src/bootstrap.rs       ProxyRuntime and ProxyRuntimeBuilder
  src/config.rs          Runtime, cluster, local, session, remoting, auth config
  src/grpc/              gRPC server, service implementation, adapter, middleware
  src/remoting.rs        Optional remoting ingress and request-code dispatcher
  src/cluster.rs         Cluster-mode client bridge
  src/local.rs           Embedded broker-backed local mode
  src/service.rs         Service traits and default/cluster/local managers
  src/session.rs         Client sessions, telemetry, receipt handles, lite subscriptions
  src/auth.rs            Proxy authentication and authorization integration
  src/observability.rs   Hooks, in-memory metrics, optional OTel metric records
  tests/                 gRPC and remoting ingress integration tests
```

## Backend and Remoting TLS

Build the Proxy with `--features tls` to enable TLS for its cluster client and
Remoting listener as well as gRPC. Cluster-only builds use
`--no-default-features --features cluster-mode,tls`. The three transports are
configured independently; configuring gRPC does not secure backend connections.

The backend client uses the canonical transport configuration:

```toml
[cluster.tlsConfig]
enable = true
configFile = ""
testModeEnable = false

[cluster.tlsConfig.client]
authServer = true
trustCertPath = "/run/secrets/backend-ca.pem"
# Optional mutual TLS: configure both certPath and keyPath together.
```

Both metadata reads and send producers use this configuration. A missing
`trustCertPath` retains the transport's native trust-store semantics. The peer's
actual DNS name or IP must match its certificate SAN. Internal RPC authentication
remains separate: enable `enableAclRpcHookForClusterMode` and provide the existing
private inner-client credentials on both the signer and receiving auth providers.

Remoting ingress can use its own mounted server identity:

```toml
[remoting]
enabled = true
listenAddr = "0.0.0.0:8080"

[remoting.tlsConfig]
enable = true
configFile = ""
testModeEnable = false

[remoting.tlsConfig.server]
mode = "enforcing"
certPath = "/run/secrets/proxy.pem"
keyPath = "/run/secrets/proxy.key"
needClientAuth = "none"
```

To require client certificates, use `needClientAuth = "require"`,
`authClient = true` and `trustCertPath` under the server table. RPC authentication
and authorization still apply. Bootstrap security-profile material checks do not
enable any transport automatically.

These new startup-only fields default to TLS off for existing configurations.
Enabled fields require direct typed settings (`configFile = ""`); implicit TLS
properties-file overrides, test mode and unverified backend certificates are
rejected. Configuration errors and Debug output do not echo their private material
paths. Certificate parsing and CA/SAN validation remain owned by the transport;
invalid material never establishes a verified connection. No execution or action
qualification follows from TLS or readiness.

## Feature Flags

| Feature | Description |
| --- | --- |
| `observability` | Enables integration with `rocketmq-observability` OpenTelemetry metrics. |
| `tieredstore` | Propagates tiered-store support to broker and store dependencies. |

The default features are `cluster-mode` and `local-mode`. A cluster-only build uses `--no-default-features --features cluster-mode` and excludes the local Broker backend. Selecting a mode that was not compiled returns a configuration error.


Configuration and protocol contracts live in `rocketmq-proxy-core`, the cluster bridge in `rocketmq-proxy-cluster`, and the local Broker facade in `rocketmq-proxy-local`. This crate retains composition and compatibility exports. Building protobuf requires `protoc` on PATH or `PROTOC`.

The caller owns the RuntimeOwner and closes it after the async function returns. `build()` is fallible. Optional `tls` requires runtime certificate configuration; `otel-traces`, `otel-logs` and `otlp-*` provide signal/exporter support. `tieredstore` also enables local mode.

## Validation

Useful checks for this crate:

```bash
cargo test -p rocketmq-proxy --lib
cargo test -p rocketmq-proxy --test grpc_ingress --test remoting_ingress
cargo clippy -p rocketmq-proxy --all-targets --all-features -- -D warnings
```

Select additional checks for this crate:
```bash
cargo fmt -p rocketmq-proxy -- --check
cargo clippy -p rocketmq-proxy --no-deps -- -D warnings
```

## License

Licensed under the [Apache License, Version 2.0](../LICENSE-APACHE).
