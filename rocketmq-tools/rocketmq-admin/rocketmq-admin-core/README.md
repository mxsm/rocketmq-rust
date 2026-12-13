# rocketmq-admin-core

> Runtime ownership: `client_runtime` in the examples is an application-owned `Arc<ClientRuntime>` created from a `RuntimeOwner` child scope and shut down at the process boundary.

[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](../../../LICENSE-APACHE)

`rocketmq-admin-core` is the presentation-independent administration boundary
for RocketMQ Rust. It owns admin request/result types, validation, typed errors,
security inputs, capability traits, and session configuration. CLI, TUI, MCP,
Dashboard, and examples consume this boundary instead of importing an admin
facade from the Client SDK.

[中文文档](README-zh_cn.md)

## Architecture

```text
CLI / TUI / MCP / Dashboard / Example
                |
                v
        admin-owned core contract
                |
                v
      optional Client adapter + session
                |
                v
          RocketMQ Client SDK
```

The default build exposes admin-owned contracts with shared model, protocol, error and security types,
without the optional Client/Transport adapter dependencies. SDK integration is feature-gated.
The full `client-adapter` provides the session/services used by CLI and TUI; narrower read and
mutation adapters expose their own capability boundaries.

## One bounded queue sample

With `read-client-adapter`, pass a validated `QueueSampleRequest` from
`core::consumer_observation` and the context's `DoctorRequest` pins to
`ReadAdminSession::sample_queues(&pins, &request, cancelled)`. Supply a cancellation
future or `std::future::pending()`. The caller still shuts down the session.
The existing progress API remains unchanged.

The session checks the selected cluster once (106), then reads the group retry
route and the business topic route separately (105). Only matching pinned
ID-zero masters in both routes receive a topic-specific 208. VIP rewriting,
ambiguous identities and static mappings are rejected. Expected queues come
from the business read counts, including brokers absent from the retry route.

A sample allows 64 masters, 50,000 decoded statistics rows, 10,000 retained
rows and 128 extra zero checks within eight seconds (two seconds per read).
A zero commit needs a 14 reply with `setZeroIfNotFound=false`. Only code 22
means uncommitted. A zero maximum needs a matching 30 reply. Unverified and
changed values have unknown lag. Ordinary 208 pull offsets cannot prove
in-flight counts.

Use `state`, per-stage `reads_at`, source and queue coverage, and `truncated`
together. Empty replies, failures and verified zero are distinct. The first
16 failure details do not limit `failure_count`. The wall timestamp records
sample start. Monotonic elapsed times include per-source skew. Compare route
IDs only within the same process and selection. Reports omit endpoints and
remote error text.

## Comparing queue samples

Call `core::consumer_observation::compare_queue_samples(&first, &latest)` without
enabling a client feature. The function matches cluster, group, topic, broker
and queue ID. A different row limit alone does not change identity. It compares
process-local route IDs and uses the measured monotonic time between starts.

`observed_lag` sums usable retained rows. `total_lag` requires a complete,
consistent sample. In-flight offsets are counted separately. With a missing
broker or truncated input, individual measured pairs may still have rates.
Group trends, growth ranking and current shares require both complete samples.
Ranking uses descending lag change with queue identity as the tie breaker.
Shares and relative changes are fractions and remain absent for a zero denominator.

Check `reasons` on the comparison, snapshots and rows. A route change, overlapping
samples or a backward broker or commit position blocks all changes in this
window. A valid snapshot remains available. Start a new baseline before comparing again.

## Features

| Feature | Default | Purpose |
|---|---:|---|
| `read-client-adapter` | No | Read-only SDK adapter capabilities. |
| `mutation-client-adapter` | No | Mutation SDK adapter capabilities. |
| `client-adapter` | No | Enables the RocketMQ Client-backed `AdminSession` and adapter implementations. |
| `tls` | No | Enables certificate-verified TLS transport for SDK adapter sessions. |
| `rocksdb-export` | No | Enables direct local RocksDB metadata export for the admin tools that need it. |

Contract-only consumers can use the default build:

```toml
[dependencies]
rocketmq-admin-core = { path = "rocketmq-tools/rocketmq-admin/rocketmq-admin-core" }
```

Runtime consumers enable the adapter explicitly:

```toml
[dependencies.rocketmq-admin-core]
path = "rocketmq-tools/rocketmq-admin/rocketmq-admin-core"
features = ["client-adapter"]
```

Add `tls` when sessions may enable TLS. Certificate verification uses the transport's
configured trust roots; enabling a session's TLS option alone does not enable a
Cargo feature. The Tauri desktop explicitly selects both `client-adapter` and `tls`.

## Explicit Session Lifecycle

An `AdminSession` owns its Client SDK handle. Callers must close it explicitly;
dropping a session never starts detached cleanup work. The example requires `client-adapter`.
Pass an application-owned `Arc<ClientRuntime>`; after all sessions close, shut down that shared
runtime and its `RuntimeOwner`. See the [client lifecycle example](../../../rocketmq-client/README.md).

```rust,no_run
use rocketmq_admin_core::core::AdminResult;
use rocketmq_admin_core::client_adapter::AdminBuilder;
use rocketmq_admin_core::core::topic::ListTopicsRequest;
use rocketmq_admin_core::core::topic::TopicAdmin;

async fn list_topics(
    client_runtime: std::sync::Arc<rocketmq_admin_core::client_adapter::ClientRuntime>,
) -> AdminResult<()> {
    let mut session = AdminBuilder::new(client_runtime.clone())
        .namesrv_addr("127.0.0.1:9876")
        .instance_name("admin-core-example")
        .build_and_start()
        .await?;

    let result = session.list_topics(&ListTopicsRequest::default()).await;
    session.shutdown().await;

    for topic in result?.topics {
        println!("{}", topic.topic);
    }
    Ok(())
}
```

Use `AdminCredentials` for authenticated operations. Its debug output is
redacted, and conversion to a Client RPC hook happens only inside the adapter.

## Source Layout

```text
rocketmq-admin-core/
├── src/
│   ├── lib.rs
│   ├── core/                 # Admin-owned contracts; always available
│   └── client_adapter/       # Client SDK integration; feature-gated
│       ├── lifecycle.rs      # AdminSession ownership
│       └── services/         # CLI/TUI command adapters
└── tests/                    # Contract, model, and boundary tests
```

The former `admin/`, `client_adapter/legacy/`, self aliases, and
`legacy-common-compat` feature have been removed. The project has not released
this API, so no compatibility facade is retained.

## Boundary Rules

- Keep request/result models and validation in `core`.
- Keep SDK and transport integration behind the adapter feature boundaries.
- Keep SDK facades and raw hooks out of core request/result contracts. The full adapter
  intentionally re-exports `ClientRuntime` types for application lifecycle injection.
- Keep command parsing and rendering in CLI/TUI crates.
- Close every started `AdminSession` on both success and failure paths.

`tests/boundary_source_guard.rs` protects the source and feature boundaries.

## Error Handling

`AdminError::operation_failed(operation_name, private_detail)` creates a generic
administrative operation failure. It uses the `TOOLS_OPERATION_FAILED` descriptor
and `AdminFailure::OperationFailed` classification. Private detail is retained
internally and omitted from formatting and public error views.

Use `AdminError::operation_failed_with_source(operation_name, source)` to retain a
typed cause through `std::error::Error::source`. For an existing canonical error,
use `AdminError::from_error` to preserve its descriptor, context, protocol mappings,
and typed source chain instead of assigning a generic operation-failure descriptor.

### Canonical Error Promotion

Adapter modules use internal `promote_to_admin_error` helpers. Each calls
`source.into_canonical_error()` followed by `AdminError::from_error(operation_name, ...)`,
preserving the canonical descriptor, context, protocol error information, typed
cause chain, and redaction behavior. `AdminError::operation()` records the Admin
operation label; promotion does not add or overwrite the canonical
`OPERATION_DIAGNOSTIC` context field. These helpers are internal implementation
details, with their existing module or crate visibility.

## Local Validation

```bash
cargo fmt -p rocketmq-admin-core -- --check
cargo test -p rocketmq-admin-core --features client-adapter
cargo check -p rocketmq-admin-core --no-default-features
cargo check -p rocketmq-admin-core --no-default-features --features read-client-adapter
```

Validation is local. Generated logs, reports, and one-off validation scripts
belong under ignored local output such as `target/`, not in the repository.

## Related Crates

- [`rocketmq-admin-cli`](../rocketmq-admin-cli)
- [`rocketmq-admin-tui`](../rocketmq-admin-tui)
- [`rocketmq-mcp`](../../../rocketmq-ai/rocketmq-mcp)
- [`rocketmq-client`](../../../rocketmq-client)

## License

Licensed under the [Apache License, Version 2.0](../../../LICENSE-APACHE).
