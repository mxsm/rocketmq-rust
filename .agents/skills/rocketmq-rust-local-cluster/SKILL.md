---
name: rocketmq-rust-local-cluster
description: Set up, start, verify, inspect, and stop local development clusters from the current rocketmq-rust checkout. Use for single-Broker development, replicated master/slave clusters, Proxy cluster/local mode, or three-node Controller HA with automatic Broker election.
---

# RocketMQ Rust Local Cluster

Use this checkout's manifests, configuration parsers, and entrypoints. Java RocketMQ scripts and old flat Broker configuration are not substitutes for the Rust services.

Preserve the user's topology, paths, ports, and execution method. Otherwise default to `dev-single`, native processes, loopback addresses, and a debug build; state the assumptions and continue. For an unspecified request for HA, select `controller-ha` and explain its larger resource needs. Select `dev-ha` when the user explicitly wants ordinary master/slave replication.

For status, stop, or restart requests, open the existing environment manifest and process records first. Skip configuration generation and builds unless a requested restart actually needs updated binaries. Do not create another cluster while inspecting an existing one.

For a plan only, describe the topology without writing files, building binaries or starting services. Use `--dry-run` for a manifest preview if needed.

For new environments, check the selected toolchain, disk, OS and ports against the [topology](references/topologies.md). Use the [configuration helper](references/configuration.md) to produce isolated settings and a manifest. A configuration-only request ends with those artifacts.

For launch, restart and shutdown, follow [lifecycle and readiness](references/operations.md). For setup, verify [registration, message round trip and applicable HA state](references/verification.md). Exercise disruptive failover only when requested and restore the environment. Report endpoints, paths, actual results, failure stage if any, and start/status/stop commands. Keep the cluster running when requested.

## Execution boundaries

- A request to set up the environment authorizes necessary local configuration, builds, startup, and non-disruptive verification without repeated confirmation. It does not authorize publication, remote-cluster changes, system services, or deleting old data.
- The native generator uses `127.0.0.1` and `development-insecure-loopback`. Inspect conflicting inherited TLS/ACL or listener environment settings; resolve them only for these new processes. Preserve security settings of existing environments.
- On port conflicts, choose another offset or the user's available ports. Do not terminate the current port owner. Isolate every instance's persistence and logs instead of using a shared default home-directory `store`.
- Record PID, process creation time, executable path, arguments, and configuration path. Verify identity before stopping; a process name or stale PID file alone is insufficient.
- Preserve data by default. For an explicitly requested reset, first resolve absolute paths, verify they remain in this environment and do not link elsewhere, and stop its processes. Delete only that environment's intended data.
- Docker/Compose, WSL, and local Kubernetes are optional execution methods. Use the [container branch](references/operations.md#containers-and-local-kubernetes) when requested; native loopback configuration cannot be mounted unchanged into multiple containers. Local setup does not require release, performance, full-workspace Clippy, or integration fault-matrix gates.
