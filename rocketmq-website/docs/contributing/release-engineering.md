---
title: "Release engineering"
---

The repository defines a community distribution, a core package scope and deployment assets. This page explains how those pieces fit together and how documentation should describe them. It does not announce a published release or execute publication. Start with [release scope](../overview/release-scope.md) for product identity and exclusions.

## Follow the declared scope

The release workflow selects 30 of the 32 root workspace members for crates.io. It includes the 29 packages classified as `registry-publish` in `scripts/core-release-scope.json` and adds `rocketmq-dashboard-common`. Both `rocketmq-dashboard-storage` and `rocketmq-lab` set `publish = false`. The Admin CLI archive includes the `rocketmq-lab` executable. The standalone Dashboard, MCP and SRE products have their own build and deployment documentation.

The identity is `RocketMQ Rust Community Distribution` with `unofficial-community` identity and `official_apache_release: false`. Use that identity consistently in release notes and downloads. Apache 2.0 licensing does not make an artifact an official Apache project release.

## Package registry crates with Cargo

To inspect package archives for the workspace, run the following command from the repository root.

```bash
cargo package --workspace --locked --no-verify
```

The release selection includes the Admin CLI, Admin TUI, store inspection tool and Dashboard common. This local command produces package archives. Cargo drops path-only sibling dev-dependencies from published manifests and orders publication by normal and build dependencies.

## Maintain release and website documentation together

1. **Choose the documented surface.** Identify source-based setup, registry packages or a standalone product. Keep the version and feature assumptions explicit.
2. **Describe actual changes.** Cover behavior, configuration defaults, public APIs, wire/storage compatibility and migration effects. Reuse [Java migration](../migration/java-to-rust.md), [Rust API migration](../migration/rust-api.md) and [upgrade/rollback](../operations/upgrade-rollback.md) for those boundaries.
3. **Separate capabilities from observations.** A registered command, declared target or matrix scenario is an implementation fact. A successful runtime or recovery result needs an actual observation and its scope.
4. **Update both languages.** Keep page IDs, commands, configuration keys, units and diagram semantics aligned. Label material that describes development sources accordingly.
5. **Refresh installation links when artifacts exist.** Point to the actual artifact and its instructions, then check the affected website routes and examples. Avoid speculative download URLs or blanket production-readiness claims.

Documentation work requires no fingerprint ceremony, fixed checkout, new approval stage or additional CI gate.

## Source references

- [Core package scope](https://github.com/mxsm/rocketmq-rust/blob/main/scripts/core-release-scope.json) and [release identity](https://github.com/mxsm/rocketmq-rust/blob/main/distribution/release-identity.json).
