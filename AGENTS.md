# AGENTS.md

## Scope and precedence

- Direct user instructions take precedence over repository and skill guidance.
- Read the `AGENTS.md` guides along each affected path from the root down, including intermediate directories.
  Inherit applicable rules unless a more specific guide overrides them.
- Use only the nearest applicable validation instructions per project. Dashboard Web frontend work,
  for example, inherits the Web project boundaries and uses the frontend checks.
- Resolve routine choices within scope. If a rule blocks the task, identify the file and conflict.

## Repository map

The root `Cargo.toml` defines workspace members. Root Cargo checks do not cover standalone Cargo or Node projects.

| Path | Role / local guide |
| --- | --- |
| `rocketmq-dashboard/rocketmq-dashboard-common/` | Root workspace member (this guide) |
| `rocketmq-dashboard/rocketmq-dashboard-storage/` | [Native Dashboard storage](rocketmq-dashboard/rocketmq-dashboard-storage/AGENTS.md) (root workspace member) |
| `fuzz/` | [Fuzz targets](fuzz/AGENTS.md) |
| `rocketmq-lab/` | [Disposable local lab worker](rocketmq-lab/AGENTS.md) (root workspace member) |
| `rocketmq-example/` | [Standalone examples](rocketmq-example/AGENTS.md) |
| `rocketmq-macros/tests/fixtures/renamed-consumer/` | [Renamed dependency fixture](rocketmq-macros/tests/fixtures/renamed-consumer/AGENTS.md) |
| `rocketmq-ai/rocketmq-mcp/` | [Feature-composed MCP entrypoint](rocketmq-ai/rocketmq-mcp/AGENTS.md) |
| `rocketmq-ai/rocketmq-mcp-query/` | [Read-only queries and diagnostics](rocketmq-ai/rocketmq-mcp-query/AGENTS.md) |
| `rocketmq-ai/rocketmq-mcp-control/` | [Isolated mutation control](rocketmq-ai/rocketmq-mcp-control/AGENTS.md) |
| `rocketmq-ai/rocketmq-mcp-auth/` | [Shared MCP JWKS verification](rocketmq-ai/rocketmq-mcp-auth/AGENTS.md) |
| `rocketmq-ai/rocketmq-tui-mcp/` | [Local Admin TUI stdio adapter](rocketmq-ai/rocketmq-tui-mcp/AGENTS.md) |
| `rocketmq-ai/rocketmq-sre/` | [Standalone SRE workspace](rocketmq-ai/rocketmq-sre/AGENTS.md) |
| `rocketmq-ai/rocketmq-sre/ui/` | [SRE frontend](rocketmq-ai/rocketmq-sre/ui/AGENTS.md) |
| `rocketmq-ai/rocketmq-sre/sdk/typescript/` | [Read-only TypeScript SDK](rocketmq-ai/rocketmq-sre/sdk/typescript/AGENTS.md) |
| `rocketmq-dashboard/rocketmq-dashboard-gpui/` | [Standalone native dashboard](rocketmq-dashboard/rocketmq-dashboard-gpui/AGENTS.md) |
| `rocketmq-dashboard/rocketmq-dashboard-tauri/` | [Tauri frontend](rocketmq-dashboard/rocketmq-dashboard-tauri/AGENTS.md) |
| `rocketmq-dashboard/rocketmq-dashboard-tauri/src-tauri/` | [Tauri backend](rocketmq-dashboard/rocketmq-dashboard-tauri/src-tauri/AGENTS.md) |
| `rocketmq-dashboard/rocketmq-dashboard-web/` | [Web dashboard boundary](rocketmq-dashboard/rocketmq-dashboard-web/AGENTS.md) |
| `rocketmq-dashboard/rocketmq-dashboard-web/backend/` | [Web backend](rocketmq-dashboard/rocketmq-dashboard-web/backend/AGENTS.md) |
| `rocketmq-dashboard/rocketmq-dashboard-web/frontend/` | [Web frontend](rocketmq-dashboard/rocketmq-dashboard-web/frontend/AGENTS.md) |
| `rocketmq-website/` | [Docusaurus site](rocketmq-website/AGENTS.md) |
| `rocketmq-website/examples/first-message/` | [Standalone first-message tutorial](rocketmq-website/examples/first-message/AGENTS.md) |

## Working agreement

- Before editing, inspect `git status --short` and relevant files. Preserve user changes and local conventions.
  Avoid unrelated refactors, formatting, dependency upgrades, and configuration changes.
- Create branches, commits, PRs, releases, or remote changes only when the user asks.
- Keep scripts, tests, benchmarks, and CI jobs in the repository only for ongoing maintenance. Run one-off
  scripts inline or in the system temp directory outside the repository. Keep their data, caches, logs,
  and results there too. Use `python -B` or `PYTHONDONTWRITEBYTECODE=1` to prevent bytecode caches.
- Keep paired Markdown/HTML artifacts aligned. Never commit generated build, audit, or validation output.
- Load only relevant workflows from `.agents/skills/`. Mirror changes to `.agents/skills/` and
  `.agents/glossary/` in the corresponding `.claude/` directories.

## Parallel work

- Use subagents when independent investigations, reviews, or implementation tasks benefit from parallel work.
  Give each a clear scope and assign non-overlapping files for edits.
- The primary agent coordinates shared contracts, integrates changes, and verifies the final result.
  Avoid duplicate builds and competing Cargo jobs. Leave unrelated Cargo and rustc processes running.

## Rust engineering

- Follow `rust-toolchain.toml`, `rustfmt.toml`, `.clippy.toml`, and each manifest's edition and MSRV.
  Keep toolchain and MSRV changes aligned across root and standalone manifests, Clippy, and CI.
  Use the repository's Apache 2.0 header on new Rust files.
- Keep features additive, gate optional dependencies explicitly, and preserve default behavior.
- Treat public APIs, request/response codes, headers, Serde fields/defaults, and persisted layouts as
  compatibility surfaces. Semantic changes need an explicit decision and migration approach.
- Prefer enums, structs, builders, and newtypes over ambiguous flags or long positional APIs. Match
  project-owned compatibility-sensitive enums exhaustively. Keep modules private and exports narrow.
- Document non-obvious public invariants and applicable `# Errors`, `# Panics`, and `# Safety` contracts.
  Keep lint allowances narrow and justified. Prefer native async trait methods. Do not add `#[async_trait]`.
- Review cohesion near 500 lines of code and justify growth past roughly 800 in frequently edited modules.
  Exclude comments, attributes, blank lines, and imports. Split by behavior, never solely by line count.
- Use typed errors for recoverable failures. Do not add `todo!`, `unimplemented!`, or recoverable-path
  panic/unwrap/expect. A production facade that can panic needs a documented invariant or fallible
  companion API. Tests may use assertions and unwraps.
- Keep unsafe regions minimal and immediately precede each with a `// SAFETY:` explanation. Safe wrappers
  must establish their own invariants. Caller obligations require an unsafe API and safety contract.
- Use `unsafe` for hot-path gains only when no safe design comes close. Keep a small safe API. Include
  reproducible before/after measurements and a written soundness argument covering aliasing, lifetimes,
  cross-thread visibility, and ordering in the PR. Use concurrent stress tests with content checks, fault
  injection, and Miri or loom where available. Drop the change if the gain does not hold.
- Follow the [runtime ownership model](rocketmq-runtime/README.md). Production entrypoints own a
  `RuntimeOwner`. An injected `ChildServiceContext`, parent `TaskGroup`, or established lifecycle owner
  must own background work and cancel and await it at shutdown. Explain new ownership boundaries.
  Route blocking work through `BlockingExecutor` or an established top-level boundary. Do not add detached
  tasks, ad hoc runtimes, nested `block_on`, or raw `spawn_blocking`.
- Never hold synchronous lock guards across `.await`. Keep lock scopes and hot-path allocations small.
- Prefer `#[tracing::instrument(skip_all, ...)]` with explicit low-cardinality fields. Use `.instrument(...)`
  only to bind an existing span. Avoid unsampled per-message spans. Never log credentials, ACL/TLS material,
  tokens, message bodies, or entire requests or configurations.
- Preserve MCP, SRE, and Dashboard authorization, audit, protocol, and product boundaries in all builds.

## Development validation

- Compile affected targets, verify behavior, and check formatting for intended Rust files by package.
  For behavior changes, reuse or add focused regression tests that fail without the change. Prefer
  synchronization or virtual time over sleeps, fixed ports, and external services in async tests.
- Test affected feature combinations, including feature absence. An `--all-features` build alone cannot
  verify default or disabled paths. A test or Clippy build of the affected target can replace `cargo check`.
- Select the smallest useful checks. Broaden or repeat only for edits, failures, or specific risks.
  Never run a mutating workspace formatter while unrelated Rust files are dirty.
- For documentation or instructions alone, check relevant documents and scripts. Include Rustdoc or
  example checks when public links or executable examples could break. Website content uses its local guide.

Use the Cargo package name (`rocketmq-client/` uses `rocketmq-client-rust`).

| Purpose | Root workspace command |
| --- | --- |
| Formatting | `cargo fmt -p <package> -- --check` |
| Compile if needed | `cargo check -p <package>` |
| Focused regression | `cargo test -p <package> <test_name>` |
| Clippy when useful | `cargo clippy -p <package> --no-deps -- -D warnings` |

For standalone Cargo projects without local commands, select `cargo fmt --all -- --check`, `cargo check`,
and focused `cargo test <test_name>` from the project root.

## Shared changes and integration

- For API, feature, wire/storage contract, or shared behavior changes, use current manifests to identify
  and validate directly affected consumers. Run broader checks only when the task requires them.
- Test cancellation, shutdown, and cleanup when runtime ownership changes. Test errors and redaction when
  error mappings change. Cover affected RocksDB and telemetry feature combinations.
- Give each new standalone Cargo or Node project a local `AGENTS.md` and a linked row in the map above.
  For layout, routing, or routing script changes, run `git diff --check` and the routing and mirror check
  (`.\scripts\check-agents-routing.ps1` on Windows or `bash ./scripts/check-agents-routing.sh` elsewhere).

## Reporting

Fix regressions from the change and continue independent work despite unrelated failures. Never change
dependencies or lint/CI settings to bypass a failure. Briefly report changes, actual checks, material
gaps such as missing tools, and commands to reproduce failures.
