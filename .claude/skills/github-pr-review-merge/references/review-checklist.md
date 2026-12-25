# PR review checklist

Read `AGENTS.md` from the root through each affected path, including intermediate guides.
Use the nearest applicable validation instructions per project. Apply only relevant items below.

Block approval for defects, unmet acceptance criteria, mandatory repository violations, or material
risks to correctness, compatibility, security, or ownership. Report optional improvements separately.

## Large changes and new crates

Apply these checks regardless of issue creator. Judge scope by affected behavior, consumers and
maintenance cost. A small manifest edit can affect the whole workspace.

- For a broad refactor, compare the proposal with a focused fix using the current design. Identify
  which modules must change and which changes can ship separately. Ask for a narrower PR if the
  added scope has no demonstrated benefit.
- For a new workspace crate, explain the responsibility it owns, why an existing module cannot
  serve it and how the dependency graph changes.
- For a new dependency, inspect manifests, features and lockfiles. Compare a direct fix, the
  standard library and existing workspace dependencies. Weigh the gain against transitive dependencies,
  build scripts or procedural macros, MSRV, license, maintenance and security risks. Check default
  and optional builds where relevant. If the extra crate is unjustified, block that addition.

## Architecture changes

Look for changes to crate boundaries, dependency direction, runtime or data ownership, trust
boundaries, or shared API, wire and storage contracts. Check the actual design even for a PR
described as a cleanup, documentation update or dependency bump.

1. Trace the old and new paths across affected callers and components. Identify who owns state,
   starts and stops work, enforces invariants and handles failures.
2. Check the design against repository boundaries and the smaller alternative. Verify compatibility,
   rollout, migration and rollback where applicable. Look for tests covering affected consumers,
   failures and mixed versions when relevant.
3. Report the trade-offs, evidence and remaining risks. Keep the PR open without approval or merge
   until the user or a project maintainer explicitly accepts this design. Cite any existing decision
   that covers the actual proposal. A generic merge request, green CI or a bot approval cannot
   settle the design. Review the current diff even when the design was accepted earlier.

## Scope and hygiene

- The diff stays within the issue or task document. Unrelated refactors, reformatting, dependency
  upgrades, and configuration churn are called out.
- No build output, logs, coverage, benchmark results, `__pycache__/` or `.pyc` files, local absolute
  paths, or one-off scripts are committed. Temporary scripts belong outside the repository.
- A new standalone Cargo or Node project has a same-directory `AGENTS.md` and a row in the root
  repository map.
- New Rust files carry the repository's Apache 2.0 header.
- Edits to `.agents/skills/**` or `.agents/glossary/**` are mirrored in `.claude/`.

## Rust correctness and safety

- No `todo!`, `unimplemented!`, or `panic!`, `unwrap`, or `expect` on a recoverable path. Recoverable
  input, I/O, network, storage, protocol, and lifecycle failures use typed errors.
- No synchronous lock guard is held across `.await`.
- Every `unsafe` region has an immediately preceding `// SAFETY:` comment. A new `unsafe` hot-path
  change brings a reproducible before/after benchmark, a written soundness argument, and stress, Miri,
  or loom tests where they can run.
- No `#[async_trait]`; native async trait methods are used.
- New lint allowances are narrow and give a reason.

## Runtime ownership

- Background work is owned by an injected `ChildServiceContext`, a parent `TaskGroup`, or an
  established lifecycle owner, and shutdown cancels and awaits it.
- No detached `tokio::spawn`, ad hoc runtime, nested `block_on`, or raw `spawn_blocking`; blocking
  work goes through `BlockingExecutor` or an established top-level boundary.
- A change to runtime ownership has cancellation, shutdown, or resource tests.

## Compatibility surfaces

- Public APIs, request and response codes, headers, Serde field names and defaults, and persisted
  layouts keep their meaning, or the PR states the decision and the migration.
- Wire and storage formats stay compatible with Apache RocketMQ unless the issue says otherwise.
- Features stay additive and optional dependencies stay gated; the default feature set behaves as
  before, and the changed feature combinations are tested.
- Compatibility-sensitive project enums use exhaustive matches.

## Observability

- Spans use `#[tracing::instrument(skip_all, ...)]` with explicit, low-cardinality fields.
- Logs never contain credentials, ACL or TLS material, tokens, message bodies, or entire request or
  configuration objects. No unsampled per-message spans.

## Tests

- A behavior change has a focused regression test that fails without it.
- Async tests are deterministic: synchronization or virtual time instead of sleeps, no fixed ports,
  and no external services where practical.
- Tests do not merely restate constants or mirror implementation details.

## Product boundaries

- MCP, MCP control, SRE, and dashboard changes keep the authorization, audit, and protocol boundaries
  that their local guides define.
