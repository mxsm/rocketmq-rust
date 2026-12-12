# AGENTS.md

`rocketmq-ai/rocketmq-mcp-control/` is a standalone Rust 2021 workspace. Run Cargo commands here.

## Transport and dependencies

- Serve only HTTPS Streamable MCP with RS256 OAuth/JWKS. Never add stdio, CLI, shell, subprocesses,
  free-form RPC, arbitrary Admin commands, or stdout protocol output.
- Use [shared auth](../rocketmq-mcp-auth/AGENTS.md) for JWKS retrieval, caching, key selection, and protocol
  revisions. Keep `initialize`, `supported_protocol_versions()`, and the post-OAuth `MCP-Protocol-Version`
  check aligned. Coordinate any new revision or negotiation with Query and the SRE Connector.
- Keep the five-minute key lifetime in [JWKS_POLICY](src/auth.rs) and the
  [network defaults](docs/operations-runbook.md#deployment-inside-a-private-network). Only the three
  documented, default-off switches may relax their respective defaults. Warn at startup for each enabled
  switch. Reject address literals and loopback names as hosts even then, and validate `Host` and
  `Origin` against the configured origin.
- Keep Admin Core and the client out of the default build. In standalone builds, `write-tools` enables
  only `rocketmq-admin-core/mutation-client-adapter`. A combined entrypoint may unify Query's read feature
  through another dependency, but Control still uses only the mutation interface and its own policies.

## Tools and execution

Limit production tools to the [reviewed catalog](docs/tool-reference.md). Delete, skip, resend, and
free-form mutations require separate review. Keep the read-only
[`rocketmq_get_mutation_result`](docs/tool-reference.md#rocketmq_get_mutation_result) outside the mutation
path. Register it whenever `write-tools` is compiled, even when mutations are disabled. Authorize write
scope and cluster before parsing. It needs no operation claim. Read only the caller's results on that cluster,
without a session, RPC, or durable audit write.

Preserve mutation ordering, including the checks that apply to dry runs.

1. Authenticate and authorize write scope, operation, and cluster against the closed policy. Check the
   [emergency stop](docs/operations-runbook.md#emergency-stop-write-procedure) on each authorized call
   before parsing arguments. Never cache, create, or remove the file. Its presence or lookup failure
   returns `mutation_disabled`. The stop can only restrict access. Discovery and result lookup stay intact.
2. Validate arguments, including 1–64 explicit Broker names per upsert and configured Proxy aliases only.
   Never accept target addresses. Apply admission limits next. A stop or `rate_limited` refusal writes
   no audit record and opens no session.
3. Persist `started` before any session or RPC. Even [request-key](docs/tool-reference.md#request-key-semantics)
   followers and cache hits need their own audit pair and response `invocation_id`. Keep reuse bounded
   and process-local.
4. For calls that need a session, validate the complete selected-cluster topology before target state
   RPC. Seal each plan to one Admin session. Keep the complete
   [order-Topic KV](docs/tool-reference.md#rocketmq_upsert_topic) read-only and reject inexact selected entries.
5. For every execution, call [PlanBinding::admit](src/tool_runtime/plan_binding.rs) after preflight and
   before the first write. Compute [`plan_digest`](docs/tool-reference.md#executing-a-reviewed-plan)
   from the dry-run response and requested digest on both paths, excluding volatile serving counters.
   A mismatched `expected_plan_digest` returns `precondition_conflict` without writing. The digest grants
   no approval. Keep it out of audit and logs, and leave `mutations.require_plan_digest` off by default.
6. Verify writes by reading back the exact targets. Finish bounded session shutdown before terminal audit.

For [Proxy drains and Broker log overrides](docs/tool-reference.md#operation-bound-tools), read the single
target before every write. Reject conflicts with another holder. Preserve the documented holder labels,
logger exclusions, levels, and TTL limits. Only `requested_digest` may cover `operation_id`. Never return,
log, or store the identifier.

## Audit and redaction

- Follow the [v3 field allowlist](docs/tool-reference.md#durable-audit-records). Store only validated
  logical names, SHA-256 digests and closed outcomes as target evidence. Never store requested values or
  raw request keys. Validated operator and reason belong only in durable audit. Exclude credentials,
  tokens, network addresses, raw backend errors, and message bodies from every surface.
- Apply the [operator](README.md#reliable-audit-and-session-ordering) and [reason](docs/tool-reference.md)
  rules consistently at OAuth, request-context creation, and v2/v3 recovery. Preserve legacy v1 shape checks.
- Map every sink read, recovery, append, rotation, or timeout failure to `audit_unavailable` without
  exposing sink codes or messages. Never delete or rewrite a sealed segment.

## Development validation

- Use `cargo fmt --all -- --check` and `cargo check --locked`. Focused `cargo test --locked <test_name>`
  for changed behavior can replace the compile check. Set `INSTA_UPDATE=no`, unset `RUST_MIN_STACK`, and
  review intentional protocol snapshot changes.
- Run `python -B scripts/check_control_boundary.py` for adapter, catalog, authorization, audit, redaction,
  or dependency boundary changes. It also scans shared auth as production code and checks Query contracts.
  Test adapter changes with `--features write-tools` and verify the default dependency closure for feature
  changes. Select broader suites, Clippy, or Rustdoc only for affected integration work.
