# Repository scripts

Use Cargo directly for focused Rust tests and Criterion benchmarks. Select the package, target,
and features for the change; these examples are alternatives, not a mandatory checklist.

```bash
cargo test -p rocketmq-namesrv --test namesrv_bootstrap_config
cargo test -p rocketmq-protocol --test request_header_java_compatibility
cargo test -p rocketmq-store --test ha_transfer_engine
cargo bench -p rocketmq-namesrv --bench topic_table_hot_path_bench
cargo bench -p rocketmq-client-rust --features test-support --bench client_hot_path_benchmark
```

The test and benchmark sources remain owned by their crates. Routine development does not need
separate wrappers to enumerate tests, collect prototype reports, or compare historical snapshots.

## Maintained entry points

| Task | Entry point |
| --- | --- |
| Inspect which root CI checks a path selects | `python scripts/ci_scope.py --paths <changed-path> ...` |
| Check project instruction routing | [PowerShell](check-agents-routing.ps1) or [Bash](check-agents-routing.sh) |
| Refresh the generated validation index | `python scripts/architecture_documentation_guard.py --write` |
| Inspect request-header compatibility fixtures | [Protocol fixtures](../rocketmq-protocol/tests/fixtures/request_header_codec/README.md) |
| Generate Admin operation fixtures | [Golden fixture generator](generate_admin_operation_goldens.py) |
| Train the Broker PGO and BOLT profiles for release images (run by `docker/Dockerfile.base`) | [Bash](pgo-train-broker.sh) |

Scripts used by workflows, compatibility fixtures, or documented manual operations
belong here. Keep one-time migration edits and ad hoc report converters out of the maintained toolset.
Before removing a script, check imports, callers, workflow routes, fixture generators, and documentation;
the absence of a CI invocation alone does not make a manual tool obsolete.

## Standalone Admin lockfiles

Before committing shared Admin dependency or feature changes, run this explicit check
from the repository root.

```bash
python -B scripts/standalone_workspace_trigger_guard.py --admin-locks
```

Add `--offline` when dependencies are cached. The check runs full `cargo metadata --locked`
for MCP, MCP Query, MCP Control, SRE, Dashboard GPUI, the Tauri and Web backends, and Example.
It preserves each project's default features, reports all failures and leaves lockfiles
unchanged. MCP Control keeps its mutation adapter disabled by default. Without `--admin-locks`,
the script continues to check workflow path filters.

## Cargo version upgrades

1. Choose the next version based on public API compatibility. Update
   `workspace.package.version` and the corresponding internal dependency versions in
   the root `Cargo.toml`. Members keep `version.workspace = true` and inherit shared
   dependencies through `workspace.dependencies`.
2. Update existing version requirements in standalone `Cargo.toml` files that point
   to the changed root workspace crates. Keep independent package versions and
   unrelated dependency requirements unchanged.
3. Run `cargo update --workspace` at the repository root. Refresh each affected
   standalone lockfile with `cargo update --workspace --manifest-path <path/to/Cargo.toml>`,
   including consumers with path-only dependencies. Review the Cargo-generated diffs;
   do not edit lockfiles by hand. Add `--offline` when all dependencies are cached.
4. Run the relevant package and consumer checks with `--locked`, following their
   `AGENTS.md` guides. At release time, move the relevant `CHANGELOG.md` entries from
   `Unreleased` into a dated version section with a comparison link. The release tag
   must match `v<workspace.package.version>`.

## Daily dependency update issues

The [Daily Dependency Update Issues](../.github/workflows/dependency-update-issues.yml)
workflow replaces Dependabot's regular version-update PRs with small tasks for
new contributors. It runs every day at 00:17 UTC (08:17 in China) and reads the
ecosystems and directories from [dependabot.yml](../.github/dependabot.yml):
the root, MCP and SRE Cargo workspaces, the SRE npm UI, and GitHub Actions.
Dependabot's version-PR limit is zero; its separate security updates should
remain enabled in the repository settings.

- Cargo and npm tasks update direct dependencies to stable compatible releases
  within the existing requirements, using the committed lockfiles as the
  baseline. GitHub Actions tasks update explicit release tags or verified
  release SHA pins; floating major tags already track their release line.
  Breaking releases, prereleases, non-registry dependencies, and unrecognized
  action refs are not offered as beginner tasks.
- Each issue identifies the current and proposed version, files to change,
  upstream release, validation commands, and the contributor's acceptance
  checklist. Publication uses existing labels, including `good first issue`.
- At most one new issue per scope and five per workflow run are created, with
  at most ten open automated issues per scope. Open tasks, previously closed
  versions, and matching existing Dependabot PRs are skipped. The workflow
  does not create labels, modify lockfiles, or close existing issues or PRs.

Use **Actions → Daily Dependency Update Issues → Run workflow** to preview
candidates (`publish` defaults to false). To publish manually, enable
`publish` on the default branch; scheduled runs publish automatically.
Pull requests only run the bot's tests. Dependency scanning is read-only,
and only the publication step receives the dedicated issue-write token.

To publish issues as the repository owner (`mxsm` for this repository), create
a fine-grained personal access token restricted to `mxsm/rocketmq-rust` with
**Issues: Read and write** and the default **Metadata: Read-only** permission.
In the repository's **Settings > Secrets and variables > Actions**, add it as
the repository secret `DEPENDENCY_ISSUE_TOKEN`. No write permissions for contents
or pull requests are needed. Keep the token out of source code and logs, and
rotate it before expiration.

Publication fails if the secret is missing or the authenticated login does not
match the repository owner; it never falls back to the workflow bot. Closed
dependency-update issues authored by either `github-actions[bot]` or the owner
remain part of deduplication. Preview runs and pull-request tests do not need
the secret.

To preview locally, use the repository's pinned Rust toolchain, Node.js
24/npm, Python 3.12 and PyYAML 6.0.3:

```bash
python -B -m unittest scripts.tests.test_dependency_update_issues -v
python -B scripts/dependency_update_issues.py scan
```

## Subdirectories

| Directory | Current purpose |
| --- | --- |
| `interop/` | Live Java/Rust, HA, and storage-fault interoperability checks |
| `java/` | Java client compatibility smoke harness |
| `kubernetes/` | Live cluster fault operations for dedicated qualification runs |
| `fixtures/` | Input corpora and generated compatibility data used by maintained tools |
| `tests/` | Regression tests and fixtures for maintained script behavior |

Retired stage-closeout assertions, module size freezes, implementation fingerprints,
and V2/V3 or remoting refactor baseline collectors are no longer development gates.
Historical review reports remain reference material. Use the maintained crate tests
and benchmark targets when investigating behavior or performance.

The M10 target-hardware report collectors and the Transport P0, persistent-TCP, and
TLS RSS probes are retired. Package-owned Criterion benchmarks and behavior tests
remain maintained. Run one-off measurement helpers inline or from a system temporary
directory outside the repository, and keep their outputs there as well.

The completed M04-M09 migration suites have been retired, including source-text,
fixed-layout, line-count, and exact-ledger assertions. Their `milestone_contract`
runner tier is no longer available. Use the owning crate's behavior tests and the
maintained dependency/API checks when those boundaries change. Dynamic-fixture
regression suites remain available through the current CI routes.

The completed Store capability and canonical-export source checks, Trait identity
inventory, Rust lint debt inventory, and central debt count gate are also retired,
including their dedicated tests and unused baselines. Keep regression tests for
maintained CI routing, generators, runtime/error checks, and compatibility behavior.
Removing an obsolete gate includes its workflow calls, runner inventory entry, and
documentation commands.

The 1.0 release-candidate system is retired as well: the v1 capability, functional
acceptance, candidate lifecycle, and phase-aware core release checks; the candidate,
handoff, archive, SBOM, OCI layout, Helm, and crate staging tools under `distribution/`;
and the `release-candidate`, `v1-functional-acceptance`, and `core-service-image-publish`
workflows. Registry packages are prepared with Cargo directly. `core-release-scope.json`
remains because the `--scope core-release` checks below read it.

## Necessary checks and architecture tools

| Purpose | Maintained command |
| --- | --- |
| Package layering and dependency direction | `python scripts/architecture_dependency_guard.py --scope core-release` |
| Production unsafe and runtime contracts | `python scripts/rust_hygiene_guard.py --scope core-release` |
| Typed errors and safe output | `python scripts/error_architecture_guard.py` |
| Public API intent | `python scripts/public_api_intent_guard.py --scope core-release` |
| Telemetry contracts and generated metrics | `python scripts/telemetry_semantic_guard.py --scope core-release`; `python scripts/generate_metric_catalog.py --check` |
| Relevant property/state tests | `python scripts/run_property_state_suites.py --suite <suite-id>` |
| Runtime ownership review report | `python scripts/runtime_audit.py --scope core-release` (PowerShell/Bash wrappers are also available) |

ArcMut location freezes, full public API snapshots, M10 performance gates,
release-plan snapshots, cross-registry quotas, and runtime escape inventories are
retired with their dedicated tests and data. Dependency checks validate actual
boundaries; they do not freeze dependency versions, feature lists, or package counts.
Rust hygiene keeps safety failures and reports other observations without a baseline.
Runtime auditing now uses one cross-platform report generator; no fingerprints,
per-file migration dispositions, or baseline-enforcement options remain.

Keep operational tools for fixture generation, container checks, interoperability,
and live fault/soak testing. Select those tools for the corresponding
task; they are not an additional routine development checklist.
