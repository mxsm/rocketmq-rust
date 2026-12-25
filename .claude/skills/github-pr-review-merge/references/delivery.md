# Approval, CI, and squash merge

## Decide which checks apply

Complete the [issue and diff review](review.md) for the current head, including the
[architecture review](review-checklist.md#architecture-changes) when applicable. The exceptions
below affect CI only. If the need or scope remains unjustified, a design decision is pending
or a defect is confirmed, leave the PR open without approval, auto-merge or manual merge.
A request to wait for CI takes precedence over the exceptions below.

**Documentation and website only.** All changes must be confined to documentation, the website,
or both. This includes README, Rustdoc, CLI help text, and site-only pages, components, styles,
assets, configuration, and dependencies. Changes to other runtime behavior, shared dependencies,
or shared CI use the ordinary policy. Inspect the content even if the title or label says docs.

- For changed Rust files run `cargo fmt -p <package> -- --check`. Run `cargo test -p <package> --doc`
  for changed Rustdoc code blocks and `cargo check -p <package>` for changed attribute or macro text.
  Failures block merge. For website work, apply the nearest guide's relevant checks.
- Once review and applicable local checks pass, proceed with the authorized merge. CI is informational,
  including pending, failed, cancelled, or missing results. Skip waiting and reruns. If only required
  checks block the merge, use the administrator path below when permitted.

**Ordinary changes.** After reviewing the diff, compare checks on the reviewed SHA with applicable
branch protection. Distinguish passed, pending, failed, cancelled, skipped, and missing results.
Read failure logs. Report any unresolved requirement and its cause, or when no checks apply.
For an authorized merge, proceed when eligible.

- If required checks are pending or missing, report the reviewed SHA, findings, and outstanding
  checks. Submit authorized feedback on defects now. Defer approval and merge without polling,
  enabling auto-merge, or revisiting the PR later in the same pass. Pending CI alone does not
  disqualify a competing fix.
- On the next review request, review the current diff and check CI again, even if the SHA is unchanged.
- If the user explicitly asks to wait, follow running checks to completion or a blocker.

Moving on without waiting does not waive CI. Administrator access, runner failures, and
cancellations alone do not authorize bypass.

## CI exceptions

Prefer an ordinary merge when GitHub permits it. Use `--admin` only for an authorized merge by a
repository administrator when CI is the sole remaining gate and either the documentation and website
rule applies or the user explicitly waived CI for this PR or agreed work. Preserve all other gates,
including review requirements and conflict resolution. Leave the PR open if the override is unavailable.

When skipping CI for ordinary changes, run the equivalent checks on the reviewed head in
[isolation](review.md). Cover applicable standalone projects using their own guides.

- Run `cargo fmt --all -- --check`.
- For shared types, APIs, protocols, storage layouts, or features run
  `cargo clippy --workspace --no-deps --all-targets --all-features -- -D warnings`.
  On Windows add `-j 4` if the paging file is exhausted. For package-local changes use Clippy
  with the affected packages and features instead.
- Run focused tests with the CI feature combinations. Exercise Linux-only paths on Linux.
- Run the repository checks selected by `scripts/ci_scope.py` for changed paths.

Require the applicable local checks to pass. Report each bypassed check and its actual state,
including missing required results, together with local results.

## Approval and merge

For an authorized merge, check the primary issue, `closingIssuesReferences`, and the
[shared title format](../../rocketmq-rust-pr-submitter/references/format.md). Correct the title if needed.
Before approval and again before merge, recheck the head, linked issues and branch requirements.
Reassess changed links, scope or design decisions even at the same SHA. A new head requires a
new review and CI decision. Verify that any prior design acceptance still covers this diff.

When eligible and authorized, approve the reviewed `commit_id` with `event=APPROVE` and exactly
`LGTM!` as the body. Reuse an equivalent approval on this head. Never self-approve. When the user
or branch rules require approval, verify an eligible maintainer's approval on this head. CI bot
approval does not count. For your own PR, proceed when approval is optional or another eligible
maintainer has provided the required approval. Report any outstanding requirement.

Append the PR number directly to the title, for example
`[ISSUE #123]🐛Fix message loss during broker shutdown(#456)`. Explicitly set an empty squash body
to avoid copying branch messages and trailers. Use a one-line body only when the user requests it.

`gh pr merge <number> --squash --subject "<title>(#<number>)" --body "" --match-head-commit <sha>`

Use `--admin` only under the CI exception above. If the merge method cannot preserve the expected
subject, body, and head, report the blocker.

## Verify delivery

After a timeout, read current reviews and merge status before retrying. If GitHub queues the merge,
report it as queued and move on unless the user asked to wait for completion. Confirm the merge
before verifying the landed subject and body. Verify any submitted approval body separately.
Check the primary issue. If still open, fully resolved, and authorized,
close it as completed with a comment such as `Resolved by #456.` Otherwise report its state.
Return the PR link, review conclusion, CI and local results, and approval, merge, and issue outcomes.
