---
name: github-pr-review-merge
description: Review RocketMQ Rust PRs against linked issues, assess dependencies and architecture, and approve, merge, or verify eligible PRs, including competing fixes and Dependabot updates.
---

# RocketMQ Rust PR Review and Merge

Current user instructions take precedence over this skill. Use the requested repository and PRs.

## Authorization

- For review alone, report in the conversation. Publish a GitHub review only if requested.
- A request to review and merge if clear authorizes a GitHub request for changes on blockers.
  If clear, correct the title as needed, approve when eligible, squash-merge, and close the resolved
  primary issue. For a PR queue this also covers eligible duplicate closures. Honor narrower requests.
- An instruction to skip CI applies only to the specified PR or agreed work and requires merge authorization.

## Routing

- Start every open PR review, approval, or merge with the [linked issue review](references/review.md).
  Verify who opened each issue. Follow normal review for issues opened by `mxsm` in
  `mxsm/rocketmq-rust`. Otherwise establish the need before evaluating the implementation.
- Identify competing fixes from metadata before reading diffs. Apply the
  [special cases](references/special-cases.md) for competing PRs and Dependabot updates.
- Apply the [checklist](references/review-checklist.md) to the actual diff, including any large
  refactor or new crate. For architecture changes, review the design and verify explicit
  acceptance by the user or a maintainer before approval or merge, even when CI is waived.
- For CI decisions, approval, merge, or verification, use [delivery](references/delivery.md).
  Read only the sections needed for the request.

## Completion

Review the diff even while CI is running. By default, make one pass through the requested PRs.
If CI still blocks delivery, report the review result and outstanding checks, then move to the
next independent PR or finish the report. Wait for CI only when explicitly requested.

Recheck the reviewed head before writes. If it changes, review the new diff and reassess CI.
Read back uncertain results before retrying. Report the linked issue and creator, any scope or
design decision, findings, validation, and applicable approval, merge, and issue outcomes.
