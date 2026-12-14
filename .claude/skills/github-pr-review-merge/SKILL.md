---
name: github-pr-review-merge
description: Review, approve, merge, or verify RocketMQ Rust pull requests, including competing submissions and Dependabot updates.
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

- Check PR metadata for competing fixes before reading diffs. For competing PRs and Dependabot
  updates, use [special cases](references/special-cases.md).
- For acceptance, running PR code, or feedback, use [review](references/review.md).
  Apply the relevant [checklist](references/review-checklist.md) to the diff.
- For CI decisions, approval, merge, or verification, use [delivery](references/delivery.md).
  Read only the sections needed for the request.

## Completion

Review the diff even while CI is running. By default, make one pass through the requested PRs.
If CI still blocks delivery, report the review result and outstanding checks, then move to the
next independent PR or finish the report. Wait for CI only when explicitly requested.

Recheck the reviewed head before writes. If it changes, review the new diff and reassess CI.
Read back uncertain results before retrying. Report findings, validation, and applicable
approval, merge, and issue outcomes.
