---
name: rocketmq-rust-pr-submitter
description: Generate RocketMQ Rust PR titles, commit messages, or PR bodies, or prepare, publish, and update pull requests using repository conventions.
---

# RocketMQ Rust PR Submission

Current user instructions take precedence over this skill.

## Routing

- Title or commit message only: use the title section of [format](references/format.md).
  Return only the requested text. Skip the PR template and full-body validator.
- Prepare a PR: use [format](references/format.md) and the checked-out PR template.
  Return the requested title and body locally.
- Publish or update a PR: also use [submission](references/submission.md).
  The intended final state of a new PR is **Ready for review** unless the user explicitly
  requests a draft PR. If the client starts in Draft, mark the new PR ready when permitted.
  Preserve the status of existing PRs unless the user requests a change.

## Boundaries

Keep preparation local. Resolve the issue, source branch, and base before publishing.
Preserve unrelated changes. Use English for public text and exclude secrets, private information,
and local machine paths. Publication alone does not authorize approval or merge.

## Completion

For publication, validate the final content and report the URL and verified GitHub status.
If blocked, explain why and return the existing PR link or the local title and body if unpublished.
For an explicit review or merge request, continue with [PR review and merge](../github-pr-review-merge/SKILL.md).
