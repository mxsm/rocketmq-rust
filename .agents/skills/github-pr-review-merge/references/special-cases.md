# Competing PRs and Dependabot

## Competing fixes

Before opening diffs, compare the primary issue, base branch, descriptions, and discussion.
Group only alternative fixes for the same work on the same base. Leave complementary changes and
uncertain matches open. For review-only requests and PRs outside the authorized queue, report the
selection and proposed closures in the conversation.

Check each author's merged PRs in this repository. Give priority to humans with no previous merge
at selection time. Within each priority group prefer earlier GitHub creation time, then lower PR number.

- **No first-time contributor.** Retain the earliest PR. In an authorized queue, close later
  duplicates before reviewing code. If the retained PR has blockers, keep it open for revision.
- **First-time contributor present.** Review the highest-ranked PR first. If blocked, report why and
  consider the next candidate. After a confirmed merge, recheck the remaining diffs. Close only
  fully superseded PRs within the authorized queue.

Before each authorized closure, confirm the PR remains open and duplicates the retained work.
If the available evidence leaves doubt, keep it open and explain why.
Post one English comment starting with the closing PR author's `@login`. Thank the author, link the
issue and retained PR, and explain the deciding rule, including creation time or the number tie-break
when applicable. Verify the explanation before closing. Reuse an existing explanation on retry.

## Dependabot

Identify `dependabot[bot]` by author login. For review only, assess the update and report findings.
When asked to submit or carry it through to merge, use a maintainer-owned replacement PR.

- Confirm the bot PR's base, dependency names, versions, and diff. Look for the tracking issue,
  including issues from the daily dependency workflow. Create a missing issue only if authorized,
  otherwise ask for its number before publishing. The bot PR number is a source reference.
- Reuse a matching replacement branch or start a maintainer branch at the current base tip. Apply the
  update, regenerate affected lockfiles with the owning package manager, and make necessary compatibility
  edits. Compare with the bot proposal and run focused project checks.
- Use the maintainer's configured Git identity and the [submission skill](../../rocketmq-rust-pr-submitter/SKILL.md)
  to commit, push, and open or update the PR against the same base. Use `Replaces #456` for the bot PR
  and `- Fixes #123` for the tracking issue. Close the bot PR only when explicitly asked.

Return the replacement link. For an authorized merge, apply [review](review.md) and
[delivery](delivery.md) to the replacement head, including the self-approval rule.
Use the replacement PR number in the squash subject.
