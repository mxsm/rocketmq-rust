---
name: github-pr-review-merge
description: Review RocketMQ Rust pull requests against their linked issues and CI results, approve and merge when authorized, and prepare Dependabot updates locally for maintainer-owned pull requests.
---

# Review and merge a pull request

Use the repository and PR identified by the user. For a review-only request, report findings in the conversation. A request to “approve and merge if it looks good” or to run the full workflow on a specific PR authorizes the necessary PR title edit, approval, and merge. Honor any narrower request.

## Submit a Dependabot update from a maintainer branch

Identify Dependabot from the PR author (GitHub REST returns `user.login` as `dependabot[bot]`). For review only, inspect the proposed update and report findings. When asked to submit or carry the update through to merge, use a maintainer-owned replacement PR as follows.

1. Read the bot PR's base branch, dependency names, proposed versions, and diff. Identify the tracking issue. When none exists, create one if authorized or ask for the issue before publishing. Use the bot PR number only as a source reference.
2. Start a maintainer branch from the current tip of that base, or reuse the branch of an existing replacement PR for the same update. Apply the requested update locally, regenerate affected lockfiles with the owning package manager when applicable, and make any necessary compatibility edits. Compare the final diff with the bot proposal and run the affected project's focused checks.
3. Commit the validated changes with the maintainer's configured Git identity. Push the maintainer branch and open or update its PR against the same base using the [project PR submission conventions](../rocketmq-rust-pr-submitter/SKILL.md). Link the bot PR in the description (for example, `Replaces #456`) and use `Fixes #123` for the tracking issue. Close the bot PR only when the user requests it.
4. Return the replacement PR link for a submission request. When merge is also authorized, apply the review, CI, self-approval, and title rules below to the replacement PR's head. Use the replacement PR number in the approval body and merge subject.

## Review the implementation against the issue

Identify the primary issue from the user's request, GitHub's linked issues, or a closing reference in the PR description. Read the issue title, description, and discussion that affects acceptance. A number in the PR title is a clue. If the sources conflict or several issues could be primary, review what you can and ask which issue should supply the title before editing or approving the PR.

Compare each acceptance criterion with the diff at the current PR head. Follow the affected call paths and check whether the tests exercise the requested behavior. Run a focused check when it would settle a material question. For an unmet requirement or regression, report the code location, triggering input or condition, and impact. Leave the PR open for correction even if CI passes or the reviewer has admin access.

## Check CI on the reviewed commit

Inspect all reported checks and identify which ones are required. Distinguish passed, failed, pending, cancelled, skipped, and missing results. Read failure logs to determine whether they expose a code defect or a CI infrastructure problem. If no checks apply, state that. An expected required check that has never reported is still outstanding.

- **Ordinary merge.** Merge when the review is clear, applicable CI has passed, and branch requirements are satisfied. When asked to finish the merge, follow running checks to completion. Report the check and cause if a failure or cancellation blocks the merge.
- **Administrator merge.** When the user has authorized the merge, the authenticated account is a repository administrator, and CI is the only outstanding gate, the administrator may merge directly despite pending or unsuccessful checks. Check for independent blockers such as implementation defects, conflicts, or outstanding review requirements before using the override. Use ordinary merging whenever possible. Report each bypassed check and its actual state. If GitHub rejects the override, leave the PR open and report the reason.

## Set the PR title, approval body, and merge subject

Prefer the linked issue's title text. For a template prefix such as `[Doc📝]`, carry the emoji into the PR title once and use the summary that follows the prefix. If the title has no emoji, a fitting one is preferred and omission is fine. Preserve a conforming PR title, including the compact `]📝Summary` spelling used for new submissions. Append the parenthesized PR number directly to the PR title for both the approval body and the merge commit subject.

| Destination | Example for issue #123 and PR #456 |
| --- | --- |
| PR title | `[ISSUE #123]🐛 Fix message loss during broker shutdown` |
| Approval body and merge commit subject | `[ISSUE #123]🐛 Fix message loss during broker shutdown(#456)` |

When omitting the emoji, put one space after `]`, as in `[ISSUE #123] Fix message loss during broker shutdown`. Use the exact single-line text for the approval and merge subject. Put review findings and CI details in the conversation.

1. Correct the PR title if needed. When formal approval is requested or required, confirm an eligible reviewer approved the reviewed commit. To submit an authorized approval, use GitHub's create-review API with `event=APPROVE`, the reviewed `commit_id`, and the exact `body`. GitHub prohibits self-approval. For an authorized merge of the submitter's own PR, proceed directly if neither the user nor branch rules require approval. Otherwise report the outstanding review.
2. Use a repository-supported merge method that accepts an explicit commit subject. With `gh pr merge`, pass `--subject` and `--match-head-commit` on both the ordinary and admin paths. If new commits arrive, review the changes and their CI before proceeding. If the available merge method cannot preserve the subject, report the blocker.
3. Verify the merged state and read the landed commit subject from GitHub. Check it against the expected text and any approval body submitted in this workflow. Follow a queued merge until it completes or encounters a blocker. After an ambiguous response or timeout, read the existing review and merge state before retrying. Report the PR link, review conclusion, actual CI state, and approval and merge outcomes.
