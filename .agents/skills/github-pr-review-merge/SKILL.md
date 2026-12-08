---
name: github-pr-review-merge
description: Select among competing RocketMQ Rust pull requests before reviewing code. Review against linked issues, request changes for blockers, apply CI and merge policy, and prepare maintainer-owned Dependabot replacements.
---

# Review and merge a pull request

Use the repository and PRs identified by the user. For a review-only request, report findings in the conversation unless the user asks to submit a GitHub review. A request to approve and merge if the review is clear authorizes a GitHub request for changes when there are blocking findings. For an eligible PR, it authorizes the necessary title correction, approval, and merge. For a PR queue, that workflow also covers duplicate closures under the selection rules below. Honor narrower requests.

## Mention the PR author in review feedback

Read the author login from the PR receiving the feedback using `gh pr view <number> --json author --jq .author.login` or the REST PR field `user.login`. For a duplicate-closure comment, use the author of the PR being closed.

Start each PR conversation comment, inline review comment, thread reply, and `COMMENT` or `REQUEST_CHANGES` review body with a plain-text `@` followed by that login. For example, `@octocat, please add a regression test for this shutdown race.` Keep `APPROVE` reviews exactly `LGTM!`.

## Submit a Dependabot update from a maintainer branch

Identify Dependabot from the PR author (GitHub REST returns `user.login` as `dependabot[bot]`). For review only, inspect the proposed update and report findings. When asked to submit or carry the update through to merge, use a maintainer-owned replacement PR as follows.

1. Read the bot PR's base branch, dependency names, proposed versions, and diff. Identify the tracking issue. When none exists, create one if authorized or ask for the issue before publishing. Use the bot PR number only as a source reference.
2. Start a maintainer branch from the current tip of that base, or reuse the branch of an existing replacement PR for the same update. Apply the requested update locally, regenerate affected lockfiles with the owning package manager when applicable, and make any necessary compatibility edits. Compare the final diff with the bot proposal and run the affected project's focused checks.
3. Commit the validated changes with the maintainer's configured Git identity. Push the maintainer branch and open or update its PR against the same base using the [project PR submission conventions](../rocketmq-rust-pr-submitter/SKILL.md). Link the bot PR in the description (for example, `Replaces #456`) and use `Fixes #123` for the tracking issue. Close the bot PR only when the user requests it.
4. Return the replacement PR link for a submission request. When merge is also authorized, apply the review, CI, self-approval, and title rules below to the replacement PR's head. Use the replacement PR number in the merge subject and the standard `LGTM!` approval body.

## Identify the primary issue

Identify the primary issue from the user's request, GitHub's linked issues, or a closing reference in the PR description. Read the issue title, description, and discussion that affects acceptance. A number in the PR title is a clue. If the sources conflict or several issues could be primary, clarify the link before taking action that depends on it. Continue reviewing PRs whose primary issue is clear.

## Select among competing PRs before reviewing code

Use the primary issue, target branch, PR descriptions, and discussion to identify open PRs that propose alternative fixes for the same work on the same base. Make this selection from GitHub metadata before reading the diffs. Keep complementary PRs and PRs with unclear scope open.

Check each author's merged PR history in this repository. A first-time contributor is a human author with no previously merged PR when you make the selection. Rank first-time contributors first. Within each priority group, rank by GitHub creation time, earliest first. If timestamps match, prefer the lower PR number.

When the group has no first-time contributor, retain the earliest PR and close the later duplicates within the authorized scope before reviewing code. If the retained PR needs revisions, keep it open as the review target and request changes there.

When the group includes a first-time contributor, review the highest-ranked PR first. If a blocker makes it ineligible, report the blocker and consider the next candidate. After GitHub confirms a merge, recheck the remaining diffs and close fully superseded duplicates within the authorized scope.

For each duplicate closure, confirm that the PR is still open and covers the same work. Post one English comment thanking the author, linking the issue and the retained PR, and explaining the deciding rule. For the earliest-submission case, explain that the retained PR was opened first or that its lower number broke a timestamp tie. Check for an existing explanation before retrying. Close the duplicate after posting the explanation. For review-only requests or competing PRs outside the authorized scope, report the selection and proposed closures in the conversation.

## Review the implementation against the issue

Compare each acceptance criterion with the diff at the current PR head. Follow the affected call paths and check whether the tests exercise the requested behavior. Run a focused check when it would settle a material question.

## Request changes for blocking findings

Keep the PR open for revision when the review confirms a defect or an unmet acceptance criterion. For each blocker, describe the affected location, the triggering input or condition, the observed impact, and the change required for approval. A failed check warrants a request for changes when it exposes a defect in the PR. Apply the CI policy below to pending checks and infrastructure failures.

When GitHub feedback is authorized, verify the PR head before posting or retrying. Review the new diff if the head has changed. Reuse equivalent feedback already posted for the reviewed commit. Otherwise submit one English review with `event=REQUEST_CHANGES`, the reviewed `commit_id`, and the findings in the body. Use inline locations or links to the reviewed code where helpful. If GitHub permits only comments, post the findings in one PR comment.

Summarize the blockers in the conversation with a link to the published feedback or the reason posting failed. Review any new head before approving or merging.

## Apply the CI policy to the reviewed changes

Read the full diff at the current PR head. The documentation and website rule applies when every change is confined to documentation, the website, or both. Examples include README text, Rustdoc or CLI help text in a Rust file, and website pages, components, styles, assets, and site-only configuration or dependencies. A PR that also changes runtime behavior outside the site, shared dependencies, or shared CI follows the ordinary policy. A title, label, or directory name alone cannot establish scope.

**Documentation and website changes.** Once the review is clear and a merge is authorized, approve as applicable and merge immediately. CI is informational even if checks are pending, failing, cancelled, or missing. Do not wait for checks or rerun them. If required checks alone block the merge, use the administrator override below immediately when permitted. Honor an explicit user instruction to wait for CI. A confirmed defect, including one identified by a check, still blocks approval.

**Ordinary CI policy for other changes.** Inspect the reported checks on the reviewed commit and identify which ones are required. Distinguish passed, failed, pending, cancelled, skipped, and missing results. Read failure logs to determine whether they expose a code defect or a CI infrastructure problem. If no checks apply, state that. An expected required check that has never reported is still outstanding. When asked to finish the merge, follow running checks to completion and merge once the review, applicable CI, and branch requirements are satisfied. Report the check and cause if a failure or cancellation blocks the merge.

**Administrator merge.** When the user has authorized the merge, the authenticated account is a repository administrator, and CI is the only outstanding gate, the administrator may merge directly despite pending or unsuccessful checks. Check for independent blockers such as implementation defects, conflicts, or outstanding review requirements before using the override. Use an ordinary merge when GitHub already permits it. Report each bypassed check and its actual state, including a required check with no result. If the override is unavailable or GitHub rejects it, leave the PR open and report the reason.

## Set the PR title, approval body, and merge subject

Prefer the linked issue's title text. For a template prefix such as `[Doc📝]`, carry the emoji into the PR title once and use the summary that follows the prefix. If the title has no emoji, a fitting one is preferred and omission is fine. Preserve a conforming PR title, including the compact `]📝Summary` spelling used for new submissions. Append the parenthesized PR number directly to the PR title for the merge commit subject. The approval review body is always exactly `LGTM!`, independent of the title and PR number.

| Destination | Example for issue #123 and PR #456 |
| --- | --- |
| PR title | `[ISSUE #123]🐛 Fix message loss during broker shutdown` |
| Approval body | `LGTM!` |
| Merge commit subject | `[ISSUE #123]🐛 Fix message loss during broker shutdown(#456)` |

When omitting the emoji, put one space after `]`, as in `[ISSUE #123] Fix message loss during broker shutdown`. Use the exact single-line text for each destination. Report CI details in the conversation and use the request-for-changes workflow above for blocking findings.

1. Correct the PR title if needed. When formal approval is requested or required, confirm an eligible reviewer approved the reviewed commit. To submit an authorized approval, use GitHub's create-review API with `event=APPROVE`, the reviewed `commit_id`, and `body="LGTM!"` with no additional text. GitHub prohibits self-approval. For an authorized merge of the submitter's own PR, proceed directly if neither the user nor branch rules require approval. Otherwise report the outstanding review.
2. Use a repository-supported merge method that accepts an explicit commit subject. With `gh pr merge`, pass `--subject` and `--match-head-commit` on both the ordinary and admin paths. If new commits arrive, review the new diff and reapply its CI policy before proceeding. If the available merge method cannot preserve the subject, report the blocker.
3. Verify the merged state and read the landed commit subject from GitHub. Check it against the expected merge subject. If an approval review was submitted in this workflow, verify separately that its body is exactly `LGTM!`. Follow a queued merge until it completes or encounters a blocker. After an ambiguous response or timeout, read the existing review and merge state before retrying. Report the PR link, review conclusion, actual CI state, and approval and merge outcomes.
