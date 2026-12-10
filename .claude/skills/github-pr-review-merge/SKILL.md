---
name: github-pr-review-merge
description: Use when reviewing, approving, merging, or verifying a RocketMQ Rust pull request, whether a contributor, Dependabot, or another agent opened it. Selects among competing PRs before reading code, reviews against the linked issue or a named task document and the repository rules, requests changes for blockers, applies the CI and administrator-merge policy, and verifies the squash merge and issue closure.
---

# Review and merge a pull request

Use the repository and PRs identified by the user.

## Workflow at a glance

1. Settle the authorized scope.
2. Gather the PR head, the primary issue, and any task document.
3. Select among competing PRs before reading diffs.
4. Review the head against its acceptance sources and the repository rules, running code only in isolation.
5. Request changes for blockers, or continue.
6. Apply the CI policy.
7. Correct the title, approve, and squash-merge with an explicit subject and body.
8. Verify the merge, the landed subject, and the issue state.

Dependabot updates and the comment format have their own sections at the end.

## Settle the authorized scope

- **Review only:** report findings in the conversation unless the user asks to submit a GitHub review.
- **Approve and merge if the review is clear:** authorizes a GitHub request for changes when there are blocking findings. For an eligible PR, it authorizes the necessary title correction, approval, merge, and closing the merged PR's primary issue. For a PR queue, it also covers duplicate closures under the selection rules below.
- **Merge without waiting for CI:** only an explicit user instruction, for this PR or an agreed plan of work, enables the administrator merge for a change that is not documentation-only.

Honor narrower requests.

## Gather the PR and its acceptance sources

Read the PR, for example with `gh pr view <number> --json number,title,body,author,baseRefName,headRefOid,labels,closingIssuesReferences,reviews,isCrossRepository`. Record the head commit. Every later review, approval, and merge refers to that commit.

Identify the primary issue from the user's request, GitHub's linked issues, or a closing reference in the PR description. Read the issue title, description, and discussion that affects acceptance. A number in the PR title is a clue. If the sources conflict or several issues could be primary, clarify the link before taking action that depends on it. Continue reviewing PRs whose primary issue is clear.

When the user names a plan or task document for the work, as is common for PRs that other agents opened, its acceptance criteria, file ownership, and validation gates are acceptance sources alongside the issue. Do not copy private document paths or content into public feedback.

Check the repository automation that can act on the PR:

- `.github/workflows/auto_approve_pull_requests.yml` approves the head with a bot account once the required checks pass, with the body `LGTM - Required CI checks passed ✅`. That approval records CI, not a review. It does not satisfy a request for a maintainer review.
- `.github/workflows/auto_merge.yml` squash-merges a PR labeled `auto merge` once it has one approval, using GitHub's automatic message. Note the label before reviewing: a bot approval can merge the PR before the review ends.

## Select among competing PRs before reviewing code

Use the primary issue, target branch, PR descriptions, and discussion to identify open PRs that propose alternative fixes for the same work on the same base. Make this selection from GitHub metadata before reading the diffs. Keep complementary PRs and PRs with unclear scope open.

Check each author's merged PR history in this repository. A first-time contributor is a human author with no previously merged PR when you make the selection. Rank first-time contributors first. Within each priority group, rank by GitHub creation time, earliest first. If timestamps match, prefer the lower PR number.

When the group has no first-time contributor, retain the earliest PR and close the later duplicates within the authorized scope before reviewing code. If the retained PR needs revisions, keep it open as the review target and request changes there.

When the group includes a first-time contributor, review the highest-ranked PR first. If a blocker makes it ineligible, report the blocker and consider the next candidate. After GitHub confirms a merge, recheck the remaining diffs and close fully superseded duplicates within the authorized scope.

For each duplicate closure, confirm that the PR is still open and covers the same work. Post one English comment thanking the author, linking the issue and the retained PR, and explaining the deciding rule. For the earliest-submission case, explain that the retained PR was opened first or that its lower number broke a timestamp tie. Check for an existing explanation before retrying. Close the duplicate after posting the explanation. For review-only requests or competing PRs outside the authorized scope, report the selection and proposed closures in the conversation.

## Review the implementation

Compare each acceptance criterion with the diff at the recorded head. Follow the affected call paths and check whether the tests exercise the requested behavior. A behavior change needs focused regression coverage that fails without it.

Review the diff against the repository rules in the [review checklist](references/review-checklist.md) and the nearest `AGENTS.md` for each changed path, using the repository map in the root `AGENTS.md`.

### Run PR code only in isolation

Building or testing a PR runs its code with your account, including `build.rs`, procedural macros, tests, and scripts. Before running a PR that a maintainer did not author, read its changes to `build.rs`, Cargo manifests, scripts, and workflows. If any of them reaches the network, credentials, or files outside the repository, do not run it; report the finding.

Run the PR in a separate worktree outside the repository directory, never in the user's checkout, which may hold their own work in progress. Do not run `gh pr checkout` there. For example:

```bash
git fetch origin pull/<number>/head:review-pr-<number>
git worktree add <temp-dir>/review-pr-<number> review-pr-<number>
```

Remove the worktree and the local branch after the review.

Select checks from the development validation rules in `AGENTS.md` and the nearest local guide. Run a focused check when it would settle a material question. When the merge will bypass CI, run the local gate described in the CI policy.

## Request changes for blocking findings

Keep the PR open for revision when the review confirms a defect, an unmet acceptance criterion, or a broken repository rule. For each blocker, describe the affected location, the triggering input or condition, the observed impact, and the change required for approval. A failed check warrants a request for changes when it exposes a defect in the PR. Apply the CI policy below to pending checks and infrastructure failures.

When GitHub feedback is authorized, verify the PR head before posting or retrying. Review the new diff if the head has changed. Reuse equivalent feedback already posted for the reviewed commit. Otherwise submit one English review with `event=REQUEST_CHANGES`, the reviewed `commit_id`, and the findings in the body. Use inline locations or links to the reviewed code where helpful. If GitHub permits only comments, post the findings in one PR comment. If the PR carries the `auto merge` label, remove it so that a later bot approval cannot merge the unrevised PR.

Summarize the blockers in the conversation with a link to the published feedback or the reason posting failed. Review any new head before approving or merging.

## Apply the CI policy to the reviewed changes

Read the full diff at the current PR head. The documentation and website rule applies when every change is confined to documentation, the website, or both. Examples include README text, Rustdoc or CLI help text in a Rust file, and website pages, components, styles, assets, and site-only configuration or dependencies. A PR that also changes runtime behavior outside the site, shared dependencies, or shared CI follows the ordinary policy. A title, label, or directory name alone cannot establish scope.

**Documentation and website changes.** Once the review is clear and a merge is authorized, approve as applicable and merge immediately. CI is informational even if checks are pending, failing, cancelled, or missing. Do not wait for checks or rerun them. If required checks alone block the merge, use the administrator merge below immediately when permitted. Honor an explicit user instruction to wait for CI. A confirmed defect, including one identified by a check, still blocks approval.

A changed Rust file still compiles even when only its documentation changed: doc comments can carry doctests, and CLI help text lives in attributes. Before merging such a change, run `cargo fmt -p <package> -- --check`. Also run `cargo test -p <package> --doc` when a code block in a doc comment changed, and `cargo check -p <package>` when attribute or macro text changed. A failure is a blocker.

**Ordinary CI policy for other changes.** Inspect the reported checks on the reviewed commit and read the required checks from the branch protection rather than assuming them. Distinguish passed, failed, pending, cancelled, skipped, and missing results. Read failure logs to determine whether they expose a code defect or a CI infrastructure problem. If no checks apply, state that. An expected required check that has never reported is still outstanding. When asked to finish the merge, follow running checks to completion and merge once the review, applicable CI, and branch requirements are satisfied. Report the check and cause if a failure or cancellation blocks the merge.

**Administrator merge.** Use it only when the merge is authorized, the authenticated account is a repository administrator, CI is the only outstanding gate, and one of these holds:

- The documentation and website rule applies.
- Each failed or cancelled check was diagnosed from its log as an infrastructure problem unrelated to the PR.
- The user explicitly instructed you to merge without waiting for CI.

Pending checks alone do not justify it under the ordinary policy. Check for independent blockers such as implementation defects, conflicts, or outstanding review requirements before using it. Use an ordinary merge when GitHub already permits it.

When the administrator merge bypasses a change that is not documentation-only, local checks are the only gate left. Run on the reviewed head what the bypassed checks cover for the affected code:

- `cargo fmt --all -- --check`.
- `cargo clippy --workspace --no-deps --all-targets --all-features -- -D warnings` when the change touches a shared type, API, protocol, store layout, or feature. Hand-picked package lists have missed consumers. On Windows, add `-j 4` if the build runs out of paging file. Otherwise, use package-scoped Clippy with the affected features.
- Focused tests of the affected packages with the features CI uses. Code that only runs on Linux needs a Linux run, for example in a container.
- Any repository check script that `scripts/ci_scope.py` selects for the changed paths.

Report each bypassed check with its actual state, including a required check with no result, alongside the local gate results. If the override is unavailable or GitHub rejects it, leave the PR open and report the reason.

## Set the PR title, approval body, and merge commit

Use the PR title format from the [project PR submission conventions](../rocketmq-rust-pr-submitter/SKILL.md): `[ISSUE #<issue>]<emoji><summary>`, with no spaces between `]`, the emoji, and the summary. Prefer the linked issue's title text. For a template prefix such as `[Doc📝]`, carry the emoji into the PR title once and use the summary that follows the prefix. When the issue title has no emoji, choose one from the change-type table in the submission conventions, defaulting to ✨. Correct titles that add spaces after `]`, omit the emoji, or add other prefixes.

The merge commit subject is the PR title with the parenthesized PR number appended directly. The repository squash setting copies every branch commit message into the merge commit body, trailers included. Always pass an explicit body: empty by default, or a one-line summary when the user asks for one. The approval review body is always exactly `LGTM!`, independent of the title and PR number.

| Destination | Example for issue #123 and PR #456 |
| --- | --- |
| PR title | `[ISSUE #123]🐛Fix message loss during broker shutdown` |
| Approval body | `LGTM!` |
| Merge commit subject | `[ISSUE #123]🐛Fix message loss during broker shutdown(#456)` |
| Merge commit body | empty |

Use the exact single-line text for each destination. Report CI details in the conversation and use the request-for-changes workflow above for blocking findings.

1. Correct the PR title if needed. Read the review requirements from the branch protection. When formal approval is requested or required, confirm that an eligible maintainer approved the reviewed commit; the CI bot approval does not count. To submit an authorized approval, use GitHub's create-review API with `event=APPROVE`, the reviewed `commit_id`, and `body="LGTM!"` with no additional text. GitHub prohibits self-approval. For an authorized merge of the submitter's own PR, proceed directly if neither the user nor branch rules require approval. Otherwise report the outstanding review.
2. Check `closingIssuesReferences`. When the PR does not close the primary issue, the issue stays open after the merge; handle it in step 4.
3. Squash-merge with an explicit subject and body that is checked against the reviewed head: `gh pr merge <number> --squash --subject "<merge subject>" --body "" --match-head-commit <sha>`, adding `--admin` on the administrator path. If new commits arrive, review the new diff and reapply its CI policy before proceeding. If the available merge method cannot preserve the subject, report the blocker.
4. Verify the merged state and read the landed commit subject and body from GitHub. Check them against the expected values. If an approval review was submitted in this workflow, verify separately that its body is exactly `LGTM!`. Read the primary issue state. If it is still open and the merge resolved it, close it with a comment naming the PR, for example `gh issue close <issue> --reason completed --comment "Resolved by #<number>."`, when the scope authorizes the merge; otherwise report it. Follow a queued merge until it completes or encounters a blocker. After an ambiguous response or timeout, read the existing review and merge state before retrying.
5. Remove any review worktree. Report the PR link, review conclusion, actual CI state, local gate results, and the approval, merge, and issue outcomes.

## Mention the PR author in review feedback

Read the author login from the PR receiving the feedback using `gh pr view <number> --json author --jq .author.login` or the REST PR field `user.login`. For a duplicate-closure comment, use the author of the PR being closed.

Start each PR conversation comment, inline review comment, thread reply, and `COMMENT` or `REQUEST_CHANGES` review body with a plain-text `@` followed by that login. For example, `@octocat, please add a regression test for this shutdown race.` Keep `APPROVE` reviews exactly `LGTM!`.

## Submit a Dependabot update from a maintainer branch

Identify Dependabot from the PR author (GitHub REST returns `user.login` as `dependabot[bot]`). For review only, inspect the proposed update and report findings. When asked to submit or carry the update through to merge, use a maintainer-owned replacement PR as follows.

1. Read the bot PR's base branch, dependency names, proposed versions, and diff. Identify the tracking issue. The daily dependency update workflow often already opened one titled `[Enhancement✨] Update <dependency> from <current> to <target> (...)`. When none exists, create one if authorized or ask for the issue before publishing. Use the bot PR number only as a source reference.
2. Start a maintainer branch from the current tip of that base, or reuse the branch of an existing replacement PR for the same update. Apply the requested update locally, regenerate affected lockfiles with the owning package manager when applicable, and make any necessary compatibility edits. Compare the final diff with the bot proposal and run the affected project's focused checks.
3. Commit the validated changes with the maintainer's configured Git identity and the commit message format of the submission conventions. Push the maintainer branch and open or update its PR against the same base using the [project PR submission conventions](../rocketmq-rust-pr-submitter/SKILL.md). Link the bot PR in the description (for example, `Replaces #456`) and use `Fixes #123` for the tracking issue. Close the bot PR only when the user requests it.
4. Return the replacement PR link for a submission request. When merge is also authorized, apply the review, CI, self-approval, and title rules above to the replacement PR's head. Use the replacement PR number in the merge subject and the standard `LGTM!` approval body.
