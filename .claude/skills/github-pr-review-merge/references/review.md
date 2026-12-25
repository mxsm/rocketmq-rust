# Review a PR

## Start with the linked issues

Record the PR author, head SHA, base branch, title, body and reviews. Before opening the diff,
reconcile the user's request, GitHub's `closingIssuesReferences`, the PR body and discussion.
Verify the primary issue and any other issue that adds scope. A title number is only a clue.
Distinguish issues from PRs, background references and duplicates.

Read each issue's body and relevant discussion, including maintainer decisions. Check the original
creator via GitHub's `user.login` or `author.login` on the issue. In `mxsm/rocketmq-rust`, compare
that login with `mxsm`. Elsewhere use the verified project author for the target repository.
Do not infer authorship from the PR author, assignee, collaborator status or comments.

- **Project author.** Take the issue's requested outcome as the starting point for normal review.
  Check that the implementation stays within that scope.
- **Other or unverified creator.** First establish what problem exists on the target branch,
  who it affects and why solving it belongs in this project. Check the report against current
  code, tests, documented behavior and prior fixes or decisions. For a proposal, identify the
  concrete benefit, existing alternatives and cost of leaving things unchanged. State which
  outcome the evidence supports and cite the relevant code, test or project decision.

For mixed authors, assess each issue independently. If links conflict or an issue is missing
or inaccessible, state the gap, apply the same necessity check to available evidence and
continue static review. Hold approval and merge while the scope or required linkage is unresolved.
When the need is clear, proceed with normal review regardless of who filed the issue.

## Review the proposed solution

Apply [selection rules](special-cases.md) to competing fixes before opening diffs. Include acceptance
criteria, file ownership and validation requirements from any user-named task document. Keep private
paths, document contents, secrets and sensitive logs out of public feedback.

Compare the full diff at the recorded SHA against each criterion. Trace affected callers and check
regression coverage. Apply the [review checklist](review-checklist.md) for changed paths.
Assess the proposed remedy separately from the need. For a rewrite, new dependency or change
of ownership, explain what can ship independently and what needs to be narrowed or split out.
A CI bot approval from `.github/workflows/auto_approve_pull_requests.yml` records check results only.
A requested maintainer review still requires a maintainer.

## Running PR code

Builds can execute build scripts and procedural macros. Before running a non-maintainer PR, inspect
changes to `build.rs`, manifests, scripts, and workflows. If they access the network, credentials,
or files outside the repository, skip execution and report the risk. Continue static review.

Run code at the recorded SHA in a separate worktree outside the user's checkout. A worktree
protects local edits but still shares host permissions. Keep credentials out of the test environment.
Use focused checks from the applicable project guide. For a CI exception, apply the
[local checks](delivery.md) for the reviewed head.
Clean up only review worktrees and branches created for this task after checking their identity,
contents, and applicable deletion permissions. Preserve unexpected changes.

## Findings and feedback

For an undecided need or design, report the evidence, any narrower alternative and the specific
decision needed. Continue with independent PRs. Reserve change requests for actionable blockers
such as an unnecessary dependency or a broken contract.

Keep a blocked PR open. For each blocker give the location, trigger, impact, and required change.
Separate suggestions. Treat a failed check as a review blocker when it demonstrates a defect.
Handle pending checks and infrastructure failures under the [CI policy](delivery.md).

For review only, keep findings in the conversation. For authorized blocking feedback, verify
the head and check for equivalent feedback on that commit before posting or retrying. If absent,
submit one English `REQUEST_CHANGES` review with the reviewed `commit_id` and all blockers.
Use a single PR comment if GitHub only permits comments. Link the feedback in the report or
explain why posting failed.

Begin each PR comment, inline comment, thread reply, `COMMENT` or `REQUEST_CHANGES` body with
plain-text `@author` using the login on the receiving PR. The approval body is exactly `LGTM!`.
