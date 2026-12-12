# Review a PR

## Establish the acceptance criteria

Record the head SHA, base branch, author, title, description, linked issues, reviews, and relevant
discussion. Use the user's request, linked issues, and closing references to identify the primary issue.
A number in the title is a clue. Resolve conflicting links before dependent actions and continue with
unambiguous PRs. For competing fixes, apply [selection rules](special-cases.md) first.

Read the issue and relevant discussion. Include acceptance criteria, file ownership, and validation
requirements from any user-named task document. Keep private paths, document contents, secrets,
and sensitive logs out of public feedback.

Compare the full diff at the recorded SHA against each criterion. Trace affected callers and check
regression coverage. Apply the [review checklist](review-checklist.md) for changed paths.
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
