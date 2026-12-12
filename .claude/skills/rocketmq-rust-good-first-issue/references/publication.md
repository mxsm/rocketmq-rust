## Per-crate issues and parent tracking

Use this mode when the user requests one issue per crate or sub-issues.

- Group files by their owning Cargo manifest, including standalone projects. Each child needs its own exact file checklist, change description, and validation scope.
- Verify that the groups cover the inventory once, with no omitted or duplicate paths. Do not discard test fixtures without accounting for them.
- Create or reuse the parent specified by the user. Create children one at a time, recording each returned URL, issue number, and API identifier before continuing.
- Attach children with GitHub's native sub-issue relationship. A body reference such as `Parent: #123` is helpful but is not a substitute.
- Use IDs with the correct meaning: REST `sub_issue_id` is the integer database ID from the child issue response, not its issue number. GraphQL `addSubIssue` uses parent and child node IDs.
- Verify the parent's actual child list. Update any parent text that conflicts with the final split, including obsolete exclusions or task counts.
- After a timeout or uncertain write, inspect server state before retrying. If a tool returned an active process/session, wait for completion; do not start a replacement batch while the original may still be running.
- If a required relationship fails, retain the recorded issue IDs and stop further creation until it is resolved or clearly reported. Do not delete unrelated issues or create replacement children to retry a failed relationship.

## Screenshots and publication

When the user asks for images, attach the specified images to the target GitHub issue through a supported upload workflow. Use the resulting hosted attachment URLs with short English before/after captions. Never publish local image paths, assume an image uploaded successfully, or upload to an unrelated host as a workaround.

If browser login or upload support is unavailable, report that specific blocker and what is already published. Do not leave text claiming the screenshots are attached when they are not.

Before publication, run the sibling skill's `scripts/audit_issue_paths.py` against the exact title and body. Preserve the form's heading order and leave unconfirmed contribution checkboxes unchecked.

Use a structured API body or an exact UTF-8 temporary Markdown file with `gh issue create/edit --body-file`. Avoid interpolating Markdown backticks into shell command strings. Read back the published body to verify code fences, file paths, labels, and any image links.

## Handoff

Report back to the owner in their language with the issue URL, a short description of the task, and confirmed labels. For a batch, report the parent URL, child count, and coverage; list children when useful or requested. Mention missing attachments or relationships explicitly. Report only validation actually performed; creating an issue alone does not require running the future implementation's Cargo suite.
