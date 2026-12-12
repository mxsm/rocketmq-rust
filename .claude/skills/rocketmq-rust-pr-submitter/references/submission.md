# Publish or update a PR

## Verify scope

Check the requested repository, source owner and branch, target branch, intended diff, and primary
issue. Resolve conflicting evidence before writes. Look for a PR with the same head repository,
branch, and base. Reuse a matching PR within scope. Clarify an ambiguous match or a conflicting
update before changing it.

Use only the changes and Git operations authorized for this submission. Preserve unrelated staged
and working-tree edits. If a commit is needed, apply the [shared format](format.md).

## Validate the public content

Check the final title and template body together. For a partial update, include the unchanged
fields in validation. Store the UTF-8 body in a temporary file outside the repository. Run the
validator from the skill directory with the final title and body path.

```sh
python -B scripts/validate_pr_content.py --title "<title>" --body "<body.md>"
```

Check that the issue references, actual test results, and redaction are correct. Keep credentials,
local paths, machine details, and private content out of all public fields. Resolve validation
failures before publishing. If validation or publication is unavailable, return the draft and cause.

## Publish and confirm

Confirm the pushed head matches the intended commit. Use the available GitHub integration or CLI.
For new PRs follow the requested draft or ready status and applicable client instructions.
The project default is ready for review when neither specifies a status. For updates, preserve
draft status unless a change was requested.

After a timeout or ambiguous response, query the same head and base before retrying. If a matching
PR already contains the intended changes, return it. Resolve discrepancies before another write.

Verify the URL, source owner and branch, head SHA, base, draft state, title, body, and issue linkage.
Distinguish a closing reference in the body from GitHub's actual closing links. Report the URL and
any discrepancy without claiming unverified results.
