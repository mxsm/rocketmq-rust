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

1. For an explicit draft request, create the PR with `draft=true` or `gh pr create --draft`
   and keep it in Draft. Otherwise create it ready for review (`draft=false` or omit `--draft`)
   when allowed. If the client requires starting in Draft, follow that creation step.
2. Read the PR back from GitHub. Verify the URL, source owner and branch, head SHA, base, title,
   body and issue linkage. Distinguish a closing reference in the body from GitHub's actual
   closing links. Resolve any mismatch before changing status.
3. If the client opened this new PR as a draft without an explicit draft request, mark it
   ready when permitted using the GitHub integration or `gh pr ready <url>`.
   Preserve a pre-existing PR's status unless the user explicitly requests a change.
4. Confirm the final state on GitHub with `gh pr view <url> --json isDraft,headRefOid` or the
   equivalent API. Verify the intended head and `isDraft=false` for Ready or `isDraft=true`
   for Draft. If conversion fails, report the URL, observed state and blocker. If the state
   cannot be verified, say so.

After a timeout or ambiguous response, look up the same head and base before retrying. Reuse
the matching PR and verify its state. Never create a duplicate or change an existing draft
based on an uncertain creation result.
