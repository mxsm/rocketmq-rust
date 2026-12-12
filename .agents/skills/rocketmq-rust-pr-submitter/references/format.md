# RocketMQ Rust PR format

## Title and commit message

Identify the numeric primary issue from the user, relevant branch (`issue-7544` or `fix-7544`),
commit messages, then a prepared `- Fixes #7544` line. Check the actual change when the sources
disagree. Resolve ambiguity before committing, pushing, or publishing. Ask for the number if needed.

Use one English line in the form `[ISSUE #<number>]<emoji><summary>` for both PR titles and
commit messages, for example `[ISSUE #123]🐛Fix message loss during broker shutdown`.

- Place the emoji directly after `]` and the summary directly after the emoji.
- Prefer the linked issue's summary when it describes the actual change. Strip template prefixes
  such as `[Doc📝]` and carry the matching emoji once. Otherwise select by change type below.
- Describe the change with a short, action-oriented summary. Omit branch names, conventional-commit
  prefixes and sequencing markers such as `task 1`, `stage 1`, `phase 1`, `step 3`, or `part 4`.
- For a title-only request return just the requested candidate titles. For a commit-message request
  return just the message. If unclear, use ✨ and note the assumption when the output allows it.

| Change | Emoji |
| --- | --- |
| Bug fix | 🐛 |
| Documentation | 📝 |
| Enhancement, CI, or runtime audit | ✨ |
| New feature | 🚀 |
| Refactor | ♻️ |
| Tests | 🧪 |

## PR body

Read `.github/PULL_REQUEST_TEMPLATE.md` from the checkout. Keep its exact headings in order,
each on its own line once. Remove HTML comments and replace every placeholder. Headings and
`Fixes` lines inside comments or code blocks do not count. Use the current sections as follows.

| Heading | Content |
| --- | --- |
| `### Which Issue(s) This PR Fixes(Closes)` | Include `- Fixes #123` for the title issue. Add separate lines only for other issues actually resolved. |
| `### Brief Description` | Explain the affected modules, behavior, and motivation. |
| `### How Did You Test This Change?` | Record actual commands and results or state `Validation not run.` when applicable. |

Use English and repository-relative paths. Replace local paths with useful descriptions such as
"the broker log". Redact sensitive output even in code blocks. For a full local draft, return the
title and body separately. If the template changes, follow the checked-out version and flag any
mismatch with the publishing validator.
