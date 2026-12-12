## Audit the draft

Strip Windows/Unix home paths, `file://` links, user-home env vars, local screenshot/temp/IDE paths. Rewrite to repository-relative paths or generic descriptions ("local broker log").

Run the audit from the skill directory, including the title when available.

```bash
python -B scripts/audit_issue_paths.py --title "<title>" "draft.md"
```

Resolve every finding before publication.

## Authorized publication

1. Confirm required fields complete and path audit passes.
2. Use available GitHub tool/CLI with template labels.
3. Report created issue URL. If publishing unavailable, return ready-to-submit draft.
