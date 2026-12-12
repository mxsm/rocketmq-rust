#!/usr/bin/env python3
"""Validate RocketMQ Rust pull request title and body content."""

from __future__ import annotations

import argparse
import re
import sys
from collections.abc import Iterator
from pathlib import Path


TITLE_RE = re.compile(
    r"^\[ISSUE #(?P<issue>\d+)\](?P<emoji>🐛|📝|✨|🚀|♻️|🧪)(?P<summary>\S(?:.*\S)?)$",
)

TITLE_MARKER_RE = re.compile(
    r"\b(?:task|phase|stage|step|part|milestone)\s*[-_:]?\s*(?:\d+|[ivxlcdm]+)\b",
    re.IGNORECASE,
)


LOCAL_PATH_PATTERNS: list[tuple[str, re.Pattern[str]]] = [
    (
        "windows drive path",
        re.compile(r"(?<![A-Za-z0-9_])(?:[A-Za-z]:[\\/][^\s`'\"<>|]+)"),
    ),
    (
        "windows UNC path",
        re.compile(r"(?<![A-Za-z0-9_])(?:\\\\[^\s\\/:*?\"<>|]+\\[^\s`'\"<>|]+)"),
    ),
    (
        "unix user home path",
        re.compile(r"(?<![A-Za-z0-9_])/(?:Users|home)/[A-Za-z0-9._-]+(?:/[^\s`'\"<>]+)*"),
    ),
    (
        "unix temporary path",
        re.compile(r"(?<![\w./-])/(?:private/|var/)?tmp(?:/[^\s`'\"<>]*)?(?![\w.-])"),
    ),
    (
        "wsl mount path",
        re.compile(r"(?<![A-Za-z0-9_])/mnt/[A-Za-z]/[^\s`'\"<>]+"),
    ),
    (
        "tilde home path",
        re.compile(r"(?<![A-Za-z0-9_])~[\\/][^\s`'\"<>]+"),
    ),
    (
        "file uri",
        re.compile(r"file://[^\s`'\"<>]+", re.IGNORECASE),
    ),
    (
        "home environment variable",
        re.compile(
            r"(?:%USERPROFILE%|%HOMEPATH%|\$HOME|\$\{HOME\}|\$env:USERPROFILE)",
            re.IGNORECASE,
        ),
    ),
]

REQUIRED_HEADINGS = [
    "### Which Issue(s) This PR Fixes(Closes)",
    "### Brief Description",
    "### How Did You Test This Change?",
]

ALLOWED_NON_ASCII = frozenset("🐛📝✨🚀♻️🧪\ufe0f\ufeff")


def find_local_paths(text: str) -> list[str]:
    findings: list[str] = []
    for line_no, line in enumerate(text.splitlines(), start=1):
        for name, pattern in LOCAL_PATH_PATTERNS:
            for match in pattern.finditer(line):
                findings.append(f"line {line_no}: {name}: {match.group(0)}")
    return findings


def find_non_english_text(text: str) -> list[str]:
    findings: list[str] = []
    for line_no, line in enumerate(text.splitlines(), start=1):
        for char in line:
            if ord(char) < 128 or char in ALLOWED_NON_ASCII:
                continue
            findings.append(f"line {line_no}: non-English character: U+{ord(char):04X} {char!r}")
    return findings


def body_lines(body: str) -> Iterator[tuple[str, bool]]:
    """Yield visible lines and whether each can be a template heading or closing reference."""
    fence = ""
    in_comment = False
    for raw in body.splitlines():
        line = raw.expandtabs(4)
        text = line.strip()
        indented = line.startswith("    ")

        if fence:
            # A closing fence must use the same character and be at least as long.
            if not indented and text.startswith(fence) and not text.strip(fence[0]):
                fence = ""
            else:
                yield text, False
            continue

        if not in_comment:
            if indented:
                yield text, False
                continue
            opener = re.match(r"`{3,}|~{3,}", text)
            if opener:
                fence = opener.group()
                continue
            if "<!--" not in line:
                yield text, True
                continue

        # Retain visible prose, but never join fragments across a comment into a Fixes line.
        if in_comment:
            _, end, line = line.partition("-->")
            if not end:
                continue
        line = re.sub(r"<!--.*?-->", " ", line)
        line, start, _ = line.partition("<!--")
        in_comment = bool(start)
        yield line.strip(), False


def validate_sections(body: str, title_issue: str | None) -> list[str]:
    errors: list[str] = []
    headings: list[str] = []
    fixes: list[str] = []
    populated: set[str] = set()
    section = ""

    for line, structural in body_lines(body):
        if structural and re.match(r"^#{1,3}\s", line):
            section = line if line in REQUIRED_HEADINGS else ""
            if section:
                headings.append(section)
            continue

        if section == REQUIRED_HEADINGS[0] and structural:
            match = re.fullmatch(r"-\s+Fixes\s+#(\d+)", line)
            if match:
                fixes.append(match.group(1))
        elif section in REQUIRED_HEADINGS[1:] and re.search(r"[A-Za-z0-9]", line):
            populated.add(section)

    for heading in REQUIRED_HEADINGS:
        if heading not in headings:
            errors.append(f"missing heading: {heading}")
        elif headings.count(heading) > 1:
            errors.append(f"duplicate heading: {heading}")
        elif heading != REQUIRED_HEADINGS[0] and heading not in populated:
            errors.append(f"empty section: {heading}")
    if not errors and headings != REQUIRED_HEADINGS:
        errors.append("required headings are not in template order")

    if not fixes:
        errors.append("issue section must contain a '- Fixes #<number>' line")
    elif title_issue is not None and title_issue not in fixes:
        errors.append(
            f"title issue #{title_issue} does not match body Fixes issue(s): "
            + ", ".join(f"#{issue}" for issue in fixes),
        )
    return errors


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Validate RocketMQ Rust PR title and body content.",
    )
    parser.add_argument("--title", required=True, help="PR title to validate.")
    parser.add_argument("--body", required=True, help="Path to PR body markdown.")
    args = parser.parse_args()

    body = Path(args.body).read_text(encoding="utf-8-sig")
    errors: list[str] = []

    title_match = TITLE_RE.match(args.title)
    if title_match is None:
        errors.append("title must match: [ISSUE #issue_id]<emoji><summary>")
        title_issue = None
    else:
        title_issue = title_match.group("issue")
        summary = title_match.group("summary").strip()
        if not summary:
            errors.append("title summary must not be empty")
        if TITLE_MARKER_RE.search(summary):
            errors.append(
                "title summary must describe the actual change and not use sequencing markers like task 1, stage 1, or phase 1",
            )

    errors.extend(validate_sections(body, title_issue))

    if "#issue_id" in body:
        errors.append("body still contains #issue_id placeholder")

    for finding in find_local_paths(args.title + "\n" + body):
        errors.append(f"local path leak: {finding}")
    for finding in find_non_english_text(args.title + "\n" + body):
        errors.append(f"non-English text: {finding}")

    if errors:
        print("PR content validation failed:", file=sys.stderr)
        for error in errors:
            print(f"  - {error}", file=sys.stderr)
        return 1

    print("OK: PR title and body passed validation")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
