# Copyright 2026 The RocketMQ Rust Authors
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Find compatible dependency updates and offer them as newcomer issues.

Scan uses package metadata/resolution only. Publication is a separate, explicit
operation; it neither modifies dependencies nor opens or closes pull requests.
"""

from __future__ import annotations

import argparse
from collections import defaultdict
from dataclasses import asdict, dataclass
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tomllib
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import Request, urlopen


ROOT = Path(__file__).resolve().parents[1]
ECOSYSTEMS = {"cargo", "npm", "github-actions"}
MAX_NEW_PER_SCOPE = 1
MAX_OPEN_PER_SCOPE = 10
MAX_NEW_PER_RUN = 5
VERSION = re.compile(r"v?(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)")
SHA = re.compile(r"[0-9a-f]{40}")
CRATES_IO = "registry+https://github.com/rust-lang/crates.io-index"
GITHUB_API = "https://api.github.com"
MARKER = re.compile(r"<!-- dependency-update-issue:v1:([0-9a-f]{20}):([0-9a-f]{20}):([0-9a-f]{20}) -->")
TEMPLATE_LABEL = "enhancement✨"


def version(value: str) -> tuple[int, int, int] | None:
    match = VERSION.fullmatch(value)
    return tuple(map(int, match.groups())) if match else None


def compatible_upgrade(current: str, target: str) -> bool:
    old, new = version(current), version(target)
    if old is None or new is None or new <= old:
        return False
    # For 0.y.z, a minor-version change is breaking; for 0.0.z, so is a patch.
    boundary = 1 if old[0] else 2 if old[1] else 3
    return old[:boundary] == new[:boundary]


def identifier(*values: str) -> str:
    return hashlib.sha256("\0".join(values).encode()).hexdigest()[:20]


def print_status(message: str) -> None:
    # Escape only characters that stdout cannot encode (for example, emoji
    # on Windows with CP1252). Keep the issue metadata itself unchanged.
    encoding = sys.stdout.encoding or "utf-8"
    print(message.encode(encoding, errors="backslashreplace").decode(encoding), flush=True)


@dataclass(frozen=True)
class Scope:
    ecosystem: str
    directory: str

    @property
    def key(self) -> str:
        return identifier(self.ecosystem, self.directory)

    @property
    def display(self) -> str:
        return "repository root" if self.directory == "." else self.directory


@dataclass(frozen=True)
class Update:
    ecosystem: str
    directory: str
    dependency: str
    current: str
    target: str
    files: tuple[str, ...]
    packages: tuple[str, ...] = ()
    old_ref: str = ""
    new_ref: str = ""

    @property
    def scope(self) -> Scope:
        return Scope(self.ecosystem, self.directory)

    @property
    def marker(self) -> tuple[str, str, str]:
        return (
            self.scope.key,
            identifier(self.ecosystem, self.directory, self.dependency),
            identifier(self.current, self.target, self.old_ref, self.new_ref),
        )

    @property
    def title(self) -> str:
        return (
            f"[Enhancement✨] Update {self.dependency} from {self.current} to {self.target}"
            f" ({self.ecosystem}: {self.scope.display})"
        )


def read_scopes(root: Path) -> list[Scope]:
    import yaml  # Only the read-only scan job needs PyYAML.

    # Resolve both sides of the containment check, including Windows path aliases.
    root = root.resolve()
    config = yaml.safe_load((root / ".github/dependabot.yml").read_text(encoding="utf-8"))
    scopes = []
    for entry in config["updates"]:
        ecosystem = entry["package-ecosystem"]
        directory = entry["directory"]
        if ecosystem not in ECOSYSTEMS or entry.get("open-pull-requests-limit") != 0:
            raise ValueError(f"Unsupported issue-only Dependabot entry: {ecosystem} {directory}")
        path = (root / directory.lstrip("/")).resolve()
        if not directory.startswith("/") or not path.is_relative_to(root) or not path.is_dir():
            raise ValueError(f"Invalid dependency directory: {directory}")
        scope = Scope(ecosystem, path.relative_to(root).as_posix())
        if ecosystem == "github-actions" and scope.directory != ".":
            raise ValueError("GitHub Actions dependencies must be scanned at the repository root")
        if scope in scopes:
            raise ValueError(f"Duplicate dependency scope: {scope}")
        scopes.append(scope)
    return scopes


def run_command(args: list[str], cwd: Path) -> str:
    result = subprocess.run(
        args, cwd=cwd, capture_output=True, text=True, timeout=300, check=False,
        env={**os.environ, "GIT_TERMINAL_PROMPT": "0"},
    )
    if result.returncode:
        raise RuntimeError(f"{args[0]} exited {result.returncode} in {cwd.name}: {result.stderr[-2000:]}")
    # Cargo sends its dry-run resolution to stderr; metadata/npm/git use stdout.
    return result.stderr if args[:2] == ["cargo", "update"] else result.stdout


def direct_cargo_packages(metadata: dict, lock: dict) -> dict[tuple[str, str], set[str]]:
    """Match workspace declarations to exact locked package versions.

    A name-only check would confuse, for example, a direct rand 0.10 dependency
    with a transitive rand 0.8 in the same lockfile.
    """
    by_name = defaultdict(list)
    for package in lock["package"]:
        by_name[package["name"]].append(package)
    direct = defaultdict(set)
    for package in metadata["packages"]:
        declared = {
            dep["name"] for dep in package["dependencies"] if dep.get("source") == CRATES_IO
        }
        local = next(
            item for item in by_name[package["name"]]
            if item["version"] == package["version"] and not item.get("source")
        )
        for dependency in local.get("dependencies", []):
            name, *qualifiers = dependency.split(" ", 2)
            if name not in declared:
                continue
            matches = [
                item for item in by_name[name]
                if (not qualifiers or item["version"] == qualifiers[0])
                and (len(qualifiers) < 2 or item.get("source") == qualifiers[1].strip("()"))
            ]
            if len(matches) == 1 and matches[0].get("source") == CRATES_IO:
                direct[(name, matches[0]["version"])].add(package["name"])
    return direct


def cargo_updates(root: Path, scope: Scope) -> list[Update]:
    cwd = root / scope.directory
    lock_path = cwd / "Cargo.lock"
    lock = tomllib.loads(lock_path.read_text(encoding="utf-8"))
    metadata = json.loads(run_command(["cargo", "metadata", "--locked", "--no-deps", "--format-version", "1"], cwd))
    direct = direct_cargo_packages(metadata, lock)
    output = run_command([
        "cargo", "update", "--dry-run", "--verbose", "--color", "never",
        "--config", 'resolver.incompatible-rust-versions="fallback"',
    ], cwd)
    updates = []
    for name, current, target, note in re.findall(
        r"^[ \t]*Updating ([\w-]+) v(\S+) -> v(\S+)([^\n]*)", output, re.MULTILINE,
    ):
        if "requires Rust" in note:
            continue
        if (name, current) in direct and compatible_upgrade(current, target):
            updates.append(Update(
                "cargo", scope.directory, name, current, target,
                (lock_path.relative_to(root).as_posix(),), tuple(sorted(direct[(name, current)])),
            ))
    return updates


def npm_updates(root: Path, scope: Scope) -> list[Update]:
    cwd = root / scope.directory
    manifest = json.loads((cwd / "package.json").read_text(encoding="utf-8"))
    lock_path = cwd / "package-lock.json"
    locked = json.loads(lock_path.read_text(encoding="utf-8"))["packages"]
    updates = []
    dependencies = {
        name: requirement
        for group in ("dependencies", "devDependencies", "optionalDependencies")
        for name, requirement in manifest.get(group, {}).items()
    }
    for name, requirement in sorted(dependencies.items()):
        # Only public registry version ranges, not Git URLs, local files, or aliases.
        if not re.fullmatch(r"(?:@[a-z0-9._-]+/)?[a-z0-9][a-z0-9._-]*", name, re.IGNORECASE):
            continue
        if not re.fullmatch(r"[0-9xXvV.*<>=~^| -]+", requirement):
            continue
        current = locked.get(f"node_modules/{name}", {}).get("version", "")
        if not version(current):
            continue
        # 'npm outdated' without node_modules can omit devDependencies. Query
        # every declared range directly, using the checked-in lock as current.
        found = json.loads(run_command(
            ["npm", "view", f"{name}@{requirement}", "version", "--json", "--ignore-scripts"], cwd,
        ))
        versions = [found] if isinstance(found, str) else found
        if not isinstance(versions, list) or not all(isinstance(value, str) for value in versions):
            raise ValueError(f"Unexpected npm version response for {name}")
        targets = [value for value in versions if compatible_upgrade(current, value)]
        if targets:
            updates.append(Update(
                "npm", scope.directory, name, current, max(targets, key=version),
                (lock_path.relative_to(root).as_posix(),),
            ))
    return updates


def action_references(root: Path) -> dict[tuple[str, str], set[str]]:
    import yaml

    references = defaultdict(set)
    for path in sorted((root / ".github/workflows").glob("*.y*ml")):
        workflow = yaml.safe_load(path.read_text(encoding="utf-8"))
        for job in workflow.get("jobs", {}).values():
            for item in [job, *job.get("steps", [])]:
                uses = item.get("uses", "")
                match = re.fullmatch(r"([\w.-]+/[\w.-]+)(?:/[^@\s]+)?@([^@\s]+)", uses, re.ASCII)
                if not match:
                    continue
                repository, ref = match.groups()
                # Floating major/minor tags already track compatible releases;
                # branches and other non-release refs are deliberately ignored.
                if SHA.fullmatch(ref) or version(ref):
                    references[(repository, ref)].add(path.relative_to(root).as_posix())
    return references


def action_tags(output: str) -> dict[str, str]:
    tags, peeled = {}, {}
    for line in output.splitlines():
        sha, ref = line.split("\t", 1)
        tag = ref.removeprefix("refs/tags/").removesuffix("^{}")
        if version(tag) and SHA.fullmatch(sha):
            (peeled if ref.endswith("^{}") else tags)[tag] = sha
    return tags | peeled


def action_updates(root: Path, scope: Scope) -> list[Update]:
    cache = {}
    updates = []
    for (repository, ref), files in sorted(action_references(root).items()):
        if repository not in cache:
            cache[repository] = action_tags(run_command(
                ["git", "ls-remote", "--tags", f"https://github.com/{repository}.git"], root,
            ))
        tags = cache[repository]
        pinned = bool(SHA.fullmatch(ref))
        current_tags = [tag for tag, sha in tags.items() if sha == ref] if pinned else [ref] if ref in tags else []
        if not current_tags:
            continue  # Never guess which release an unrecognized commit/branch represents.
        current = max(current_tags, key=version)
        targets = [
            tag for tag in tags
            if compatible_upgrade(current, tag) and tag.startswith("v") == current.startswith("v")
        ]
        if not targets:
            continue
        target = max(targets, key=version)
        new_ref = tags[target] if pinned else target
        if new_ref != ref:
            updates.append(Update(
                "github-actions", scope.directory, repository, current, target,
                tuple(sorted(files)), old_ref=ref, new_ref=new_ref,
            ))
    return updates


def discover(root: Path) -> list[Update]:
    scanners = {"cargo": cargo_updates, "npm": npm_updates, "github-actions": action_updates}
    updates = []
    for scope in read_scopes(root):
        candidates = scanners[scope.ecosystem](root, scope)
        print_status(f"{scope.ecosystem}: {scope.display}: {len(candidates)} compatible updates")
        updates.extend(candidates)
    return updates


def issue_body(update: Update) -> str:
    files = ", ".join(f"`{path}`" for path in update.files)
    prefix = "" if update.directory == "." else f"cd {update.directory}\n"
    if update.ecosystem == "cargo":
        steps = (
            f"Generate the targeted lockfile change from the owning workspace:\n"
            f"```bash\n{prefix}cargo update -p {update.dependency}@{update.current} --precise {update.target}\n```\n"
            f"Keep the existing Cargo.toml requirements and feature flags. Check the affected packages:\n"
            f"```bash\n{prefix}cargo check --locked {' '.join('-p ' + package for package in update.packages)}\n```"
        )
        upstream = f"https://crates.io/crates/{update.dependency}/{update.target}"
    elif update.ecosystem == "npm":
        steps = (
            f"Update only the named dependency in the existing version range:\n"
            f"```bash\n{prefix}npm update {update.dependency} --package-lock-only --ignore-scripts\n"
            f"npm ci\nnpm run lint\nnpm run test -- --run\nnpm run build\n```\n"
            "Check that the lockfile resolves the requested version (or a newer compatible release)."
        )
        upstream = f"https://www.npmjs.com/package/{update.dependency}/v/{update.target}"
    else:
        steps = (
            f"In the listed workflow files, replace references to `{update.dependency}@{update.old_ref}` "
            f"with `{update.dependency}@{update.new_ref}`. Preserve any sub-action path and "
            f"update the corresponding release comment to `{update.target}` if present. "
            "Keep SHA-pinned references pinned to commits rather than mutable tags, and preserve workflow permissions.\n"
            "Validate the edited workflows with actionlint and the affected CI checks."
        )
        upstream = f"https://github.com/{update.dependency}/releases/tag/{update.target}"
    return f"""### Current Behavior

`{update.dependency}` currently uses `{update.current}`. A newer stable, compatible version
`{update.target}` was found by the daily dependency scan.

### Proposed Enhancement

- [ ] Review the [upstream release]({upstream}) and confirm this task is still needed.
- [ ] Update {files} using the instructions below.
- [ ] Review the generated diff and keep unrelated dependencies, features and behavior unchanged.
- [ ] Run the relevant validation commands and include the results in a pull request that closes this issue.

{steps}

If this update requires unexpected source changes or a breaking migration, discuss it with a
maintainer before expanding the task.

### Benefits

Keep the project's dependencies current through a small, reviewable contribution.

### Additional Context

- Ecosystem: `{update.ecosystem}`
- Scope: `{update.scope.display}`
- This is an automated routine version-update suggestion, not a security advisory.

<!-- dependency-update-issue:v1:{':'.join(update.marker)} -->
"""


def select_updates(updates: list[Update], open_items: list[dict], closed_items: list[dict]) -> list[Update]:
    open_dependencies, seen_transitions, open_titles, dependabot_names = set(), set(), set(), set()
    open_counts = defaultdict(int)
    for item in open_items:
        if "pull_request" in item:
            if item.get("user", {}).get("login") == "dependabot[bot]":
                match = re.match(r"^(?:Bump|Update) (\S+?)(?: requirement)? from ", item["title"], re.IGNORECASE)
                if match:
                    dependabot_names.add(match.group(1).casefold())
            continue
        open_titles.add(item["title"].casefold())
        if match := MARKER.search(item.get("body") or ""):
            scope, dependency, transition = match.groups()
            open_counts[scope] += 1
            open_dependencies.add(dependency)
            seen_transitions.add((scope, dependency, transition))
    for item in closed_items:
        if "pull_request" not in item and (match := MARKER.search(item.get("body") or "")):
            seen_transitions.add(match.groups())

    selected, new_counts = [], defaultdict(int)
    for update in updates:
        scope, dependency, _ = update.marker
        if (
            dependency in open_dependencies or update.marker in seen_transitions
            or update.title.casefold() in open_titles or update.dependency.casefold() in dependabot_names
            or open_counts[scope] >= MAX_OPEN_PER_SCOPE or new_counts[scope] >= MAX_NEW_PER_SCOPE
        ):
            continue
        selected.append(update)
        open_dependencies.add(dependency)
        open_counts[scope] += 1
        new_counts[scope] += 1
        if len(selected) >= MAX_NEW_PER_RUN:
            break
    return selected


def issue_labels(update: Update, available: set[str]) -> list[str]:
    required = {TEMPLATE_LABEL, "good first issue"}
    if missing := required - available:
        raise ValueError(f"Required newcomer labels are missing: {', '.join(sorted(missing))}")
    ecosystem_label = {"cargo": "rust", "npm": "javascript", "github-actions": "github_actions"}
    preferred = [
        TEMPLATE_LABEL, "good first issue", "help wanted", "Difficulty level/Easy",
        "dependencies", ecosystem_label[update.ecosystem],
    ]
    return [label for label in preferred if label in available]


class GitHub:
    """Publish with the repository owner's dedicated PAT, with no PR write calls."""

    def __init__(self, repository: str, token: str):
        if not re.fullmatch(r"[\w.-]+/[\w.-]+", repository, re.ASCII) or not token:
            raise ValueError("A repository and GH_TOKEN are required for publication")
        self.repo_url = f"{GITHUB_API}/repos/{repository}"
        self.owner = repository.split("/", 1)[0]
        self.token = token

    def request(self, endpoint: str, payload: dict | None = None):
        with self._open(f"{self.repo_url}/{endpoint}", payload) as response:
            return json.load(response)

    def authenticated_issue_creator(self) -> str:
        with self._open(f"{GITHUB_API}/user") as response:
            user = json.load(response)
        login = user.get("login") if isinstance(user, dict) else None
        if not isinstance(login, str) or login.casefold() != self.owner.casefold():
            raise ValueError("DEPENDENCY_ISSUE_TOKEN must authenticate as the repository owner")
        return login

    def _open(self, url: str, payload: dict | None = None):
        if not url.startswith(f"{GITHUB_API}/"):
            raise ValueError("Expected an HTTPS URL on api.github.com")
        request = Request(
            url,
            data=json.dumps(payload).encode("utf-8") if payload is not None else None,
            headers={
                "Authorization": f"Bearer {self.token}",
                "Accept": "application/vnd.github+json",
                "Content-Type": "application/json",
                "X-GitHub-Api-Version": "2022-11-28",
                "User-Agent": "rocketmq-rust-dependency-issues",
            },
        )
        try:
            return urlopen(request, timeout=30)
        except HTTPError as error:
            raise RuntimeError(f"GitHub {request.get_method()} {request.selector}: HTTP {error.code}") from None

    def list(self, endpoint: str, **query) -> list[dict]:
        records = []
        url = f"{self.repo_url}/{endpoint}?{urlencode({**query, 'per_page': 100})}"
        while True:
            with self._open(url) as response:
                batch = json.load(response)
                next_link = re.search(r'<([^>]+)>\s*;\s*rel="next"', response.headers.get("Link", ""))
            if not isinstance(batch, list):
                raise ValueError(f"Unexpected GitHub list response for {endpoint}")
            records.extend(batch)
            if next_link is None:
                return records
            # A numbered next page can also require an opaque cursor.
            url = next_link[1]


def publish(updates: list[Update], github: GitHub) -> None:
    creator = github.authenticated_issue_creator()
    if not updates:
        print("No compatible updates found.")
        return
    open_items = github.list("issues", state="open")
    # Remember dismissed/completed tasks from both the original workflow bot
    # and the repository owner, including issues closed before the token migration.
    closed_items = github.list("issues", state="closed", creator="github-actions[bot]")
    closed_items.extend(github.list("issues", state="closed", creator=creator))
    selected = select_updates(updates, open_items, closed_items)
    if not selected:
        print("No new issues to publish (existing issues/PRs or issue limits).")
        return
    labels = {item["name"] for item in github.list("labels")}
    for update in selected:
        issue = github.request("issues", {
            "title": update.title, "body": issue_body(update), "labels": issue_labels(update, labels),
        })
        print_status(f"Created #{issue['number']}: {update.title}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    scan = commands.add_parser("scan", help="Preview candidates without creating issues")
    scan.add_argument("--output", type=Path, help="Write candidate JSON for the publish job")
    create = commands.add_parser("publish", help="Create deduplicated issues from a completed scan")
    create.add_argument("--input", type=Path, required=True)
    args = parser.parse_args()
    if args.command == "scan":
        updates = discover(ROOT)
        for update in updates:
            print_status(update.title)
        if args.output:
            args.output.write_text(json.dumps([asdict(update) for update in updates], indent=2), encoding="utf-8")
    else:
        updates = [Update(**record) for record in json.loads(args.input.read_text(encoding="utf-8"))]
        publish(updates, GitHub(os.environ["GITHUB_REPOSITORY"], os.environ["GH_TOKEN"]))


if __name__ == "__main__":
    main()
