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

from contextlib import redirect_stdout
from io import BytesIO, TextIOWrapper
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

from scripts import dependency_update_issues as bot


def candidate(name="example", current="1.2.0", target="1.3.0", directory=".", ecosystem="cargo"):
    lock = "Cargo.lock" if directory == "." else f"{directory}/Cargo.lock"
    return bot.Update(ecosystem, directory, name, current, target, (lock,), ("example-crate",))


def issue(update):
    return {"title": update.title, "body": bot.issue_body(update)}


def github_page(items, link):
    response = BytesIO(json.dumps(items).encode())
    response.headers = {"Link": link}
    return response


class DependencyScanTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)

    def write(self, name, content):
        path = self.root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content, encoding="utf-8")
        return path

    def test_compatible_stable_versions_only(self):
        for old, new in [("1.9.0", "1.10.0"), ("0.4.9", "0.4.10"), ("v7.0.0", "v7.1.0")]:
            self.assertTrue(bot.compatible_upgrade(old, new))
        for old, new in [
            ("1.0.0", "2.0.0"), ("0.4.0", "0.5.0"), ("0.0.1", "0.0.2"),
            ("1.0.0", "1.1.0-rc.1"), ("1.0.0", "1.0.0"), ("1.9.0", "1.8.0"),
        ]:
            self.assertFalse(bot.compatible_upgrade(old, new))

    def test_scans_same_scopes_as_dependabot_and_rejects_active_version_prs(self):
        config = self.write(".github/dependabot.yml", """
version: 2
updates:
  - package-ecosystem: cargo
    directory: /
    open-pull-requests-limit: 0
  - package-ecosystem: npm
    directory: /ui
    open-pull-requests-limit: 0
""")
        (self.root / "ui").mkdir()
        expected = [bot.Scope("cargo", "."), bot.Scope("npm", "ui")]
        for root in (self.root, self.root / "ui" / ".."):
            with self.subTest(root=root):
                self.assertEqual(bot.read_scopes(root), expected)
        config.write_text(config.read_text().replace("limit: 0", "limit: 10"), encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "Unsupported issue-only Dependabot entry"):
            bot.read_scopes(self.root)

    def test_scopes_reject_directories_outside_resolved_root(self):
        self.write(".github/dependabot.yml", """
version: 2
updates:
  - package-ecosystem: cargo
    directory: /..
    open-pull-requests-limit: 0
""")
        (self.root / "ui").mkdir()
        with self.assertRaisesRegex(ValueError, "Invalid dependency directory"):
            bot.read_scopes(self.root / "ui" / "..")

    def test_scan_logs_titles_with_stdout_encoding(self):
        update = candidate()
        for encoding, expected_title in (
            ("utf-8", update.title), ("cp1252", update.title.replace("✨", r"\u2728")),
        ):
            with self.subTest(encoding=encoding):
                with TextIOWrapper(BytesIO(), encoding=encoding, errors="strict", newline="\n") as output:
                    with (
                        patch.object(bot, "discover", return_value=[update]),
                        patch("sys.argv", ["dependency_update_issues.py", "scan"]),
                        redirect_stdout(output),
                    ):
                        bot.main()
                    output.flush()
                    self.assertEqual(output.buffer.getvalue().decode(encoding), expected_title + "\n")

    def test_cargo_updates_only_direct_locked_versions(self):
        lock = self.write("Cargo.lock", f"""
version = 4
[[package]]
name = "example-crate"
version = "0.1.0"
dependencies = ["widget 2.0.0", "unsteady", "preview"]
[[package]]
name = "widget"
version = "1.0.0"
source = "{bot.CRATES_IO}"
[[package]]
name = "widget"
version = "2.0.0"
source = "{bot.CRATES_IO}"
[[package]]
name = "unsteady"
version = "0.4.0"
source = "{bot.CRATES_IO}"
[[package]]
name = "preview"
version = "1.0.0"
source = "{bot.CRATES_IO}"
""")
        before = lock.read_bytes()
        metadata = {"packages": [{
            "name": "example-crate", "version": "0.1.0",
            "dependencies": [
                {"name": name, "source": bot.CRATES_IO} for name in ("widget", "unsteady", "preview")
            ],
        }]}
        resolution = """
    Updating widget v1.0.0 -> v1.1.0
    Updating widget v2.0.0 -> v2.1.0
    Updating widget v2.0.0 -> v2.2.0 (requires Rust 1.96)
    Updating unsteady v0.4.0 -> v0.5.0
    Updating preview v1.0.0 -> v1.1.0-beta.2
    Updating another-transitive v1.0.0 -> v1.0.1
warning: not updating lockfile due to dry run
"""
        with patch.object(bot, "run_command", side_effect=[json.dumps(metadata), resolution]) as run:
            updates = bot.cargo_updates(self.root, bot.Scope("cargo", "."))
        self.assertEqual(updates, [candidate("widget", "2.0.0", "2.1.0")])
        self.assertIn("--dry-run", run.call_args_list[1].args[0])
        self.assertEqual(lock.read_bytes(), before)

    def test_npm_uses_lockfile_and_includes_dev_dependencies_without_install(self):
        self.write("ui/package.json", json.dumps({
            "dependencies": {"widget": "^1.2.0", "local": "file:../local", "alias": "npm:foo@1.0.0"},
            "devDependencies": {"@owner/tool": "^0.4.0"},
        }))
        lock = self.write("ui/package-lock.json", json.dumps({"packages": {
            "node_modules/widget": {"version": "1.2.0"},
            "node_modules/@owner/tool": {"version": "0.4.0"},
            "node_modules/local": {"version": "1.0.0"},
        }}))
        before = lock.read_bytes()
        responses = {
            "@owner/tool@^0.4.0": ["0.4.2", "0.4.10", "0.5.0", "0.4.11-rc.1"],
            "widget@^1.2.0": ["1.2.0", "1.9.0", "1.10.0", "2.0.0"],
        }
        with patch.object(bot, "run_command", side_effect=lambda args, cwd: json.dumps(responses[args[2]])) as run:
            updates = bot.npm_updates(self.root, bot.Scope("npm", "ui"))
        self.assertEqual([(u.dependency, u.target) for u in updates], [
            ("@owner/tool", "0.4.10"), ("widget", "1.10.0"),
        ])
        self.assertTrue(all(u.files == ("ui/package-lock.json",) for u in updates))
        self.assertEqual(run.call_count, 2)
        self.assertTrue(all(call.args[0][:2] == ["npm", "view"] for call in run.call_args_list))
        self.assertEqual(lock.read_bytes(), before)

    def test_actions_group_references_and_preserve_sha_pins(self):
        old, target, annotated = "a" * 40, "b" * 40, "c" * 40
        self.write(".github/workflows/first.yml", f"""
jobs:
  build:
    steps:
      - uses: 'owner/action/subpath@{old}'
      - uses: owner/action@v1
      - uses: ./local
      - uses: owner/other@some-branch
""")
        self.write(".github/workflows/second.yaml", f"""
jobs:
  called:
    uses: owner/action/.github/workflows/reusable.yml@{old}
  test:
    steps:
      - uses: owner/action@v1.0.0
""")
        tags = "\n".join([
            f"{old}\trefs/tags/v1.0.0",
            f"{annotated}\trefs/tags/v1.1.0",
            f"{target}\trefs/tags/v1.1.0^{{}}",
            f"{'d' * 40}\trefs/tags/v2.0.0",
            f"{'e' * 40}\trefs/tags/v1.2.0-beta.1",
        ])
        with patch.object(bot, "run_command", return_value=tags) as run:
            updates = bot.action_updates(self.root, bot.Scope("github-actions", "."))
        self.assertEqual(run.call_count, 1)
        self.assertEqual(len(updates), 2)
        pinned = next(u for u in updates if u.old_ref == old)
        self.assertEqual(pinned.new_ref, target)
        self.assertEqual(pinned.target, "v1.1.0")
        self.assertEqual(pinned.files, (".github/workflows/first.yml", ".github/workflows/second.yaml"))
        tagged = next(u for u in updates if u.old_ref == "v1.0.0")
        self.assertEqual(tagged.new_ref, "v1.1.0")
        self.assertEqual(tagged.files, (".github/workflows/second.yaml",))

    def test_actions_do_not_guess_unrecognized_sha_or_non_release_ref(self):
        self.write(".github/workflows/first.yml", f"""
jobs:
  build:
    steps:
      - uses: owner/action@{'a' * 40}
      - uses: owner/action@v3
      - uses: owner/action@2.0.0
""")
        with patch.object(bot, "run_command", return_value=f"{'b' * 40}\trefs/tags/v3.1.0"):
            self.assertEqual(bot.action_updates(self.root, bot.Scope("github-actions", ".")), [])


class IssuePublicationTests(unittest.TestCase):
    def test_deduplicates_open_tasks_and_dismissed_versions_and_existing_prs(self):
        opened = candidate("open")
        dismissed = candidate("dismissed")
        manually_created = candidate("manual")
        existing_pr = {
            "title": "Update existing requirement from 1.0 to 1.1 in /",
            "user": {"login": "dependabot[bot]"}, "pull_request": {},
        }
        new = candidate("new")
        updates = [
            candidate("open", target="1.4.0"), dismissed, manually_created, candidate("existing"), new,
        ]
        self.assertEqual(bot.select_updates(updates, [
            issue(opened), {"title": manually_created.title, "body": ""}, existing_pr,
        ], [issue(dismissed)]), [new])
        # A later release should still be eligible after a contributor closes/dismisses a task.
        later = candidate("dismissed", target="1.4.0")
        self.assertEqual(bot.select_updates([later], [], [issue(dismissed)]), [later])

    def test_scopes_have_independent_open_and_daily_limits(self):
        full = [issue(candidate(f"existing-{i}")) for i in range(bot.MAX_OPEN_PER_SCOPE)]
        other = candidate("example", directory="standalone")
        self.assertEqual(bot.select_updates([
            candidate("root"), other, candidate("another", directory="standalone"),
        ], full, []), [other])
        updates = [candidate("example", directory=f"workspace-{i}") for i in range(7)]
        self.assertEqual(bot.select_updates(updates, [], []), updates[:bot.MAX_NEW_PER_RUN])

    def test_publish_creates_only_new_issues_with_existing_labels(self):
        update = candidate()
        github = Mock()
        github.authenticated_issue_creator.return_value = "mxsm"
        opened = []
        available_labels = [
            {"name": "enhancement✨"}, {"name": "good first issue"}, {"name": "rust"},
            {"name": "unrelated"},
        ]
        github.list.side_effect = lambda endpoint, **query: (
            available_labels if endpoint == "labels" else opened if query["state"] == "open" else []
        )

        def create(endpoint, payload):
            self.assertEqual(endpoint, "issues")
            self.assertEqual(payload["title"], update.title)
            self.assertEqual(payload["labels"], ["enhancement✨", "good first issue", "rust"])
            self.assertIn("cargo update -p example@1.2.0 --precise 1.3.0", payload["body"])
            self.assertIn("cargo check --locked -p example-crate", payload["body"])
            self.assertIn("Cargo.lock", payload["body"])
            self.assertIn("- [ ]", payload["body"])
            opened.append(payload)
            return {"number": 123}

        github.request.side_effect = create
        with TextIOWrapper(BytesIO(), encoding="cp1252", errors="strict", newline="\n") as output:
            with redirect_stdout(output):
                bot.publish([update], github)
                bot.publish([update], github)
            output.flush()
            escaped_title = update.title.replace("✨", r"\u2728")
            self.assertIn(f"Created #123: {escaped_title}", output.buffer.getvalue().decode("cp1252"))
        github.request.assert_called_once()
        github.list.assert_any_call("issues", state="closed", creator="github-actions[bot]")
        github.list.assert_any_call("issues", state="closed", creator="mxsm")

    def test_publish_remembers_closed_updates_from_both_creators(self):
        legacy = candidate("legacy")
        owned = candidate("owned")
        later = candidate("owned", target="1.4.0")
        github = Mock()
        github.authenticated_issue_creator.return_value = "mxsm"

        def list_items(endpoint, **query):
            if endpoint == "labels":
                return [{"name": "enhancement✨"}, {"name": "good first issue"}]
            if query["state"] == "open":
                return []
            return {"github-actions[bot]": [issue(legacy)], "mxsm": [issue(owned)]}[query["creator"]]

        github.list.side_effect = list_items
        github.request.return_value = {"number": 123}
        bot.publish([legacy, owned, later], github)
        github.request.assert_called_once_with("issues", {
            "title": later.title, "body": bot.issue_body(later), "labels": ["enhancement✨", "good first issue"],
        })

    def test_owner_identity_is_verified_with_the_authenticated_user_endpoint(self):
        github = bot.GitHub("mxsm/rocketmq-rust", "mock-token")
        with patch.object(bot, "urlopen", return_value=BytesIO(b'{"login":"Mxsm"}')) as urlopen:
            self.assertEqual(github.authenticated_issue_creator(), "Mxsm")
        urlopen.assert_called_once()
        request = urlopen.call_args.args[0]
        self.assertEqual(request.full_url, "https://api.github.com/user")
        self.assertEqual(request.get_method(), "GET")
        self.assertEqual(request.get_header("Authorization"), "Bearer mock-token")

    def test_non_owner_or_invalid_identity_prevents_publication(self):
        for user in ({"login": "another-user"}, {"login": "github-actions[bot]"}, {}, []):
            with self.subTest(user=user):
                github = bot.GitHub("mxsm/rocketmq-rust", "mock-token")
                with patch.object(bot, "urlopen", return_value=BytesIO(json.dumps(user).encode())) as urlopen:
                    with self.assertRaisesRegex(ValueError, "must authenticate as the repository owner"):
                        bot.publish([candidate()], github)
                urlopen.assert_called_once()
                self.assertEqual(urlopen.call_args.args[0].full_url, "https://api.github.com/user")
                self.assertEqual(urlopen.call_args.args[0].get_method(), "GET")

    def test_missing_token_prevents_publication(self):
        with self.assertRaisesRegex(ValueError, "GH_TOKEN are required"):
            bot.GitHub("mxsm/rocketmq-rust", "")

    def test_missing_newcomer_label_prevents_publication(self):
        github = Mock()
        github.authenticated_issue_creator.return_value = "mxsm"
        github.list.side_effect = lambda endpoint, **query: [{"name": "enhancement✨"}] if endpoint == "labels" else []
        with self.assertRaisesRegex(ValueError, "good first issue"):
            bot.publish([candidate()], github)
        github.request.assert_not_called()

    def test_pagination_preserves_closed_issue_history(self):
        github = bot.GitHub("owner/repo", "mock-token")
        filters = "state=closed&creator=github-actions%5Bbot%5D&per_page=100"
        first_url = f"https://api.github.com/repos/owner/repo/issues?{filters}"
        next_url = f"https://api.github.com/repositories/123/issues?{filters}&page=2&after=opaque%2Bcursor%3D"
        closed = candidate("closed-on-next-page")
        last_page = [{"number": i} for i in range(99)] + [issue(closed)]
        pages = [
            github_page([{"number": 100}], f'<{first_url}>; rel="first", <{next_url}>; rel="next"'),
            github_page(last_page, f'<{first_url}>; rel="prev"'),
        ]
        with patch.object(bot, "urlopen", side_effect=pages) as urlopen:
            records = github.list("issues", state="closed", creator="github-actions[bot]")
        self.assertEqual([call.args[0].full_url for call in urlopen.call_args_list], [first_url, next_url])
        self.assertEqual(records, [{"number": 100}, *last_page])
        self.assertEqual(bot.select_updates([closed], [], records), [])

    def test_pagination_rejects_next_links_outside_the_github_api(self):
        github = bot.GitHub("owner/repo", "mock-token")
        page = github_page([], '<https://example.com/issues?after=cursor>; rel="next"')
        with patch.object(bot, "urlopen", return_value=page) as urlopen:
            with self.assertRaises(ValueError):
                github.list("issues", state="open")
        urlopen.assert_called_once()


if __name__ == "__main__":
    unittest.main()
