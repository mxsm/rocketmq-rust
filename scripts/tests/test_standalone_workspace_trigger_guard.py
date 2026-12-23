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

from __future__ import annotations

import io
import json
import os
import subprocess
import sys
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest import mock


ROOT = Path(__file__).resolve().parents[2]
SCRIPTS = ROOT / "scripts"
sys.path.insert(0, str(SCRIPTS))

import standalone_workspace_trigger_guard as guard  # noqa: E402


class StandaloneWorkspaceTriggerGuardTests(unittest.TestCase):
    def metadata(self, repository: Path) -> dict[str, object]:
        workspace = repository / "standalone"
        return {
            "workspace_root": str(workspace),
            "packages": [
                {
                    "id": "standalone",
                    "name": "standalone",
                    "manifest_path": str(workspace / "Cargo.toml"),
                    "source": None,
                },
                {
                    "id": "standalone-helper",
                    "name": "standalone-helper",
                    "manifest_path": str(workspace / "crates/helper/Cargo.toml"),
                    "source": None,
                },
                {
                    "id": "client",
                    "name": "rocketmq-client-rust",
                    "manifest_path": str(repository / "rocketmq-client/Cargo.toml"),
                    "source": None,
                },
                {
                    "id": "auth",
                    "name": "rocketmq-auth",
                    "manifest_path": str(repository / "rocketmq-auth/Cargo.toml"),
                    "source": None,
                },
                {
                    "id": "registry",
                    "name": "serde",
                    "manifest_path": str(repository / "registry/serde/Cargo.toml"),
                    "source": "registry+https://github.com/rust-lang/crates.io-index",
                },
                {
                    "id": "outside",
                    "name": "outside-repository",
                    "manifest_path": str(repository.parent / "outside/Cargo.toml"),
                    "source": None,
                },
            ],
        }

    def test_repository_path_dependencies_exclude_workspace_registry_and_outside_packages(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as temporary_directory:
            repository = Path(temporary_directory) / "repository"

            roots = guard.repository_path_dependency_roots(
                self.metadata(repository),
                repository,
            )

        self.assertEqual({"rocketmq-auth", "rocketmq-client"}, roots)

    def test_missing_triggers_are_reported_for_each_required_event(self) -> None:
        with tempfile.TemporaryDirectory() as temporary_directory:
            repository = Path(temporary_directory) / "repository"
            workflow = """
on:
  push:
    paths:
      - "standalone/**"
      - "rocketmq-client/**"
      - "rocketmq-auth/**"
  pull_request:
    paths:
      - "standalone/**"
      - "rocketmq-client/**"
"""

            missing = guard.missing_workflow_triggers(
                self.metadata(repository),
                workflow,
                repository,
            )

        self.assertEqual(set(), missing["push"])
        self.assertEqual({"rocketmq-auth"}, missing["pull_request"])

    def test_parent_directory_trigger_covers_nested_path_dependency(self) -> None:
        with tempfile.TemporaryDirectory() as temporary_directory:
            repository = Path(temporary_directory) / "repository"
            metadata = self.metadata(repository)
            metadata["packages"].append(
                {
                    "id": "admin",
                    "name": "rocketmq-admin-core",
                    "manifest_path": str(
                        repository
                        / "rocketmq-tools/rocketmq-admin/rocketmq-admin-core/Cargo.toml"
                    ),
                    "source": None,
                }
            )
            workflow = """
on:
  push:
    paths:
      - "rocketmq-auth/**"
      - "rocketmq-client/**"
      - "rocketmq-tools/rocketmq-admin/**"
  pull_request:
    paths:
      - "rocketmq-auth/**"
      - "rocketmq-client/**"
      - "rocketmq-tools/rocketmq-admin/**"
"""

            missing = guard.missing_workflow_triggers(
                metadata,
                workflow,
                repository,
            )

        self.assertEqual({"push": set(), "pull_request": set()}, missing)

    def test_missing_event_path_section_fails_closed(self) -> None:
        with tempfile.TemporaryDirectory() as temporary_directory:
            repository = Path(temporary_directory) / "repository"
            workflow = """
on:
  push:
    paths:
      - "rocketmq-auth/**"
      - "rocketmq-client/**"
  pull_request:
    branches: ["main"]
"""

            missing = guard.missing_workflow_triggers(
                self.metadata(repository),
                workflow,
                repository,
            )

        self.assertEqual(set(), missing["push"])
        self.assertEqual(
            {"rocketmq-auth", "rocketmq-client"},
            missing["pull_request"],
        )


class AdminLockTests(unittest.TestCase):
    def setUp(self) -> None:
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.repository = Path(temporary.name).resolve() / "admin 锁 files"
        self.roots = {
            self.repository / relative
            for relative in (
                "rocketmq-ai/rocketmq-mcp",
                "rocketmq-ai/rocketmq-mcp-control",
                "rocketmq-ai/rocketmq-mcp-query",
                "rocketmq-ai/rocketmq-sre",
                "rocketmq-dashboard/rocketmq-dashboard-gpui",
                "rocketmq-dashboard/rocketmq-dashboard-tauri/src-tauri",
                "rocketmq-dashboard/rocketmq-dashboard-web/backend",
                "rocketmq-example",
            )
        }
        for root in self.roots:
            root.mkdir(parents=True)
            (root / "Cargo.toml").touch()
            (root / "Cargo.lock").write_bytes(b"locked")
        self.args = ["--repo-root", str(self.repository)]

    def test_full_locked_metadata_for_each_independent_root(self) -> None:
        cargo = str(self.repository / "tool chain" / "cargo")
        for offline in ([], ["--offline"]):
            visited = []

            def metadata(command, *, cwd, **kwargs):
                visited.append(cwd)
                self.assertEqual(
                    [
                        cargo, "metadata", "--manifest-path", str(cwd / "Cargo.toml"),
                        "--locked", "--format-version", "1", *offline,
                    ],
                    command,
                )
                self.assertEqual(kwargs["encoding"], "utf-8")
                data = {"workspace_root": str(cwd), "resolve": {"nodes": [{}]}}
                return subprocess.CompletedProcess(command, 0, json.dumps(data), "")

            output = io.StringIO()
            with (
                self.subTest(offline=offline),
                mock.patch.dict(os.environ, CARGO=cargo),
                mock.patch.object(guard.subprocess, "run", side_effect=metadata),
                redirect_stdout(output),
            ):
                self.assertEqual(0, guard.main([*self.args, "--admin-locks", *offline]))
                self.assertCountEqual(self.roots, visited)
                self.assertIn("workspaces=8", output.getvalue())

    def test_all_failures_keep_the_project_and_cargo_reason(self) -> None:
        (self.repository / "rocketmq-example/Cargo.toml").unlink()

        def metadata(command, *, cwd, **kwargs):
            if cwd.name == "rocketmq-mcp-query":
                raise FileNotFoundError("cargo unavailable")
            if cwd.name == "rocketmq-sre":
                return subprocess.CompletedProcess(command, 101, "", "stale lock")
            actual = self.repository if cwd.name == "backend" else cwd
            graph = None if cwd.name == "src-tauri" else {"nodes": [{}]}
            data = {"workspace_root": str(actual), "resolve": graph}
            return subprocess.CompletedProcess(command, 0, json.dumps(data), "")

        output = io.StringIO()
        with mock.patch.object(guard.subprocess, "run", side_effect=metadata), redirect_stdout(output):
            self.assertEqual(1, guard.main([*self.args, "--admin-locks"]))
        text = output.getvalue()
        self.assertIn("workspace=rocketmq-example", text)
        self.assertIn("workspace=rocketmq-dashboard-web-backend", text)
        self.assertRegex(text, r"workspace=rocketmq-sre .*stale lock")
        self.assertRegex(text, r"workspace=rocketmq-mcp-query .*cargo unavailable")
        self.assertIn("workspace=rocketmq-dashboard-tauri", text)
        self.assertIn("failures=5", text)
        for root in self.roots:
            self.assertEqual(b"locked", (root / "Cargo.lock").read_bytes())

    def test_offline_alone_never_falls_back_to_online_checks(self) -> None:
        with redirect_stderr(io.StringIO()), self.assertRaises(SystemExit) as caught:
            guard.parse_args(["--offline"])
        self.assertEqual(2, caught.exception.code)

    def test_default_mode_keeps_the_four_workflow_checks(self) -> None:
        self.assertEqual(len(guard.WORKSPACES), 4)
        with mock.patch.object(guard, "run_guard", return_value=1) as run:
            self.assertEqual(1, guard.main(self.args))
        run.assert_called_once_with(self.repository)


if __name__ == "__main__":
    unittest.main()
