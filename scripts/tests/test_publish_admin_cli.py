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

import os
from pathlib import Path
import subprocess
import sys
import tarfile
import tempfile
import unittest


PACKAGER = Path(__file__).resolve().parents[1] / "package_admin_cli.py"


class AdminCliArchiveTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        for name in ("LICENSE-APACHE", "NOTICE"):
            (self.root / name).write_text(f"Tagged source {name}", encoding="utf-8")

    def package(self, binary, output):
        binary.write_bytes(b"admin cli")
        return subprocess.run(
            [sys.executable, "-B", str(PACKAGER), "--binary", str(binary), "--output", str(output)],
            env={**os.environ, "RELEASE_SOURCE_ROOT": str(self.root)}, capture_output=True, text=True,
        )

    def test_release_contains_one_executable_and_a_hard_link(self):
        for suffix in ("", ".exe"):
            with self.subTest(suffix=suffix):
                binary = self.root / f"rocketmq-admin-cli{suffix}"
                archive = self.root / f"{binary.name}.tar.gz"
                result = self.package(binary, archive)
                self.assertEqual(result.returncode, 0, result.stderr)

                target = f"bin/{binary.name}"
                alias = f"bin/mqadmin-rs{suffix}"
                extracted = self.root / "unpacked"
                with tarfile.open(archive, "r:gz") as package:
                    self.assertCountEqual(package.getnames(), ["LICENSE-APACHE", "NOTICE", target, alias])
                    self.assertTrue(package.getmember(target).isreg())
                    self.assertEqual(package.getmember(target).mode, 0o755)
                    link = package.getmember(alias)
                    self.assertTrue(link.islnk())
                    self.assertEqual(link.linkname, target)
                    self.assertEqual(link.size, 0)
                    package.extractall(extracted, filter="data")
                self.assertTrue((extracted / alias).samefile(extracted / target))
                self.assertEqual((extracted / alias).read_bytes(), binary.read_bytes())
                for name in ("LICENSE-APACHE", "NOTICE"):
                    self.assertEqual((extracted / name).read_bytes(), (self.root / name).read_bytes())

    def package_with_preview(self, suffix=""):
        source = self.root / "rocketmq-tools/rocketmq-admin/rocketmq-admin-cli/src/bin/rocketmq_rs.rs"
        source.parent.mkdir(parents=True, exist_ok=True)
        source.touch()
        binary = self.root / f"rocketmq-admin-cli{suffix}"
        archive = self.root / f"{binary.name}.tar.gz"
        result = self.package(binary, archive)
        self.assertEqual(result.returncode, 0, result.stderr)
        return archive

    def test_preview_links_to_the_same_native_executable(self):
        for suffix in ("", ".exe"):
            with self.subTest(suffix=suffix), tarfile.open(self.package_with_preview(suffix)) as package:
                self.assertNotIn(f"bin/mqadmin{suffix}", package.getnames())
                for name in ("mqadmin-rs", "rocketmq-rs"):
                    link = package.getmember(f"bin/{name}{suffix}")
                    self.assertTrue(link.islnk())
                    self.assertEqual(link.linkname, f"bin/rocketmq-admin-cli{suffix}")
                    self.assertEqual(link.size, 0)

    @unittest.skipUnless(sys.platform.startswith("linux"), "Linux archive installer")
    def test_install_keeps_an_existing_rocketmq_rs_on_path(self):
        extracted = self.root / "unpacked"
        with tarfile.open(self.package_with_preview()) as package:
            package.extractall(extracted, filter="data")
        other = self.root / "existing"
        other.mkdir()
        executable = other / "rocketmq-rs"
        executable.write_bytes(b"existing")
        executable.chmod(0o755)
        for occupied in (True, False):
            dest = self.root / f"bin-{occupied}"
            env = {**os.environ, "PATH": os.pathsep.join([str(other), os.defpath]) if occupied else os.defpath}
            result = subprocess.run([str(extracted / "install.sh"), str(dest)], env=env,
                                    capture_output=True, text=True)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(executable.read_bytes(), b"existing")
            admin = dest / "rocketmq-admin-cli"
            self.assertEqual(admin.read_bytes(), b"admin cli")
            self.assertTrue(admin.samefile(dest / "mqadmin-rs"))
            if occupied:
                self.assertFalse((dest / "rocketmq-rs").exists())
                self.assertIn("rocketmq-rs", result.stderr)
            else:
                self.assertTrue(admin.samefile(dest / "rocketmq-rs"))

    def test_rejects_bare_mqadmin_and_unsupported_archive_formats(self):
        for name, output in (("mqadmin", "admin.tar.gz"), ("rocketmq-admin-cli", "admin.zip")):
            with self.subTest(name=name, output=output):
                archive = self.root / output
                result = self.package(self.root / name, archive)
                self.assertEqual(result.returncode, 2)
                self.assertIn("error:", result.stderr)
                self.assertFalse(archive.exists())


if __name__ == "__main__":
    unittest.main()
