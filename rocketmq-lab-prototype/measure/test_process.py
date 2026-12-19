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

"""Local invariants that should fail before a real rehearsal touches a Broker."""

from pathlib import Path
from tempfile import TemporaryDirectory
import tomllib
import unittest

from bench import collisions
from process import Ports, collect, write_config


class LabTests(unittest.TestCase):
    def test_busy_ports(self):
        collisions()

    def test_next_start_keeps_a_sibling_and_unrelated_state(self):
        with TemporaryDirectory() as directory:
            pool = Path(directory)
            unrelated = pool / "lab-12345678"
            unrelated.mkdir()
            (unrelated / ".s51-lease").write_bytes(b"unrelated")
            link = pool / "lab-87654321"
            link.symlink_to(unrelated, target_is_directory=True)
            active, lease = collect(pool, create=True)
            with lease:
                old, closed = collect(pool, create=True)
                closed.close()
                collect(pool)
                self.assertFalse(old.exists())
                self.assertTrue(active.is_dir())
            collect(pool)
            self.assertFalse(active.exists())
            self.assertTrue(unrelated.is_dir())
            self.assertTrue(link.is_symlink())

    def test_reject_a_path_that_would_split_commitlog_storage(self):
        with TemporaryDirectory() as tmp:
            pool = Path(tmp) / "split,here"
            with self.assertRaises(ValueError):
                collect(pool, create=True)
            self.assertFalse(pool.exists())

    def test_authentication_changes_only_the_intended_lab(self):
        with TemporaryDirectory() as tmp:
            for signed in (True, False):
                root = Path(tmp) / str(signed)
                root.mkdir(mode=0o700)
                keys = write_config(root, Ports(20000), signed)
                context = root / ".config" / "rocketmq" / "contexts.toml"
                text = context.read_text()
                broker = tomllib.loads((root / "broker.toml").read_text())
                self.assertEqual(bool(keys), signed)
                self.assertEqual(broker["broker"].get("authenticationEnabled", False), signed)
                self.assertEqual(broker["broker"].get("authorizationEnabled", False), signed)
                self.assertEqual(broker.get("logging", {}).get("reload", {}).get("enabled", False), signed)
                if signed:
                    self.assertEqual(broker["logging"]["filter"], "info")
                    self.assertEqual(broker["broker"]["signatureAlgorithm"], "HmacSHA256")
                self.assertEqual("credentials" in tomllib.loads(text)["contexts"]["lab"], signed)
                self.assertFalse(any(value in text for value in keys.values()))
                self.assertEqual(broker["store"]["haListenAddress"], "127.0.0.1")
                self.assertEqual(broker["store"]["haListenPort"], 20002)


if __name__ == "__main__":
    unittest.main()
