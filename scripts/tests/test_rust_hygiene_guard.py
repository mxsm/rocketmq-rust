# Copyright 2023 The RocketMQ Rust Authors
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

import importlib.util
import sys
import tempfile
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
SCRIPT = ROOT / "scripts" / "rust_hygiene_guard.py"


def load_guard():
    sys.path.insert(0, str(SCRIPT.parent))
    spec = importlib.util.spec_from_file_location("rust_hygiene_guard", SCRIPT)
    module = importlib.util.module_from_spec(spec)
    assert spec.loader
    spec.loader.exec_module(module)
    return module


class RustHygieneGuardTests(unittest.TestCase):
    def setUp(self):
        self.guard = load_guard()

    def test_rejects_unsafe_without_safety_comment(self):
        safety, _ = self.guard.scan_source(
            "fn read(pointer: *const u8) { unsafe { pointer.read(); } }",
            "crate/src/lib.rs",
        )

        self.assertEqual(1, len(safety))

    def test_accepts_adjacent_safety_comment(self):
        safety, _ = self.guard.scan_source(
            """
fn read(pointer: *const u8) {
    // SAFETY: the caller validated that pointer addresses an initialized byte.
    unsafe { pointer.read(); }
}
""",
            "crate/src/lib.rs",
        )

        self.assertEqual([], safety)

    def test_accepts_multiline_safety_comment(self):
        safety, _ = self.guard.scan_source(
            """
fn read(pointer: *const u8) {
    // SAFETY: the caller validated the pointer.
    // The initialized allocation remains alive for the read.
    unsafe { pointer.read(); }
}
""",
            "crate/src/lib.rs",
        )

        self.assertEqual([], safety)

    def test_rejects_safe_public_raw_pointer_contract(self):
        safety, _ = self.guard.scan_source(
            """
unsafe extern "C" {
    fn external_write(pointer: *mut u8, len: usize);
}

pub fn write(pointer: *mut u8, len: usize) {
    // SAFETY: the caller promises that the pointer and capacity are valid.
    unsafe { external_write(pointer, len) }
}
""",
            "crate/src/lib.rs",
        )

        self.assertTrue(any("safe public function write" in finding.reason for finding in safety))

    def test_rejects_safe_public_extern_raw_pointer_contract(self):
        safety, _ = self.guard.scan_source(
            'pub extern "C" fn write(pointer: *mut u8, len: usize) {}',
            "crate/src/lib.rs",
        )

        self.assertTrue(any("safe public function write" in finding.reason for finding in safety))

    def test_rejects_safe_public_trait_method_raw_pointer_contract(self):
        safety, _ = self.guard.scan_source(
            "pub trait Writer { fn write(pointer: *mut u8, len: usize); }",
            "crate/src/lib.rs",
        )

        self.assertTrue(any("safe public function write" in finding.reason for finding in safety))

    def test_rejects_safe_public_raw_pointer_under_mixed_test_cfg(self):
        safety, _ = self.guard.scan_source(
            "#[cfg(any(test, unix))]\npub fn write(pointer: *mut u8) {}",
            "crate/src/lib.rs",
        )

        self.assertTrue(any("safe public function write" in finding.reason for finding in safety))

    def test_explicit_test_support_probe_is_test_only(self):
        safety, debt = self.guard.scan_source(
            '#[cfg(any(test, feature = "test-support"))]\npub fn write(pointer: *mut u8) { panic!(); }',
            "crate/src/lib.rs",
        )

        self.assertEqual(([], []), (safety, debt))

    def test_rejects_safe_public_raw_pointer_after_nested_generics(self):
        safety, _ = self.guard.scan_source(
            "pub fn write<T: Fn() -> Option<Vec<u8>>>(pointer: *mut u8, value: T) {}",
            "crate/src/lib.rs",
        )

        self.assertTrue(any("safe public function write" in finding.reason for finding in safety))

    def test_accepts_safe_slice_wrapper_and_explicit_unsafe_contract(self):
        safety, _ = self.guard.scan_source(
            """
pub fn read(bytes: &[u8]) -> Option<u8> {
    bytes.first().copied()
}

/// # Safety
/// `pointer` must address an initialized byte.
pub unsafe fn read_raw(pointer: *const u8) -> u8 {
    // SAFETY: upheld by this function's caller contract.
    unsafe { pointer.read() }
}
""",
            "crate/src/lib.rs",
        )

        self.assertEqual([], safety)


    def test_core_tree_scan_uses_the_phase_zero_package_scope(self):
        safety, debt = self.guard.scan_tree(ROOT, scope="core-release")

        self.assertEqual([], safety)
        self.assertTrue(debt)
        self.assertFalse(any(entry["path"].startswith("rocketmq-ai/rocketmq-sre/") for entry in debt))
        self.assertFalse(any("rocketmq-mcp" in entry["path"] for entry in debt))
        self.assertFalse(any(entry["path"].startswith("rocketmq-dashboard/") for entry in debt))

    def test_ignores_test_module_debt_and_unsafe(self):
        source = """
#[cfg(test)]
mod tests {
    pub fn write(pointer: *mut u8) {}

    fn probe(value: Option<u8>) {
        unsafe { std::ptr::read(&0) };
        value.unwrap();
    }
}
"""

        self.assertEqual(([], []), self.guard.scan_source(source, "crate/src/lib.rs"))

    def test_ignores_cfg_test_items_and_test_named_sources(self):
        source = """
#[cfg(test)]
fn test_runtime() {
    Option::<u8>::None.unwrap();
}
"""

        self.assertEqual(([], []), self.guard.scan_source(source, "crate/src/runtime.rs"))
        self.assertEqual(
            ([], []),
            self.guard.scan_source("fn probe() { panic!(); }", "crate/src/behavior_tests.rs"),
        )
        self.assertEqual(
            ([], []),
            self.guard.scan_source("fn probe() { panic!(); }", "crate/src/component/tests.rs"),
        )

    def test_scan_tree_excludes_external_modules_reachable_only_from_test_cfg(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = root / "crate" / "src"
            qualification = source / "qualification"
            fixtures = source / "fixtures"
            qualification.mkdir(parents=True)
            fixtures.mkdir()
            (source / "lib.rs").write_text(
                (
                    "mod runtime;\n"
                    "#[cfg(test)]\nmod qualification;\n"
                    "#[cfg(test)]\n#[path = \"fixtures/custom.rs\"]\nmod custom;\n"
                ),
                encoding="utf-8",
            )
            (source / "runtime.rs").write_text("fn run() { panic!(); }\n", encoding="utf-8")
            (source / "qualification.rs").write_text(
                "mod fixture;\nfn qualify() { panic!(); }\n",
                encoding="utf-8",
            )
            (qualification / "fixture.rs").write_text("fn fixture() { panic!(); }\n", encoding="utf-8")
            (fixtures / "custom.rs").write_text("fn custom() { panic!(); }\n", encoding="utf-8")

            safety, debt = self.guard.scan_tree(root)

        self.assertEqual([], safety)
        self.assertEqual(["crate/src/runtime.rs"], [entry["path"] for entry in debt])

    def test_scan_tree_follows_test_only_module_named_build(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = root / "crate" / "src"
            fixtures = source / "fixtures"
            cases = fixtures / "cases"
            cases.mkdir(parents=True)
            (source / "lib.rs").write_text(
                "#[cfg(test)]\nmod fixtures;\n",
                encoding="utf-8",
            )
            (source / "fixtures.rs").write_text("mod build;\n", encoding="utf-8")
            (fixtures / "build.rs").write_text(
                '#[path = "cases/sample.rs"]\nmod sample;\n',
                encoding="utf-8",
            )
            (cases / "sample.rs").write_text("fn sample() { panic!(); }\n", encoding="utf-8")

            safety, debt = self.guard.scan_tree(root)

        self.assertEqual([], safety)
        self.assertEqual([], debt)

    def test_scan_tree_excludes_external_modules_in_test_only_inline_modules(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = root / "crate" / "src"
            source.mkdir(parents=True)
            (source / "lib.rs").write_text(
                (
                    "mod live;\n"
                    "#[cfg(test)]\nmod tests {\n"
                    "    mod fixture;\n"
                    "    mod nested { mod helper; }\n"
                    "}\n"
                    '#[cfg(any(test, feature = "test-support"))]\n'
                    "#[allow(dead_code)]\nmod qualification { mod probe; }\n"
                ),
                encoding="utf-8",
            )
            (source / "live.rs").write_text("fn run() { panic!(); }\n", encoding="utf-8")
            for relative in ("tests/fixture.rs", "tests/nested/helper.rs", "qualification/probe.rs"):
                path = source / relative
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text("fn fixture() { panic!(); unsafe {} }\n", encoding="utf-8")

            safety, debt = self.guard.scan_tree(root)

        self.assertEqual([], safety)
        self.assertEqual(["crate/src/live.rs"], [entry["path"] for entry in debt])

    def test_scan_tree_keeps_external_modules_in_mixed_cfg_inline_modules(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = root / "crate" / "src"
            source.mkdir(parents=True)
            (source / "lib.rs").write_text(
                '#[cfg(any(test, unix))]\n#[doc = "Example: #[cfg(test)]"]\n'
                "mod platform { mod missing; }\n",
                encoding="utf-8",
            )

            safety, debt = self.guard.scan_tree(root)

        self.assertEqual([], debt)
        self.assertTrue(any("missing production module missing" in finding.reason for finding in safety))

    def test_test_only_field_does_not_hide_following_production_module(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = root / "crate" / "src"
            source.mkdir(parents=True)
            (source / "lib.rs").write_text(
                "struct Config { #[cfg(test)] fixture: bool, }\nmod live;\n",
                encoding="utf-8",
            )
            (source / "live.rs").write_text("fn run() { panic!(); }\n", encoding="utf-8")

            safety, debt = self.guard.scan_tree(root)

        self.assertEqual([], safety)
        self.assertEqual(["crate/src/live.rs"], [entry["path"] for entry in debt])

    def test_scan_tree_keeps_modules_that_can_compile_without_test_cfg(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = root / "crate" / "src"
            source.mkdir(parents=True)
            (source / "lib.rs").write_text(
                "#[cfg(any(test, unix))]\nmod platform;\n",
                encoding="utf-8",
            )
            (source / "platform.rs").write_text("fn run() { panic!(); }\n", encoding="utf-8")

            _, debt = self.guard.scan_tree(root)

        self.assertEqual(["crate/src/platform.rs"], [entry["path"] for entry in debt])

    def test_detects_manual_pin_projection(self):
        _, debt = self.guard.scan_source(
            "fn poll(value: Pin<&mut Value>) { value.get_unchecked_mut(); }\n",
            "crate/src/lib.rs",
        )

        self.assertEqual("manual_pin", debt[0]["kind"])
        self.assertEqual("unsafe_invariant", debt[0]["classification"])
        self.assertEqual("2.0.0", debt[0]["expiry"])

    def test_panic_aliases_are_counted_but_panic_module_members_are_not(self):
        source = """
use std::panic::AssertUnwindSafe;
use std::{panic as boom, unreachable as nope};
pub use self::boom as crash;
fn fail() { boom!(); crash!(); nope!(); }
"""
        _, debt = self.guard.scan_source(source, "crate/src/lib.rs")

        self.assertEqual(5, sum(entry["kind"] == "panic_surface" for entry in debt))

    def test_cargo_custom_library_is_scanned_and_src_orphan_is_not(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            crate = root / "rocketmq-protocol"
            (crate / "src").mkdir(parents=True)
            (crate / "Cargo.toml").write_text(
                '[package]\nname="probe"\nversion="0.1.0"\n[lib]\npath="production.rs"\n',
                encoding="utf-8",
            )
            (crate / "production.rs").write_text(
                (
                    "fn live() {\n"
                    "    panic!();\n"
                    "    unsafe {}\n"
                    "}\n"
                ),
                encoding="utf-8",
            )
            (crate / "src/orphan_fixture.rs").write_text(
                "fn orphan() { panic!(); unsafe {} }\n", encoding="utf-8"
            )

            safety, debt = self.guard.scan_tree(crate / "..")

        self.assertEqual(1, len(safety))
        self.assertEqual(
            ["rocketmq-protocol/production.rs", "rocketmq-protocol/production.rs"],
            [entry["path"] for entry in debt],
        )

    def test_cargo_root_named_like_a_test_remains_production(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            crate = root / "rocketmq-protocol"
            (crate / "src").mkdir(parents=True)
            (crate / "Cargo.toml").write_text(
                '[package]\nname="probe"\nversion="0.1.0"\n[lib]\npath="src/behavior_tests.rs"\n',
                encoding="utf-8",
            )
            (crate / "src/behavior_tests.rs").write_text(
                (
                    "fn live() {\n"
                    "    panic!();\n"
                    "    unsafe {}\n"
                    "}\n"
                ),
                encoding="utf-8",
            )

            safety, debt = self.guard.scan_tree(root)

        self.assertEqual(1, len(safety))
        self.assertEqual(
            ["panic_surface", "unsafe_block"],
            sorted(entry["kind"] for entry in debt),
        )

    def test_cargo_bins_build_and_autobins_false_are_classified(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            crate = root / "crate"
            (crate / "src").mkdir(parents=True)
            (crate / "Cargo.toml").write_text(
                (
                    '[package]\nname="probe"\nversion="0.1.0"\n'
                    'autolib=false\nautobins=false\nbuild="build.rs"\n'
                    '[[bin]]\nname="app"\npath="app.rs"\n'
                ),
                encoding="utf-8",
            )
            (crate / "app.rs").write_text("fn main() { panic!(); }\n", encoding="utf-8")
            (crate / "build.rs").write_text("fn main() { panic!(); }\n", encoding="utf-8")
            (crate / "src/main.rs").write_text("fn main() { panic!(); }\n", encoding="utf-8")

            _, debt = self.guard.scan_tree(root)

        self.assertEqual(["crate/app.rs", "crate/build.rs"], sorted(entry["path"] for entry in debt))

    def test_ambiguous_cargo_binary_targets_fail_closed(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            crate = root / "crate"
            (crate / "src/bin/other").mkdir(parents=True)
            (crate / "Cargo.toml").write_text(
                (
                    '[package]\nname="probe"\nversion="0.1.0"\nautolib=false\n'
                    '[[bin]]\nname="other"\n'
                ),
                encoding="utf-8",
            )
            (crate / "src/bin/other.rs").write_text("fn main() {}\n", encoding="utf-8")
            (crate / "src/bin/other/main.rs").write_text("fn main() {}\n", encoding="utf-8")

            safety, _ = self.guard.scan_tree(root)

        self.assertTrue(any("ambiguous Cargo binary target other" in finding.reason for finding in safety))

    def test_package_named_binary_prefers_src_main(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            crate = root / "crate"
            (crate / "src/bin/probe").mkdir(parents=True)
            (crate / "Cargo.toml").write_text(
                (
                    '[package]\nname="probe"\nversion="0.1.0"\nautolib=false\nautobins=false\n'
                    '[[bin]]\nname="probe"\n'
                ),
                encoding="utf-8",
            )
            (crate / "src/main.rs").write_text("fn main() { panic!(); }\n", encoding="utf-8")
            (crate / "src/bin/probe/main.rs").write_text("fn main() {}\n", encoding="utf-8")

            safety, debt = self.guard.scan_tree(root)

        self.assertEqual([], safety)
        self.assertEqual(["crate/src/main.rs"], [entry["path"] for entry in debt])

    def test_duplicate_automatic_binary_names_fail_closed(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            crate = root / "crate"
            (crate / "src/bin/foo").mkdir(parents=True)
            (crate / "Cargo.toml").write_text(
                '[package]\nname="probe"\nversion="0.1.0"\nautolib=false\n',
                encoding="utf-8",
            )
            (crate / "src/bin/foo.rs").write_text("fn main() {}\n", encoding="utf-8")
            (crate / "src/bin/foo/main.rs").write_text("fn main() {}\n", encoding="utf-8")

            safety, _ = self.guard.scan_tree(root)

        self.assertTrue(any("duplicate automatic binary target foo" in finding.reason for finding in safety))

    def test_literal_modules_paths_and_cfg_test_edges_are_classified(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = root / "crate/src"
            source.mkdir(parents=True)
            (root / "crate/Cargo.toml").write_text(
                '[package]\nname="probe"\nversion="0.1.0"\n', encoding="utf-8"
            )
            (source / "lib.rs").write_text(
                'mod live;\n#[path="custom.rs"] mod custom;\n#[cfg(test)] mod only_test;\n',
                encoding="utf-8",
            )
            (source / "live.rs").write_text("fn live() { panic!(); }\n", encoding="utf-8")
            (source / "custom.rs").write_text("fn custom() { panic!(); }\n", encoding="utf-8")
            (source / "only_test.rs").write_text(
                "fn test() { panic!(); unsafe {} }\n", encoding="utf-8"
            )

            safety, debt = self.guard.scan_tree(root)

        self.assertEqual([], safety)
        self.assertEqual(
            ["crate/src/custom.rs", "crate/src/live.rs"], sorted(entry["path"] for entry in debt)
        )

    def test_unresolved_production_module_fails_closed(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = root / "crate/src"
            source.mkdir(parents=True)
            (root / "crate/Cargo.toml").write_text(
                '[package]\nname="probe"\nversion="0.1.0"\n', encoding="utf-8"
            )
            (source / "lib.rs").write_text("mod missing;\n", encoding="utf-8")

            safety, debt = self.guard.scan_tree(root)

        self.assertEqual([], debt)
        self.assertTrue(any("missing production module missing" in finding.reason for finding in safety))

    def test_configured_module_path_fails_closed(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = root / "crate/src"
            source.mkdir(parents=True)
            (root / "crate/Cargo.toml").write_text(
                '[package]\nname="probe"\nversion="0.1.0"\n', encoding="utf-8"
            )
            (source / "lib.rs").write_text(
                '#[cfg_attr(unix, path="unix.rs")] mod platform;\n', encoding="utf-8"
            )
            (source / "unix.rs").write_text("fn live() {}\n", encoding="utf-8")

            safety, _ = self.guard.scan_tree(root)

        self.assertTrue(
            any("unsupported configured path for module platform" in finding.reason for finding in safety)
        )


if __name__ == "__main__":
    unittest.main()
