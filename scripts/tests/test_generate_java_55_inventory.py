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

import importlib.util
import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
FIXTURE = ROOT / "scripts" / "fixtures" / "java-5.5-core-inventory.json"


def load_generator():
    path = ROOT / "scripts" / "generate_java_55_inventory.py"
    spec = importlib.util.spec_from_file_location("generate_java_55_inventory", path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"cannot load {path}")
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


class Java55InventoryTests(unittest.TestCase):
    def setUp(self) -> None:
        self.assertTrue(FIXTURE.is_file(), "Java 5.5 inventory fixture is missing")
        self.inventory = json.loads(FIXTURE.read_text(encoding="utf-8"))

    def test_inventory_has_expected_raw_denominators(self) -> None:
        self.assertEqual("5.5.0", self.inventory["java_version"])
        self.assertEqual(171, len(self.inventory["request_codes"]))
        self.assertEqual(68, len(self.inventory["response_codes"]))
        self.assertEqual(145, len(self.inventory["headers"]))
        self.assertEqual(64, len(self.inventory["bodies"]))
        self.assertEqual(24, len(self.inventory["proxy_routes"]))
        self.assertEqual(96, len(self.inventory["admin_operations"]))

    def test_controller_internal_codes_and_payloads_are_not_active(self) -> None:
        internal = {
            item["value"]: item for item in self.inventory["request_codes"] if 1014 <= item["value"] <= 1018
        }
        self.assertEqual(set(range(1014, 1019)), set(internal))
        self.assertTrue(all(item["classification"] == "controller-internal-not-applicable" for item in internal.values()))
        self.assertEqual(5, len(self.inventory["controller_internal_payloads"]))
        self.assertTrue(
            all(item["classification"] == "controller-internal-not-applicable" for item in self.inventory["controller_internal_payloads"])
        )

    def test_required_active_protocol_and_proxy_items_are_explicit(self) -> None:
        request_codes = {item["symbol"]: item for item in self.inventory["request_codes"]}
        for symbol in (
            "DELETE_TOPIC_IN_BROKER_LIST",
            "DELETE_SUBSCRIPTION_GROUP_LIST",
            "UPDATE_AND_CREATE_SUBSCRIPTIONGROUP",
        ):
            self.assertTrue(request_codes[symbol]["required_active"])

        query_header = next(item for item in self.inventory["headers"] if item["symbol"] == "QueryMessageRequestHeader")
        self.assertTrue({"indexType", "lastKey"}.issubset(query_header["fields"]))

        required_gaps = {item["request_code"] for item in self.inventory["proxy_routes"] if item["required_gap"]}
        self.assertEqual(
            {
                "CONSUMER_SEND_MSG_BACK",
                "END_TRANSACTION",
                "RECALL_MESSAGE",
                "POP_MESSAGE",
                "ACK_MESSAGE",
                "CHANGE_MESSAGE_INVISIBLETIME",
                "GET_CONSUMER_CONNECTION_LIST",
            },
            required_gaps,
        )
        self.assertTrue(all(item["classification"] == "active" for item in self.inventory["proxy_routes"]))

    def test_broker_container_admin_operations_are_raw_but_excluded(self) -> None:
        excluded = [item for item in self.inventory["admin_operations"] if item["classification"] != "active"]
        self.assertEqual(
            {"AddBrokerSubCommand", "RemoveBrokerSubCommand"},
            {item["symbol"] for item in excluded},
        )
        self.assertTrue(all(item["classification"] == "excluded-broker-container" for item in excluded))
        self.assertEqual(94, sum(item["classification"] == "active" for item in self.inventory["admin_operations"]))

    def test_fixture_has_only_portable_semantic_source_data(self) -> None:
        forbidden = {"sha", "hash", "digest", "commit", "revision"}

        def walk(value: object) -> None:
            if isinstance(value, dict):
                self.assertTrue(forbidden.isdisjoint(key.lower() for key in value))
                for child in value.values():
                    walk(child)
            elif isinstance(value, list):
                for child in value:
                    walk(child)
            elif isinstance(value, str) and "/src/" in value:
                self.assertNotIn("\\", value)
                self.assertFalse(Path(value).is_absolute())

        walk(self.inventory)

    def test_auth_copies_are_remote_mutations_in_the_generated_matrix(self) -> None:
        generator = load_generator()
        matrix = json.loads((ROOT / "scripts" / "admin-operation-matrix.json").read_text(encoding="utf-8"))
        for command in ("copyUser", "copyAcl"):
            effect = generator._admin_side_effect(command)
            self.assertEqual("remote-state-mutation", effect["class"])
            operation = next(item for item in matrix["operations"] if item["java_command"] == command)
            self.assertEqual(effect, operation["expected_side_effects"])

    def test_generator_validation_accepts_the_checked_fixture(self) -> None:
        generator = load_generator()
        self.assertEqual([], generator.validate_inventory(self.inventory))


class AdminOptionsTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.generator = load_generator()

    def test_java_option_declarations_follow_commons_cli_keys(self) -> None:
        source = r'''
            // new Option("x", "ignored", false, "comment");
            String note = "new Option(\"x\", \"ignored\", true, \"text\")";
            new Option("c", "cplus", false, "obsolete");
            /* new Option("z", "ignored", false, "comment"); */
            new Option(
                "c", /* last registration wins */
                "cluster", true, "lookup at https://example.org");
            opt = new Option(null, "attributes", true, "apply (+a=b,-c)");
            group.addOption(new Option("bn", "brokerName ", false, "a flag"));
            new org.apache.commons.cli.Option("r", "resource", true, "resource");
            options.addOption("t", "topic", true, "topic");
        '''
        self.assertEqual(
            [
                {"short": "c", "long": "cluster", "takes_value": True},
                {"short": None, "long": "attributes", "takes_value": True},
                {"short": "bn", "long": "brokerName", "takes_value": False},
                {"short": "r", "long": "resource", "takes_value": True},
                {"short": "t", "long": "topic", "takes_value": True},
            ],
            self.generator._admin_options(source, "SampleCommand.java"),
        )

    def test_unrecognized_option_syntax_cannot_silently_reduce_coverage(self) -> None:
        for source in (
            'new Option(FLAG, "filter", true, "filter")',
            'new Option("b", "broker", NEEDS_VALUE, "broker")',
            'Option.builder("b").hasArg().build()',
            'options.addOption("t", TOPIC, true, "topic")',
        ):
            with self.subTest(source=source), self.assertRaisesRegex(self.generator.InventoryError, "SampleCommand"):
                self.generator._admin_options(source, "SampleCommand.java")

    def test_admin_options_only_detects_an_added_option_without_protocol_sources(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            startup = root / self.generator.ADMIN_STARTUP
            startup.parent.mkdir(parents=True)
            startup.write_text(
                "// initCommand(new RemovedCommand());\ninitCommand(\n new ListAclSubCommand() );",
                encoding="utf-8",
            )
            source = startup.parent / "auth" / "ListAclSubCommand.java"
            source.parent.mkdir()
            command = 'public String commandName() { return "listAcl"; }\n'
            source.write_text(command, encoding="utf-8")
            matrix = root / "matrix.json"
            fixture = json.loads(self.generator.DEFAULT_ADMIN_MATRIX_OUTPUT.read_text(encoding="utf-8"))
            operation = next(item for item in fixture["operations"] if item["java_command"] == "listAcl")
            fixture["operations"] = [operation]
            matrix.write_text(json.dumps(fixture), encoding="utf-8")
            args = [
                sys.executable, "-B", self.generator.__file__, "--java-root", str(root),
                "--admin-options-only", "--admin-matrix-output", str(matrix),
            ]

            def run(action: str, expected: int) -> None:
                result = subprocess.run([*args, action], capture_output=True, text=True, check=False)
                self.assertEqual(expected, result.returncode, result.stdout + result.stderr)

            run("--write", 0)
            run("--check", 0)
            before = matrix.read_bytes()
            source.write_text(command + 'new Option("r", "resource", true, "filter");', encoding="utf-8")
            run("--check", 1)
            self.assertEqual(before, matrix.read_bytes())
            run("--write", 0)
            run("--check", 0)
            operation["java_options"] = [{"short": "r", "long": "resource", "takes_value": True}]
            self.assertEqual(fixture, json.loads(matrix.read_text(encoding="utf-8")))
            startup.write_text("", encoding="utf-8")
            run("--write", 1)

    def test_full_and_scoped_generation_use_the_same_option_semantics(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            registry = root / self.generator.ADMIN_STARTUP
            registry.parent.mkdir(parents=True)
            registry.write_text("initCommand(new AddBrokerSubCommand());", encoding="utf-8")
            command = registry.parent / "container" / "AddBrokerSubCommand.java"
            command.parent.mkdir()
            command.write_text(
                'public String commandName() { return "addBroker"; }\n'
                'options.addOption(new Option("b", "brokerAddr", true, "broker"));',
                encoding="utf-8",
            )
            inventory = {"admin_operations": self.generator._admin_operations(root)}
            full = self.generator.generate_admin_operation_matrix(inventory, java_root=root)
            self.assertEqual(
                [{"short": "b", "long": "brokerAddr", "takes_value": True}],
                full["operations"][0]["java_options"],
            )
            matrix = root / "matrix.json"
            matrix.write_text(json.dumps(full), encoding="utf-8")
            self.assertEqual(full, self.generator._refresh_admin_options(root, matrix))

    def test_checked_matrix_covers_tagged_options_and_conditional_writes(self) -> None:
        matrix = json.loads(self.generator.DEFAULT_ADMIN_MATRIX_OUTPUT.read_text(encoding="utf-8"))
        entries = {item["java_command"]: item for item in matrix["operations"]}
        self.assertEqual(96, len(entries))
        self.assertEqual(360, sum(len(item["java_options"]) for item in entries.values()))
        self.assertEqual(
            356,
            sum(len(item["java_options"]) for item in entries.values() if item["classification"] == "active"),
        )
        for command, required in {
            "listAcl": "r",
            "deleteExpiredCommitLog": "n",
            "updateBrokerConfig": "a",
            "resetOffsetByTime": "bqocf",
            "queryMsgById": "gdsufc",
        }.items():
            entry = entries[command]
            options = {item["short"]: item for item in entry["java_options"]}
            self.assertTrue(all(options[key]["takes_value"] for key in required))
            source = self.generator._rust_source(ROOT, entry["rust_cli_source"])
            self.assertEqual(self.generator._admin_core_methods(source), entry["rust_admin_core_methods"], command)
            if command == "resetOffsetByTime":
                self.assertEqual("cluster", options["c"]["long"])
                self.assertIn("ResetQueueOffsetRequest", entry["typed_request"])
        effects = entries["queryMsgById"]["expected_side_effects"]
        self.assertEqual("read-only-query", effects["class"])
        self.assertEqual([effect["class"] for effect in effects["option_effects"]], ["message-io", "message-io"])
        self.assertEqual(
            self.generator.render_admin_operation_markdown(matrix),
            self.generator.DEFAULT_ADMIN_MATRIX_DOC_OUTPUT.read_text(encoding="utf-8"),
        )

    def test_matrix_documents_actual_cli_spelling_and_value_differences(self) -> None:
        matrix = json.loads(self.generator.DEFAULT_ADMIN_MATRIX_OUTPUT.read_text(encoding="utf-8"))
        options = {
            (entry["java_command"], opt["short"]): opt
            for entry in matrix["operations"]
            for opt in entry["java_options"]
        }
        self.assertEqual("--mapFile", options["updateStaticTopic", "mf"]["cli_option"])
        self.assertEqual("--clusterName", options["topicList", "c"]["cli_option"])
        self.assertTrue(options["topicList", "c"]["cli_takes_value"])
        self.assertFalse(options["deleteSubGroup", "r"]["cli_takes_value"])
        for option in options.values():
            if "cli_option" in option:
                self.assertTrue(option["compatibility_note"])
            if "cli_takes_value" in option:
                self.assertNotEqual(option["takes_value"], option["cli_takes_value"])


if __name__ == "__main__":
    unittest.main()
