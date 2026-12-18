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

"""Run with python3 -B tests/test_preview_schema.py and jsonschema >= 4.18.

Set ROCKETMQ_RS_BIN to a built rocketmq-rs to check offline CLI responses too.
"""

import json
import os
from pathlib import Path
import subprocess
import unittest

from jsonschema import Draft202012Validator


SCHEMA = Path(__file__).resolve().parents[1] / "schema"
EXAMPLES = SCHEMA / "examples"
CONTRACT = json.loads((SCHEMA / "rocketmq.admin-v1.schema.json").read_text(encoding="utf-8"))
VALIDATOR = Draft202012Validator(CONTRACT)


def example(name):
    return json.loads((EXAMPLES / name).read_text(encoding="utf-8"))


class PreviewSchemaTests(unittest.TestCase):
    def setUp(self):
        self.result = example("preview-ls-partial.json")

    def test_published_examples(self):
        Draft202012Validator.check_schema(CONTRACT)
        for path in EXAMPLES.glob("*.json"):
            with self.subTest(example=path.name):
                VALIDATOR.validate(example(path.name))
        for line in (EXAMPLES / "watch-lag.ndjson").read_text(encoding="utf-8").splitlines():
            VALIDATOR.validate(json.loads(line))

    @unittest.skipUnless(os.environ.get("ROCKETMQ_RS_BIN"), "set ROCKETMQ_RS_BIN to test a built rocketmq-rs")
    def test_offline_cli_responses(self):
        env = {k: v for k, v in os.environ.items() if k != "NAMESRV_ADDR" and not k.startswith("ROCKETMQ_")}
        env["ROCKETMQ_ADMIN_CEILING"] = "read"
        for args, operation, code in (
            (["catalog"], "catalog", 0),
            (["ls", "groups", "--columns"], "ls", 0),
            (["ls", "groups", "--explain", "--where", "lag > 10000"], "ls", 0),
            (["get", "--allow-unknown"], "get", 64),
            (["refs", "broker/broker-a"], "refs", 64),
            (["--show-target", "--invalid-option"], "show-target", 64),
            (["find", "lag"], "preview", 77),
        ):
            with self.subTest(args=args):
                process = subprocess.run(
                    [os.environ["ROCKETMQ_RS_BIN"], *args, "--output", "json"],
                    capture_output=True, env=env, timeout=15,
                )
                self.assertEqual(process.returncode, code, process.stderr)
                self.assertEqual(process.stderr, b"")
                output = json.loads(process.stdout)
                VALIDATOR.validate(output)
                self.assertEqual(output["operation"], operation)
                self.assertEqual(output["exitCode"], process.returncode)

    def test_task_contract_stays_closed(self):
        task = example("diagnose-lag-partial.json")
        for extra in ({"unknown": []}, {"next": []}, {"error": "failed"},
                      {"scope": self.result["scope"]}, {"exitCode": 0}):
            with self.subTest(extra=extra):
                self.assertFalse(VALIDATOR.is_valid(task | extra))

    def test_allow_unknown_only_changes_the_exit_code(self):
        for operation in ("ls", "get", "refs"):
            for code in (70, 0):
                result = self.result | {"operation": operation, "exitCode": code}
                VALIDATOR.validate(result)
                self.assertFalse(VALIDATOR.is_valid(result | {"unknown": []}))
        self.assertFalse(VALIDATOR.is_valid(self.result | {"exitCode": 64}))
        for gap in ("group/Orders", {"subject": "group/Orders"}, {"subject": "", "reason": "gap"}):
            self.assertFalse(VALIDATOR.is_valid(self.result | {"unknown": [gap]}))

    def test_complete_rows_allow_measured_null_but_no_unknown_fields(self):
        result = self.result | {"status": "complete", "exitCode": 0, "unknown": []}
        self.assertFalse(VALIDATOR.is_valid(result))
        row = result["data"]["rows"][0]
        del row["unknown"]
        row["fields"] = {"owner": None, "lag": 0, "online": False, "topics": ["Orders"]}
        result["data"]["matched"] = 1
        for operation in ("ls", "get", "refs"):
            VALIDATOR.validate(result | {"operation": operation})
        self.assertFalse(VALIDATOR.is_valid(result | {"unknown": self.result["unknown"]}))
        row["fields"]["topics"] = [1]
        self.assertFalse(VALIDATOR.is_valid(result))

    def test_read_suggestions_must_be_structured(self):
        action = self.result["next"][0]
        for invalid in ("rocketmq-rs get group/Orders", action["argv"], action | {"effect": "write"},
                        action | {"why": ""}, action | {"argv": ["rocketmq-rs", "rm", "group/Orders"]},
                        action | {"argv": ["another-cli", "get", "group/Orders"]}):
            with self.subTest(action=invalid):
                self.assertFalse(VALIDATOR.is_valid(self.result | {"next": [invalid]}))
        for key in ("next", "unknown", "coverage", "exitCode"):
            result = self.result.copy()
            del result[key]
            self.assertFalse(VALIDATOR.is_valid(result))

    def test_local_output_and_target_are_distinct(self):
        local = self.result | {"status": "local", "exitCode": 0, "scope": {}, "unknown": [], "next": []}
        reads = [{"method": "query_broker_lag (317)", "cost": "B"}]
        columns = [{"name": "lag", "type": "integer", "cost": "B", "reads": reads}]
        VALIDATOR.validate(local | {"data": {"columns": columns}})
        VALIDATOR.validate(local | {"data": {"plan": "B calls"}})
        self.assertFalse(VALIDATOR.is_valid(local | {"data": {"columns": columns, "plan": "B calls"}}))
        catalog = {
            "verbs": [{"name": "ls", "arguments": [], "effect": "read", "subcommands": []}],
            "arguments": [], "columns": {"groups": columns}, "units": "B = Brokers",
            "inventory": {"groups": {"plain": [], "filtered": []}},
            "exitCodes": {"0": "success"}, "defaultMaxCalls": 200,
        }
        result = local | {"operation": "catalog", "data": catalog}
        VALIDATOR.validate(result)
        del reads[0]["cost"]
        self.assertFalse(VALIDATOR.is_valid(result))
        target = local | {"operation": "show-target", "status": "complete", "data": {},
                          "scope": {"context": None, "cluster": "Main", "registered": False}}
        VALIDATOR.validate(target)
        self.assertFalse(VALIDATOR.is_valid(target | {"scope": {}}))

    def test_errors_need_consistent_status_code_and_failure(self):
        failure = {"target": "rocketmq-rs", "stage": "options", "retryable": False}
        for status, code in (("invalid", 64), ("not_found", 66), ("failed", 70), ("denied", 77)):
            result = self.result | {
                "operation": "preview", "status": status, "exitCode": code, "error": "Cannot proceed",
                "scope": {}, "data": None, "unknown": [], "next": [], "failures": [failure],
            }
            VALIDATOR.validate(result)
            for change in ({"exitCode": 0}, {"failures": []}, {"error": ""}, {"data": {}}):
                self.assertFalse(VALIDATOR.is_valid(result | change))


if __name__ == "__main__":
    unittest.main()
