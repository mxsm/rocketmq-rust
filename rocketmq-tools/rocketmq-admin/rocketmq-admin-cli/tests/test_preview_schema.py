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
import tempfile
import unittest

from jsonschema import Draft202012Validator


SCHEMA = Path(__file__).resolve().parents[1] / "schema"
EXAMPLES = SCHEMA / "examples"
CONTRACT = json.loads((SCHEMA / "rocketmq.admin-v1.schema.json").read_text(encoding="utf-8"))
VALIDATOR = Draft202012Validator(CONTRACT)


def example(name):
    return json.loads((EXAMPLES / name).read_text(encoding="utf-8"))


def preview_item(address, action, fields):
    return {
        "object": address, "action": action, "digest": "cab501", "undo": "unavailable",
        "brokers": {"a": {"fields": fields, "blocked": None}}, "usage": None,
        "notice": "Review this operation.", "reason": None, "legacyCommand": None,
        "blocked": False, "applyAvailable": True,
    }


def receipt(item):
    return {key: item[key] for key in ("object", "action", "digest", "undo")} | {
        "operationId": "aabbccdd", "brokers": {"a": {"outcome": "verified", "version": None}},
        "changed": ["a"], "unchanged": [], "uncertain": [], "stopped": None,
        "receiptSaved": True, "shutdownClean": True,
    }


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
            (["ls", "ops", "--columns"], "ls", 0),
            (["ls", "ops", "--explain"], "ls", 0),
            (["get", "op/abc", "-n", "127.0.0.1:1"], "get", 64),
            (["run", "clean-ops"], "preview", 77),
            (["new", "group/readers"], "new", 64),
            (["rm", "topic/Orders"], "rm", 64),
            (["run", "deliver"], "run", 64),
            (["run", "clean-log", "broker/a", "--apply"], "preview", 77),
            (["lab", "--from", "prod:topic/Orders"], "preview", 77),
            (["set", "prod:topic/Orders", "perm=4", "--rehearse"], "preview", 77),
            (["set", "topic/Orders", "perm=4", "--apply"], "preview", 77),
            (["set", "broker/a", "log-level=debug", "--logger", "rocketmq_broker::auth", "--for", "1m"], "set", 64),
            (["set", "broker/a", "log-level=info", "--apply"], "preview", 77),
            (["set", "group/orders", "offset=2026-12-12T02:00:00Z", "--topic", "Orders", "--apply"], "preview", 77),
            (["set", "group/orders", "offset=invalid", "--topic", "Orders"], "set", 64),
            (["set", "topic/Orders", "perm=4", "-n", "127.0.0.1:1"], "set", 64),
            (["set", "topic/Orders", "perm=9"], "set", 64),
            (["undo", "op/abc", "-n", "127.0.0.1:1"], "undo", 64),
            (["undo", "op/abc", "--apply"], "preview", 77),
            (["ls", "groups", "--columns"], "ls", 0),
            (["ls", "groups", "--explain", "--where", "lag > 10000"], "ls", 0),
            (["get", "--allow-unknown"], "get", 64),
            (["refs", "broker/broker-a"], "refs", 64),
            (["get", "group/Orders", "--at", "sample.rmqrec", "-n", "127.0.0.1:1"], "get", 64),
            (["ls", "groups", "--at", "sample.rmqrec", "--columns"], "ls", 64),
            (["why", "group/Orders", "--at", "absent.rmqrec"], "why", 70),
            (["why", "group/Orders", "--fail-on", "invalid"], "why", 64),
            (["diff", "group/Orders"], "diff", 64),
            (["tail", "topic/Orders", "--limit", "33"], "tail", 64),
            (["wait", "group/Orders", "--timeout", "1m"], "wait", 64),
            (["watch", "group/Orders", "--interval", "1s"], "watch", 64),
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

    @unittest.skipUnless(os.environ.get("ROCKETMQ_RS_BIN"), "set ROCKETMQ_RS_BIN to test a built rocketmq-rs")
    def test_private_operation_log_is_local(self):
        env = {k: v for k, v in os.environ.items() if k != "NAMESRV_ADDR" and not k.startswith("ROCKETMQ_")}
        with tempfile.TemporaryDirectory() as temp:
            contexts = str(Path(temp).resolve() / "contexts.toml")
            for args, expected in (
                (["ls", "ops"], {"rows": [], "matched": 0, "unmatched": 0}),
                (["run", "clean-ops"], {"removed": 0, "keepDays": 90}),
            ):
                with self.subTest(args=args):
                    process = subprocess.run(
                        [os.environ["ROCKETMQ_RS_BIN"], *args, "--context-file", contexts, "--output", "json"],
                        capture_output=True, env=env, timeout=15, check=True,
                    )
                    self.assertEqual(process.stderr, b"")
                    result = json.loads(process.stdout)
                    VALIDATOR.validate(result)
                    self.assertEqual(result["operation"], args[0])
                    self.assertEqual(result["status"], "local")
                    self.assertEqual(result["data"], expected)
                    self.assertFalse(VALIDATOR.is_valid(result | {"data": expected | {"extra": "value"}}))
            self.assertFalse((Path(temp) / "ops").exists())

    def test_recorded_queries_keep_one_envelope_and_a_zoned_timestamp(self):
        recorded = self.result["scope"] | {"recordedAt": "2026-12-14T02:42:00.123Z"}
        for action in ("ls", "get", "refs"):
            replay = self.result | {"operation": action, "scope": recorded}
            VALIDATOR.validate(replay)
            for value in ("", "10:42", "2026-12-14T10:42:00", 1710000000000):
                self.assertFalse(VALIDATOR.is_valid(replay | {"scope": recorded | {"recordedAt": value}}))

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

    def test_lab_and_rehearsal_keep_the_source_scope_and_exclude_live_write_receipts(self):
        envelope = example("preview-set.json")
        common = {"sourceBroker": "broker-a", "limits": "Isolated configuration only.", "advisory": False}
        ready = common | {
            "context": "lab", "contextFile": "contexts.toml", "ready": True,
            "objects": ["topic/Orders", "group/orders"],
        }
        lab = envelope | {"operation": "lab", "data": ready}
        VALIDATOR.validate(lab)
        for patch in ({"ready": False}, {"context": "prod"}, {"objects": []}, {"objects": ["prod:topic/Orders"]}):
            self.assertFalse(VALIDATOR.is_valid(lab | {"data": ready | patch}))
        change = common | {"rehearsed": True, "object": "topic/Orders", "before": {"perm": 6}, "after": {"perm": 4}}
        for patch in (
            {},
            {"object": "group/orders", "topic": "Orders", "before": None,
             "after": {"mode": "pop", "pop-share-queue-num": 1}},
            {"object": "group/orders", "topic": "Orders", "synthetic": True,
             "before": {"0": "12"}, "after": {"0": "1"}},
            {"object": "broker/broker-a", "logger": "rocketmq_broker::processor", "ttlSeconds": 60,
             "before": {"log-level": "info"}, "after": {"log-level": "debug"}},
            {"object": "broker/broker-a/config", "before": {"broker-permission": 6},
             "after": {"broker-permission": 4}, "advisory": True},
            {"before": {"order": False}, "after": {"order": True},
             "orderEntry": {"current": None, "required": 8, "matches": False}},
        ):
            VALIDATOR.validate(envelope | {"data": change | patch})
        for patch in ({"rehearsed": False}, {"before": None}, {"before": {"secret": "value"}}, {"after": {"16": "1"}},
                      {"after": {"0": 4}}, {"after": {"log-level": "trace"}}, {"after": None},
                      {"orderEntry": None}, {"orderEntry": {"current": 4, "required": 8}},
                      {"orderEntry": {"current": 4, "required": 8, "matches": False, "broker-b": 4}}):
            self.assertFalse(VALIDATOR.is_valid(envelope | {"data": change | patch}))
        for result, wrong_verb, field_name in ((lab, "set", "contextFile"), (envelope | {"data": change}, "lab", "before")):
            self.assertFalse(VALIDATOR.is_valid(result | {"scope": {}}))
            self.assertFalse(VALIDATOR.is_valid(result | {"operation": wrong_verb}))
            for field in (*common, field_name):
                data = {k: v for k, v in result["data"].items() if k != field}
                self.assertFalse(VALIDATOR.is_valid(result | {"data": data}))
            for extra in ({"operationId": "aabbccdd"}, {"applyAvailable": True}, {"limits": ""}):
                self.assertFalse(VALIDATOR.is_valid(result | {"data": result["data"] | extra}))

    def test_set_is_a_registered_preview_with_only_reviewable_fields(self):
        plan = example("preview-set.json")
        data = plan["data"]
        broker = data["brokers"]["broker-a"]
        VALIDATOR.validate(plan | {"data": data | {"applyAvailable": True}})
        old_broker = data | {"object": "broker/broker-a/config", "applyAvailable": False}
        VALIDATOR.validate(plan | {"data": old_broker})
        enabled = old_broker | {"applyAvailable": True}
        self.assertFalse(VALIDATOR.is_valid(plan | {"data": enabled}))
        VALIDATOR.validate(plan | {"data": enabled | {"runtimeOnly": True}})
        self.assertFalse(VALIDATOR.is_valid(plan | {"data": data | {"runtimeOnly": True}}))
        for bad in (
            {"applyAvailable": "yes"}, {"digest": "123"}, {"pins": "private"},
            {"brokers": {}}, {"brokers": {str(i): broker for i in range(65)}},
            {"brokers": {"broker-a": broker | {"version": 7}}},
            {"brokers": {"broker-a": broker | {"blocked": "unsupported_broker"}}},
            {"brokers": {"broker-a": broker | {"fields": {"password": {"current": None, "target": True}}}}},
            {"brokers": {"broker-a": broker | {"fields": {"order": {"current": True, "target": None}}}}},
        ):
            self.assertFalse(VALIDATOR.is_valid(plan | {"data": data | bad}))
        self.assertFalse(VALIDATOR.is_valid(plan | {"scope": {"registered": False, "context": None, "cluster": "East"}}))
        blocked = data | {
            "blocked": True, "undo": "unavailable",
            "brokers": {"broker-a": broker, "broker-b": {
                "blocked": "denied", "fields": {"perm": {"current": None, "target": 4}},
            }},
        }
        partial = plan | {
            "status": "partial", "exitCode": 70, "data": blocked,
            "unknown": [{"subject": "broker/broker-b", "reason": "Access denied"}],
        }
        VALIDATOR.validate(partial)
        self.assertFalse(VALIDATOR.is_valid(plan | {"data": blocked}))
        self.assertFalse(VALIDATOR.is_valid(partial | {"data": blocked | {"applyAvailable": True}}))
        for bad in ({"unknown": []}, {"exitCode": 0}, {"data": data}):
            self.assertFalse(VALIDATOR.is_valid(partial | bad))

    def test_undo_checks_each_field_and_keeps_unconfirmed_brokers_out_of_the_plan(self):
        envelope = example("preview-set.json") | {"operation": "undo"}
        compare = {"before": 6, "after": 4, "current": 4, "decision": "restore"}
        row = {"fields": {"perm": {"current": 4, "target": 6}}, "blocked": None}
        data = {
            "object": "topic/Orders", "topic": None, "digest": "cab501", "source": "ab12cd34",
            "brokers": {"a": row}, "comparisons": {"a": {"perm": compare}},
            "excluded": {"b": "failed", "c": "not_attempted", "d": "unchanged", "e": "unknown"},
            "queues": {}, "step": None, "reason": None, "legacyCommand": None,
            "undo": "reversible", "blocked": False, "applyAvailable": True,
        }
        VALIDATOR.validate(envelope | {"data": data})
        for bad in ({"scope": {}}, {"operation": "set"}, {"operation": "run"}):
            self.assertFalse(VALIDATOR.is_valid(envelope | {"data": data} | bad))
        for patch in (
            {"source": "ab1"}, {"source": "ab12cd3x"}, {"excluded": {"a": "verified"}},
            {"comparisons": {"a": {"password": compare}}}, {"brokers": {}}, {"blocked": True},
            {"comparisons": {"a": {"perm": compare | {"note": "private"}}}},
            {"comparisons": {"a": {"perm": compare | {"current": None}}}},
            {"comparisons": {"a": {"perm": compare | {"decision": "conflict"}}}},
        ):
            with self.subTest(patch=patch):
                self.assertFalse(VALIDATOR.is_valid(envelope | {"data": data | patch}))
        for current, decision in ((6, "skip"), (2, "conflict"), (None, "unknown")):
            result = envelope | {"data": data | {
                "brokers": {}, "comparisons": {"a": {"perm": compare | {"current": current, "decision": decision}}},
                "applyAvailable": False, "blocked": decision != "skip", "reason": "No changes to apply.",
            }}
            if decision == "unknown":
                self.assertFalse(VALIDATOR.is_valid(result))
                result.update(status="partial", exitCode=70, unknown=[{"subject": "broker/a", "reason": "No reply."}])
            VALIDATOR.validate(result)

    def test_undo_queue_shrink_requires_drain_evidence_before_restoring_reads(self):
        envelope = example("preview-set.json") | {"operation": "undo"}
        change = {"current": 16, "target": 8}
        compare = {"before": 8, "after": 16, "current": 16, "decision": "restore"}
        queues = {"start": 8, "end": 16, "unread": 12}
        data = {
            "object": "topic/Orders", "topic": None, "digest": "cab501", "source": "ab12cd34",
            "brokers": {"a": {"fields": {"write-queues": change}, "blocked": None}},
            "comparisons": {"a": {"write-queues": compare, "read-queues": compare}},
            "excluded": {}, "queues": {"a": queues}, "step": 1, "reason": None, "legacyCommand": None,
            "undo": "conditional", "blocked": False, "applyAvailable": True,
        }
        VALIDATOR.validate(envelope | {"data": data})
        final = data | {"step": 3, "brokers": {"a": {"fields": {"read-queues": change}, "blocked": None}}}
        for bad in (
            data | {"step": 2}, data | {"queues": {}}, final | {"queues": {}}, final | {"step": 1},
            final, final | {"step": None}, final | {"queues": {"a": queues | {"unread": None}}},
        ):
            self.assertFalse(VALIDATOR.is_valid(envelope | {"data": bad}))
        VALIDATOR.validate(envelope | {"data": final | {"queues": {"a": queues | {"unread": 0}}}})
        VALIDATOR.validate(envelope | {"data": final | {"blocked": True, "applyAvailable": False, "reason": "Wait."}})
        for bad in ({"unread": -1}, {"unread": 2**64}, {"start": -1}, {"end": 2**32}, {"endpoint": "raw"}):
            self.assertFalse(VALIDATOR.is_valid(envelope | {"data": data | {"queues": {"a": queues | bad}}}))
        missing = data | {"queues": {"a": queues | {"unread": None}}, "blocked": True, "applyAvailable": False}
        partial = envelope | {"status": "partial", "exitCode": 70, "unknown": [{"subject": "broker/a", "reason": "Gap."}]}
        VALIDATOR.validate(partial | {"data": missing})
        self.assertFalse(VALIDATOR.is_valid(envelope | {"data": missing}))
        self.assertFalse(VALIDATOR.is_valid(partial | {"data": missing | {"blocked": False, "applyAvailable": True}}))

    def test_set_execution_reports_only_closed_outcomes_and_never_hides_a_failure(self):
        envelope = example("preview-set.json")
        selection = {"object": "group/orders", "digest": "cab501"}
        cancelled = envelope | {"status": "cancelled", "exitCode": 130, "data": selection}
        VALIDATOR.validate(cancelled)
        VALIDATOR.validate(cancelled | {"operation": "undo"})
        verified = {"outcome": "verified", "version": 12}
        data = selection | {
            "operationId": "aabbccdd", "topic": None, "brokers": {"a": verified},
            "changed": ["a"], "unchanged": [], "uncertain": [], "stopped": None,
            "receiptSaved": True, "shutdownClean": True, "undo": "reversible",
            "undoCommand": "rocketmq-rs undo op/a",
        }
        VALIDATOR.validate(envelope | {"data": data})
        VALIDATOR.validate(envelope | {"operation": "undo", "data": data})
        wait = {"argv": ["rocketmq-rs", "wait", "prod:group/orders", "--until", "lag < 100",
                         "--hold", "2m", "--timeout", "15m"], "effect": "read", "why": "Verify recovery."}
        restored = envelope | {"operation": "undo", "data": data, "next": [wait]}
        VALIDATOR.validate(restored)
        for change in [{"operation": "set"}, {"next": [wait, wait]}, {"data": data | {"changed": []}},
                       {"next": [wait | {"effect": "preview"}]}, {"next": [wait | {"argv": wait["argv"] + ["--apply"]}]}]:
            self.assertFalse(VALIDATOR.is_valid(restored | change))
        broker = data | {"object": "broker/a/config"}
        VALIDATOR.validate(envelope | {"data": broker | {"runtimeOnly": True}})
        self.assertFalse(VALIDATOR.is_valid(envelope | {"data": broker}))
        for patch in [
            {"runtimeOnly": True}, {"operationId": "abc"}, {"brokers": {}}, {"brokers": {"a": verified | {"detail": "raw"}}},
            {"brokers": {"a": verified | {"outcome": "unknown"}}}, {"uncertain": ["b"]},
            {"receiptSaved": False}, {"shutdownClean": False}, {"undo": "unavailable"},
            {"undoCommand": "rocketmq-rs undo op/a --apply"}, {"note": "secret"},
        ]:
            self.assertFalse(VALIDATOR.is_valid(envelope | {"data": data | patch}))
        partial = envelope | {"status": "partial", "exitCode": 70}
        refused = data | {
            "brokers": {"a": verified, "b": {"outcome": "failed", "version": None}},
            "unchanged": ["b"], "stopped": "Version changed.",
        }
        VALIDATOR.validate(partial | {"data": refused})
        VALIDATOR.validate(partial | {"operation": "undo", "data": refused})
        self.assertFalse(VALIDATOR.is_valid(partial | {"data": data}))
        lost = refused | {
            "brokers": {"a": verified, "b": {"outcome": "unknown", "version": None}},
            "unchanged": [], "uncertain": ["b"],
        }
        self.assertFalse(VALIDATOR.is_valid(partial | {"data": lost}))
        self.assertFalse(VALIDATOR.is_valid(partial | {"data": lost | {"uncertain": []}}))
        self.assertFalse(VALIDATOR.is_valid(partial | {"data": refused | {"uncertain": ["b"]}}))
        VALIDATOR.validate(partial | {"data": lost, "unknown": [{"subject": "broker/b", "reason": "No reply."}]})
        self.assertFalse(VALIDATOR.is_valid(partial | {
            "data": lost, "unknown": [{"subject": "broker/b", "reason": "No reply."}], "exitCode": 75,
        }))

    def test_offset_preview_reuses_plan_evidence_and_explains_undo(self):
        envelope = example("preview-set.json")
        plan = example("plan-offset.json")["data"] | {"savedReview": None}
        rewind = {"broker": "broker-a", "queueId": 0, "from": "11800", "to": "11200", "effect": "replay"}
        same = {"broker": "broker-b", "queueId": 0, "from": "3240", "to": "3240", "effect": "unchanged"}
        data = {
            "object": "group/invoice-worker", "topic": "InvoiceIssued", "source": None, "digest": "7c14e2",
            "blocked": False, "reason": None, "applyAvailable": True, "preview": plan, "consequences": [rewind, same],
        }
        VALIDATOR.validate(envelope | {"data": data})
        skip = rewind | {"from": "11200", "to": "11800", "effect": "skip"}
        pending = plan["queues"][0] | {
            "action": "blocked", "blocker": "pending_reset", "pendingReset": True,
            "current": None, "effective": None, "delta": None,
        }
        ineligible = plan | {
            "eligible": False, "blockedQueues": 1, "rewindQueues": 0,
            "impactOffsets": None, "queues": [pending, plan["queues"][1]],
        }
        self.assertFalse(VALIDATOR.is_valid(envelope | {"data": data | {"preview": ineligible}}))
        VALIDATOR.validate(envelope | {
            "status": "partial", "exitCode": 70, "unknown": [{"subject": "broker/a", "reason": "Reset pending."}],
            "data": data | {
                "digest": None, "blocked": True, "reason": "Reset pending.", "applyAvailable": False,
                "preview": ineligible, "consequences": [],
            },
        })
        legacy = {"legacyCommand": "resetOffsetByTime"}
        unsupported = ineligible | {"queues": [
            pending | {"blocker": "unsupported_conditional", "conditional": None, "pendingReset": False},
            plan["queues"][1],
        ]}
        refused = data | legacy | {
            "digest": None, "blocked": True, "reason": "Conditional reset unavailable.", "applyAvailable": False,
            "preview": unsupported, "consequences": [],
        }
        response = envelope | {
            "status": "partial", "exitCode": 70, "unknown": [{"subject": "broker/a", "reason": refused["reason"]}],
        }
        VALIDATOR.validate(response | {"data": refused})
        self.assertFalse(VALIDATOR.is_valid(response | {"data": refused | {"preview": ineligible}}))
        self.assertFalse(VALIDATOR.is_valid(response | {"data": refused | {"legacyCommand": "updateTopic"}}))
        self.assertFalse(VALIDATOR.is_valid(envelope | {"data": data | legacy}))
        undo = data | {"source": "aabbccdd", "preview": None, "consequences": [skip]}
        VALIDATOR.validate(envelope | {"operation": "undo", "data": undo})
        for bad in (
            {"scope": {}}, {"operation": "run"}, {"operation": "undo"},
            {"scope": {"registered": False, "context": None, "cluster": "East"}},
        ):
            self.assertFalse(VALIDATOR.is_valid(envelope | {"data": data} | bad))
        for patch in (
            {"object": "topic/InvoiceIssued"}, {"topic": None}, {"source": "ab12cd34"}, {"digest": None},
            {"preview": None}, {"preview": plan | {"remoteWrites": 1}}, {"reviewFile": "private"},
            {"consequences": [skip]}, {"consequences": [rewind | {"to": -4}]},
            {"consequences": [rewind | {"queueId": 1000}]}, {"consequences": [rewind | {"address": "raw"}]},
        ):
            with self.subTest(patch=patch):
                self.assertFalse(VALIDATOR.is_valid(envelope | {"data": data | patch}))
        blocked = undo | {"digest": None, "blocked": True, "reason": "Group is online.", "applyAvailable": False}
        partial = envelope | {
            "operation": "undo", "status": "partial", "exitCode": 70,
            "unknown": [{"subject": "group/invoice-worker", "reason": "Group is online."}],
        }
        VALIDATOR.validate(partial | {"data": blocked})
        self.assertFalse(VALIDATOR.is_valid(partial | {"data": blocked, "unknown": []}))
        for patch in (
            {"source": None}, {"source": "123"}, {"digest": "7c14e2"}, {"preview": plan},
            {"reason": None}, {"blocked": False}, {"applyAvailable": True}, legacy,
        ):
            self.assertFalse(VALIDATOR.is_valid(partial | {"data": blocked | patch}))

    def test_offset_execution_preserves_three_states_and_prior_verified_queues(self):
        envelope = example("preview-set.json")
        first = {
            "broker": "a", "queueId": 0, "expectedOffset": "11800", "plannedOffset": "11200",
            "observedOffset": "11200", "applied": True, "status": "verified",
        }
        same = first | {"broker": "b", "expectedOffset": "11200", "applied": False, "status": "unchanged"}
        data = {
            "object": "group/invoice-worker", "topic": "InvoiceIssued", "source": None, "digest": "7c14e2",
            "operationId": "aabbccdd", "receiptSaved": True, "shutdownClean": True, "stopped": None,
            "queues": [first, same],
        }
        VALIDATOR.validate(envelope | {"data": data})
        VALIDATOR.validate(envelope | {"operation": "undo", "data": data | {"source": "abcd1234"}})
        noop = data | {"operationId": None, "receiptSaved": False, "queues": [same]}
        VALIDATOR.validate(envelope | {"data": noop})
        self.assertFalse(VALIDATOR.is_valid(envelope | {"data": noop | {"receiptSaved": True}}))
        for patch in (
            {"operationId": None}, {"operationId": "abc"}, {"source": "aabbccdd"}, {"queues": []},
            {"receiptSaved": False}, {"shutdownClean": False}, {"stopped": "Failed."}, {"contextFile": "private"},
        ):
            self.assertFalse(VALIDATOR.is_valid(envelope | {"data": data | patch}))
        for patch in (
            {"applied": None}, {"applied": False}, {"observedOffset": None}, {"expectedOffset": "-1"},
            {"plannedOffset": str(2**63)}, {"queueId": -1}, {"raw": "error"}, {"status": "unverified"},
        ):
            self.assertFalse(VALIDATOR.is_valid(envelope | {"data": data | {"queues": [first | patch]}}))
        for status, applied, observed, code in (
            ("not_sent", False, None, 130), ("conflict", False, "-1", 70), ("conflict", False, "11820", 70),
            ("unknown", None, None, 75), ("unknown", None, "11200", 75), ("unverified", True, None, 70),
        ):
            with self.subTest(status=status, observed=observed):
                last = first | {"broker": "b", "status": status, "applied": applied, "observedOffset": observed}
                result = envelope | {
                    "exitCode": code, "status": "cancelled" if code == 130 else "partial",
                    "unknown": [{"subject": "broker/b", "reason": "Reply lost."}] if code == 75 else [],
                }
                stopped = data | {"queues": [first, last], "stopped": "Stopped after the first queue."}
                VALIDATOR.validate(result | {"data": stopped})
                self.assertFalse(VALIDATOR.is_valid(result | {"data": stopped, "exitCode": 70 if code == 75 else 75}))
                for other in (True, False, None):
                    if other is not applied:
                        bad = stopped | {"queues": [first, last | {"applied": other}]}
                        self.assertFalse(VALIDATOR.is_valid(result | {"data": bad}))

    def test_legacy_guidance_is_blocked_and_discloses_only_the_object_kind(self):
        for verb, kind, command in (
            ("new", "user", "copyUser"), ("rm", "acl", "deleteAcl"), ("set", "ns", "updateKvConfig"),
            ("set", "topic", "updateOrderConf"), ("set", "broker", "wipeWritePerm"),
            ("run", "controller", "cleanBrokerMetadata"),
        ):
            with self.subTest(verb=verb, command=command):
                data = {
                    "object": kind, "digest": "cab501", "undo": "unavailable",
                    "blocked": True, "applyAvailable": False, "legacyCommand": command,
                }
                result = example("preview-set.json") | {"operation": verb, "data": data}
                VALIDATOR.validate(result)
                for extra in ({"object": "user/name"}, {"applyAvailable": True}, {"blocked": False},
                              {"brokers": {}}, {"legacyCommand": "updateTopic"}, {"properties": {}}):
                    self.assertFalse(VALIDATOR.is_valid(result | {"data": data | extra}))

    def test_new_and_rm_show_the_absent_side_and_typed_usage(self):
        envelope = example("preview-set.json") | {"operation": "new"}
        create = preview_item("topic/Orders", {"kind": "new", "like": "dev:topic/Source"},
                              {"perm": {"current": None, "target": 6}})
        VALIDATOR.validate(envelope | {"data": create})
        self.assertFalse(VALIDATOR.is_valid(envelope | {"data": create | {"object": "group/Orders"}}))
        for bad in ({"scope": {}}, {"operation": "rm"}, {"operation": "set"}):
            self.assertFalse(VALIDATOR.is_valid(envelope | {"data": create} | bad))
        removal = preview_item("topic/Orders", {"kind": "rm", "evenIfInUse": False},
                               {"perm": {"current": 6, "target": None}})
        usage = {
            "groups": {"readers": {"online": True, "clients": 2, "lastCommit": 1710000000000}},
            "producers": "unknown", "lastWrite": None, "recentWrite": False, "unknown": False,
        }
        removal.update(usage=usage, blocked=True, applyAvailable=False, reason="In use.")
        rm = envelope | {"operation": "rm"}
        VALIDATOR.validate(rm | {"data": removal})
        override = removal | {"action": {"kind": "rm", "evenIfInUse": True}, "blocked": False,
                              "reason": None, "applyAvailable": True}
        VALIDATOR.validate(rm | {"data": override})
        VALIDATOR.validate(rm | {"data": receipt(override)})
        for bad in ({"brokers": create["brokers"]}, {"usage": None}, {"applyAvailable": True},
                    {"usage": usage | {"producers": []}}, {"usage": usage | {"groups": {"g": {"clientId": "raw"}}}}):
            self.assertFalse(VALIDATOR.is_valid(rm | {"data": removal | bad}))
        unsupported = removal | {
            "reason": None, "usage": None, "legacyCommand": "deleteTopic",
            "brokers": {"a": {"blocked": "unsupported_broker", "fields": {}}},
        }
        VALIDATOR.validate(rm | {"data": unsupported})
        self.assertFalse(VALIDATOR.is_valid(rm | {"data": unsupported | {"blocked": False}}))
        self.assertFalse(VALIDATOR.is_valid(rm | {"data": unsupported | {"brokers": removal["brokers"]}}))

    def test_run_has_closed_metadata_for_each_one_off_operation(self):
        envelope = example("preview-set.json") | {"operation": "run"}
        private = {"send": "body", "deliver": "messageId", "lite-dispatch": "clientId"}
        for target, operation in (
            ("broker/a", {"name": "clean-cq", "topic": None}), ("broker/a", {"name": "clean-log"}),
            ("broker/a:0", {"name": "clean-topics"}), ("broker/a:1", {"name": "reset-flush-offset", "offset": 0}),
            ("broker/a", {"name": "switch-timer", "role": "F"}),
            ("broker/a", {"name": "lite-dispatch", "group": "readers", "topic": "Orders", "allClients": False}),
            ("topic/Orders", {"name": "deliver", "group": "readers"}),
            ("cluster/East", {"name": "send-check", "size": 16, "count": 1}),
            ("topic/Orders", {"name": "send", "bytes": 4, "queue": None}),
        ):
            with self.subTest(operation=operation):
                action = {"kind": "run", "operation": operation}
                item = preview_item(target, action, {})
                for data in (item, receipt(item)):
                    VALIDATOR.validate(envelope | {"data": data})
                    leaked = action | {"operation": operation | {private.get(operation["name"], "properties"): "raw"}}
                    self.assertFalse(VALIDATOR.is_valid(envelope | {"data": data | {"action": leaked}}))
        send = preview_item("broker/a", {"kind": "run", "operation": {"name": "send", "bytes": 1, "queue": 0}}, {})
        self.assertFalse(VALIDATOR.is_valid(envelope | {"data": send}))

    def test_change_execution_only_reports_unknown_for_unconfirmed_brokers(self):
        envelope = example("preview-set.json") | {"operation": "run"}
        cancelled = envelope | {"status": "cancelled", "exitCode": 130, "data": {"digest": "cab501"}}
        for verb in ("new", "rm", "run"):
            VALIDATOR.validate(cancelled | {"operation": verb})
        self.assertFalse(VALIDATOR.is_valid(cancelled | {"data": {"digest": "cab501", "request": {}}}))
        action = {"kind": "run", "operation": {"name": "send", "bytes": 3, "queue": None}}
        result = receipt(preview_item("topic/Orders", action, {}))
        brokers = result["brokers"] | {"b": {"outcome": "unchanged", "version": None}}
        VALIDATOR.validate(envelope | {"data": result | {"brokers": brokers, "unchanged": ["b"]}})
        partial = envelope | {"status": "partial", "exitCode": 70}
        unknown = [{"subject": "topic/Orders/broker/b", "reason": "Could not verify the operation."}]
        failures = [{"receiptSaved": False}, {"shutdownClean": False}]
        for outcome in ("failed", "not_attempted"):
            failed = brokers | {"b": {"outcome": outcome, "version": None}}
            failures.append({"stopped": "Stopped.", "unchanged": ["b"], "brokers": failed})
        for patch in failures:
            data = result | patch
            VALIDATOR.validate(partial | {"data": data})
            for bad in (envelope, partial | {"exitCode": 0}, partial | {"unknown": unknown}):
                self.assertFalse(VALIDATOR.is_valid(bad | {"data": data}))
        lost = result | {"uncertain": ["b"], "brokers": brokers | {"b": {"outcome": "unknown", "version": None}}}
        VALIDATOR.validate(partial | {"data": lost, "unknown": unknown})
        self.assertFalse(VALIDATOR.is_valid(partial | {"data": lost}))
        self.assertFalse(VALIDATOR.is_valid(partial | {"data": result}))

    def test_new_file_keeps_overall_digest_attempted_items_and_skipped_objects(self):
        envelope = example("preview-set.json") | {"operation": "new"}
        action = {"kind": "new", "like": None}
        topic = preview_item("topic/Orders", action, {"perm": {"current": None, "target": 6}})
        group = preview_item("group/readers", action, {"consume-enable": {"current": None, "target": True}})
        batch = {"digest": "aa44ff", "undo": "unavailable"}
        plan = batch | {"items": [topic, group], "blocked": False, "applyAvailable": True}
        VALIDATOR.validate(envelope | {"data": plan})
        for bad in ({"items": [topic]}, {"items": [topic] * 65}, {"blocked": True},
                    {"items": [topic, group | {"request": {}}]}, {"items": [topic, group | {"action": {"kind": "rm"}}]}):
            self.assertFalse(VALIDATOR.is_valid(envelope | {"data": plan | bad}))
        results = batch | {"items": [receipt(topic), receipt(group) | {"operationId": "bbbbaaaa"}], "skipped": []}
        VALIDATOR.validate(envelope | {"data": results})
        skipped = batch | {"items": [receipt(topic)], "skipped": ["group/readers"]}
        partial = envelope | {"status": "partial", "exitCode": 70, "data": skipped}
        VALIDATOR.validate(partial)
        self.assertFalse(VALIDATOR.is_valid(envelope | {"data": skipped}))
        self.assertFalse(VALIDATOR.is_valid(partial | {"operation": "rm"}))
        self.assertFalse(VALIDATOR.is_valid(partial | {"data": results}))
        unknown = [{"subject": "group/readers/broker/a", "reason": "Not confirmed."}]
        results["items"][1].update(changed=[], uncertain=["a"], brokers={"a": {"outcome": "unknown", "version": None}})
        VALIDATOR.validate(partial | {"data": results, "unknown": unknown})
        self.assertFalse(VALIDATOR.is_valid(partial | {"data": results}))

    def test_tail_is_complete_live_and_bounded(self):
        data = self.result["data"] | {"rows": [{"address": "msg/Orders@master:0#1", "different": False, "fields": {"offset": 1}}]}
        tail = self.result | {
            "operation": "tail", "status": "complete", "exitCode": 0, "unknown": [], "next": [], "data": data,
        }
        VALIDATOR.validate(tail)
        for patch in [
            {"data": data | {"rows": data["rows"] * 33}},
            {"scope": tail["scope"] | {"recordedAt": "2026-12-14T02:42:00Z"}},
            {"status": "partial", "unknown": self.result["unknown"]},
        ]:
            self.assertFalse(VALIDATOR.is_valid(tail | patch))

    def diff(self, *rows):
        source = self.result["scope"] | {"recordedAt": "2026-12-14T02:42:00.123Z"}
        target = {"context": None, "cluster": "Main", "registered": False}
        return self.result | {
            "operation": "diff", "scope": {"from": source, "to": target}, "next": [],
            "data": {"address": "group/Orders", "rows": list(rows)},
        }

    def test_diff_exit_status_follows_rows_even_with_confirmed_nulls(self):
        same = {"field": "owner", "before": None, "after": None, "status": "same"}
        changed = {"field": "lag", "broker": "broker-a", "before": 3, "after": 5, "status": "changed"}
        unknown = {"field": "online", "before": True, "after": None, "status": "unknown"}
        for rows, expected in (
            ([same], ("complete", 0)),
            ([changed], ("complete", 1)),
            ([same, changed], ("complete", 1)),
            ([unknown], ("partial", 70)),
            ([changed, unknown, same], ("partial", 70)),
        ):
            for status in ("complete", "partial"):
                for code in (0, 1, 70):
                    with self.subTest(rows=rows, status=status, code=code):
                        result = self.diff(*rows) | {
                            "status": status, "exitCode": code,
                            "unknown": self.result["unknown"] if status == "partial" else [],
                        }
                        self.assertEqual(VALIDATOR.is_valid(result), (status, code) == expected)

    def test_recorded_disable_suggests_only_scoped_local_history(self):
        row = {"field": "consume_enabled", "broker": "broker-b", "before": True, "after": False, "status": "changed"}
        result = self.diff(row) | {"status": "complete", "exitCode": 1, "unknown": []}
        hint = {"argv": ["rocketmq-rs", "ls", "ops", "--on", "east-test:group/orders"],
                "effect": "read", "why": "Look for a change."}
        scope = result["scope"] | {"to": self.result["scope"]}
        compare = result | {"scope": scope, "next": [hint]}
        VALIDATOR.validate(compare)
        for patch in ({"scope": result["scope"]}, {"scope": scope | {"to": scope["from"]}},
                      {"next": [hint | {"argv": ["rocketmq-rs", "ls", "groups"]}]},
                      {"data": compare["data"] | {"rows": [row | {"before": False, "after": True}]}}):
            self.assertFalse(VALIDATOR.is_valid(compare | patch))

    def test_diff_requires_two_scopes_and_typed_changes(self):
        interval = {"from": "2026-12-14T10:42:00+08:00", "to": "2026-12-14T02:42:10.123Z"}
        row = {
            "field": "subscriptions", "before": ["Old"], "after": ["New"], "status": "changed",
            "added": ["New"], "removed": ["Old"], "between": interval,
        }
        result = self.diff(row) | {"status": "complete", "exitCode": 1, "unknown": []}
        VALIDATOR.validate(result)
        scope = result["scope"]
        data = result["data"]
        for change in (
            {"operation": "get"}, {"next": self.result["next"]}, {"unknown": self.result["unknown"]},
            {"scope": {"from": scope["from"]}}, {"scope": scope | {"from": {}}},
            {"scope": scope | {"to": scope["to"] | {"registered": True}}}, {"scope": scope | {"other": {}}},
            {"data": data | {"address": ""}}, {"data": data | {"rows": []}}, {"data": data | {"matched": 1}},
        ):
            with self.subTest(change=change):
                self.assertFalse(VALIDATOR.is_valid(result | change))
        for change in (
            {"field": ""}, {"broker": ""}, {"before": {}}, {"after": [1]}, {"extra": True}, {"status": "drift"},
            {"added": [None]}, {"removed": "Old"}, {"between": {"from": interval["from"]}},
            {"between": interval | {"to": "10:42"}}, {"between": interval | {"extra": None}},
        ):
            with self.subTest(change=change):
                self.assertFalse(VALIDATOR.is_valid(result | {"data": data | {"rows": [row | change]}}))
        for key in ("field", "before", "after", "status"):
            missing = row.copy()
            del missing[key]
            self.assertFalse(VALIDATOR.is_valid(result | {"data": data | {"rows": [missing]}}))
        for status in ("same", "unknown"):
            other = {"field": "owner", "before": None, "after": None, "status": status}
            for key in ("added", "removed", "between"):
                invalid = self.diff(row, other | {key: row[key]})
                if status == "same":
                    invalid.update(status="complete", exitCode=1, unknown=[])
                self.assertFalse(VALIDATOR.is_valid(invalid))

    def test_why_separates_causes_from_partial_evidence(self):
        symptom = {"rule": "consume_delay", "reason": "Queues are idle.", "evidence": ["consumer_lag"]}
        cause = {
            "rule": "consumption_disabled", "topic": "Orders", "reason": "Disabled on broker-b.",
            "evidence": ["consumer_group"], "explains": [symptom],
        }
        comparison = {
            "topic": "Orders", "rule": "no_online_consumer", "metric": "online_broker_count",
            "actual": 2, "condition": "==", "threshold": 0, "unit": "count",
        }
        data = {
            "group": "Orders", "topics": ["Orders"], "skipped": [], "possibleAutoDisable": ["broker-b"],
            "causes": [cause], "ruledOut": [comparison], "ruledOutTotal": 3,
        }
        partial = self.result | {
            "operation": "why", "data": data,
            "unknown": [{"subject": "retry_queue_growing", "reason": "Orders missing broker-a"}],
        }
        complete = partial | {"status": "complete", "unknown": []}
        for result, codes in ((partial, [0, 1, 70]), (complete, [0, 1])):
            for code in codes:
                with self.subTest(status=result["status"], code=code):
                    VALIDATOR.validate(result | {"exitCode": code})
            no_cause = result | {"data": data | {"causes": []}}
            VALIDATOR.validate(no_cause | {"exitCode": 0})
            self.assertFalse(VALIDATOR.is_valid(no_cause | {"exitCode": 1}))
        self.assertFalse(VALIDATOR.is_valid(complete | {"exitCode": 70}))
        diff = {"argv": ["rocketmq-rs", "diff", "group/Orders", "--from", "flight.rmqrec@2026-12-19T12:34:56.001Z",
                         "--context", "east-test"], "effect": "read", "why": "Compare configuration."}
        incident = complete | {"exitCode": 0, "next": [diff]}
        VALIDATOR.validate(incident)
        for patch in ({"data": data | {"causes": []}}, {"scope": complete["scope"] | {"recordedAt": "2026-12-19T12:34:56Z"}},
                      {"scope": complete["scope"] | {"context": None, "registered": False}},
                      {"status": "partial", "unknown": partial["unknown"]}):
            self.assertFalse(VALIDATOR.is_valid(incident | patch))
        self.assertFalse(VALIDATOR.is_valid(self.result | {"exitCode": 1}))
        group = data | {
            "topics": [], "causes": [cause | {"topic": None, "explains": []}],
            "ruledOut": [comparison | {"topic": None}],
        }
        VALIDATOR.validate(partial | {"data": group})
        broker = {
            "broker": "broker-a", "causes": [], "ruledOutTotal": 1,
            "ruledOut": [comparison | {
                "topic": None, "rule": "dispatch_behind", "metric": "dispatch_behind_bytes",
                "actual": 128, "unit": "bytes", "condition": ">=", "threshold": 268435456,
            }],
        }
        VALIDATOR.validate(complete | {"data": broker, "exitCode": 0})
        pinned = broker | {"replicasNotChecked": ["broker_instance_inactive"]}
        VALIDATOR.validate(complete | {"data": pinned, "exitCode": 0})
        self.assertFalse(VALIDATOR.is_valid(complete | {
            "data": broker | {"replicasNotChecked": []}, "exitCode": 0,
        }))
        cluster = {
            "cluster": "prod-a", "causes": [cause | {
                "topic": None, "rule": "master_missing", "evidence": ["broker_inventory"], "explains": [],
            }], "ruledOut": [], "ruledOutTotal": 0,
        }
        follow = {
            "argv": ["rocketmq-rs", "why", "broker/broker-a", "--cluster", "prod-a"],
            "effect": "read", "why": "Inspect the Broker.",
        }
        VALIDATOR.validate(complete | {"data": cluster, "exitCode": 1, "next": [follow]})
        VALIDATOR.validate(complete | {
            "data": broker, "exitCode": 0,
            "next": [follow | {"argv": ["rocketmq-rs", "why", "broker/broker-a", "--all"]}],
        })
        for invalid in (broker | {"broker": ""}, broker | {"group": "a"}, broker | group,
                        cluster | {"cluster": ""}, cluster | broker, cluster | group):
            self.assertFalse(VALIDATOR.is_valid(complete | {"data": invalid, "exitCode": 0}))
        flag = comparison | {
            "rule": "pop_inflight_high", "metric": "uses_pop", "unit": "flag", "actual": False, "threshold": True,
        }
        VALIDATOR.validate(partial | {"data": data | {"ruledOut": [flag]}})
        for change in ({"unknown": []}, {"next": []}, {"next": partial["next"] * 2},
                       {"data": self.result["data"]}, {"operation": "ls"}):
            with self.subTest(change=change):
                self.assertFalse(VALIDATOR.is_valid(partial | change))
        for change in ({"topics": ["a", "b", "c", "d"]}, {"causes": [cause | {"explains": [cause]}]},
                       {"ruledOut": [comparison | {"actual": None}]}, {"ruledOutTotal": -1},
                       {"ruledOut": [comparison | {"actual": True}]}, {"ruledOut": [flag | {"threshold": 0}]}):
            with self.subTest(change=change):
                self.assertFalse(VALIDATOR.is_valid(partial | {"data": data | change}))

    def test_message_delivery_names_only_logical_positions(self):
        location = {"topic": "Orders", "queueId": 0, "offset": 33}
        data = {
            "group": "buyers", "message": location, "ruledOut": [], "ruledOutTotal": 0,
            "causes": [{
                "topic": None, "rule": "message_waiting", "reason": "The group has not passed this position.",
                "evidence": ["message_metadata", "consumer_lag"], "explains": [],
            }],
        }
        report = self.result | {"operation": "why", "data": data}
        VALIDATOR.validate(report)
        VALIDATOR.validate(report | {"data": data | {"message": None}})
        for item in (location | {"messageId": "opaque"}, location | {"body": "private"},
                     location | {"queueId": -1}, location | {"offset": -1}, {}, "physical-id"):
            self.assertFalse(VALIDATOR.is_valid(report | {"data": data | {"message": item}}))
        for change in ({"group": ""}, {"cluster": "west"}, {"broker": "b"}, {"messageId": "opaque"}):
            self.assertFalse(VALIDATOR.is_valid(report | {"data": data | change}))

    def test_watch_has_independent_observations_without_a_legacy_round_limit(self):
        data = {"sample": 101, "elapsedMs": 1_000_000, "rows": self.result["data"]["rows"]}
        partial = self.result | {"operation": "watch", "data": data, "next": []}
        VALIDATOR.validate(partial)
        VALIDATOR.validate(partial | {"scope": {}, "data": data | {"rows": []}})
        row = {"address": "group/Orders", "fields": {"lag": 5}, "different": False}
        complete = partial | {"status": "complete", "exitCode": 0, "unknown": [], "data": data | {"rows": [row]}}
        VALIDATOR.validate(complete)
        for change in ({"unknown": []}, {"exitCode": 0}, {"next": self.result["next"]},
                       {"event": "summary", "seq": 2, "round": 1}, {"status": "cancelled", "exitCode": 130}):
            with self.subTest(change=change):
                self.assertFalse(VALIDATOR.is_valid(partial | change))
        for change in ({"sample": 0}, {"elapsedMs": -1}, {"condition": "unknown"}, {"heldMs": 0},
                       {"rows": [{"address": "group/Orders"}]}, {"matched": 0}):
            with self.subTest(change=change):
                self.assertFalse(VALIDATOR.is_valid(partial | {"data": data | change}))
        self.assertFalse(VALIDATOR.is_valid(complete | {"scope": {}}))
        self.assertFalse(VALIDATOR.is_valid(complete | {"data": data}))

    def test_wait_condition_agrees_with_terminal_status(self):
        data = {"sample": 3, "elapsedMs": 20_000, "condition": "unknown", "heldMs": 0, "rows": []}
        unknown = self.result | {"operation": "wait", "next": [], "data": data}
        VALIDATOR.validate(unknown | {"scope": {}, "data": data | {"sample": 0}})
        for status, code, allowed in (("complete", 0, ("true",)), ("timeout", 75, ("true", "false")),
                                      ("partial", 70, ("unknown",)), ("cancelled", 130, ("true", "false", "unknown"))):
            for condition in ("true", "false", "unknown"):
                with self.subTest(status=status, condition=condition):
                    result = unknown | {
                        "status": status, "exitCode": code,
                        "unknown": unknown["unknown"] if status in ("partial", "cancelled") else [],
                        "data": data | {"condition": condition, "heldMs": 10_000 if condition == "true" else 0},
                    }
                    self.assertEqual(VALIDATOR.is_valid(result), condition in allowed)
                    if condition != "unknown":
                        self.assertFalse(VALIDATOR.is_valid(result | {"data": result["data"] | {"sample": 0}}))
                    if condition != "true":
                        self.assertFalse(VALIDATOR.is_valid(result | {"data": result["data"] | {"heldMs": 1}}))
                    if status in ("complete", "timeout"):
                        self.assertFalse(VALIDATOR.is_valid(result | {"scope": {}}))
        VALIDATOR.validate(unknown | {"status": "cancelled", "exitCode": 130, "scope": {}, "unknown": []})
        for change in ({"exitCode": 0}, {"unknown": []}, {"operation": "ls"}, {"operation": "watch"}):
            with self.subTest(change=change):
                self.assertFalse(VALIDATOR.is_valid(unknown | change))
        for key in data:
            missing = data.copy()
            del missing[key]
            self.assertFalse(VALIDATOR.is_valid(unknown | {"data": missing}))
        for change in ({"sample": -1}, {"elapsedMs": 1.5}, {"heldMs": -1}, {"condition": False}, {"extra": 1}):
            self.assertFalse(VALIDATOR.is_valid(unknown | {"data": data | change}))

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
            "exitCodes": {"0": "success", "1": "cause found"}, "defaultMaxCalls": 200,
        }
        result = local | {"operation": "catalog", "data": catalog}
        VALIDATOR.validate(result)
        del reads[0]["cost"]
        self.assertFalse(VALIDATOR.is_valid(result))
        target = local | {"operation": "show-target", "status": "complete", "data": {},
                          "scope": {"context": None, "cluster": "Main", "registered": False}}
        VALIDATOR.validate(target)
        self.assertFalse(VALIDATOR.is_valid(target | {"scope": {}}))
        stamped = target["scope"] | {"recordedAt": "2026-12-14T02:42:00.123Z"}
        self.assertFalse(VALIDATOR.is_valid(target | {"scope": stamped}))

    def test_temporary_logger_requires_an_exact_module_and_verified_expiry(self):
        scope = {"context": "prod", "cluster": "East", "registered": True}
        common = self.result | {
            "operation": "set", "status": "complete", "exitCode": 0, "scope": scope, "unknown": [], "next": [],
        }
        change = {
            "object": "broker/a", "field": "log-level", "current": "info", "logger": "rocketmq_broker::processor",
            "level": "debug", "ttlSeconds": 60, "undo": "unavailable", "notice": "Whole filter.", "digest": "aabcde",
        }
        preview = change | {"applyAvailable": True, "reason": None}
        VALIDATOR.validate(common | {"data": preview})
        VALIDATOR.validate(common | {"data": preview | {"applyAvailable": False, "reason": "Active"}})
        for patch in (
            {"object": "broker/a/config"}, {"logger": "rocketmq_broker::auth"}, {"logger": "other"},
            {"ttlSeconds": 59}, {"ttlSeconds": 901}, {"level": "trace"}, {"undo": "conditional"},
            {"applyAvailable": False}, {"operationId": "8ace34ab"}, {"reason": "Disabled"},
        ):
            self.assertFalse(VALIDATOR.is_valid(common | {"data": preview | patch}), patch)
        receipt = change | {
            "operationId": "8ace34ab", "result": "verified", "expiresAtMillis": "1797672960000",
            "receiptSaved": True, "shutdownClean": True, "reason": None,
        }
        VALIDATOR.validate(common | {"data": receipt})
        for patch in ({"result": "unknown"}, {"expiresAtMillis": None}, {"expiresAtMillis": 123},
                      {"receiptSaved": False}, {"reason": "Missing"}, {"holder": "remote"}):
            self.assertFalse(VALIDATOR.is_valid(common | {"data": receipt | patch}), patch)
        partial = common | {"status": "partial", "exitCode": 70}
        VALIDATOR.validate(partial | {"data": receipt | {"shutdownClean": False}})
        failure = receipt | {"reason": "Unverified", "result": "unknown", "expiresAtMillis": None}
        unknown = partial | {"data": failure, "unknown": self.result["unknown"]}
        VALIDATOR.validate(unknown)
        self.assertFalse(VALIDATOR.is_valid(unknown | {"unknown": []}))
        self.assertFalse(VALIDATOR.is_valid(unknown | {"data": failure | {"expiresAtMillis": "1797672960000"}}))
        refused = common | {
            "status": "denied", "exitCode": 77, "data": failure | {"result": "failed"}, "error": "Denied",
            "failures": [{"target": "rocketmq-rs", "stage": "authorization", "retryable": False}],
        }
        VALIDATOR.validate(refused)
        self.assertFalse(VALIDATOR.is_valid(refused | {"data": receipt}))
        VALIDATOR.validate(common | {"status": "cancelled", "exitCode": 130,
                                     "data": {"object": "broker/a", "digest": "aabcde"}})

    def test_group_history_only_suggests_a_preview_with_an_unambiguous_id(self):
        row = {"address": "op/7", "different": False, "fields": {
            "context": "prod", "cluster": "East", "object": "group/orders", "note": "",
            "change": "consume-enable=false on broker-b", "result": "verified",
            "started": "2026-12-19T12:34:56Z", "brokers": 1,
        }}
        args = ["rocketmq-rs", "undo", "op/7e91a0ff"]
        hint = {"argv": args, "why": "Review the inverse.", "effect": "preview"}
        local = self.result | {"status": "local", "exitCode": 0, "scope": {}, "unknown": [], "next": [hint],
                               "data": {"rows": [row], "matched": 1, "unmatched": 0}}
        for tail in ([], ["--context-file", "a b/config.toml"], ["--context-file=-odd"]):
            VALIDATOR.validate(local | {"next": [hint | {"argv": args + tail}]})
        for change in ({"effect": "read"}, {"effect": "write"}, {"argv": args[:2] + ["op/7"]},
                       {"argv": args + ["--apply"]}, {"argv": args + ["--context-file", "--apply"]},
                       {"argv": ["rocketmq-rs", "rm", "group/orders"]}):
            self.assertFalse(VALIDATOR.is_valid(local | {"next": [hint | change]}))
        self.assertFalse(VALIDATOR.is_valid(self.result | {"next": [hint]}))
        for data in ({"rows": [], "matched": 0, "unmatched": 0}, {"plan": "Would fetch queues"},
                     {"rows": [row], "matched": 0, "unmatched": 0}):
            self.assertFalse(VALIDATOR.is_valid(local | {"data": data}))
        for fields in ({"object": "topic/orders"}, {"result": "partial"}, {"change": "retry-max-times=4 on broker-b"}):
            rows = [row | {"fields": row["fields"] | fields}]
            self.assertFalse(VALIDATOR.is_valid(local | {"data": local["data"] | {"rows": rows}}))
        target = self.result | {"operation": "show-target", "status": "complete", "exitCode": 0, "unknown": [], "data": {}}
        self.assertFalse(VALIDATOR.is_valid(target | {"next": [hint]}))

    def test_operation_list_uses_short_addresses_and_closed_results(self):
        local = self.result | {"status": "local", "exitCode": 0, "scope": {}, "unknown": [], "next": []}
        fields = {
            "context": "prod", "cluster": "East", "object": "group/orders", "note": "patch broker-a",
            "change": "consume-enable=false on broker-a,broker-b",
            "result": "result unknown", "started": "2026-12-19T12:34:56Z", "brokers": 2,
        }
        row = {"address": "op/7e91", "different": False, "fields": fields}
        for key in ("verified", "partial", "result unknown"):
            data = {"rows": [row | {"fields": fields | {"result": key}}], "matched": 1, "unmatched": 0}
            VALIDATOR.validate(local | {"data": data})
        for changed in (row | {"address": "op/x"}, row | {"fields": fields | {"result": "assumed"}}):
            data = {"rows": [changed], "matched": 1, "unmatched": 0}
            self.assertFalse(VALIDATOR.is_valid(local | {"data": data}))

        temporary = fields | {
            "object": "broker/a", "brokers": 1, "result": "restored automatically", "field": "log-level",
            "runtime_only": True, "logger": "rocketmq_broker::processor", "before": None, "level": "debug",
            "ttl_seconds": 60, "expires_at_millis": 1797672960000, "expires_at": "2026-12-19T09:36:00Z",
        }
        for patch, valid in (({}, True), ({"result": "unknown"}, False), ({"ttl_seconds": 0}, False),
                             ({"field": "perm"}, False), ({"expires_at_millis": None}, False)):
            data = {"rows": [row | {"fields": temporary | patch}], "matched": 1, "unmatched": 0}
            self.assertEqual(VALIDATOR.is_valid(local | {"data": data}), valid)

    def test_errors_need_consistent_status_code_and_failure(self):
        failure = {"target": "rocketmq-rs", "stage": "options", "retryable": False}
        for status, code in (("invalid", 64), ("not_found", 66), ("failed", 70), ("denied", 77)):
            result = self.result | {
                "operation": "preview", "status": status, "exitCode": code, "error": "Cannot proceed",
                "scope": {}, "data": None, "unknown": [], "next": [], "failures": [failure],
            }
            VALIDATOR.validate(result)
            VALIDATOR.validate(result | {"operation": "lab"})
            if status in ("invalid", "failed"):
                VALIDATOR.validate(result | {"operation": "diff"})
            for change in ({"exitCode": 0}, {"failures": []}, {"error": ""}, {"data": {}}):
                self.assertFalse(VALIDATOR.is_valid(result | change))


if __name__ == "__main__":
    unittest.main()
