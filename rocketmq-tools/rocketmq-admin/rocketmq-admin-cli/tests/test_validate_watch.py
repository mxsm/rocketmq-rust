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

"""Regression cases for the bounded standard-library watch consumer."""

import copy
import io
import json
from pathlib import Path
import runpy
import unittest


ROOT = Path(__file__).resolve().parents[1]
CHECK = runpy.run_path(str(ROOT / "examples" / "validate_watch.py"))
TEXT = (ROOT / "schema" / "examples" / "watch-lag.ndjson").read_bytes()
EVENTS = list(map(json.loads, TEXT.splitlines()))


def encode(records):
    return b"".join(json.dumps(record).encode() + b"\n" for record in records)


def steady(queues, sources, rows, *, omitted=0, probes=0, rounds=2):
    """A window with constant values. Omitted is lag outside the three displayed rows."""
    total = str(omitted + sum(lag for _, _, lag in rows))
    records = [copy.deepcopy(EVENTS[0]) for _ in range(rounds)] + [copy.deepcopy(EVENTS[-1])]
    for i, event in enumerate(records):
        event.update(seq=i + 1, round=min(i + 1, rounds))
        event["coverage"].update(observedSources=sources, expectedSources=sources)
        if i < rounds:
            event["data"].update(
                startedMs=i * 10000, scheduledMs=i * 10000, sourceSkewMs=0,
                expectedQueues=str(queues), observedQueues=queues,
                attempted=sources + 3 + probes, succeeded=sources + 3 + probes,
                totalLag=total, observedLag=total, lagDelta="0" if i else None)
    records[-1]["data"].update(
        rounds=rounds, completeRounds=rounds, recordedRounds=rounds, windowMs=(rounds - 1) * 10000,
        firstTotalLag=total, totalLag=total, lagDelta="0", trend="steady",
        samples=[{k: event[k] for k in ("round", "status", "coverage", "data")} for event in records[:-1]],
        rows=[dict(broker=broker, queueId=q, firstLag=str(lag), lag=str(lag), lagDelta="0",
                   trend="steady", grewEveryInterval=False, values=[str(lag)] * rounds)
              for broker, q, lag in rows])
    return encode(records)


class WatchStreamTests(unittest.TestCase):
    def reject(self, data):
        with self.assertRaises(ValueError):
            CHECK["validate"](io.BytesIO(data))

    def test_scene_eight(self):
        result = CHECK["validate"](io.BytesIO(TEXT))
        self.assertEqual(result["data"]["totalLag"], "940")
        self.assertEqual(result["data"]["rows"][1]["lagDelta"], "720")

    def test_requires_one_final_record_and_eof(self):
        for stream in [b"", encode(EVENTS[:-1]), encode(EVENTS + EVENTS[-1:]), TEXT.rstrip(),
                       TEXT + b"\n", TEXT + b"{}", encode(EVENTS + EVENTS[:1])]:
            self.reject(stream)

    def test_order_scope_and_types(self):
        for index, key, value in [(2, "seq", 2), (2, "seq", 5), (0, "seq", True), (0, "round", 0),
                                  (1, "operation", "doctor"), (3, "scope", {"context": "different"}),
                                  (-1, "round", 5), (-1, "exitCode", 70), (-1, "exitCode", False)]:
            records = copy.deepcopy(EVENTS)
            records[index][key] = value
            self.reject(encode(records))
        self.reject(encode(EVENTS[:2] + EVENTS[1:]))
        self.reject(encode(EVENTS[:1] + EVENTS[2:3] + EVENTS[1:2] + EVENTS[3:]))
        self.reject(TEXT.replace(b'"seq":1', b'"seq":1,"seq":1', 1))
        self.reject(b'{"schema":"rocketmq.admin/v1"}\n')
        self.reject(TEXT.replace(b'"context":"east-test"', b'"context":null'))

    def test_counts_evidence_and_outcomes(self):
        for key, wrong in [("rounds", 7), ("completeRounds", 5), ("missingRounds", 1),
                           ("recordedRounds", 7), ("windowMs", 49000), ("totalLag", "0"),
                           ("lagDelta", "60"), ("trend", "rising")]:
            records = copy.deepcopy(EVENTS)
            records[-1]["data"][key] = wrong
            self.reject(encode(records))
        for state, code in [("partial", 70), ("cancelled", 130), ("snapshot_only", 0)]:
            records = copy.deepcopy(EVENTS)
            records[-1].update(status=state, exitCode=code)
            self.reject(encode(records))
        for key, wrong in [("startedMs", 0), ("scheduledMs", 0), ("gap", "missed_slot"),
                           ("succeeded", 0), ("observedQueues", 1), ("failureCount", True)]:
            records = copy.deepcopy(EVENTS)
            records[1]["data"][key] = wrong
            records[-1]["data"]["samples"][1]["data"][key] = wrong
            self.reject(encode(records))
        records = copy.deepcopy(EVENTS)
        records[-1]["data"]["rows"][0]["grewEveryInterval"] = True
        self.reject(encode(records))

    def test_repeated_claims_cannot_hide_a_changed_scope_or_overcount(self):
        for section, change in [
            ("coverage", {"expectedSources": 1, "observedSources": 1}),
            ("data", {"expectedQueues": "9", "observedQueues": 9}),
            ("data", {"attempted": 134, "succeeded": 134}),
        ]:
            records = copy.deepcopy(EVENTS)
            records[2][section].update(change)
            records[-1]["data"]["samples"][2][section].update(change)
            self.reject(encode(records))
        records = copy.deepcopy(EVENTS)
        records[-1]["data"]["rows"][0]["values"][1] = "301"
        self.reject(encode(records))

    def test_nested_fields_and_business_scope(self):
        for path in [("data",), ("data", "rows", 0), ("data", "samples", 0)]:
            records = copy.deepcopy(EVENTS)
            target = records[-1]
            for key in path:
                target = target[key]
            target["unexpected"] = False
            self.reject(encode(records))
        for section in ["data", "coverage"]:
            records = copy.deepcopy(EVENTS)
            for item in [records[1], records[-1]["data"]["samples"][1]]:
                item[section]["unexpected"] = True
            self.reject(encode(records))
        for field, value in [("topic", "%RETRY%orders"), ("topic", "%DLQ%orders"),
                             ("context", "_prod"), ("context", "a" * 65), ("context", "a%b")]:
            records = copy.deepcopy(EVENTS)
            for item in records:
                item["scope"][field] = value
            self.reject(encode(records))
        records = copy.deepcopy(EVENTS)
        for item in records:
            item["scope"].update(context="A" * 64, group="billing%east", topic="ns%RETRY%orders")
        CHECK["validate"](io.BytesIO(encode(records)))

    def test_feasible_layout_order_and_lag(self):
        records = copy.deepcopy(EVENTS)
        records[-1]["data"]["rows"].reverse()
        self.reject(encode(records))
        for stream in [
            steady(1, 2, []),
            steady(2, 1, [("a", 0, 2), ("b", 0, 1)]),
            steady(10, 2, [("a", 9, 1)]),
            steady(10, 2, [("a", 4, 4), ("b", 5, 3)]),
            steady(1, 1, [("a", 0, 0)]),
            steady(4, 1, [("a", 0, 1), ("a", 1, 2)]),
            steady(4, 2, [("b", 0, 1), ("a", 0, 1)]),
            steady(4, 1, [("a", 1, 1), ("a", 0, 1)]),
            steady(4, 1, [], omitted=1),
            steady(4, 1, [("a", 1, 2), ("a", 2, 1)], omitted=1),
            steady(3, 1, [("a", 0, 3), ("a", 1, 2), ("a", 2, 1)], omitted=1),
            steady(4, 1, [("a", 0, 3), ("a", 1, 2), ("a", 2, 1)], omitted=2),
            steady(1, 1, [("a", 0, 2**63)]),
        ]:
            self.reject(stream)

    def test_adjacent_zero_commit_evidence(self):
        def drop(queues, before, after, other=()):
            # Q0 falls from 5 to 1. Other displayed queues stay positive.
            rows = [("a", 0, 5)] + [("a", q, lag) for q, lag in enumerate(other, 1)]
            records = list(map(json.loads, steady(queues, 1, rows, probes=before).splitlines()))
            summary = records[-1]["data"]
            end = str(1 + sum(other))
            for sample in [records[1], summary["samples"][1]]:
                sample["data"].update(observedLag=end, totalLag=end, lagDelta="-4",
                                      attempted=4 + after, succeeded=4 + after)
            summary.update(totalLag=end, lagDelta="-4", trend="recovering")
            summary["rows"][0].update(lag="1", lagDelta="-4", trend="recovering", values=["5", "1"])
            return encode(records)

        # A positive lag with one probe means a zero commit. If the commit
        # is still zero, the drop proves a backward broker offset.
        for stream in [drop(1, 1, 1), drop(2, 1, 1), drop(2, 3, 3), drop(3, 3, 3, (3, 2))]:
            self.reject(stream)
        # The commit may have advanced, or a different queue needed the probe.
        for stream in [drop(1, 1, 0), drop(2, 3, 2), drop(2, 2, 2), drop(2, 1, 1, (2,))]:
            CHECK["validate"](io.BytesIO(stream))

    def test_hidden_zero_commit_cannot_explain_a_falling_subtotal(self):
        # Q0..2 rise from 1 to 3, Q3 falls from 2 to 1. An optional Q4
        # contributes zero lag and two zero-offset checks throughout.
        for queues, probes in [(4, 4), (5, 6)]:
            stream = steady(queues, 1, [("a", q, 1) for q in range(3)], omitted=2, probes=probes)
            records = list(map(json.loads, stream.splitlines()))
            summary = records[-1]["data"]
            for row in summary["rows"]:
                row.update(lag="3", lagDelta="2", trend="rising", grewEveryInterval=True, values=["1", "3"])
            summary.update(totalLag="10", lagDelta="5", trend="rising")
            for sample in [records[1], summary["samples"][1]]:
                sample["data"].update(observedLag="10", totalLag="10", lagDelta="5")
            self.reject(encode(records))
            # One fewer check allows Q3's commit to advance from zero.
            for sample in [records[1], summary["samples"][1]]:
                sample["data"].update(attempted=4 + probes - 1, succeeded=4 + probes - 1)
            CHECK["validate"](io.BytesIO(encode(records)))

    def test_tied_queues_respect_known_key_order(self):
        for stream in [
            steady(4, 1, [("a", q, 1) for q in (1, 2, 3)], omitted=1),
            steady(4, 2, [("a", 0, 1), ("a", 2, 1), ("b", 0, 1)], omitted=1),
            steady(5, 1, [("a", q, 2) for q in (0, 1, 3)], omitted=4),
        ]:
            self.reject(stream)
        for stream in [
            steady(4, 1, [("a", q, 1) for q in (0, 1, 2)], omitted=1),
            # The last unseen queue could belong to broker B.
            steady(4, 2, [("a", 0, 1), ("b", 0, 1), ("b", 1, 1)], omitted=1),
            # Q2 can be below the cutoff while Q4 ties.
            steady(5, 1, [("a", q, 2) for q in (0, 1, 3)], omitted=3),
        ]:
            CHECK["validate"](io.BytesIO(stream))

    def test_hidden_peak_is_limited_only_on_a_net_change_tie(self):
        # A flat fourth queue can have a much higher peak than the rising three.
        stream = steady(4, 1, [("a", q, 1) for q in range(3)], omitted=100)
        records = list(map(json.loads, stream.splitlines()))
        summary = records[-1]["data"]
        for row, delta in zip(summary["rows"], [3, 2, 1]):
            row.update(lag=str(1 + delta), lagDelta=str(delta), trend="rising",
                       grewEveryInterval=True, values=["1", str(1 + delta)])
        for net in [6, 7, 8]:
            end = str(103 + net)
            for sample in [records[1], summary["samples"][1]]:
                sample["data"].update(observedLag=end, totalLag=end, lagDelta=str(net))
            summary.update(totalLag=end, lagDelta=str(net), trend="rising")
            if net == 6:
                CHECK["validate"](io.BytesIO(encode(records)))
            else:
                self.reject(encode(records))

    def test_zero_verification_costs_and_capacity(self):
        for stream in [
            steady(1, 1, [], probes=1),
            steady(10, 2, [], probes=128),
            steady(2, 1, [("a", 0, 1)], probes=4),
            steady(65, 1, [], probes=130),
            steady(1, 1, [("a", 0, 2**63 - 1)]),
            steady(4, 1, [("a", q, 2**63 - 2) for q in range(3)], omitted=2**63 - 1),
            steady(4, 1, [("a", q, 2**63 - 1) for q in range(3)], omitted=2**63 - 1, probes=3),
            steady(4, 1, [("a", q, 2**63 - 1) for q in range(3)], omitted=2**63, probes=4),
        ]:
            self.reject(stream)

    def test_valid_windows_at_limits(self):
        maximum = 2**63 - 1
        for stream in [
            steady(1, 1, []), steady(1, 1, [], probes=2),
            steady(64, 64, [], probes=128, rounds=60),
            steady(10, 2, [("b", 8, 7), ("a", 0, 6), ("b", 0, 1)]),
            steady(3, 1, [("a", 0, 3), ("a", 1, 2), ("a", 2, 1)]),
            steady(4, 1, [("a", 0, 3), ("a", 1, 2), ("a", 2, 1)], omitted=1),
            steady(10, 2, [("a", 0, maximum)], probes=1),
            steady(4, 1, [("a", q, maximum) for q in range(3)], omitted=maximum, probes=4),
            steady(10000, 64, [("a", q, maximum) for q in range(3)],
                   probes=128, omitted=9997 * (maximum - 1) + 125),
        ]:
            CHECK["validate"](io.BytesIO(stream))

    def test_size_and_round_limits(self):
        self.reject(b" " * CHECK["MAX_LINE"] + TEXT)
        records = [dict(EVENTS[0], seq=i, round=i) for i in range(1, 62)]
        self.reject(encode(records))
        self.reject(b"".join(b" " * 60000 + encode([record]) for record in records[:9]))


if __name__ == "__main__":
    unittest.main()
