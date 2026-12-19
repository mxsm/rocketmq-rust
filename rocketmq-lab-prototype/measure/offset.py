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

"""Exercise a real TIME rewind on two queues in the private, disposable lab."""

import json
import os
import pty
import re
import select
import subprocess
import time
import uuid
from datetime import UTC, datetime


# Queue ID, original commit, expected lower bound for the same instant.
_MOVES = ((0, 2, 1), (1, 1, 0))


def _require(ok, reason):
    if not ok:
        raise RuntimeError(f"Offset measurement failed: {reason}")


def _request(lab, code, fields, body=b""):
    result, header, _ = lab.rpc(lab.addr, code, fields, body)
    _require(result == 0, f"Broker request {code} returned {result}")
    return header.get("extFields") or {}


def _send(lab, topic, queue, offset):
    fields = {
        "producerGroup": "LabRewindProducer",
        "topic": topic,
        "defaultTopic": "TBW102",
        "defaultTopicQueueNums": 2,
        "queueId": queue,
        "sysFlag": 0,
        "bornTimestamp": time.time_ns() // 1_000_000,
        "flag": 0,
        "properties": f"UNIQ_KEY\x01{uuid.uuid4().hex.upper()}\x02",
    }
    receipt = _request(lab, 10, fields, b"lab-rewind")
    _require(
        (receipt["queueId"], receipt["queueOffset"]) == (str(queue), str(offset)),
        "unexpected message placement",
    )


def _read(lab, topic, group, queue, expected):
    # A normal query can see a temporary reset. Check the committed table as
    # well, explicitly disabling the fallback to zero for a missing commit.
    query = {"topic": topic, "consumerGroup": group, "queueId": queue, "setZeroIfNotFound": "false"}
    consumer = _request(lab, 14, query)
    table = _request(lab, 14, {**query, "offsetPlanProbe": "v1"})
    _require(consumer["offset"] == table["offset"] == str(expected), f"queue {queue} readback")
    proof = json.loads(table["offsetPlanProof"])
    _require(
        proof["source"] == "offset_table"
        and proof["conditional"] == "338-v1"
        and (proof["broker"], proof["cluster"]) == (lab.broker, lab.cluster)
        and (proof["topic"], proof["group"], proof["queueId"]) == (topic, group, queue),
        "unexpected offset source",
    )
    return int(table["offset"]), proof


def _seed(lab, topic, group):
    _send(lab, topic, 0, 0)
    # Separate the first append from the next by at least one store clock
    # tick. Use the Broker's actual queue 1 timestamp for the rewind.
    time.sleep(0.002)
    _send(lab, topic, 1, 0)
    _send(lab, topic, 0, 1)
    times = {}
    for queue, before, _ in _MOVES:
        _request(lab, 15, {"topic": topic, "consumerGroup": group, "queueId": queue, "commitOffset": before})
        deadline = time.monotonic() + 10
        while True:
            _, proof = _read(lab, topic, group, queue, before)
            indexed = (proof["minimum"], proof["maximum"]) == (0, before)
            if indexed and proof["minimumTimestamp"] is not None:
                times[queue] = proof["minimumTimestamp"]
                break
            _require(time.monotonic() < deadline, "consume queue was not indexed")
            time.sleep(0.05)
    _require(0 < times[0] < times[1], "store timestamps did not straddle the rewind")
    return times[1]


def _confirm(lab, args, topic, group, digest):
    """Approve just the previously checked plan. Never retry a write."""
    master, slave = pty.openpty()
    try:
        with subprocess.Popen(
            [lab.exe, *args, "--apply", "--output", "json"],
            cwd=lab.root,
            env=lab.env,
            stdin=slave,
            stderr=slave,
            stdout=subprocess.PIPE,
        ) as child:
            try:
                deadline = time.monotonic() + 30
                prompt = bytearray()
                while b" to apply: " not in prompt:
                    _require(child.poll() is None, "CLI exited before confirmation")
                    _require(time.monotonic() < deadline and len(prompt) < 65536, "missing prompt")
                    if select.select([master], [], [], 0.2)[0]:
                        prompt.extend(os.read(master, 4096))
                lines = prompt.decode().splitlines()
                phrase = f"{group} {digest}"
                target = f"{lab.name}    {lab.cluster}    group/{group}    topic/{topic}"
                _require(target in lines, "confirmation target changed")
                rows = [f"  {lab.broker}[{q}]  {a} -> {b}  replay [{b}, {a})" for q, a, b in _MOVES]
                _require([line for line in lines if " -> " in line] == rows, "confirmation rows changed")
                _require(lines[-1] == f"Type {phrase} to apply: ", "confirmation digest changed")
                os.write(master, (phrase + "\n").encode("ascii"))
                stdout, _ = child.communicate(timeout=45)
                _require(child.returncode == 0, f"apply exited {child.returncode}")
                return json.loads(stdout)
            finally:
                if child.poll() is None:
                    child.kill()
    finally:
        os.close(slave)
        os.close(master)


def _result(lab, envelope, topic, group):
    _require(
        envelope["schema"] == "rocketmq.admin/v1"
        and envelope["operation"] == "set"
        and envelope["status"] == "complete"
        and envelope["exitCode"] == 0
        and envelope["scope"] == {"context": lab.name, "cluster": lab.cluster, "registered": True},
        "unexpected CLI result",
    )
    data = envelope["data"]
    _require(data["object"] == f"group/{group}" and data["topic"] == topic, "wrong target")
    return data


def measure(lab) -> dict:
    """Return comparable receipt and readback values without per-run identities."""
    _require(lab.name == "lab" and lab.env.get("NAMESRV_ADDR") == lab.ns, "invalid lab context")
    for endpoint in (lab.ns, lab.addr):
        host, _, port = endpoint.partition(":")
        _require(host == "127.0.0.1" and port.isdecimal() and 1024 < int(port) <= 65535, "nonlocal lab")

    suffix = uuid.uuid4().hex[:12]
    topic, group = "LabRewindTopic" + suffix, "LabRewindGroup" + suffix
    created = lab.apply("new", f"{lab.name}:topic/{topic}", "read-queues=2", "write-queues=2")
    _require(created["data"]["changed"] == [lab.broker], "Topic creation")
    lab.wait_route(topic)
    created = lab.apply("new", f"{lab.name}:group/{group}", "consume-enable=true")
    _require(created["data"]["changed"] == [lab.broker], "group creation")

    millis = _seed(lab, topic, group)
    instant = datetime.fromtimestamp(millis / 1000, UTC).isoformat(timespec="milliseconds")
    args = ("set", f"{lab.name}:group/{group}", f"offset={instant}", "--topic", topic)
    plan = _result(lab, lab.run(*args), topic, group)
    digest = plan["digest"]
    expected = [
        {"broker": lab.broker, "queueId": q, "from": str(a), "to": str(b), "effect": "replay"}
        for q, a, b in _MOVES
    ]
    _require(
        plan["applyAvailable"]
        and not plan["blocked"]
        and re.fullmatch("[0-9a-f]{6}", digest)
        and plan["preview"]["timestampMillis"] == str(millis)
        and plan["consequences"] == expected,
        "unexpected TIME preview",
    )
    receipt = _result(lab, _confirm(lab, args, topic, group, digest), topic, group)
    _require(
        receipt["digest"] == digest
        and receipt["receiptSaved"]
        and receipt["shutdownClean"]
        and receipt["stopped"] is None
        and re.fullmatch("[0-9a-f]{8}", receipt["operationId"])
        and len(receipt["queues"]) == len(_MOVES),
        "incomplete receipt",
    )
    rows = []
    for (q, before, after), row in zip(_MOVES, receipt["queues"], strict=True):
        _require(
            row["broker"] == lab.broker
            and row["queueId"] == q
            and row["applied"] is True
            and row["status"] == "verified"
            and row["expectedOffset"] == str(before)
            and row["plannedOffset"] == row["observedOffset"] == str(after),
            f"queue {q} was not verified",
        )
        observed, _ = _read(lab, topic, group, q, after)
        rows.append({"queue": q, "before": before, "after": observed, "status": row["status"]})
    return {"offset": rows}
