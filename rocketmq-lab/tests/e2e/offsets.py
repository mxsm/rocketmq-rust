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

"""Exercise all real queues, including the interactive conditional-write path."""

import json
import os
import pty
import re
import secrets
import select
import subprocess
import time

from cluster import BROKERS, CLUSTER, GROUP, SECOND, TOPIC, check, parent_guard, response, stop


QUEUES = [(broker, queue) for broker in BROKERS for queue in (0, 1)]
ARGS = ("set", f"prod:group/{GROUP}", "offset=2020-01-01T00:00:00Z", "--topic", TOPIC)


def seed(cluster):
    for broker, queue in QUEUES:
        receipt = cluster.rpc(broker, 10, {
            "producerGroup": "FixtureProducer", "topic": TOPIC, "defaultTopic": "TBW102",
            "defaultTopicQueueNums": 2, "queueId": queue, "sysFlag": 0, "flag": 0,
            "bornTimestamp": time.time_ns() // 1_000_000,
            "properties": f"UNIQ_KEY\x01{secrets.token_hex(16).upper()}\x02",
        }, b"fixture")
        check((receipt["queueId"], receipt["queueOffset"]) == (str(queue), "0"), "Unexpected message placement")
        cluster.rpc(broker, 15, {"topic": TOPIC, "consumerGroup": GROUP, "queueId": queue, "commitOffset": 1})
    return read(cluster, "1", await_index=True)


def read(cluster, expected, *, await_index=False):
    """Prove both the consumer-visible value and the committed table, with no fallback to zero."""
    values = {}
    for broker, queue in QUEUES:
        query = {"topic": TOPIC, "consumerGroup": GROUP, "queueId": queue, "setZeroIfNotFound": "false"}
        visible = cluster.rpc(broker, 14, query)
        deadline = time.monotonic() + 10
        while True:
            table = cluster.rpc(broker, 14, dict(query, offsetPlanProbe="v1"))
            proof = json.loads(table["offsetPlanProof"])
            check(proof["source"] == "offset_table" and proof["conditional"] == "338-v1"
                  and (proof["broker"], proof["cluster"]) == (broker, CLUSTER)
                  and (proof["topic"], proof["group"], proof["queueId"]) == (TOPIC, GROUP, queue),
                  "Offset proof does not identify the fixture")
            # The Broker only looks up the minimum timestamp for a commit
            # above the minimum and without a pending reset. It is absent at zero.
            if not await_index or proof["minimumTimestamp"] is not None:
                break
            check(time.monotonic() < deadline, "Message was not indexed")
            time.sleep(0.05)
        check((proof["minimum"], proof["maximum"]) == (0, 1), "Reference message range changed")
        check(visible["offset"] == table["offset"] == expected, f"Wrong offset on {broker}[{queue}]")
        if broker == SECOND:
            values[str(queue)] = table["offset"]
    return values


def confirm(cluster, digest):
    """Only confirm the exact reviewed two-primary plan. No retry of an apply."""
    master, slave = pty.openpty()
    try:
        child = subprocess.Popen(
            [cluster.exe, *ARGS, "--apply", "--output", "json"], cwd=cluster.home, env=cluster.env,
            stdin=slave, stderr=slave, stdout=subprocess.PIPE, preexec_fn=parent_guard(),
        )
        try:
            prompt = bytearray()
            deadline = time.monotonic() + 30
            while b" to apply: " not in prompt:
                check(child.poll() is None and time.monotonic() < deadline and len(prompt) < 65536,
                      "Missing offset confirmation")
                if select.select([master], [], [], 0.2)[0]:
                    prompt.extend(os.read(master, 4096))
            lines = prompt.decode().splitlines()
            phrase = f"{GROUP} {digest}"
            rows = [f"  {broker}[{queue}]  1 -> 0  replay [0, 1)" for broker, queue in QUEUES]
            check(f"prod    {CLUSTER}    group/{GROUP}    topic/{TOPIC}" in lines
                  and [line for line in lines if " -> " in line] == rows
                  and lines[-1] == f"Type {phrase} to apply: ", "Offset plan changed")
            os.write(master, (phrase + "\n").encode("ascii"))
            raw, _ = child.communicate(timeout=45)
            return response(raw, "set", child.returncode, "prod")
        finally:
            stop(child)
    finally:
        os.close(slave)
        os.close(master)


def apply(cluster):
    plan = cluster.run(*ARGS)
    rows = [{"broker": b, "queueId": q, "from": "1", "to": "0", "effect": "replay"} for b, q in QUEUES]
    check(plan["applyAvailable"] and not plan["blocked"] and re.fullmatch("[0-9a-f]{6}", plan["digest"])
          and plan["consequences"] == rows, "Unexpected reference offset plan")
    receipt = confirm(cluster, plan["digest"])
    check(receipt["receiptSaved"] and receipt["shutdownClean"] and receipt["digest"] == plan["digest"]
          and receipt["stopped"] is None and len(receipt["queues"]) == len(QUEUES), "Incomplete offset receipt")
    for key, row in zip(QUEUES, receipt["queues"], strict=True):
        check((row["broker"], row["queueId"]) == key and row["applied"] and row["status"] == "verified"
              and row["expectedOffset"] == "1" and row["plannedOffset"] == row["observedOffset"] == "0",
              f"Unverified offset for {key}")
    return read(cluster, "0")
