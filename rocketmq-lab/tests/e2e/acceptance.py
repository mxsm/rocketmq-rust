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

"""Linux end-to-end acceptance for the shipped rocketmq-rs and rocketmq-lab binaries.

Build both CLIs, rocketmq-lab, rocketmq-broker-rust and rocketmq-namesrv-rust in
CARGO_TARGET_DIR/debug. Run python3 -B rocketmq-lab/tests/e2e/acceptance.py.
All writes target processes launched here. No existing profiles or services are used.
"""

import argparse
from contextlib import ExitStack
from dataclasses import dataclass
import json
import os
from pathlib import Path
import subprocess
import tempfile

from cluster import BROKERS, FIRST, GROUP, LOOPBACK, SECOND, TOPIC, Cluster, check
from lifecycle import adopt_orphans, isolation, rehearse
import offsets


@dataclass(frozen=True)
class Change:
    obj: str
    broker: str
    target: dict
    topic: str | None = None

    def args(self):
        args = ["set", f"prod:{self.obj}"]
        args.extend(f"{key}={str(value).lower()}" for key, value in self.target.items())
        if self.topic:
            args.extend(["--topic", self.topic])
        if not self.obj.startswith("broker/"):
            args.extend(["--broker", self.broker])
        return args

    def snapshot(self, cluster):
        # A default-selection bug could change the first Broker instead of
        # the requested one. Read both independently, including Broker paths.
        values = {}
        for broker in BROKERS:
            obj = self.obj.replace(f"broker/{self.broker}/", f"broker/{broker}/")
            _, values[broker] = Change(obj, broker, self.target, self.topic).inspect(cluster)
        return values

    def inspect(self, cluster):
        plan = cluster.run(*self.args())
        check(plan["object"] == self.obj and plan["topic"] == self.topic and not plan["blocked"]
              and set(plan["brokers"]) == {self.broker}, f"Bad scope for {self.obj}")
        row = plan["brokers"][self.broker]
        fields = row["fields"]
        check(not row["blocked"] and fields.keys() == self.target.keys(), f"Incomplete preview for {self.obj}")
        equal({key: field["target"] for key, field in fields.items()}, self.target, self.obj)
        return plan, {key: field["current"] for key, field in fields.items()}


CHANGES = (
    Change("topic/LabFields", FIRST, {
        "read-queues": 7, "write-queues": 6, "perm": 4, "order": False, "message-type": "delay",
    }),
    Change(f"group/{GROUP}", SECOND, {"mode": "pop", "pop-share-queue-num": 2}, "LabMode"),
    Change(f"group/{GROUP}", SECOND, {
        "consume-enable": False, "consume-from-min-enable": False, "consume-broadcast-enable": False,
        "consume-message-orderly": True, "retry-queues": 2, "retry-max-times": 8, "broker-id": 1,
        "which-broker-when-consume-slowly": 0, "notify-consumer-ids-changed-enable": False,
        "group-sys-flag": 2, "consume-timeout-minutes": 10,
    }),
    Change(f"broker/{SECOND}/config", SECOND, {
        "auto-create-topic-enable": False, "auto-create-subscription-group": False, "broker-permission": 4,
        "default-topic-queues": 12, "message-index-enable": False, "trace-topic-enable": True,
    }),
)
LOG = ("set", f"prod:broker/{SECOND}", "log-level=debug", "--logger", "rocketmq_broker::processor", "--for", "60s")


def equal(actual, expected, label):
    # Python treats false and 0 as equal. Compare the wire types as well.
    check(json.dumps(actual, sort_keys=True) == json.dumps(expected, sort_keys=True),
          f"{label} differs in value or type")


def order_conf(cluster, *args):
    subprocess.run(
        [cluster.binaries / "rocketmq-admin-cli", "topic", "updateOrderConf",
         "-n", f"{LOOPBACK}:{cluster.ns}", "-t", "LabFields", "-m", *args],
        cwd=cluster.home, env=cluster.local, stdin=subprocess.DEVNULL, capture_output=True, timeout=20, check=True,
    )


def order_entries(cluster):
    """A rehearsal must disclose the source entry that the live preflight would refuse."""
    def entry(current, required):
        return {"current": current, "required": required, "matches": current == required}

    queues = ("set", "prod:topic/LabFields", "write-queues=6")
    rehearse(cluster, (*queues, "--broker", FIRST), FIRST, entry(None, 6))
    order_conf(cluster, "put", "-v", ";".join(f"{broker}:4" for broker in BROKERS))
    try:
        rehearse(cluster, (*queues, "--broker", FIRST), FIRST, entry(4, 6))
        rehearse(cluster, ("set", "prod:topic/LabFields", "order=false", "--broker", FIRST), FIRST, entry(4, None))
        # A setting outside the order map has nothing to disclose.
        rehearse(cluster, ("set", "prod:topic/LabFields", "perm=4", "--broker", FIRST), FIRST)
    finally:
        order_conf(cluster, "delete")


def prepare(cluster):
    def order(*args):
        order_conf(cluster, *args)

    # Match each conditional Topic write's precondition. Deleting the map does
    # not clear the ordered bit on the Broker. The set must actually change it.
    order("put", "-v", ";".join(f"{broker}:4" for broker in BROKERS))
    try:
        cluster.apply("new", "prod:topic/LabFields", "read-queues=4", "write-queues=4", "order=true")
    finally:
        order("delete")
    cluster.apply("new", f"prod:group/{GROUP}", "consume-enable=true")
    cluster.apply("set", f"prod:group/{GROUP}", "retry-max-times=13", "--broker", SECOND)
    cluster.apply("new", "prod:topic/LabMode")
    cluster.wait_route("LabMode")
    cluster.apply("set", f"prod:group/{GROUP}", "mode=pull", "pop-share-queue-num=0", "--topic", "LabMode")
    cluster.apply("new", f"prod:topic/{TOPIC}", "read-queues=2", "write-queues=2")
    cluster.wait_route(TOPIC)
    return offsets.seed(cluster)


def parity(cluster, runs):
    before_offsets = prepare(cluster)
    before = [change.snapshot(cluster) for change in CHANGES]
    first_log = ("set", f"prod:broker/{FIRST}", *LOG[2:])
    check(all(cluster.run(*args)["current"] == "info" for args in (first_log, LOG)), "Unexpected log level")
    history = cluster.home / ".config/rocketmq/ops"
    receipts = set(history.iterdir())
    isolation(cluster)
    order_entries(cluster)
    partial, changed = rehearse(cluster, ("set", f"prod:topic/{TOPIC}", "read-queues=4"), FIRST)
    check(partial["read-queues"] == 2 and len(partial) == 5, "Incomplete Topic baseline")
    equal(changed, dict(partial, **{"read-queues": 4}), "Fields omitted from a rehearsal")
    candidates = []
    for change, baseline in zip(CHANGES, before, strict=True):
        original = baseline[change.broker]
        check(all(original[k] != v for k, v in change.target.items()), f"Unchanged test field for {change.obj}")
        for _ in range(runs if change is CHANGES[0] else 1):
            # The fixture deleted the order map, as order=false requires.
            order = {"current": None, "required": None, "matches": True} if "order" in change.target else None
            observed, changed = rehearse(cluster, change.args(), change.broker, order)
            equal(observed, original, f"{change.obj} baseline")
            equal(changed, change.target, f"{change.obj} lab readback")
        candidates.append(changed)
    log_before, log_after = rehearse(cluster, LOG, SECOND)
    equal(log_before, {"log-level": "info"}, "Log baseline")
    offset_before, offset_after = rehearse(cluster, (*offsets.ARGS, "--broker", SECOND), SECOND)
    equal(offset_before, before_offsets, "Offset baseline")

    # Finish every rehearsal before the first real apply. Check every field,
    # both primaries' committed offsets and the source operation log first.
    equal([change.snapshot(cluster) for change in CHANGES], before, "Both primaries after rehearsals")
    equal(offsets.read(cluster, "1"), before_offsets, "Source offsets")
    check(cluster.run(*first_log)["current"] == "info", "Unselected log level changed")
    preview = cluster.run(*LOG)
    check(preview["current"] == "info" and preview["applyAvailable"], "Source log filter changed")
    check(set(history.iterdir()) == receipts, "Rehearsal created source operations")
    print("All source values, offsets and receipts unchanged before reference writes", flush=True)

    receipt = cluster.apply(*LOG, preview=preview)
    active = cluster.run(*LOG)
    check(receipt["result"] == "verified" and not active["applyAvailable"] and active["current"] == "debug",
          "Temporary log level was not active")
    equal(log_after, {"log-level": active["current"]}, "Log parity")
    equal(offset_after, offsets.apply(cluster), "Offset parity")

    matched = {"offset", "log-level"}
    for change, candidate in zip(CHANGES, candidates, strict=True):
        result = cluster.apply(*change.args())
        check(result["changed"] == [change.broker] and result["brokers"][change.broker]["outcome"] == "verified",
              f"Unverified reference apply for {change.obj}")
        equal(change.inspect(cluster)[1], candidate, f"{change.obj} parity")
        matched.update(change.target)
    check(len(matched) == 26, "Expected 26 distinct set fields")
    print("Readback parity passed for all 26 set fields", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--runs", type=int, default=5, help="fresh Topic rehearsals")
    options = parser.parse_args()
    if options.runs < 1:
        parser.error("--runs must be positive")
    os.umask(0o077)
    binaries = Path(os.environ["CARGO_TARGET_DIR"]).resolve(strict=True) / "debug"
    for name in ("rocketmq-rs", "rocketmq-lab", "rocketmq-admin-cli", "rocketmq-broker-rust", "rocketmq-namesrv-rust"):
        check(os.access(binaries / name, os.X_OK), f"Missing executable {binaries / name}")
    adopt_orphans()
    with tempfile.TemporaryDirectory(prefix="rocketmq-lab-") as path, ExitStack() as owner:
        root = Path(path).resolve(strict=True)
        check("," not in str(root), "Comma would split the CommitLog path")
        cluster = Cluster(root, binaries)
        cluster.start(owner)
        parity(cluster, options.runs)


if __name__ == "__main__":
    main()
