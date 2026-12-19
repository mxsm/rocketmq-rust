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

"""Compare ordinary set fields on a fresh, isolated, single-Broker lab."""

import subprocess


_TOPIC = {
    "read-queues": 7,
    "write-queues": 6,
    "perm": 4,
    "order": False,
    "message-type": "delay",
}
_GROUP = {
    "consume-enable": False,
    "consume-from-min-enable": False,
    "consume-broadcast-enable": False,
    "consume-message-orderly": True,
    "retry-queues": 2,
    "retry-max-times": 8,
    "broker-id": 1,
    "which-broker-when-consume-slowly": 0,
    "notify-consumer-ids-changed-enable": False,
    "group-sys-flag": 2,
    "consume-timeout-minutes": 10,
}
_MODE = {"mode": "pop", "pop-share-queue-num": 2}
_BROKER = {
    "auto-create-topic-enable": False,
    "auto-create-subscription-group": False,
    "broker-permission": 4,
    "default-topic-queues": 12,
    "message-index-enable": False,
    "trace-topic-enable": True,
}


def _order_config(lab, *args):
    # The legacy command is used only for this disposable NameServer fixture.
    subprocess.run(
        [lab.admin, "topic", "updateOrderConf", "-n", lab.ns, "-t", "LabFields", "-m", *args],
        cwd=lab.root,
        env=lab.env,
        stdin=subprocess.DEVNULL,
        capture_output=True,
        timeout=20,
        check=True,
    )


def _data(lab, envelope, obj, topic):
    data = envelope["data"]
    if (
        envelope["operation"] != "set"
        or envelope["status"] != "complete"
        or envelope["scope"] != {"context": lab.name, "cluster": lab.cluster, "registered": True}
        or data["object"] != obj
        or data["topic"] != topic
        or set(data["brokers"]) != {lab.broker}
    ):
        raise RuntimeError(f"Unexpected set result or scope for {obj}")
    return data


def _preview(lab, obj, topic, args, expected):
    data = _data(lab, lab.run(*args), obj, topic)
    row = data["brokers"][lab.broker]
    fields = row["fields"]
    if (
        data["blocked"] or data["applyAvailable"] is not True
        or row["blocked"] is not None or fields.keys() != expected.keys()
    ):
        raise RuntimeError(f"Blocked or incomplete preview for {obj}")
    current = {}
    for key, value in expected.items():
        field = fields[key]
        # JSON false and 0 compare equal in Python. Preserve the CLI types.
        if (
            type(field["current"]) is not type(value)
            or type(field["target"]) is not type(value)
            or field["target"] != value
        ):
            raise RuntimeError(f"Invalid preview for {obj} {key}")
        current[key] = field["current"]
    return data["digest"], current


def _change(lab, obj, expected, *, topic=None, restore=False):
    assignments = [f"{name}={str(value).lower()}" for name, value in expected.items()]
    args = ["set", f"{lab.name}:{obj}", *assignments, "--broker", lab.broker]
    if topic is not None:
        args.extend(["--topic", topic])

    digest, before = _preview(lab, obj, topic, args, expected)
    for name, value in expected.items():
        if before[name] == value:
            raise RuntimeError(f"{obj} {name} would not change")
    result = _data(lab, lab.apply(*args), obj, topic)
    if (
        result["digest"] != digest
        or result["brokers"][lab.broker]["outcome"] != "verified"
        or result["changed"] != [lab.broker]
        or result["receiptSaved"] is not True
        or result["shutdownClean"] is not True
    ):
        raise RuntimeError(f"Unverified set for {obj}")
    try:
        # Reopen a read-only session and collect current values from the Broker.
        _, observed = _preview(lab, obj, topic, args, expected)
        for name, value in expected.items():
            if observed[name] != value:
                raise RuntimeError(f"{obj} {name} read back as {observed[name]!r}, expected {value!r}")
        return observed
    finally:
        if restore:
            _change(lab, obj, before, topic=topic)


def measure(lab) -> dict:
    """Run once per lab before other probes that rely on Broker policy."""
    if lab.name != "lab" or lab.env.get("NAMESRV_ADDR") != lab.ns:
        raise ValueError("Expected the private lab context")
    for address in (lab.ns, lab.addr):
        host, _, port = address.partition(":")
        if host != "127.0.0.1" or not port.isdecimal() or not 1024 < int(port) <= 65535:
            raise ValueError("Expected an isolated loopback endpoint")

    # new and set require the matching order map before a conditional Broker
    # write. Start ordered, then remove the map. Registration can turn order
    # on asynchronously but never clears it, so set must perform the change.
    _order_config(lab, "put", "-v", f"{lab.broker}:4")
    try:
        lab.apply("new", f"{lab.name}:topic/LabFields", "read-queues=4", "write-queues=4", "order=true")
    finally:
        _order_config(lab, "delete")
    observed = _change(lab, "topic/LabFields", _TOPIC)

    lab.apply("new", f"{lab.name}:group/FieldGroup")
    lab.apply("new", f"{lab.name}:topic/LabMode")
    lab.wait_route("LabMode")
    # Measure an edit to both fields of an existing override.
    lab.apply("set", f"{lab.name}:group/FieldGroup", "mode=pull", "pop-share-queue-num=0", "--topic", "LabMode")
    observed.update(_change(lab, "group/FieldGroup", _MODE, topic="LabMode"))
    observed.update(_change(lab, "group/FieldGroup", _GROUP))
    observed.update(_change(lab, f"broker/{lab.broker}/config", _BROKER, restore=True))
    if len(observed) != 24:
        raise RuntimeError("Expected 24 distinct ordinary set fields")
    return observed
