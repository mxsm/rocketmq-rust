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

"""Measure signed temporary log control once per fresh, isolated lab."""

import json
import os
from pathlib import Path
import secrets
import tempfile
import time


_LOGGER = "rocketmq_broker::processor"
_TTL = 60
_ACCESS = "ROCKETMQ_LAB_ACCESS_KEY"
_SECRET = "ROCKETMQ_LAB_SECRET_KEY"
_UNSUPPORTED = {
    "Enable logging.reload.enabled on the Broker to allow temporary log filters.": "reload-unavailable",
    "This Broker does not advertise temporary log filters. There is no expiring legacy equivalent.":
        "control-unadvertised",
}


def security(root: Path) -> tuple[str, str, dict]:
    """Append the fragments inside [broker] and [contexts.lab], respectively.

    The first fragment ends with the top-level logging settings. The owner
    of the lab removes the whole private root after shutting the Broker down.
    """
    private = Path(tempfile.mkdtemp(prefix="logger-", dir=root.resolve(strict=True)))
    metadata = private / "auth"
    metadata.mkdir(mode=0o700)
    acl = private / "plain_acl.yml"
    env = {_ACCESS: "lab" + secrets.token_hex(10), _SECRET: secrets.token_hex(24)}
    with os.fdopen(os.open(acl, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600), "w", encoding="utf-8") as file:
        file.write(
            "accounts:\n"
            f'  - accessKey: "{env[_ACCESS]}"\n'
            f'    secretKey: "{env[_SECRET]}"\n'
            "    admin: true\n"
        )
    broker = (
        "authenticationEnabled = true\n"
        "authorizationEnabled = true\n"
        'signatureAlgorithm = "HmacSHA256"\n'
        f"authConfigPath = {json.dumps(str(metadata), ensure_ascii=False)}\n"
        f"aclFile = {json.dumps(str(acl), ensure_ascii=False)}\n"
        '[logging]\nfilter = "info"\n'
        "[logging.reload]\nenabled = true\n"
    )
    context = f'credentials = {{ access_key_env = "{_ACCESS}", secret_key_env = "{_SECRET}" }}\n'
    return broker, context, env


def _read(lab, envelope: dict) -> dict:
    data = envelope["data"]
    if (
        envelope["schema"] != "rocketmq.admin/v1"
        or envelope["operation"] != "set"
        or envelope["status"] != "complete"
        or envelope["exitCode"] != 0
        or envelope["scope"] != {"context": lab.name, "cluster": lab.cluster, "registered": True}
        or data["object"] != f"broker/{lab.broker}"
        or data["field"] != "log-level"
        or data["logger"] != _LOGGER
        or data["level"] != "debug"
        or data["ttlSeconds"] != _TTL
    ):
        raise RuntimeError("Unexpected temporary logger scope or change")
    return data


def _active(state):
    return (
        state["current"] == "debug"
        and state["applyAvailable"] is False
        and state["reason"].startswith("A temporary log filter is active.")
    )


def _after_expiry(lab, args, expires_at_ms):
    remaining = expires_at_ms / 1000 - time.time()
    if not 3 < remaining <= _TTL + 1:
        raise RuntimeError("Unexpected temporary logger expiry")
    # Sample both sides of the Broker timer without writing a restore request.
    expiry = time.monotonic() + remaining
    time.sleep(remaining - 3)
    if not _active(_read(lab, lab.run(*args))) or time.monotonic() >= expiry:
        raise RuntimeError("Could not confirm the active filter just before expiry")
    time.sleep(max(0, expiry - time.monotonic()))
    while True:
        state = _read(lab, lab.run(*args))
        if time.monotonic() > expiry + 5:
            raise RuntimeError("Temporary logger did not recover within five seconds of expiry")
        if state["current"] == "info" and state["applyAvailable"] is True:
            return state["current"]
        if not _active(state):
            raise RuntimeError("Unexpected logger state during expiry")
        time.sleep(0.1)


def measure(lab, *, wait_for_expiry=False) -> dict:
    """Compare only verified state. Missing Broker control is a parity gap."""
    if lab.name != "lab" or lab.env.get("NAMESRV_ADDR") != lab.ns:
        raise RuntimeError("Invalid lab context")
    for endpoint in (lab.ns, lab.addr):
        host, _, port = endpoint.partition(":")
        if host != "127.0.0.1" or not port.isdecimal() or not 0 < int(port) <= 65535:
            raise RuntimeError("Temporary logger measurement requires a loopback lab")
    args = (
        "set", f"{lab.name}:broker/{lab.broker}", "log-level=debug",
        "--logger", _LOGGER, "--for", f"{_TTL}s",
    )
    before = _read(lab, lab.run(*args))
    if before["applyAvailable"] is False:
        # Only these explicit capability failures may be reported as unsupported.
        # An unsigned request, an active override or a denied read fails the run.
        if reason := _UNSUPPORTED.get(before["reason"]):
            return {"log-level": {"status": "unsupported", "reason": reason}}
        raise RuntimeError("Signed logger preview blocked by a prerequisite")
    if before["applyAvailable"] is not True or before["current"] != "info":
        raise RuntimeError("Expected an available logger at the startup info level")

    # The CLI checks the exact filter, operation holder and expiry on the
    # Broker. Independently reopen the signed session with a read-only preview.
    receipt = _read(lab, lab.apply(*args))
    if (
        receipt["result"] != "verified"
        or receipt["digest"] != before["digest"]
        or receipt["current"] != before["current"]
        or receipt["receiptSaved"] is not True
        or receipt["shutdownClean"] is not True
    ):
        raise RuntimeError("Temporary logger write was not verified")
    after = _read(lab, lab.run(*args))
    if not _active(after) or int(receipt["expiresAtMillis"]) <= time.time_ns() // 1_000_000:
        raise RuntimeError("Temporary logger did not read back as active")
    result = {
        "status": receipt["result"],
        "logger": after["logger"],
        "before": before["current"],
        "current": after["current"],
        "ttlSeconds": receipt["ttlSeconds"],
    }
    if wait_for_expiry:
        result["afterExpiry"] = _after_expiry(lab, args, int(receipt["expiresAtMillis"]))
    return {"log-level": result}
