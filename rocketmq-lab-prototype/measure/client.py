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

"""Drive the existing CLI and verify the routing and configuration it reads back."""

import json
from pathlib import Path
import socket
import struct
import subprocess
import time


def read_exact(stream, size):
    data = stream.read(size)
    if len(data) != size:
        raise RuntimeError("Incomplete remoting response")
    return data


class Client:
    name = "lab"
    broker = "lab-broker"
    cluster = "LabCluster"

    def __init__(self, root: Path, binaries: Path, ports, env):
        self.root = root
        self.ns = f"127.0.0.1:{ports.ns}"
        self.addr = f"127.0.0.1:{ports.main}"
        self.env = dict(env, NAMESRV_ADDR=self.ns)
        self.exe = binaries / "rocketmq-rs"
        self.admin = binaries / "rocketmq-admin-cli"

    def rpc(self, endpoint: str, code: int, fields: dict, body: bytes = b"") -> tuple[int, dict, bytes]:
        """Minimal local fixture RPCs for route readiness and offset test data."""
        if not ((endpoint == self.ns and code == 105) or (endpoint == self.addr and code in (10, 14, 15))):
            raise ValueError("Expected a local fixture request")
        port = int(endpoint.split(":")[1])
        header = json.dumps({
            "code": code, "language": "JAVA", "version": 500, "opaque": 51, "flag": 0,
            "extFields": {k: str(v) for k, v in fields.items()}, "serializeTypeCurrentRPC": "JSON",
        }, separators=(",", ":")).encode()
        with socket.create_connection(("127.0.0.1", port), timeout=3) as sock, sock.makefile("rb") as reply:
            sock.sendall(struct.pack(">II", 4 + len(header) + len(body), len(header)) + header + body)
            size, n = struct.unpack(">II", read_exact(reply, 8))
            if not 0 < n <= size - 4 < 4 * 1024 * 1024:
                raise RuntimeError("Invalid remoting response size")
            response = json.loads(read_exact(reply, n))
            if response.get("opaque") != 51:
                raise RuntimeError("Unrelated remoting response")
            return response["code"], response, read_exact(reply, size - 4 - n)

    def wait_route(self, topic: str):
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            code, _, raw = self.rpc(self.ns, 105, {"topic": topic, "acceptStandardJsonOnly": "true"})
            if code == 0:
                brokers = json.loads(raw)["brokerDatas"]
                if len(brokers) != 1 or brokers[0]["brokerName"] != self.broker or (
                    brokers[0]["cluster"] != self.cluster or brokers[0]["brokerAddrs"] != {"0": self.addr}
                ):
                    raise RuntimeError("NameServer returned a foreign Broker")
                return
            time.sleep(0.01)
        raise RuntimeError(f"Missing route for {topic} (code {code})")

    def run(self, *args):
        result = subprocess.run(
            [self.exe, *args, "--output", "json"], env=self.env, cwd=self.root, timeout=30,
            stdin=subprocess.DEVNULL, capture_output=True, check=False,
        )
        doc = json.loads(result.stdout)
        if doc["exitCode"] != 0 or result.returncode or doc["status"] != "complete":
            raise RuntimeError(f"{args[0]} {args[1]}: {doc['status']} (exit {result.returncode})")
        if doc["scope"] != {"context": self.name, "registered": True, "cluster": self.cluster}:
            raise RuntimeError("CLI target mismatch")
        return doc

    def apply(self, *args):
        preview = self.run(*args)["data"]
        if not preview["applyAvailable"] or preview.get("blocked"):
            raise RuntimeError(f"{args[0]} {args[1]}: no executable plan")
        result = self.run(*args, "--apply", "--expect", preview["digest"])
        data = result["data"]
        if not (data["receiptSaved"] and data["shutdownClean"] and data["digest"] == preview["digest"]):
            raise RuntimeError("Missing verified receipt")
        if "changed" in data and (data["changed"] != [self.broker] or data["uncertain"] or data.get("stopped")):
            raise RuntimeError("Unexpected write scope")
        return result

    def rehearse(self):
        """Create a real Topic, read it, change both queue counts and verify with a new client."""
        topic = "LabProbe"
        address = f"{self.name}:topic/{topic}"
        self.apply("new", address, "read-queues=2", "write-queues=2")
        self.wait_route(topic)
        self.verify_topic(2)
        self.apply("set", address, "read-queues=4", "write-queues=4")
        self.verify_topic(4)

    def verify_topic(self, queues):
        rows = self.run("get", f"{self.name}:topic/LabProbe")["data"]["rows"]
        if len(rows) != 1 or any(rows[0]["fields"][key] != queues for key in ("read_queues", "write_queues")):
            raise RuntimeError(f"Topic read-back did not yield {queues} queues")
