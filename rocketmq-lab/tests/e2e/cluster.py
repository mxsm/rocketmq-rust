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

"""Private reference cluster and signed fixture requests. No external target options."""

import base64
from contextlib import ExitStack
import ctypes
import hmac
import json
import os
from pathlib import Path
import secrets
import signal
import socket
import struct
import subprocess
import time


LOOPBACK = "127.0.0.1"
CLUSTER = "ReferenceCluster"
FIRST, SECOND = BROKERS = ("broker-a", "broker-b")
GROUP = "FieldGroup"
TOPIC = "LabRewind"


def check(ok, reason):
    if not ok:
        raise RuntimeError(reason)


def parent_guard():
    """The suite is single-threaded. Stop children if the harness dies."""
    parent = os.getpid()
    prctl = ctypes.CDLL(None).prctl

    def arm():
        # PR_SET_PDEATHSIG. Also handle the parent exiting before prctl.
        if prctl(1, signal.SIGKILL, 0, 0, 0) or os.getppid() != parent:
            os._exit(1)

    return arm


def listeners(pid):
    """Map this PID's socket inodes to *all* its TCP listeners."""
    sockets, ports = set(), set()
    for fd in Path(f"/proc/{pid}/fd").iterdir():
        try:
            sockets.add(os.readlink(fd))
        except FileNotFoundError:
            pass
    for path in (Path("/proc/net/tcp"), Path("/proc/net/tcp6")):
        if not path.exists():
            continue
        for row in path.read_text().splitlines()[1:]:
            fields = row.split()
            if fields[3] == "0A" and f"socket:[{fields[9]}]" in sockets:
                host, port = fields[1].split(":")
                check(host == "0100007F", "Non-loopback or unexpected IPv6 listener")
                ports.add(int(port, 16))
    return ports


def reserve(stack, deltas):
    """Hold the fast, main and HA ports together until launch."""
    for _ in range(64):
        base = 18000 + secrets.randbelow(14000)
        with ExitStack() as trial:
            try:
                for delta in deltas:
                    trial.enter_context(socket.socket()).bind((LOOPBACK, base + delta))
            except OSError:
                continue
            stack.enter_context(trial.pop_all())
            return base
    raise RuntimeError("Could not reserve a loopback port set")


def stop(child):
    if child.poll() is None:
        child.kill()
    child.wait(timeout=5)


def response(raw, operation, code, context=None):
    try:
        doc = json.loads(raw)
    except ValueError:
        raise RuntimeError(f"{operation} returned invalid JSON (exit {code})") from None
    check(doc["schema"] == "rocketmq.admin/v1" and doc["operation"] == operation, f"Unexpected {operation} envelope")
    check(doc["status"] == "complete" and doc["exitCode"] == code == 0, f"{operation} {doc['status']} (exit {code})")
    if context:
        cluster = {"prod": CLUSTER, "lab": "LabCluster"}[context]
        check(doc["scope"] == {"context": context, "registered": True, "cluster": cluster}, "CLI target mismatch")
    return doc["data"]


class Cluster:
    """One NameServer and two standalone Rust primaries. Credentials exist only for this run."""

    def __init__(self, root, binaries):
        self.root, self.binaries = root, binaries
        self.exe = binaries / "rocketmq-rs"
        self.home = root / "client"
        self.home.mkdir()
        self.local = {
            "HOME": str(self.home), "XDG_CONFIG_HOME": str(self.home / ".config"),
            "TMPDIR": str(root), "PATH": os.environ["PATH"], "LANG": "C.UTF-8",
        }
        self.env = dict(self.local, TEST_ACCESS="source" + secrets.token_hex(9), TEST_SECRET=secrets.token_hex(24))
        self.pool = self.home / ".config/rocketmq/labs"
        self.servers = {}

    def start(self, owner):
        with ExitStack() as sockets:
            self.ns = reserve(sockets, (0,))
            self.ports = {broker: reserve(sockets, (-2, 0, 2)) for broker in BROKERS}
            self.addresses = {broker: f"{LOOPBACK}:{port}" for broker, port in self.ports.items()}
            pins = ", ".join(f'{broker} = "{addr}"' for broker, addr in self.addresses.items())
            self.pool.parent.mkdir(parents=True)
            (self.pool.parent / "contexts.toml").write_text(f"""[contexts.prod]
expected_cluster = "{CLUSTER}"
nameserver = "{LOOPBACK}:{self.ns}"
route_topic = "TBW102"
tls = "disabled"
expected_masters = {{ {pins} }}
credentials = {{ access_key_env = "TEST_ACCESS", secret_key_env = "TEST_SECRET" }}
""")
            self.configs()

        self.launch(owner, "namesrv", "rocketmq-namesrv-rust", {self.ns})
        for name, port in self.ports.items():
            self.launch(owner, name, "rocketmq-broker-rust", {port - 2, port, port + 2})
        self.wait_route("TBW102")

    def configs(self):
        ns = self.root / "namesrv"
        ns.mkdir()
        (ns / "config.toml").write_text(f"""rocketmqHome = {json.dumps(str(ns))}
listenPort = {self.ns}
bindAddress = "{LOOPBACK}"
allowInsecurePublicListener = false
kvConfigPath = {json.dumps(str(ns / "kv.json"))}
configStorePath = {json.dumps(str(ns / "namesrv.properties"))}
enableControllerInNamesrv = false
""")
        for name, port in self.ports.items():
            root = self.root / name
            (root / "auth").mkdir(parents=True)
            acl = root / "plain_acl.yml"
            acl.write_text(f"""accounts:
  - accessKey: "{self.env['TEST_ACCESS']}"
    secretKey: "{self.env['TEST_SECRET']}"
    admin: true
""")
            store = json.dumps(str(root / "store"))
            (root / "config.toml").write_text(f"""[broker]
brokerIp1 = "{LOOPBACK}"
brokerIp2 = "{LOOPBACK}"
listenPort = {port}
namesrvAddr = "{LOOPBACK}:{self.ns}"
storePathRootDir = {store}
autoCreateTopicEnable = true
autoCreateSubscriptionGroup = true
brokerPermission = 6
traceTopicEnable = false
enableControllerMode = false
authenticationEnabled = true
authorizationEnabled = true
signatureAlgorithm = "HmacSHA256"
authConfigPath = {json.dumps(str(root / "auth"))}
aclFile = {json.dumps(str(acl))}
[logging]
filter = "info"
[logging.reload]
enabled = true
[broker.topicQueueConfig]
defaultTopicQueueNums = 4
[broker.brokerServerConfig]
bindAddress = "{LOOPBACK}"
[broker.brokerIdentity]
brokerName = "{name}"
brokerClusterName = "{CLUSTER}"
brokerId = 0
[store]
brokerRole = "ASYNC_MASTER"
flushDiskType = "ASYNC_FLUSH"
messageIndexEnable = true
haListenAddress = "{LOOPBACK}"
haListenPort = {port + 2}
storePathRootDir = {store}
storePathBrokerIdentity = {json.dumps(str(root / "store/brokerIdentity"))}
mappedFileSizeCommitLog = 67108864
""")

    def launch(self, owner, name, binary, expected):
        root = self.root / name
        env = dict(self.local, HOME=str(root), ROCKETMQ_HOME=str(root), RUST_LOG="info",
                   ROCKETMQ_SECURITY_PROFILE="development-insecure-loopback")
        child = subprocess.Popen(
            [self.binaries / binary, "-c", "config.toml"], env=env, cwd=root, stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL, stderr=subprocess.STDOUT, preexec_fn=parent_guard(), start_new_session=True,
        )
        owner.callback(stop, child)
        self.servers[name] = child
        deadline = time.monotonic() + 15
        while child.poll() is None and time.monotonic() < deadline:
            seen = listeners(child.pid)
            if seen == expected:
                return
            check(seen <= expected, f"Unexpected {name} listener")
            time.sleep(0.02)
        raise RuntimeError(f"{name} did not start (exit {child.poll()})")

    def rpc(self, name, code, fields, body=b""):
        """Only route discovery, a fixture append and consumer offset reads/commits."""
        check(self.servers[name].poll() is None, f"{name} exited")
        ext = {key: str(value) for key, value in fields.items()}
        if name == "namesrv":
            check(code == 105, "Expected route lookup")
            port = self.ns
        else:
            check(code in (10, 14, 15), "Unexpected fixture RPC")
            port = self.ports[name]
            ext["AccessKey"] = self.env["TEST_ACCESS"]
            content = "".join(ext[key] for key in sorted(ext)).encode() + body
            mac = hmac.digest(self.env["TEST_SECRET"].encode(), content, "sha256")
            ext["Signature"] = base64.b64encode(mac).decode()
        header = json.dumps({
            "code": code, "language": "JAVA", "version": 500, "opaque": 51, "flag": 0,
            "extFields": ext, "serializeTypeCurrentRPC": "JSON",
        }, separators=(",", ":")).encode()
        with socket.create_connection((LOOPBACK, port), timeout=4) as sock, sock.makefile("rb") as reply:
            sock.sendall(struct.pack(">II", 4 + len(header) + len(body), len(header)) + header + body)
            size, n = struct.unpack(">II", reply.read(8))
            check(0 < n <= size - 4 < 4 * 1024 * 1024, "Invalid response size")
            result = json.loads(reply.read(n))
            check(result["opaque"] == 51, "Unrelated response")
            if code == 105:
                return json.loads(reply.read(size - 4 - n)) if result["code"] == 0 else None
            check(result["code"] == 0, f"{name} RPC {code} returned {result['code']}")
            return result.get("extFields") or {}

    def wait_route(self, topic):
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            route = self.rpc("namesrv", 105, {"topic": topic, "acceptStandardJsonOnly": "true"})
            if route:
                for row in route["brokerDatas"]:
                    expected = self.addresses.get(row["brokerName"])
                    check(expected and row["cluster"] == CLUSTER and row["brokerAddrs"] == {"0": expected},
                          "Foreign Broker in fixture route")
                if {row["brokerName"] for row in route["brokerDatas"]} == set(BROKERS):
                    return
            time.sleep(0.05)
        raise RuntimeError(f"Missing reference route for {topic}")

    def run(self, *args, context="prod"):
        result = subprocess.run(
            [self.exe, *args, "--output", "json"], env=self.env if context == "prod" else self.local,
            cwd=self.home, timeout=30, stdin=subprocess.DEVNULL, capture_output=True,
        )
        try:
            return response(result.stdout, args[0], result.returncode, context)
        except RuntimeError as error:
            raise RuntimeError(f"{args[0]} {args[1]} failed: {error}") from error

    def apply(self, *args, preview=None):
        """Write only to the generated context, once, with the reviewed digest."""
        check(args[1].startswith("prod:"), "Expected reference context")
        plan = preview or self.run(*args)
        check(plan["applyAvailable"] and not plan.get("blocked"), f"No executable preview for {args[1]}")
        result = self.run(*args, "--apply", "--expect", plan["digest"])
        check(result["receiptSaved"] and result["shutdownClean"] and result["digest"] == plan["digest"],
              f"Unverified reference receipt for {args[1]}")
        return result
