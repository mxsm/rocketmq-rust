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

"""Linux-only process ownership, loopback checks and disposable state for the benchmark."""

from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
import ctypes
import errno
import fcntl
import json
import os
from pathlib import Path
import re
import secrets
import shutil
import signal
import socket
import subprocess
import tempfile
import time

from client import Client
import log_level


def parent_guard():
    """Also stop a worker when the single-threaded measurement parent is killed."""
    parent = os.getpid()
    prctl = ctypes.CDLL(None, use_errno=True).prctl

    def arm():
        # Linux PR_SET_PDEATHSIG. Check for the parent exiting before prctl.
        if prctl(1, signal.SIGKILL, 0, 0, 0) != 0 or os.getppid() != parent:
            os._exit(1)

    return arm


@dataclass(frozen=True)
class Ports:
    main: int

    @property
    def ns(self):
        return self.main + 1

    @property
    def ha(self):
        return self.main + 2

    @property
    def broker_ports(self):
        return {self.main - 2, self.main, self.ha}


@contextmanager
def reserve(first=None):
    """Require the primary, fast, replication and NameServer sockets all together."""
    for attempt in range(64):
        ports = Ports(first if not attempt and first else 18000 + secrets.randbelow(14000))
        with ExitStack() as stack:
            try:
                for port in sorted(ports.broker_ports | {ports.ns}):
                    sock = stack.enter_context(socket.socket())
                    sock.bind(("127.0.0.1", port))
            except OSError as exc:
                if exc.errno == errno.EADDRINUSE:
                    continue
                raise
            yield ports
            return
    raise RuntimeError("No free port set after 64 tries")


def listeners(pid):
    """Return TCP listeners owned by this exact child, including wildcard/IPv6 binds."""
    sockets = set()
    for fd in (Path("/proc") / str(pid) / "fd").iterdir():
        try:
            sockets.add(os.readlink(fd))
        except FileNotFoundError:
            continue
    found = set()
    for name in ("tcp", "tcp6"):
        table = Path("/proc/net") / name
        if name == "tcp6" and not table.exists():
            continue
        for row in table.read_text().splitlines()[1:]:
            fields = row.split()
            if fields[3] == "0A" and f"socket:[{fields[9]}]" in sockets:
                host, port = fields[1].split(":")
                if host != "0100007F":
                    raise RuntimeError("Non-loopback or unexpected IPv6 listener")
                found.add(int(port, 16))
    return found


def collect(pool, create=False):
    """Leases pass to the children. Never remove a sibling lab that is still in use."""
    if "," in str(pool.resolve()):
        raise ValueError("A comma would split the Broker CommitLog storage path")
    pool.mkdir(mode=0o700, parents=True, exist_ok=True)
    if pool.is_symlink() or pool.stat().st_uid != os.getuid() or pool.stat().st_mode & 0o077:
        raise RuntimeError("Expected a private state directory")
    lock = os.open(pool, os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        fcntl.flock(lock, fcntl.LOCK_EX)
        for old in pool.iterdir():
            if not re.fullmatch(r"lab-[a-z0-9_]{8}", old.name) or old.is_symlink() or not old.is_dir():
                continue
            marker = old / ".s51-lease"
            if marker.is_symlink() or not marker.is_file():
                continue
            with marker.open("rb") as lease:
                try:
                    fcntl.flock(lease, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError:
                    continue
                if lease.read(32) == b"rocketmq-lab-prototype-v1":
                    shutil.rmtree(old)
        if not create:
            return
        root = Path(tempfile.mkdtemp(dir=pool, prefix="lab-"))
        lease = (root / ".s51-lease").open("xb")
        fcntl.flock(lease, fcntl.LOCK_EX)
        lease.write(b"rocketmq-lab-prototype-v1")
        lease.flush()
        return root, lease
    finally:
        os.close(lock)


def write_config(root, ports, signed):
    store = json.dumps(str(root / "store"), ensure_ascii=False)
    auth, credential, extra = log_level.security(root) if signed else ("", "", {})
    (root / "namesrv.toml").write_text(f"""rocketmqHome = {json.dumps(str(root))}
listenPort = {ports.ns}
bindAddress = "127.0.0.1"
allowInsecurePublicListener = false
kvConfigPath = {json.dumps(str(root / "kv.json"))}
configStorePath = {json.dumps(str(root / "namesrv.properties"))}
enableControllerInNamesrv = false
""")
    (root / "broker.toml").write_text(f"""[broker]
brokerIp1 = "127.0.0.1"
brokerIp2 = "127.0.0.1"
listenPort = {ports.main}
namesrvAddr = "127.0.0.1:{ports.ns}"
storePathRootDir = {store}
autoCreateTopicEnable = true
autoCreateSubscriptionGroup = true
brokerPermission = 6
traceTopicEnable = false
enableControllerMode = false
{auth}
[broker.topicQueueConfig]
defaultTopicQueueNums = 4
[broker.brokerServerConfig]
bindAddress = "127.0.0.1"
[broker.brokerIdentity]
brokerName = "{Client.broker}"
brokerClusterName = "{Client.cluster}"
brokerId = 0
[store]
brokerRole = "ASYNC_MASTER"
flushDiskType = "ASYNC_FLUSH"
messageIndexEnable = true
haListenAddress = "127.0.0.1"
haListenPort = {ports.ha}
storePathRootDir = {store}
storePathBrokerIdentity = {json.dumps(str(root / "store" / "brokerIdentity"))}
mappedFileSizeCommitLog = 67108864
""")
    context = root / ".config" / "rocketmq" / "contexts.toml"
    context.parent.mkdir(mode=0o700, parents=True)
    context.write_text(f"""[contexts.lab]
expected_cluster = "{Client.cluster}"
nameserver = "127.0.0.1:{ports.ns}"
route_topic = "TBW102"
tls = "disabled"
expected_masters = {{ lab-broker = "127.0.0.1:{ports.main}" }}
{credential}""")
    context.chmod(0o600)
    return extra


class Lab:
    def __init__(self, binaries, pool, *, layout="builder", signed=False):
        if layout not in ("builder", "embedded", "separate"):
            raise ValueError("Unknown lab layout")
        self.binaries = binaries
        self.pool = pool
        self.layout = layout
        self.signed = signed
        self.children = []
        self.lease = None
        self.seconds_to_exit = None

    def _start(self, name, args, expected):
        with (self.root / (name + ".log")).open("wb") as out:
            proc = subprocess.Popen(
                [self.binaries / name, *args], env=self.env, cwd=self.root, stdin=subprocess.DEVNULL,
                stdout=out, stderr=subprocess.STDOUT, pass_fds=(self.lease.fileno(),),
                start_new_session=True, preexec_fn=parent_guard(),
            )
        self.children.append((proc, expected))
        deadline = time.monotonic() + 12
        while proc.poll() is None:
            seen = listeners(proc.pid)
            if seen == expected:
                # Registration can precede the installation of signal handlers.
                # A bound socket alone is insufficient evidence of startup.
                status = (Path("/proc") / str(proc.pid) / "status").read_text()
                caught = int(re.search(r"^SigCgt:\s+([0-9a-f]+)$", status, re.M).group(1), 16)
                armed = caught & (1 << (signal.SIGINT - 1))
                if armed and (
                    self.layout == "separate"
                    or f"LAB_READY {self.layout}".encode() in (self.root / (name + ".log")).read_bytes().splitlines()
                ):
                    return
            if not seen <= expected or time.monotonic() >= deadline:
                raise RuntimeError(f"{name} expected ports {sorted(expected)}, got {sorted(seen)}")
            time.sleep(0.01)
        raise RuntimeError(f"{name} exited during startup ({proc.returncode})")

    def check(self):
        for proc, expected in self.children:
            if proc.poll() is not None or listeners(proc.pid) != expected:
                raise RuntimeError("Listener ownership changed")

    def __enter__(self):
        self.start = time.monotonic()
        self.root, self.lease = collect(self.pool, create=True)
        try:
            self.env = {
                "HOME": str(self.root), "ROCKETMQ_HOME": str(self.root),
                "XDG_CONFIG_HOME": str(self.root / ".config"), "TMPDIR": str(self.root),
                "ROCKETMQ_SECURITY_PROFILE": "development-insecure-loopback", "RUST_LOG": "info",
                "PATH": os.environ["PATH"], "LANG": "C.UTF-8",
            }
            with reserve() as ports:
                self.ports = ports
                extra = write_config(self.root, ports, self.signed)
                self.client = Client(self.root, self.binaries, ports, self.env | extra)
            if self.layout == "separate":
                self._start("rocketmq-namesrv-rust", ["-c", "namesrv.toml"], {ports.ns})
                self._start("rocketmq-broker-rust", ["-c", "broker.toml"], ports.broker_ports)
            else:
                self._start("rocketmq-lab-prototype", [str(ports.ns), self.layout], ports.broker_ports | {ports.ns})
            self.client.wait_route("TBW102")
            self.check()
            return self
        except BaseException:
            self.close(force=True)
            raise

    def close(self, force=False):
        if self.lease is None:
            return
        start = time.monotonic()
        codes = []
        try:
            for proc, _ in reversed(self.children):
                if proc.poll() is None:
                    if force:
                        proc.kill()
                    else:
                        proc.send_signal(signal.SIGINT)
            for proc, _ in self.children:
                codes.append(proc.wait(timeout=max(0.1, start + 30 - time.monotonic())))
        finally:
            for proc, _ in self.children:
                if proc.poll() is None:
                    proc.kill()
                    proc.wait(timeout=5)
            self.lease.close()
            self.lease = None
        self.seconds_to_exit = time.monotonic() - start
        if not force and any(codes):
            raise RuntimeError(f"Unexpected child exits {codes}")
        for port in self.ports.broker_ports | {self.ports.ns}:
            with socket.socket() as sock:
                sock.settimeout(0.5)
                if sock.connect_ex(("127.0.0.1", port)) == 0:
                    raise RuntimeError("Port still listening after exit")
        return codes

    def __exit__(self, exc_type, _exc, _tb):
        self.close(force=exc_type is not None)
