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

"""Observe the shipped parent and real worker, without launching the worker directly."""

from contextlib import contextmanager
import ctypes
import os
from pathlib import Path
import select
import signal
import socket
import subprocess
import time

from cluster import FIRST, GROUP, LOOPBACK, SECOND, TOPIC, check, listeners, parent_guard, response, stop


LIMITS = "A rehearsal does not cover performance, rebalancing, failover or disk behavior."


def adopt_orphans():
    # Linux PR_SET_CHILD_SUBREAPER. Reap the exact orphan in the SIGKILL case
    # even inside a container whose PID 1 does not reap grandchildren.
    check(ctypes.CDLL(None).prctl(36, 1, 0, 0, 0) == 0, "Cannot adopt an orphaned lab worker")


def worker(parent, binary):
    # /proc/<pid>/task/<tid>/children requires CONFIG_CHECKPOINT_RESTORE.
    # Verify the parent and executable together on other Linux kernels too.
    for proc in Path("/proc").iterdir():
        if not proc.name.isdigit():
            continue
        try:
            if (proc / "comm").read_text().strip() != "rocketmq-lab":
                continue
            status = (proc / "status").read_text().splitlines()
            if f"PPid:\t{parent}" in status and (proc / "exe").samefile(binary):
                return int(proc.name)
        except (FileNotFoundError, ProcessLookupError, PermissionError):
            continue
    return None


def private(cluster, data):
    path = Path(data["contextFile"])
    check(path.is_absolute() and path.is_file() and path.resolve().parent.parent == cluster.pool,
          "Interactive lab context was not created inside the private pool")
    check(not (path.stat().st_mode | path.parent.stat().st_mode) & 0o077, "Public lab context")
    return path


class Invocation:
    def __init__(self, cluster, args):
        self.started = time.monotonic()
        self.child = subprocess.Popen(
            [cluster.exe, *args, "--output", "json"], cwd=cluster.home, env=cluster.env,
            stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
            preexec_fn=parent_guard(), start_new_session=True,
        )
        self.pid = None
        self.ports = set()

    def read(self, cluster, args, source):
        buf = bytearray()
        while b"\n" not in buf:
            check(time.monotonic() - self.started < 30 and len(buf) < 1048576, "Missing lab result")
            if self.pid is None:
                self.pid = worker(self.child.pid, cluster.binaries / "rocketmq-lab")
            if self.pid is not None and len(self.ports) < 4:
                try:
                    self.ports = listeners(self.pid)
                except (FileNotFoundError, ProcessLookupError):
                    pass
            if select.select([self.child.stdout], [], [], 0.01)[0]:
                part = os.read(self.child.stdout.fileno(), 65536)
                check(part, f"Missing JSON from {args[0]} {args[1]} (exit {self.child.poll()})")
                buf.extend(part)
        self.ready = time.monotonic()
        self.data = response(buf, args[0], 0, "prod")
        check(len(self.ports) == 4, f"Expected four worker listeners, observed {len(self.ports)}")
        check(self.data["sourceBroker"] == source and self.data["limits"] == LIMITS, "Missing source or limits")
        for key in ("TEST_ACCESS", "TEST_SECRET"):
            check(cluster.env[key].encode() not in buf, "Leaked reference credentials in CLI output")
        if args[0] == "lab":
            check(self.data["ready"] is True and self.data["context"] == "lab", "No READY confirmation")
            check(listeners(self.pid) == self.ports, "Lab listeners changed before READY")
            self.path = private(cluster, self.data)
            environ = Path(f"/proc/{self.pid}/environ").read_bytes()
            for key in ("TEST_ACCESS", "TEST_SECRET"):
                token = cluster.env[key].encode()
                check(token not in self.path.read_bytes() and token not in environ, "Copied source credentials")

    def finish(self, sig=None):
        start = self.ready if sig is None else time.monotonic()
        if sig is not None:
            self.child.send_signal(sig)
        code = self.child.wait(timeout=10)
        if sig == signal.SIGKILL:
            check(code == -signal.SIGKILL, "Failed to kill the lab parent")
            while os.waitpid(self.pid, os.WNOHANG)[0] == 0:
                check(time.monotonic() - start < 10, "Orphaned lab worker")
                time.sleep(0.01)
        else:
            check(code == 0 or (sig == signal.SIGINT and code == 130), f"Unexpected CLI exit {code}")
        check(not Path(f"/proc/{self.pid}").exists(), "The worker was not reaped")
        for port in self.ports:
            with socket.socket() as sock:
                sock.settimeout(0.25)
                check(sock.connect_ex((LOOPBACK, port)) != 0, "Lab port remained open")
        if sig == signal.SIGINT:
            check(not self.path.parent.exists(), "Ctrl+C left a lab store behind")
        self.elapsed = time.monotonic() - start
        check(self.elapsed <= 10, "Lab shutdown exceeded 10 seconds")


@contextmanager
def launch(cluster, args, source):
    lab = Invocation(cluster, args)
    try:
        lab.read(cluster, args, source)
        yield lab
    finally:
        stop(lab.child)
        lab.child.stdout.close()
        # On assertion failure the harness may have killed the CLI before
        # it reaped the worker. Only reap our own adopted child, never a PID
        # that merely happens to have the same name.
        if lab.pid is not None:
            try:
                if os.waitpid(lab.pid, os.WNOHANG)[0] == 0:
                    os.kill(lab.pid, signal.SIGKILL)
                    os.waitpid(lab.pid, 0)
            except ChildProcessError:
                pass


def rehearse(cluster, args, source, order=None):
    with launch(cluster, (*args, "--rehearse"), source) as lab:
        check(lab.data["rehearsed"] is True, "Missing rehearsal marker")
        if args[2].startswith("offset="):
            check(lab.data["synthetic"] is True, "Synthetic positions were not disclosed")
        check(lab.data.get("orderEntry") == order, f"Wrong source order entry {lab.data.get('orderEntry')}")
        lab.finish()
        check(not any(cluster.pool.glob("lab-*")), "One-shot lab left files behind")
        startup = lab.ready - lab.started
        print(f"{args[2].split('=')[0]}  result {startup:.3f}s  exit {lab.elapsed:.3f}s", flush=True)
        check(startup < 3, "Rehearsal exceeded three seconds")
        return lab.data["before"], lab.data["after"]


def inspect(cluster, lab, retries, queues=2):
    def rows(*args):
        return cluster.run(*args, "--context-file", lab.path, context="lab")["rows"]

    topic, = rows("get", f"lab:topic/{TOPIC}")
    group, = rows("get", f"lab:group/{GROUP}")
    check(topic["fields"]["read_queues"] == queues and topic["fields"]["messages"] == 0,
          "Incorrect queue configuration or copied messages")
    check(group["fields"]["retry_max_times"] == retries, "Copied group from the wrong primary")
    check(not rows("ls", "queues", "--on", f"lab:group/{GROUP}"), "Copied consumer offsets")


def isolation(cluster):
    args = ("lab", "--from", f"prod:topic/{TOPIC},prod:group/{GROUP}")
    with launch(cluster, args, FIRST) as left:
        topics = cluster.run("ls", "topics", "--on", "lab:", context="lab")["rows"]
        addresses = {item["address"] for item in topics}
        check(f"topic/{TOPIC}" in addresses, "Missing copied Topic")
        check(addresses.isdisjoint({"topic/LabMode", "topic/LabFields"}), "Copied an unrequested Topic")
        # The implicit alias must also keep writes and receipts in the lab.
        patch = ("set", f"lab:topic/{TOPIC}", "read-queues=4")
        preview = cluster.run(*patch, context="lab")
        result = cluster.run(*patch, "--apply", "--expect", preview["digest"], context="lab")
        check(result["receiptSaved"] and (left.path.parent / "ops").is_dir(), "Lab receipt escaped its session")
        with launch(cluster, (*args, "--broker", SECOND), SECOND) as right:
            ambiguous = subprocess.run(
                [cluster.exe, "ls", "topics", "--on", "lab:", "--output", "json"],
                cwd=cluster.home, env=cluster.local, capture_output=True, timeout=10, stdin=subprocess.DEVNULL,
            )
            check(ambiguous.returncode != 0 and b"--context-file" in ambiguous.stdout, "Ambiguous lab was accepted")
            check(left.path.parent != right.path.parent and left.ports.isdisjoint(right.ports), "Labs share state")
            inspect(cluster, left, 16, queues=4)
            inspect(cluster, right, 13)
            dead = right.path.parent
            right.finish(signal.SIGKILL)
            check(dead.is_dir(), "Forced exit did not leave a cleanup fixture")
        with launch(cluster, args, FIRST) as replacement:
            check(not dead.exists() and left.path.is_file(), "Cleanup missed stale data or removed an active lab")
            inspect(cluster, left, 16, queues=4)
            inspect(cluster, replacement, 16)
            replacement.finish(signal.SIGINT)
        left.finish(signal.SIGINT)
    print("Two labs, eight loopback listeners, metadata isolation and crash recovery passed", flush=True)
