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

"""Reproduce the five S5-1 measurements. No production endpoints are accepted."""

import argparse
import json
import os
from pathlib import Path
import signal
import socket
import statistics
import sys
import time

import fields
import log_level
import offset
from process import Lab, collect, reserve


def emit(**values):
    print(json.dumps(values, sort_keys=True), flush=True)


def collisions():
    """Busy primary, fast listener, HA and NameServer ports must all invalidate the candidate."""
    for delta in (0, -2, 2, 1):
        with socket.socket() as busy:
            busy.bind(("127.0.0.1", 0))
            candidate = busy.getsockname()[1] - delta
            if not 1024 < candidate - 2 < candidate + 2 < 65536:
                raise RuntimeError("Invalid test port range")
            with reserve(candidate) as chosen:
                if chosen.main == candidate:
                    raise RuntimeError(f"Reserved an occupied port at delta {delta}")


def timing(start, repeats):
    elapsed, shutdown = [], []
    prior = None
    for index in range(repeats):
        with start() as lab:
            if prior and prior.exists():
                raise RuntimeError("Previous lab data survived the next start")
            lab.client.rehearse()
            elapsed.append(round((time.monotonic() - lab.start) * 1000, 3))
            lab.check()
            prior = lab.root
            emit(trial=index + 1, topic_readback=[4, 4], rehearsal_ms=elapsed[-1])
        shutdown.append(round(lab.seconds_to_exit * 1000, 3))
    emit(start_median_ms=statistics.median(elapsed), start_max_ms=max(elapsed), exit_ms=shutdown)
    return max(elapsed) < 3000, max(shutdown) <= 10000


def isolation(start):
    collisions()
    with start() as first:
        first.client.rehearse()
        with start() as second:
            second.client.rehearse()
            a = first.ports.broker_ports | {first.ports.ns}
            b = second.ports.broker_ports | {second.ports.ns}
            if a & b or first.root == second.root:
                raise RuntimeError("Two labs share ports or state")
            first.client.apply("set", "lab:topic/LabProbe", "read-queues=6", "write-queues=6")
            first.client.verify_topic(6)
            second.client.verify_topic(4)
            first.check()
            second.check()
            emit(collision_cases=4, loopback_listeners=len(a | b), simultaneous_queues=[6, 4])
            dead = second.root
            codes = second.close(force=True)
            if not dead.is_dir() or set(codes) != {-signal.SIGKILL}:
                raise RuntimeError("The forced-exit control did not leave a stale lab")
        with start() as replacement:
            if dead.exists() or not first.root.exists():
                raise RuntimeError("Restart cleanup failed or removed an active lab")
            replacement.client.rehearse()
            first.client.verify_topic(6)
            emit(after_kill="removed", survivor_queues=6, new_queues=4)
    return True


def parity(start, selected, candidate_layout):
    def collect(layout):
        values = {}
        if selected in ("all", "fields", "offset"):
            with start(layout=layout) as instance:
                if selected in ("all", "offset"):
                    values.update(offset.measure(instance.client))
                if selected in ("all", "fields"):
                    values.update(fields.measure(instance.client))
                instance.check()
        if selected in ("all", "logger", "expiry"):
            with start(layout=layout, signed=True) as instance:
                values.update(log_level.measure(instance.client, wait_for_expiry=selected == "expiry"))
                instance.check()
        emit(layout=layout, readbacks=values)
        return values

    candidate, control = collect(candidate_layout), collect("separate")
    expected = {"fields": 24, "logger": 1, "expiry": 1, "offset": 1, "all": 26}[selected]
    if len(candidate) != expected or candidate.keys() != control.keys():
        raise RuntimeError("Field coverage mismatch")
    if "log-level" in control and control["log-level"]["status"] != "verified":
        raise RuntimeError("The reference Broker did not verify the temporary log change")
    mismatches = sorted(key for key in control if json.dumps(
        candidate[key], sort_keys=True
    ) != json.dumps(control[key], sort_keys=True))
    emit(fields=len(control), matched=len(control) - len(mismatches), mismatches=mismatches)
    return not mismatches


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--runs", type=int, default=5)
    parser.add_argument("--case", default="all",
                        choices=["all", "startup", "isolation", "fields", "logger", "offset", "expiry"],
                        help="expiry additionally waits for the real log filter timers on both Brokers")
    layout = parser.add_mutually_exclusive_group()
    layout.add_argument("--embedded", dest="layout", action="store_const", const="embedded",
                        help="use the original EmbeddedBroker control instead of the default Broker builder")
    layout.add_argument("--separate", dest="layout", action="store_const", const="separate",
                        help="repeat startup/isolation with separate services")
    parser.set_defaults(layout="builder")
    args = parser.parse_args()
    if args.runs < 1 or args.layout == "separate" and args.case not in ("startup", "isolation"):
        parser.error("Use a positive run count. Use --separate only for startup or isolation.")
    os.umask(0o077)
    binaries = Path(os.environ["CARGO_TARGET_DIR"]).resolve(strict=True) / "debug"
    pool = Path(os.environ["XDG_STATE_HOME"]).resolve() / "rocketmq-lab-prototype"

    def start(*, layout=args.layout, signed=False):
        return Lab(binaries, pool, layout=layout, signed=signed)

    passed = True
    try:
        if args.case in ("all", "startup"):
            fast, clean = timing(start, args.runs)
            emit(start_under_3s=fast, exit_within_10s=clean)
            passed = fast and clean
        if args.case in ("all", "isolation"):
            passed &= isolation(start)
        if args.case in ("all", "fields", "logger", "offset", "expiry"):
            passed &= parity(start, args.case, args.layout)
    finally:
        # Reuse next-start collection on final exit, leaving active siblings intact.
        if pool.is_dir():
            collect(pool)
    emit(verdict="pass" if passed else "fail", case=args.case, layout=args.layout)
    return 0 if passed else 1


if __name__ == "__main__":
    sys.exit(main())
