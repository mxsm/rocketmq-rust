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

"""Accept only a complete, internally consistent watch.lag NDJSON stream.

Run with Python 3.9 or later. This checks the producer's evidence for one
bounded observation. It neither authenticates the source nor grants access.
"""

from itertools import product
import json
import re
import sys


MAX_ROUNDS = 60
MAX_LINE = 64 * 1024
MAX_STREAM = 512 * 1024
# The broker returns signed 64-bit positions. Both must be nonnegative.
MAX_LAG = 2**63 - 1
CONTEXT = re.compile(r"[a-zA-Z0-9][a-zA-Z0-9._-]{0,63}")
NAME = re.compile(r"[a-zA-Z0-9._%-]{1,127}")
EVENT = {"schema", "operation", "scope", "seq", "event", "round", "status",
         "coverage", "data", "warnings", "failures"}
SAMPLE = ("round", "status", "coverage", "data")
POINT = {"scheduledMs", "startedMs", "observedAtMs", "elapsedMs", "sourceSkewMs",
         "attempted", "succeeded", "expectedQueues", "observedQueues", "failureCount",
         "observedLag", "totalLag", "lagDelta", "gap"}
SUMMARY = {"rounds", "intervalSeconds", "recordedRounds", "completeRounds", "missingRounds",
           "windowMs", "firstTotalLag", "totalLag", "lagDelta", "trend", "rows", "samples"}
ROW = {"broker", "queueId", "firstLag", "lag", "lagDelta", "trend", "grewEveryInterval", "values"}


def require(condition):
    if not condition:
        raise ValueError("incomplete or inconsistent watch")


def invalid_number(_):
    raise ValueError("expected integers or decimal strings")


def unique(pairs):
    obj = dict(pairs)
    require(len(obj) == len(pairs))
    return obj


def count(n, maximum, minimum=0):
    require(type(n) is int and minimum <= n <= maximum)
    return n


def decimal(text, bits=128):
    require(isinstance(text, str) and re.fullmatch(r"0|[1-9][0-9]{0,38}", text))
    number = int(text)
    require(number < 2**bits)
    return number


def trend(values):
    differences = [b - a for a, b in zip(values, values[1:])]
    if min(differences) < 0 < max(differences):
        return "mixed"
    if min(differences) < 0:
        return "recovering"
    return "rising" if max(differences) > 0 else "steady"


def probe_states(visible, hidden, residual, probes):
    """Yield checks per displayed queue followed by the undisplayed subtotal."""
    # Zero commit alone costs one check, both zero offsets cost two. A lag
    # of MAX_LAG forces a zero commit. At most three displayed queues give
    # at most eight choices, regardless of the number of hidden queues.
    options = [(1,) if lag == MAX_LAG else (0, 1 if lag else 2) for lag in visible]
    for costs in product(*options):
        left = probes - sum(costs)
        # Only queues with a zero commit can contribute MAX_LAG.
        # The probe budget caps this loop at 65.
        for both in range(max(0, left - hidden), left // 2 + 1):
            single = left - 2 * both
            neither = hidden - both - single
            if single <= residual <= single * MAX_LAG + neither * (MAX_LAG - 1):
                yield (*costs, left)
                break


def check_probes(series, totals, hidden, probes):
    previous = None
    remainder = []
    for i, total in enumerate(totals):
        shown = [values[i] for values in series]
        residual = total - sum(shown)
        require(0 <= residual <= hidden * MAX_LAG)
        choices = set()
        for state in probe_states(shown, hidden, residual, probes[i]):
            # A zero commit makes lag equal to the broker offset. A drop
            # then proves a rewind. Otherwise the commit could have advanced.
            if i and any(cost and row[i] < row[i - 1] for cost, row in zip(state, series)):
                continue
            # Each hidden queue costs at most two probes. If even one
            # commit were positive, those checks would fit on the others.
            if i and residual < remainder[-1] and state[-1] > 2 * (hidden - 1):
                continue
            # Nonzero offsets cannot become zero. Test each displayed queue
            # and the hidden subtotal without assigning identities to it.
            if previous is None or any(all(now <= old for now, old in zip(state, prior)) for prior in previous):
                choices.add(state)
        require(choices)
        previous = choices
        remainder.append(residual)
    return remainder


def check_rows(rows, totals, sources, queues, probes):
    require(isinstance(rows, list) and len(rows) <= min(queues, 3))
    lengths, series, order = {}, [], []
    for row in rows:
        require(isinstance(row, dict) and set(row) == ROW)
        name, q = row["broker"], count(row["queueId"], queues - 1)
        require(NAME.fullmatch(name))
        lengths[name] = max(lengths.get(name, 0), q + 1)
        require(isinstance(row["values"], list) and len(row["values"]) == len(totals))
        values = [decimal(v, 63) for v in row["values"]]
        require(any(values))
        delta = values[-1] - values[0]
        require(row["firstLag"] == str(values[0]) and row["lag"] == str(values[-1]))
        require(row["lagDelta"] == str(delta) and row["trend"] == trend(values))
        require(row["grewEveryInterval"] is all(a < b for a, b in zip(values, values[1:])))
        order.append((-abs(delta), -max(values), name, q))
        series.append(values)

    # Queue IDs are per broker. Each other source needs at least one queue.
    require(len(lengths) <= sources and sum(lengths.values()) + sources - len(lengths) <= queues)
    keys = {entry[2:] for entry in order}
    require(order == sorted(order) and len(keys) == len(rows))
    hidden = queues - len(rows)
    remainder = check_probes(series, totals, hidden, probes)
    if len(rows) < 3:
        # The producer filters all-zero histories only after ranking.
        require(not any(remainder))
    else:
        # No omitted queue can outrank the last displayed row by net change.
        limit, peak = -order[-1][0], -order[-1][1]
        change = abs(remainder[-1] - remainder[0])
        require(change <= hidden * limit)
        if change == hidden * limit:
            # All hidden queues tie on net change. An earlier key must
            # then have a strictly smaller peak. Count only keys forced
            # by the observed IDs, leaving unknown queue layouts open.
            broker, q = order[-1][2:]
            earlier = sum(size for name, size in lengths.items() if name < broker) + q
            unseen = earlier - sum(key < (broker, q) for key in keys)
            require(max(remainder) <= hidden * peak - unseen)


def check_summary(summary, samples):
    n = len(samples)
    info = summary["data"]
    require(isinstance(info, dict) and set(info) == SUMMARY)
    require(type(summary["exitCode"]) is int and summary["exitCode"] == 0)
    require(count(info["rounds"], MAX_ROUNDS, 2) == n)
    require(count(info["recordedRounds"], MAX_ROUNDS) == count(info["completeRounds"], MAX_ROUNDS) == n)
    require(count(info["missingRounds"], MAX_ROUNDS) == 0)
    interval = count(info["intervalSeconds"], 60, 1)
    require((n - 1) * interval + 8 <= 600)
    # Strict comparison distinguishes 0/1 from booleans in replayed samples.
    require(json.dumps(info["samples"], sort_keys=True) == json.dumps(samples, sort_keys=True))
    require(json.dumps(summary["coverage"], sort_keys=True) == json.dumps(samples[-1]["coverage"], sort_keys=True))
    totals, probes = [], []
    previous_end = 0
    for i, sample in enumerate(samples):
        coverage, data = sample["coverage"], sample["data"]
        require(isinstance(coverage, dict) and set(coverage) == {"expectedSources", "observedSources", "truncated"})
        require(isinstance(data, dict) and set(data) == POINT)
        # A changed source or queue count cannot support a complete window.
        require(coverage == samples[0]["coverage"])
        require(data["expectedQueues"] == samples[0]["data"]["expectedQueues"])
        expected = count(coverage["expectedSources"], 64, 1)
        require(count(coverage["observedSources"], 64) == expected and coverage["truncated"] is False)
        require(data["gap"] is None and count(data["failureCount"], 0) == 0)
        queues = count(data["observedQueues"], 10000, expected)
        require(decimal(data["expectedQueues"], 64) == queues)
        base = expected + 3  # discovery, two route reads and one stats request per source
        attempts = count(data["attempted"], base + min(128, queues * 2), base)
        require(attempts == count(data["succeeded"], attempts))
        # In a comparable window a nonzero offset cannot return to zero.
        require(not probes or attempts - base <= probes[-1])
        probes.append(attempts - base)
        due = count(data["scheduledMs"], 592000)
        start = count(data["startedMs"], 600000)
        elapsed = count(data["elapsedMs"], 7999)
        count(data["sourceSkewMs"], elapsed if expected > 1 else 0)
        decimal(data["observedAtMs"], 64)
        require(due == i * interval * 1000 and due <= start < due + interval * 1000)
        require(due >= previous_end and (i != 0 or start == 0))
        previous_end = start + elapsed
        require(previous_end < ((n - 1) * interval + 8) * 1000)
        total = decimal(data["totalLag"])
        require(data["observedLag"] == data["totalLag"])
        require(data["lagDelta"] == (str(total - totals[-1]) if totals else None))
        totals.append(total)
    require(count(info["windowMs"], 600000) == samples[-1]["data"]["startedMs"])
    require(info["firstTotalLag"] == str(totals[0]) and info["totalLag"] == str(totals[-1]))
    require(info["trend"] == trend(totals) and info["lagDelta"] == str(totals[-1] - totals[0]))
    check_rows(info["rows"], totals, expected, queues, probes)


def validate(stream):
    """Read binary input through EOF. Return a verified successful summary or raise ValueError."""
    try:
        return read_records(stream)
    except (TypeError, KeyError, RecursionError) as error:
        raise ValueError("invalid watch record") from error


def read_records(stream):
    size, scope, samples, clean = 0, None, [], True
    for seq in range(1, MAX_ROUNDS + 2):
        line = stream.readline(MAX_LINE + 1)
        size += len(line)
        require(line.endswith(b"\n") and len(line) <= MAX_LINE and size <= MAX_STREAM)
        event = json.loads(line.decode("utf-8"), object_pairs_hook=unique,
                           parse_float=invalid_number, parse_constant=invalid_number)
        require(isinstance(event, dict) and event["schema"] == "rocketmq.admin/v1")
        require(event["operation"] == "watch.lag" and count(event["seq"], MAX_ROUNDS + 1) == seq)
        if scope is None:
            scope = event["scope"]
            require(isinstance(scope, dict) and set(scope) == {"context", "group", "topic"})
            require(CONTEXT.fullmatch(scope["context"]) and NAME.fullmatch(scope["group"]))
            require(NAME.fullmatch(scope["topic"]) and not scope["topic"].startswith(("%RETRY%", "%DLQ%")))
        require(event["scope"] == scope)
        # Drain a failed observation through its summary, so that the checker
        # cannot close a healthy producer's pipe midway through a partial run.
        clean &= event["status"] == "complete" and event["failures"] == [] and event["warnings"] == []
        if event["event"] == "summary":
            require(set(event) == EVENT | {"exitCode"} and count(event["round"], MAX_ROUNDS) == len(samples))
            require(stream.read(1) == b"" and clean)
            check_summary(event, samples)
            return event
        require(set(event) == EVENT and event["event"] == "round" and count(event["round"], MAX_ROUNDS) == seq)
        samples.append({key: event[key] for key in SAMPLE})
    raise ValueError("missing summary")


def main(stream):
    try:
        validate(stream)
    except (ValueError, OSError):
        print("Watch incomplete or inconsistent.", file=sys.stderr)
        return 70
    print("Complete watch verified.")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.stdin.buffer))
