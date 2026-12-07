# NameServer route end-to-end benchmark

This harness measures a real RocketMQ remoting request from client write through
response read. It can drive either the Rust NameServer built from the current
commit or an external Java 5.5.0 distribution with the same deterministic
workload manifest and seed.

The `smoke` workload is a wiring and regression check. It is not a production
capacity result. The 20k/100k Topic profiles are the capacity workloads; run
them on an otherwise idle, fixed-frequency host before changing production
defaults.

Registration writes replay the initial request by default. Set
`compressedRegister` to `true` to encode the broker body in compressed form
and checksum the transmitted bytes. Set `registrationChange` to `version`
to advance that broker's data-version counter on every write, or to `churn`
to also replace 1% of its topic names (at least one). Each broker's counter
continues from warm-up into measurement. The harness prepares changed requests
in bounded batches before timing their network round trips. Reported trace
throughput excludes this client-side preparation.

## Reproduce

```powershell
.\scripts\run_namesrv_route_e2e_bench.ps1 -Server rust -Profile p0 -Workload smoke
.\scripts\run_namesrv_route_e2e_bench.ps1 -Server rust -Profile p1 -Workload smoke
.\scripts\run_namesrv_route_e2e_bench.ps1 -Server java -Profile java-5.5.0 -Workload smoke `
  -JavaRocketmqHome D:\path\to\rocketmq-5.5.0 -JavaHome D:\path\to\jdk
```

The Rust `p0` profile uses safe defaults. The Rust `p1` profile writes an
isolated run-local configuration enabling typed zone filtering, the bounded
versioned response cache, and enforced semantic admission. It does not modify
repository or user configuration.

Each run writes immutable inputs and raw outputs under
`target/namesrv-bench/<server>-<profile>-<workload>-<timestamp>/`:

- `route-benchmark.json` and `route-benchmark.csv`: QPS, p50/p95/p99/p99.9,
  response bytes, and errors;
- `process-metrics.json`: process-tree CPU and sampled RSS;
- `run-metadata.json`: commit, fixture SHA-256, server/profile, timestamp, and
  explicit `null` for unsupported allocation/op data;
- `logs/`: benchmark and server logs.

Compare absolute values first, then calculate `P1/P0` and `P1/Java` from the
raw JSON. Never compare runs with different fixture hashes, workload names,
host power modes, or concurrent background load.

## 2026-08-11 Windows smoke result

All three runs used seed `9191`, fixture SHA-256
`dcd10b127dc37510039707f71118a4d0d1d773a7a43c52ece9cfe8735132bb8c`,
16 logical CPUs, 100 Topics, 10 Brokers, route width 4, 16 connections, and
2,000 operations. P0 is commit `7d67d2063`; P1 and the Java client harness are
commit `838d7a1e9`. Java is the local RocketMQ 5.5.0 distribution.

| Measurement | Rust P0 | Rust P1 | Java 5.5.0 | P1 vs P0 | P1 vs Java |
|---|---:|---:|---:|---:|---:|
| QPS | 34,608.78 | 39,920.40 | 12,810.04 | +15.3% | +211.6% |
| p50 | 240 us | 229 us | 878 us | -4.6% | -73.9% |
| p95 | 882 us | 746 us | 2,772 us | -15.4% | -73.1% |
| p99 | 4,513 us | 3,714 us | 6,491 us | -17.7% | -42.8% |
| p99.9 | 5,589 us | 4,455 us | 8,762 us | -20.3% | -49.2% |
| errors | 0 | 0 | 0 | unchanged | unchanged |
| CPU delta | 2.219 s | 2.375 s | 8.469 s | +7.0% | -72.0% |
| sampled peak RSS | 50.72 MB | 59.05 MB | 353.70 MB | +16.4% | -83.3% |
| allocation/op | N/A | N/A | N/A | N/A | N/A |

This smoke run shows a real P1 improvement over P0 and a substantial advantage
over Java for this small workload, but it does **not** meet the P1 engineering
targets of +30% QPS, -30% p99, and RSS within +10% of P0. Therefore the
response cache and typed-zone fast path remain disabled in the production
baseline, and admission remains observe-only. The raw artifacts are intentionally
kept under ignored `target/namesrv-bench` storage and must be rerun for the
20k/100k Topic profiles before production enablement.

## 2026-12-06 Linux comparison with Java 5.5.0

Commit `ada4335a5`, built with the release image's features
(`observability,otlp-metrics,otlp-traces,otlp-logs,allocator-mimalloc`), against
the `apache/rocketmq:5.5.0` image with its default JVM settings (OpenJDK 8,
`-Xms1g -Xmx1g`). Docker Desktop on Windows (WSL 2, 16 logical CPUs): the
NameServer container on CPUs 0-7, the benchmark container on CPUs 8-15, on one
Docker network. The benchmark runs in external-server mode
(`NAMESRV_BENCH_ENDPOINT`). Each run uses a fresh NameServer, one warm-up pass
and one measured pass. CPU is the NameServer container's cgroup CPU time during
the measured pass, divided by operations; RSS is the server process's `VmHWM`.
Medians of 4 rounds with alternating order; every run had zero errors.

The workloads are custom profiles passed with `NAMESRV_BENCH_MANIFEST` (seed
`9191`, 50% standard JSON, no zone requests):

| Workload | Topics | Brokers | Brokers per topic | Connections | Operations | Writes |
|---|---:|---:|---:|---:|---:|---:|
| reg-noop-2k / 5k / 10k | 2,000 / 5,000 / 10,000 | 1 | 1 | 1 | 200 | 100% |
| read-20k-w4-1m / w16-1m | 20,000 | 20 | 4 / 16 | 64 | 1,000,000 | 0 |
| mixed-20k-w4 | 20,000 | 20 | 4 | 64 | 40,000 | 1% |
| mem-20k / mem-20k-w4 / mem-100k | 20,000 / 20,000 / 100,000 | 20 | 1 / 4 / 1 | 1 | 100 | 0 |

| Workload | Rust ops/s | Java ops/s | Rust / Java | Rust CPU/op | Java CPU/op | Rust p99 | Java p99 | Rust RSS | Java RSS |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| reg-noop-2k | 917 | 598 | 1.53 | 2.20 ms | 12.65 ms | 1.57 ms | 2.85 ms | 80 MB | 617 MB |
| reg-noop-5k | 380 | 353 | 1.08 | 5.19 ms | 11.83 ms | 3.58 ms | 4.15 ms | 88 MB | 609 MB |
| reg-noop-10k | 173 | 169 | 1.02 | 11.35 ms | 17.92 ms | 7.75 ms | 10.63 ms | 92 MB | 622 MB |
| read-20k-w4-1m | 122,664 | 89,772 | 1.37 | 49.1 us | 59.8 us | 1.27 ms | 2.42 ms | 182 MB | 643 MB |
| read-20k-w16-1m | 117,068 | 63,777 | 1.84 | 57.3 us | 80.6 us | 1.52 ms | 3.93 ms | 388 MB | 787 MB |
| mixed-20k-w4 | 70,071 | 36,935 | 1.90 | 106.0 us | 133.6 us | 3.39 ms | 6.07 ms | 404 MB | 654 MB |
| mem-20k | 5,544 | 2,084 | 2.66 | 0.66 ms | 7.87 ms | 0.27 ms | 0.81 ms | 78 MB | 459 MB |
| mem-20k-w4 | 5,502 | 2,336 | 2.36 | 1.24 ms | 5.54 ms | 0.25 ms | 0.80 ms | 118 MB | 461 MB |
| mem-100k | 5,923 | 2,255 | 2.63 | 1.41 ms | 10.71 ms | 0.25 ms | 0.68 ms | 202 MB | 624 MB |

CPU per operation for the short `mem-*` and `reg-noop-*` runs includes fixed
startup and JIT work and is only indicative. One Java round of read-20k-w4-1m
(28.7k ops/s) was an outlier; the median is unaffected. With the system
allocator instead of mimalloc, Rust's RSS is lower at small and medium sizes
(21 MB for reg-noop-2k, 42 MB for mem-20k, 151 MB for mem-100k, about 280 MB for
mixed-20k-w4) and throughput is similar.

## 2026-12-08 Linux comparison with Java 5.5.0

The 2026-12-08 run compared RocketMQ-Rust `b50857796` with Apache RocketMQ 5.5.0 on one Docker Desktop Linux engine. Rust 1.95.0 built the NameServer in release mode with the release image’s features (`observability,otlp-metrics,otlp-traces,otlp-logs,allocator-mimalloc`). Java used the stock `apache/rocketmq:5.5.0` image, Temurin OpenJDK 8u482 and its default 1 GiB heap. The NameServer used logical CPUs 0–7 and the same Rust client used CPUs 8–15 on a local Docker bridge. Both implementations used seed `20261205`. The workload manifest set `standardJsonPercent` to 50 and `zonePercent` to 0. For each workload, four rounds alternated the two implementations. Each run started a fresh NameServer, warmed it with one client invocation and measured a second invocation. All 104 measured traces completed with zero errors across 16,333,600 operations.

The 2026-12-06 table above used seed `9191`. The following medians use the new seed for both servers.

`reg-noop` repeats the same table and version, `reg-version` advances the Broker’s data version at each write, and `reg-churn` also replaces 1% of topic names. The `-z` profiles use zlib-compressed registration bodies. The mixed trace contains 39,600 route reads and 400 registrations of 4,000 topics. Its latency columns include both operations.

Throughput and latency come from the recorded request trace. CPU per operation divides the NameServer container’s cgroup CPU time over the entire second client invocation by the recorded operations. This includes opening connections, preparing the topology, internal warm-up, the trace, Criterion route reads after the trace and connection shutdown. The memory profiles record 100 operations and the registration profiles record 200, so their CPU figures include these fixed steps. Peak RSS is the kernel-reported `VmHWM` of the NameServer process, sampled when the second client invocation ends. In two Rust runs, the same PID reported a slightly lower final value than before measurement. It went from 195,088 to 194,824 KiB in round 2 of `mem-100k` and from 80,332 to 80,156 KiB in round 4 of `mem-20k`. Taking the larger of each run’s two readings would move the four-round `mem-100k` median from 191.2 to 191.3 MiB and leave `mem-20k` at 78.6 MiB. The table uses the final reading for every run.

| Workload | Rust ops/s | Java ops/s | Rust / Java | Rust CPU µs/op | Java CPU µs/op | Rust p99 ms | Java p99 ms | Rust peak MiB | Java peak MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `reg-noop-2k` | 1,645 | 609 | 2.70 | 1,172.74 | 12,706.84 | 0.886 | 2.697 | 56.0 | 616.8 |
| `reg-noop-5k` | 934 | 309 | 3.02 | 2,081.57 | 12,794.40 | 1.556 | 5.034 | 64.2 | 614.8 |
| `reg-noop-10k` | 422 | 163 | 2.58 | 4,199.24 | 20,464.40 | 3.368 | 11.136 | 73.3 | 622.2 |
| `read-20k-w4-1m` | 128,710 | 95,267 | 1.35 | 46.90 | 56.95 | 1.087 | 2.168 | 179.1 | 636.9 |
| `read-20k-w16-1m` | 120,082 | 65,284 | 1.84 | 56.53 | 80.09 | 1.296 | 3.881 | 358.0 | 784.8 |
| `mixed-20k-w4` | 93,540 | 34,772 | 2.69 | 68.83 | 139.85 | 1.836 | 6.593 | 318.7 | 648.9 |
| `mem-20k` | 5,603 | 1,988 | 2.82 | 626.56 | 7,054.35 | 0.265 | 0.857 | 78.6 | 450.9 |
| `mem-20k-w4` | 5,855 | 2,156 | 2.72 | 979.24 | 6,387.91 | 0.265 | 0.779 | 107.8 | 466.5 |
| `mem-100k` | 5,680 | 2,001 | 2.84 | 1,054.82 | 13,079.32 | 0.258 | 0.817 | 191.2 | 624.4 |
| `reg-noop-10k-z` | 437 | 111 | 3.95 | 4,471.03 | 24,617.91 | 3.019 | 13.332 | 71.6 | 616.4 |
| `reg-version-5k` | 513 | 308 | 1.67 | 3,752.72 | 11,383.52 | 2.921 | 4.871 | 63.1 | 606.8 |
| `reg-version-10k-z` | 268 | 104 | 2.58 | 7,241.14 | 22,892.80 | 5.389 | 14.281 | 70.0 | 609.8 |
| `reg-churn-10k` | 209 | 133 | 1.56 | 9,481.44 | 24,110.02 | 6.787 | 19.852 | 116.4 | 641.2 |

At four and sixteen Brokers per topic, Rust served 1.35× and 1.84× the Java route-read throughput. With 1% registrations, the median was 93,540 operations/s for Rust and 34,772 for Java. Their end-to-end p99 values were 1.836 and 6.593 ms. A compressed unchanged registration of 10,000 topics reached 437 operations/s on Rust and 111 on Java.

<details>
<summary>Reproduce the workload manifest</summary>

The benchmark hashes the entire manifest before selecting a profile. Run this Python 3 snippet in a temporary directory to create the same input file, including the profiles outside this comparison. Set `NAMESRV_MANIFEST` to the absolute path of the resulting `namesrv-workloads.json`.

```python
import hashlib
import json
from pathlib import Path

rows = """read-20k-w4-800k 20000 20 4 64 800000 0 0 50
mem-20k-w4 20000 20 4 1 100 0 0 50
mem-100k 100000 20 1 1 100 0 0 50
mem-20k 20000 20 1 1 100 0 0 50
reg-noop-5k 5000 1 1 1 200 100 0 50
reg-noop-2k 2000 1 1 1 200 100 0 50
reg-noop-10k 10000 1 1 1 200 100 0 50
reg-noop-40k 40000 1 1 1 100 100 0 50
read-20k-w4 20000 20 4 64 200000 0 0 50
mixed-20k-w4 20000 20 4 64 40000 1 0 50
topics-20k-width-1 20000 1000 1 64 100000 5 0 50
topics-100k-width-4 100000 1000 4 256 200000 5 10 50
topics-100k-width-16 100000 1000 16 1024 200000 5 10 50
read-20k-w4-1m 20000 20 4 64 1000000 0 0 50
reg-noop-5k-2k 5000 1 1 1 2000 100 0 50
read-20k-w16-1m 20000 20 16 64 1000000 0 0 50
mem-20k-w16 20000 20 16 1 100 0 0 50
read-20k-w16-200k-c8 20000 20 16 8 200000 0 0 50
read-20k-w16-200k 20000 20 16 64 200000 0 0 50
reg-noop-10k-1k 10000 1 1 1 1000 100 0 50
reg-noop-10k-z 10000 1 1 1 200 100 0 50 true unchanged
reg-noop-40k-z 40000 1 1 1 200 100 0 50 true unchanged
reg-version-5k 5000 1 1 1 200 100 0 50 false version
reg-version-10k-z 10000 1 1 1 200 100 0 50 true version
reg-churn-10k 10000 1 1 1 200 100 0 50 false churn""".splitlines()
fields = "topics brokers routeWidth connections operations writePercent zonePercent standardJsonPercent".split()
profiles = []
for line in rows:
    name, *values = line.split()
    profile = {"name": name, **dict(zip(fields, map(int, values[:8])))}
    if len(values) > 8:
        profile.update(compressedRegister=values[8] == "true", registrationChange=values[9])
    profiles.append(profile)
data = {"schemaVersion": 1, "seed": 20261205, "profiles": profiles}
content = (json.dumps(data, indent=2) + "\n").replace("\n", "\r\n").encode()
assert hashlib.sha256(content).hexdigest() == "9853502337d5adf701b0ecc687d6a400d00792bda04c6f41577c70c4331167a5"
Path("namesrv-workloads.json").write_bytes(content)
```

</details>

<details>
<summary>Run the four Docker rounds</summary>

Use a standalone checkout of `b508577960d952e3896323ba0591e39c4d70b310` and run the Bash script below from its root. It builds the public Dockerfile’s builder stage locally, writes the per-phase JSON and the service counters to a temporary directory, and uses a fresh server for every table cell.

The measured host used the x86-64 Docker Desktop Linux engine 29.9.2. Each CPU set had four physical cores with two hardware threads per core. The measured Rust executables had SHA-256 `43a1f45e052c0ca5fa11286b6ff0e7bb44f2d1e560dbd282e939df58b7b823ad` for the release NameServer and `40e188cb095555caccf749908ead2abdb578a474a275cc82212c0939c9b5c5f5` for the fixed client.

```bash
#!/usr/bin/env bash
set -euo pipefail

# Run from the RocketMQ-Rust checkout. Point NAMESRV_MANIFEST at the generated input file.
: "${NAMESRV_MANIFEST:?Set NAMESRV_MANIFEST to the absolute path of namesrv-workloads.json}"
source_dir=$(pwd -P)
revision=$(git rev-parse HEAD)
lab=$(mktemp -d)
name="namesrv-compare-$(basename "$lab" | tr '[:upper:]' '[:lower:]' | tr -cd 'a-z0-9-')"
cp "$NAMESRV_MANIFEST" "$lab/namesrv-workloads.json"
mkdir "$lab/results"
git archive -o "$lab/src.tar" "$revision"
git init --quiet --bare "$lab/revision.git"
git -C "$lab/revision.git" fetch --quiet --no-tags --depth=1 "$source_dir" "$revision"
git -C "$lab/revision.git" update-ref refs/heads/measurement "$revision"
git -C "$lab/revision.git" symbolic-ref HEAD refs/heads/measurement
server='' client='' network='' target='' image=''
cleanup() {
  local status=$? id
  trap - EXIT
  for id in "$server" "$client"; do
    [[ -z $id ]] || docker rm -f "$id" >/dev/null || status=1
  done
  [[ -z $network ]] || docker network rm "$network" >/dev/null || status=1
  [[ -z $target ]] || docker volume rm "$target" >/dev/null || status=1
  [[ -z $image ]] || docker image rm "$image" >/dev/null || status=1
  echo "$revision results in $lab/results"
  exit "$status"
}
trap cleanup EXIT
docker build --target builder-base -f docker/Dockerfile.base -t "$name-builder" .
image="$name-builder"
network=$(docker network create "$name-net")
target=$(docker volume create "$name-target")
docker run --rm -v "$lab:/work:ro" -v "$target:/target" -w /src \
  -e CARGO_HOME=/cargo -e CARGO_TARGET_DIR=/target -e CARGO_INCREMENTAL=0 -e CARGO_BUILD_JOBS=5 "$image" bash -euc '
  tar -xmf /work/src.tar
  cargo build --locked --release -p rocketmq-namesrv --bin rocketmq-namesrv-rust \
    --features observability,otlp-metrics,otlp-traces,otlp-logs,allocator-mimalloc
  install -m 755 /target/release/rocketmq-namesrv-rust /target/namesrv-production
  cargo bench --locked -p rocketmq-namesrv --bench namesrv_route_e2e_bench --no-run \
    --message-format=json > /target/client-artifacts.json
  exe=$(sed -n "s@^.*\"executable\":\"\([^\"]*/namesrv_route_e2e_bench-[a-f0-9]*\)\".*@\1@p" \
    /target/client-artifacts.json | tail -1)
  test -x "$exe"
  install -m 755 "$exe" /target/namesrv-route-bench
'
client=$(docker run -d --network "$network" --cpuset-cpus 8-15 -v "$lab:/work" -v "$target:/target:ro" \
  -e GIT_DIR=/work/revision.git -e GIT_CONFIG_COUNT=1 -e GIT_CONFIG_KEY_0=safe.directory -e GIT_CONFIG_VALUE_0=/work/revision.git \
  -e NAMESRV_BENCH_JAVA_VERSION=5.5.0 "$image" bash -euc '
  install -m 755 /target/namesrv-route-bench /tmp/nsf08-bench
  exec sleep infinity')

pass() {
  docker exec -e NAMESRV_BENCH_ENDPOINT=namesrv:9876 -e NAMESRV_BENCH_MANIFEST=/work/namesrv-workloads.json \
    -e NAMESRV_BENCH_SERVER="$side-external" -e NAMESRV_BENCH_WORKLOAD="$profile" \
    -e NAMESRV_BENCH_PROFILE="$side-r$round-$profile-$1" -e NAMESRV_BENCH_OUTPUT="/work/results/$label/$1" \
    "$client" bash -euc '
    for ((i=0;i<300;i++)); do
      if (exec 3<>/dev/tcp/namesrv/9876) 2>/dev/null; then break; fi
      if ((i==299)); then exit 2; fi
      sleep .2
    done
    mkdir -p "$NAMESRV_BENCH_OUTPUT"
    run=$(mktemp -d)
    cd "$run"
    /tmp/nsf08-bench --bench --warm-up-time 0.01 --measurement-time 0.01 \
      --sample-size 10 >"$NAMESRV_BENCH_OUTPUT/bench.log" 2>&1
    IFS=, read -r _ _ actual ops reads regs errs _ _ _ _ _ _ bytes _ < <(tail -1 "$NAMESRV_BENCH_OUTPUT/route-benchmark.csv" | tr -d "\r")
    [[ "$actual" == "$NAMESRV_BENCH_WORKLOAD" && "$errs" == 0 ]]
    ((ops>0 && ops==reads+regs && (reads==0 || bytes>0)))
  '
}
snapshot() {
  docker exec -i "$server" sh -s -- "$1" "$side" <<'SH'
set -eu
cpu() { awk '$1=="usage_usec" {print $1,$2; seen=1} END {if(!seen) exit 1}' /sys/fs/cgroup/cpu.stat; }
[ "$1" != after ] || cpu
found=0
for p in /proc/[0-9]*; do
  [ -r "$p/comm" ] || continue
  read -r n < "$p/comm" || continue
  case "$2:$n" in
    rust:nsf08-namesrv) ;;
    java:java) tr '\000' ' ' < "$p/cmdline" | grep -q 'org.apache.rocketmq.namesrv.NamesrvStartup' || continue ;;
    *) continue ;;
  esac
  found=$((found+1))
  echo "pid ${p##*/}"
  awk '$1=="VmHWM:" && $2>0 {print $1,$2,$3; seen=1} END {if(!seen) exit 1}' "$p/status"
done
[ "$found" -eq 1 ]
[ "$1" != before ] || cpu
SH
}
profiles=(reg-noop-2k reg-noop-5k reg-noop-10k read-20k-w4-1m read-20k-w16-1m
  mixed-20k-w4 mem-20k mem-20k-w4 mem-100k reg-noop-10k-z reg-version-5k reg-version-10k-z reg-churn-10k)
for round in 1 2 3 4; do
  if ((round % 2)); then sides=(rust java); else sides=(java rust); fi
  for profile in "${profiles[@]}"; do
    for side in "${sides[@]}"; do
      label="$side-r$round-$profile"
      if [[ $side == rust ]]; then
        server=$(docker run -d --network "$network" --network-alias namesrv --cpuset-cpus 0-7 \
          -v "$target:/target:ro" -e ROCKETMQ_HOME=/tmp/nsf08-home "$image" bash -euc '
          cp /target/namesrv-production /tmp/nsf08-namesrv
          mkdir -p "$ROCKETMQ_HOME" && cd "$ROCKETMQ_HOME"
          exec /tmp/nsf08-namesrv --listenPort 9876 --bindAddress 0.0.0.0')
      else
        server=$(docker run -d --network "$network" --network-alias namesrv --cpuset-cpus 0-7 \
          apache/rocketmq:5.5.0 sh mqnamesrv)
      fi
      pass warm
      snapshot before >"$lab/results/$label/before.txt"
      pass run
      snapshot after >"$lab/results/$label/after.txt"
      awk '$1=="pid" {if(n++ && $2 != pid) exit 1; pid=$2}
           $1=="usage_usec" {if(c++ && $2<=previous) exit 1; previous=$2}
           END {if(n!=2 || c!=2) exit 1}' "$lab/results/$label/"{before,after}.txt
      docker rm -f "$server" >/dev/null
      server=''
    done
  done
done
```

</details>

## Metric boundaries

- `rocketmq_namesrv_route_request_latency` is handler latency only.
- `rocketmq_namesrv_route_stage_latency` separates typed filter, legacy zone
  hook, and live encode work.
- `rocketmq_namesrv_route_response_write_latency` ends when the transport
  channel accepts or rejects the response; it is not peer acknowledgement.
- `rocketmq_namesrv_route_end_to_end_latency` starts at transport dispatch and
  includes hooks, handler, and response-channel completion.
- Cache and admission labels are fixed enums. Topic, Broker address, and remote
  IP are deliberately excluded.

### Reading the RSS figures

`VmHWM` includes registration, route reads and connection setup. The historical
`mem-*` profiles use one connection, while the read profiles use 64. To measure
what reading adds, sample `Rss` in `/proc/<pid>/smaps_rollup` at each phase of
one server process, keeping the client connections open. A Docker Linux run on
December 7–8, 2026 used 20,000 topics, 20 brokers, route width 16, 64 client
connections and eight server workers. Each row follows one uninstrumented PID.

| Allocator | After registration (KiB) | After reading every topic once (KiB) | After 200,000 additional reads (KiB) |
| --- | ---: | ---: | ---: |
| glibc | 303,460 | 311,376 | 325,708 |
| mimalloc | 347,636 | 351,272 | 337,908 |

Reading established the remaining 44 client sessions and added about 6.2 MiB
of live Rust allocations. In separate runs with page tracking, resident pages
containing live allocations grew by 20,188 KiB with glibc and 8,740 KiB with
mimalloc. Resident pages previously used by Rust and now empty grew by 1,144 KiB
with glibc and fell by 26,132 KiB with mimalloc. Thread stacks added 980 KiB
with each allocator. Including file-backed pages and the remaining named
mimalloc arena pages accounted for the total RSS changes of +22,324 and
−16,784 KiB to within 16 KiB. Route-response caching and acting-master views
were disabled for these measurements.

The original cache constructor requested 525,816 bytes even when caching was
disabled. A prototype that deferred this allocation was dropped after median
`mixed-20k-w4` throughput fell 3.27% in six paired rounds and 5.04% in a
balanced 48-run confirmation. Both results exceeded the 2% loss budget.

## Rollout and rollback

1. Shared route views and disabled-metrics freshness gating are always active.
2. Set `namesrvTypedZoneRouteShadow=true`; compare route digests before setting
   `namesrvTypedZoneRouteEnable=true`.
3. Keep `namesrvRouteResponseCacheEnable=false`. Route responses are written
   directly, which costs less than a cache lookup: on Linux with 20,000 topics
   the cache raised server CPU per read by 5-34% at width 4 and 26-31% at
   width 16, lowered QPS, and raised peak RSS.
4. Keep `namesrvWorkloadAdmissionObserveOnly=true` until classification and
   saturation metrics are clean; then enable rejection.

Disable each switch independently if response digest differs, error rate rises
by at least 0.1 percentage point, p99 remains above 2x baseline for five
minutes, or RSS exceeds the agreed budget by more than 10%.

## Write scalability and recovery benchmark

The P2 harness isolates the two liveness algorithms with 10,000 Brokers and a
10% simultaneous-expiry event, and separately measures the heartbeat cost of
maintaining the deadline index:

```powershell
cargo bench -p rocketmq-namesrv --bench namesrv_write_recovery_bench
```

Compare `full-scan` with `deadline-index`, and `atomic-only` with
`atomic-plus-deadline-index`. The first pair measures recovery lookup benefit;
the second makes the steady-state heartbeat tax explicit. Do not mix these
microbenchmarks with end-to-end registration or route-query QPS. Production
rollout remains `off -> shadow -> active`, with the five-minute full-scan safety
reconciliation retained in active mode.

### 2026-08-11 Windows P2 microbenchmark

Criterion used 20 samples, one-second warm-up, and two-second measurement on
the same development host. These are isolated in-process algorithm results,
not TCP end-to-end NameServer throughput.

| Operation | Baseline mean | P2 mean | Difference |
|---|---:|---:|---:|
| Find 1,000 expired of 10,000 Brokers | full scan 175.60 us | deadline index 14.741 us | 91.6% lower / 11.9x faster |
| Update one heartbeat | atomic only 68.420 ns | atomic + deadline index 221.49 ns | +153.07 ns / 3.24x cost |

The recovery lookup gain is large, while the active index deliberately adds a
small absolute heartbeat tax. Keep `expiryIndexMode="shadow"` until scan
digests match and Broker heartbeat CPU remains inside budget, then switch to
`active`; use `off` as the immediate rollback.

## Acceptance targets

The following are engineering targets, not measured claims: route p99 at least
30% lower, QPS at least 30% higher, and allocation/query at least 50% lower
than the P0 baseline; RSS must remain at or below baseline plus 10%. Missing
metrics remain `N/A`, never inferred.
