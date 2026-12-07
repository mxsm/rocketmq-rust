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
