## Topology profiles

| Profile | Processes | Purpose and limits |
| --- | --- | --- |
| `dev-single` | 1 NameServer + 1 Broker | Minimum message round trip; no replica |
| `dev-ha` | 2 NameServers + 1 master + 1 slave | Synchronous replication by default; no automatic writable-master promotion |
| `dev-ha-2m2s` | 2 NameServers + 2 master/slave groups | Two distinct brokerName values; ordinary replication |
| `proxy-cluster` | `dev-single` + a separate Proxy | gRPC ingress forwarding to the backend cluster |
| `proxy-local` | 1 Proxy with an embedded Broker | Single-process development; no separate NameServer/Broker and no HA |
| `controller-ha` | 2 NameServers + 3 Controllers + 3 Brokers in one group | Raft quorum, automatic Broker election, and replica synchronization |

`--with-proxy` adds a separate Proxy to `dev-single`, `dev-ha`, `dev-ha-2m2s`, or `controller-ha`. It adds one ingress instance; Proxy redundancy needs additional instances and an endpoint strategy when requested.

These are **single-host development topologies**. They do not survive loss of the host or its disks. Explain synchronous replication (`SYNC_MASTER`), disk flush (`SYNC_FLUSH`), and automatic election as separate properties.

## Configuration helper

Run from the repository root using Python 3.11+. On Linux/macOS, `python3` may replace `python`. When using the Claude copy, replace the script prefix with `.claude/skills`.

```text
python .agents/skills/rocketmq-rust-local-cluster/scripts/prepare_cluster.py --name dev --profile dev-single --check-ports
python .agents/skills/rocketmq-rust-local-cluster/scripts/prepare_cluster.py --name ha --profile dev-ha --port-offset 1000 --check-ports
python .agents/skills/rocketmq-rust-local-cluster/scripts/prepare_cluster.py --name dual --profile dev-ha-2m2s --replication async --port-offset 2000
python .agents/skills/rocketmq-rust-local-cluster/scripts/prepare_cluster.py --name proxy --profile proxy-cluster --port-offset 3000
python .agents/skills/rocketmq-rust-local-cluster/scripts/prepare_cluster.py --name local --profile proxy-local --port-offset 4000
python .agents/skills/rocketmq-rust-local-cluster/scripts/prepare_cluster.py --name controller --profile controller-ha --with-proxy --port-offset 5000 --check-ports
```

- Output defaults to ignored `.rocketmq/clusters/<name>/`. Use `--repo-root` for another checkout or `--output` for a new, dedicated environment directory.
- `--dry-run` prints the manifest without writing files. `--check-ports` checks whether all planned loopback ports can currently bind; it does not reserve them for startup.
- Existing output directories are rejected to preserve configuration and messages. For restart/status/stop, read the existing `manifest.json`. Prefer a new environment for topology changes.
- `--replication async` applies only to ordinary HA profiles. Controller HA retains three replicas and a minimum of two in-sync replicas; do not lower write requirements to conceal startup or replication failures.
- Add `--proxy-remoting` only when Remoting ingress is requested. The default Proxy ingress is gRPC.
- Base ports: NameServer `9876/9886`; Broker remoting `10911 + 20*i`, fast channel `remoting - 2`, HA `remoting + 1`; Controller remoting `9878/9888/9898`, Raft `9879/9889/9899`; Proxy gRPC `8081`, optional remoting `8080`; health `18000 + node index`. `--port-offset` shifts all ports and their references together.

## Example requests

```text
Use $rocketmq-rust-local-cluster to start a minimal development cluster and verify one message round trip.
Use $rocketmq-rust-local-cluster to create an asynchronous two-master/two-slave environment with port offset 2000, preserving my existing cluster.
Use $rocketmq-rust-local-cluster to start Controller HA with Proxy and verify message delivery after automatic failover.
Use $rocketmq-rust-local-cluster to inspect the dev environment, then stop it while preserving messages.
```
