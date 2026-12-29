---
title: "性能对标：RocketMQ Rust 与 Java 5.5.0"
---

本页给出 RocketMQ Rust 与 Apache RocketMQ 5.5.0 在同一台机器、同样负载下的对比。Broker 和 Proxy 于 2026 年 11 月测量。12 月的 NameServer 对照在同一台主机上运行，服务与压测客户端分别绑定不同的 CPU。它们反映所列负载下的相对开销与吞吐，不是生产部署的容量；容量规划见[容量与性能](capacity-performance.md)。

<a href="/benchmarks/2026-11-28/aliyun-conclusions.zh-CN.html" hrefLang="zh-CN">阿里云多机性能测试结论</a>汇总了 2026 年 11 月 28 日在单副本 Broker、gRPC Proxy 和三副本集群上测试的 26 个场景。测试服务器由维护者个人自费租用。

## 结论

| 方面 | 结果 |
| --- | --- |
| Broker，同步发送（1 KiB） | 吞吐为 Java 的 1.79 倍，Broker 每条消息 CPU 少 64% |
| Broker，异步发送（1 KiB） | 4 连接 1.19 倍，16 连接 1.23 倍；单连接 0.96 倍 |
| Broker，LitePull 消费 | 吞吐为 Java 的 1.30 倍，Broker 每条消息 CPU 少 37% |
| 消息大小 | 消息越大 Rust 优势越大：64 KiB 时为 1.34–2.14 倍，Broker 每条 CPU 为 Java 的 14%–37% |
| `SYNC_FLUSH` | 4 连接 1.04 倍，单连接 0.96 倍；两边都受 `msync` 延迟限制 |
| 三副本（Controller 模式） | 1.20–1.43 倍，Broker 每条 CPU 为 Java 的 70%–79% |
| Proxy，gRPC 发送 | 所测负载下吞吐为 Java Proxy 的 1.1–3.6 倍（不是相邻测得，见下文） |
| NameServer，路由读取 | 每个 Topic 有 4 个和 16 个 Broker 时，吞吐分别为 Java 的 1.35 倍和 1.84 倍，单次读取的 CPU 分别为 Java 的 82% 和 71%。 |
| NameServer，Broker 注册 | 含 2,000 至 10,000 个 Topic 的同版本 JSON 注册中，吞吐为 Java 的 2.58 至 3.02 倍，单次注册的 CPU 为 Java 的 9% 至 21%。 |

单连接、大量请求在途的 Broker 异步发送吞吐为 Java 的 0.96 倍。

## 测试环境

| 项 | 设置 |
| --- | --- |
| 主机 | Intel Core i7-11700K（8 核 16 线程），Windows 上的 Docker Desktop，WSL 2 Linux 虚拟机（内核 6.18，16 GB 内存） |
| CPU 分配 | NameServer、Broker、Proxy 绑定逻辑 CPU 0–7（4 个物理核的超线程）；压测客户端绑定 CPU 8–15 |
| 网络与存储 | Broker 和 Proxy 使用回环地址。12 月的 NameServer 对照使用本机 Docker 桥接网络。Broker 数据写入容器文件系统。 |
| RocketMQ Rust | 按发布镜像的方式构建（`docker/Dockerfile.base`）：发布特性，Broker 使用 PGO 与 BOLT，Proxy 使用 PGO |
| RocketMQ Java | `apache/rocketmq:5.5.0` 镜像，默认启动脚本与 JVM 参数（OpenJDK 8） |
| Broker 默认配置 | 单副本、`ASYNC_FLUSH`、1 KiB 消息，除非章节另有说明 |
| 压测客户端 | 两种 Broker 用同一个 Rust 客户端：`rocketmq-client` 的 `client-production-benchmark` 示例。Proxy 用 `rocketmq-proxy` 的 `grpc_send_benchmark` 示例 |
| 流程 | 每个场景使用全新的 Broker 或 Java 容器，先预热一次再正式测量；各组之间轮换被测对象的顺序，报告每格 4 到 9 次的中位数。所有报告的运行都是 0 失败 |

在途上限：同步发送保持 1 个请求在途；“1 连接”在一条连接上保持 256 个异步发送在途，“4 连接”每条 64 个，“16 连接”每条 16 个。Broker 每条消息 CPU 为 Broker 进程的 CPU 时间除以发送的消息数，取自 `/proc` 与 `perf stat`。

## Broker：收发 1 KiB 消息

| 负载 | Java 5.5.0 | Rust | Rust ÷ Java | Broker 每条 CPU，Java → Rust |
| --- | --- | --- | ---: | --- |
| 同步 | 2.3k 条/s，p50 0.43 ms | 4.0k 条/s，p50 0.24 ms | 1.79 | 381 → 137 µs |
| 异步，1 连接 × 256 | 116.6k 条/s | 112.4k 条/s | 0.96 | 44.9 → 46.8 µs |
| 异步，4 连接 × 64 | 115.9k 条/s | 137.8k 条/s | 1.19 | 50.5 → 46.4 µs |
| 异步，16 连接 × 16 | 100.9k 条/s | 123.7k 条/s | 1.23 | 58.4 → 51.4 µs |
| LitePull 消费 | 107.7k 条/s | 140.0k 条/s | 1.30 | 17.9 → 11.2 µs |

单连接的吞吐来自 [#12699](https://github.com/mxsm/rocketmq-rust/pull/12699) 之后的一轮测量：该改动让连接的会话任务在读轮次结束时不再回到调度队列（+13%）；其每条 CPU 来自之前一轮，#12699 使它变化 0.4%。Rust Broker 在每种负载下每条消息执行的指令都少于 Java Broker；单连接繁忙时它每个周期执行的指令更少，因此在这一种负载下略低于 Java。

## 消息大小

吞吐之比 Rust ÷ Java，单副本（消息体不压缩）：

| 消息大小 | 同步 | 1 连接 × 256 | 4 连接 × 64 | Broker 每条 CPU，Rust ÷ Java |
| --- | ---: | ---: | ---: | --- |
| 128 B | 1.74 | 1.14 | 1.34 | 0.39 / 0.88 / 0.85 |
| 1 KiB | 1.72 | 0.99 | 1.16 | 0.39 / 1.05 / 0.95 |
| 4 KiB | 1.86 | 1.21 | 1.55 | 0.21 / 0.59 / 0.54 |
| 64 KiB | 2.14 | 1.49 | 1.34 | 0.14 / 0.29 / 0.37 |

64 KiB、单连接时，Rust Broker 每秒写入约 1.05 GB，Java Broker 约 0.70 GB。本表 1 KiB 一行来自另一轮噪声较大的测量，与上一节的表不同。

## 持久化配置

**同步刷盘。** `flushDiskType = SYNC_FLUSH`、1 KiB 消息，[#12716](https://github.com/mxsm/rocketmq-rust/pull/12716) 之后：

| 负载 | Java 5.5.0 | Rust | Rust ÷ Java |
| --- | --- | --- | ---: |
| 同步 | 0.7k 条/s | 0.8k 条/s | 1.15 |
| 异步，1 连接 × 256 | 48.1k 条/s | 46.3k 条/s | 0.96 |
| 异步，4 连接 × 64 | 46.2k 条/s | 47.9k 条/s | 1.04 |

两边的 Broker 都在等待 `msync`，在这块磁盘上每次约 2 ms，每次刷盘覆盖的消息数相近。

**三副本。** Controller 模式下的一个 Broker 组，三个副本，要求两个同步副本（`totalReplicas = 3`、`inSyncReplicas = 2`、`minInSyncReplicas = 2`），`ASYNC_FLUSH`。每次测量后停掉两个 slave，再向 master 同步发送，均失败，确认 master 确实等待复制。

| 负载 | Java 5.5.0 | Rust | Rust ÷ Java | 三个 Broker 合计每条 CPU |
| --- | --- | --- | ---: | --- |
| 同步 | 1.3k 条/s | 1.9k 条/s | 1.39 | 1,062 → 748 µs |
| 异步，1 连接 × 256 | 44.2k 条/s | 63.2k 条/s | 1.43 | 127 → 96 µs |
| 异步，4 连接 × 64 | 53.7k 条/s | 64.3k 条/s | 1.20 | 119 → 94 µs |

这里三个 Broker 与 Controller 共用同样的 8 个逻辑 CPU，因此异步结果反映的是两种实现在该布局下的 CPU 上限，而不是复制本身的上限。

## 使用 Java 客户端

为排除 Rust 客户端的影响，同样的负载也用 Java 5.5.0 客户端测了一遍（基于镜像自带 `rocketmq-client` 的最小基准，在途上限相同）。用 Java 客户端时，Rust Broker 每条消息 CPU：同步少 59%，单连接异步多 3.6%，4 个和 16 个客户端进程分别少 11.5% 和 23.2%。同步吞吐为 Java 的 1.47 倍。异步负载下 Java 客户端自身先成为瓶颈，两种 Broker 的吞吐大致相同。

## Proxy：gRPC 发送

集群模式，经 Proxy 的 gRPC 发送，每个 RPC 一条 1 KiB 消息，每条连接是一个独立的客户端。NameServer、Broker 与 Proxy 共用 CPU 0–7。Rust 数据对应当前的 Proxy，包含 [#12789](https://github.com/mxsm/rocketmq-rust/pull/12789)（同一客户端的发送并发执行）、[#12798](https://github.com/mxsm/rocketmq-rust/pull/12798)（接收的连接设置 `TCP_NODELAY`）和 [#12804](https://github.com/mxsm/rocketmq-rust/pull/12804)（PGO）。

| 负载 | Java 5.5.0 Proxy | Rust Proxy | Rust Proxy 每条 CPU | Rust p99 |
| --- | --- | --- | --- | --- |
| 同步 | 0.8k–0.9k 条/s | 2.89k 条/s | 184 µs | 0.49 ms |
| 1 连接 × 256 | 34.9k–35.4k 条/s | 38.6k 条/s | 97 µs | 20 ms |
| 4 连接 × 64 | 39.3k–39.7k 条/s | 53.1k 条/s | 82 µs | 10.5 ms |
| 32 连接 × 4 | 27.2k–28.4k 条/s | 45.7k 条/s | 91 µs | 6.5 ms |

Java Proxy 比 Rust Proxy 早一天测量，主机与设置相同，但不是相邻配对测得。在更早一次相邻的 32 连接 × 4 对比中，Java Proxy 的 p99 为 9.0 ms。上述修复之前，Rust Proxy 单连接只有 4.7k 条/s，且大部分发送被拒绝；Proxy 的执行模型见[架构页](../architecture/proxy.md)。

## NameServer：路由读取与 Broker 注册

2026-12-08 的对照在同一台 Docker Desktop Linux 引擎上运行。RocketMQ-Rust 版本为 `b50857796`，使用 Rust 1.95.0、release 模式和发行镜像的特性 `observability,otlp-metrics,otlp-traces,otlp-logs,allocator-mimalloc`。Java 使用官方 `apache/rocketmq:5.5.0` 镜像、Temurin OpenJDK 8u482 和默认的 1 GiB 堆。NameServer 绑定逻辑 CPU 0–7，同一个 Rust 客户端绑定 CPU 8–15，二者通过本机 Docker 桥接网络通信。两端使用种子 `20261205`，清单将 `standardJsonPercent` 设为 50、`zonePercent` 设为 0。每一档负载交替运行四轮。每次启动全新的 NameServer，用一个客户端进程完整预热，再用第二个进程测量。104 次正式测量共完成 16,333,600 次操作，全部零错误。

`reg-noop` 重发相同版本及配置，`reg-version` 在每次注册时递增该 Broker 的数据版本，`reg-churn` 还会替换 1% 的 Topic 名称。`-z` 表示注册请求体使用 zlib 压缩。混合负载的正式请求包含 39,600 次路由读取和 400 次各携带 4,000 个 Topic 的注册，延迟列涵盖两种操作。

吞吐与延迟取自正式请求序列。每次操作 CPU 用服务端容器在第二个客户端进程整个运行期间的 cgroup CPU 时间增量除以正式操作数。这段时间覆盖连接建立、拓扑注册、内部预热、正式请求、随后 Criterion 的路由读取，以及关闭连接。内存档有 100 个正式操作，注册档有 200 个，因此这两类的 CPU 数值也包含上述固定步骤的开销。峰值内存取第二个客户端进程结束时，内核报告的 NameServer 进程 `VmHWM`。

| 负载 | Rust 操作/秒 | Java 操作/秒 | Rust / Java | Rust CPU µs/操作 | Java CPU µs/操作 | Rust p99 ms | Java p99 ms | Rust 峰值 MiB | Java 峰值 MiB |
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

每个 Topic 有 4 个和 16 个 Broker 时，Rust 路由读取吞吐分别为 Java 的 1.35 倍和 1.84 倍。含 1% 注册的混合负载中，Rust 与 Java 的吞吐中位数分别为每秒 93,540 和 34,772 次，端到端 p99 分别为 1.836 和 6.593 ms。对 10,000 个 Topic 重复发送同版本的压缩注册时，两者分别达到每秒 437 和 111 次。

完整负载清单和 Docker 复现命令见 [NameServer 基准 README](https://github.com/mxsm/rocketmq-rust/blob/main/rocketmq-namesrv/benches/README.md)。

## 尚未覆盖

- 多台机器与物理网络仍有待单独测量。在专用机器上的完整基准测试正在筹备，所需机器与赞助方式见 [issue #12801](https://github.com/mxsm/rocketmq-rust/issues/12801)。
- Push 与 POP 消费、TAG 与 SQL 过滤、读取已不在页缓存中的数据、大量 Topic 与队列，以及长时间运行与故障切换测试。
- 经 Proxy 的消费：只测了 gRPC 发送。
- NameServer 的 zone 过滤路由，以及大量 Broker 在同一时间集中注册的场景。

## 复现测量

按发布镜像的方式构建服务（`docker/Dockerfile.base`；`ROCKETMQ_BROKER_PGO`、`ROCKETMQ_BROKER_BOLT`、`ROCKETMQ_PROXY_PGO` 默认均为 `true`），启动 NameServer 与 Broker，并把压测客户端绑定到 Broker 之外的 CPU。例如，4 连接异步就是同时运行 4 个如下的客户端进程：

```bash
taskset -c 8-15 cargo run --release -p rocketmq-client-rust --example client-production-benchmark -- \
  --namesrv 127.0.0.1:9876 --topic BenchTopic --scenario async \
  --message-count 100000 --message-size 1024 --batch-size 32 --inflight 64 --output-json result.json
```

场景有 `sync`、`async` 和 `lite-pull`。测 Proxy 时，先通过 Broker 创建 Topic，再运行：

```bash
taskset -c 8-15 cargo run --release -p rocketmq-proxy --example grpc_send_benchmark -- \
  --endpoint http://127.0.0.1:8081 --topic BenchTopic --message-count 200000 --warmup-count 100000 \
  --connections 4 --inflight 64
```

同一个包里的 `grpc_consume_benchmark` 经 Proxy 接收并确认消息。先创建消费组，并在发送消息之前启动它，因为新的消费组可能从 Topic 末尾开始消费：

```bash
taskset -c 8-15 cargo run --release -p rocketmq-proxy --example grpc_consume_benchmark -- \
  --endpoint http://127.0.0.1:8081 --topic BenchTopic --group BenchGroup --message-count 200000 \
  --connections 4 --ack-inflight 64
```

Java 一侧使用相同的消息大小、在途上限与 CPU 分配，每个场景使用全新的 Broker，比较多次轮换运行的中位数，而不是单次结果。按[容量与性能](capacity-performance.md#执行可比较的负载)中的负载检查清单操作。
