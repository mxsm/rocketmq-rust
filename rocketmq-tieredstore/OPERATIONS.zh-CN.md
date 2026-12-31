# 分层对象存储运维指南

[English](OPERATIONS.md) · [持久化协议](OBJECT_STORAGE.md)

## 适用范围与启用方式

S3 接口处于实验阶段。RustFS 验证结果只覆盖这次使用的本机兼容端点。
AWS S3、MinIO 及其他云厂商各自的生产认证仍待完成。默认构建和未配置的
Broker 不会访问对象存储。

1. 执行 `cargo build --locked -p rocketmq-broker --features tiered-s3`。
2. 将 [TOML 片段](object-storage.example.toml) 合并到已有的 `conf/broker.toml`。
   在 `[store]` 中使用 `storeType = "LocalFile"`。若已有 `[store.tieredStoreConfig]`，
   直接修改原表。按部署环境设置本地路径、端点和桶名，规划容量时计入 POSIX
   分层文件和远端副本。[JSON 示例](object-storage.example.json) 提供相同的
   `TieredStoreConfig` 值，供嵌入式应用使用。Broker 命令行接受规范 TOML
   或旧版 Java properties，不能直接加载这个 JSON 文件。
3. 使用独立私有桶，限制 Broker 身份只能操作所属前缀。授予带前缀限制的
   ListBucket 及 GetObject、PutObject、DeleteObject、AbortMultipartUpload、
   ListMultipartUploadParts 权限。按端点需要添加 GetBucketLocation。
   开启阻止公开访问，设置未完成分片上传的生命周期，超时时间应长于预期的
   最长故障。避免对整个存活目录设置过期规则。
4. 使用默认凭证链或工作负载身份。生产环境使用 HTTPS、受信任的证书和私网
   端点。明文 HTTP 仅用于回环地址测试。凭证、令牌和签名 URL 均不能写入
   Broker 配置、诊断输出或代码库。SSE-KMS 需要对应密钥的 GenerateDataKey
   和 Decrypt 权限，轮换后保留对历史密钥版本的访问。
5. 为所有选中主题配置持久化 ID 和实际队列数。索引使用正的 Java int ID。
   主题删除重建时分配新 ID。切主时保持逻辑集群名和 Broker 名不变。

启动前先检查合并后的配置。

```sh
./target/debug/rocketmq-broker-rust -c conf/broker.toml -p
```

`-p` 打印部分配置后退出，不访问存储桶。完成 [Broker 启动准备](../rocketmq-broker/README-zh_cn.md)
后去掉 `-p` 启动服务。启用对象存储时，Broker 会在
`_rocketmq_native/v1/clusters/<cluster-hash>/brokers/<broker-hash>/health/`
下使用随机对象，检查列举、创建、条件更新、HEAD、读取和删除权限。
权限策略需覆盖这个前缀。探测失败时 Broker 会停止启动。

## objectStorage 配置

| 配置项 | 含义 |
| --- | --- |
| `writerEpoch` | 控制器或运维授权的正整数任期。由另一个 Broker 或空盘接管时递增，同一个 Broker 重启时保持不变。不能仅凭超时接管。 |
| `sourceEpoch` | 本地日志世代。正常切主保持不变，截断重写日志后先验证并切换数据源。 |
| `policyEpoch` | 策略版本。调整范围或回填起点时递增。扩大读取范围前核实此前仅归档的数据。 |
| `topics` | 主题名映射到 `topicId` 和 `queues`。缺少绑定的选中队列（包括 `%RETRY%` 和 `%DLQ%` 主题）不会复制到对象存储，也不阻止清理本地日志。Broker 会记录警告，并在 `tieredObjectUnboundQueues` 中给出数量。 |
| `dataScope`、`rules` | 默认 JAVA_COMPATIBLE。ALL_MESSAGES 将内部主题仅用于归档。RULE_BASED 使用精确名称或 `*` 匹配，支持 INCLUDE、ARCHIVE_ONLY 和 EXCLUDE。规则不能放开内部消息的普通读取权限。 |
| `backfill` | 默认 LOCAL_RETAINED。NONE 从已持久化的末尾开始，JAVA_RECENT 约取近两分钟，FROM_TIMESTAMP 需提供 `timestamp_ms`，FROM_OFFSET 需为每个选中队列提供偏移量，键为十进制队列号。 |
| `s3.bucket`、`s3.region` | 桶名和区域，均为必填项。 |
| `s3.endpoint`、`s3.pathStyle` | 可选的未签名服务地址。默认采用虚拟主机方式，本机 RustFS 可启用路径方式。 |
| `s3.roleArn` | 可选的委派角色，从默认凭证链取得基础身份。 |
| `s3.encryption`、`s3.kmsKeyId` | 支持 BUCKET_DEFAULT、SSE_S3 和 SSE_KMS。仅在 SSE_KMS 时指定密钥标识或别名。 |
| `s3.maxRequests`、`s3.maxInflightBytes` | 默认 16 个请求和 128 MiB，至少预留 64 MiB 给请求和分片写入。 |
| `cleanup.intervalMs`、`cleanup.retentionMs`、`cleanup.deleteRetired` | 默认每小时扫描一次。按时间过期和删除已退役主题均默认关闭。 |
| `cleanup.orphan` | 默认 `dryRun=true`、`graceMs=86400000`、`maxObjects=1024`、`maxBytes=1073741824`。根据运维批准的删除量设定上限。 |

若需指定回填起点，可用下表替换示例中的回填配置。按每个队列的实际情况
填写偏移量，调整已有策略时递增 `policyEpoch`。

```toml
[store.tieredStoreConfig.objectStorage.backfill]
mode = "FROM_OFFSET"
offsets.Orders = { "0" = 800, "1" = 260, "2" = 350, "3" = 100 }
```

灰度期间关闭自动删除，先用只读预演检查孤儿对象。至少比较间隔一个宽限期的
两次扫描结果，超过数量或字节限制时停止删除。删除标记生效后要等待已有读取
完成或租约到期，再处理对应对象。失败的批次可以继续执行。

孤儿清理要求两次扫描期间检查点保持不变。持续写入会重新开始等待期。若孤儿积压，请在队列空闲时安排清理。

## 监控、恢复和回滚

将 `objectStorage.s3` 的内容单独保存为 JSON 对象 `s3.json`。依次传入实际的
集群名称、Broker 名、主题 ID 和队列 ID。最后两个数字表示本地消费队列的
左闭右开偏移范围。只读检查不会执行启动时的写入探测。

```sh
cargo run --locked -p rocketmq-tieredstore --features tiered-s3 \
  --example tiered_object_inspect -- s3.json east broker-a 9 2 800 1200
```

Broker 运行时信息通过 `tieredObjectStorageMetricsV1` 返回汇总指标，通过
`tieredObjectUnboundQueues` 返回缺少主题绑定的选中队列数。
队列停止复制时 Broker 会记录警告日志，全部恢复后再记录一条日志。

每次启动都会生成新的写入者 ID，并追加到存储目录下的
`config/tieredObjectWriters.json`。只有该文件包含上一个写入者的 ID，Broker 才能
延续原任期。如果两个 Broker 使用同一存储目录的副本，只有一方能够发布，另一方会被
隔离。文件丢失后需将 `writerEpoch` 递增一次。

写入者失去所有权、校验失败、长时间没有成功发布且积压增长、持续限流或重试、
孤儿对象超过上限以及本地磁盘余量不足时需告警。观察各操作的请求与失败数、
上传字节、缓存命中及本地日志保留点。按区域单价分别估算调用、存储、历史
版本、未完成分片、KMS、取回和出口流量费用。

端点故障期间保留本地日志，优先恢复网络、权限与凭证。处置磁盘前验证
CURRENT、检查点摘要和完整覆盖区间。空缓存可按已知队列 ID 从远端重建。
禁止从对象列表推测恢复进度。存在缺口时检查备份，保留部分覆盖状态。

先升级读取端，再提升一个灰度写入者的任期。逐条核对消息、偏移、标签和索引
查询，并与关闭功能的基线比较吞吐及 p99。回滚时停止新写入者，核实在途发布
结果，保留远端桶。在移除对象配置前，确认旧版本能从本地保留文件或校验过的
导出数据读取完整范围。旧版本无法自行找回只存在于对象存储的历史数据。

## 本机复测与生产验收

将原生 RustFS 服务绑定到 127.0.0.1，使用一次性凭证并创建空测试桶。通过
环境变量设置带端口的 `TIERED_S3_ENDPOINT`、`TIERED_S3_BUCKET`、
`AWS_REGION`、`AWS_ACCESS_KEY_ID` 和 `AWS_SECRET_ACCESS_KEY`。
运行 `bash rocketmq-tieredstore/scripts/verify-rustfs.sh`。可将
`TIERED_REPORT` 设为尚不存在的绝对文件路径，通过 `TIERED_RUN_SECONDS`
延长运行时间。清理测试数据前保存 JSON 报告。

AWS 生产认证需获批账户及预算。检查条件写竞争、持续 72 小时流量和随机
Broker 进程重启、全量逐字节比对、空盘恢复、限流 10 分钟、只读桶、凭证
过期、KMS 轮换、上传中切主、滚动升级与回滚。要求没有缺口和重复，吞吐及
p99 变化均不超过 5%。记录成本、环境和提交号，本机结果不能替代这些检查。
