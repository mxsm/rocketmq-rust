# Operating tiered object storage

[中文](OPERATIONS.zh-CN.md) · [Wire format](OBJECT_STORAGE.md)

## Status and setup

The S3 API path is experimental. A RustFS run covers a local S3-compatible
endpoint only. Production certification on AWS S3, MinIO and other providers
is pending. The default build and an unconfigured Broker do not use a bucket.

1. Build with `cargo build --locked -p rocketmq-broker --features tiered-s3`.
2. Merge the [TOML fragment](object-storage.example.toml) into your existing
   `conf/broker.toml`. Use `storeType = "LocalFile"` in `[store]`. Edit any existing
   `[store.tieredStoreConfig]` table in place. Set local paths, endpoint and bucket
   for your installation. Budget for both the POSIX tier and the object copy.
   The [JSON example](object-storage.example.json) represents the same
   `TieredStoreConfig` value for embedded applications. The Broker CLI accepts
   canonical TOML or legacy Java properties and cannot load this JSON directly.
3. Provision a dedicated private bucket. Grant only the Broker identity access
   to its namespace. Allow ListBucket with a prefix restriction, GetObject,
   PutObject, DeleteObject, AbortMultipartUpload and ListMultipartUploadParts.
   Keep Block Public Access enabled. Allow GetBucketLocation if required by your
   endpoint. Set a lifecycle rule to abort unfinished multipart uploads after the
   longest expected outage. Never put a blanket expiration rule on live objects.
4. Supply credentials using the default provider chain or a workload identity.
   Use HTTPS, a trusted CA and a private endpoint. Cleartext HTTP is for the
   loopback test only. Keep tokens, keys, signed URLs and secrets out of Broker
   files, diagnostic output and version control. SSE-KMS needs a permitted key
   with GenerateDataKey and Decrypt access. Retain access to earlier key versions.
5. Assign a durable topic incarnation ID and the actual number of queues for
   every selected topic. IDs start at one and must fit a positive Java int
   for indexing. Recreating a topic requires a new ID. The logical cluster
   and broker names remain stable during failover.

Check the merged configuration before starting the Broker.

```sh
./target/debug/rocketmq-broker-rust -c conf/broker.toml -p
```

`-p` prints selected configuration fields and exits before accessing the bucket.
After completing the [Broker setup](../rocketmq-broker/README.md), omit `-p`
to start the service. With object storage enabled, startup tests list, create,
conditional update, HEAD, read and delete permissions using a random object under
`_rocketmq_native/v1/clusters/<cluster-hash>/brokers/<broker-hash>/health/`.
Include this prefix in the permission policy. A failed probe stops startup.

## Configuration

| Setting under `objectStorage` | Meaning |
| --- | --- |
| `writerEpoch` | Positive term issued by the controller or deployment owner. Increase it when another Broker or an empty disk takes over. A restart of the same Broker keeps its term. Never infer ownership from a timeout. |
| `sourceEpoch` | Positive local log lineage. Preserve it on failover. A truncated and rewritten log needs a verified new source before uploads resume. |
| `policyEpoch` | Positive policy generation. Increase on every scope or backfill change. Reconcile old archive-only data before widening read access. |
| `topics` | Exact name to `topicId` and `queues` bindings. A selected queue without a binding, including `%RETRY%` and `%DLQ%` topics, is not copied to object storage and does not keep the WAL. The Broker logs a warning and counts these queues in `tieredObjectUnboundQueues`. |
| `dataScope`, `rules` | JAVA_COMPATIBLE by default. ALL_MESSAGES archives internal topics. RULE_BASED uses exact names and optional `*` with INCLUDE, ARCHIVE_ONLY or EXCLUDE. Internal records cannot be promoted by a rule. |
| `backfill` | `mode` is LOCAL_RETAINED by default. NONE starts at the durable end. JAVA_RECENT selects roughly two minutes. FROM_TIMESTAMP adds `timestamp_ms`. FROM_OFFSET requires an offset for each selected queue, keyed by its decimal ID. |
| `s3.bucket`, `s3.region` | Required bucket and region. |
| `s3.endpoint`, `s3.pathStyle` | Optional unsigned origin. Use path-style requests with local RustFS. Virtual hosting is the default. |
| `s3.roleArn` | Optional role assumed from the provider chain. |
| `s3.encryption`, `s3.kmsKeyId` | BUCKET_DEFAULT, SSE_S3 or SSE_KMS. Supply a key ID or alias only with SSE_KMS. |
| `s3.maxRequests`, `s3.maxInflightBytes` | Default limits of 16 requests and 128 MiB. Reserve at least 64 MiB for payloads and multipart writers. |
| `cleanup.intervalMs`, `cleanup.retentionMs`, `cleanup.deleteRetired` | Scan hourly by default. Time-based expiration and retired-topic deletion are disabled until configured. |
| `cleanup.orphan` | Defaults are `dryRun=true`, `graceMs=86400000`, `maxObjects=1024`, `maxBytes=1073741824`. Keep the thresholds below the operator-approved deletion budget. |

To start at explicit offsets, replace the example's backfill table with the
following table. Use actual offsets from each queue and increase `policyEpoch`
when changing an existing policy.

```toml
[store.tieredStoreConfig.objectStorage.backfill]
mode = "FROM_OFFSET"
offsets.Orders = { "0" = 800, "1" = 260, "2" = 350, "3" = 100 }
```

Keep deletion disabled during rollout. Start orphan scanning in dry-run mode.
Review two observations separated by the grace period and reject unusually
large candidate sets. A change to the published checkpoint restarts the
grace period, so continuous writes can defer orphan removal. Schedule a
quiet maintenance window if the backlog grows. Readers must finish or lose their leases before a
tombstoned range is removed. A failed batch remains resumable.

## Monitoring and recovery

Save only the `objectStorage.s3` settings as a JSON object in `s3.json`. Supply
the configured cluster and Broker names, topic ID and queue ID. The last two
arguments give the local CQ range with an exclusive upper bound. Inspection
does not run the startup write probe.

```sh
cargo run --locked -p rocketmq-tieredstore --features tiered-s3 \
  --example tiered_object_inspect -- s3.json east broker-a 9 2 800 1200
```

Broker runtime information exposes the aggregate JSON field `tieredObjectStorageMetricsV1`
and `tieredObjectUnboundQueues`, the number of selected queues without a topic binding.
The Broker logs a warning when the copy of a queue stops and a message when all queues continue.

Every start creates a new writer ID and adds it to `config/tieredObjectWriters.json`
in the store directory. A Broker continues a term only if this file contains
the ID of the last writer. If two Brokers use copies of one store directory, only
one of them can publish and the other one is fenced. If the file is lost,
increase `writerEpoch` once.

Alert on any fencing or integrity failure, rising lag with zero publications,
sustained throttling, stalled retries, orphans above the configured cap and
disk headroom below the recovery window. Monitor per-operation attempts and
failures, uploaded bytes, cache hits and the WAL pin. Estimate cost from
request counts by operation, retained GiB-months, versions, failed multipart
storage, KMS calls, retrieval and egress at your region's actual rates.

If the endpoint fails, keep local retention in place and restore connectivity,
permissions and credentials. Verify CURRENT, its digest and the committed
ranges before retiring any disk. An empty cache can be rebuilt from the known
queue identities. A listing is never a recovery cursor. Investigate gaps against
backups. Do not mark incomplete ranges as covered.

Upgrade readers first, then one canary writer with a higher term. Compare
records, offsets, tags, index queries, throughput and p99 against the disabled
baseline. For rollback, stop the new writer, confirm or reconcile in-flight
publication and preserve the bucket. Ensure the former reader can serve the
whole required range from retained files or a verified export before removing
the object settings. An older binary cannot recover object-only history on its own.

## Repeatable local test

Run the native RustFS server bound to 127.0.0.1 with private disposable
credentials and create an empty test bucket. Export `TIERED_S3_ENDPOINT` with
an explicit port, `TIERED_S3_BUCKET`, `AWS_REGION`, `AWS_ACCESS_KEY_ID` and
`AWS_SECRET_ACCESS_KEY`. Run `bash rocketmq-tieredstore/scripts/verify-rustfs.sh`.
Set `TIERED_REPORT` to an unused absolute filename and `TIERED_RUN_SECONDS`
for a longer run. Preserve the JSON evidence before removing the test data.

AWS sign-off requires a separately approved account and budget, conditional
write races, 72 hours of traffic with random Broker process restarts and exact
data comparison, a new empty disk, a ten-minute throttle, read-only access,
expired credentials, KMS rotation, mid-upload failover, upgrade and rollback.
Require zero gaps or duplicates and no more than 5% change in both throughput
and p99. Record cost, environment and commit IDs. A local run cannot close
these checks.
