# Tiered object storage V1

This is an opt-in protocol. Defining the protocol does not enable uploads or
change the POSIX, memory, local CommitLog, CQ, index or remoting formats.

## Identity and visibility

A cluster and a logical broker each contribute the SHA-256 of their UTF-8
name. Use a durable, nonzero topic incarnation ID that never gets reassigned
after deletion. A newly elected master uses the same logical broker ID.
Queue IDs are zero-padded to 10 decimal digits. All other numeric path
components use 20 digits. The configured bucket prefix precedes these keys.

```text
_rocketmq_native/v1/clusters/<cluster>/brokers/<broker>/queues/<topic-id>/<queue-id>/
  CURRENT
  checkpoints/<sha256>
  sources/<source-epoch>/<kind>/<start>-<end>-<sha256>
```

The queue ID, source epoch and typed object reference determine a key.
Paths never use arbitrary keys supplied by a manifest. A source epoch changes
when the local log lineage changes. A writer epoch changes on ownership
transfer to another Broker. A restarted Broker keeps the epoch and publishes a
new writer ID if it can prove that the previous ID was its own. Neither a
listing nor a successful payload upload proves publication.

Only the master may publish. Create all payloads, verify their lengths and
SHA-256, create an immutable manifest and checkpoint, then conditionally swap
CURRENT. An already present object must have identical bytes. Resolve lost
responses by reading CURRENT. Never advance a retention pin from a local
cache or an unconfirmed write. Reject a backend without atomic creation and
conditional replacement. Use the provider version token exclusively for CAS.

## Encoding

V1 control records have a four-byte ASCII type/version, 32 raw SHA-256 bytes
over the remaining body, then compact UTF-8 JSON in Rust declaration order.
Unsigned integers use plain decimal. Digests in JSON are lowercase hex. Arrays
are ordered and optional values are explicit nulls. There are no unordered maps,
floats or provider response fields. Hash references cover the complete encoded
record including its header. Check the raw bytes before ignoring unknown fields.
Writers must understand the active profile before replacing an existing snapshot.

| Record | Magic | Maximum bytes including header |
| --- | --- | ---: |
| Object reference | TOR1 | 1,024 |
| Chunk manifest | TMF1 | 4,194,304 |
| Queue checkpoint | TCP1 | 1,048,576 |
| CURRENT | TCU1 | 4,096 |

References embedded in a parent are JSON structs covered by the parent digest.
One manifest binds contiguous CL/CQ pairs. Each range is half-open. CL uses
logical byte positions. CQ uses queue offsets and requires exactly 20 bytes per
entry. The offset in the local CommitLog is a separate watermark. A checkpoint
binds the visible range, optional index generation and its own watermark, writer
and source epochs, previous checkpoint hash, and the policy epoch and digest.
Payloads do not acquire control headers. The default profile is JAVA_COMPATIBLE
scope, JAVA_V1 bytes and STREAMING_CHUNK uploads. A different storage format
requires a new namespace and verified migration.

## Queue versus broker layout

This request-count model uses a 16 MiB CL target, a 30 s deadline, and a
separate CQ, manifest, checkpoint and CURRENT write per active queue per
publication. It excludes indexes, multipart overhead, retries, version retention
and provider pricing. Counts are a sizing model, not measured cloud throughput.

| Workload in 30 s | Queue CL writes | Pooled CL writes | Other writes if ownership stays per queue |
| --- | ---: | ---: | ---: |
| One queue at 200 MiB/s | 375 | 375 | 1,500 |
| 10,000 queues at 1 KiB/s each | 10,000 | 19 | 40,000 |

The CL count is the sum of ceiling(bytes / target) per queue, or one ceiling
over the sum for pooling. In the sparse case, pooling lowers these PUTs from
50,000 to 40,019 per window. It also makes independently expiring topics share
objects, complicates physical offsets and adds cross-queue ownership on recovery.
V1 uses queue-local immutable objects and independent CAS for Java handoff and
retention. Budget for small objects before enabling large sparse installations.
A future pooled format needs separate coverage, retention and migration rules.
