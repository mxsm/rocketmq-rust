# Apache RocketMQ Java fixtures

The generator uses the published [RocketMQ 5.5.1 release](https://github.com/apache/rocketmq/tree/efa1be59d6fc747ad220f036c86030f05f0419f9).
The Maven coordinates and SHA-256 values are pinned in `maven.sha256`.
The manifest records the peeled tag commit, JDK, byte order, inputs, topic decisions,
paths, offsets and SHA-256 digest of every binary fixture. Changes to the baseline
require review of both the manifest and the generated data.

Run from the repository root with Python 3 and JDK 21 to regenerate and read back
the corpus. The normal Rust tests require neither Java nor network access.

```sh
python3 -B rocketmq-tieredstore/tests/fixtures/java_v1/generate.py
cargo test -p rocketmq-tieredstore --test java_v1_golden
```

For offline regeneration, pass `--jars /directory/containing/the/pinned/jars`.
The generator verifies each dependency before starting the JVM. All temporary
mapped files live under a disposable directory, separate from the fixture tree.

* Java's `MessageExtEncoder` serializes each local message. The producer fills
  the local physical offset and optional property CRC as the append callback does.
  `CommitLogInputStream` rewrites only bytes 28 through 35. The property CRC
  therefore describes the original local bytes. The Java reader checks the body CRC.
* Queue 2 crosses two segments starting above 4 GiB. A second queue uses a long
  V2 topic and starts at zero. The CQ fixture concatenates their 20-byte units
  in manifest order. The producer captures the bytes supplied by
  `FlatMessageFile.appendConsumeQueue` at the Java file append boundary.
* `IndexStoreFile` writes and compacts five entries, including a repeated key,
  a hash collision at the slot level, and a non-BMP Unicode key. The slot
  table width comes from configuration. The header stores occupied slots.
  Both forms are reopened and queried using Apache RocketMQ's reader.
* The filter decisions include the Java system topic set, prefix checks, broker,
  cluster, LMQ, near misses, and a runtime blacklist addition. The damaged
  samples each mutate a valid record, a queue reference, or a pending index link.

To check the reverse direction, write fresh Rust output to a new directory and
use the same pinned Java reader to check CommitLog bodies, CQ references, and
queries against both index layouts.

```sh
export ROCKETMQ_JAVA_GOLDEN_EXPORT="$(mktemp -d)/rust"
cargo test -p rocketmq-tieredstore --test java_v1_golden export_for_java_reader -- --ignored
python3 -B rocketmq-tieredstore/tests/fixtures/java_v1/generate.py --verify-rust "$ROCKETMQ_JAVA_GOLDEN_EXPORT"
```
