# Moving one tiered queue between Brokers

Use `rocketmq_tieredstore::object_store::handoff` from the controller or a
migration tool that already has an authenticated object backend. The controller
assigns writer epochs and knows the stable topic ID, source epoch and queue owner.
Keep the original POSIX data until the rollback window closes.

**Stock Apache RocketMQ 5.5.1 is read-only for shared storage.** It can supply
a frozen export. A reader or adapter must resolve the object manifests to expose
the Java payloads. Grant write access only to an implementation that verifies
the checkpoint chain and fences all writes with conditional CURRENT updates.
The JVM interoperability probe uses the Rust publication adapter. It does not
install a plugin into a running Java Broker.

## Import a frozen POSIX export

1. Stop dispatch on the Java source and freeze the files and their metadata
   at a single committed position. Use a trusted, immutable directory.
2. Construct `FrozenQueue` from the exported cluster, broker, topic, topic ID,
   queue ID, source epoch and committed source WAL end. The WAL end is the
   exclusive physical position in the source Broker's local log. A physical
   offset read from a tiered frame points into the tiered log and cannot be
   used to authorize WAL cleanup.
3. Supply ordered `commit_log` and `consume_queue` arrays of `JavaSegment`.
   Each descriptor contains `base_offset`, `committed_bytes` and the lowercase
   SHA-256 of exactly the committed prefix. Both offsets are **bytes**.
   A CQ base of 16,000 starts at queue offset 800. Segment rollover boundaries
   may differ between the two arrays. Supply a nonempty contiguous queue with
   one complete CL frame per 20-byte CQ unit.
4. Call `export.import(&root, &store, &request, &policy).await` with a fresh
   target queue namespace and the controller's import term. Paths are derived
   from the Java naming rules. The importer validates the source twice,
   preserves existing physical offsets, rebuilds the Java compact indexes and
   records coverage for the exported interval. It reads back every staged
   payload and leaf manifest and compares the bytes before creating CURRENT.
   Until that create succeeds, the original reader remains authoritative.
   Existing CURRENT objects cause a conflict. The importer never truncates
   or removes source files.

The import result is an externally transferable `HandoffBarrier`. Store the
serialized receipt in the controller's trusted state. Check the selected
queue's identity and keep epochs monotonic, including across process restarts.
An ambiguous publication timeout requires a fresh authoritative read before
deciding whether to retry.

## Switch owners and roll back

1. For an already shared queue, quiesce the outgoing owner and finish any
   in-progress retention or sweep. Call `HandoffBarrier::release(&request, uploader)`.
   It drains outstanding messages, publishes the barrier and consumes the
   old writer. An import already supplies this receipt.
2. Give the target a strictly higher epoch. Call
   `receipt.accept(&store, &request, protocol, &policy).await`. Use
   `BrokerProtocol::Rust` or `BrokerProtocol::JavaCheckpointV1` for a verified
   adapter. `BrokerProtocol::JavaReadOnly` is rejected before any write.
3. Acceptance claims the exact receipt through CAS and verifies the last
   CQ entry, CL frame, logical end and index watermark against remote bytes.
   An empty acknowledgement checkpoint precedes the returned writer session.
   Use it with `ChunkUploader::open` and resume at `receipt.next_queue_offset`.
4. A failed check leaves the target without a writer. Stop dispatch and repair
   the cause. The controller must also block ordinary mirror startup and any
   unrelated higher-term takeover until the claim is resolved. If only the
   empty claim was committed,
   `receipt.recover_claim(&store, &request).await` can recover an updated
   receipt. Repeat acceptance at a still higher epoch. A changed history or a
   completed acknowledgement invalidates that recovery.
5. For rollback, drain the current owner and repeat the transfer at another
   higher epoch. Preserve CURRENT and the full committed suffix.

## Run the JVM probe

The standard tests use the checked-in Java fixtures and the in-memory object
backend. For a second verification with JDK 21 and the pinned RocketMQ jars,
run from the repository root.

```sh
python3 -B rocketmq-tieredstore/tests/fixtures/java_v1/verify_handoff.py
```

Use `--jars /path/to/offline/jars` to reuse dependencies. The runner checks
their SHA-256 values against `maven.sha256` before launching the JVM. Java
verifies the Rust barrier, CL, CQ and compact indexes for offsets 800 through
808, then encodes offset 809. The adapter publishes under epoch 3. A second
JVM reopens all ten messages. Rust takes epoch 4 and looks up the new key.
