// Copyright 2023 The RocketMQ Rust Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

import com.alibaba.fastjson2.JSON;
import com.alibaba.fastjson2.JSONArray;
import com.alibaba.fastjson2.JSONObject;
import com.alibaba.fastjson2.JSONWriter;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.*;
import org.apache.rocketmq.common.UtilAll;
import org.apache.rocketmq.common.compression.ZlibCompressor;
import org.apache.rocketmq.common.message.*;
import org.apache.rocketmq.common.topic.TopicValidator;
import org.apache.rocketmq.store.DispatchRequest;
import org.apache.rocketmq.store.MessageExtEncoder;
import org.apache.rocketmq.tieredstore.MessageStoreConfig;
import org.apache.rocketmq.tieredstore.common.*;
import org.apache.rocketmq.tieredstore.core.MessageStoreTopicFilter;
import org.apache.rocketmq.tieredstore.file.*;
import org.apache.rocketmq.tieredstore.index.*;
import org.apache.rocketmq.tieredstore.metadata.DefaultMetadataStore;
import org.apache.rocketmq.tieredstore.provider.FileSegmentFactory;
import org.apache.rocketmq.tieredstore.provider.MemoryFileSegment;
import org.apache.rocketmq.tieredstore.stream.CommitLogInputStream;
import org.apache.rocketmq.tieredstore.util.*;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.apache.rocketmq.common.sysflag.MessageSysFlag.*;

public class JavaGolden {
    static final String TOPIC = "Orders", CLUSTER = "east", BROKER = "broker-a";
    static final long TIME = 1700000000000L, BASE = 4294967313L, FIRST_QUEUE_OFFSET = 800;
    static final int SLOTS = 5, CAPACITY = 8, QUEUE = 2;
    static final MessageStoreConfig config = new MessageStoreConfig();
    static final MessageExtEncoder encoder =
        new MessageExtEncoder(new org.apache.rocketmq.store.config.MessageStoreConfig());
    static final JSONObject manifest = new JSONObject(), hashes = new JSONObject();
    static final JSONArray frames = new JSONArray(), paths = new JSONArray(), keys = new JSONArray();
    static final List<ByteBuffer> source = new ArrayList<>();
    static final ByteBuffer cq = ByteBuffer.allocate(2048);
    static Path output;
    static long local = 7000000;

    static void check(boolean ok) {
        if (!ok) throw new IllegalStateException("Java golden assertion failed");
    }

    static void emit(String name, byte[] bytes) throws Exception {
        hashes.put(name, HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes)));
        Files.write(output.resolve(name), bytes);
    }

    static void frame(String kind, int flags, String properties) throws Exception {
        boolean v2 = kind.equals("v2");
        MessageExtBrokerInner m = new MessageExtBrokerInner();
        m.setVersion(v2 ? MessageVersion.MESSAGE_VERSION_V2 : MessageVersion.MESSAGE_VERSION_V1);
        m.setTopic(v2 ? "%RETRY%" + "long".repeat(35) : TOPIC);
        m.setSysFlag(flags);
        m.setQueueOffset(v2 ? 0 : FIRST_QUEUE_OFFSET + source.size());
        m.setQueueId(v2 ? 7 : QUEUE);
        m.setBornHost(new InetSocketAddress((flags & BORNHOST_V6_FLAG) != 0 ? "2001:db8::1" : "192.0.2.1", 1234));
        m.setStoreHost(new InetSocketAddress((flags & STOREHOSTADDRESS_V6_FLAG) != 0 ? "2001:db8::2" : "192.0.2.2", 10911));
        m.setBornTimestamp(TIME - 10);
        m.setStoreTimestamp(TIME + 1250L * source.size());
        if ((flags & TRANSACTION_COMMIT_TYPE) != 0) m.setPreparedTransactionOffset(12345L);
        byte[] body = ("payload-" + kind).getBytes(UTF_8);
        if (kind.equals("batch")) {
            body = MessageDecoder.encodeMessages(List.of(new Message(TOPIC, "one".getBytes(UTF_8)),
                new Message(TOPIC, "two".getBytes(UTF_8))));
        }
        if (kind.equals("zlib")) body = new ZlibCompressor().compress("compressed".repeat(32).getBytes(UTF_8), 5);
        m.setBody(body);
        m.setBodyCRC(UtilAll.crc32(body));
        m.setPropertiesString(properties);
        check(encoder.encode(m) == null);
        ByteBuffer encoded = encoder.getEncoderBuffer();
        int size = encoded.getInt(0);
        byte[] data = new byte[size];
        encoded.get(data);
        // The Broker fills the local offset after MessageExtEncoder, under the append lock.
        ByteBuffer b = ByteBuffer.wrap(data);
        b.putLong(MessageFormatUtil.PHYSICAL_OFFSET_POSITION, local);
        if (kind.equals("property-crc")) {
            int end = size - MessageConst.PROPERTY_CRC32.length() - 12;
            int crc = UtilAll.crc32(b.duplicate().limit(end));
            MessageDecoder.createCrc32(b.duplicate().position(end), crc);
        }
        if (kind.equals("property-crc")) properties = new String(data, size - properties.length(), properties.length(), UTF_8);
        frames.add(JSONObject.of("queue", m.getQueueId(), "kind", kind, "magic", b.getInt(4), "flags", flags, "topic", m.getTopic(),
            "local_offset", local, "queue_offset", m.getQueueOffset(), "size", size, "properties",
            properties.length() == Short.MAX_VALUE ? "P=32764 ASCII x characters" : properties));
        local += size + 4096;
        source.add(b);
    }

    static void addInputs() throws Exception {
        frame("normal", 0, "TAGS\1red\2KEYS\1k0\2");
        frame("ipv6", BORNHOST_V6_FLAG | STOREHOSTADDRESS_V6_FLAG, "KEYS\1k1\2");
        frame("batch", INNER_BATCH_FLAG, "INNER_NUM\1" + "2\2");
        frame("zlib", COMPRESSED_FLAG, "");
        frame("delay", BORNHOST_V6_FLAG, "DELAY\1" + "3\2REAL_TOPIC\1Orders\2REAL_QID\1" + "2\2");
        frame("transaction", TRANSACTION_COMMIT_TYPE | STOREHOSTADDRESS_V6_FLAG, "TRAN_MSG\1true\2");
        frame("property-crc", 0, "KEYS\1crc\2" + " ".repeat(MessageConst.PROPERTY_CRC32.length() + 12));
        frame("max-properties", 0, "P\1" + "x".repeat(Short.MAX_VALUE - 3) + "\2");
        frame("v2", STOREHOSTADDRESS_V6_FLAG, "KEYS\1long-topic\2");
    }

    // Capture exactly what FlatMessageFile hands to its append-only CQ file.
    static FlatMessageFile queue(String topic, int queueId) {
        var metadata = new DefaultMetadataStore(config);
        var segments = new FileSegmentFactory(metadata, config, null);
        var factory = new FlatFileFactory(metadata, config, null) {
            public FlatConsumeQueueFile createFlatFileForConsumeQueue(String path) {
                return new FlatConsumeQueueFile(segments, path) {
                    public AppendResult append(ByteBuffer buffer, long timestamp) {
                        cq.put(buffer);
                        return AppendResult.SUCCESS;
                    }
                };
            }
        };
        return new FlatMessageFile(factory, MessageStoreUtil.toFilePath(new MessageQueue(topic, BROKER, queueId)));
    }

    static void writeFrames() throws Exception {
        addInputs();
        var writer = queue(TOPIC, QUEUE);
        long offset = BASE;
        for (int i = 0; i < source.size(); ++i) {
            ByteBuffer b = source.get(i);
            var record = frames.getJSONObject(i);
            String topic = record.getString("topic");
            int queueId = record.getIntValue("queue");
            if (queueId != QUEUE) {
                writer = queue(topic, queueId);
                offset = 0;
            }
            record.put("offset", offset);
            record.put("segment", i < 4 ? "commit-log-a.bin" : i < 8 ? "commit-log-b.bin" : "commit-log-c.bin");
            long tag = i == 0 ? "red".hashCode() : (i == 1 ? -123456L : 0L);
            record.put("tag", tag);
            check(writer.appendConsumeQueue(new DispatchRequest(topic, queueId,
                record.getLongValue("queue_offset"), offset, b.remaining(), tag)) == AppendResult.SUCCESS);
            offset += b.remaining();
        }
        var originals = ByteBuffer.allocate(source.stream().mapToInt(ByteBuffer::remaining).sum());
        source.forEach(b -> originals.put(b.duplicate()));
        emit("local.bin", originals.array());
        emit("consume-queue.bin", Arrays.copyOf(cq.array(), cq.position()));
        // Separate Java upload streams check frame alignment at and across segment boundaries.
        for (int i : new int[] {0, 4, 8}) {
            var group = source.subList(i, Math.min(i + 4, source.size()));
            long base = frames.getJSONObject(i).getLongValue("offset");
            int size = group.stream().mapToInt(ByteBuffer::remaining).sum();
            try (var input = new CommitLogInputStream(FileSegmentType.COMMIT_LOG, base, group, null, size)) {
                byte[] bytes = input.readAllBytes();
                check(bytes.length == size);
                emit(frames.getJSONObject(i).getString("segment"), bytes);
            }
        }
        byte[] first = source.getFirst().array();
        emit("bad-truncated.bin", Arrays.copyOf(first, first.length - 1));
        emit("bad-size.bin", ByteBuffer.wrap(first.clone()).putInt(0, first.length + 1).array());
        emit("bad-magic.bin", ByteBuffer.wrap(first.clone()).putInt(4, 0).array());
        emit("bad-body.bin", ByteBuffer.wrap(first.clone()).putInt(84, Integer.MAX_VALUE).array());
        emit("bad-properties.bin", ByteBuffer.wrap(first.clone()).putShort(first.length - frames.getJSONObject(0).getString("properties").length() - 2, (short) 32767).array());
        emit("bad-cq.bin", ByteBuffer.wrap(Arrays.copyOf(cq.array(), 20)).putLong(0, BASE + originals.capacity()).array());
    }

    static void indexes() throws Exception {
        var index = new IndexStoreFile(config, TIME);
        for (String key : List.of("k0", "k1", "k0", "上海🚀", "negative")) {
            int i = keys.size();
            var record = frames.getJSONObject(i);
            long offset = record.getLongValue("offset"), timestamp = TIME + i * 1250L;
            int size = record.getIntValue("size");
            keys.add(JSONObject.of("key", key, "timestamp", timestamp, "offset", offset, "size", size));
            check(index.putKey(TOPIC, 9, QUEUE, Set.of(key), offset, size, timestamp) == AppendResult.SUCCESS);
        }
        var pending = Path.of(config.getStorePathRootDir(), IndexStoreService.FILE_DIRECTORY_NAME, "" + TIME);
        byte[] bytes = Files.readAllBytes(pending);
        emit("pending.bin", bytes);
        // The first Java pending item lives at index 1. Redirect its predecessor to itself.
        ByteBuffer.wrap(bytes).putInt(28 + SLOTS * 8 + 32 + 28, 1);
        emit("bad-index-loop.bin", bytes);
        var compact = index.doCompaction();
        byte[] data = new byte[compact.remaining()];
        compact.get(data);
        emit("compact.bin", data);
        index.shutdown();
    }

    static void metadata() throws Exception {
        var filter = new MessageStoreTopicFilter(config);
        var topics = new TreeSet<>(TopicValidator.getSystemTopicSet());
        topics.addAll(List.of("", "   ", TOPIC, "rmq_sys_custom", "rmq_sys_REVIVE_LOG_east", BROKER,
            CLUSTER, "%LMQ%a", "%RETRY%a", "%DLQ%a", "East", "broker-ab", "a%LMQ%b", "RMQ_SYS_user"));
        var decisions = new JSONObject();
        for (String topic : topics) decisions.put(topic, filter.filterTopic(topic));
        String runtimeTopic = "TieredJavaGoldenRuntime";
        boolean before = filter.filterTopic(runtimeTopic);
        filter.addTopicToBlackList(runtimeTopic);
        manifest.put("dynamic", JSONObject.of("topic", runtimeTopic, "before", before, "after", filter.filterTopic(runtimeTopic)));
        for (long base : new long[] {0, BASE, frames.getJSONObject(4).getLongValue("offset")}) {
            for (FileSegmentType type : FileSegmentType.values()) {
                String path = type == FileSegmentType.INDEX ? MessageStoreUtil.getIndexFilePath(BROKER)
                    : MessageStoreUtil.toFilePath(new MessageQueue(TOPIC, BROKER, QUEUE));
                paths.add(JSONObject.of("type", type.name(), "offset", base, "path", MessageStoreUtil.getHash(CLUSTER)
                    + "_" + CLUSTER + "/" + path + "/" + type + "/" + MessageStoreUtil.offset2FileName(base)));
            }
        }
        manifest.put("rocketmq", "rocketmq-all-5.5.1");
        manifest.put("commit", "efa1be59d6fc747ad220f036c86030f05f0419f9");
        manifest.put("jdk", System.getProperty("java.runtime.version"));
        manifest.put("byte_order", "big-endian");
        manifest.put("cluster", CLUSTER);
        manifest.put("broker", BROKER);
        manifest.put("queue", QUEUE);
        manifest.put("topic", TOPIC);
        manifest.put("topic_id", 9);
        manifest.put("begin_timestamp", TIME);
        manifest.put("slots", SLOTS);
        manifest.put("capacity", CAPACITY);
        manifest.put("frames", frames);
        manifest.put("keys", keys);
        manifest.put("paths", paths);
        manifest.put("filtered", decisions);
        manifest.put("sha256", hashes);
        Files.writeString(output.resolve("manifest.json"), JSON.toJSONString(manifest, JSONWriter.Feature.PrettyFormat) + "\n");
    }

    // Read back the files fed to this tool, including fresh Rust output.
    static void verify(Path input) throws Exception {
        var manifest = JSON.parseObject(Files.readString(input.resolve("manifest.json")));
        var records = manifest.getJSONArray("frames");
        var units = ByteBuffer.wrap(Files.readAllBytes(input.resolve("consume-queue.bin")));
        int cursor = 0;
        for (String segment : List.of("commit-log-a.bin", "commit-log-b.bin", "commit-log-c.bin")) {
            var log = ByteBuffer.wrap(Files.readAllBytes(input.resolve(segment)));
            while (log.hasRemaining()) {
                var row = records.getJSONObject(cursor++);
                check(segment.equals(row.getString("segment")));
                var msg = MessageDecoder.decode(log, true, false, false, false, true);
                check(msg != null && msg.getCommitLogOffset() == row.getLongValue("offset"));
                check(msg.getTopic().equals(row.getString("topic")) && msg.getQueueId() == row.getIntValue("queue"));
                check(msg.getQueueOffset() == row.getLongValue("queue_offset"));
                check(MessageFormatUtil.getCommitLogOffsetFromItem(units) == msg.getCommitLogOffset());
                check(MessageFormatUtil.getSizeFromItem(units) == msg.getStoreSize());
                check(MessageFormatUtil.getTagCodeFromItem(units) == row.getLongValue("tag"));
                units.position(units.position() + MessageFormatUtil.CONSUME_QUEUE_UNIT_SIZE);
            }
        }
        check(cursor == records.size() && !units.hasRemaining());
        Path pending = Path.of(config.getStorePathRootDir(), IndexStoreService.FILE_DIRECTORY_NAME, "" + TIME);
        Files.createDirectories(pending.getParent());
        Files.copy(input.resolve("pending.bin"), pending, java.nio.file.StandardCopyOption.REPLACE_EXISTING);
        var pendingReader = new IndexStoreFile(config, TIME);
        var segment = new MemoryFileSegment(config, FileSegmentType.INDEX, "index", 0, null);
        byte[] compact = Files.readAllBytes(input.resolve("compact.bin"));
        segment.getMemStore().clear().put(compact);
        segment.initPosition(compact.length);
        segment.setMinTimestamp(TIME);
        segment.setMaxTimestamp(TIME + 5000L);
        var compactReader = new IndexStoreFile(config, segment);
        for (var index : List.of(pendingReader, compactReader)) {
            for (Object item : manifest.getJSONArray("keys")) {
                var row = (JSONObject) item;
                long time = row.getLongValue("timestamp");
                var hits = index.queryAsync(TOPIC, row.getString("key"), 10, time - 999L, time).join();
                check(hits.size() == 1 && hits.getFirst().getOffset() == row.getLongValue("offset"));
                check(hits.getFirst().getTopicId() == 9 && hits.getFirst().getSize() == row.getIntValue("size"));
            }
            index.shutdown();
        }
        System.out.println("Java verified " + cursor + " frames and CQ units, pending and compact key queries");
    }

    public static void main(String[] args) throws Exception {
        Locale.setDefault(Locale.ROOT);
        output = Path.of(args[0]);
        Files.createDirectories(output);
        config.setStorePathRootDir(args[1]);
        config.setBrokerClusterName(CLUSTER);
        config.setBrokerName(BROKER);
        config.setTieredStoreIndexFileMaxHashSlotNum(SLOTS);
        config.setTieredStoreIndexFileMaxIndexNum(CAPACITY);
        config.setWriteWithoutMmap(false);
        if (args.length == 2) {
            writeFrames();
            indexes();
            metadata();
            config.setStorePathRootDir(Path.of(args[1], "reopened").toString());
        }
        verify(output);
    }
}
