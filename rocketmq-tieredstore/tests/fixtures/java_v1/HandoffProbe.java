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
import com.alibaba.fastjson2.JSONObject;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.Arrays;
import java.util.HexFormat;
import org.apache.rocketmq.common.UtilAll;
import org.apache.rocketmq.common.message.MessageDecoder;
import org.apache.rocketmq.common.message.MessageExtBrokerInner;
import org.apache.rocketmq.common.message.MessageVersion;
import org.apache.rocketmq.store.MessageExtEncoder;
import org.apache.rocketmq.tieredstore.MessageStoreConfig;
import org.apache.rocketmq.tieredstore.common.FileSegmentType;
import org.apache.rocketmq.tieredstore.index.IndexStoreFile;
import org.apache.rocketmq.tieredstore.provider.MemoryFileSegment;
import org.apache.rocketmq.tieredstore.util.MessageFormatUtil;

import static java.nio.charset.StandardCharsets.UTF_8;

// Test adapter only. The Rust controller owns all conditional writes.
public class HandoffProbe {
    static Path root;

    static void check(boolean ok) {
        if (!ok) throw new IllegalStateException("Java handoff verification failed");
    }

    static byte[] digest(byte[] bytes) throws Exception {
        return MessageDigest.getInstance("SHA-256").digest(bytes);
    }

    static JSONObject record(String magic, byte[] raw) throws Exception {
        check(magic.equals(new String(raw, 0, 4, UTF_8)));
        byte[] body = Arrays.copyOfRange(raw, 36, raw.length);
        check(Arrays.equals(digest(body), Arrays.copyOfRange(raw, 4, 36)));
        return JSON.parseObject(body);
    }

    static byte[] object(String hash) throws Exception {
        check(hash.matches("[0-9a-f]{64}"));
        byte[] bytes = Files.readAllBytes(root.resolve(hash));
        check(hash.equals(HexFormat.of().formatHex(digest(bytes))));
        return bytes;
    }

    static byte[] object(JSONObject ref) throws Exception {
        byte[] bytes = object(ref.getString("sha256"));
        check(ref.getLongValue("size") == bytes.length);
        return bytes;
    }

    static void index(JSONObject ref, long first, long last, long offset, String key) throws Exception {
        var config = new MessageStoreConfig();
        config.setStorePathRootDir(root.toString());
        config.setTieredStoreIndexFileMaxHashSlotNum(1024);
        config.setTieredStoreIndexFileMaxIndexNum(128);
        var file = new MemoryFileSegment(config, FileSegmentType.INDEX, "index", 0, null);
        byte[] raw = object(ref);
        file.getMemStore().clear().put(raw);
        file.initPosition(raw.length);
        file.setMinTimestamp(first);
        file.setMaxTimestamp(last);
        var reader = new IndexStoreFile(config, file);
        var hits = reader.queryAsync("Orders", key, 10, first, last).join();
        check(hits.size() == 1 && hits.getFirst().getOffset() == offset && hits.getFirst().getTopicId() == 9);
        reader.shutdown();
    }

    static void append(long queueOffset) throws Exception {
        var encoder = new MessageExtEncoder(new org.apache.rocketmq.store.config.MessageStoreConfig());
        var message = new MessageExtBrokerInner();
        message.setVersion(MessageVersion.MESSAGE_VERSION_V1);
        message.setTopic("Orders");
        message.setQueueId(2);
        message.setQueueOffset(queueOffset);
        message.setBornHost(new InetSocketAddress("192.0.2.1", 1234));
        message.setStoreHost(new InetSocketAddress("192.0.2.2", 10911));
        message.setBornTimestamp(1700000011200L);
        message.setStoreTimestamp(1700000011250L);
        message.setBody("back in Java".getBytes(UTF_8));
        message.setBodyCRC(UtilAll.crc32(message.getBody()));
        message.setPropertiesString("KEYS\1from-java\2");
        check(encoder.encode(message) == null);
        var buffer = encoder.getEncoderBuffer();
        var bytes = new byte[buffer.getInt(0)];
        buffer.get(bytes);
        ByteBuffer.wrap(bytes).putLong(MessageFormatUtil.PHYSICAL_OFFSET_POSITION, 9000256L);
        Files.write(root.resolve("append.bin"), bytes);
    }

    public static void main(String[] args) throws Exception {
        root = Path.of(args[0]);
        var receipt = JSON.parseObject(Files.readAllBytes(root.resolve("barrier.json")));
        var current = record("TCU1", Files.readAllBytes(root.resolve("CURRENT")));
        check(current.equals(receipt.getJSONObject("current")));
        var cp = record("TCP1", object(current.getString("checkpoint")));
        check(cp.getJSONObject("queue").equals(current.getJSONObject("queue")));
        check(cp.getLongValue("writer_epoch") == current.getLongValue("writer_epoch"));
        check(cp.getLongValue("index_visible_queue_offset") == receipt.getLongValue("index_queue_offset"));
        long offset = 4294967313L;
        long queue = cp.getLongValue("min_queue_offset");
        check(queue == 800);
        var leaves = cp.getJSONArray("manifests");
        for (int i = 0; i < leaves.size(); ++i) {
            var leaf = record("TMF1", object(leaves.getJSONObject(i)));
            check(leaf.getJSONObject("queue").equals(cp.getJSONObject("queue")));
            var chunk = leaf.getJSONArray("chunks").getJSONObject(0);
            var cl = ByteBuffer.wrap(object(chunk.getJSONObject("commit_log")));
            var cq = ByteBuffer.wrap(object(chunk.getJSONObject("consume_queue")));
            index(leaf.getJSONObject("index"), chunk.getLongValue("first_timestamp_ms"),
                chunk.getLongValue("last_timestamp_ms"), offset, queue == 809 ? "from-java" : "k0");
            while (cl.hasRemaining()) {
                var message = MessageDecoder.decode(cl, true, false, false, false, true);
                check(message != null && message.getCommitLogOffset() == offset);
                check(message.getQueueId() == 2 && message.getTopic().equals("Orders"));
                check(message.getQueueOffset() == queue);
                check(MessageFormatUtil.getCommitLogOffsetFromItem(cq) == offset);
                check(MessageFormatUtil.getSizeFromItem(cq) == message.getStoreSize());
                if (queue >= 808) check(MessageFormatUtil.getTagCodeFromItem(cq) == queue - 708);
                if (queue == 809) check("back in Java".equals(new String(message.getBody(), UTF_8)));
                cq.position(cq.position() + MessageFormatUtil.CONSUME_QUEUE_UNIT_SIZE);
                offset += message.getStoreSize();
                ++queue;
            }
            check(!cq.hasRemaining());
        }
        check(queue == cp.getLongValue("visible_queue_offset") && queue == receipt.getLongValue("next_queue_offset"));
        check(queue == cp.getLongValue("index_visible_queue_offset"));
        check(offset == receipt.getLongValue("next_tiered_log_offset"));
        if (queue == 809) append(queue);
        else check(queue == 810);
        System.out.println("RocketMQ Java verified CQ [800, " + queue + "), CL, index and barrier at epoch "
            + current.getLongValue("writer_epoch"));
    }
}
