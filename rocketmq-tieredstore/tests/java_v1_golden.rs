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

//! Apache RocketMQ 5.5.1 writes these files. Rust CI only consumes the committed corpus.

use std::collections::BTreeMap;
use std::path::Path;

use rocketmq_model::common::topic::TopicValidator;
use rocketmq_tieredstore::codec::{IndexRecord, JavaIndex, JavaV1Codec, TieredRecordCodec};
use rocketmq_tieredstore::dispatcher::TieredTopicFilter;
use rocketmq_tieredstore::file::{ConsumeQueueUnit, FileSegmentType};
use rocketmq_tieredstore::object_store::{Digest, StorageFormat};
use rocketmq_tieredstore::store::TieredStoreIdentity;
use serde_json::Value;

const MANIFEST: &str = include_str!("fixtures/java_v1/data/manifest.json");

fn data(name: &str) -> Vec<u8> {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/java_v1/data");
    std::fs::read(path.join(name)).unwrap()
}

#[test]
fn java_paths_and_every_topic_filter_rule() {
    let manifest: Value = serde_json::from_str(MANIFEST).unwrap();
    let cluster = manifest["cluster"].as_str().unwrap();
    let broker = manifest["broker"].as_str().unwrap();
    let filter = TieredTopicFilter::new(cluster, broker);
    for (topic, filtered) in manifest["filtered"].as_object().unwrap() {
        assert_eq!(filter.should_skip(topic), filtered.as_bool().unwrap(), "{topic:?}");
    }
    let dynamic = &manifest["dynamic"];
    let topic = dynamic["topic"].as_str().unwrap();
    assert_eq!(filter.should_skip(topic), dynamic["before"].as_bool().unwrap());
    TopicValidator::add_system_topic(topic);
    assert_eq!(filter.should_skip(topic), dynamic["after"].as_bool().unwrap());

    let identity = TieredStoreIdentity {
        cluster_name: cluster.into(),
        broker_name: broker.into(),
    };
    for path in manifest["paths"].as_array().unwrap() {
        let kind = match path["type"].as_str().unwrap() {
            "COMMIT_LOG" => FileSegmentType::CommitLog,
            "CONSUME_QUEUE" => FileSegmentType::ConsumeQueue,
            "INDEX" => FileSegmentType::Index,
            other => panic!("unexpected segment kind {other}"),
        };
        let offset = path["offset"].as_i64().unwrap();
        let actual = JavaV1Codec.segment_path(&identity, "Orders", 2, kind, offset).unwrap();
        assert_eq!(path["path"], actual);
        assert!(JavaV1Codec.segment_path(&identity, "../x", 2, kind, offset).is_err());
    }
}

fn rebuild_messages() -> BTreeMap<String, Vec<u8>> {
    let manifest: Value = serde_json::from_str(MANIFEST).unwrap();
    let local = data("local.bin");
    let units = data("consume-queue.bin");
    let mut logs = BTreeMap::<String, Vec<u8>>::new();
    let mut cq = Vec::new();
    let mut cursor = 0;
    assert_eq!(JavaV1Codec.format(), StorageFormat::JavaV1);
    for (index, frame) in manifest["frames"].as_array().unwrap().iter().enumerate() {
        let name = frame["segment"].as_str().unwrap();
        let size = frame["size"].as_u64().unwrap() as usize;
        let src = &local[cursor..cursor + size];
        let original = JavaV1Codec.decode_commit_log(src).unwrap();
        assert_eq!(frame["local_offset"], original.meta.commit_log_offset);
        let log = logs.entry(name.to_owned()).or_default();
        let offset = frame["offset"].as_i64().unwrap();
        let tiered = JavaV1Codec.encode_commit_log(src, offset).unwrap();
        assert_eq!(&src[..28], &tiered[..28]);
        assert_eq!(&src[36..], &tiered[36..]);
        let reference = data(name);
        let expected = &reference[log.len()..log.len() + size];
        assert_eq!(tiered.as_ref(), expected);
        let bytes = &units[index * 20..][..20];
        let unit = JavaV1Codec.decode_consume_queue(bytes).unwrap();
        let message = JavaV1Codec.validate_reference(&unit, expected).unwrap();
        assert_eq!(frame["topic"], message.topic);
        assert_eq!(frame["queue"], message.meta.queue_id);
        assert_eq!(frame["queue_offset"], message.meta.queue_offset);
        assert_eq!(frame["flags"], message.meta.sys_flag.bits());
        assert_eq!(offset, message.meta.commit_log_offset);
        assert_eq!(frame["tag"], unit.tags_code);
        if frame["kind"] == "max-properties" {
            assert_eq!(message.properties.len(), i16::MAX as usize);
        } else {
            assert_eq!(frame["properties"], message.properties);
        }
        let encoded = JavaV1Codec
            .encode_consume_queue(&ConsumeQueueUnit {
                commit_log_offset: offset,
                size: original.meta.store_size,
                tags_code: frame["tag"].as_i64().unwrap(),
            })
            .unwrap();
        cq.extend(encoded);
        log.extend_from_slice(&tiered);
        cursor += size;
    }
    assert_eq!(cursor, local.len());
    logs.insert("consume-queue.bin".into(), cq);
    for (name, bytes) in &logs {
        assert_eq!(bytes, &data(name), "{name}");
    }
    logs
}

#[test]
fn java_frames_and_queue_references_match_across_segment_boundaries() {
    assert_eq!(rebuild_messages().len(), 4);
}

#[test]
fn invalid_frames_and_dangling_units_cannot_be_uploaded() {
    for name in ["bad-truncated", "bad-size", "bad-magic", "bad-body", "bad-properties"] {
        let frame = data(&format!("{name}.bin"));
        assert!(JavaV1Codec.validate_frame_without_copy(&frame).is_err(), "{name}");
        assert!(JavaV1Codec.encode_commit_log(&frame, 0).is_err(), "{name}");
    }
    let first = &data("commit-log-a.bin")[..128];
    for size in 0..first.len() {
        assert!(JavaV1Codec.encode_commit_log(&first[..size], 0).is_err());
    }
    let mut corrupt_body = first.to_vec();
    corrupt_body[88] ^= 1;
    assert!(JavaV1Codec.encode_commit_log(&corrupt_body, 0).is_err());
    assert!(JavaV1Codec.encode_commit_log(first, -1).is_err());
    assert!(JavaV1Codec.encode_commit_log(first, i64::MAX).is_err());
    let broken = JavaV1Codec.decode_consume_queue(&data("bad-cq.bin")).unwrap();
    assert!(JavaV1Codec.validate_reference(&broken, first).is_err());
    for invalid in [&[0; 19][..], &[0; 20], &[255; 20], &[0; 21]] {
        assert!(JavaV1Codec.decode_consume_queue(invalid).is_err());
    }
}

fn topics() -> BTreeMap<String, i32> {
    BTreeMap::from([("Orders".into(), 9)])
}

fn rebuild_index() -> JavaIndex {
    let manifest: Value = serde_json::from_str(MANIFEST).unwrap();
    let begin = manifest["begin_timestamp"].as_i64().unwrap();
    let slots = manifest["slots"].as_u64().unwrap() as u32;
    let capacity = manifest["capacity"].as_u64().unwrap() as u32;
    let mut index = JavaIndex::new(begin, slots, capacity, topics()).unwrap();
    for row in manifest["keys"].as_array().unwrap() {
        index
            .push(IndexRecord {
                topic: "Orders",
                queue_id: 2,
                key: row["key"].as_str().unwrap(),
                offset: row["offset"].as_i64().unwrap(),
                timestamp: row["timestamp"].as_i64().unwrap(),
                size: row["size"].as_i64().unwrap() as i32,
            })
            .unwrap();
    }
    index
}

#[test]
fn java_index_slots_and_items_round_trip_and_query_in_java_order() {
    let fixture = rebuild_index();
    let pending = data("pending.bin");
    let compact = data("compact.bin");
    assert_eq!(fixture.encode_pending().unwrap().as_ref(), pending);
    assert_eq!(fixture.encode_compact().unwrap().as_ref(), compact);
    let loaded = JavaIndex::decode_pending(&pending, 5, topics()).unwrap();
    let sealed = JavaIndex::decode_compact(&compact, 5, topics()).unwrap();
    assert_eq!(loaded.encode_pending().unwrap().as_ref(), pending);
    assert_eq!(loaded.encode_compact().unwrap().as_ref(), compact);
    assert_eq!(sealed.encode_compact().unwrap().as_ref(), compact);
    assert!(sealed.encode_pending().is_err());
    for index in [fixture, loaded, sealed] {
        assert_eq!(index.topic_ids(), &topics());
        let hits = index.query("Orders", "k0", 0, i64::MAX);
        assert_eq!(hits.len(), 2);
        assert_eq!(hits[0].offset, 4_294_967_582);
        assert_eq!(hits[1].offset, 4_294_967_313);
        assert_eq!(
            index.query("Orders", "k0", 1_700_000_002_000, 1_700_000_002_000),
            &hits[..1]
        );
        assert_eq!(index.query("Orders", "上海🚀", 0, i64::MAX)[0].offset, 4_294_967_761);
        assert!(index.query("missing", "k0", 0, i64::MAX).is_empty());
    }
}

#[test]
fn reject_cycles_corrupt_ranges_and_missing_topic_ids() {
    let pending = data("pending.bin");
    let compact = data("compact.bin");
    assert!(JavaIndex::decode_pending(&data("bad-index-loop.bin"), 5, topics()).is_err());
    assert!(JavaIndex::decode_pending(&pending, 5, BTreeMap::new()).is_err());
    assert!(JavaIndex::decode_compact(&compact, 5, BTreeMap::new()).is_err());
    for pos in [0, 20, 24, 28, 32, 44, 68, 72] {
        let mut corrupt = compact.clone();
        corrupt[pos..pos + 4].copy_from_slice(&u32::MAX.to_be_bytes());
        assert!(JavaIndex::decode_compact(&corrupt, 5, topics()).is_err(), "pos {pos}");
    }
    for size in 0..compact.len() {
        assert!(JavaIndex::decode_compact(&compact[..size], 5, topics()).is_err());
    }
    assert!(JavaIndex::new(0, 0, 8, topics()).is_err());
    assert!(JavaIndex::new(0, u32::MAX, 1, topics()).is_err());
    assert!(JavaIndex::new(0, 5, 8, BTreeMap::from([("a".into(), 1), ("b".into(), 1)])).is_err());
}

#[test]
fn java_pending_reserves_item_zero_and_saturates_time_differences() {
    let mut index = JavaIndex::new(1000, 2, 3, topics()).unwrap();
    let item = |timestamp| IndexRecord {
        topic: "Orders",
        key: "key",
        queue_id: 0,
        offset: 0,
        size: 100,
        timestamp,
    };
    assert!(index
        .push(IndexRecord {
            topic: "absent",
            ..item(0)
        })
        .is_err());
    index.push(item(0)).unwrap();
    index.push(item(i64::MAX)).unwrap();
    assert!(index.push(item(2)).is_err());
    let pending = index.encode_pending().unwrap();
    assert_eq!(&pending[..4], &0xbcc5_0285_u32.to_be_bytes());
    let loaded = JavaIndex::decode_pending(&pending, 2, topics()).unwrap();
    let hits = loaded.query("Orders", "key", 0, i64::MAX);
    assert_eq!(hits[0].time_diff, i32::MAX);
    assert_eq!(hits[1].time_diff, 0);
}

#[test]
fn every_java_fixture_matches_its_manifest_digest() {
    let manifest: Value = serde_json::from_str(MANIFEST).unwrap();
    let hashes = manifest["sha256"].as_object().unwrap();
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/java_v1/data");
    let count = std::fs::read_dir(root)
        .unwrap()
        .filter(|file| {
            file.as_ref()
                .unwrap()
                .path()
                .extension()
                .is_some_and(|ext| ext == "bin")
        })
        .count();
    assert_eq!(count, hashes.len());
    for (name, expected) in hashes {
        assert_eq!(
            Digest::of(&data(name)).to_string(),
            expected.as_str().unwrap(),
            "{name}"
        );
    }
}

#[test]
#[ignore = "manual interoperability test, writes a new directory for the Java reader"]
fn export_for_java_reader() {
    let output = std::env::var_os("ROCKETMQ_JAVA_GOLDEN_EXPORT").expect("set ROCKETMQ_JAVA_GOLDEN_EXPORT");
    let dir = Path::new(&output);
    std::fs::create_dir(dir).unwrap();
    std::fs::write(dir.join("manifest.json"), MANIFEST).unwrap();
    for (file, bytes) in rebuild_messages() {
        std::fs::write(dir.join(file), bytes).unwrap();
    }
    let index = rebuild_index();
    std::fs::write(dir.join("pending.bin"), index.encode_pending().unwrap()).unwrap();
    std::fs::write(dir.join("compact.bin"), index.encode_compact().unwrap()).unwrap();
}
