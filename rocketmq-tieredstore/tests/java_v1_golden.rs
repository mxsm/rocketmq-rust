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

use std::path::Path;

use rocketmq_model::common::hasher::string_hasher::JavaStringHasher;
use rocketmq_model::common::topic::TopicValidator;
use rocketmq_model::consistent_hash::{HashFunction, MD5Hash};
use rocketmq_protocol::message::frame::parse_frame;
use rocketmq_store_api::StoreOperation;
use rocketmq_tieredstore::dispatcher::TieredTopicFilter;
use rocketmq_tieredstore::file::ConsumeQueueUnit;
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

    for path in manifest["paths"].as_array().unwrap() {
        let kind = path["type"].as_str().unwrap();
        let queue = if kind == "INDEX" { "rmq_sys_INDEX/0" } else { "Orders/2" };
        let offset = path["offset"].as_u64().unwrap();
        let namespace = format!("{:08x}_{cluster}/{broker}", MD5Hash.hash(cluster));
        let name = format!("{:08x}{offset:020}", MD5Hash.hash(&offset.to_string()));
        assert_eq!(path["path"], format!("{namespace}/{queue}/{kind}/{name}"));
    }
}

#[test]
fn java_frames_and_queue_references_match_across_segment_boundaries() {
    let manifest: Value = serde_json::from_str(MANIFEST).unwrap();
    let local = data("local.bin");
    let units = data("consume-queue.bin");
    let mut cursor = 0;
    let mut index = 0;
    for segment in ["commit-log-a.bin", "commit-log-b.bin", "commit-log-c.bin"] {
        let log = data(segment);
        let mut pos = 0;
        while pos < log.len() {
            let frame = &manifest["frames"][index];
            assert_eq!(frame["segment"], segment);
            let size = frame["size"].as_u64().unwrap() as usize;
            let src = &local[cursor..cursor + size];
            let tiered = &log[pos..pos + size];
            let (layout, meta) = parse_frame(tiered).unwrap();
            assert_eq!(frame["topic"], std::str::from_utf8(&tiered[layout.topic]).unwrap());
            assert_eq!(frame["queue"], meta.queue_id);
            assert_eq!(frame["queue_offset"], meta.queue_offset);
            assert_eq!(frame["offset"], meta.commit_log_offset);
            assert_eq!(frame["local_offset"], parse_frame(src).unwrap().1.commit_log_offset);
            assert_eq!(&src[..28], &tiered[..28]);
            assert_eq!(&src[36..], &tiered[36..]);
            let bytes = &units[index * 20..][..20];
            let unit = ConsumeQueueUnit::decode_slice(StoreOperation::Load, bytes).unwrap();
            assert_eq!(unit.encode().as_ref(), bytes);
            assert_eq!(unit.commit_log_offset, meta.commit_log_offset);
            assert_eq!(unit.size, meta.store_size);
            assert_eq!(frame["tag"], unit.tags_code);
            pos += size;
            cursor += size;
            index += 1;
        }
    }
    assert_eq!(cursor, local.len());
    assert_eq!(index, manifest["frames"].as_array().unwrap().len());
    assert_eq!(units.len(), index * 20);
    for name in ["bad-truncated", "bad-size", "bad-magic", "bad-body", "bad-properties"] {
        assert!(parse_frame(&data(&format!("{name}.bin"))).is_err(), "{name}");
    }
    let broken = ConsumeQueueUnit::decode_slice(StoreOperation::Load, &data("bad-cq.bin")).unwrap();
    assert!(!manifest["frames"]
        .as_array()
        .unwrap()
        .iter()
        .any(|f| f["offset"] == broken.commit_log_offset));
}

// Java's slot count in the header is the occupied count, not the slot table width.
// Derive the pending table and the compact byte ranges independently of the files.
#[test]
fn java_index_slots_and_items_are_big_endian_and_acyclic() {
    let manifest: Value = serde_json::from_str(MANIFEST).unwrap();
    let slots = manifest["slots"].as_u64().unwrap() as usize;
    let capacity = manifest["capacity"].as_u64().unwrap() as usize;
    let keys = manifest["keys"].as_array().unwrap();
    let begin = manifest["begin_timestamp"].as_i64().unwrap();
    let base = 28 + 8 * slots;
    let mut groups = vec![Vec::new(); slots];
    let mut pending = vec![0_u8; base + capacity * 32];
    let mut compact = vec![0_u8; base];
    for (i, key) in keys.iter().enumerate() {
        let hash = JavaStringHasher::hash_str(&format!("Orders#{}", key["key"].as_str().unwrap())) & i32::MAX;
        let group = &mut groups[hash as usize % slots];
        let mut bytes = Vec::new();
        bytes.extend(hash.to_be_bytes());
        bytes.extend(9_i32.to_be_bytes());
        bytes.extend(2_i32.to_be_bytes());
        bytes.extend(key["offset"].as_i64().unwrap().to_be_bytes());
        bytes.extend((key["size"].as_i64().unwrap() as i32).to_be_bytes());
        let seconds = (key["timestamp"].as_i64().unwrap() - begin) / 1000;
        bytes.extend((seconds as i32).to_be_bytes());
        bytes.extend(i32::to_be_bytes(group.last().copied().unwrap_or(0)));
        group.push(i as i32 + 1);
        let item = base + (i + 1) * 32;
        pending[item..item + 32].copy_from_slice(&bytes);
    }
    for (magic, header) in [(0xbcc50289_u32, &mut pending), (0xbcc50285_u32, &mut compact)] {
        header[..4].copy_from_slice(&magic.to_be_bytes());
        header[4..12].copy_from_slice(&begin.to_be_bytes());
        header[12..20].copy_from_slice(&keys.last().unwrap()["timestamp"].as_i64().unwrap().to_be_bytes());
        let used = groups.iter().filter(|g| !g.is_empty()).count() as i32;
        header[20..24].copy_from_slice(&used.to_be_bytes());
        header[24..28].copy_from_slice(&(keys.len() as i32).to_be_bytes());
    }
    for (slot, group) in groups.iter().enumerate() {
        let pos = 28 + 8 * slot;
        pending[pos..pos + 4].copy_from_slice(&group.last().copied().unwrap_or(0).to_be_bytes());
        let start = compact.len() as i32;
        compact[pos..pos + 4].copy_from_slice(&start.to_be_bytes());
        compact[pos + 4..pos + 8].copy_from_slice(&(group.len() as i32 * 28).to_be_bytes());
        for id in group.iter().rev() {
            let pos = base + *id as usize * 32;
            compact.extend(&pending[pos..pos + 28]);
        }
    }
    assert_eq!(pending, data("pending.bin"));
    assert_eq!(compact, data("compact.bin"));
    let acyclic = |file: &[u8]| {
        (1..=keys.len()).all(|id| {
            let prev = base + id * 32 + 28;
            (u32::from_be_bytes(file[prev..prev + 4].try_into().unwrap()) as usize) < id
        })
    };
    assert!(acyclic(&pending));
    assert!(!acyclic(&data("bad-index-loop.bin")));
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
        let digest = rocketmq_tieredstore::object_store::Digest::of(&data(name));
        assert_eq!(digest.to_string(), expected.as_str().unwrap(), "{name}");
    }
}
