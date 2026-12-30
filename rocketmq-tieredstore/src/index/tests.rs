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

use super::*;
use crate::dispatcher::local_source::{LocalCqUnit, LocalIndexMessage, LocalKeyText};
use crate::file::index_file_segment::codec::{item_base_position, HEADER_SIZE};
use crate::{IndexFileSegment, MemoryProvider, PosixProvider, TieredMetadataStore};
use std::time::Duration;
use tempfile::TempDir;

fn fixture(root: &TempDir, slots: u32, count: u32) -> LocalIndex<PosixProvider> {
    let config = Arc::new(TieredStoreConfig {
        store_path_root_dir: root.path().into(),
        index_file_max_index_num: count,
        index_file_max_hash_slot_num: slots,
        ..Default::default()
    });
    LocalIndex::new(
        config.clone(),
        PosixProvider::new(root.path().into()),
        Arc::new(JsonMetadataStore::new(config)),
        Arc::default(),
    )
}

/// Append one group and give the background publisher a turn.
async fn publish(index: &LocalIndex<PosixProvider>, entries: &[TieredIndexEntry]) -> Result<(), StoreError> {
    index.append(entries, &mut 0).await?;
    index.seal_due(|| true).await
}

fn waiting(root: &TempDir) -> usize {
    let files = std::fs::read_dir(root.path().join("config/tiered-index")).unwrap();
    files
        .filter(|file| {
            file.as_ref()
                .unwrap()
                .file_name()
                .to_str()
                .unwrap()
                .starts_with(SEALED_PREFIX)
        })
        .count()
}

fn entry(key: &str, offset: i64) -> TieredIndexEntry {
    TieredIndexEntry {
        topic: "Topic".into(),
        key: key.into(),
        queue_id: 0,
        queue_offset: offset,
        commit_log_offset: offset as u64 * 8,
        message_size: 8,
        store_timestamp: (offset + 1) * 1000,
    }
}

#[test]
fn a_group_costs_two_writes_and_recovery_rebuilds_its_slots() -> Result<(), StoreError> {
    use super::builder::WRITES;

    let root = TempDir::new().unwrap();
    let index = fixture(&root, 262_144, 10_000);
    let mut active = Builder::new(&index.config, 1000);
    // Four decimal digits yield distinct Java hashes within this table.
    let entries: Vec<_> = (0..4096).map(|i| entry(&format!("{i:04}"), i)).collect();
    WRITES.set(0);
    for group in entries.chunks(1024) {
        assert_eq!(active.append(&index.path, group)?, group.len());
    }
    // One write for the records and one for the header, not one per key.
    assert_eq!(WRITES.replace(0), 2 * 4);
    assert_eq!(active.header.occupied_slot_count, 4096);
    let mut restored = Builder::restore(&index.path)?.unwrap();
    assert!(restored.heads.encoded().eq(active.heads.encoded()));
    let more = [entry("4096", 4096), entry("0000", 4097), entry("0000", 4098)];
    assert_eq!(restored.append(&index.path, &more)?, more.len());
    let checked = Builder::restore(&index.path)?.unwrap();
    assert_eq!(checked.header.occupied_slot_count, 4097);
    assert_eq!(checked.header.item_count, 4099);
    Ok(())
}

#[tokio::test]
async fn shared_key_group_writes_the_same_index_records_as_copied_entries() -> Result<(), StoreError> {
    use super::builder::WRITES;

    let root = TempDir::new().unwrap();
    let grouped = fixture(&root, 512, 1024);
    let copied_root = TempDir::new().unwrap();
    let copied = fixture(&copied_root, 512, 1024);
    let mut keys = LocalKeyText::new();
    let messages: Vec<_> = (0..8)
        .map(|i| {
            let keys_span = keys.push(&format!("key-{i} shared"));
            let uniq_span = keys.push(&format!("uniq-{i}"));
            LocalIndexMessage {
                unit: LocalCqUnit {
                    queue_offset: i,
                    commit_log_offset: i * 8,
                    size: 8,
                    tags_code: 0,
                },
                store_timestamp: (i + 1) * 1000,
                keys: Some(keys_span),
                uniq_key: Some(uniq_span),
            }
        })
        .collect::<Vec<_>>();
    let mut entries = Vec::new();
    let mut offset = 0u64;
    for i in 0..8 {
        entries.push(TieredIndexEntry {
            topic: "Topic".into(),
            key: format!("key-{i}"),
            queue_id: 0,
            queue_offset: i,
            commit_log_offset: offset,
            message_size: 8,
            store_timestamp: (i + 1) * 1000,
        });
        entries.push(TieredIndexEntry {
            topic: "Topic".into(),
            key: "shared".into(),
            queue_id: 0,
            queue_offset: i,
            commit_log_offset: offset,
            message_size: 8,
            store_timestamp: (i + 1) * 1000,
        });
        entries.push(TieredIndexEntry {
            topic: "Topic".into(),
            key: format!("uniq-{i}"),
            queue_id: 0,
            queue_offset: i,
            commit_log_offset: offset,
            message_size: 8,
            store_timestamp: (i + 1) * 1000,
        });
        offset += 8;
    }
    let group = IndexGroup::new("Topic", 0, 0, &messages, &keys);
    let records = group.prepare();
    let mut cursor = 0;
    WRITES.set(0);
    grouped.append_group(&group, &records, &mut cursor).await?;
    assert_eq!((cursor, WRITES.replace(0)), (entries.len(), 2));
    WRITES.set(0);
    copied.append(&entries, &mut 0).await?;
    assert_eq!(WRITES.replace(0), 2);
    assert_eq!(
        std::fs::read(&grouped.path).unwrap(),
        std::fs::read(&copied.path).unwrap()
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn many_distinct_keys_stay_byte_compatible_and_allow_concurrent_lookups() -> Result<(), StoreError> {
    let root = TempDir::new().unwrap();
    let grouped = Arc::new(fixture(&root, 8192, 8192));
    let copied_root = TempDir::new().unwrap();
    let copied = fixture(&copied_root, 8192, 8192);
    let keys_text = (0..4096).map(|i| format!("{i:04}")).collect::<Vec<_>>().join(" ");
    let mut shared = LocalKeyText::new();
    let key_span = shared.push(&keys_text);
    let uniq_span = shared.push("uniq-0");
    let messages = [LocalIndexMessage {
        unit: LocalCqUnit {
            queue_offset: 0,
            commit_log_offset: 0,
            size: 8,
            tags_code: 0,
        },
        store_timestamp: 1000,
        keys: Some(key_span),
        uniq_key: Some(uniq_span),
    }];
    let entries: Vec<_> = collect_index_keys(Some(&keys_text), Some("uniq-0"), None)
        .into_iter()
        .map(|key| TieredIndexEntry {
            topic: "Topic".into(),
            key,
            queue_id: 0,
            queue_offset: 0,
            commit_log_offset: 0,
            message_size: 8,
            store_timestamp: 1000,
        })
        .collect();
    let group = IndexGroup::new("Topic", 0, 0, &messages, &shared);
    let prepared = group.prepare();
    assert_eq!(prepared.len(), entries.len());
    assert!(prepared
        .iter()
        .zip(&entries)
        .all(|(record, entry)| record.key == entry.key));
    copied.append(&entries, &mut 0).await?;
    let lookup = {
        let grouped = grouped.clone();
        tokio::spawn(async move { grouped.query("Topic", "4095", 1, 0, i64::MAX).await })
    };
    let mut cursor = 0;
    grouped
        .append_group(&group, &prepared, &mut cursor)
        .await
        .expect("a multi-key group stages while lookups wait");
    assert_eq!(cursor, entries.len());
    lookup.await.unwrap()?;
    assert_eq!(
        std::fs::read(&grouped.path).unwrap(),
        std::fs::read(&copied.path).unwrap()
    );
    assert_eq!(
        grouped.query("Topic", "4095", 1, 0, i64::MAX).await?,
        entries.iter().filter(|e| e.key == "4095").cloned().collect::<Vec<_>>()
    );
    assert_eq!(
        grouped.query("Topic", "uniq-0", 1, 0, i64::MAX).await?,
        entries
            .iter()
            .filter(|e| e.key == "uniq-0")
            .cloned()
            .collect::<Vec<_>>()
    );
    Ok(())
}

#[tokio::test]
async fn partially_staged_group_retries_from_its_cursor() -> Result<(), StoreError> {
    let root = TempDir::new().unwrap();
    // Every file holds two records, so the group spans several limited stages.
    let index = fixture(&root, 8192, 2);
    let keys_text = "0000 0001 0002 0003";
    let mut shared = LocalKeyText::new();
    let messages: Vec<_> = (0..4)
        .map(|i| LocalIndexMessage {
            unit: LocalCqUnit {
                queue_offset: i,
                commit_log_offset: i * 8,
                size: 8,
                tags_code: 0,
            },
            store_timestamp: 1000 + i,
            keys: Some(shared.push(keys_text)),
            uniq_key: Some(shared.push(&format!("uniq-{i}"))),
        })
        .collect();
    let group = IndexGroup::new("Topic", 0, 0, &messages, &shared);
    let prepared = group.prepare();
    let total = prepared.len();
    let mut cursor = 0;
    let error = index
        .append_group(&group, &prepared, &mut cursor)
        .await
        .expect_err("the first staging stops at the sealed-file limit");
    assert_eq!(error.descriptor(), &rocketmq_error::STORAGE_UNAVAILABLE);
    assert!(cursor > 0 && cursor < total);
    for _ in 0..8 {
        index.seal_due(|| true).await.expect("sealing waiting files succeeds");
        match index.append_group(&group, &prepared, &mut cursor).await {
            Ok(()) => break,
            Err(error) => assert_eq!(error.descriptor(), &rocketmq_error::STORAGE_UNAVAILABLE),
        }
    }
    assert_eq!(cursor, total);
    index.seal_due(|| true).await.expect("the final waiting files seal");
    let expected = prepared;
    for key in ["0000", "0003", "uniq-0", "uniq-3"] {
        let entries = index.query("Topic", key, 16, 0, i64::MAX).await?;
        let wanted = expected.iter().filter(|record| record.key == key).count();
        assert_eq!(entries.len(), wanted, "{key}");
    }
    Ok(())
}

#[test]
fn rejected_group_does_not_publish_slot_state() -> Result<(), StoreError> {
    let root = TempDir::new().unwrap();
    let index = fixture(&root, 128, 16);
    let mut active = Builder::new(&index.config, 1000);
    active.append(&index.path, &[entry("A", 0)])?;
    let before = std::fs::read(&index.path).unwrap();
    let heads: Vec<_> = active.heads.encoded().collect();
    let invalid = entry(&"k".repeat(usize::from(u16::MAX) + 1), 3);
    let group = [entry("B", 1), entry("A", 2), entry("A", 2), invalid];
    assert!(active.append(&index.path, &group).is_err());
    assert_eq!(std::fs::read(&index.path).unwrap(), before);
    assert!(active.heads.encoded().eq(heads));
    assert_eq!(active.append(&index.path, &[entry("B", 1)])?, 1);
    assert_eq!(Builder::restore(&index.path)?.unwrap().header.occupied_slot_count, 2);
    Ok(())
}

/// The object layout must not depend on when the slot table was written.
#[tokio::test]
async fn waiting_file_is_completed_after_a_crash_and_matches_the_old_layout() -> Result<(), StoreError> {
    let root = tempfile::tempdir().unwrap();
    let index = fixture(&root, 8192, 3);
    let items = [entry("A", 0), entry("B", 1), entry("A", 2)];
    let mut keys = LocalKeyText::new();
    let messages: Vec<_> = items
        .iter()
        .enumerate()
        .map(|(i, item)| LocalIndexMessage {
            unit: LocalCqUnit {
                queue_offset: i as i64,
                commit_log_offset: item.commit_log_offset as i64,
                size: item.message_size as i32,
                tags_code: 0,
            },
            store_timestamp: item.store_timestamp,
            keys: Some(keys.push(&item.key)),
            uniq_key: None,
        })
        .collect();
    let group = IndexGroup::new("Topic", 0, 0, &messages, &keys);
    let records = group.prepare();
    let mut cursor = 0;
    index.append_group(&group, &records, &mut cursor).await?;
    assert_eq!(cursor, items.len());
    let local = index.path.with_file_name(format!("{SEALED_PREFIX}{:020}", 1));
    assert!(local.exists(), "a group that exactly fills the file rotates now");
    let base = item_base_position(8192);
    let table = |bytes: &[u8]| bytes[HEADER_SIZE..base].iter().any(|byte| *byte != 0);
    assert!(!table(&std::fs::read(&local).unwrap()), "the crash left no slot table");
    drop(index);

    let restored = fixture(&root, 8192, 3);
    restored.metadata.load().await?;
    restored.restore().await?;
    assert_eq!(
        restored.query("Topic", "A", 8, 0, i64::MAX).await?,
        [items[0].clone(), items[2].clone()]
    );
    let obstacle = root.path().join("index");
    std::fs::write(&obstacle, b"x").unwrap();
    assert!(restored.seal_due(|| true).await.is_err());
    // Only the upload failed. The file is complete and no longer needs memory.
    assert!(table(&std::fs::read(&local).unwrap()));
    assert!(restored.active.lock().await.sealed[0].heads().is_none());
    assert_eq!(restored.query("Topic", "B", 8, 0, i64::MAX).await?, [items[1].clone()]);
    std::fs::remove_file(&obstacle).unwrap();
    restored.seal_due(|| true).await?;

    let legacy = IndexFileSegment::with_limits("legacy".into(), PosixProvider::new(root.path().into()), 8192, 3);
    for item in &items {
        legacy.append_entry(item).await?;
    }
    let object = restored.metadata.index_objects().pop().unwrap();
    let published = std::fs::read(root.path().join(object.path)).unwrap();
    assert!(published == std::fs::read(root.path().join("legacy/1000")).unwrap());
    Ok(())
}

#[tokio::test]
async fn collision_chain_returns_oldest_key_beyond_512() -> Result<(), StoreError> {
    let legacy = IndexFileSegment::with_limits("index".into(), MemoryProvider::default(), 1, 1024);
    legacy.append_entry(&entry("oldest", 0)).await?;
    let mut entries = vec![entry("oldest", 0)];
    // All records collide modulo two, only one of the two slots is occupied.
    for offset in 1..=520 {
        let other = entry("oldestAA", offset);
        legacy.append_entry(&other).await?;
        entries.push(other);
    }
    assert_eq!(
        legacy.query_entries("Topic", "oldest", 1, 0, i64::MAX).await?,
        [entry("oldest", 0)]
    );
    let root = tempfile::tempdir().unwrap();
    let index = fixture(&root, 2, 522);
    index.append(&entries, &mut 0).await?;
    assert_eq!(
        index.query("Topic", "oldest", 1, 0, i64::MAX).await?,
        [entries[0].clone()]
    );
    assert_eq!(index.provider.io_snapshot().write_operations, 0);
    publish(&index, &[entry("oldestAA", 521)]).await?;
    assert!(!index.path.exists());
    assert_eq!(
        index.query("Topic", "oldest", 1, 0, i64::MAX).await?,
        [entries[0].clone()]
    );
    assert_eq!(index.provider.io_snapshot().write_operations, 1);
    Ok(())
}

#[tokio::test]
async fn differential_across_active_and_sealed_files() -> Result<(), StoreError> {
    let root = tempfile::tempdir().unwrap();
    let index = fixture(&root, 32, 8);
    let legacy = IndexFileSegment::with_limits("legacy".into(), MemoryProvider::default(), 32, 8);
    let keys = ["apple", "🍎", "Aa", "BB", "missing"];
    let entries: Vec<_> = (0..22).map(|n| entry(keys[n as usize % 4], n)).collect();
    for item in &entries {
        legacy.append_entry(item).await?;
    }
    for group in entries.chunks(5) {
        publish(&index, group).await?;
    }
    let io = index.provider.io_snapshot();
    assert_eq!((io.read_operations, io.write_operations), (0, 2));
    assert_eq!(index.metadata.index_objects().len(), 2);
    assert!(index.path.exists());
    let restored = fixture(&root, 32, 8);
    restored.metadata.load().await?;
    restored.restore().await?;
    for key in keys {
        for (begin, end) in [
            (0, i64::MAX),
            (1000, 1000),
            (5001, 16000),
            (13000, 20000),
            (21000, 22000),
            (30000, 40000),
        ] {
            for limit in [1, 2, 4, 32] {
                let expected = legacy.query_entries("Topic", key, limit, begin, end).await?;
                let result = restored.query("Topic", key, limit, begin, end).await?;
                assert_eq!(result, expected, "{key} {limit} {begin} {end}");
            }
        }
    }
    Ok(())
}

#[tokio::test]
async fn exact_ranges_skip_non_overlapping_objects_and_never_read_whole_files() -> Result<(), StoreError> {
    let root = tempfile::tempdir().unwrap();
    let index = fixture(&root, 4096, 2);
    let entries = [("x", 0), ("y", 1), ("x", 2), ("y", 3), ("z", 4)].map(|(key, offset)| entry(key, offset));
    publish(&index, &entries).await?;
    assert_eq!(index.query("Topic", "z", 10, 5000, 5100).await?, [entry("z", 4)]);
    assert_eq!(index.provider.io_snapshot().read_operations, 0);
    assert_eq!(index.query("Topic", "x", 10, 1000, 1000).await?, [entry("x", 0)]);
    let io = index.provider.io_snapshot();
    assert_eq!(io.read_operations, 4);
    assert_eq!(io.bytes_read, 40 + 8 + 48 + 6);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn elapsed_time_and_slot_occupancy_seal_independent_of_count() -> Result<(), StoreError> {
    let root = tempfile::tempdir().unwrap();
    let index = fixture(&root, 8, 100);
    index.append(&[entry("key", 0)], &mut 0).await?;
    tokio::time::advance(Duration::from_secs(3599)).await;
    index.seal_due(|| true).await?;
    assert!(index.path.exists());
    tokio::time::advance(Duration::from_secs(1)).await;
    index.seal_due(|| true).await?;
    assert!(!index.path.exists());
    let by_slot = fixture(&root, 1, 100);
    by_slot.metadata.load().await?;
    let mut entries = vec![entry("key", 1), entry("key", 2), entry("key", 3)];
    for e in &mut entries {
        e.store_timestamp = 1000;
    }
    publish(&by_slot, &entries).await?;
    assert_eq!(by_slot.count().await, 4);
    entries.insert(0, entry("key", 0));
    assert_eq!(by_slot.query("Topic", "key", 10, 1000, 1000).await?, entries);
    assert_eq!(by_slot.provider.io_snapshot().write_operations, 3);
    assert_eq!(
        by_slot.metadata.index_objects()[0].path,
        "index/00000000000000001000-00000000000000001000"
    );
    Ok(())
}

#[tokio::test]
async fn reopen_before_upload_and_after_upload_before_checkpoint() -> Result<(), StoreError> {
    for uploaded in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let index = fixture(&root, 16, 2);
        let items = [entry("A", 0), entry("A", 1)];
        index.append(&items[..1], &mut 0).await?;
        let obstacle = root.path().join("config/tieredStoreMetadata.json.tmp");
        if uploaded {
            std::fs::create_dir(&obstacle).unwrap();
            assert!(publish(&index, &items[1..]).await.is_err());
            assert_eq!(index.provider.io_snapshot().write_operations, 1);
            assert!(!root.path().join("config/tieredStoreMetadata.json").exists());
            assert_eq!(index.query("Topic", "A", 8, 0, i64::MAX).await?, items);
            std::fs::remove_dir(&obstacle).unwrap();
        }
        assert_eq!(index.path.exists(), !uploaded);
        assert_eq!(waiting(&root), usize::from(uploaded));
        drop(index);
        let restored = fixture(&root, 16, 2);
        restored.metadata.load().await?;
        restored.restore().await?;
        if uploaded {
            restored.seal_due(|| true).await?;
        } else {
            publish(&restored, &items[1..]).await?;
        }
        assert_eq!(restored.count().await, 1);
        assert!(!restored.path.exists());
        assert_eq!(waiting(&root), 0);
        let reopened = fixture(&root, 16, 2);
        reopened.metadata.load().await?;
        reopened.restore().await?;
        assert_eq!(reopened.metadata.index_objects().len(), 1);
        assert_eq!(reopened.query("Topic", "A", 8, 0, i64::MAX).await?, items);
    }
    Ok(())
}

#[tokio::test]
async fn crash_after_durable_catalog_does_not_publish_the_same_object_twice() -> Result<(), StoreError> {
    let root = tempfile::tempdir().unwrap();
    let index = fixture(&root, 32, 2);
    let items = [entry("A", 0), entry("A", 1)];
    publish(&index, &items).await?;
    let object = index.metadata.index_objects().pop().unwrap();
    // Model death between the durable metadata rename and local unlink.
    // Earlier versions uploaded the active file itself.
    for name in ["UNSEALED", "SEALED-00000000000000000001"] {
        let leftover = index.path.with_file_name(name);
        std::fs::copy(root.path().join(&object.path), &leftover).unwrap();
        let restored = fixture(&root, 32, 2);
        restored.metadata.load().await?;
        restored.restore().await?;
        restored.seal_due(|| true).await?;
        assert_eq!(restored.count().await, 1);
        assert!(!leftover.exists());
        assert_eq!(restored.provider.io_snapshot().write_operations, 0);
        assert_eq!(restored.query("Topic", "A", 8, 0, i64::MAX).await?, items);
    }
    Ok(())
}

#[tokio::test]
async fn out_of_order_queues_only_publish_when_the_file_is_full() -> Result<(), StoreError> {
    let root = tempfile::tempdir().unwrap();
    let index = fixture(&root, 32, 4);
    let mut batch = [entry("key", 9), entry("key", 1), entry("key", 4), entry("key", 2)];
    for (id, record) in batch.iter_mut().enumerate() {
        record.queue_id = id as i32;
    }
    for item in &batch[..3] {
        index.append(std::slice::from_ref(item), &mut 0).await?;
    }
    assert_eq!(index.provider.io_snapshot().write_operations, 0);
    assert_eq!(index.query("Topic", "key", 8, 2000, 2000).await?, [batch[1].clone()]);
    drop(index);
    let restored = fixture(&root, 32, 4);
    restored.restore().await?;
    publish(&restored, &batch[3..]).await?;
    assert_eq!(restored.provider.io_snapshot().write_operations, 1);
    assert_eq!(restored.metadata.index_objects()[0].begin_timestamp, 2000);
    assert_eq!(restored.metadata.index_objects()[0].end_timestamp, 10000);
    assert_eq!(restored.query("Topic", "key", 8, 2000, 2000).await?, [batch[1].clone()]);
    batch.sort_by_key(|e| e.store_timestamp);
    assert_eq!(restored.query("Topic", "key", 8, 0, 10000).await?, batch);
    Ok(())
}

#[tokio::test]
async fn failed_publications_keep_appends_and_queries_running_up_to_a_bound() -> Result<(), StoreError> {
    let root = tempfile::tempdir().unwrap();
    let index = fixture(&root, 32, 2);
    // A plain file instead of the object directory rejects every upload.
    let obstacle = root.path().join("index");
    std::fs::write(&obstacle, b"x").unwrap();
    let entries: Vec<_> = (0..14).map(|n| entry(["A", "B", "C"][n as usize % 3], n)).collect();
    let mut staged = 0;
    let error = index.append(&entries, &mut staged).await.unwrap_err();
    assert_eq!(error.descriptor(), &rocketmq_error::STORAGE_UNAVAILABLE);
    // Four waiting files plus a full active file. The rest has to wait.
    assert_eq!((staged, waiting(&root)), (10, MAX_SEALED_FILES));
    assert!(index.seal_due(|| true).await.is_err());
    assert_eq!((index.count().await, waiting(&root)), (5, MAX_SEALED_FILES));

    let expected =
        |key: &str, count: usize| -> Vec<_> { entries[..count].iter().filter(|e| e.key == key).cloned().collect() };
    for key in ["A", "B", "C"] {
        assert_eq!(index.query("Topic", key, 8, 0, i64::MAX).await?, expected(key, 10));
    }
    drop(index);
    let restored = fixture(&root, 32, 2);
    restored.metadata.load().await?;
    restored.restore().await?;
    assert_eq!(restored.query("Topic", "A", 8, 0, i64::MAX).await?, expected("A", 10));

    std::fs::remove_file(&obstacle).unwrap();
    while staged < entries.len() {
        restored.seal_due(|| true).await?;
        let _ = restored.append(&entries, &mut staged).await;
    }
    restored.seal_due(|| true).await?;
    assert_eq!((restored.metadata.index_objects().len(), waiting(&root)), (7, 0));
    let bounds: Vec<_> = restored
        .metadata
        .index_objects()
        .iter()
        .map(|o| o.begin_timestamp)
        .collect();
    assert!(bounds.is_sorted(), "files are published in order");
    for key in ["A", "B", "C"] {
        assert_eq!(restored.query("Topic", key, 8, 0, i64::MAX).await?, expected(key, 14));
    }
    Ok(())
}

#[tokio::test]
async fn publication_stops_between_chunks_when_the_term_ends() -> Result<(), StoreError> {
    use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};

    let root = tempfile::tempdir().unwrap();
    // The slot table alone needs two chunks.
    let index = fixture(&root, 1_100_000, 2);
    let items = [entry("A", 0), entry("A", 1)];
    index.append(&items, &mut 0).await?;
    let local = index.path.with_file_name(format!("{SEALED_PREFIX}{:020}", 1));
    assert_eq!(std::fs::metadata(&local).unwrap().len() / sealed::UPLOAD_BYTES, 1);
    let checks = AtomicUsize::new(0);
    index.seal_due(|| checks.fetch_add(1, SeqCst) == 0).await?;
    assert_eq!(
        (checks.into_inner(), index.provider.io_snapshot().write_operations),
        (2, 1)
    );
    assert!(index.metadata.index_objects().is_empty() && local.exists());
    assert_eq!(index.query("Topic", "A", 8, 0, i64::MAX).await?, items);

    let content = std::fs::read(&local).unwrap();
    index.seal_due(|| true).await?;
    let object = index.metadata.index_objects().pop().unwrap();
    assert!(std::fs::read(root.path().join(object.path)).unwrap() == content);
    assert!(!local.exists());
    assert_eq!(index.query("Topic", "A", 8, 0, i64::MAX).await?, items);
    Ok(())
}
