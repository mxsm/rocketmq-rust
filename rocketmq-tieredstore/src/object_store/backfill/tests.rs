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
use crate::dispatcher::local_source::LocalCqUnit;
use crate::object_store::backend::{MemoryObjectBackend, RequestContext};
use crate::object_store::mirror::{ObjectMirror, ObjectStorageConfig, TopicBinding};
use crate::object_store::upload::ChunkConfig;
use bytes::Bytes;
use rocketmq_store_api::StoreError;
use std::time::Duration;
use tokio::time::Instant;

struct Source(i64, i64);

impl LocalQueueSource for Source {
    fn queue_range(&self, _: &str, _: i32) -> Option<LocalQueueRange> {
        Some(LocalQueueRange {
            min_offset: self.0,
            max_offset: self.1,
        })
    }
    fn read_units(&self, _: &str, _: i32, from: i64, count: usize) -> Result<Vec<LocalCqUnit>, StoreError> {
        Ok((from.max(self.0)..self.1)
            .take(count.min(5))
            .map(|n| LocalCqUnit {
                queue_offset: n,
                commit_log_offset: 7_000_000 + n * 4096,
                size: 128,
                tags_code: 112785,
            })
            .collect())
    }
    fn read_message(&self, unit: &LocalCqUnit) -> Result<Option<LocalMessage>, StoreError> {
        let mut frame = include_bytes!("../../../tests/fixtures/java_v1/data/local.bin")[..128].to_vec();
        frame[12..16].copy_from_slice(&0_i32.to_be_bytes());
        frame[20..28].copy_from_slice(&unit.queue_offset.to_be_bytes());
        frame[28..36].copy_from_slice(&unit.commit_log_offset.to_be_bytes());
        Ok(Some(LocalMessage {
            unit: *unit,
            bytes: Bytes::from(frame),
            store_timestamp: 1_700_000_000_000,
            keys: None,
            uniq_key: None,
        }))
    }
    fn offset_by_time(&self, _: &str, _: i32, ts: i64) -> i64 {
        ts / 1000
    }
    // Only the first thousand queue entries are physically confirmed.
    fn upload_limit(&self) -> i64 {
        7_000_000 + 1000 * 4096
    }
}

fn config(epoch: u64, backfill: Backfill) -> ObjectStorageConfig {
    ObjectStorageConfig {
        cleanup: Default::default(),
        s3: None,
        topics: BTreeMap::from([("Orders".to_owned(), TopicBinding { topic_id: 9, queues: 1 })]),
        writer_epoch: epoch,
        source_epoch: 1,
        policy_epoch: epoch,
        data_scope: DataScope::AllMessages,
        rules: Default::default(),
        backfill,
    }
}
fn at(n: u64) -> Backfill {
    Backfill::FromOffset {
        offsets: BTreeMap::from([("Orders".to_owned(), BTreeMap::from([(0, n)]))]),
    }
}
fn ctx(epoch: u64) -> RequestContext {
    RequestContext::new(Instant::now() + Duration::from_secs(60), 1, epoch)
}

#[test]
fn from_offset_accepts_decimal_queue_keys_and_rejects_aliases() {
    let encoded = serde_json::to_string(&at(101)).unwrap();
    assert_eq!(serde_json::from_str::<Backfill>(&encoded).unwrap(), at(101));
    for invalid in ["-1", "01", "+1", "2147483648", "queue"] {
        let value = serde_json::json!({
            "mode": "FROM_OFFSET",
            "offsets": { "Orders": { "1": 101, (invalid): 102 } }
        });
        assert!(serde_json::from_value::<Backfill>(value).is_err());
    }
}

#[test]
fn targets_and_coverage_distinguish_recent_from_complete() {
    let source = Source(4, 12);
    let range = source.queue_range("Orders", 0).unwrap();
    for (mode, start, complete) in [
        (Backfill::None, 12, false),
        (Backfill::JavaRecent, 6, false),
        (Backfill::LocalRetained, 4, true),
        (Backfill::FromTimestamp { timestamp_ms: 8000 }, 8, true),
        (at(1), 1, true),
    ] {
        let t = mode.plan(&source, "Orders", 0, range, 126_000).unwrap();
        assert_eq!((t.requested, t.can_complete), (start, complete));
    }
    assert!(at(13).plan(&source, "Orders", 0, range, 0).is_err());
    assert!(at(1).plan(&source, "Other", 0, range, 0).is_err());
}

#[test]
fn history_cannot_consume_the_live_reservation() {
    let mut budget = ByteBudget::default();
    budget.replenish(1000);
    assert!(!budget.history(301));
    assert!(budget.history(300));
    assert!(budget.live(700));
    assert!(!budget.live(1));
}

#[tokio::test]
async fn lost_local_history_is_a_gap_even_after_restart() {
    let backend = MemoryObjectBackend::default();
    let source = Source(4, 6);
    for epoch in 1..=2 {
        let mut mirror = ObjectMirror::new(
            backend.clone(),
            "east",
            "a",
            config(epoch, at(0)),
            ChunkConfig {
                target_size: 1,
                ..Default::default()
            },
        )
        .unwrap();
        mirror.pump(&ctx(epoch), &source, 0, 0).await.unwrap();
        let report = mirror.status().coverage(&source);
        assert_eq!(report.status(), "ALL_MESSAGES_PARTIAL");
        assert_eq!(report.queues[0].gap, Some(0..4));
        assert_eq!(report.queues[0].published, 4..6);
    }
}

#[tokio::test]
async fn live_tail_and_reverse_history_meet_once_and_resume_after_restart() {
    let backend = MemoryObjectBackend::default();
    let chunk = ChunkConfig {
        // Exactly the live tail, which ends the copy turn.
        target_size: 3 * 128,
        ..Default::default()
    };
    let mut live = ObjectMirror::new(backend.clone(), "east", "a", config(1, Backfill::None), chunk).unwrap();
    live.pump(&ctx(1), &Source(0, 300), 0, 0).await.unwrap();
    assert_eq!(live.status().coverage(&Source(0, 300)).status(), "ALL_MESSAGES_PARTIAL");
    let mut widened = ObjectMirror::new(backend.clone(), "east", "a", config(2, at(0)), chunk).unwrap();
    let source = Source(0, 303);
    widened.pump(&ctx(2), &source, 0, 0).await.unwrap();
    let report = widened.status().coverage(&source);
    assert_eq!(report.queues[0].published, 44..303);
    assert_eq!(widened.status().protected_offset(&source, "Orders", 0), Some(7_000_000));
    drop(widened);
    let mut restored = ObjectMirror::new(backend, "east", "a", config(3, at(0)), chunk).unwrap();
    restored.pump(&ctx(3), &source, 0, 0).await.unwrap();
    let status = restored.status();
    assert_eq!(status.coverage(&source).status(), "ALL_MESSAGES_PARTIAL");
    status.observe_inventory([("Orders", 0), ("Orders", 1), ("Unbound", 0)].into_iter());
    let missing = status.coverage(&source);
    assert_eq!(missing.missing, 2);
    assert_eq!(missing.status(), "ALL_MESSAGES_PARTIAL");
    status.observe_inventory([("Orders", 0)].into_iter());
    let report = status.coverage(&source);
    assert_eq!(report.status(), "ALL_MESSAGES_COMPLETE");
    assert_eq!(report.queues[0].published, 0..303);
    assert_eq!(restored.status().protected_offset(&source, "Orders", 0), None);
}

#[tokio::test]
async fn first_activation_freezes_the_durable_tail_and_pins_history() {
    let source = Source(0, 1003);
    let mut mirror = ObjectMirror::new(
        MemoryObjectBackend::default(),
        "east",
        "a",
        config(1, Backfill::LocalRetained),
        ChunkConfig {
            // One window of history fills a chunk.
            target_size: 256 * 128,
            ..Default::default()
        },
    )
    .unwrap();
    mirror.pump(&ctx(1), &source, 0, 0).await.unwrap();
    let status = mirror.status();
    status.observe_inventory([("Orders", 0)].into_iter());
    let progress = status.progress("Orders", 0).unwrap();
    assert_eq!(progress.target.unwrap().barrier, 1000);
    assert_eq!((progress.first, progress.next), (744, 1000));
    assert_eq!(progress.source_end, 7_000_000 + 999 * 4096 + 128);
    assert_eq!(status.protected_offset(&source, "Orders", 0), Some(7_000_000));
    for _ in 0..3 {
        mirror.pump(&ctx(1), &source, 0, 0).await.unwrap();
    }
    assert_eq!(status.coverage(&source).queues[0].published, 0..1000);
    assert_eq!(status.coverage(&source).status(), "ALL_MESSAGES_PARTIAL");
    assert_eq!(
        status.protected_offset(&source, "Orders", 0),
        Some(7_000_000 + 1000 * 4096)
    );
}

#[test]
fn busy_lanes_rotate_and_oversized_records_accrue_separate_credit() {
    let mut budget = ByteBudget::default();
    for (round, expected) in [[0, 1, 2], [1, 2, 0], [2, 0, 1], [0, 1, 2]].into_iter().enumerate() {
        for (slot, lane) in expected.into_iter().enumerate() {
            assert_eq!(budget.lane(slot, 3, 1000).unwrap(), lane);
            assert_eq!(budget.live(700), slot == 0);
        }
        assert_eq!(budget.history(1100), round == 3);
    }
    assert_eq!(budget.lane(0, 0, 1000), Err(MirrorError::InvalidConfiguration));
}

#[tokio::test]
async fn unsafe_scope_transition_does_not_acquire_the_previous_writers_queue() {
    use crate::object_store::policy::ScopeAction;

    let backend = MemoryObjectBackend::default();
    let source = Source(0, 4);
    let mut cfg = config(1, Backfill::LocalRetained);
    cfg.data_scope = DataScope::RuleBased;
    cfg.rules.insert("Orders".to_owned(), ScopeAction::ArchiveOnly);
    let mut first = ObjectMirror::new(backend.clone(), "east", "a", cfg, ChunkConfig::default()).unwrap();
    first.pump(&ctx(1), &source, 0, 0).await.unwrap();
    assert!(!first.status().permits_read("Orders"));

    let mut second = ObjectMirror::new(
        backend,
        "east",
        "a",
        config(2, Backfill::LocalRetained),
        ChunkConfig::default(),
    )
    .unwrap();
    assert_eq!(
        second.pump(&ctx(2), &source, 0, 1).await,
        Err(MirrorError::PolicyMismatch)
    );
    first.discard_buffers();
    first.pump(&ctx(1), &source, 0, 2).await.unwrap();
    assert_eq!(first.status().progress("Orders", 0).unwrap().next, 4);
}
