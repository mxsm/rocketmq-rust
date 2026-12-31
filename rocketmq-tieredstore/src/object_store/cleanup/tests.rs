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
use crate::object_store::backend::{Fault, MemoryObjectBackend, Operation};
use crate::object_store::fencing::WriterId;
use crate::object_store::metadata::TieredRemoteMetadataStore;
use crate::object_store::upload::{ChunkConfig, ChunkUploader};
use crate::object_store::{ObjectRef, Profile};

type Store = ObjectMetadataStore<MemoryObjectBackend>;
type Session = WriterSession<MemoryObjectBackend>;

fn ctx(epoch: u64) -> RequestContext {
    RequestContext::new(Instant::now() + Duration::from_secs(60), 1, epoch)
}

fn seed(topic: u64) -> QueueCheckpointV1 {
    QueueCheckpointV1 {
        queue: QueueId::new("east", "broker", topic, 2).unwrap(),
        profile: Profile::default(),
        coverage: None,
        policy_epoch: 1,
        policy_sha256: Digest::of(b"default"),
        writer_id: Digest::of(b"unassigned"),
        writer_epoch: 0,
        source_epoch: 1,
        previous: None,
        min_queue_offset: 0,
        visible_queue_offset: 0,
        source_commit_log_offset: 0,
        manifests: Vec::new(),
        index_generation: None,
        index_visible_queue_offset: 0,
        created_at_ms: 100,
    }
}

fn frame(n: u64) -> Vec<u8> {
    let mut local = include_bytes!("../../../tests/fixtures/java_v1/data/local.bin")[..128].to_vec();
    local[20..28].copy_from_slice(&n.to_be_bytes());
    local[28..36].copy_from_slice(&(7_000_000 + n * 4096).to_be_bytes());
    local
}

async fn setup(count: u64) -> (Store, Session) {
    let store = Store::new(MemoryObjectBackend::default()).unwrap();
    let session = Session::acquire(&store, &ctx(1), WriterId::fresh(), &seed(9))
        .await
        .unwrap();
    let config = ChunkConfig {
        target_size: 128,
        ..ChunkConfig::default()
    };
    let mut uploader = ChunkUploader::open(&ctx(1), session, "Orders", config).await.unwrap();
    for n in 0..count {
        uploader.append(&ctx(1), &frame(n), 77).await.unwrap();
    }
    (store, uploader.into_session())
}

async fn wait_grace() {
    tokio::time::advance(MAX_READER_LIFETIME + Duration::from_secs(1)).await;
}

fn gc() -> GcConfig {
    GcConfig {
        dry_run: false,
        grace_ms: MAX_READER_LIFETIME.as_millis() as u64,
        ..GcConfig::default()
    }
}

async fn orphan(store: &Store, n: u64) -> String {
    let bytes = Bytes::from_static(b"unused");
    let key = ObjectRef::new(ObjectKind::CommitLog, n, n + 6, &bytes)
        .unwrap()
        .key(seed(9).queue, 1);
    store.backend().put_if_absent(&ctx(1), &key, bytes).await.unwrap();
    key
}

#[tokio::test(start_paused = true)]
async fn reader_before_tombstone_finishes_and_recreated_topic_cannot_see_old_data() {
    let (store, mut owner) = setup(2).await;
    let queue = seed(9).queue;
    let reader = store.acquire_reader(queue).await;
    let old = owner.publication().clone();
    let leaf = store.manifest_at(&ctx(1), &old, 0).await.unwrap().unwrap();
    let key = leaf.chunks[0].commit_log.key(queue, 1);
    let mut worker = CleanupWorker::default();
    assert_eq!(
        worker.expire_before(&ctx(1), &mut owner, 1).await.unwrap(),
        CleanupProgress::WaitingForReaders
    );
    let latest = store.load(&ctx(1), queue).await.unwrap().unwrap();
    assert!(latest.deletion().is_some());
    assert!(store.manifest_at(&ctx(1), &latest, 0).await.unwrap().is_none());
    assert!(store.manifest_at(&ctx(1), &latest, 1).await.unwrap().is_some());
    wait_grace().await;
    assert_eq!(
        worker.resume(&ctx(1), &mut owner).await.unwrap(),
        CleanupProgress::WaitingForReaders
    );
    let bytes = store.backend().get_range(&ctx(1), &key, 0..128).await.unwrap();
    leaf.chunks[0].commit_log.verify(&bytes).unwrap();
    drop(reader);
    assert_eq!(
        worker.resume(&ctx(1), &mut owner).await.unwrap(),
        CleanupProgress::Finished
    );
    assert_eq!(
        store.backend().head(&ctx(1), &key).await.unwrap_err().kind,
        Kind::NotFound
    );
    store.rebuild(&ctx(1), &[queue]).await.unwrap();
    let recreated = Session::acquire(&store, &ctx(1), WriterId::fresh(), &seed(10))
        .await
        .unwrap();
    assert_eq!(recreated.publication().checkpoint().visible_queue_offset, 0);
    assert!(store
        .manifest_at(&ctx(1), recreated.publication(), 0)
        .await
        .unwrap()
        .is_none());
}

#[tokio::test(start_paused = true)]
async fn partial_delete_crash_and_takeover_resume_at_verified_batch_boundaries() {
    let (store, mut owner) = setup(33).await;
    let queue = seed(9).queue;
    let mut worker = CleanupWorker::default();
    store.backend().inject(Operation::CompareAndSwap, Fault::TimeoutBefore);
    assert!(worker.expire_before(&ctx(1), &mut owner, 21).await.is_err());
    let prior = store.load(&ctx(1), queue).await.unwrap().unwrap();
    assert!(prior.deletion().is_none());
    assert_eq!(prior.checkpoint().min_queue_offset, 0);
    store.rebuild(&ctx(1), &[queue]).await.unwrap();
    store.backend().inject(Operation::CompareAndSwap, Fault::TimeoutAfter);
    worker.expire_before(&ctx(1), &mut owner, 21).await.unwrap();
    let marker = owner.publication().deletion().unwrap();
    wait_grace().await;
    store
        .backend()
        .inject(Operation::DeleteBatch, Fault::FailDelete(vec![0, 2]));
    assert!(worker.resume(&ctx(1), &mut owner).await.is_err());
    store.rebuild(&ctx(1), &[queue]).await.unwrap();
    let restarted = Store::new(store.backend().clone()).unwrap();
    let mut successor = Session::acquire(&restarted, &ctx(2), WriterId::fresh(), &seed(9))
        .await
        .unwrap();
    assert_eq!(successor.publication().deletion(), Some(marker));
    assert_eq!(worker.resume(&ctx(1), &mut owner).await, Err(MetadataError::Fenced));
    // Even a reused worker must restart the grace period in a new term.
    assert_eq!(
        worker.resume(&ctx(2), &mut successor).await.unwrap(),
        CleanupProgress::WaitingForReaders
    );
    let mut worker = CleanupWorker::default();
    assert_eq!(
        worker.resume(&ctx(2), &mut successor).await.unwrap(),
        CleanupProgress::WaitingForReaders
    );
    wait_grace().await;
    restarted
        .backend()
        .inject(Operation::CompareAndSwap, Fault::TimeoutBefore);
    assert!(worker.resume(&ctx(2), &mut successor).await.is_err());
    assert_eq!(successor.publication().deletion(), Some(marker));
    assert_eq!(
        worker.resume(&ctx(2), &mut successor).await.unwrap(),
        CleanupProgress::More
    );
    assert_ne!(successor.publication().deletion(), Some(marker));
    restarted.backend().inject(Operation::DeleteBatch, Fault::TimeoutAfter);
    assert!(worker.resume(&ctx(2), &mut successor).await.is_err());
    assert_eq!(
        worker.resume(&ctx(2), &mut successor).await.unwrap(),
        CleanupProgress::Finished
    );
    let cp = restarted.rebuild(&ctx(2), &[queue]).await.unwrap();
    let current = cp.get(queue).unwrap();
    assert!(current.deletion().is_none());
    assert_eq!(
        (
            current.checkpoint().min_queue_offset,
            current.checkpoint().visible_queue_offset
        ),
        (21, 33)
    );
    assert_eq!(restarted.manifests(&ctx(2), current).await.unwrap().len(), 12);
}

#[tokio::test(start_paused = true)]
async fn sweep_is_dry_by_default_and_protects_all_retained_checkpoints() {
    let (store, mut owner) = setup(1).await;
    let pinned = owner.publication().digest();
    let queue = seed(9).queue;
    let pinned_key = format!("{}checkpoints/{pinned}", queue.prefix());
    for _ in 0..3 {
        let cp = owner.publication().successor();
        owner.publish(&ctx(1), &cp).await.unwrap();
    }
    let key = orphan(&store, 900).await;
    let mut worker = CleanupWorker::default();
    let mut config = GcConfig {
        grace_ms: gc().grace_ms,
        ..GcConfig::default()
    };
    let before = owner.publication().clone();
    assert!(config.dry_run);
    let first = worker.sweep(&ctx(1), &mut owner, &config, &[pinned]).await.unwrap();
    assert_eq!(first.eligible, 0);
    wait_grace().await;
    let dry = worker.sweep(&ctx(1), &mut owner, &config, &[pinned]).await.unwrap();
    assert!(dry.eligible > 0);
    assert_eq!(&before, owner.publication());
    store.backend().head(&ctx(1), &key).await.unwrap();
    config.dry_run = false;
    let report = worker.sweep(&ctx(1), &mut owner, &config, &[pinned]).await.unwrap();
    assert_eq!(report.eligible, 0);
    let late = orphan(&store, 1000).await;
    wait_grace().await;
    let result = worker.sweep(&ctx(1), &mut owner, &config, &[pinned]).await.unwrap();
    assert!(result.scheduled);
    assert_eq!(
        store.backend().head(&ctx(1), &key).await.unwrap_err().kind,
        Kind::NotFound
    );
    for protected in [
        late,
        pinned_key,
        queue.current_key(),
        format!("{}checkpoints/{}", queue.prefix(), before.digest()),
    ] {
        store.backend().head(&ctx(1), &protected).await.unwrap();
    }
    store.rebuild(&ctx(1), &[queue]).await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn sweep_stops_on_threshold_spikes_and_failed_inventory() {
    let (store, mut owner) = setup(0).await;
    let mut worker = CleanupWorker::default();
    let first = orphan(&store, 8).await;
    worker.sweep(&ctx(1), &mut owner, &gc(), &[]).await.unwrap();
    for n in 100..121 {
        orphan(&store, n).await;
    }
    wait_grace().await;
    store.backend().inject(Operation::ListPage, Fault::TimeoutBefore);
    assert!(worker.sweep(&ctx(1), &mut owner, &gc(), &[]).await.is_err());
    assert!(worker.sweep(&ctx(1), &mut owner, &gc(), &[]).await.unwrap().stopped);
    for config in [GcConfig { max_objects: 4, ..gc() }, GcConfig { max_bytes: 1, ..gc() }] {
        assert!(worker.sweep(&ctx(1), &mut owner, &config, &[]).await.unwrap().stopped);
        // The limits also hold for the first scan, which has no baseline.
        let mut fresh = CleanupWorker::default();
        let report = fresh.sweep(&ctx(1), &mut owner, &config, &[]).await.unwrap();
        assert!(report.stopped && report.candidates <= 5, "{report:?}");
    }
    store.backend().head(&ctx(1), &first).await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn active_uploads_are_pinned_and_stale_sessions_aborted_only_after_two_marks() {
    let (store, session) = setup(0).await;
    let config = ChunkConfig {
        target_size: 128,
        part_size: 64,
        index_enabled: false,
        ..ChunkConfig::default()
    };
    let mut uploader = ChunkUploader::open(&ctx(1), session, "Orders", config).await.unwrap();
    store.backend().inject(Operation::UploadPart, Fault::TimeoutAfter);
    assert!(uploader.append(&ctx(1), &frame(0), 77).await.is_err());
    let mut worker = CleanupWorker::default();
    assert!(
        worker
            .sweep(&ctx(1), uploader.session_mut(), &gc(), &[])
            .await
            .unwrap()
            .busy
    );
    let queue = seed(9).queue;
    let prefix = format!("{}uploads/", queue.prefix());
    let journal = store
        .backend()
        .list_page(&ctx(1), &prefix, None, 10)
        .await
        .unwrap()
        .keys
        .pop()
        .unwrap();
    let pending = read_journal(store.backend(), &ctx(1), &journal).await.unwrap().unwrap();
    let mut owner = uploader.into_session();
    assert_eq!(
        worker.sweep(&ctx(1), &mut owner, &gc(), &[]).await.unwrap().candidates,
        0
    );
    wait_grace().await;
    assert!(!worker.sweep(&ctx(1), &mut owner, &gc(), &[]).await.unwrap().scheduled);
    let mut successor = Session::acquire(&store, &ctx(2), WriterId::fresh(), &seed(9))
        .await
        .unwrap();
    assert!(
        !worker
            .sweep(&ctx(2), &mut successor, &gc(), &[])
            .await
            .unwrap()
            .scheduled
    );
    wait_grace().await;
    assert!(
        worker
            .sweep(&ctx(2), &mut successor, &gc(), &[])
            .await
            .unwrap()
            .scheduled
    );
    assert_eq!(
        store.backend().head(&ctx(2), &journal).await.unwrap_err().kind,
        Kind::NotFound
    );
    let err = store
        .backend()
        .upload_part(&ctx(1), &pending, 2, Bytes::from(vec![3; 64]))
        .await
        .unwrap_err();
    assert_eq!(err.kind, Kind::NotFound);
}

#[tokio::test(start_paused = true)]
async fn schedule_allows_appends_during_retention_and_disables_expiration_by_default() {
    let (store, mut owner) = setup(1).await;
    let mut schedule = CleanupSchedule::default();
    let mut config = CleanupConfig {
        interval_ms: 1,
        ..CleanupConfig::default()
    };
    let now = 1_700_000_000_100;
    schedule.tick(&ctx(1), &mut owner, now, &config, false).await.unwrap();
    tokio::time::advance(Duration::from_secs(1)).await;
    schedule.tick(&ctx(1), &mut owner, now, &config, false).await.unwrap();
    assert_eq!(owner.publication().checkpoint().min_queue_offset, 0);
    config.retention_ms = Some(50);
    tokio::time::advance(Duration::from_secs(1)).await;
    schedule.tick(&ctx(1), &mut owner, now, &config, false).await.unwrap();
    assert_eq!(owner.publication().checkpoint().min_queue_offset, 1);
    let mut uploader = ChunkUploader::open(&ctx(1), owner, "Orders", ChunkConfig::default())
        .await
        .unwrap();
    uploader.append(&ctx(1), &frame(1), 77).await.unwrap();
    uploader.flush(&ctx(1)).await.unwrap();
    assert!(uploader.publication().deletion().is_some());
    wait_grace().await;
    let status = schedule
        .tick(&ctx(1), uploader.session_mut(), now, &config, false)
        .await
        .unwrap();
    assert_eq!(status, CleanupProgress::Finished);
    let queue = seed(9).queue;
    store.rebuild(&ctx(1), &[queue]).await.unwrap();
    assert_eq!(uploader.publication().checkpoint().visible_queue_offset, 2);
}

#[tokio::test(start_paused = true)]
async fn random_restarts_during_deletion_keep_every_remaining_object_readable() {
    let (store, mut owner) = setup(12).await;
    let queue = seed(9).queue;
    let mut random = 0x51e7_3a9b_u32;
    for cutoff in 1..=12 {
        let mut worker = CleanupWorker::default();
        worker.expire_before(&ctx(1), &mut owner, cutoff).await.unwrap();
        wait_grace().await;
        random = random.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
        let (operation, fault) = match random >> 29 {
            0 => (Operation::CompareAndSwap, Fault::TimeoutBefore),
            1 => (Operation::CompareAndSwap, Fault::TimeoutAfter),
            2 => (Operation::DeleteBatch, Fault::TimeoutBefore),
            3 => (Operation::DeleteBatch, Fault::TimeoutAfter),
            4 => (Operation::PutIfAbsent, Fault::TimeoutAfter),
            5 => (Operation::GetRange, Fault::TimeoutBefore),
            _ => (Operation::DeleteBatch, Fault::FailDelete(vec![1])),
        };
        store.backend().inject(operation, fault);
        let _ = worker.resume(&ctx(1), &mut owner).await;
        let reset = Store::new(store.backend().clone()).unwrap();
        let view = reset.rebuild(&ctx(1), &[queue]).await.unwrap();
        let cp = view.get(queue).unwrap();
        assert_eq!(cp.checkpoint().min_queue_offset, cutoff);
        for n in cutoff..12 {
            let leaf = reset.manifest_at(&ctx(1), cp, n).await.unwrap().unwrap();
            let reference = leaf.chunks[0].commit_log;
            let key = reference.key(queue, 1);
            let bytes = reset
                .backend()
                .get_range(&ctx(1), &key, 0..reference.size)
                .await
                .unwrap();
            reference.verify(&bytes).unwrap();
        }
        let mut restarted = CleanupWorker::default();
        if cp.deletion().is_some() {
            restarted.resume(&ctx(1), &mut owner).await.unwrap();
            wait_grace().await;
            assert_eq!(
                restarted.resume(&ctx(1), &mut owner).await.unwrap(),
                CleanupProgress::Finished
            );
        }
    }
}

#[tokio::test(start_paused = true)]
async fn failed_sweep_cas_cannot_make_its_reused_checkpoint_an_orphan() {
    let (store, mut owner) = setup(0).await;
    let queue = seed(9).queue;
    let unused = orphan(&store, 123).await;
    let mut worker = CleanupWorker::default();
    worker.sweep(&ctx(1), &mut owner, &gc(), &[]).await.unwrap();
    wait_grace().await;
    store.backend().inject(Operation::CompareAndSwap, Fault::TimeoutBefore);
    assert!(worker.sweep(&ctx(1), &mut owner, &gc(), &[]).await.is_err());
    let proposed = crate::object_store::CurrentV1::for_checkpoint(&owner.publication().successor()).unwrap();
    store.backend().head(&ctx(1), &proposed.checkpoint_key()).await.unwrap();

    // Both marks now see the abandoned checkpoint. Crash immediately after
    // the DELETE, before the first progress CAS can change the checkpoint.
    let mut restarted = CleanupWorker::default();
    restarted.sweep(&ctx(1), &mut owner, &gc(), &[]).await.unwrap();
    wait_grace().await;
    store.backend().inject(Operation::DeleteBatch, Fault::TimeoutAfter);
    assert!(restarted.sweep(&ctx(1), &mut owner, &gc(), &[]).await.is_err());
    assert_eq!(
        store.backend().head(&ctx(1), &unused).await.unwrap_err().kind,
        Kind::NotFound
    );
    let current = store.load(&ctx(1), queue).await.unwrap().unwrap();
    assert_eq!(current.digest(), proposed.checkpoint);
    assert!(matches!(current.deletion(), Some(DeletionV1::Sweep(_))));
    store.rebuild(&ctx(1), &[queue]).await.unwrap();
    assert_eq!(
        restarted.resume(&ctx(1), &mut owner).await.unwrap(),
        CleanupProgress::Finished
    );
    store.rebuild(&ctx(1), &[queue]).await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn resumed_sweep_skips_reused_control_objects_even_when_the_whole_page_is_live() {
    let (store, mut owner) = setup(0).await;
    let queue = seed(9).queue;
    // These sort after tombstones, so the previously abandoned terminal
    // page will also become the terminal page of our new plan.
    let mut keys: BTreeSet<_> = (0..BATCH)
        .map(|n| format!("{}uploads/{:020}/{}", queue.prefix(), 1, Digest::of(&n.to_be_bytes())))
        .collect();
    let tail = persist(&ctx(1), &owner, keys.clone()).await.unwrap();
    let next = owner.publication().successor();
    let pointer = crate::object_store::CurrentV1::for_checkpoint(&next).unwrap();
    keys.insert(page_key(queue, tail));
    keys.insert(pointer.checkpoint_key());
    keys.insert(format!(
        "{}checkpoints/{}",
        queue.prefix(),
        owner.publication().digest()
    ));
    let first = persist(&ctx(1), &owner, keys).await.unwrap();
    owner
        .commit_deletion(&ctx(1), &next, Some(DeletionV1::Sweep(first)))
        .await
        .unwrap();

    let mut worker = CleanupWorker::default();
    assert_eq!(
        worker.resume(&ctx(1), &mut owner).await.unwrap(),
        CleanupProgress::WaitingForReaders
    );
    wait_grace().await;
    assert_eq!(worker.resume(&ctx(1), &mut owner).await.unwrap(), CleanupProgress::More);
    assert_eq!(owner.publication().deletion(), Some(DeletionV1::Sweep(tail)));
    store.backend().head(&ctx(1), &page_key(queue, tail)).await.unwrap();
    store.rebuild(&ctx(1), &[queue]).await.unwrap();
    assert_eq!(
        worker.resume(&ctx(1), &mut owner).await.unwrap(),
        CleanupProgress::Finished
    );
    store.rebuild(&ctx(1), &[queue]).await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn intervening_publications_restart_the_orphan_grace_period() {
    let (store, mut owner) = setup(1).await;
    let key = orphan(&store, 900).await;
    let mut worker = CleanupWorker::default();
    worker.sweep(&ctx(1), &mut owner, &gc(), &[]).await.unwrap();
    wait_grace().await;
    for _ in 0..2 {
        let next = owner.publication().successor();
        owner.publish(&ctx(1), &next).await.unwrap();
    }
    let renewed = worker.sweep(&ctx(1), &mut owner, &gc(), &[]).await.unwrap();
    assert_eq!(renewed.eligible, 0);
    store.backend().head(&ctx(1), &key).await.unwrap();
    wait_grace().await;
    assert!(worker.sweep(&ctx(1), &mut owner, &gc(), &[]).await.unwrap().scheduled);
    assert_eq!(
        store.backend().head(&ctx(1), &key).await.unwrap_err().kind,
        Kind::NotFound
    );
}

#[tokio::test(start_paused = true)]
async fn a_long_expired_prefix_is_withdrawn_in_steps_within_the_request_budget() {
    let (store, mut owner) = setup(300).await;
    // A pump gives one queue ten seconds. The whole prefix needs much longer.
    store.backend().set_latency(Duration::from_millis(20));
    let turn = || RequestContext::new(Instant::now() + Duration::from_secs(10), 1, 1);
    let config = CleanupConfig {
        interval_ms: 3_600_000,
        retention_ms: Some(50),
        ..CleanupConfig::default()
    };
    let now = 1_700_000_000_100;
    let mut schedule = CleanupSchedule::default();
    schedule.tick(&turn(), &mut owner, now, &config, false).await.unwrap();
    tokio::time::advance(Duration::from_secs(3_600)).await;
    let mut first = 0;
    let mut steps = 0;
    let begin = Instant::now();
    while owner.publication().checkpoint().min_queue_offset < 300 {
        schedule.tick(&turn(), &mut owner, now, &config, false).await.unwrap();
        let next = owner.publication().checkpoint().min_queue_offset;
        steps += u32::from(next > first);
        first = next;
        tokio::time::advance(Duration::from_secs(10)).await;
        // Continue after the reader grace period, not one interval later.
        assert!(begin.elapsed() < Duration::from_secs(3_000), "stuck at {first}");
    }
    assert!(steps > 1);
    store.rebuild(&turn(), &[seed(9).queue]).await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn an_orphan_scan_of_a_long_history_continues_over_several_turns() {
    let (store, mut owner) = setup(300).await;
    let key = orphan(&store, 900).await;
    store.backend().set_latency(Duration::from_millis(20));
    let config = CleanupConfig {
        interval_ms: 1_000,
        orphan: gc(),
        ..CleanupConfig::default()
    };
    let turn = Duration::from_millis(500);
    let mut schedule = CleanupSchedule::default();
    let mut unfinished = 0;
    let begin = Instant::now();
    while store.backend().head(&ctx(1), &key).await.is_ok() {
        let started = Instant::now();
        let ctx = RequestContext::new(started + Duration::from_secs(10), 1, 1);
        schedule
            .tick_for(&ctx, &mut owner, 0, &config, false, turn)
            .await
            .unwrap();
        if schedule.scanning() {
            unfinished += 1;
            assert!(started.elapsed() < 3 * turn, "one turn took {:?}", started.elapsed());
        }
        tokio::time::advance(Duration::from_secs(1)).await;
        assert!(begin.elapsed() < 3 * MAX_READER_LIFETIME, "the orphan is still there");
    }
    assert!(unfinished > 10);
    let live = store.load(&ctx(1), seed(9).queue).await.unwrap().unwrap();
    assert_eq!(live.checkpoint().visible_queue_offset, 300);
    store.rebuild(&ctx(1), &[seed(9).queue]).await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn a_publication_between_two_scan_turns_keeps_its_new_objects() {
    let (store, owner) = setup(40).await;
    store.backend().set_latency(Duration::from_millis(20));
    let config = ChunkConfig {
        target_size: 128,
        ..ChunkConfig::default()
    };
    let mut uploader = ChunkUploader::open(&ctx(1), owner, "Orders", config).await.unwrap();
    let mut worker = CleanupWorker::default();
    let mut next = 40;
    // The scan sees objects that become live only after they were listed.
    let report = loop {
        let report = worker
            .sweep_for(&ctx(1), uploader.session_mut(), &gc(), &[], Duration::from_millis(100))
            .await
            .unwrap();
        if !report.incomplete {
            break report;
        }
        uploader.append(&ctx(1), &frame(next), 77).await.unwrap();
        next += 1;
        assert!(next < 200, "publications must not outrun the scan");
    };
    assert!(next > 42);
    // Only replaced checkpoints and directory pages have lost their references.
    let census = worker.unreferenced.as_ref().unwrap();
    assert_eq!(census.keys().count(), report.candidates);
    for key in census.keys() {
        assert!(!key.contains("/commitlog/") && !key.contains("/manifests/"), "{key}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_scan_turn_ends_before_the_request_deadline_on_a_slow_store() {
    let (store, mut owner) = setup(40).await;
    store.backend().set_latency(Duration::from_millis(700));
    let mut worker = CleanupWorker::default();
    for turn in 1.. {
        let ctx = RequestContext::new(Instant::now() + Duration::from_secs(10), 1, 1);
        let report = worker
            .sweep_for(&ctx, &mut owner, &gc(), &[], Duration::from_millis(500))
            .await
            .unwrap();
        if !report.incomplete {
            assert!(turn > 1);
            break;
        }
        assert!(turn < 200);
    }
}
