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

//! Opt-in, local object lifecycle regression. Each cycle owns one random queue.
//! Run with scripts/verify-rustfs.sh. No AWS account or provider certification is involved.

mod report;

use std::env;
use std::ops::Range;
use std::time::Duration;

use bytes::Bytes;
use tokio::time::Instant;
use url::{Host, Url};

use self::report::{Report, Settings};
use super::backend::s3::{S3Backend, S3Config, PART_SIZE};
use super::backend::{CloudObjectBackend, RequestContext};
use super::fencing::{WriterId, WriterSession};
use super::metadata::{MetadataError, ObjectMetadataStore};
use super::policy::TieredDataScopePolicy;
use super::reader::{ObjectReader, ReadCacheLimits};
use super::upload::{ChunkConfig, ChunkUploader};
use super::{Digest, Profile, QueueCheckpointV1, QueueId};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
type Store = ObjectMetadataStore<S3Backend>;
type Writer = WriterSession<S3Backend>;

const FRAME: usize = 128;
// Two full parts and a tail force an actual remote upload before takeover,
// even when OpenDAL defers sending the previous part until the next write.
const INTERRUPTED_BYTES: usize = 2 * PART_SIZE + 1;
const TOPIC: &str = "Orders";
const BROKER: &str = "broker-a";

fn backend() -> Result<S3Backend> {
    let endpoint = env::var("TIERED_S3_ENDPOINT")?;
    let url = Url::parse(&endpoint).map_err(|_| "invalid loopback S3 endpoint")?;
    match url.host() {
        Some(Host::Ipv4(ip)) if ip.is_loopback() => (),
        Some(Host::Ipv6(ip)) if ip.is_loopback() => (),
        _ => return Err("this local regression accepts only a literal loopback address".into()),
    }
    let mut cfg = S3Config::new(
        env::var("TIERED_S3_BUCKET")?,
        env::var("AWS_REGION").unwrap_or_else(|_| "us-east-1".to_owned()),
    )
    .with_credentials(
        env::var("AWS_ACCESS_KEY_ID").map_err(|_| "missing local test access key")?,
        env::var("AWS_SECRET_ACCESS_KEY").map_err(|_| "missing local test secret key")?,
        env::var("AWS_SESSION_TOKEN").ok(),
    );
    cfg.endpoint = Some(endpoint);
    Ok(S3Backend::new(cfg)?)
}

fn request(term: u64) -> RequestContext {
    RequestContext::new(Instant::now() + Duration::from_secs(180), rand::random(), term)
}

fn initial(queue: QueueId, policy: &TieredDataScopePolicy) -> QueueCheckpointV1 {
    QueueCheckpointV1 {
        queue,
        coverage: None,
        profile: Profile::default(),
        policy_epoch: policy.descriptor().policy_epoch,
        policy_sha256: policy.descriptor().policy_sha256,
        writer_id: Digest::of(b"initial"),
        writer_epoch: 0,
        source_epoch: 1,
        previous: None,
        min_queue_offset: 0,
        visible_queue_offset: 0,
        source_commit_log_offset: 0,
        manifests: Vec::new(),
        index_generation: None,
        index_visible_queue_offset: 0,
        created_at_ms: 1,
    }
}

// The fixture is a Java CommitLog frame. Only offsets and the store time vary.
// Build expected bytes independently, including the tier's contiguous CL position.
fn frame(offset: u64, physical_offset: u64) -> [u8; FRAME] {
    let mut bytes = [0; FRAME];
    bytes.copy_from_slice(&include_bytes!("../../tests/fixtures/java_v1/data/local.bin")[..FRAME]);
    bytes[20..28].copy_from_slice(&offset.to_be_bytes());
    bytes[28..36].copy_from_slice(&physical_offset.to_be_bytes());
    bytes[56..64].copy_from_slice(&(10_000 + offset).to_be_bytes());
    bytes
}

async fn publish(
    writer: &mut ChunkUploader<S3Backend>,
    term: u64,
    offsets: Range<u64>,
    report: &mut Report,
) -> Result<()> {
    if writer.next_queue_offset() != offsets.start {
        return Err("recovery selected a noncontiguous start offset".into());
    }
    let ctx = request(term);
    let start = Instant::now();
    let end = offsets.end;
    for offset in offsets {
        writer
            .append(&ctx, &frame(offset, offset * 256), offset as i64 * 3)
            .await?;
    }
    writer.flush(&ctx).await?;
    report.upload_time += start.elapsed();
    if writer.publication().checkpoint().visible_queue_offset != end {
        return Err("publication did not cover the exact uploaded range".into());
    }
    Ok(())
}

async fn takeover(store: &Store, initial: &QueueCheckpointV1, old: &mut Writer, report: &mut Report) -> Result<Writer> {
    let first = request(1);
    let key = format!(
        "{}sources/{:020}/unpublished",
        initial.queue.prefix(),
        initial.source_epoch
    );
    let data = Bytes::from(vec![7; INTERRUPTED_BYTES]);
    let b = store.backend();
    let upload = b
        .begin_multipart(&first, &key, data.len() as u64, Digest::of(&data))
        .await?;
    let mut parts = Vec::new();
    for (i, start) in (0..data.len()).step_by(PART_SIZE).enumerate() {
        let part = data.slice(start..(start + PART_SIZE).min(data.len()));
        match b.upload_part(&first, &upload, i as u32 + 1, part).await {
            Ok(receipt) => parts.push(receipt),
            Err(error) => {
                b.abort_multipart(&request(1), &upload).await?;
                return Err(error.into());
            }
        }
    }
    let next = request(2);
    let (left, right) = tokio::join!(
        Writer::acquire(store, &next, WriterId::fresh(), initial),
        Writer::acquire(store, &next, WriterId::fresh(), initial),
    );
    let stale = old.complete_multipart(&first, &upload, &parts).await;
    b.abort_multipart(&request(2), &upload).await?;
    if !matches!(stale, Err(MetadataError::Fenced)) {
        return Err("a stale writer was not fenced during upload".into());
    }
    if !matches!(b.head(&next, &key).await, Err(e) if e.kind == super::backend::CloudStoreErrorKind::NotFound) {
        return Err("an unpublished upload became visible".into());
    }
    match (left, right) {
        (Ok(winner), Err(MetadataError::Conflict | MetadataError::Fenced))
        | (Err(MetadataError::Conflict | MetadataError::Fenced), Ok(winner)) => {
            report.takeovers += 1;
            Ok(winner)
        }
        _ => Err("the competing writers did not elect exactly one owner".into()),
    }
}

async fn write_cycle(queue: QueueId, policy: &TieredDataScopePolicy, count: u64, report: &mut Report) -> Result<()> {
    let store = Store::new(backend()?)?;
    let initial = initial(queue, policy);
    let ctx = request(1);
    let first = Writer::acquire(&store, &ctx, WriterId::fresh(), &initial).await?;
    let mut old = ChunkUploader::open(&ctx, first, TOPIC, ChunkConfig::default()).await?;
    let split = rand::random_range(1..count);
    publish(&mut old, 1, 0..split, report).await?;
    let winner = takeover(&store, &initial, old.session_mut(), report).await?;
    drop(old);
    let mut current = ChunkUploader::open(&request(2), winner, TOPIC, ChunkConfig::default()).await?;
    publish(&mut current, 2, split..count, report).await?;
    let metrics = store.backend().metrics().snapshot();
    if metrics.publications < 4 || metrics.fenced == 0 {
        return Err("publication or writer fencing was not recorded".into());
    }
    report.sample(metrics);
    Ok(())
}

async fn read_cycle(queue: QueueId, policy: TieredDataScopePolicy, count: u64, report: &mut Report) -> Result<()> {
    // New operator, sessions and caches. The writer has already been dropped.
    let store = Store::new(backend()?)?;
    let reader = ObjectReader::new(store.clone(), policy, ReadCacheLimits::default());
    let ctx = request(2);
    let view = reader
        .open(&ctx, queue, TOPIC)
        .await?
        .ok_or("missing recovered queue")?;
    let checkpoint = view.publication().checkpoint();
    if checkpoint.min_queue_offset != 0 || checkpoint.visible_queue_offset != count || checkpoint.writer_epoch != 2 {
        return Err("unexpected recovered checkpoint or owner".into());
    }
    let mut offset = 0;
    while offset < count {
        let start = Instant::now();
        let messages = reader.read(&ctx, &view, offset, 32).await?;
        report.read.observe(start.elapsed());
        if messages.is_empty() {
            return Err("empty batch within the published interval".into());
        }
        if offset == 0 {
            let cached = reader.read(&ctx, &view, 0, 1).await?;
            if cached.len() != 1
                || cached[0].bytes != messages[0].bytes
                || store.backend().metrics().snapshot().cache_hits == 0
            {
                return Err("cache reuse or its diagnostic counter failed".into());
            }
        }
        for message in messages {
            if message.queue_offset != offset as i64
                || message.tags_code != offset as i64 * 3
                || message.bytes.as_ref() != frame(offset, offset * FRAME as u64)
            {
                return Err("message offset, tag or byte verification failed".into());
            }
            offset += 1;
        }
    }
    if offset != count || !reader.read(&ctx, &view, count, 1).await?.is_empty() {
        return Err("unexpected records past the published interval".into());
    }
    report.sample(store.backend().metrics().snapshot());
    report.messages += count;
    report.cycles += 1;
    Ok(())
}

async fn cleanup(backend: &S3Backend, queue: QueueId, report: &mut Report) -> Result<()> {
    let prefix = queue.prefix();
    let ctx = request(2);
    loop {
        let page = backend.list_page(&ctx, &prefix, None, 1000).await?;
        if page.keys.is_empty() {
            return Ok(());
        }
        for key in &page.keys {
            if !key.starts_with(&prefix) {
                return Err("provider returned a key outside the test queue".into());
            }
            report.object_bytes += backend.head(&ctx, key).await?.size;
            report.objects += 1;
        }
        let deleted = backend.delete_batch(&ctx, &page.keys).await?;
        if deleted.outcomes.len() != page.keys.len() {
            return Err("missing cleanup outcome".into());
        }
        for result in deleted.outcomes {
            result?;
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires a writable loopback RustFS test bucket"]
async fn rustfs_object_lifecycle() -> Result<()> {
    let settings = Settings::load()?;
    let admin = backend()?;
    let start = Instant::now();
    let mut report = Report::default();
    loop {
        let cluster = format!("local-test-{:032x}", rand::random::<u128>());
        let policy = TieredDataScopePolicy::new(&cluster, BROKER);
        let queue = QueueId::new(&cluster, BROKER, 9, 2)?;
        let result = async {
            write_cycle(queue, &policy, settings.messages, &mut report).await?;
            read_cycle(queue, policy, settings.messages, &mut report).await
        }
        .await;
        let cleaned = cleanup(&admin, queue, &mut report).await;
        cleaned?;
        result?;
        if start.elapsed() >= settings.minimum_duration {
            break;
        }
    }
    report.write(start.elapsed(), &settings)
}
