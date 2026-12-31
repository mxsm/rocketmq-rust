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

//! Bounded, aggregate local observations and a separate illustrative cost scenario.

use std::collections::BTreeMap;
use std::env;
use std::fs::OpenOptions;
use std::path::PathBuf;
use std::time::Duration;

use serde_json::{json, Value};

use super::super::backend::s3::ObjectStorageSnapshot;
use super::{Result, FRAME, INTERRUPTED_BYTES};

pub(super) struct Settings {
    pub messages: u64,
    pub minimum_duration: Duration,
    report: PathBuf,
    monthly_messages: u64,
    put_usd_per_1000: f64,
    get_usd_per_1000: f64,
    storage_usd_per_gib: f64,
}

fn setting<T: std::str::FromStr>(name: &str, default: T) -> Result<T> {
    match env::var(name) {
        Ok(s) => s.parse().map_err(|_| format!("invalid {name}").into()),
        Err(env::VarError::NotPresent) => Ok(default),
        Err(_) => Err(format!("invalid {name}").into()),
    }
}

impl Settings {
    pub fn load() -> Result<Self> {
        let cfg = Self {
            messages: setting("TIERED_BATCH_MESSAGES", 256)?,
            minimum_duration: Duration::from_secs(setting("TIERED_RUN_SECONDS", 0)?),
            report: PathBuf::from(env::var_os("TIERED_REPORT").ok_or("missing TIERED_REPORT")?),
            monthly_messages: setting("TIERED_MONTHLY_MESSAGES", 1_000_000)?,
            put_usd_per_1000: setting("TIERED_WRITE_USD_PER_1000", 0.005)?,
            get_usd_per_1000: setting("TIERED_READ_USD_PER_1000", 0.0004)?,
            storage_usd_per_gib: setting("TIERED_STORAGE_USD_PER_GIB_MONTH", 0.023)?,
        };
        if !(2..=131_072).contains(&cfg.messages) || cfg.minimum_duration.as_secs() > 604_800 {
            return Err("expected 2..=131072 messages per cycle and at most seven days".into());
        }
        if cfg.report.exists() || !cfg.report.is_absolute() {
            return Err("TIERED_REPORT must be an unused absolute path".into());
        }
        if cfg.monthly_messages == 0
            || [cfg.put_usd_per_1000, cfg.get_usd_per_1000, cfg.storage_usd_per_gib]
                .iter()
                .any(|price| !price.is_finite() || !(0.0..=1e6).contains(price))
        {
            return Err("invalid cost scenario".into());
        }
        Ok(cfg)
    }

    fn estimate(&self, report: &Report) -> Value {
        let factor = self.monthly_messages as f64 / report.messages as f64;
        let writes = report.writes as f64 * factor * self.put_usd_per_1000 / 1000.0;
        let reads = report.reads as f64 * factor * self.get_usd_per_1000 / 1000.0;
        let storage = report.object_bytes as f64 * factor * self.storage_usd_per_gib / (1u64 << 30) as f64;
        json!({
            "basis": "Illustrative rates only. Same traffic mix with one month retained. Each logical read or write attempt is priced once. Excludes SDK subrequests, network, KMS, administration and tax.",
            "monthlyMessages": self.monthly_messages,
            "writeUsdPer1000": self.put_usd_per_1000,
            "readUsdPer1000": self.get_usd_per_1000,
            "storageUsdPerGiBMonth": self.storage_usd_per_gib,
            "monthlyWriteUsd": writes,
            "monthlyReadUsd": reads,
            "monthlyStorageUsd": storage,
            "estimatedMonthlyUsd": writes + reads + storage,
        })
    }
}

#[derive(Default)]
pub(super) struct Latency {
    samples: u64,
    micros: u64,
    buckets: BTreeMap<u64, u64>,
}

impl Latency {
    pub fn observe(&mut self, elapsed: Duration) {
        let micros = elapsed.as_micros().max(1) as u64;
        self.samples += 1;
        self.micros += micros;
        *self.buckets.entry(micros.next_power_of_two()).or_default() += 1;
    }

    fn p99_upper_us(&self) -> u64 {
        let mut cumulative = 0;
        for (&limit, &count) in &self.buckets {
            cumulative += count;
            if cumulative * 100 >= self.samples * 99 {
                return limit;
            }
        }
        0
    }
}

#[derive(Default)]
pub(super) struct Report {
    pub cycles: u64,
    pub takeovers: u64,
    pub messages: u64,
    pub objects: u64,
    pub object_bytes: u64,
    pub upload_time: Duration,
    pub read: Latency,
    attempts: BTreeMap<&'static str, u64>,
    failures: u64,
    retries: u64,
    publications: u64,
    fenced: u64,
    cache_hits: u64,
    reads: u64,
    writes: u64,
    upload_bytes: u64,
    download_bytes: u64,
}

impl Report {
    pub fn sample(&mut self, metrics: ObjectStorageSnapshot) {
        self.publications += metrics.publications;
        self.fenced += metrics.fenced;
        self.cache_hits += metrics.cache_hits;
        self.retries += metrics.retries;
        self.upload_bytes += metrics.upload_bytes;
        self.download_bytes += metrics.download_bytes;
        for op in metrics.requests {
            *self.attempts.entry(op.operation).or_default() += op.attempts;
            self.failures += op.failures;
            match op.operation {
                "head" | "get_range" => self.reads += op.attempts,
                "delete_batch" | "abort_multipart" => (),
                _ => self.writes += op.attempts,
            }
        }
    }

    pub fn write(&self, elapsed: Duration, cfg: &Settings) -> Result<()> {
        let upload = self.upload_time.as_secs_f64().max(1e-9);
        let data = json!({
            "scope": "Loopback RustFS, tiered store only. Fresh writer and reader instances, no Broker process or disk restart.",
            "awsCertified": false,
            "measured": {
                "elapsedSeconds": elapsed.as_secs_f64(),
                "cycles": self.cycles,
                "fencedTakeovers": self.takeovers,
                "interruptedMultipartInputBytes": self.takeovers * INTERRUPTED_BYTES as u64,
                "verifiedMessages": self.messages,
                "verifiedBytes": self.messages * FRAME as u64,
                "appendAndFlushSeconds": upload,
                "payloadMiBPerUploadSecond": (self.messages * FRAME as u64) as f64 / upload / 1_048_576.0,
                "batchReads": self.read.samples,
                "meanBatchReadUs": self.read.micros as f64 / self.read.samples.max(1) as f64,
                "p99BatchReadBucketUpperUs": self.read.p99_upper_us(),
                "objectsSummedBeforeCleanup": self.objects,
                "objectBytesSummedBeforeCleanup": self.object_bytes,
                "logicalAttemptsExcludingInventoryAndCleanup": self.attempts,
                "failedAttemptsIncludingExpectedConflicts": self.failures,
                "retryCount": self.retries,
                "publications": self.publications,
                "fencingEvents": self.fenced,
                "messageCacheHitBatches": self.cache_hits,
                "acceptedUploadBytes": self.upload_bytes,
                "rangeReadBytes": self.download_bytes,
                "cleanupVerified": true,
            },
            "scenario": cfg.estimate(self),
        });
        let file = OpenOptions::new().create_new(true).write(true).open(&cfg.report)?;
        serde_json::to_writer_pretty(file, &data)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn percentile_and_model_use_measured_totals() {
        let mut report = Report {
            messages: 100,
            writes: 2,
            reads: 3,
            object_bytes: 1 << 30,
            ..Report::default()
        };
        for _ in 0..99 {
            report.read.observe(Duration::from_micros(9));
        }
        report.read.observe(Duration::from_micros(5000));
        assert_eq!(report.read.p99_upper_us(), 16);
        let cfg = Settings {
            messages: 100,
            minimum_duration: Duration::ZERO,
            report: PathBuf::new(),
            monthly_messages: 1000,
            put_usd_per_1000: 100.0,
            get_usd_per_1000: 200.0,
            storage_usd_per_gib: 1.0,
        };
        assert_eq!(cfg.estimate(&report)["estimatedMonthlyUsd"], 18.0);
    }
}
