// Copyright 2026 The RocketMQ Rust Authors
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

use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use rocketmq_client_rust::ClientError;
use rocketmq_client_rust::ClientResult;
use rocketmq_client_rust::ConsumeConcurrentlyContext;
use rocketmq_client_rust::ConsumeConcurrentlyStatus;
use rocketmq_client_rust::ConsumeOrderlyContext;
use rocketmq_client_rust::ConsumeOrderlyStatus;
use rocketmq_client_rust::MessageListenerConcurrently;
use rocketmq_client_rust::MessageListenerOrderly;
use rocketmq_model::message::{StoredMessage, SystemKey};
use tokio::sync::Notify;

use super::{epoch_ms, ConsumeScenario, MeasureWindow, Phases, Stats, Tags, READY, SEQUENCE};

pub(super) struct Listener(pub(super) Arc<Deliveries>);

struct WindowResult {
    elapsed: Duration,
    phases: Phases,
    unique: usize,
    duplicates: usize,
}

impl MessageListenerConcurrently for Listener {
    fn consume_message(
        &self,
        messages: &[&StoredMessage],
        _context: &ConsumeConcurrentlyContext,
    ) -> ClientResult<ConsumeConcurrentlyStatus> {
        Ok(if self.0.observe(messages, epoch_ms()) {
            ConsumeConcurrentlyStatus::ConsumeSuccess
        } else {
            ConsumeConcurrentlyStatus::ReconsumeLater
        })
    }
}

impl MessageListenerOrderly for Listener {
    fn consume_message(
        &self,
        messages: &[&StoredMessage],
        _context: &mut ConsumeOrderlyContext,
    ) -> ClientResult<ConsumeOrderlyStatus> {
        Ok(if self.0.observe(messages, epoch_ms()) {
            ConsumeOrderlyStatus::Success
        } else {
            ConsumeOrderlyStatus::SuspendCurrentQueueAMoment
        })
    }
}

pub(super) struct Deliveries {
    scenario: ConsumeScenario,
    source_count: usize,
    pub(super) tags: Tags,
    // A zero slot has never been seen; a first delivery stores its latency plus one. Keeping
    // one slot per expected sequence avoids a global listener lock and per-message allocation.
    samples: Vec<AtomicU64>,
    unique: AtomicUsize,
    duplicates: AtomicUsize,
    ready: AtomicBool,
    error: OnceLock<String>,
    started: OnceLock<MeasureWindow>,
    finished: OnceLock<WindowResult>,
    changed: Notify,
}

impl Deliveries {
    pub(super) fn new(source_count: usize, scenario: ConsumeScenario, tags: Tags) -> ClientResult<Self> {
        let expected = source_count.div_ceil(scenario.stride());
        let mut samples = Vec::new();
        samples
            .try_reserve_exact(expected)
            .map_err(|error| ClientError::internal("allocate benchmark sequence slots", error))?;
        samples.resize_with(expected, || AtomicU64::new(0));
        Ok(Self {
            scenario,
            source_count,
            tags,
            samples,
            unique: AtomicUsize::new(0),
            duplicates: AtomicUsize::new(0),
            ready: AtomicBool::new(false),
            error: OnceLock::new(),
            started: OnceLock::new(),
            finished: OnceLock::new(),
            changed: Notify::new(),
        })
    }

    fn fail(&self, reason: &str) {
        if self.error.set(reason.to_owned()).is_ok() {
            self.changed.notify_one();
        }
    }

    pub(super) fn check_error(&self) -> ClientResult<()> {
        match self.error.get() {
            Some(error) => Err(ClientError::illegal_argument(error)),
            None => Ok(()),
        }
    }

    pub(super) fn observe(&self, messages: &[&StoredMessage], arrival_ms: u128) -> bool {
        if self.finished.get().is_some() || self.error.get().is_some() {
            return true;
        }
        let mut first_deliveries = 0;
        let mut duplicates = 0;
        for message in messages {
            if message.tags() != Some(self.tags.matched.as_str()) {
                if message.tags() == Some(self.tags.missed.as_str()) {
                    self.fail("consumer received an unexpected miss-tag message from its own run");
                    return false;
                }
                continue;
            }
            if self.scenario == ConsumeScenario::Pop && message.property(SystemKey::PopCk).is_none_or(str::is_empty) {
                self.fail("pop-c1 delivery has no POP_CK receipt; configure the group's POP mode on the broker");
                return false;
            }
            let property = message.property(SEQUENCE);
            if property == Some(READY) {
                if !self.ready.swap(true, Ordering::AcqRel) {
                    self.changed.notify_one();
                }
                continue;
            }
            let Some(sequence) = property.and_then(|value| value.parse::<usize>().ok()) else {
                self.fail("delivery is missing a numeric BENCH_SEQ");
                return false;
            };
            let stride = self.scenario.stride();
            if sequence >= self.source_count || !sequence.is_multiple_of(stride) {
                self.fail("delivery has a BENCH_SEQ outside the workload or TAG selection");
                return false;
            }
            self.started.get_or_init(MeasureWindow::start);
            let store_ms = message.store_timestamp();
            let encoded = u128::try_from(store_ms)
                .ok()
                .filter(|stored_ms| *stored_ms != 0)
                .and_then(|stored_ms| arrival_ms.checked_sub(stored_ms))
                .and_then(|ms| u64::try_from(ms).ok())
                .and_then(|ms| ms.checked_mul(1_000))
                .and_then(|us| us.checked_add(1));
            let Some(encoded) = encoded else {
                let signed = i128::try_from(arrival_ms)
                    .ok()
                    .and_then(|ms| ms.checked_sub(i128::from(store_ms)));
                if self.error.set("unusable broker store timestamp".to_owned()).is_ok() {
                    let reason = if store_ms <= 0 {
                        "nonpositive-store"
                    } else if signed.is_some_and(|delta| delta < 0) {
                        "negative-store-to-listener"
                    } else {
                        "unrepresentable-latency"
                    };
                    let delta = signed.map_or_else(|| "out-of-range".to_owned(), |value| value.to_string());
                    eprintln!(
                        "[ClockError] reason={reason} store_epoch_ms={store_ms} arrival_epoch_ms={arrival_ms} signed_delta_ms={delta} seq={sequence} queue={} queue_offset={} commitlog_offset={} born_epoch_ms={}",
                        message.queue_id(), message.queue_offset(), message.meta.commit_log_offset, message.born_timestamp()
                    );
                    self.changed.notify_one();
                }
                return false;
            };
            if self.samples[sequence / stride]
                .compare_exchange(0, encoded, Ordering::Relaxed, Ordering::Relaxed)
                .is_ok()
            {
                first_deliveries += 1;
            } else {
                duplicates += 1;
            }
        }

        if first_deliveries + duplicates == 0 {
            return true;
        }
        if self.scenario == ConsumeScenario::Io10 {
            // The listener runs on the client's blocking executor. Include the simulated I/O
            // in completion time while measuring store-to-listener latency at callback entry.
            std::thread::sleep(Duration::from_millis(10));
        }
        if duplicates > 0 {
            self.duplicates.fetch_add(duplicates, Ordering::Relaxed);
        }
        let unique = self.unique.fetch_add(first_deliveries, Ordering::AcqRel) + first_deliveries;
        if unique == self.samples.len() {
            self.finish();
        }
        true
    }

    fn finish(&self) {
        if let Some(window) = self.started.get() {
            self.finished.get_or_init(|| {
                let (elapsed, phases) = window.finish(None);
                WindowResult {
                    elapsed,
                    phases,
                    unique: self.unique.load(Ordering::Acquire),
                    duplicates: self.duplicates.load(Ordering::Relaxed),
                }
            });
        }
        self.changed.notify_one();
    }

    pub(super) async fn wait_for_probe(&self) {
        while !self.ready.load(Ordering::Acquire) && self.error.get().is_none() {
            self.changed.notified().await;
        }
    }

    pub(super) async fn wait_for_completion(&self, idle_timeout: Duration) -> ClientResult<()> {
        loop {
            let before = self.unique.load(Ordering::Acquire);
            self.check_error()?;
            if self.finished.get().is_some() {
                return Ok(());
            }
            if tokio::time::timeout(idle_timeout, self.changed.notified())
                .await
                .is_err()
                && self.unique.load(Ordering::Acquire) == before
            {
                if self.started.get().is_none() {
                    return Err(ClientError::illegal_argument(
                        "timed out before the first matching benchmark delivery",
                    ));
                }
                self.finish();
                return Ok(());
            }
        }
    }

    pub(super) fn report(&self, seed_start: Option<u128>) -> ClientResult<(Stats, Duration, Phases)> {
        self.check_error()?;
        let end = self
            .finished
            .get()
            .ok_or_else(|| ClientError::illegal_argument("consumer measurement did not finish"))?;
        let mut phases = end.phases;
        phases.seed_started_epoch_ms = seed_start;
        let latency_us: Vec<_> = self
            .samples
            .iter()
            .filter_map(|slot| slot.load(Ordering::Relaxed).checked_sub(1))
            .collect();
        if latency_us.len() != end.unique {
            return Err(ClientError::illegal_argument(
                "consumer timed out with listeners still completing; discard this sample",
            ));
        }
        let missing = self.samples.len() - end.unique;
        let stats = Stats {
            success_count: end.unique,
            unfinished_count: missing,
            send_failed_count: missing,
            duplicate_count: Some(end.duplicates),
            latency_us,
            ..Stats::default()
        };
        Ok((stats, end.elapsed, phases))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_listener_completing_during_shutdown_cannot_turn_a_timeout_into_success() {
        let deliveries = Deliveries::new(1, ConsumeScenario::Io10, Tags::new("run")).unwrap();
        deliveries.started.get_or_init(MeasureWindow::start);
        // The listener has registered its first arrival, but is still executing its simulated I/O.
        deliveries.samples[0].store(1, Ordering::Relaxed);
        deliveries.finish();
        deliveries.unique.store(1, Ordering::Release);
        assert!(deliveries.report(None).is_err());
    }
}
