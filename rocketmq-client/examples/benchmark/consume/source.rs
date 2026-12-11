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

use std::time::Duration;

use futures::stream;
use futures::TryStreamExt;
use rocketmq_client_rust::ClientError;
use rocketmq_client_rust::ClientResult;
use rocketmq_client_rust::DefaultMQProducer;
use rocketmq_client_rust::SendResult;
use rocketmq_client_rust::SendStatus;
use rocketmq_model::common::message::message_single::Message;
use tokio::time::Instant;

use super::delivery::Deliveries;
use super::{Config, ConsumeMode, ConsumeScenario, Tags, READY, SEQUENCE};
use crate::seed_batch_len;

pub(super) async fn publish(
    producer: &DefaultMQProducer,
    config: &Config,
    scenario: ConsumeScenario,
    tags: &Tags,
    body: &[u8],
) -> ClientResult<()> {
    let message = |sequence: usize| {
        let tag = if sequence.is_multiple_of(scenario.stride()) {
            &tags.matched
        } else {
            &tags.missed
        };
        tagged_message(&config.topic, tag, &sequence.to_string(), body)
    };
    match config.consume.mode {
        ConsumeMode::CatchUp => {
            let mut next = 0;
            while next < config.message_count {
                let count = seed_batch_len(config.message_count - next, config.batch_size, body.len());
                let batch = (next..next + count).map(&message).collect::<ClientResult<Vec<_>>>()?;
                let receipt = producer.send_batch_with_timeout(batch, config.timeout_ms).await?;
                require_send_ok(Some(receipt))?;
                next += count;
            }
        }
        ConsumeMode::Follow => {
            let mut pacer = FollowPacer::new(config.consume.follow_rate);
            // Admit messages in order to a bounded set of independent network requests. A full
            // set applies backpressure to the clock as well as to the producer.
            stream::try_unfold((0, &mut pacer), |(sequence, pacer)| {
                let message = &message;
                async move {
                    if sequence == config.message_count {
                        return Ok::<_, ClientError>(None);
                    }
                    let next = message(sequence)?;
                    pacer.admit(sequence).await?;
                    let send =
                        async move { require_send_ok(producer.send_with_timeout(next, config.timeout_ms).await?) };
                    Ok(Some((send, (sequence + 1, pacer))))
                }
            })
            .try_buffer_unordered(config.inflight)
            .try_for_each(|_| async { Ok(()) })
            .await?;
            println!(
                "[Feed] offered_messages={} target_messages_per_second={} first_to_last_us={} schedule_resets={}",
                config.message_count,
                pacer.rate,
                (pacer.last - pacer.first).as_micros(),
                pacer.resets
            );
        }
    }
    Ok(())
}

struct FollowPacer {
    rate: u64,
    first: Instant,
    last: Instant,
    anchor: Instant,
    anchor_sequence: usize,
    resets: usize,
}

impl FollowPacer {
    fn new(rate: u64) -> Self {
        let now = Instant::now();
        Self {
            rate,
            first: now,
            last: now,
            anchor: now,
            anchor_sequence: 0,
            resets: 0,
        }
    }

    async fn admit(&mut self, sequence: usize) -> ClientResult<()> {
        let offset = scheduled_offset(sequence - self.anchor_sequence, self.rate);
        let due = self
            .anchor
            .checked_add(offset)
            .ok_or_else(|| ClientError::illegal_argument("follow schedule exceeds the clock range"))?;
        if due > Instant::now() {
            tokio::time::sleep_until(due).await;
        }
        self.last = Instant::now();
        if sequence == 0 {
            self.first = self.last;
            self.anchor = self.last;
        } else if self.last.duration_since(due) > Duration::from_millis(8) {
            // A millisecond timer routinely wakes more than one tick late on Linux.
            // Keep the absolute cadence across that jitter (at 1,000/s at most eight
            // overdue slots), but discard accumulated debt after a longer stall.
            self.anchor = self.last;
            self.anchor_sequence = sequence;
            self.resets += 1;
        }
        Ok(())
    }
}

fn scheduled_offset(sequence: usize, rate: u64) -> Duration {
    let sequence = sequence as u64;
    let nanos = u128::from(sequence % rate) * 1_000_000_000 / u128::from(rate);
    Duration::new(sequence / rate, nanos as u32)
}

fn tagged_message(topic: &str, tag: &str, sequence: &str, body: &[u8]) -> ClientResult<Message> {
    Ok(Message::builder()
        .topic(topic)
        .tags(tag)
        .body_slice(body)
        .raw_property(SEQUENCE, sequence)?
        .build()?)
}

fn require_send_ok(receipt: Option<SendResult>) -> ClientResult<()> {
    match receipt {
        Some(receipt) if receipt.send_status == SendStatus::SendOk => Ok(()),
        Some(receipt) => Err(ClientError::illegal_argument(format!(
            "benchmark feeder send status was {:?}",
            receipt.send_status
        ))),
        None => Err(ClientError::illegal_argument(
            "benchmark feeder send returned no receipt",
        )),
    }
}

pub(super) async fn probe(producer: &DefaultMQProducer, deliveries: &Deliveries, config: &Config) -> ClientResult<()> {
    let probe_until_ready = async {
        loop {
            let probe = tagged_message(&config.topic, &deliveries.tags.matched, READY, b"ready")?;
            require_send_ok(producer.send_with_timeout(probe, config.timeout_ms).await?)?;
            if tokio::time::timeout(Duration::from_secs(1), deliveries.wait_for_probe())
                .await
                .is_ok()
            {
                return deliveries.check_error();
            }
        }
    };
    tokio::time::timeout(Duration::from_millis(config.timeout_ms), probe_until_ready)
        .await
        .map_err(|_| ClientError::illegal_argument("timed out waiting for a consumer readiness message"))?
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn follow_deadlines_keep_fractional_rates_without_per_message_drift() {
        assert_eq!(Duration::ZERO, scheduled_offset(0, 3));
        assert_eq!(Duration::from_nanos(333_333_333), scheduled_offset(1, 3));
        assert_eq!(Duration::from_secs(10), scheduled_offset(30, 3));
    }

    #[tokio::test(start_paused = true)]
    async fn millisecond_timer_jitter_does_not_slow_the_offered_rate() {
        let mut pacer = FollowPacer::new(1_000);
        pacer.admit(0).await.unwrap();
        // Model a scheduler waking once every three ticks. The three due sends must
        // use their original slots so that each cycle still offers 1,000 messages/s.
        for tick in 0..10 {
            tokio::time::advance(Duration::from_millis(3)).await;
            for slot in 1..=3 {
                pacer.admit(tick * 3 + slot).await.unwrap();
            }
        }
        assert_eq!(pacer.resets, 0);
        assert_eq!(pacer.last - pacer.first, Duration::from_millis(30));
    }

    #[tokio::test(start_paused = true)]
    async fn recovering_from_backpressure_does_not_release_overdue_sends_in_a_burst() {
        let mut pacer = FollowPacer::new(100);
        pacer.admit(0).await.unwrap();
        tokio::time::advance(Duration::from_secs(1)).await;
        pacer.admit(1).await.unwrap();
        let resumed = pacer.last;
        pacer.admit(2).await.unwrap();
        assert_eq!(pacer.resets, 1);
        assert!(pacer.last - resumed >= Duration::from_millis(10));
    }

    #[test]
    fn feeder_writes_a_portable_sequence_without_changing_the_payload_size() {
        let message = tagged_message("topic", "Bench-run", "42", &[0xab; 1024]).unwrap();
        assert_eq!(message.tags(), Some("Bench-run"));
        assert_eq!(message.properties().get(SEQUENCE), Some("42"));
        assert_eq!(message.body_slice(), &[0xab; 1024]);
    }
}
