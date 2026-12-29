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

//! In-process POP requests wait in their existing dispatch future. Store arrivals only signal
//! those futures; the network deferred registry and its responders retain their own lifetimes.

use std::collections::HashMap;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::sync::OnceLock;
use std::time::Duration;

use cheetah_string::CheetahString;
use parking_lot::Mutex;
use rocketmq_store::ArcMessageFilter;
use tokio::sync::Notify;

#[derive(Default)]
pub(crate) struct EmbeddedPopArrivals {
    topics: Mutex<HashMap<CheetahString, Vec<Listener>>>,
}

struct Listener {
    group: CheetahString,
    queue: Option<i32>,
    signal: Arc<Signal>,
}

#[derive(Default)]
struct Signal {
    notify: Notify,
    // True while the POP waits, false while it reads the store or has already been woken.
    parked: AtomicBool,
    filter: OnceLock<ArcMessageFilter>,
}

impl Signal {
    fn wants(&self, tags_code: Option<i64>) -> bool {
        tags_code.is_none()
            || self
                .filter
                .get()
                .is_none_or(|filter| filter.is_matched_by_consume_queue(tags_code, None))
    }
}

impl EmbeddedPopArrivals {
    pub(crate) fn listen(
        &self,
        topic: &CheetahString,
        group: &CheetahString,
        queue: i32,
        retry_topics: Vec<String>,
    ) -> EmbeddedPopWait<'_> {
        let signal = Arc::new(Signal::default());
        let mut topics = self.topics.lock();
        let mut keys = Vec::with_capacity(1 + retry_topics.len());
        for (key, queue) in std::iter::once((topic.clone(), (queue >= 0).then_some(queue))).chain(
            retry_topics
                .into_iter()
                .map(|topic| (CheetahString::from_string(topic), None)),
        ) {
            topics.entry(key.clone()).or_default().push(Listener {
                group: group.clone(),
                queue,
                signal: Arc::clone(&signal),
            });
            keys.push(key);
        }
        EmbeddedPopWait {
            arrivals: self,
            keys,
            signal,
        }
    }

    pub(crate) fn arriving(
        &self,
        topic: &CheetahString,
        queue: Option<i32>,
        group: Option<&CheetahString>,
        tags_code: Option<i64>,
    ) {
        if let Some(listeners) = self.topics.lock().get(topic) {
            for listener in listeners {
                if group.is_none_or(|group| group == &listener.group)
                    && listener.reads(queue)
                    && listener.signal.wants(tags_code)
                {
                    listener.signal.parked.store(false, Ordering::Relaxed);
                    // One permit survives an arrival between registration, the store read and await.
                    listener.signal.notify.notify_one();
                }
            }
        }
    }

    /// Wakes one waiting POP of the group for messages that are already stored.
    ///
    /// A POP that reads the store at this moment is skipped: it finds these messages itself, or it
    /// waits with a [`BacklogRetry`]. Call this after the queue lock is released, otherwise the woken
    /// POP finds the queue in use.
    pub(crate) fn backlog(&self, topic: &CheetahString, queue: Option<i32>, group: &CheetahString) {
        if let Some(listeners) = self.topics.lock().get(topic) {
            if let Some(listener) = listeners.iter().find(|listener| {
                &listener.group == group
                    && listener.reads(queue)
                    && listener.signal.parked.swap(false, Ordering::Relaxed)
            }) {
                listener.signal.notify.notify_one();
            }
        }
    }
}

impl Listener {
    fn reads(&self, queue: Option<i32>) -> bool {
        queue.zip(self.queue).is_none_or(|(actual, wanted)| actual == wanted)
    }
}

pub(crate) struct EmbeddedPopWait<'a> {
    arrivals: &'a EmbeddedPopArrivals,
    keys: Vec<CheetahString>,
    signal: Arc<Signal>,
}

impl EmbeddedPopWait<'_> {
    /// Keeps the arrival of messages that the filter does not take from ending the wait.
    pub(crate) fn filter_by(&self, filter: &ArcMessageFilter) {
        self.signal.filter.get_or_init(|| Arc::clone(filter));
    }

    pub(crate) async fn notified(&self) {
        self.signal.parked.store(true, Ordering::Relaxed);
        let _parked = Parked(&self.signal.parked);
        self.signal.notify.notified().await
    }
}

struct Parked<'a>(&'a AtomicBool);

impl Drop for Parked<'_> {
    // Also covers a wait that ends for another reason, such as a retry.
    fn drop(&mut self) {
        self.0.store(false, Ordering::Relaxed);
    }
}

/// Paces the retries of a waiting POP that got nothing although its queues hold messages.
///
/// Another POP held the queue lock. No arrival announces these messages again, so the POP has to come
/// back by itself.
#[derive(Default)]
pub(crate) struct BacklogRetry {
    rest: Option<i64>,
    delay: Duration,
}

impl BacklogRetry {
    // The producer tick that replays pending arrivals to the POPs of the network path.
    const MIN_DELAY: Duration = Duration::from_millis(20);
    const MAX_DELAY: Duration = Duration::from_secs(1);

    /// Returns the wait before the next read, or `None` when the queues hold nothing for this POP.
    pub(crate) fn next_delay(&mut self, rest: i64) -> Option<Duration> {
        if rest <= 0 {
            *self = Self::default();
            return None;
        }
        // A shrinking backlog is being consumed or skipped. One that stays may be blocked for long.
        let shrinks = self.rest.is_none_or(|last| rest < last);
        self.delay = if shrinks {
            Self::MIN_DELAY
        } else {
            (self.delay * 2).min(Self::MAX_DELAY)
        };
        self.rest = Some(rest);
        Some(self.delay)
    }
}

impl Drop for EmbeddedPopWait<'_> {
    fn drop(&mut self) {
        let mut topics = self.arrivals.topics.lock();
        for key in &self.keys {
            if let Some(listeners) = topics.get_mut(key) {
                listeners.retain(|listener| !Arc::ptr_eq(&listener.signal, &self.signal));
                if listeners.is_empty() {
                    topics.remove(key);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::task::Poll;

    use super::*;
    use futures::poll;

    #[tokio::test]
    async fn arrival_between_read_and_wait_is_retained_only_for_matching_routes() {
        let arrivals = EmbeddedPopArrivals::default();
        let topic = CheetahString::from_static_str("TopicA");
        let group = CheetahString::from_static_str("GroupA");
        let retry = CheetahString::from_static_str("%RETRY%GroupA+TopicA");
        let waiter = arrivals.listen(&topic, &group, 2, vec![retry.to_string()]);
        arrivals.arriving(&topic, Some(1), None, None);
        arrivals.arriving(&topic, None, Some(&"GroupB".into()), None);
        assert!(matches!(poll!(Box::pin(waiter.notified())), Poll::Pending));
        arrivals.arriving(&topic, Some(2), None, None);
        assert!(matches!(poll!(Box::pin(waiter.notified())), Poll::Ready(())));
        arrivals.arriving(&retry, Some(0), None, None);
        assert!(matches!(poll!(Box::pin(waiter.notified())), Poll::Ready(())));
        let second = arrivals.listen(&topic, &group, -1, vec![]);
        drop(waiter);
        assert_eq!(arrivals.topics.lock().len(), 1);
        arrivals.arriving(&topic, Some(11), None, None);
        second.notified().await;
        drop(second);
        assert!(arrivals.topics.lock().is_empty());
    }

    #[tokio::test]
    async fn only_arrivals_that_the_filter_takes_end_a_wait() {
        struct TagCode(i64);
        impl rocketmq_store::MessageFilter for TagCode {
            fn is_matched_by_consume_queue(&self, code: Option<i64>, _: Option<&rocketmq_store::CqExtUnit>) -> bool {
                code == Some(self.0)
            }

            fn is_matched_by_commit_log(
                &self,
                _: Option<&[u8]>,
                _: Option<&HashMap<CheetahString, CheetahString>>,
            ) -> bool {
                true
            }
        }

        let arrivals = EmbeddedPopArrivals::default();
        let topic = CheetahString::from_static_str("TopicA");
        let waiter = arrivals.listen(&topic, &"GroupA".into(), -1, vec![]);
        waiter.filter_by(&(Arc::new(TagCode(7)) as ArcMessageFilter));
        let mut waiting = Box::pin(waiter.notified());
        for tags_code in [Some(0), Some(6)] {
            arrivals.arriving(&topic, Some(2), None, tags_code);
        }
        assert!(poll!(&mut waiting).is_pending());
        arrivals.arriving(&topic, Some(2), None, Some(7));
        assert!(poll!(&mut waiting).is_ready());
        // A signal without a message, such as the last ack of an ordered queue.
        arrivals.arriving(&topic, None, None, None);
        assert!(poll!(Box::pin(waiter.notified())).is_ready());
    }

    #[tokio::test]
    async fn a_backlog_wakes_one_waiting_pop_of_the_group_at_a_time() {
        let arrivals = EmbeddedPopArrivals::default();
        let topic = CheetahString::from_static_str("TopicA");
        let group = CheetahString::from_static_str("GroupA");
        let reading = arrivals.listen(&topic, &group, -1, vec![]);
        let queue_listener = arrivals.listen(&topic, &group, 1, vec![]);
        let other_group = arrivals.listen(&topic, &"GroupB".into(), -1, vec![]);
        let first = arrivals.listen(&topic, &group, -1, vec![]);
        let second = arrivals.listen(&topic, &group, 2, vec![]);
        let (mut other_queue, mut other_group) =
            (Box::pin(queue_listener.notified()), Box::pin(other_group.notified()));
        let (mut first, mut second) = (Box::pin(first.notified()), Box::pin(second.notified()));
        assert!(poll!(&mut other_queue).is_pending() && poll!(&mut other_group).is_pending());
        assert!(poll!(&mut first).is_pending() && poll!(&mut second).is_pending());

        arrivals.backlog(&topic, Some(2), &group);
        assert!(poll!(&mut first).is_ready());
        assert!(poll!(&mut second).is_pending());
        // The first POP was woken already, so the next call reaches the second one.
        arrivals.backlog(&topic, Some(2), &group);
        assert!(poll!(&mut second).is_ready());

        // A POP that never waited, or no longer waits, is reading the store.
        drop(other_queue);
        arrivals.backlog(&topic, None, &group);
        assert!(poll!(&mut other_group).is_pending());
        assert!(poll!(Box::pin(reading.notified())).is_pending());
        assert!(poll!(Box::pin(queue_listener.notified())).is_pending());
    }

    #[test]
    fn a_waiting_pop_returns_for_a_backlog_and_slows_down_while_it_stays() {
        let mut retry = BacklogRetry::default();
        let mut delay = |rest| retry.next_delay(rest).map(|delay| delay.as_millis());
        assert_eq!(delay(0), None);
        assert_eq!(delay(500), Some(20));
        assert_eq!(delay(400), Some(20));
        assert_eq!(delay(400), Some(40));
        assert_eq!(delay(450), Some(80));
        assert_eq!(delay(440), Some(20));
        for _ in 0..10 {
            delay(440);
        }
        assert_eq!(delay(440), Some(1_000));
        assert_eq!(delay(0), None);
        assert_eq!(delay(500), Some(20));
    }
}
