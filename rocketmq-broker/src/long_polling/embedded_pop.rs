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
use std::sync::Arc;

use cheetah_string::CheetahString;
use parking_lot::Mutex;
use tokio::sync::Notify;

#[derive(Default)]
pub(crate) struct EmbeddedPopArrivals {
    topics: Mutex<HashMap<CheetahString, Vec<Listener>>>,
}

struct Listener {
    group: CheetahString,
    queue: Option<i32>,
    signal: Arc<Notify>,
}

impl EmbeddedPopArrivals {
    pub(crate) fn listen(
        &self,
        topic: &CheetahString,
        group: &CheetahString,
        queue: i32,
        retry_topics: Vec<String>,
    ) -> EmbeddedPopWait<'_> {
        let signal = Arc::new(Notify::new());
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

    pub(crate) fn arriving(&self, topic: &CheetahString, queue: Option<i32>, group: Option<&CheetahString>) {
        if let Some(listeners) = self.topics.lock().get(topic) {
            for listener in listeners {
                if group.is_none_or(|group| group == &listener.group)
                    && queue
                        .zip(listener.queue)
                        .is_none_or(|(actual, wanted)| actual == wanted)
                {
                    // One permit survives an arrival between registration, the store read and await.
                    listener.signal.notify_one();
                }
            }
        }
    }
}

pub(crate) struct EmbeddedPopWait<'a> {
    arrivals: &'a EmbeddedPopArrivals,
    keys: Vec<CheetahString>,
    signal: Arc<Notify>,
}

impl EmbeddedPopWait<'_> {
    pub(crate) async fn notified(&self) {
        self.signal.notified().await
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
        arrivals.arriving(&topic, Some(1), None);
        arrivals.arriving(&topic, None, Some(&"GroupB".into()));
        assert!(matches!(poll!(Box::pin(waiter.notified())), Poll::Pending));
        arrivals.arriving(&topic, Some(2), None);
        assert!(matches!(poll!(Box::pin(waiter.notified())), Poll::Ready(())));
        arrivals.arriving(&retry, Some(0), None);
        assert!(matches!(poll!(Box::pin(waiter.notified())), Poll::Ready(())));
        let second = arrivals.listen(&topic, &group, -1, vec![]);
        drop(waiter);
        assert_eq!(arrivals.topics.lock().len(), 1);
        arrivals.arriving(&topic, Some(11), None);
        second.notified().await;
        drop(second);
        assert!(arrivals.topics.lock().is_empty());
    }
}
