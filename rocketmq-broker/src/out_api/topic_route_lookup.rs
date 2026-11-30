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

use cheetah_string::CheetahString;
use dashmap::DashMap;
use rocketmq_protocol::protocol::route::topic_route_data::TopicRouteData;
use rocketmq_transport::api::ClientMetadata;

/// Tracks successful replies in request-start order while same-topic lookups overlap.
#[derive(Default)]
pub(super) struct TopicRouteLookups {
    topics: DashMap<CheetahString, InFlight>,
}

#[derive(Default)]
struct InFlight {
    started: u64,
    pending: usize,
    latest: Option<(u64, TopicRouteData)>,
}

pub(super) struct TopicRouteLookup<'a> {
    lookups: &'a TopicRouteLookups,
    topic: &'a CheetahString,
    sequence: u64,
}

impl TopicRouteLookups {
    pub(super) fn begin<'a>(&'a self, topic: &'a CheetahString) -> TopicRouteLookup<'a> {
        let mut state = self.topics.entry(topic.clone()).or_default();
        state.started += 1;
        state.pending += 1;
        TopicRouteLookup {
            lookups: self,
            topic,
            sequence: state.started,
        }
    }
}

impl TopicRouteLookup<'_> {
    pub(super) fn apply(self, metadata: &ClientMetadata, route: TopicRouteData) -> TopicRouteData {
        let mut state = self
            .lookups
            .topics
            .get_mut(self.topic)
            .expect("a pending lookup owns this entry");
        // Mapping cleanup also consumes the returned route, so give it the already-applied reply.
        if let Some((_, newer)) = state.latest.as_ref().filter(|(sequence, _)| *sequence > self.sequence) {
            return newer.clone();
        }

        metadata.fresh_topic_route(self.topic, Some(route.clone()));
        if state.pending > 1 {
            state.latest = Some((self.sequence, route.clone()));
        }
        route
    }
}

impl Drop for TopicRouteLookup<'_> {
    fn drop(&mut self) {
        self.lookups.topics.remove_if_mut(self.topic, |_, state| {
            state.pending -= 1;
            state.pending == 0
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dropping_a_newer_lookup_leaves_the_older_reply_usable() {
        let lookups = TopicRouteLookups::default();
        let metadata = ClientMetadata::new();
        let topic = CheetahString::from_static_str("orders");
        let older = lookups.begin(&topic);
        let newer = lookups.begin(&topic);
        drop(newer);
        let route = TopicRouteData {
            order_topic_conf: Some("broker-a:2".into()),
            ..Default::default()
        };
        assert_eq!(older.apply(&metadata, route.clone()), route);
        assert!(lookups.topics.is_empty());
    }
}
