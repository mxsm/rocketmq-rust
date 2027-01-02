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

//! Transfer the Topic table separately so ACL updates and unchanged polls
//! retain their small payloads. Both snapshots share a single ACK fence.

use rocketmq_protocol::protocol::DataVersion;
use serde::Deserialize;
use serde::Serialize;

use super::AuthSync;
use super::State;
use super::Term;

#[derive(Clone, Copy, Deserialize, Serialize)]
pub(super) enum SnapshotRequest {
    Metadata,
    Topics(u64),
}

#[derive(Clone)]
pub(super) struct TopicStamp {
    pub(super) term: Term,
    pub(super) revision: u64,
    pub(super) versions: (DataVersion, DataVersion),
}

impl TopicStamp {
    pub(super) fn matches(&self, term: Term, versions: &(DataVersion, DataVersion)) -> bool {
        self.term == term && self.versions == *versions
    }
}

pub(super) struct TopicPublication {
    pub(super) stamp: TopicStamp,
    bytes: Vec<u8>,
}

impl TopicPublication {
    pub(super) fn response(&self, term: Term, expected: u64) -> Option<Vec<u8>> {
        (self.stamp.term == term && self.stamp.revision == expected).then(|| self.bytes.clone())
    }
}

impl AuthSync {
    pub(super) async fn publish_topics(&self, state: &mut State, term: Term) -> Option<u64> {
        let versions = self.topics.versions().ok()?;
        if let Some(publication) = state.topics.as_ref().filter(|p| p.stamp.matches(term, &versions)) {
            return Some(publication.stamp.revision);
        }

        // Also cover broker-created Topics and version changes outside the admin path.
        // Invalidate before I/O so retries cannot acknowledge a partial write.
        state.topics = None;
        state.published = None;
        self.controller.invalidate_auth_revision();
        self.topics.persist_current().await.ok()?;
        let snapshot = self.topics.capture().ok()?;
        if snapshot.topic_config_serialize_wrapper.data_version != versions.0
            || snapshot.mapping_data_version != versions.1
            || !self.controller.auth_write_authorized(term.epoch)
        {
            return None;
        }
        let bytes = serde_json::to_vec(&snapshot).ok()?;
        let revision = rand::random();
        state.topics = Some(TopicPublication {
            stamp: TopicStamp {
                term,
                revision,
                versions,
            },
            bytes,
        });
        Some(revision)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn topic_response_is_bound_to_one_term_and_publication() {
        let term = Term { master: 1, epoch: 7 };
        let publication = TopicPublication {
            stamp: TopicStamp {
                term,
                revision: 10,
                versions: Default::default(),
            },
            bytes: vec![42],
        };
        assert_eq!(publication.response(term, 10), Some(vec![42]));
        assert!(publication.response(term, 9).is_none());
        assert!(publication.response(Term { epoch: 8, ..term }, 10).is_none());
        assert!(publication.response(Term { master: 2, ..term }, 10).is_none());
    }

    #[test]
    fn a_change_in_either_store_or_term_requires_a_new_snapshot() {
        let term = Term { master: 1, epoch: 7 };
        let versions = (DataVersion::default(), DataVersion::default());
        let stamp = TopicStamp {
            term,
            revision: 10,
            versions: versions.clone(),
        };
        assert!(stamp.matches(term, &versions));
        assert!(!stamp.matches(Term { epoch: 8, ..term }, &versions));
        let mut topics = versions.clone();
        topics.0.next_version_with_timestamp(1, 2);
        assert!(!stamp.matches(term, &topics));
        let mut mappings = versions;
        mappings.1.next_version_with_timestamp(1, 2);
        assert!(!stamp.matches(term, &mappings));
    }
}
