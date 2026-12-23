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

//! Map the stable logical keys in checkpoints to Java POSIX object names.
//! Keeping keys relative lets recovery, expiry and deletion use the same
//! catalog after a broker changes the location of its storage root.

use rocketmq_model::consistent_hash::{HashFunction, MD5Hash};
use rocketmq_store_api::{StoreError, StoreOperation};

use crate::store::TieredStoreIdentity;

pub(crate) const INDEX: &str = "rmq_sys_INDEX/0/INDEX";

pub(crate) fn component(value: &str) -> bool {
    !matches!(value, "" | "." | "..") && !value.contains(['/', '\\', ':', '\0'])
}

pub(crate) fn namespace(identity: &TieredStoreIdentity) -> Result<String, StoreError> {
    let cluster = &identity.cluster_name;
    let broker = &identity.broker_name;
    if !component(cluster) || !component(broker) {
        return Err(crate::error::request_invalid(StoreOperation::Start));
    }
    Ok(format!("{:08x}_{cluster}/{broker}", MD5Hash.hash(cluster)))
}

pub(crate) fn offset_name(offset: u64) -> String {
    format!("{:08x}{offset:020}", MD5Hash.hash(&offset.to_string()))
}

pub(crate) fn index_key(key: &str) -> bool {
    key == "tiered_index_file"
        || key.strip_prefix("tiered_index_file/").is_some()
        || (key.len() == 41
            && key.as_bytes()[20] == b'-'
            && key.as_bytes()[..20]
                .iter()
                .chain(&key.as_bytes()[21..])
                .all(u8::is_ascii_digit))
}

pub(crate) fn segment(key: &str) -> Option<(&str, i32, &'static str, u64)> {
    let mut parts = key.split('/');
    let topic = parts.next()?;
    let id = parts.next()?;
    let queue = id.parse::<i32>().ok()?;
    let kind = match parts.next()? {
        "commitlog" => "COMMIT_LOG",
        "consumequeue" => "CONSUME_QUEUE",
        _ => return None,
    };
    let name = parts.next()?;
    let offset = name.parse::<u64>().ok()?;
    (parts.next().is_none()
        && component(topic)
        && queue >= 0
        && id == queue.to_string()
        && name == format!("{offset:020}"))
    .then_some((topic, queue, kind, offset))
}

pub(crate) fn encode(prefix: &str, key: &str) -> String {
    if let Some((topic, id, kind, offset)) = segment(key) {
        return format!("{prefix}/{topic}/{id}/{kind}/{}", offset_name(offset));
    }
    // A user topic named "index" is distinct from the shared index.
    if let Some(path) = key.strip_prefix("index/").filter(|name| index_key(name)) {
        return format!("{prefix}/{INDEX}/{path}");
    }
    format!("{prefix}/{key}")
}

pub(crate) fn decode(prefix: &str, key: &str) -> Option<String> {
    let relative = key.strip_prefix(prefix)?.strip_prefix('/')?;
    if let Some(index) = relative.strip_prefix(INDEX).and_then(|name| name.strip_prefix('/')) {
        return index_key(index).then(|| format!("index/{index}"));
    }
    let mut parts = relative.split('/');
    let topic = parts.next()?;
    let queue = parts.next()?;
    let kind = match parts.next()? {
        "COMMIT_LOG" => "commitlog",
        "CONSUME_QUEUE" => "consumequeue",
        _ => return None,
    };
    let base = parts.next()?.get(8..)?.parse::<u64>().ok()?;
    let logical = format!("{topic}/{queue}/{kind}/{base:020}");
    (encode(prefix, &logical) == key).then_some(logical)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn layout_java_golden_names() {
        // Apache RocketMQ 5.5.1, MessageStoreUtilTest (getHashTest,
        // filePathTest, offset2FileNameTest and indexServicePathTest).
        let ns = namespace(&TieredStoreIdentity {
            cluster_name: "TieredStorageDailyTest".into(),
            broker_name: "BrokerName".into(),
        })
        .unwrap();
        assert_eq!(ns, "161c08ff_TieredStorageDailyTest/BrokerName");
        assert_eq!(offset_name(0), "cfcd208400000000000000000000");
        assert_eq!(offset_name(4_294_937_144), "b10da56800000000004294937144");
        for (logical, physical) in [
            (
                "topicName/2/commitlog/00000000000000000000",
                "topicName/2/COMMIT_LOG/cfcd208400000000000000000000",
            ),
            (
                "topicName/2/consumequeue/00000000004294937144",
                "topicName/2/CONSUME_QUEUE/b10da56800000000004294937144",
            ),
            (
                "index/tiered_index_file/manifest",
                "rmq_sys_INDEX/0/INDEX/tiered_index_file/manifest",
            ),
        ] {
            let full = format!("{ns}/{physical}");
            assert_eq!(encode(&ns, logical), full);
            assert_eq!(decode(&ns, &full).as_deref(), Some(logical));
            assert_eq!(decode("other", &full), None);
        }
        assert!(decode(&ns, &format!("{ns}/orders/2/COMMIT_LOG/0000000000000000000000000000")).is_none());
        for invalid in ["", "..", "a/b", "a\\b", "C:temp"] {
            assert!(namespace(&TieredStoreIdentity {
                cluster_name: "A".into(),
                broker_name: invalid.into()
            })
            .is_err());
        }
    }
}
