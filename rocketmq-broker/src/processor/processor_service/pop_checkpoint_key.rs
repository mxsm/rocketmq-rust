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

use cheetah_string::CheetahString;
use rocketmq_store::AckMessage;
use rocketmq_store::PopCheckPoint;

/// Identity shared by buffered and persisted POP records. Compare the fields
/// independently: queue 1 at offset 23 and queue 12 at offset 3 can share a POP time.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub(super) struct PopCheckpointKey {
    topic: CheetahString,
    group: CheetahString,
    queue_id: i32,
    start_offset: i64,
    pop_time: i64,
    broker_name: CheetahString,
}

impl PopCheckpointKey {
    pub(super) fn from_checkpoint(point: &PopCheckPoint) -> Self {
        Self {
            topic: point.topic.clone(),
            group: point.cid.clone(),
            queue_id: point.queue_id,
            start_offset: point.start_offset,
            pop_time: point.pop_time,
            broker_name: point.broker_name.clone().unwrap_or_default(),
        }
    }

    pub(super) fn from_ack(ack: &dyn AckMessage) -> Self {
        Self {
            topic: ack.topic().clone(),
            group: ack.consumer_group().clone(),
            queue_id: ack.queue_id(),
            start_offset: ack.start_offset(),
            pop_time: ack.pop_time(),
            broker_name: ack.broker_name().clone(),
        }
    }
}

// Keep the legacy concatenation for diagnostics only.
impl std::fmt::Display for PopCheckpointKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{}{}{}{}{}{}",
            self.topic, self.group, self.queue_id, self.start_offset, self.pop_time, self.broker_name
        )
    }
}
