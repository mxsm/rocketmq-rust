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

use std::fmt::Display;

use rocketmq_model::message::StoredMessage;

use crate::consumer::pop_status::PopStatus;

#[derive(Default, Clone)]
pub struct PopResult {
    pub msg_found_list: Option<Vec<StoredMessage>>,
    pub pop_status: PopStatus,
    pub pop_time: u64,
    pub invisible_time: u64,
    pub rest_num: u64,
    /// A record of a found response that the client could not decode, carrying its topic, store
    /// metadata and receipt (`POP_CK`) but no body or properties. Decoding stops there, so the
    /// records after it are offered again after the invisible time. Retrying cannot decode it,
    /// and the Broker revives an unacknowledged record forever, so a consumer should have it
    /// moved to the dead-letter queue and acknowledge it.
    pub undecodable: Option<StoredMessage>,
}

impl Display for PopResult {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "PopResult [popStatus={},msgFoundList={},restNum={}]",
            self.pop_status,
            self.msg_found_list.as_ref().map_or(0, |value| value.len()),
            self.rest_num
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn display_pop_result_counts_messages_and_preserves_status_and_rest_num() {
        for ((pop_status, count, pop_time, invisible_time, rest_num), expected) in [
            (
                (PopStatus::Found, Some(0), 123456789, 1000, 10),
                "PopResult [popStatus=FOUND,msgFoundList=0,restNum=10]",
            ),
            (
                (PopStatus::NoNewMsg, Some(2), 987654321, 2000, 5),
                "PopResult [popStatus=NO_NEW_MSG,msgFoundList=2,restNum=5]",
            ),
            (
                (PopStatus::PollingFull, Some(1), 111111111, 3000, 0),
                "PopResult [popStatus=POLLING_FULL,msgFoundList=1,restNum=0]",
            ),
            (
                (PopStatus::PollingNotFound, Some(0), 222222222, 4000, 20),
                "PopResult [popStatus=POLLING_NOT_FOUND,msgFoundList=0,restNum=20]",
            ),
            (
                (PopStatus::Found, None, 0, 0, 3),
                "PopResult [popStatus=FOUND,msgFoundList=0,restNum=3]",
            ),
        ] {
            let result = PopResult {
                msg_found_list: count.map(|n| vec![StoredMessage::default(); n]),
                pop_status,
                pop_time,
                invisible_time,
                rest_num,
                undecodable: None,
            };
            assert_eq!(result.to_string(), expected);
        }
    }
}
