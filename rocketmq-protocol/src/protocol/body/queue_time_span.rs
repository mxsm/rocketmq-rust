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

use chrono::Datelike;
use chrono::Local;
use chrono::TimeZone;
use chrono::Timelike;
use rocketmq_model::message::MessageQueue;
use serde::Deserialize;
use serde::Serialize;

fn time_millis_to_human_string2(timestamp: i64) -> String {
    Local
        .timestamp_millis_opt(timestamp)
        .single()
        .or_else(|| Local.timestamp_millis_opt(0).single())
        .map(|value| {
            format!(
                "{:04}-{:02}-{:02} {:02}:{:02}:{:02},{:03}",
                value.year(),
                value.month(),
                value.day(),
                value.hour(),
                value.minute(),
                value.second(),
                value.timestamp_subsec_millis()
            )
        })
        .unwrap_or_default()
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all(serialize = "camelCase"))]
pub struct QueueTimeSpan {
    #[serde(alias = "messageQueue")]
    pub message_queue: Option<MessageQueue>,
    #[serde(alias = "minTimeStamp")]
    pub min_time_stamp: i64,
    #[serde(alias = "maxTimeStamp")]
    pub max_time_stamp: i64,
    #[serde(alias = "consumeTimeStamp")]
    pub consume_time_stamp: i64,
    #[serde(alias = "delayTime")]
    pub delay_time: i64,
}

impl QueueTimeSpan {
    pub fn get_message_queue(&self) -> Option<MessageQueue> {
        self.message_queue.clone()
    }

    pub fn set_message_queue(&mut self, message_queue: MessageQueue) {
        self.message_queue = Some(message_queue);
    }

    pub fn get_min_time_stamp(&self) -> i64 {
        self.min_time_stamp
    }

    pub fn set_min_time_stamp(&mut self, min_time_stamp: i64) {
        self.min_time_stamp = min_time_stamp;
    }

    pub fn get_max_time_stamp(&self) -> i64 {
        self.max_time_stamp
    }

    pub fn set_max_time_stamp(&mut self, max_time_stamp: i64) {
        self.max_time_stamp = max_time_stamp;
    }

    pub fn get_consume_time_stamp(&self) -> i64 {
        self.consume_time_stamp
    }

    pub fn set_consume_time_stamp(&mut self, consume_time_stamp: i64) {
        self.consume_time_stamp = consume_time_stamp;
    }

    pub fn get_delay_time(&self) -> i64 {
        self.delay_time
    }

    pub fn set_delay_time(&mut self, delay_time: i64) {
        self.delay_time = delay_time;
    }

    pub fn get_min_time_stamp_str(&self) -> String {
        time_millis_to_human_string2(self.min_time_stamp)
    }

    pub fn get_max_time_stamp_str(&self) -> String {
        time_millis_to_human_string2(self.max_time_stamp)
    }

    pub fn get_consume_time_stamp_str(&self) -> String {
        time_millis_to_human_string2(self.consume_time_stamp)
    }
}

#[cfg(test)]
mod tests {

    use super::*;
    use crate::protocol::body::query_consume_time_span_body::QueryConsumeTimeSpanBody;

    #[test]
    fn decode_java_queue_time_span_in_admin_response() {
        let json = r#"{"consumeTimeSpanSet":[{
            "messageQueue":{"topic":"orders","brokerName":"broker-a","queueId":2},
            "minTimeStamp":1000,"maxTimeStamp":9000,"consumeTimeStamp":5000,"delayTime":4000
        }]}"#;
        let body: QueryConsumeTimeSpanBody = serde_json::from_str(json).unwrap();
        let span = &body.consume_time_span_set[0];
        let queue = span.message_queue.as_ref().unwrap();
        assert_eq!(queue.topic_str(), "orders");
        assert_eq!(queue.broker_name().as_str(), "broker-a");
        assert_eq!(queue.queue_id(), 2);
        assert_eq!(span.min_time_stamp, 1000);
        assert_eq!(span.max_time_stamp, 9000);
        assert_eq!(span.consume_time_stamp, 5000);
        assert_eq!(span.delay_time, 4000);
    }

    #[test]
    fn queue_span_serde_round_trip() {
        let body: QueueTimeSpan = QueueTimeSpan {
            message_queue: Some(MessageQueue::new()),
            min_time_stamp: 1,
            max_time_stamp: 2,
            consume_time_stamp: 3,
            delay_time: 4,
        };

        let json = serde_json::to_string(&body).unwrap();
        assert_eq!(
            json,
            "{\"messageQueue\":{\"topic\":\"\",\"brokerName\":\"\",\"queueId\":0},\"minTimeStamp\":1,\"\
             maxTimeStamp\":2,\"consumeTimeStamp\":3,\"delayTime\":4}"
        );
        let deserialized: QueueTimeSpan = serde_json::from_str(&json).unwrap();
        assert_eq!(deserialized.consume_time_stamp, 3);
        assert_eq!(deserialized.delay_time, 4);
        assert_eq!(deserialized.max_time_stamp, 2);
        assert_eq!(deserialized.min_time_stamp, 1);
        assert_eq!(deserialized.message_queue, Some(MessageQueue::new()),);
    }
    #[test]
    fn queue_span_setters() {
        let mut body: QueueTimeSpan = Default::default();
        body.set_message_queue(MessageQueue::new());
        body.set_min_time_stamp(1);
        body.set_max_time_stamp(2);
        body.set_consume_time_stamp(3);
        body.set_delay_time(4);

        assert_eq!(body.get_consume_time_stamp(), 3);
        assert_eq!(body.get_delay_time(), 4);
        assert_eq!(body.get_max_time_stamp(), 2);
        assert_eq!(body.get_min_time_stamp(), 1);
        assert_eq!(body.get_message_queue(), Some(MessageQueue::new()),);
    }

    #[test]
    fn queue_span_time_str() {
        let body: QueueTimeSpan = QueueTimeSpan {
            message_queue: Some(MessageQueue::new()),
            min_time_stamp: 1,
            max_time_stamp: 2,
            consume_time_stamp: 3,
            delay_time: 4,
        };

        let expected_min = time_millis_to_human_string2(body.get_min_time_stamp());
        let expected_max = time_millis_to_human_string2(body.get_max_time_stamp());
        let expected_consume = time_millis_to_human_string2(body.get_consume_time_stamp());

        assert_eq!(body.get_min_time_stamp_str(), expected_min);
        assert_eq!(body.get_max_time_stamp_str(), expected_max);
        assert_eq!(body.get_consume_time_stamp_str(), expected_consume);
    }
}
