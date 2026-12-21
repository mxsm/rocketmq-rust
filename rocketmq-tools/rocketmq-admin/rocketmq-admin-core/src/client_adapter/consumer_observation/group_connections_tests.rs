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

use rocketmq_protocol::protocol::body::connection::Connection;
use rocketmq_protocol::protocol::body::consumer_connection::ConsumerConnection;

use super::*;

#[test]
fn online_summary_keeps_the_consumption_mode_without_client_identifiers() {
    let mut reply = ConsumerConnection::new();
    for id in ["first-client", "second-client"] {
        let mut client = Connection::new();
        client.set_client_id(id.into());
        client.set_client_addr("192.0.2.1:10000".into());
        reply.insert_connection(client);
    }
    reply.set_consume_type(ConsumeType::ConsumePop);
    reply.set_message_model(MessageModel::Clustering);
    reply.set_consume_from_where(ConsumeFromWhere::ConsumeFromFirstOffset);
    let summary = connection_summary("broker-a", Ok(ConsumerConnectionRead::Online(reply))).unwrap();
    assert_eq!(
        serde_json::to_value(summary).unwrap(),
        serde_json::json!({
            "state": "online",
            "connection_count": 2,
            "consume_type": "pop",
            "message_model": "clustering",
            "consume_from_where": "first_offset"
        })
    );
}

#[test]
fn omitted_online_metadata_is_unknown_and_offline_metadata_is_absent() {
    let mut reply = ConsumerConnection::new();
    reply.insert_connection(Connection::new());
    let online = connection_summary("broker-a", Ok(ConsumerConnectionRead::Online(reply))).unwrap();
    assert_eq!(online.consume_type, Some(ConsumerConsumeType::Unknown));
    assert_eq!(online.message_model, Some(ConsumerMessageModel::Unknown));
    assert_eq!(online.consume_from_where, Some(ConsumerConsumeFromWhere::Unknown));

    let offline = connection_summary("broker-b", Ok(ConsumerConnectionRead::Offline)).unwrap();
    assert_eq!(
        offline,
        ConsumerConnectionSummary {
            state: ConsumerConnectionState::Offline,
            connection_count: 0,
            consume_type: None,
            message_model: None,
            consume_from_where: None,
        }
    );
}

#[test]
fn a_failed_connection_read_retains_the_broker_and_failure_class() {
    let timeout = CanonicalError::new(&rocketmq_error::CORE_OPERATION_TIMED_OUT);
    let failure = connection_summary("broker-c", Err(timeout)).unwrap_err();
    assert_eq!(failure.source(), AdminQuerySource::ConsumerConnection);
    assert_eq!(failure.logical_target(), "broker-c");
    assert_eq!(failure.code(), AdminQueryFailureCode::Timeout);
}
