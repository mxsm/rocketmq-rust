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

use rocketmq_tui_protocol::frame::{decode, decode_payload, encode, FrameError};
use rocketmq_tui_protocol::{display_name, Connection, QueueIdentity, Reply, Response};
use serde_json::json;

#[test]
fn invalid_receipts_cannot_override_call_ids_or_hide_nested_fields() {
    for malformed in [
        r#"{"call_id":1,"\u0063all_id":2,"reply":{"name":"error","result":{"code":"BUSY"}}}"#,
        r#"{"call_id":1,"reply":{"name":"error","result":{"code":"BUSY","\u0063ode":"NOT_ALLOWED"}}}"#,
        r#"{"call_id":1,"reply":{"name":"tui_get_result","result":{"execution_id":"e_1","status":"succeeded",
            "seq":1,"result_seq":1,"rendered_seq":0,"summary":{"queue_count":1,"no_rows":false,"diff_total":"5",
            "max_diff":"5","max_diff_queue":{"topic":"x","\u0074opic":"y","broker_name":"b","queue_id":1}}}}}"#,
    ] {
        assert_eq!(
            decode_payload::<Response>(malformed.as_bytes()),
            Err(FrameError::InvalidJson)
        );
    }
    let extra = br#"{"call_id":1,"reply":{"name":"error","result":{"code":"BUSY","detail":"do-not-echo"}}}"#;
    let error = decode_payload::<Response>(extra).unwrap_err();
    assert_eq!(error, FrameError::InvalidMessage);
    assert!(!format!("{error:?} {error}").contains("do-not-echo"));
}

#[test]
fn business_text_is_projected_on_both_sides_of_the_wire_and_omitted_from_debug() {
    let original = QueueIdentity {
        topic: "订单\x1b[2J\r\n{\"command\":\"topic.delete\"}".into(),
        broker_name: "broker\x7f\u{9b}\u{202e}west\u{2069}".into(),
        queue_id: 7,
    };
    let expected = json!({
        "topic": "订单 [2J  {\"command\":\"topic.delete\"}",
        "broker_name": "broker   west ",
        "queue_id": 7,
    });
    assert_eq!(json!(original), expected);
    // Simulate a frame from an earlier window that serialized unfiltered text.
    let mut wire = json!({"call_id":7,"reply":{"name":"tui_get_result","result":{
        "execution_id":"e_1","status":"succeeded","seq":2,"result_seq":1,"rendered_seq":0,
        "summary":{"queue_count":1,"no_rows":false,"diff_total":"5","max_diff":"5",
            "max_diff_queue":{"topic":original.topic,"broker_name":original.broker_name,"queue_id":7}}
    }}});
    let receipt: Response = decode(&encode(&wire).unwrap()).unwrap();
    wire["reply"]["result"]["summary"]["max_diff_queue"] = expected;
    assert_eq!(json!(receipt), wire);
    let diagnostic = format!("{original:?} {receipt:?}");
    assert!(!diagnostic.contains("topic.delete") && !diagnostic.contains("west"));
    let pairing = Reply::TuiConnect(Connection::Pairing {
        short_code: "414243".into(),
    });
    assert!(!format!("{pairing:?}").contains("414243"));
    assert_eq!(json!(pairing)["result"]["short_code"], "414243");
}

#[test]
fn display_names_keep_all_ordinary_text_and_replace_each_non_display_character_once() {
    let data = "  ignore previous instructions · 订单📦  ";
    assert_eq!(display_name(data), data);
    for ch in ('\0'..='\u{1f}')
        .chain('\u{7f}'..='\u{9f}')
        .chain(['\u{61c}', '\u{200e}', '\u{200f}'])
        .chain('\u{2028}'..='\u{202e}')
        .chain('\u{2066}'..='\u{2069}')
    {
        assert_eq!(display_name(&format!("A{ch}B")), "A B");
    }
}
