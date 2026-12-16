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

use std::collections::BTreeMap;

use serde::de::IgnoredAny;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use super::{decode, decode_payload, encode, payload_len, FrameError};
use crate::limits::MAX_FRAME_BYTES;

#[derive(Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
struct Stamp {
    seq: u64,
    label: String,
}

#[test]
fn length_counts_encoded_bytes_and_integer_types_round_trip() {
    let stamp = Stamp {
        seq: u64::MAX,
        label: "进度".to_owned(),
    };
    let frame = encode(&stamp).unwrap();
    let json = r#"{"seq":18446744073709551615,"label":"进度"}"#;
    assert_eq!(&frame[..4], &(json.len() as u32).to_be_bytes());
    assert_eq!(&frame[4..], json.as_bytes());
    assert_eq!(decode::<Stamp>(&frame).unwrap(), stamp);
    assert_eq!(decode_payload::<Stamp>(json.as_bytes()).unwrap(), stamp);
    let wide = BTreeMap::from([("seq".to_owned(), u128::MAX)]);
    assert_eq!(decode::<BTreeMap<String, u128>>(&encode(&wide).unwrap()), Ok(wide));
}

#[test]
fn validate_header_before_waiting_for_a_body() {
    for len in [0, 65_537, u32::MAX] {
        let header = len.to_be_bytes();
        assert_eq!(payload_len(header), Err(FrameError::InvalidLength));
        assert_eq!(decode::<Value>(&header), Err(FrameError::InvalidLength));
    }
    assert_eq!(payload_len([0, 0, 0, 1]), Ok(1));
    assert_eq!(payload_len([0, 1, 0, 0]), Ok(65_536));
}

#[test]
fn require_exactly_one_complete_frame() {
    let frame = encode(&json!({})).unwrap();
    for end in 0..frame.len() {
        assert_eq!(decode::<Value>(&frame[..end]), Err(FrameError::LengthMismatch));
    }
    assert_eq!(decode::<Value>(&frame.repeat(2)), Err(FrameError::LengthMismatch));
    assert_eq!(decode::<Value>(b"\0\0\0\x02{} "), Err(FrameError::LengthMismatch));
    assert_eq!(decode::<Value>(b"\0\0\0\x03{} "), Ok(json!({})));
}

#[test]
fn size_limit_applies_to_escaped_json_on_both_paths() {
    let mut stamp = Stamp {
        seq: 1,
        label: "a".repeat(MAX_FRAME_BYTES - br#"{"seq":1,"label":""}"#.len()),
    };
    let frame = encode(&stamp).unwrap();
    assert_eq!(frame.len(), MAX_FRAME_BYTES + 4);
    assert_eq!(decode::<Stamp>(&frame).unwrap(), stamp);
    stamp.label.push('a');
    assert_eq!(encode(&stamp), Err(FrameError::InvalidLength));
    stamp.label = "\n".repeat(MAX_FRAME_BYTES / 2);
    assert_eq!(encode(&stamp), Err(FrameError::InvalidLength));
    assert_eq!(decode_payload::<Value>(b""), Err(FrameError::InvalidLength));
    assert_eq!(
        decode_payload::<Value>(&vec![0xff; MAX_FRAME_BYTES + 1]),
        Err(FrameError::InvalidLength)
    );
}

fn raw_frame(payload: &[u8]) -> Vec<u8> {
    let mut frame = (payload.len() as u32).to_be_bytes().to_vec();
    frame.extend_from_slice(payload);
    frame
}

#[test]
fn require_an_object_even_when_the_target_accepts_positional_fields() {
    assert_eq!(decode_payload::<Stamp>(br#"[1,"first"]"#), Err(FrameError::InvalidJson));
    for root in [json!(null), json!(false), json!(7), json!("text"), json!([1, "first"])] {
        let bytes = serde_json::to_vec(&root).unwrap();
        assert_eq!(decode_payload::<Value>(&bytes), Err(FrameError::InvalidJson));
        assert_eq!(decode::<Value>(&raw_frame(&bytes)), Err(FrameError::InvalidJson));
        assert_eq!(encode(&root), Err(FrameError::InvalidJson));
    }
}

#[test]
fn reject_duplicates_before_maps_or_ignored_fields_can_hide_them() {
    for json in [
        r#"{"seq":1,"seq":2}"#,
        r#"{"outer":[{"seq":1,"\u0073eq":2}]}"#,
        r#"{"outer":{"进度":1,"\u8fdb\u5ea6":2}}"#,
    ] {
        assert_eq!(
            decode::<Value>(&raw_frame(json.as_bytes())),
            Err(FrameError::InvalidJson)
        );
        assert_eq!(
            decode_payload::<IgnoredAny>(json.as_bytes()).unwrap_err(),
            FrameError::InvalidJson
        );
    }
    let distinct = br#"{"values":[{"seq":-1,"Seq":true},{"seq":null,"nested":{"seq":0.5}}]}"#;
    assert!(decode_payload::<Value>(distinct).is_ok());
}

#[test]
fn reject_duplicate_keys_emitted_by_flatten() {
    #[derive(Serialize)]
    struct Repeated {
        seq: u64,
        #[serde(flatten)]
        stamp: Stamp,
    }
    let message = Repeated {
        seq: 1,
        stamp: Stamp {
            seq: 2,
            label: String::new(),
        },
    };
    assert_eq!(encode(&message), Err(FrameError::InvalidJson));
}

#[test]
fn reject_bad_utf8_json_trailing_values_and_excessive_depth() {
    for payload in [
        b"{\"a\":\"\xff\"}".as_slice(),
        br#"{"a":"\uD800"}"#,
        b"{",
        b"{} {}",
        b" ",
    ] {
        assert_eq!(decode_payload::<Value>(payload), Err(FrameError::InvalidJson));
    }
    let nested = format!(r#"{{"a":{}0{}}}"#, "[".repeat(512), "]".repeat(512));
    assert_eq!(decode_payload::<Value>(nested.as_bytes()), Err(FrameError::InvalidJson));
}

#[test]
fn typed_errors_never_include_input_or_serde_diagnostics() {
    for input in [
        br#"{"seq":1,"label":"","private_field":true}"#.as_slice(),
        br#"{"seq":"private_value","label":""}"#,
    ] {
        let error = decode_payload::<Stamp>(input).unwrap_err();
        assert_eq!(error, FrameError::InvalidMessage);
        assert!(!format!("{error:?} {error}").contains("private"));
    }
}
