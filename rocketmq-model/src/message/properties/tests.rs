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

use super::*;

fn wire(properties: &Properties) -> String {
    let mut bytes = Vec::new();
    properties.encode_into(&mut bytes);
    assert_eq!(bytes.len(), properties.encoded_len());
    String::from_utf8(bytes).unwrap()
}

#[test]
fn malformed_and_duplicate_entries_have_distinct_wire_and_read_views() {
    let text = "empty\u{1}\u{2}\u{1}value\u{2}broken\u{2}A\u{1}old\u{2}é\u{1}雪\u{2}A\u{1}new\u{1}part";
    let mut properties = Properties::from_text(text.into()).unwrap();
    assert_eq!(wire(&properties), text);
    assert_eq!(
        properties.iter().collect::<Vec<_>>(),
        [("é", "雪"), ("A", "new\u{1}part")]
    );
    properties.set("B", "tail").unwrap();
    assert_eq!(wire(&properties), format!("{text}\u{2}B\u{1}tail\u{2}"));
    properties.remove_base_where(|key| key == "A" || key == "B");
    assert_eq!(properties.iter().collect::<Vec<_>>(), [("é", "雪"), ("B", "tail")]);
    assert_eq!(wire(&properties), "é\u{1}雪\u{2}B\u{1}tail\u{2}");
}

#[test]
fn rejected_writes_preserve_original_bytes_and_both_property_views() {
    let frame = format!("k\u{1}{}", "x".repeat(MAX_TEXT - 2));
    let mut properties = Properties::from_frame(CheetahText::copy_from_str(&frame)).unwrap();
    assert_eq!(properties.set("n", "v"), Err(PropertyError::TooLong));
    assert_eq!(
        properties.set("k", &"v".repeat(MAX_TEXT - 2)),
        Err(PropertyError::TooLong)
    );
    assert_eq!(wire(&properties), frame);
    assert_eq!(properties.get("k"), Some(&frame[2..]));
    // Replacing the large received entry can reclaim its bytes. The new value remains a tail entry.
    properties.set("k", "small").unwrap();
    properties.remove_base_where(|_| true);
    assert_eq!(properties.get("k"), Some("small"));
    assert_eq!(properties.freeze().as_str(), "k\u{1}small\u{2}");

    let mut outgoing = Properties::new();
    outgoing.set("k", &"v".repeat(MAX_TEXT - 3)).unwrap();
    assert_eq!(outgoing.encoded_len(), MAX_TEXT);
    assert_eq!(
        outgoing.set("k", &"v".repeat(MAX_TEXT - 2)),
        Err(PropertyError::TooLong)
    );
    assert!(outgoing.remove("k"));
    assert!(wire(&outgoing).is_empty());
}

#[test]
fn separator_join_counts_towards_maximum_wire_text() {
    let make = |len| Properties::from_text(CheetahString::from_string("x".repeat(len))).unwrap();
    let mut fits = make(MAX_TEXT - 5);
    fits.set("k", "v").unwrap();
    assert_eq!(fits.freeze().len(), MAX_TEXT);
    assert_eq!(fits.get("k"), Some("v"));
    let mut too_long = make(MAX_TEXT - 4);
    assert_eq!(too_long.set("k", "v"), Err(PropertyError::TooLong));
    assert_eq!(too_long.encoded_len(), MAX_TEXT - 4);
    assert!(matches!(
        Properties::from_text(CheetahString::from_string("é".repeat(32_768))),
        Err(PropertyError::TooLong)
    ));
    assert!(matches!(
        Properties::from_frame(CheetahText::from("é".repeat(32_768))),
        Err(PropertyError::TooLong)
    ));
}

#[test]
fn near_limit_compaction_preserves_tail_and_can_shift_surviving_base_spans() {
    let text = format!("a\u{1}one\u{2}b\u{1}{}\u{2}c\u{1}three", "x".repeat(MAX_TEXT - 30));
    let mut properties = Properties::from_text(CheetahString::from_string(text)).unwrap();
    properties.set("d", "four").unwrap();
    assert!(properties.remove("b"));
    properties.set("e", &"y".repeat(1000)).unwrap();
    properties.remove_base_where(|_| true);
    assert_eq!(properties.get("d"), Some("four"));
    assert_eq!(properties.get("e").unwrap().len(), 1000);
    assert!(properties.get("a").is_none());
    assert!(properties.get("c").is_none());
}

#[test]
fn iteration_keeps_distinct_colliding_keys_at_their_last_positions() {
    // "costarring" and "liquid" have the same full 32-bit FNV-1a hash (0x5e4daa9d).
    let text = "costarring\u{1}first\u{2}liquid\u{1}old\u{2}costarring\u{1}last\u{2}x\u{1}keep\u{2}liquid\u{1}new";
    let properties = Properties::from_frame(CheetahText::from(text)).unwrap();
    assert_eq!(
        properties.iter().collect::<Vec<_>>(),
        [("costarring", "last"), ("x", "keep"), ("liquid", "new")]
    );
}

#[test]
fn index_spill_and_duplicate_masks_keep_last_occurrences_in_order() {
    // The final duplicate makes the wire count one greater than the number of unique keys.
    for count in [11, 12, 13, 63, 64, 65, 128] {
        let text: String = (0..count).map(|i| format!("key{i}\u{1}v{i}\u{2}")).collect();
        let mut props = Properties::from_frame(CheetahText::from(format!("{text}key0\u{1}last"))).unwrap();
        props.detach();
        assert_eq!(props.iter().count(), count);
        assert_eq!(props.iter().last(), Some(("key0", "last")));
        assert_eq!(props.get("key0"), Some("last"));
        props.set("new", "tail").unwrap();
        assert_eq!(props.get("key0"), Some("last"));
        assert_eq!(props.get("new"), Some("tail"));
        props.freeze();
        assert_eq!(props.get("key0"), Some("last"));
        assert!(props.remove("new"));
        assert!(props.remove("key0"));
        assert!(props.get("key0").is_none());
        assert_eq!(props.iter().count(), count - 1);
        assert_eq!(props.get("key1"), Some("v1"));
    }
}

#[test]
fn user_names_and_values_cannot_introduce_reserved_fields() {
    for name in ["", "bad\u{1}", "bad\u{2}", "__LITE_TOPIC", "TRACE_CONTEXT"] {
        assert_eq!(UserKey::new(name), Err(PropertyError::InvalidName));
    }
    for key in SystemKey::VARIANTS {
        assert_eq!(UserKey::new(key.as_str()), Err(PropertyError::InvalidName));
    }
    let mut properties = Properties::new();
    let user = UserKey::new("订阅者").unwrap();
    properties.set_user(&user, "value").unwrap();
    for value in ["x\u{2}TAGS\u{1}spoof", "x\u{1}y"] {
        assert_eq!(properties.set_user(&user, value), Err(PropertyError::InvalidValue));
        assert_eq!(properties.get(&user), Some("value"));
    }
    properties.set_user(&user, "").unwrap();
    assert_eq!(properties.get(&user), None);
    assert_eq!(properties.set("", "v"), Err(PropertyError::InvalidName));
    properties.set(SystemKey::Tags, "TagA").unwrap();
    assert_eq!(properties.tags(), Some("TagA"));
}

#[test]
fn producer_validation_uses_only_visible_user_values() {
    let mut received =
        Properties::from_frame(CheetahText::from_static("app\u{1}x\u{1}y\u{2}TAGS\u{1}a\u{1}b\u{2}")).unwrap();
    assert_eq!(received.get("app"), Some("x\u{1}y"));
    assert_eq!(received.validate_outgoing().unwrap_err(), PropertyError::InvalidValue);
    received.set("app", "replacement").unwrap();
    assert!(received.validate_outgoing().is_ok());
    assert_eq!(received.tags(), Some("a\u{1}b"));

    let shadowed = Properties::from_text("app\u{1}x\u{1}y\u{2}app\u{1}last".into()).unwrap();
    assert!(shadowed.validate_outgoing().is_ok());

    let mut built = Properties::new();
    built.set("app", "x\u{1}y").unwrap();
    assert_eq!(built.validate_outgoing().unwrap_err(), PropertyError::InvalidValue);
    built.freeze();
    assert!(built.remove("app"));
    built.set(SystemKey::Tags, "a\u{1}b").unwrap();
    assert!(built.validate_outgoing().is_ok());
}
