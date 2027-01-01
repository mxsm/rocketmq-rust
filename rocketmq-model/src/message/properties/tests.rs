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
fn one_pass_lookup_equals_single_lookups_for_every_short_text() {
    // Every text of up to seven symbols, alone and across an eight-byte word boundary.
    const SYMBOLS: [char; 4] = ['K', 'U', NAME_VALUE_SEPARATOR, PROPERTY_SEPARATOR];
    let keys = ["K", "U", "", "KU"];
    for length in 0..=7u32 {
        for mut code in 0..4usize.pow(length) {
            let mut text = String::new();
            for _ in 0..length {
                text.push(SYMBOLS[code % 4]);
                code /= 4;
            }
            for text in [text.clone(), format!("K\u{1}\u{e9}\u{2}{text}")] {
                assert_eq!(
                    Properties::get_all_from_text(&text, keys),
                    keys.map(|key| Properties::get_from_text(&text, key)),
                    "{text:?}"
                );
            }
        }
    }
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

fn entries(properties: &Properties) -> HashMap<CheetahString, CheetahString> {
    properties.iter().map(|(k, v)| (k.into(), v.into())).collect()
}

fn lossy_reference(encoded: &[u8]) -> HashMap<CheetahString, CheetahString> {
    String::from_utf8_lossy(encoded)
        .split(PROPERTY_SEPARATOR)
        .filter_map(|entry| entry.split_once(NAME_VALUE_SEPARATOR))
        .filter(|(k, v)| !k.is_empty() && !v.is_empty())
        .map(|(k, v)| (k.into(), v.into()))
        .collect()
}

#[test]
fn stored_text_reads_like_the_eager_lossy_decoder() {
    // A small alphabet with an invalid byte makes separators, duplicates and empty parts frequent.
    const ALPHABET: &[u8] = b"ab\x01\x02\xff";
    let mut state: u64 = 0x2545_f491_4f6c_dd1d;
    let mut next = move || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state
    };
    for _ in 0..5_000 {
        let len = (next() % 24) as usize;
        let encoded: Vec<u8> = (0..len).map(|_| ALPHABET[(next() % 5) as usize]).collect();
        let expected = lossy_reference(&encoded);
        let properties = Properties::from_bytes_lossy(Bytes::from(encoded.clone())).unwrap();
        for key in ["a", "b", "ab", "ba", "aa", "bb", "aab", "c", "", "\u{fffd}"] {
            assert_eq!(
                properties.get(key),
                expected.get(key).map(CheetahString::as_str),
                "key {key:?} in {encoded:?}"
            );
        }
        assert_eq!(entries(&properties), expected, "map of {encoded:?}");
        assert_eq!(properties.len(), expected.len());
        assert_eq!(properties.is_empty(), expected.is_empty());
    }
}

#[test]
fn stored_text_too_long_after_lossy_expansion_is_rejected() {
    let encoded = b"KEY\x01\xffvalue\x02\xfeK\x01v".to_vec();
    let properties = Properties::from_bytes_lossy(Bytes::from(encoded)).unwrap();
    assert_eq!(properties.get("KEY"), Some("\u{fffd}value"));

    // Each invalid byte becomes a three-byte replacement character.
    let mut stored = b"k\x01".to_vec();
    stored.resize(32_767, 0xff);
    assert_eq!(
        Properties::from_bytes_lossy(Bytes::from(stored)).unwrap_err(),
        PropertyError::TooLong
    );
}

#[test]
fn map_entries_become_indexed_properties() {
    let map = HashMap::from([
        (
            CheetahString::from_static_str("TAGS"),
            CheetahString::from_static_str("a"),
        ),
        (CheetahString::from_static_str("EMPTY"), CheetahString::empty()),
    ]);
    let properties = Properties::try_from_map(&map).unwrap();
    assert_eq!(entries(&properties), HashMap::from([("TAGS".into(), "a".into())]));
    assert_eq!(properties.encoded_len(), 7, "encoded key, value and separators");

    let invalid = HashMap::from([(
        CheetahString::from_static_str("K"),
        CheetahString::from_static_str("x\u{2}y"),
    )]);
    assert_eq!(
        Properties::try_from_map(&invalid).unwrap_err(),
        PropertyError::InvalidValue
    );
}

#[test]
fn properties_string_is_an_ordinary_wire_key() {
    let text = "bad-entry\u{2}propertiesString\u{1}first\u{2}propertiesString\u{1}last";
    let mut properties = Properties::from_frame(CheetahText::copy_from_str(text)).unwrap();
    assert_eq!(properties.get("propertiesString"), Some("last"));
    assert!(properties.iter().eq([("propertiesString", "last")]));
    assert_eq!(wire(&properties), text);
    properties.set("propertiesString", "edited").unwrap();
    assert_eq!(properties.freeze().as_bytes(), b"propertiesString\x01edited\x02");
    assert!(properties.remove("propertiesString"));
    assert!(properties.is_empty());
}

#[test]
fn frame_properties_keep_edits_across_detach() {
    let mut properties = Properties::from_frame(CheetahText::copy_from_str("key\u{1}value\u{2}")).unwrap();
    properties.set("overlay", "new").unwrap();
    properties.detach();
    assert_eq!(properties.get("key"), Some("value"));
    assert_eq!(properties.get("overlay"), Some("new"));
}

#[test]
fn protocol_property_keys_include_java_message_const_gaps() {
    assert_eq!(SystemKey::OriginGroup.as_str(), "ORIGIN_GROUP");
    assert_eq!(SystemKey::TransOffset.as_str(), "TRANS_OFFSET");
    assert_eq!(SystemKey::TimerRollLabel.as_str(), "TIMER_ROLL_LABEL");
}

#[test]
fn encoded_entries_match_setting_them_one_by_one() {
    let long = "v".repeat(MAX_TEXT - 40);
    let entry_lists: [&[(&str, &str)]; 4] = [
        &[("MSG_REGION", "DefaultRegion"), ("TRACE_ON", "true")],
        &[("MSG_REGION", ""), ("TRACE_ON", "false")],
        &[("MSG_REGION", "a\u{1}b")],
        &[],
    ];
    for entries in entry_lists {
        let encoded = EncodedProperties::new(entries).unwrap();
        for received in [
            String::new(),
            "KEYS\u{1}k\u{2}".to_owned(),
            "KEYS\u{1}k".to_owned(),
            "MSG_REGION\u{1}client\u{2}KEYS\u{1}k\u{2}".to_owned(),
            "TRACE_ON\u{1}false\u{2}TRACE_ON\u{1}true\u{2}KEYS\u{1}k".to_owned(),
            (0..14).map(|i| format!("key{i}\u{1}{i}\u{2}")).collect(),
            format!("KEYS\u{1}{long}\u{2}"),
            format!("KEYS\u{1}{long}{}\u{2}", "v".repeat(20)),
            format!("MSG_REGION\u{1}{long}{}\u{2}", "v".repeat(20)),
        ] {
            let mut one_by_one = Properties::from_text(received.as_str().into()).unwrap();
            let mut at_once = one_by_one.clone();
            let expected = entries.iter().try_for_each(|(key, value)| one_by_one.set(key, value));
            assert_eq!(at_once.set_encoded(&encoded), expected);
            assert!(wire(&at_once) == wire(&one_by_one), "{entries:?}");
            // The index agrees as well, also after further edits.
            for properties in [&mut one_by_one, &mut at_once] {
                let _ = properties.set("CLUSTER", "c");
                properties.remove("MSG_REGION");
            }
            assert!(at_once.iter().eq(one_by_one.iter()));
            assert_eq!(at_once.get("TRACE_ON"), one_by_one.get("TRACE_ON"));
            assert_eq!(
                at_once.validate_outgoing().is_ok(),
                one_by_one.validate_outgoing().is_ok()
            );
        }
    }
}

#[test]
fn encoded_entries_are_checked_once_up_front() {
    let error = |entries: &[(&str, &str)]| EncodedProperties::new(entries).unwrap_err();
    assert_eq!(error(&[("", "v")]), PropertyError::InvalidName);
    assert_eq!(error(&[("a\u{1}", "v")]), PropertyError::InvalidName);
    assert_eq!(error(&[("a", "1"), ("a", "2")]), PropertyError::InvalidName);
    assert_eq!(error(&[("a", "v\u{2}")]), PropertyError::InvalidValue);
    let longest = "v".repeat(MAX_TEXT - 3);
    assert!(EncodedProperties::new(&[("a", &longest)]).is_ok());
    assert_eq!(error(&[("ab", &longest)]), PropertyError::TooLong);
}
