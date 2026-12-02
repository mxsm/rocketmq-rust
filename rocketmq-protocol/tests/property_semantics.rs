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

use std::collections::HashMap;

use bytes::Bytes;
use cheetah_string::CheetahString;
use cheetah_string::CheetahText;
use rocketmq_model::common::message::message_property::MessageProperties;
use rocketmq_model::message::Properties;
use rocketmq_protocol::common::message::message_decoder::message_properties_to_string;
use rocketmq_protocol::common::message::message_decoder::str_to_message_properties;

// Java's MessageDecoder.string2messageProperties takes the first name/value separator
// in each field and overwrites an earlier value when a valid key occurs again.
fn java_parse(text: &str) -> HashMap<&str, &str> {
    text.split('\u{2}')
        .filter_map(|field| field.split_once('\u{1}'))
        .filter(|(name, value)| !name.is_empty() && !value.is_empty())
        .collect()
}

struct Lcg(u64);

impl Lcg {
    fn next(&mut self) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        self.0 >> 33
    }
}

fn assert_properties(properties: &Properties, expected: &HashMap<&str, &str>, input: &str) {
    let mut seen = HashMap::new();
    for (name, value) in properties.iter() {
        assert!(seen.insert(name, value).is_none(), "duplicate {name:?} in {input:?}");
        assert_eq!(properties.get(name), Some(value), "lookup {name:?} in {input:?}");
    }
    assert_eq!(&seen, expected, "iteration {input:?}");
    for name in ["zz", "a", "K", "TAGS", "aé", "NEW", "b"] {
        assert_eq!(
            properties.get(name),
            expected.get(name).copied(),
            "lookup {name:?} in {input:?}"
        );
    }

    let mut encoded = Vec::new();
    properties.encode_into(&mut encoded);
    assert_eq!(encoded.len(), properties.encoded_len());
    assert_eq!(
        &java_parse(std::str::from_utf8(&encoded).unwrap()),
        expected,
        "encode {input:?}"
    );
    let mut frozen = properties.clone();
    assert_eq!(frozen.freeze().as_bytes(), encoded);
    assert_eq!(frozen.iter().collect::<HashMap<_, _>>(), *expected, "freeze {input:?}");
}

#[test]
fn protocol_properties_match_java_semantics() {
    const ALPHABET: [&str; 8] = ["a", "b", "K", "\u{1}", "\u{2}", "é", "x", "TAGS"];
    const KEYS: [&str; 6] = ["a", "b", "K", "TAGS", "NEW", "é"];
    const VALUES: [&str; 5] = ["v", "w", "", "é", "longer-value"];
    let mut rng = Lcg(42);
    // Keep the original corpus stable as mutations are added.
    let mut mutations = Lcg(2026);

    for _ in 0..200_000 {
        let len = rng.next() % 12;
        let input: String = (0..len)
            .map(|_| ALPHABET[(rng.next() % ALPHABET.len() as u64) as usize])
            .collect();
        let expected = java_parse(&input);
        let decoded = str_to_message_properties(Some(&input));
        let decoded_view: HashMap<_, _> = decoded
            .iter()
            .map(|(key, value)| (key.as_str(), value.as_str()))
            .collect();
        assert_eq!(decoded_view, expected, "decode {input:?}");

        let encoded = message_properties_to_string(&decoded);
        assert_eq!(java_parse(encoded.as_str()), expected, "encode {input:?}");
        assert_eq!(
            str_to_message_properties(Some(encoded.as_str())),
            decoded,
            "round trip {input:?}"
        );

        let mut properties = Properties::from_text(CheetahString::from_slice(&input)).unwrap();
        let frame = Properties::from_frame(CheetahText::copy_from_str(&input)).unwrap();
        for received in [&properties, &frame] {
            assert_properties(received, &expected, &input);
            let mut raw = Vec::new();
            received.encode_into(&mut raw);
            assert_eq!(raw, input.as_bytes(), "pass-through {input:?}");
        }

        let mut facade = MessageProperties::from_frame_bytes(Bytes::copy_from_slice(input.as_bytes()));
        assert_eq!(facade.iter().collect::<HashMap<_, _>>(), expected);
        let mut fresh = Properties::new();
        let mut fresh_model = HashMap::new();
        let mut model = expected;
        for _ in 0..6 {
            let key = KEYS[(mutations.next() % KEYS.len() as u64) as usize];
            let value = VALUES[(mutations.next() % VALUES.len() as u64) as usize];
            if mutations.next().is_multiple_of(3) {
                let previous = model.remove(key);
                assert_eq!(properties.remove(key), previous.is_some());
                assert_eq!(facade.remove(key).as_deref(), previous);
                assert_eq!(fresh.remove(key), fresh_model.remove(key).is_some());
            } else {
                properties.set(key, value).unwrap();
                facade.try_put(key.into(), value.into()).unwrap();
                fresh.set(key, value).unwrap();
                if value.is_empty() {
                    model.remove(key);
                    fresh_model.remove(key);
                } else {
                    model.insert(key, value);
                    fresh_model.insert(key, value);
                }
            }
            assert_properties(&properties, &model, &input);
            assert_eq!(facade.iter().collect::<HashMap<_, _>>(), model);
            assert_eq!(facade.get_str(key), model.get(key).copied());
        }
        assert_properties(&fresh, &fresh_model, "<fresh>");
    }
}
