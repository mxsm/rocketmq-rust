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

#[test]
fn protocol_properties_match_java_semantics() {
    const ALPHABET: [&str; 8] = ["a", "b", "K", "\u{1}", "\u{2}", "é", "x", "TAGS"];
    let mut rng = Lcg(42);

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
    }
}
