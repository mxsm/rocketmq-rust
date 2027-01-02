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

//! Reading the JSON dialect of the Java FastJSON library.

use serde::de::DeserializeOwned;

use crate::protocol::RemotingDeserializable;

/// Decodes a JSON text whose integer object keys may be unquoted, as Java FastJSON writes them.
///
/// # Errors
///
/// Returns the error of the JSON decoder. Its line is the line of the input. In a line with
/// unquoted keys its column also counts the two quotes that were added to each of them.
pub fn from_str<T: DeserializeOwned>(json: &str) -> serde_json::Result<T> {
    serde_json::from_str(json).or_else(|error| match quote_unquoted_numeric_object_keys(json) {
        Some(quoted) => serde_json::from_str(&quoted),
        None => Err(error),
    })
}

pub(super) fn decode_with_numeric_keys<T: DeserializeOwned>(bytes: &[u8]) -> rocketmq_error::Result<T> {
    T::decode(bytes).or_else(|error| {
        let normalized = std::str::from_utf8(bytes)
            .ok()
            .and_then(quote_unquoted_numeric_object_keys)
            .ok_or(error)?;
        T::decode_str(&normalized)
    })
}

/// Quotes signed decimal object keys emitted by Java FastJSON, leaving string literals intact.
pub(super) fn quote_unquoted_numeric_object_keys(input: &str) -> Option<String> {
    let bytes = input.as_bytes();
    let mut output = None;
    let mut last_copied = 0;
    let mut index = 0;
    let mut in_string = false;
    let mut escaped = false;

    while index < bytes.len() {
        let byte = bytes[index];
        if in_string {
            if escaped {
                escaped = false;
            } else if byte == b'\\' {
                escaped = true;
            } else if byte == b'"' {
                in_string = false;
            }
            index += 1;
            continue;
        }

        if byte == b'"' {
            in_string = true;
            index += 1;
            continue;
        }

        if byte == b'{' || byte == b',' {
            let mut key_start = index + 1;
            while key_start < bytes.len() && bytes[key_start].is_ascii_whitespace() {
                key_start += 1;
            }

            let mut digit_start = key_start;
            if digit_start < bytes.len() && bytes[digit_start] == b'-' {
                digit_start += 1;
            }

            if digit_start < bytes.len() && bytes[digit_start].is_ascii_digit() {
                let mut digit_end = digit_start + 1;
                while digit_end < bytes.len() && bytes[digit_end].is_ascii_digit() {
                    digit_end += 1;
                }

                let mut colon_index = digit_end;
                while colon_index < bytes.len() && bytes[colon_index].is_ascii_whitespace() {
                    colon_index += 1;
                }

                if colon_index < bytes.len() && bytes[colon_index] == b':' {
                    let output = output.get_or_insert_with(|| String::with_capacity(input.len() + 8));
                    output.push_str(&input[last_copied..key_start]);
                    output.push('"');
                    output.push_str(&input[key_start..digit_end]);
                    output.push('"');
                    last_copied = digit_end;
                    index = digit_end;
                    continue;
                }
            }
        }

        index += 1;
    }

    let mut output = output?;
    output.push_str(&input[last_copied..]);
    Some(output)
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;

    type Offsets = HashMap<String, HashMap<i32, i64>>;

    #[test]
    fn integer_keys_are_read_with_and_without_quotes() {
        let expected = Offsets::from([("topic@group".to_owned(), HashMap::from([(0, 4211), (-1, 7)]))]);
        for json in [
            r#"{"topic@group": {"0": 4211, "-1": 7}}"#,
            r#"{"topic@group": {0: 4211, -1: 7}}"#,
            r#"{"topic@group":{0:4211,"-1":7}}"#,
        ] {
            assert_eq!(from_str::<Offsets>(json).unwrap(), expected, "{json}");
        }
    }

    #[test]
    fn errors_point_to_the_damaged_line_behind_unquoted_keys() {
        for json in [
            "{\n\"a\": {\n\"0\": 1,\n\"1\": \"x\"\n}\n}",
            "{\n\"a\": {\n0: 1,\n1: \"x\"\n}\n}",
        ] {
            let error = from_str::<Offsets>(json).unwrap_err();
            assert_eq!(error.line(), 4, "{json}");
            assert!(error.is_data(), "{json}");
        }
        assert!(from_str::<Offsets>("{\"a\": {0: 1").unwrap_err().is_eof());
    }
}
