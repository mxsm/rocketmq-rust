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

use serde::Deserialize;
use serde::Serialize;

use crate::protocol::fastjson::decode_with_numeric_keys;
use crate::protocol::DataVersion;

/// Delay offsets of a Broker, as answered to a `GetAllDelayOffset` request.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DelayOffsetBody {
    /// Consumed offset for each delay level.
    pub offset_table: Option<HashMap<i32, i64>>,
    pub data_version: Option<DataVersion>,
}

impl DelayOffsetBody {
    /// Decodes delay offsets, including Java Fastjson replies with unquoted delay levels.
    ///
    /// # Errors
    ///
    /// Returns a decoding error if the response cannot be read as a delay offset table.
    pub fn decode(bytes: &[u8]) -> rocketmq_error::Result<Self> {
        decode_with_numeric_keys(bytes)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::DelayOffsetBody;

    #[test]
    fn decode_java_delay_offsets_with_unquoted_levels() {
        let body = br#"{"dataVersion":{"counter":7,"stateVersion":0,"timestamp":1700000000000},"offsetTable":{1:10,18:9223372036854775807}}"#;
        let decoded = DelayOffsetBody::decode(body).unwrap();
        assert_eq!(decoded.offset_table, Some(HashMap::from([(1, 10), (18, i64::MAX)])));
        assert!(decoded.data_version.is_some());
    }

    #[test]
    fn decode_delay_offsets_with_quoted_levels() {
        let decoded = DelayOffsetBody::decode(br#"{"offsetTable":{"1":10,"2":20}}"#).unwrap();
        assert_eq!(decoded.offset_table, Some(HashMap::from([(1, 10), (2, 20)])));
        assert!(decoded.data_version.is_none());
    }

    #[test]
    fn decode_rejects_malformed_delay_offsets() {
        assert!(DelayOffsetBody::decode(br#"{"offsetTable":{1:10"#).is_err());
        assert!(DelayOffsetBody::decode(br#"{"offsetTable":{1:"ten"}}"#).is_err());
    }
}
