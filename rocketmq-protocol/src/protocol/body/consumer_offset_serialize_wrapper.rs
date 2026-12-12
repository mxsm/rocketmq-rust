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

use cheetah_string::CheetahString;
use serde::Deserialize;
use serde::Serialize;

use crate::protocol::fastjson::decode_with_numeric_keys;
use crate::protocol::DataVersion;

#[derive(Serialize, Deserialize, Debug, Default)]
#[serde(rename_all = "camelCase")]
pub struct ConsumerOffsetSerializeWrapper {
    data_version: DataVersion,
    // Pop mode offset table
    offset_table: HashMap<CheetahString /* topic@group */, HashMap<i32 /* queue id */, i64>>,
}

impl ConsumerOffsetSerializeWrapper {
    /// Decodes a broker offset snapshot whose queue IDs may be unquoted Java Fastjson keys.
    ///
    /// # Errors
    ///
    /// Returns a decoding error if the body cannot be read as a consumer offset snapshot.
    pub fn decode(bytes: &[u8]) -> rocketmq_error::Result<Self> {
        decode_with_numeric_keys(bytes)
    }

    /// Returns a reference to the data_version field.
    pub fn data_version(&self) -> &DataVersion {
        &self.data_version
    }
    /// Sets the data_version field.
    pub fn set_data_version(&mut self, data_version: DataVersion) {
        self.data_version = data_version;
    }
    /// Returns a reference to the offset_table field.
    pub fn offset_table_ref(&self) -> &HashMap<CheetahString, HashMap<i32, i64>> {
        &self.offset_table
    }
    pub fn offset_table(self) -> HashMap<CheetahString, HashMap<i32, i64>> {
        self.offset_table
    }
    /// Returns a mutable reference to the offset_table field.
    pub fn offset_table_mut(&mut self) -> &mut HashMap<CheetahString, HashMap<i32, i64>> {
        &mut self.offset_table
    }
    /// Sets the offset_table field.
    pub fn set_offset_table(&mut self, offset_table: HashMap<CheetahString, HashMap<i32, i64>>) {
        self.offset_table = offset_table;
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;

    #[test]
    fn decode_consumer_offsets_with_java_and_quoted_queue_ids() {
        for body in [
            r#"{"dataVersion":{"counter":2,"stateVersion":0,"timestamp":1234},"offsetTable":{"orders@group-a":{0:123,1:456}}}"#,
            r#"{"dataVersion":{"counter":2,"stateVersion":0,"timestamp":1234},"offsetTable":{"orders@group-a":{"0":123,"1":456}}}"#,
        ] {
            let wrapper = ConsumerOffsetSerializeWrapper::decode(body.as_bytes()).unwrap();
            assert_eq!(wrapper.data_version().counter(), 2);
            assert_eq!(
                wrapper.offset_table_ref()["orders@group-a"],
                HashMap::from([(0, 123), (1, 456)])
            );
        }
    }

    #[test]
    fn decode_rejects_invalid_consumer_offsets_with_java_queue_ids() {
        let body = br#"{"dataVersion":{"counter":2,"stateVersion":0,"timestamp":1234},"offsetTable":{"orders@group-a":{0:"bad"}}}"#;
        assert!(ConsumerOffsetSerializeWrapper::decode(body).is_err());
    }

    #[test]
    fn test_consumer_offset_serialize_wrapper_insert_and_retrieve() {
        let mut wrapper = ConsumerOffsetSerializeWrapper::default();

        let topic_group = CheetahString::from("test_topic@test_group");
        let mut queue_offsets = HashMap::new();
        queue_offsets.insert(0, 100i64);
        queue_offsets.insert(1, 200i64);

        wrapper.offset_table.insert(topic_group.clone(), queue_offsets);

        assert_eq!(wrapper.offset_table.len(), 1);
        assert!(wrapper.offset_table.contains_key(&topic_group));

        let retrieved_offsets = wrapper.offset_table.get(&topic_group).unwrap();
        assert_eq!(retrieved_offsets.get(&0), Some(&100i64));
        assert_eq!(retrieved_offsets.get(&1), Some(&200i64));
    }
}
