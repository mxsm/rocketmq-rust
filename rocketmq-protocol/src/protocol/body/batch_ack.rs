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

use base64::display::Base64Display;
use base64::engine::general_purpose::STANDARD;
use base64::Engine;
use bitvec::prelude::BitVec;
use bitvec::prelude::Lsb0;
use cheetah_string::CheetahString;
use serde::de::value::SeqAccessDeserializer;
use serde::de::Error;
use serde::de::SeqAccess;
use serde::de::Visitor;
use serde::Deserialize;
use serde::Deserializer;
use serde::Serialize;
use serde::Serializer;

#[derive(Debug, Serialize, Deserialize)]
pub struct BatchAck {
    #[serde(rename = "c", alias = "consumerGroup")]
    pub consumer_group: CheetahString,

    #[serde(rename = "t", alias = "topic")]
    pub topic: CheetahString,

    #[serde(rename = "r", alias = "retry")]
    pub retry: CheetahString, // "1" if it's retry topic

    #[serde(rename = "so", alias = "startOffset")]
    pub start_offset: i64,

    #[serde(rename = "q", alias = "queueId")]
    pub queue_id: i32,

    #[serde(rename = "rq", alias = "reviveQueueId")]
    pub revive_queue_id: i32,

    #[serde(rename = "pt", alias = "popTime")]
    pub pop_time: i64,

    #[serde(rename = "it", alias = "invisibleTime")]
    pub invisible_time: i64,

    #[serde(rename = "b", alias = "bitSet")]
    pub bit_set: SerializableBitVec,
}

#[derive(Debug)]
pub struct SerializableBitVec(pub BitVec<u64, Lsb0>);

impl Serialize for SerializableBitVec {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        if serializer.is_human_readable() {
            // Java BitSet.toByteArray() uses little-endian bytes without trailing zeros.
            let len = self.0.last_one().map_or(0, |i| i / 8 + 1);
            let mut bytes = vec![0u8; len];
            for i in self.0.iter_ones() {
                bytes[i / 8] |= 1 << (i % 8);
            }
            return serializer.collect_str(&Base64Display::new(&bytes, &STANDARD));
        }
        let slice = bytemuck::cast_slice(self.0.as_raw_slice());
        serializer.serialize_bytes(slice)
    }
}

impl<'de> Deserialize<'de> for SerializableBitVec {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        if deserializer.is_human_readable() {
            deserializer.deserialize_any(BitmapVisitor)
        } else {
            deserializer.deserialize_seq(BitmapVisitor)
        }
    }
}

struct BitmapVisitor;

impl<'de> Visitor<'de> for BitmapVisitor {
    type Value = SerializableBitVec;

    fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("a Base64 batch ACK bitmap or a byte array")
    }

    fn visit_str<E: Error>(self, value: &str) -> Result<Self::Value, E> {
        // Java encodes BitSet.toByteArray() in little-endian order, omitting trailing zero bytes.
        let bytes = STANDARD.decode(value).map_err(E::custom)?;
        let words = bytes
            .chunks(8)
            .map(|chunk| {
                let mut word = [0; 8];
                word[..chunk.len()].copy_from_slice(chunk);
                u64::from_le_bytes(word)
            })
            .collect();
        Ok(SerializableBitVec(BitVec::from_vec(words)))
    }

    fn visit_seq<A: SeqAccess<'de>>(self, seq: A) -> Result<Self::Value, A::Error> {
        // Legacy Rust JSON and binary formats use complete native-endian words.
        let bytes = Vec::<u8>::deserialize(SeqAccessDeserializer::new(seq))?;
        let (chunks, tail) = bytes.as_chunks::<8>();
        if !tail.is_empty() {
            return Err(A::Error::custom("incomplete batch ACK bitmap word"));
        }
        let words = chunks.iter().copied().map(u64::from_ne_bytes).collect();
        Ok(SerializableBitVec(BitVec::from_vec(words)))
    }
}

#[cfg(test)]
mod tests {
    use cheetah_string::CheetahString;

    use super::*;

    #[test]
    fn round_trip_java_batch_ack_bitmap_across_words() {
        use crate::protocol::body::batch_ack_message_request_body::BatchAckMessageRequestBody;
        use crate::protocol::RemotingDeserializable;

        let body = br#"{"acks":[{"b":"IgEAAAAAAAAB","c":"workers","it":15000,"pt":1000,
            "q":1,"r":"0","rq":0,"so":100,"t":"orders"}],"brokerName":"broker-a"}"#;
        let decoded = BatchAckMessageRequestBody::decode(body).unwrap();
        let ack = &decoded.acks[0];
        let offsets: Vec<_> = ack.bit_set.0.iter_ones().map(|i| ack.start_offset + i as i64).collect();
        assert_eq!(offsets, [101, 105, 108, 164]);
        assert_eq!(serde_json::to_value(&decoded).unwrap()["acks"][0]["b"], "IgEAAAAAAAAB");
    }

    #[test]
    fn decode_padded_and_empty_batch_ack_bitmaps() {
        let short: SerializableBitVec = serde_json::from_str(r#""hQ==""#).unwrap();
        assert_eq!(short.0.iter_ones().collect::<Vec<_>>(), [0, 2, 7]);
        let empty: SerializableBitVec = serde_json::from_str(r#""""#).unwrap();
        assert!(empty.0.is_empty());
        let zero = SerializableBitVec(BitVec::from_element(0));
        assert_eq!(serde_json::to_value(zero).unwrap(), "");
        let legacy: SerializableBitVec = serde_json::from_value(serde_json::json!(5u64.to_ne_bytes())).unwrap();
        assert_eq!(legacy.0.iter_ones().collect::<Vec<_>>(), [0, 2]);
        assert!(serde_json::from_str::<SerializableBitVec>(r#""!""#).is_err());
        assert!(serde_json::from_str::<SerializableBitVec>("[1]").is_err());
    }

    #[test]
    fn serde_round_trip_preserves_the_batch_ack() {
        let bit_set = BitVec::from_vec(vec![0u64, 1]);
        let batch_ack = BatchAck {
            consumer_group: CheetahString::from_static_str("group1"),
            topic: CheetahString::from_static_str("topic1"),
            retry: CheetahString::from_static_str("1"),
            start_offset: 100,
            queue_id: 1,
            revive_queue_id: 2,
            pop_time: 123456789,
            invisible_time: 987654321,
            bit_set: SerializableBitVec(bit_set.clone()),
        };

        let encoded = serde_json::to_vec(&batch_ack).expect("serialize batch ACK");
        let decoded: BatchAck = serde_json::from_slice(&encoded).expect("deserialize batch ACK");
        assert_eq!(decoded.consumer_group, batch_ack.consumer_group);
        assert_eq!(decoded.topic, batch_ack.topic);
        assert_eq!(decoded.retry, batch_ack.retry);
        assert_eq!(decoded.start_offset, batch_ack.start_offset);
        assert_eq!(decoded.queue_id, batch_ack.queue_id);
        assert_eq!(decoded.revive_queue_id, batch_ack.revive_queue_id);
        assert_eq!(decoded.pop_time, batch_ack.pop_time);
        assert_eq!(decoded.invisible_time, batch_ack.invisible_time);
        assert_eq!(decoded.bit_set.0, bit_set);
    }
}
