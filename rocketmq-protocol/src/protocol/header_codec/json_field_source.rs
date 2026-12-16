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

use std::collections::HashMap;
use std::fmt;

use bytes::Bytes;
use cheetah_string::CheetahString;
use memchr::memchr;
use serde::de::DeserializeSeed;
use serde::de::MapAccess;
use serde::de::Visitor;
use serde::Deserialize;
use serde::Deserializer;

use super::private::FieldSourceSealed;
use super::text_runs::TextRuns;
use super::HeaderFieldSource;
use crate::HeaderMap;

const FIELD_LENGTH_BYTES: usize = 4;
const ESTIMATED_FIELD_BYTES: usize = 32;
const MIN_INITIAL_PAYLOAD_CAPACITY: usize = 256;
const MAX_INITIAL_MAP_CAPACITY: usize = 1024;

/// A compact, immutable JSON extension-field payload.
///
/// Serde writes decoded key/value text into one length-prefixed byte buffer.
/// This preserves JSON empty strings and duplicate input order without
/// allocating one owned string or hash-table entry per field.
#[derive(Clone)]
pub(crate) struct JsonHeaderFields {
    payload: Bytes,
    entry_count: usize,
    encoding: JsonFieldEncoding,
}

#[derive(Clone, Copy)]
enum JsonFieldEncoding {
    LengthPrefixed,
    CanonicalUnescapedObject,
    UnescapedObject,
}

impl JsonHeaderFields {
    pub(crate) const fn len(&self) -> usize {
        self.entry_count
    }

    pub(crate) fn from_length_prefixed(payload: Vec<u8>, entry_count: usize) -> Self {
        Self {
            payload: Bytes::from(payload),
            entry_count,
            encoding: JsonFieldEncoding::LengthPrefixed,
        }
    }

    pub(crate) fn from_unescaped_object(payload: Bytes, entry_count: usize) -> Self {
        Self {
            payload,
            entry_count,
            encoding: JsonFieldEncoding::UnescapedObject,
        }
    }

    pub(crate) fn from_canonical_unescaped_object(payload: Bytes, entry_count: usize) -> Self {
        Self {
            payload,
            entry_count,
            encoding: JsonFieldEncoding::CanonicalUnescapedObject,
        }
    }

    /// Total decoded key and value bytes when the framing has a fixed size per pair.
    pub(crate) fn text_len_from_framing(&self) -> Option<usize> {
        let framing = match self.encoding {
            JsonFieldEncoding::LengthPrefixed => self.entry_count.checked_mul(2 * FIELD_LENGTH_BYTES)?,
            JsonFieldEncoding::CanonicalUnescapedObject => {
                // Four quotes and a colon per pair, with a comma between adjacent pairs.
                self.entry_count.checked_mul(6)?.saturating_sub(1)
            }
            JsonFieldEncoding::UnescapedObject => return None,
        };
        self.payload.len().checked_sub(framing)
    }

    pub(crate) fn materialize(&self) -> HeaderMap {
        let mut map = HeaderMap::with_capacity(self.entry_count.min(MAX_INITIAL_MAP_CAPACITY));
        for (key, value) in self.iter() {
            map.insert(CheetahString::from_slice(key), CheetahString::from_slice(value));
        }
        map
    }

    fn remove_nullified_fields(self, null_offsets: &HashMap<CheetahString, usize>) -> Self {
        let mut payload = Vec::with_capacity(self.payload.len());
        let mut entry_count = 0usize;
        let mut fields = self.iter();
        loop {
            let start = fields.cursor;
            let Some((key, _)) = fields.next_length_prefixed() else {
                break;
            };
            if null_offsets.get(key).is_some_and(|offset| start < *offset) {
                continue;
            }
            payload.extend_from_slice(&self.payload[start..fields.cursor]);
            entry_count += 1;
        }
        Self::from_length_prefixed(payload, entry_count)
    }

    #[inline]
    fn iter(&self) -> JsonHeaderFieldIter<'_> {
        JsonHeaderFieldIter {
            payload: &self.payload,
            cursor: 0,
            encoding: self.encoding,
            text: TextRuns::new(&self.payload),
        }
    }
}

impl<'de> Deserialize<'de> for JsonHeaderFields {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        deserializer.deserialize_map(JsonHeaderFieldsVisitor)
    }
}

struct JsonHeaderFieldsVisitor;

impl<'de> Visitor<'de> for JsonHeaderFieldsVisitor {
    type Value = JsonHeaderFields;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a JSON object whose extension-field values are scalars or null")
    }

    fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
    where
        A: MapAccess<'de>,
    {
        let initial_capacity = map
            .size_hint()
            .unwrap_or_default()
            .min(MAX_INITIAL_MAP_CAPACITY)
            .saturating_mul(ESTIMATED_FIELD_BYTES)
            .max(MIN_INITIAL_PAYLOAD_CAPACITY);
        let mut payload = Vec::with_capacity(initial_capacity);
        let mut entry_count = 0usize;
        let mut null_offsets = None;

        loop {
            let entry_start = payload.len();
            if map
                .next_key_seed(JsonFieldTextSeed { payload: &mut payload })?
                .is_none()
            {
                break;
            }
            let key_end = payload.len();
            if map
                .next_value_seed(JsonFieldValueSeed { payload: &mut payload })?
                .is_some()
            {
                entry_count = entry_count.saturating_add(1);
            } else {
                let key = std::str::from_utf8(&payload[entry_start + FIELD_LENGTH_BYTES..key_end])
                    .map_err(serde::de::Error::custom)?;
                null_offsets
                    .get_or_insert_with(HashMap::new)
                    .insert(CheetahString::from_slice(key), entry_start);
                payload.truncate(entry_start);
            }
        }

        let fields = JsonHeaderFields::from_length_prefixed(payload, entry_count);
        if let Some(null_offsets) = null_offsets {
            // A null clears earlier duplicates, while later non-null values still win.
            Ok(fields.remove_nullified_fields(&null_offsets))
        } else {
            Ok(fields)
        }
    }
}

struct JsonFieldTextSeed<'a> {
    payload: &'a mut Vec<u8>,
}

impl<'de> DeserializeSeed<'de> for JsonFieldTextSeed<'_> {
    type Value = ();

    fn deserialize<D>(self, deserializer: D) -> Result<Self::Value, D::Error>
    where
        D: Deserializer<'de>,
    {
        deserializer
            .deserialize_str(JsonFieldTextVisitor { payload: self.payload })
            .map(|_| ())
    }
}

struct JsonFieldValueSeed<'a> {
    payload: &'a mut Vec<u8>,
}

impl<'de> DeserializeSeed<'de> for JsonFieldValueSeed<'_> {
    type Value = Option<()>;

    fn deserialize<D>(self, deserializer: D) -> Result<Self::Value, D::Error>
    where
        D: Deserializer<'de>,
    {
        deserializer.deserialize_any(JsonFieldTextVisitor { payload: self.payload })
    }
}

struct JsonFieldTextVisitor<'a> {
    payload: &'a mut Vec<u8>,
}

impl JsonFieldTextVisitor<'_> {
    fn append<E>(self, value: &str) -> Result<Option<()>, E>
    where
        E: serde::de::Error,
    {
        let length = u32::try_from(value.len()).map_err(|_| E::custom("JSON extension-field text exceeds u32"))?;
        let additional = FIELD_LENGTH_BYTES
            .checked_add(value.len())
            .ok_or_else(|| E::custom("JSON extension-field length overflow"))?;
        self.payload.reserve(additional);
        self.payload.extend_from_slice(&length.to_be_bytes());
        self.payload.extend_from_slice(value.as_bytes());
        Ok(Some(()))
    }
}

impl<'de> Visitor<'de> for JsonFieldTextVisitor<'_> {
    type Value = Option<()>;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a JSON extension-field string, number, boolean, or null")
    }

    #[inline]
    fn visit_borrowed_str<E>(self, value: &'de str) -> Result<Self::Value, E>
    where
        E: serde::de::Error,
    {
        self.append(value)
    }

    #[inline]
    fn visit_str<E>(self, value: &str) -> Result<Self::Value, E>
    where
        E: serde::de::Error,
    {
        self.append(value)
    }

    #[inline]
    fn visit_string<E>(self, value: String) -> Result<Self::Value, E>
    where
        E: serde::de::Error,
    {
        self.append(&value)
    }

    #[inline]
    fn visit_i64<E>(self, value: i64) -> Result<Self::Value, E>
    where
        E: serde::de::Error,
    {
        self.append(itoa::Buffer::new().format(value))
    }

    #[inline]
    fn visit_u64<E>(self, value: u64) -> Result<Self::Value, E>
    where
        E: serde::de::Error,
    {
        self.append(itoa::Buffer::new().format(value))
    }

    #[inline]
    fn visit_i128<E>(self, value: i128) -> Result<Self::Value, E>
    where
        E: serde::de::Error,
    {
        self.append(itoa::Buffer::new().format(value))
    }

    #[inline]
    fn visit_u128<E>(self, value: u128) -> Result<Self::Value, E>
    where
        E: serde::de::Error,
    {
        self.append(itoa::Buffer::new().format(value))
    }

    #[inline]
    fn visit_f64<E>(self, value: f64) -> Result<Self::Value, E>
    where
        E: serde::de::Error,
    {
        self.append(&value.to_string())
    }

    #[inline]
    fn visit_bool<E>(self, value: bool) -> Result<Self::Value, E>
    where
        E: serde::de::Error,
    {
        self.append(if value { "true" } else { "false" })
    }

    #[inline]
    fn visit_unit<E>(self) -> Result<Self::Value, E>
    where
        E: serde::de::Error,
    {
        Ok(None)
    }

    #[inline]
    fn visit_none<E>(self) -> Result<Self::Value, E>
    where
        E: serde::de::Error,
    {
        Ok(None)
    }

    #[inline]
    fn visit_some<D>(self, deserializer: D) -> Result<Self::Value, D::Error>
    where
        D: Deserializer<'de>,
    {
        deserializer.deserialize_any(self)
    }
}

impl FieldSourceSealed for JsonHeaderFields {}

impl HeaderFieldSource for JsonHeaderFields {
    #[inline]
    fn visit_fields_while<'a>(&'a self, visitor: &mut dyn FnMut(&'a str, &'a str) -> bool) {
        let mut iter = self.iter();
        match self.encoding {
            JsonFieldEncoding::CanonicalUnescapedObject => {
                while let Some((key, value)) = iter.next_canonical_unescaped_object() {
                    if !visitor(key, value) {
                        break;
                    }
                }
            }
            JsonFieldEncoding::UnescapedObject => {
                while let Some((key, value)) = iter.next_unescaped_object() {
                    if !visitor(key, value) {
                        break;
                    }
                }
            }
            JsonFieldEncoding::LengthPrefixed => {
                while let Some((key, value)) = iter.next_length_prefixed() {
                    if !visitor(key, value) {
                        break;
                    }
                }
            }
        }
    }

    #[inline]
    fn to_header_map(&self) -> HeaderMap {
        self.materialize()
    }
}

struct JsonHeaderFieldIter<'a> {
    payload: &'a [u8],
    cursor: usize,
    encoding: JsonFieldEncoding,
    text: TextRuns<'a>,
}

impl<'a> JsonHeaderFieldIter<'a> {
    #[inline]
    fn take(&mut self, length: usize) -> Option<&'a [u8]> {
        let start = self.cursor;
        let end = start.checked_add(length)?;
        let bytes = self.payload.get(start..end)?;
        self.cursor = end;
        Some(bytes)
    }

    #[inline]
    fn read_u32(&mut self) -> Option<usize> {
        let bytes: [u8; FIELD_LENGTH_BYTES] = self.take(FIELD_LENGTH_BYTES)?.try_into().ok()?;
        Some(u32::from_be_bytes(bytes) as usize)
    }

    #[inline]
    fn read_utf8(&mut self, length: usize) -> Option<&'a str> {
        let start = self.cursor;
        let end = start.checked_add(length)?;
        let text = self.text.text(start, end)?;
        self.cursor = end;
        Some(text)
    }

    #[inline]
    fn skip_json_whitespace(&mut self) {
        while matches!(self.payload.get(self.cursor), Some(b' ' | b'\n' | b'\r' | b'\t')) {
            self.cursor += 1;
        }
    }

    #[inline]
    fn read_unescaped_json_string(&mut self) -> Option<&'a str> {
        self.skip_json_whitespace();
        if self.payload.get(self.cursor).copied()? != b'"' {
            return None;
        }
        self.cursor += 1;
        let start = self.cursor;
        let relative_end = memchr(b'"', self.payload.get(start..)?)?;
        let end = start.checked_add(relative_end)?;
        let value = self.text.text(start, end)?;
        self.cursor = end.checked_add(1)?;
        Some(value)
    }

    #[inline]
    fn next_unescaped_object(&mut self) -> Option<(&'a str, &'a str)> {
        self.skip_json_whitespace();
        if self.cursor >= self.payload.len() {
            return None;
        }
        if self.payload.get(self.cursor) == Some(&b',') {
            self.cursor += 1;
        }
        let key = self.read_unescaped_json_string()?;
        self.skip_json_whitespace();
        if self.payload.get(self.cursor).copied()? != b':' {
            return None;
        }
        self.cursor += 1;
        let value = self.read_unescaped_json_string()?;
        self.skip_json_whitespace();
        Some((key, value))
    }

    #[inline]
    fn next_canonical_unescaped_object(&mut self) -> Option<(&'a str, &'a str)> {
        if self.cursor >= self.payload.len() {
            return None;
        }
        if self.cursor != 0 {
            if self.payload.get(self.cursor).copied()? != b',' {
                return None;
            }
            self.cursor += 1;
        }
        if self.payload.get(self.cursor).copied()? != b'"' {
            return None;
        }
        self.cursor += 1;
        let key_start = self.cursor;
        let key_length = self.canonical_string_length()?;
        self.cursor = self.cursor.checked_add(key_length)?;
        let key_end = self.cursor;
        let value_prefix_end = self.cursor.checked_add(3)?;
        if self.payload.get(self.cursor..value_prefix_end)? != b"\":\"" {
            return None;
        }
        self.cursor = value_prefix_end;
        let value_start = self.cursor;
        let value_length = self.canonical_string_length()?;
        self.cursor = self.cursor.checked_add(value_length)?;
        let value_end = self.cursor;
        self.cursor = self.cursor.checked_add(1)?;
        let key = self.text.text(key_start, key_end)?;
        let value = self.text.text(value_start, value_end)?;
        Some((key, value))
    }

    #[inline(always)]
    fn canonical_string_length(&self) -> Option<usize> {
        memchr(b'"', self.payload.get(self.cursor..)?)
    }

    #[inline]
    fn next_length_prefixed(&mut self) -> Option<(&'a str, &'a str)> {
        if self.cursor >= self.payload.len() {
            return None;
        }
        let key_length = self.read_u32()?;
        let key = self.read_utf8(key_length)?;
        let value_length = self.read_u32()?;
        let value = self.read_utf8(value_length)?;
        Some((key, value))
    }
}

impl<'a> Iterator for JsonHeaderFieldIter<'a> {
    type Item = (&'a str, &'a str);

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        match self.encoding {
            JsonFieldEncoding::CanonicalUnescapedObject => return self.next_canonical_unescaped_object(),
            JsonFieldEncoding::UnescapedObject => return self.next_unescaped_object(),
            JsonFieldEncoding::LengthPrefixed => {}
        }
        self.next_length_prefixed()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nulls_clear_prior_duplicates_and_preserve_later_values() {
        for (object, expected) in [
            (r#"{"key":"old","key":null,"after":""}"#, vec![("after", "")]),
            (r#"{"key":null,"key":"new"}"#, vec![("key", "new")]),
            (
                r#"{"key":"first","other":"kept","key":null,"key":"last","unused":null}"#,
                vec![("other", "kept"), ("key", "last")],
            ),
            (
                r#"{"k\u0065y":"old","key":null,"after":"retained"}"#,
                vec![("after", "retained")],
            ),
            (
                r#"{"key":"first","key":null,"other":"kept","key":"last","key":null}"#,
                vec![("other", "kept")],
            ),
            (r#"{"key":null,"other":null}"#, vec![]),
        ] {
            let fields: JsonHeaderFields = serde_json::from_str(object).unwrap();
            assert_eq!(fields.iter().collect::<Vec<_>>(), expected, "{object}");
            assert_eq!(fields.len(), expected.len(), "{object}");
            let map = fields.materialize();
            assert_eq!(map.len(), expected.len(), "{object}");
            for (key, value) in expected {
                assert_eq!(map.get(key).map(CheetahString::as_str), Some(value), "{object}");
            }
        }
    }

    #[test]
    fn iterates_all_valid_internal_encodings() {
        let mut length_prefixed = Vec::new();
        length_prefixed.extend_from_slice(&3u32.to_be_bytes());
        length_prefixed.extend_from_slice(b"key");
        length_prefixed.extend_from_slice(&5u32.to_be_bytes());
        length_prefixed.extend_from_slice(b"value");
        let fields = [
            JsonHeaderFields::from_length_prefixed(length_prefixed, 1),
            JsonHeaderFields::from_unescaped_object(Bytes::from_static(b" \"key\" : \"value\" "), 1),
            JsonHeaderFields::from_canonical_unescaped_object(Bytes::from_static(b"\"key\":\"value\""), 1),
        ];

        for fields in fields {
            assert_eq!(fields.iter().collect::<Vec<_>>(), vec![("key", "value")]);
        }
    }

    #[test]
    fn multibyte_and_empty_text_survive_every_internal_encoding() {
        let key = "主题";
        let value = "RocketMQ-🚀";
        let mut length_prefixed = Vec::new();
        for text in [key, value, "next", ""] {
            length_prefixed.extend_from_slice(&(text.len() as u32).to_be_bytes());
            length_prefixed.extend_from_slice(text.as_bytes());
        }
        let object = format!("\"{key}\":\"{value}\",\"next\":\"\"");
        let fields = [
            JsonHeaderFields::from_length_prefixed(length_prefixed, 2),
            JsonHeaderFields::from_unescaped_object(Bytes::from(format!(" {object} ")), 2),
            JsonHeaderFields::from_canonical_unescaped_object(Bytes::from(object), 2),
        ];

        for fields in fields {
            assert_eq!(fields.iter().collect::<Vec<_>>(), vec![(key, value), ("next", "")]);
        }
    }

    #[test]
    fn iterators_fail_closed_on_truncated_invalid_utf8_and_missing_terminators() {
        let fields = [
            JsonHeaderFields::from_length_prefixed(vec![0, 0, 0, 4, b'k'], 1),
            JsonHeaderFields::from_length_prefixed(vec![0, 0, 0, 1, 0xff, 0, 0, 0, 1, b'v'], 1),
            JsonHeaderFields::from_unescaped_object(Bytes::from_static(b"\"key\":\"value"), 1),
            JsonHeaderFields::from_unescaped_object(Bytes::from_static(b"\"key\"?\"value\""), 1),
            JsonHeaderFields::from_canonical_unescaped_object(Bytes::from_static(b"\"unterminated"), 1),
            JsonHeaderFields::from_canonical_unescaped_object(Bytes::from_static(b"\"key\"?\"value\""), 1),
        ];

        for fields in fields {
            assert!(fields.iter().next().is_none());
        }
    }
}
