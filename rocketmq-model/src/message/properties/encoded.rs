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

use super::index::signature;
use super::index::Span;
use super::invalid_name;
use super::Properties;
use super::PropertyError;
use super::MAX_TEXT;
use crate::codec::NAME_VALUE_SEPARATOR;
use crate::codec::PROPERTY_SEPARATOR;

/// Entries that are checked and rendered once, then set on many messages with
/// [`Properties::set_encoded`].
#[derive(Clone, Debug)]
pub struct EncodedProperties {
    entries: Vec<(String, String)>,
    /// Wire text of the entries that have a value.
    text: String,
    /// Positions of those entries in `text`.
    spans: Vec<Span>,
    /// Signatures of all names, including those without a value.
    names: u64,
    has_nested_separator: bool,
}

impl EncodedProperties {
    /// Renders `entries` in order. An entry with an empty value removes the name from a message, as
    /// [`Properties::set`] does.
    ///
    /// # Errors
    ///
    /// Returns `InvalidName` for an invalid or repeated name, `InvalidValue` for a value with a
    /// property separator and `TooLong` for more than 65,535 encoded bytes.
    pub fn new(entries: &[(&str, &str)]) -> Result<Self, PropertyError> {
        let mut encoded = Self {
            entries: Vec::with_capacity(entries.len()),
            text: String::new(),
            spans: Vec::with_capacity(entries.len()),
            names: 0,
            has_nested_separator: false,
        };
        for &(key, value) in entries {
            if invalid_name(key) || encoded.entries.iter().any(|(name, _)| name == key) {
                return Err(PropertyError::InvalidName);
            }
            if value.contains(PROPERTY_SEPARATOR) {
                return Err(PropertyError::InvalidValue);
            }
            encoded.names |= signature(key.as_bytes());
            encoded.entries.push((key.to_owned(), value.to_owned()));
            if value.is_empty() {
                continue;
            }
            let start = encoded.text.len();
            let end = start + key.len() + 1 + value.len();
            if end >= MAX_TEXT {
                return Err(PropertyError::TooLong);
            }
            encoded.text.push_str(key);
            encoded.text.push(NAME_VALUE_SEPARATOR);
            encoded.text.push_str(value);
            encoded.text.push(PROPERTY_SEPARATOR);
            encoded.spans.push(Span {
                key: start as u16,
                sep: (start + key.len()) as u16,
                end: end as u16,
            });
            encoded.has_nested_separator |= value.contains(NAME_VALUE_SEPARATOR);
        }
        Ok(encoded)
    }
}

impl Properties {
    /// Sets every entry of `encoded` in order, with the result of one [`Self::set`] call for each.
    ///
    /// Copies the rendered text directly only when the name filter rules out
    /// overlap and the whole block fits. Otherwise, applies the entries in order
    /// with [`Self::set`].
    ///
    /// # Errors
    ///
    /// Returns `TooLong` when the properties would exceed 65,535 encoded bytes. Entries before the
    /// one that does not fit stay set.
    pub fn set_encoded(&mut self, encoded: &EncodedProperties) -> Result<(), PropertyError> {
        if self.key_bloom & encoded.names != 0 || !self.has_room(encoded.text.len()) {
            return encoded.entries.iter().try_for_each(|(key, value)| self.set(key, value));
        }
        let start = self.base_len + self.tail.len() as u16;
        if self.tail.capacity() == 0 {
            self.tail.reserve(encoded.text.len().max(128));
        }
        self.tail.push_str(&encoded.text);
        for span in &encoded.spans {
            self.key_bloom |= signature(&encoded.text.as_bytes()[usize::from(span.key)..usize::from(span.sep)]);
            self.index.push(
                Span {
                    key: start + span.key,
                    sep: start + span.sep,
                    end: start + span.end,
                },
                0,
            );
        }
        self.may_have_nested_separator |= encoded.has_nested_separator;
        Ok(())
    }
}
