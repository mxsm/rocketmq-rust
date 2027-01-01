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

//! RocketMQ message properties in wire order with Java's last-value-wins semantics.

mod encoded;
mod index;
mod system_key;
mod well_known;
pub use encoded::EncodedProperties;
pub use system_key::SystemKey;
#[cfg(test)]
mod tests;

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::sync::LazyLock;

use bytes::BufMut;
use bytes::Bytes;
use cheetah_string::CheetahBuilder;
use cheetah_string::CheetahString;
use cheetah_string::CheetahText;
use strum::VariantArray;

use self::index::{scan, signature, Hidden, Index, Span};
use crate::codec::{NAME_VALUE_SEPARATOR, PROPERTY_SEPARATOR};
use crate::common::message::{MessageConst, STRING_HASH_SET};

const MAX_TEXT: usize = u16::MAX as usize;

/// Reason a property cannot be represented in RocketMQ wire text.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum PropertyError {
    #[error("message property text exceeds 65535 bytes")]
    TooLong,
    #[error("invalid message property name")]
    InvalidName,
    #[error("invalid message property value")]
    InvalidValue,
}

/// A nonempty application property name that cannot address a RocketMQ system property.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct UserKey(CheetahString);

impl UserKey {
    /// # Errors
    ///
    /// Returns `InvalidName` for empty names, wire separators and system keys.
    pub fn new(name: impl Into<CheetahString>) -> Result<Self, PropertyError> {
        let name = name.into();
        let key = name.as_str();
        if invalid_name(key) || Self::is_reserved(key) {
            return Err(PropertyError::InvalidName);
        }
        Ok(Self(name))
    }

    /// Returns whether the exact property name is reserved by RocketMQ.
    pub fn is_reserved(key: &str) -> bool {
        static RESERVED: LazyLock<HashSet<&'static str>> = LazyLock::new(|| {
            STRING_HASH_SET
                .iter()
                .copied()
                .chain(SystemKey::VARIANTS.iter().map(SystemKey::as_str))
                .chain([
                    MessageConst::PROPERTY_CHECK_IMMUNITY_TIME_IN_SECONDS,
                    MessageConst::PROPERTY_STARTDE_LIVER_TIME,
                ])
                .collect()
        });
        RESERVED.contains(key)
    }

    pub(crate) fn validate_value(&self, value: &str) -> Result<(), PropertyError> {
        if value.contains([NAME_VALUE_SEPARATOR, PROPERTY_SEPARATOR]) {
            Err(PropertyError::InvalidValue)
        } else {
            Ok(())
        }
    }
}

impl AsRef<str> for UserKey {
    fn as_ref(&self) -> &str {
        self.0.as_str()
    }
}

impl AsRef<str> for SystemKey {
    fn as_ref(&self) -> &str {
        self.as_str()
    }
}

fn invalid_name(name: &str) -> bool {
    name.is_empty() || name.contains([NAME_VALUE_SEPARATOR, PROPERTY_SEPARATOR])
}

#[derive(Clone, Default)]
enum WireText {
    #[default]
    Empty,
    Owned(CheetahString),
    Frame(CheetahText),
}

impl WireText {
    fn as_str(&self) -> &str {
        match self {
            Self::Empty => "",
            Self::Owned(text) => text.as_str(),
            Self::Frame(text) => text.as_str(),
        }
    }
}

/// Received wire text and subsequent edits. At most 65,535 encoded bytes are addressable.
/// Entries without a name/value separator or with an empty name or value stay in
/// untouched wire text but are skipped on reads. A second name/value separator
/// remains readable in the value. [`Self::validate_outgoing`] rejects it in a
/// visible user property.
/// Later duplicates win; newly set entries follow the surviving received entries.
#[derive(Clone, Default)]
pub struct Properties {
    base: WireText,
    tail: String,
    index: Index,
    key_bloom: u64,
    base_len: u16,
    base_may_repeat: bool,
    base_edited: bool,
    may_have_nested_separator: bool,
}

impl fmt::Debug for Properties {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Properties")
            .field("encoded_len", &self.encoded_len())
            .finish_non_exhaustive()
    }
}

impl Properties {
    pub fn new() -> Self {
        Self::default()
    }

    /// Indexes a shared request header without copying its text.
    ///
    /// # Errors
    ///
    /// Returns `TooLong` for more than 65,535 UTF-8 bytes.
    pub fn from_text(text: CheetahString) -> Result<Self, PropertyError> {
        let len = u16::try_from(text.len()).map_err(|_| PropertyError::TooLong)?;
        Ok(Self::index_base(WireText::Owned(text), len))
    }

    /// Indexes validated UTF-8 backed by a stored frame or a response buffer.
    ///
    /// # Errors
    ///
    /// Returns `TooLong` for more than 65,535 UTF-8 bytes.
    pub fn from_frame(text: CheetahText) -> Result<Self, PropertyError> {
        let len = u16::try_from(text.len()).map_err(|_| PropertyError::TooLong)?;
        Ok(Self::index_base(WireText::Frame(text), len))
    }

    /// Copies stored property text out of its buffer, replacing invalid UTF-8 the way Java's
    /// decoder does (`String::from_utf8_lossy`).
    ///
    /// # Errors
    ///
    /// Returns `TooLong` when the decoded text exceeds 65,535 bytes, which a 32,767-byte stored
    /// field reaches only when replacement characters expand enough invalid bytes.
    pub fn from_bytes_lossy(bytes: Bytes) -> Result<Self, PropertyError> {
        let text = match CheetahString::try_copy_from_bytes(bytes) {
            Ok(text) => text,
            Err(error) => CheetahString::from_string(String::from_utf8_lossy(&error.into_parts().0).into_owned()),
        };
        Self::from_text(text)
    }

    /// Indexes the entries of a map-based DTO in its iteration order.
    ///
    /// # Errors
    ///
    /// Returns an error for an invalid name or value, or more than 65,535 encoded bytes. An entry
    /// with an empty value is skipped, as [`Self::set`] treats it as a removal.
    pub fn try_from_map(map: &HashMap<CheetahString, CheetahString>) -> Result<Self, PropertyError> {
        let mut properties = Self::new();
        for (key, value) in map {
            properties.set(key, value.as_str())?;
        }
        Ok(properties)
    }

    fn index_base(base: WireText, base_len: u16) -> Self {
        let mut result = Self {
            base,
            base_len,
            // Received values follow Java's first-separator rule. Validate them only on send.
            may_have_nested_separator: base_len != 0,
            ..Self::default()
        };
        let text = result.base.as_str();
        let mut repeated = 0;
        scan(text, |key, sep, end| {
            let bit = signature(&text.as_bytes()[key..sep]);
            repeated |= result.key_bloom & bit;
            result.key_bloom |= bit;
            result.index.push(
                Span {
                    key: key as u16,
                    sep: sep as u16,
                    end: end as u16,
                },
                text.len() - end,
            );
        });
        result.base_may_repeat = repeated != 0;
        if let Index::Heap { repeated: mask, .. } = &mut result.index {
            *mask = repeated;
        }
        result
    }

    fn pair(&self, span: Span) -> (&str, &str) {
        let (text, offset) = if span.end <= self.base_len {
            (self.base.as_str(), 0)
        } else {
            (self.tail.as_str(), self.base_len)
        };
        let sep = usize::from(span.sep - offset);
        (
            &text[usize::from(span.key - offset)..sep],
            &text[sep + 1..usize::from(span.end - offset)],
        )
    }

    pub fn get(&self, key: impl AsRef<str>) -> Option<&str> {
        let key = key.as_ref().as_bytes();
        if key.is_empty() {
            return None;
        }
        let bit = signature(key);
        if self.key_bloom & bit == 0 {
            return None;
        }
        let base = self.base.as_str();
        let same_len = |span: &&Span| span.key_len() == key.len();
        match &self.index {
            Index::Heap { items, repeated } if self.tail.is_empty() && repeated & bit == 0 => items
                .iter()
                .filter(same_len)
                .find_map(|span| span.value_if_key_matches(key, base, 0)),
            index => index.as_slice().iter().rev().filter(same_len).find_map(|span| {
                if span.end <= self.base_len {
                    span.value_if_key_matches(key, base, 0)
                } else {
                    span.value_if_key_matches(key, &self.tail, self.base_len)
                }
            }),
        }
    }

    /// Checks user property values before a producer transfers the message.
    /// Received text remains readable even when a Java writer included a second name/value separator.
    ///
    /// # Errors
    ///
    /// Returns `InvalidValue` for a visible application property containing a wire separator.
    pub fn validate_outgoing(&self) -> Result<&Self, PropertyError> {
        if self.may_have_nested_separator
            && self
                .iter()
                .any(|(key, value)| value.contains(NAME_VALUE_SEPARATOR) && !UserKey::is_reserved(key))
        {
            Err(PropertyError::InvalidValue)
        } else {
            Ok(self)
        }
    }

    pub fn tags(&self) -> Option<&str> {
        self.get(SystemKey::Tags)
    }

    pub fn delay_level(&self) -> Option<i32> {
        self.get(SystemKey::DelayTimeLevel)?.parse().ok()
    }

    /// Removes every occurrence of a name so that an earlier duplicate cannot reappear.
    pub fn remove(&mut self, key: impl AsRef<str>) -> bool {
        let key = key.as_ref();
        if key.is_empty() || self.key_bloom & signature(key.as_bytes()) == 0 {
            return false;
        }
        let mut base_hit = false;
        let mut cut = None;
        let base_len = self.base_len;
        let base = self.base.as_str();
        let tail = &self.tail;
        self.index.retain(|span| {
            if span.key_len() != key.len() {
                return true;
            }
            if span.end <= base_len {
                if &base[usize::from(span.key)..usize::from(span.sep)] == key {
                    base_hit = true;
                    return false;
                }
            } else if &tail[usize::from(span.key - base_len)..usize::from(span.sep - base_len)] == key {
                // Every tail entry ends with a property separator inside the bounded text.
                cut = Some((span.key, span.end + 1));
                return false;
            }
            true
        });
        self.base_edited |= base_hit;
        if let Some((from, to)) = cut {
            self.tail
                .replace_range(usize::from(from - base_len)..usize::from(to - base_len), "");
            for span in self.index.as_mut_slice() {
                if span.key >= to {
                    let removed = to - from;
                    span.key -= removed;
                    span.sep -= removed;
                    span.end -= removed;
                }
            }
        }
        base_hit || cut.is_some()
    }

    /// Removes matching received entries. Appended entries keep their positions and values.
    pub fn remove_base_where(&mut self, mut reject: impl FnMut(&str) -> bool) {
        let base = self.base.as_str();
        self.index.retain(|span| {
            if span.end <= self.base_len && reject(&base[usize::from(span.key)..usize::from(span.sep)]) {
                self.base_edited = true;
                return false;
            }
            true
        });
    }

    /// Sets a wire property, replacing earlier occurrences. An empty value removes it.
    ///
    /// # Errors
    ///
    /// Returns an error for invalid names, a property separator in the value or
    /// more than 65,535 encoded bytes. A failed mutation preserves all previous entries.
    pub fn set(&mut self, key: impl AsRef<str>, value: &str) -> Result<(), PropertyError> {
        let key = key.as_ref();
        if invalid_name(key) {
            return Err(PropertyError::InvalidName);
        }
        if value.contains(PROPERTY_SEPARATOR) {
            return Err(PropertyError::InvalidValue);
        }
        if value.is_empty() {
            self.remove(key);
            return Ok(());
        }
        let size = key.len().saturating_add(value.len()).saturating_add(2);
        if size > MAX_TEXT {
            return Err(PropertyError::TooLong);
        }
        if !self.has_room(size) {
            return self.replace_near_limit(key, value, size);
        }
        self.remove(key);
        self.append(key, value, size);
        Ok(())
    }

    fn has_room(&self, size: usize) -> bool {
        let join = !self.base_edited && self.base_len != 0 && !self.base.as_str().ends_with(PROPERTY_SEPARATOR);
        usize::from(self.base_len) + self.tail.len() + size + usize::from(join) <= MAX_TEXT
    }

    // At the limit, a replaced entry or a previously edited base can free space. Stage this
    // infrequent operation so that a rejected replacement cannot change the visible wire text.
    fn replace_near_limit(&mut self, key: &str, value: &str, size: usize) -> Result<(), PropertyError> {
        let mut next = self.clone();
        next.remove(key);
        if !next.has_room(size) && next.base_edited {
            let mut live = String::new();
            let old_len = next.base_len;
            next.for_base_chunks(|text| live.push_str(text));
            let new_len = live.len() as u16;
            // Surviving base entries have been packed in their original order. The tail stays
            // separate so a subsequent remove_base_where still sees only received entries.
            let mut offset = 0u16;
            for span in next.index.as_mut_slice() {
                if span.end <= old_len {
                    let key_len = span.sep - span.key;
                    let entry_len = span.end - span.key;
                    *span = Span {
                        key: offset,
                        sep: offset + key_len,
                        end: offset + entry_len,
                    };
                    offset += entry_len + 1;
                } else {
                    let shrink = old_len - new_len;
                    span.key -= shrink;
                    span.sep -= shrink;
                    span.end -= shrink;
                }
            }
            next.base = WireText::Owned(CheetahString::from_string(live));
            next.base_len = new_len;
            next.base_edited = false;
        }
        if !next.has_room(size) {
            return Err(PropertyError::TooLong);
        }
        next.append(key, value, size);
        *self = next;
        Ok(())
    }

    fn append(&mut self, key: &str, value: &str, size: usize) {
        let start = usize::from(self.base_len) + self.tail.len();
        if self.tail.capacity() == 0 {
            self.tail.reserve(size.max(128));
        }
        self.tail.push_str(key);
        self.tail.push(NAME_VALUE_SEPARATOR);
        self.tail.push_str(value);
        self.tail.push(PROPERTY_SEPARATOR);
        if !self.may_have_nested_separator {
            self.may_have_nested_separator = value.contains(NAME_VALUE_SEPARATOR);
        }
        self.key_bloom |= signature(key.as_bytes());
        self.index.push(
            Span {
                key: start as u16,
                sep: (start + key.len()) as u16,
                end: (start + size - 1) as u16,
            },
            0,
        );
    }

    /// Sets a validated application property.
    ///
    /// # Errors
    ///
    /// Returns `InvalidValue` if either wire separator occurs in the value, or
    /// `TooLong` if the result exceeds the text limit.
    pub fn set_user(&mut self, key: &UserKey, value: &str) -> Result<(), PropertyError> {
        key.validate_value(value)?;
        self.set(key, value)
    }

    /// Counts the visible names.
    pub fn len(&self) -> usize {
        if self.base_may_repeat {
            self.iter().count()
        } else {
            self.index.as_slice().len()
        }
    }

    /// Whether no name is visible.
    pub fn is_empty(&self) -> bool {
        // Even when names repeat, the last occurrence of each indexed name is visible.
        self.index.as_slice().is_empty()
    }

    /// Yields each visible name once, in wire order of its final occurrence.
    pub fn iter(&self) -> impl Iterator<Item = (&str, &str)> {
        let spans = self.index.as_slice();
        let hidden = if self.base_may_repeat {
            let count = spans.partition_point(|s| s.end <= self.base_len);
            Hidden::duplicates(self.base.as_str(), &spans[..count])
        } else {
            Hidden::Small(0)
        };
        spans
            .iter()
            .enumerate()
            .filter(move |(i, _)| !hidden.contains(*i))
            .map(|(_, span)| self.pair(*span))
    }

    fn for_base_chunks(&self, mut chunk: impl FnMut(&str)) {
        let base = self.base.as_str();
        if self.base_edited {
            for span in self.index.as_slice().iter().take_while(|s| s.end <= self.base_len) {
                chunk(&base[usize::from(span.key)..usize::from(span.end)]);
                chunk("\u{2}");
            }
        } else {
            chunk(base);
            if !base.is_empty() && !self.tail.is_empty() && !base.ends_with(PROPERTY_SEPARATOR) {
                chunk("\u{2}");
            }
        }
    }

    /// Whether another property needs a separator after this wire text.
    /// Edited base entries and appended entries already include their terminators.
    pub fn needs_trailing_separator(&self) -> bool {
        !self.base_edited
            && self.tail.is_empty()
            && !self.base.as_str().is_empty()
            && !self.base.as_str().ends_with(PROPERTY_SEPARATOR)
    }

    /// Estimates bytes retained outside this value for a bounded queue. Includes received text
    /// even when entries are hidden, edit-buffer capacity, and any heap index. Shared input is
    /// charged for the addressable text, independently of other views into its allocation.
    pub fn retained_storage_bytes(&self) -> usize {
        let index_bytes = match &self.index {
            Index::Inline { .. } => 0,
            Index::Heap { items, .. } => items.capacity() * std::mem::size_of::<Span>(),
        };
        self.base
            .as_str()
            .len()
            .saturating_add(self.tail.capacity())
            .saturating_add(index_bytes)
    }

    pub fn encoded_len(&self) -> usize {
        let mut size = self.tail.len();
        self.for_base_chunks(|text| size += text.len());
        size
    }

    /// Appends the wire text, preserving the original bytes until a base entry is edited.
    pub fn encode_into(&self, out: &mut impl BufMut) {
        self.for_base_chunks(|text| out.put_slice(text.as_bytes()));
        out.put_slice(self.tail.as_bytes());
    }

    /// Returns the wire text for APIs that still require an owned header string.
    pub fn to_wire_string(&self) -> CheetahString {
        if self.tail.is_empty() && !self.base_edited {
            return match &self.base {
                WireText::Empty => CheetahString::empty(),
                WireText::Owned(text) => text.clone(),
                WireText::Frame(frame) => frame.to_cheetah_string(),
            };
        }
        let mut text = CheetahBuilder::with_capacity(self.encoded_len());
        self.for_base_chunks(|chunk| text.push_str(chunk));
        text.push_str(&self.tail);
        text.finish()
    }

    /// Freezes all edits into shared UTF-8. A producer's tail allocation moves into the result.
    pub fn freeze(&mut self) -> CheetahText {
        if self.base_len == 0 {
            let text = CheetahText::from(std::mem::take(&mut self.tail));
            self.base_len = text.len() as u16;
            self.base = WireText::Frame(text.clone());
            self.base_edited = false;
            return text;
        }
        if self.tail.is_empty() && !self.base_edited {
            let text = match &self.base {
                WireText::Frame(text) => return text.clone(),
                base => CheetahText::copy_from_str(base.as_str()),
            };
            self.base = WireText::Frame(text.clone());
            return text;
        }
        let mut wire = String::with_capacity(self.encoded_len());
        self.for_base_chunks(|chunk| wire.push_str(chunk));
        wire.push_str(&self.tail);
        let text = CheetahText::from(wire);
        *self = Self::index_base(WireText::Frame(text.clone()), text.len() as u16);
        text
    }

    /// Releases the backing response buffer while preserving all offsets and subsequent edits.
    pub fn detach(&mut self) {
        if let WireText::Frame(frame) = &self.base {
            self.base = WireText::Owned(CheetahString::from_slice(frame.as_str()));
        }
    }

    /// Borrows the last valid value of a key from wire text without building an index.
    /// This is intended for one-off field access on a borrowed frame.
    pub fn get_from_text<'a>(text: &'a str, key: &str) -> Option<&'a str> {
        if key.is_empty() {
            return None;
        }
        text.rsplit(PROPERTY_SEPARATOR).find_map(|pair| {
            let (name, value) = pair.split_once(NAME_VALUE_SEPARATOR)?;
            (name == key && !value.is_empty()).then_some(value)
        })
    }

    /// Borrows the last valid value of several keys in one pass over the wire text.
    /// Every result equals [`Self::get_from_text`] for the key at the same position.
    pub fn get_all_from_text<'a, const N: usize>(text: &'a str, keys: [&str; N]) -> [Option<&'a str>; N] {
        let mut values = [None; N];
        let mut remaining = N;
        if remaining == 0 {
            return values;
        }
        // Known names are matched directly at the start of an entry; only the
        // entry separator has to be found.
        for entry in text.rsplit(PROPERTY_SEPARATOR) {
            for (key, value) in keys.iter().zip(values.iter_mut()) {
                if value.is_some() || key.is_empty() || key.contains([NAME_VALUE_SEPARATOR, PROPERTY_SEPARATOR]) {
                    continue;
                }
                if let Some(rest) = entry.strip_prefix(*key) {
                    if let Some(found) = rest.strip_prefix(NAME_VALUE_SEPARATOR) {
                        if !found.is_empty() {
                            *value = Some(found);
                            remaining -= 1;
                        }
                    }
                }
            }
            if remaining == 0 {
                break;
            }
        }
        values
    }

    /// Decodes wire text for map-based DTOs, reserving capacity for subsequent insertions.
    /// Accepts duplicate names, an unterminated last entry and text beyond the indexed size limit.
    pub fn decode_map(text: &str, additional: usize) -> HashMap<CheetahString, CheetahString> {
        let pairs = text.bytes().filter(|&b| b == NAME_VALUE_SEPARATOR as u8).count();
        let mut map = HashMap::new();
        let _ = map.try_reserve(pairs.saturating_add(additional));
        scan(text, |start, separator, end| {
            map.insert(
                CheetahString::from_slice(&text[start..separator]),
                CheetahString::from_slice(&text[separator + 1..end]),
            );
        });
        map
    }

    /// Encodes a map-based DTO in its iteration order, without the indexed-text size limit.
    pub fn encode_map(properties: &HashMap<CheetahString, CheetahString>) -> CheetahString {
        if properties.is_empty() {
            return CheetahString::empty();
        }
        let size = properties.iter().map(|(key, value)| key.len() + value.len() + 2).sum();
        let mut text = CheetahBuilder::with_capacity(size);
        for (key, value) in properties {
            text.push_str(key);
            text.push(NAME_VALUE_SEPARATOR);
            text.push_str(value);
            text.push(PROPERTY_SEPARATOR);
        }
        text.finish()
    }
}
