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
use cheetah_string::CheetahText;

use crate::message::SystemKey;
use crate::message::{Properties, PropertyError};

type Map = HashMap<CheetahString, CheetahString>;

/// Indexed message properties. Legacy constructors and setters also retain inputs that cannot
/// be represented as wire properties; callers that send or store them must check [`Self::as_wire`].
#[derive(Clone)]
pub struct MessageProperties {
    storage: Storage,
}

#[derive(Clone)]
enum Storage {
    Indexed(Properties),
    // Exclusive authority for unrepresentable legacy data, including lossy historical frame
    // reads. The error stays observable until an edit makes all remaining entries encodable.
    Unrepresentable(Box<RejectedProperties>),
}

#[derive(Clone)]
struct RejectedProperties {
    entries: Map,
    reason: PropertyError,
}

impl Default for MessageProperties {
    fn default() -> Self {
        Self::indexed(Properties::new())
    }
}

impl From<Properties> for MessageProperties {
    fn from(properties: Properties) -> Self {
        Self::indexed(properties)
    }
}

impl fmt::Debug for MessageProperties {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MessageProperties")
            .field("property_count", &self.len())
            .finish_non_exhaustive()
    }
}

impl MessageProperties {
    pub fn new() -> Self {
        Self::default()
    }

    fn indexed(properties: Properties) -> Self {
        Self {
            storage: Storage::Indexed(properties),
        }
    }

    fn unrepresentable(map: Map, error: PropertyError) -> Self {
        Self {
            storage: Storage::Unrepresentable(Box::new(RejectedProperties {
                entries: map,
                reason: error,
            })),
        }
    }

    /// Copies the stored text out of its input buffer, applying the historical lossy UTF-8 policy.
    pub fn from_encoded(bytes: Bytes) -> Self {
        let text = match CheetahString::try_copy_from_bytes(bytes) {
            Ok(text) => text,
            Err(error) => CheetahString::from_string(String::from_utf8_lossy(&error.into_parts().0).into_owned()),
        };
        match Properties::from_owned_recover(text) {
            Ok(properties) => Self::indexed(properties),
            Err(text) => Self::unrepresentable(Properties::decode_map(text.as_str(), 0), PropertyError::TooLong),
        }
    }

    /// Shares valid UTF-8 with the response frame. Invalid UTF-8 takes the owned, lossy path.
    pub fn from_frame_bytes(bytes: Bytes) -> Self {
        let text = match CheetahText::try_from_bytes(bytes) {
            Ok(text) => text,
            Err(error) => return Self::from_encoded(error.into_parts().0),
        };
        match Properties::from_frame_recover(text) {
            Ok(properties) => Self::indexed(properties),
            Err(text) => Self::unrepresentable(Properties::decode_map(text.as_str(), 0), PropertyError::TooLong),
        }
    }

    pub fn detach_from_frame(&mut self) {
        if let Storage::Indexed(properties) = &mut self.storage {
            properties.detach();
        }
    }

    /// Returns the properties suitable for sending or persistence.
    ///
    /// # Errors
    ///
    /// Returns the error retained by a legacy setter or decoder for unrepresentable data.
    pub fn as_wire(&self) -> Result<&Properties, PropertyError> {
        match &self.storage {
            Storage::Indexed(properties) => Ok(properties),
            Storage::Unrepresentable(invalid) => Err(invalid.reason),
        }
    }

    /// Returns immutable wire text that retries and request headers can share.
    ///
    /// # Errors
    ///
    /// Returns the validation error associated with an unencodable legacy property collection.
    pub fn freeze(&mut self) -> Result<cheetah_string::CheetahText, PropertyError> {
        match &mut self.storage {
            Storage::Indexed(properties) => Ok(properties.freeze()),
            Storage::Unrepresentable(invalid) => Err(invalid.reason),
        }
    }

    /// Writes borrowed wire fields without allocating an intermediate key and value.
    ///
    /// # Errors
    ///
    /// Returns the underlying property error for invalid fields or an unencodable collection.
    pub fn set(&mut self, key: &str, value: &str) -> Result<(), PropertyError> {
        if let Storage::Indexed(properties) = &mut self.storage {
            return properties.set(key, value);
        }
        self.try_put(CheetahString::from_slice(key), CheetahString::from_slice(value))
    }

    pub fn get(&self, key: SystemKey) -> Option<&str> {
        self.get_str(key.as_str())
    }

    pub fn get_str(&self, key: &str) -> Option<&str> {
        match &self.storage {
            Storage::Indexed(properties) => properties.get(key),
            Storage::Unrepresentable(invalid) => invalid.entries.get(key).map(CheetahString::as_str),
        }
    }

    pub fn get_owned(&self, key: &str) -> Option<CheetahString> {
        self.get_str(key).map(CheetahString::from_slice)
    }

    pub fn contains_key(&self, key: &str) -> bool {
        self.get_str(key).is_some()
    }

    /// Estimates the text retained by this collection without materializing a map.
    pub fn approximate_byte_len(&self) -> usize {
        match &self.storage {
            Storage::Indexed(properties) => properties.encoded_len(),
            Storage::Unrepresentable(_) => self.iter().map(|(key, value)| key.len() + value.len()).sum(),
        }
    }

    /// Sets a property, leaving all entries intact on failure.
    ///
    /// # Errors
    ///
    /// Returns the underlying validation error for unrepresentable property text.
    pub fn try_put(&mut self, key: CheetahString, value: CheetahString) -> Result<(), PropertyError> {
        match &mut self.storage {
            Storage::Indexed(properties) => properties.set(key.as_str(), value.as_str())?,
            Storage::Unrepresentable(invalid) => {
                // Validate even an empty replacement before treating it as a removal.
                Properties::new().set(key.as_str(), value.as_str())?;
                let mut map = invalid.entries.clone();
                Self::update_map(&mut map, key, value);
                self.storage = Storage::Indexed(Self::index_map(&map)?);
            }
        }
        Ok(())
    }

    /// Legacy infallible write. An unencodable update stays readable and rejects emission.
    pub fn put(&mut self, key: CheetahString, value: CheetahString) {
        let error = match &mut self.storage {
            Storage::Indexed(properties) => match properties.set(key.as_str(), value.as_str()) {
                Ok(()) => return,
                Err(error) => error,
            },
            Storage::Unrepresentable(invalid) => {
                Self::update_map(&mut invalid.entries, key, value);
                match Self::index_map(&invalid.entries) {
                    Ok(properties) => self.storage = Storage::Indexed(properties),
                    Err(error) => invalid.reason = error,
                }
                return;
            }
        };
        let mut entries: Map = self.iter().map(|(k, v)| (k.into(), v.into())).collect();
        Self::update_map(&mut entries, key, value);
        self.storage = Storage::Unrepresentable(Box::new(RejectedProperties { entries, reason: error }));
    }

    fn update_map(map: &mut Map, key: CheetahString, value: CheetahString) {
        if value.is_empty() && !key.is_empty() && !key.as_str().contains(['\u{1}', '\u{2}']) {
            map.remove(&key);
        } else {
            map.insert(key, value);
        }
    }

    pub fn remove(&mut self, key: &str) -> Option<CheetahString> {
        let previous = self.get_owned(key)?;
        match &mut self.storage {
            Storage::Indexed(properties) => {
                properties.remove(key);
            }
            Storage::Unrepresentable(invalid) => {
                invalid.entries.remove(key);
                match Self::index_map(&invalid.entries) {
                    Ok(properties) => self.storage = Storage::Indexed(properties),
                    Err(error) => invalid.reason = error,
                }
            }
        }
        Some(previous)
    }

    pub(crate) fn insert(&mut self, key: SystemKey, value: impl Into<CheetahString>) {
        self.put(key.to_cheetah_string(), value.into());
    }

    /// Borrows each visible property in wire order for representable collections.
    pub fn iter(&self) -> impl Iterator<Item = (&str, &str)> {
        let (properties, map) = match &self.storage {
            Storage::Indexed(properties) => (Some(properties), None),
            Storage::Unrepresentable(invalid) => (None, Some(&invalid.entries)),
        };
        properties
            .into_iter()
            .flat_map(Properties::iter)
            .chain(map.into_iter().flatten().map(|(k, v)| (k.as_str(), v.as_str())))
    }

    fn index_map(map: &Map) -> Result<Properties, PropertyError> {
        let mut properties = Properties::new();
        for (key, value) in map {
            properties.set(key.as_str(), value.as_str())?;
        }
        Ok(properties)
    }

    /// # Errors
    ///
    /// Returns an error if any name, value or the total encoded length is invalid.
    pub fn try_from_map(map: Map) -> Result<Self, PropertyError> {
        Ok(Self::indexed(Self::index_map(&map)?))
    }

    pub fn from_map(map: Map) -> Self {
        match Self::index_map(&map) {
            Ok(properties) => Self::indexed(properties),
            Err(error) => Self::unrepresentable(map, error),
        }
    }

    pub fn len(&self) -> usize {
        self.iter().count()
    }

    pub fn is_empty(&self) -> bool {
        self.iter().next().is_none()
    }
}
