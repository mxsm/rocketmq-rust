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

//! Object storage control records. Only a verified CURRENT chain makes payloads visible.
//! The local file provider and the Broker's default configuration are independent of this protocol.

#[cfg(all(test, feature = "tiered-s3"))]
mod acceptance;
pub mod backend;
pub mod cleanup;
pub use format::DeletionV1;
pub mod backfill;
pub mod fencing;
mod format;
pub mod upload;
pub use format::ManifestPageV1;
pub use upload::handoff;
pub mod metadata;
pub mod mirror;
pub mod policy;
pub mod reader;
pub mod s3_config;

use std::fmt;

pub use format::{ChunkManifestV1, ChunkV1, CurrentV1, ObjectKind, ObjectRef, QueueCheckpointV1};
use serde::{Deserialize, Serialize};

/// Integrity, compatibility and publication errors for V1 metadata.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FormatError {
    TooLarge,
    InvalidEncoding,
    WrongVersion,
    DigestMismatch,
    InvalidRange,
    InvalidIdentity,
    WrongObject,
    Conflict,
    ConditionalWriteRequired,
}

impl fmt::Display for FormatError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "invalid tiered object metadata ({self:?})")
    }
}

impl std::error::Error for FormatError {}

/// The SHA-256 of persisted bytes, independent of the provider's ETag.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash, Ord, PartialOrd)]
pub struct Digest([u8; 32]);

impl Digest {
    pub fn of(bytes: &[u8]) -> Self {
        Self(rocketmq_store_api::checkpoint_sha256(bytes))
    }

    pub const fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }
}

impl fmt::Display for Digest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for byte in self.0 {
            write!(f, "{byte:02x}")?;
        }
        Ok(())
    }
}

impl std::str::FromStr for Digest {
    type Err = FormatError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        if value.len() != 64 || !value.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)) {
            return Err(FormatError::InvalidEncoding);
        }
        let mut bytes = [0; 32];
        for (i, byte) in bytes.iter_mut().enumerate() {
            *byte = u8::from_str_radix(&value[2 * i..2 * i + 2], 16).map_err(|_| FormatError::InvalidEncoding)?;
        }
        Ok(Self(bytes))
    }
}

impl Serialize for Digest {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

impl<'de> Deserialize<'de> for Digest {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        String::deserialize(deserializer)?
            .parse()
            .map_err(serde::de::Error::custom)
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum DataScope {
    #[default]
    JavaCompatible,
    AllMessages,
    RuleBased,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum StorageFormat {
    #[default]
    #[serde(rename = "JAVA_V1")]
    JavaV1,
    #[serde(rename = "NATIVE_V1")]
    NativeV1,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum UploadMode {
    #[default]
    StreamingChunk,
    SealedSegment,
}

/// Payload encoding is fixed for the lifetime of a queue namespace.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct Profile {
    pub data_scope: DataScope,
    pub storage_format: StorageFormat,
    pub upload_mode: UploadMode,
}

/// The topic ID is allocated once per topic incarnation and persists across restarts.
/// Cluster and broker identify the logical owner, including after failover.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash, Serialize, Deserialize)]
pub struct QueueId {
    pub cluster: Digest,
    pub broker: Digest,
    pub topic_id: u64,
    pub queue_id: u32,
}

impl QueueId {
    /// # Errors
    /// Rejects missing names, negative queue numbers and the reserved topic ID zero.
    pub fn new(cluster: &str, broker: &str, topic_id: u64, queue_id: i32) -> Result<Self, FormatError> {
        if cluster.trim().is_empty() || broker.trim().is_empty() || topic_id == 0 || queue_id < 0 {
            return Err(FormatError::InvalidIdentity);
        }
        Ok(Self {
            cluster: Digest::of(cluster.as_bytes()),
            broker: Digest::of(broker.as_bytes()),
            topic_id,
            queue_id: queue_id as u32,
        })
    }

    fn validate(self) -> Result<(), FormatError> {
        if self.topic_id == 0 || self.queue_id > i32::MAX as u32 {
            return Err(FormatError::InvalidIdentity);
        }
        Ok(())
    }

    pub fn prefix(self) -> String {
        format!(
            "_rocketmq_native/v1/clusters/{}/brokers/{}/queues/{:020}/{:010}/",
            self.cluster, self.broker, self.topic_id, self.queue_id
        )
    }

    pub fn current_key(self) -> String {
        format!("{}CURRENT", self.prefix())
    }
}

/// Check conditional-write capabilities before admitting a publication.
///
/// # Errors
/// Shared writers require atomic creation and replacement.
pub fn check_publication_support(create_only: bool, compare_and_swap: bool) -> Result<(), FormatError> {
    if !create_only || !compare_and_swap {
        return Err(FormatError::ConditionalWriteRequired);
    }
    Ok(())
}

#[cfg(test)]
mod tests;
