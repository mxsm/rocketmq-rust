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

//! Broker-facing S3 settings. Identity comes from the process credential chain.
//! No access keys, secret keys, session tokens or signed URLs are configuration fields.

use std::fmt;

use serde::{Deserialize, Deserializer, Serialize};

#[cfg(feature = "tiered-s3")]
use super::backend::s3::{AddressingStyle, S3Backend, S3Config, S3ConfigError};

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum S3Encryption {
    /// Use the bucket's configured encryption policy.
    #[default]
    BucketDefault,
    SseS3,
    SseKms,
}

#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct S3StorageConfig {
    pub bucket: String,
    pub region: String,
    #[serde(default, deserialize_with = "endpoint")]
    pub endpoint: Option<String>,
    #[serde(default)]
    pub path_style: bool,
    /// Optional role to assume from the default identity chain.
    #[serde(default)]
    pub role_arn: Option<String>,
    #[serde(default)]
    pub encryption: S3Encryption,
    /// An identifier or alias, never the key material. Requires SSE_KMS.
    #[serde(default)]
    pub kms_key_id: Option<String>,
    #[serde(default = "requests")]
    pub max_requests: usize,
    #[serde(default = "inflight_bytes")]
    pub max_inflight_bytes: usize,
}

fn endpoint<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<String>, D::Error> {
    let value = Option::<String>::deserialize(deserializer)?;
    if value.as_ref().is_some_and(|s| s.contains(['@', '?', '#'])) {
        return Err(serde::de::Error::custom("S3 endpoint must be an unsigned origin"));
    }
    Ok(value)
}

fn requests() -> usize {
    16
}

fn inflight_bytes() -> usize {
    128 * 1024 * 1024
}

impl fmt::Debug for S3StorageConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("S3StorageConfig")
            .field("path_style", &self.path_style)
            .field("assume_role", &self.role_arn.is_some())
            .field("encryption", &self.encryption)
            .field("max_requests", &self.max_requests)
            .field("max_inflight_bytes", &self.max_inflight_bytes)
            .finish_non_exhaustive()
    }
}

#[cfg(feature = "tiered-s3")]
impl S3StorageConfig {
    /// Build an operator without reading from or writing to the bucket.
    /// Brokers must also run `S3Backend::check_startup` before enabling uploads.
    ///
    /// # Errors
    /// Rejects invalid endpoints, limits, roles or encryption settings.
    pub fn build(&self) -> Result<S3Backend, S3ConfigError> {
        let mut config = S3Config::new(self.bucket.clone(), self.region.clone());
        config.endpoint.clone_from(&self.endpoint);
        config.addressing = if self.path_style {
            AddressingStyle::Path
        } else {
            AddressingStyle::VirtualHost
        };
        config.role_arn.clone_from(&self.role_arn);
        config.encryption = self.encryption;
        config.kms_key_id.clone_from(&self.kms_key_id);
        config.max_requests = self.max_requests;
        config.max_inflight_bytes = self.max_inflight_bytes;
        S3Backend::new(config)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn broker_rejects_inline_credentials_and_signed_urls() {
        for field in ["accessKeyId", "secretAccessKey", "sessionToken", "password"] {
            let config = serde_json::json!({ "bucket": "bucket", "region": "region", (field): "secret-value" });
            let error = serde_json::from_value::<S3StorageConfig>(config).unwrap_err();
            assert!(!error.to_string().contains("secret-value"));
        }
        for url in ["https://user:secret@host", "https://host?X-Amz-Signature=secret"] {
            let config = serde_json::json!({ "bucket": "bucket", "region": "region", "endpoint": url });
            let error = serde_json::from_value::<S3StorageConfig>(config).unwrap_err();
            assert!(!error.to_string().contains("secret"));
        }
    }

    #[test]
    fn debug_redacts_all_deployment_text() {
        let config: S3StorageConfig = serde_json::from_value(serde_json::json!({
            "bucket": "private-bucket", "region": "private-region", "endpoint": "https://private-host",
            "roleArn": "arn:aws:iam::123456789012:role/private", "encryption": "SSE_KMS", "kmsKeyId": "alias/private",
        }))
        .unwrap();
        assert_eq!(config.encryption, S3Encryption::SseKms);
        assert!(!format!("{config:?}").contains("private"));
        assert!(!config.path_style);
        #[cfg(feature = "tiered-s3")]
        {
            assert!(config.build().is_ok());
            let mut invalid = config;
            invalid.encryption = S3Encryption::SseS3;
            assert!(matches!(invalid.build(), Err(S3ConfigError::InvalidEncryption)));
        }
    }
}
