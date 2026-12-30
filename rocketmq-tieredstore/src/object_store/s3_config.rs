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

use serde::{Deserialize, Serialize};

/// Non-secret settings. OpenDAL resolves the credential chain at runtime.
#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct S3StorageConfig {
    pub bucket: String,
    pub region: String,
    pub endpoint: Option<String>,
    #[serde(default)]
    pub path_style: bool,
}

impl std::fmt::Debug for S3StorageConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("S3StorageConfig").finish_non_exhaustive()
    }
}

#[cfg(feature = "tiered-s3")]
impl S3StorageConfig {
    /// # Errors
    /// Returns a redacted configuration error for an invalid S3 endpoint or bucket.
    pub fn build(&self) -> Result<super::backend::s3::S3Backend, super::backend::s3::S3ConfigError> {
        use super::backend::s3::{AddressingStyle, S3Backend, S3Config};
        let mut config = S3Config::new(self.bucket.clone(), self.region.clone());
        config.endpoint.clone_from(&self.endpoint);
        config.addressing = if self.path_style {
            AddressingStyle::Path
        } else {
            AddressingStyle::VirtualHost
        };
        S3Backend::new(config)
    }
}
