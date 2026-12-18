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

//! Validated admin destinations. File selection is local and never resolves
//! credentials or contacts a server. Opening a session uses only its references.
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use serde::Deserialize;

use crate::core::security::AdminCredentials;
use crate::private_file;
use crate::read_client_adapter::{ClientRuntime, DoctorRequest, ReadAdminBuilder, ReadAdminSession};

static SESSION_ID: AtomicU64 = AtomicU64::new(0);
const FILE_LIMIT: usize = 64 * 1024;
const MAX_CONTEXTS: usize = 32;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    contexts: BTreeMap<String, Definition>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Definition {
    expected_cluster: String,
    nameserver: String,
    expected_masters: BTreeMap<String, String>,
    route_topic: String,
    tls: TlsPolicy,
    credentials: Option<References>,
}

#[derive(Deserialize, Clone, Copy, PartialEq)]
#[serde(rename_all = "lowercase")]
enum TlsPolicy {
    Required,
    Disabled,
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct References {
    access_key_env: String,
    secret_key_env: String,
    security_token_env: Option<String>,
}

impl References {
    fn valid(&self) -> bool {
        let mut seen = BTreeSet::new();
        [self.access_key_env.as_str(), self.secret_key_env.as_str()]
            .into_iter()
            .chain(self.security_token_env.as_deref())
            .all(|name| {
                let mut bytes = name.bytes();
                name.len() <= 128
                    && matches!(bytes.next(), Some(b'A'..=b'Z' | b'_'))
                    && bytes.all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'_')
                    && seen.insert(name)
            })
    }

    fn resolve(&self) -> Option<AdminCredentials> {
        let required = |key: &str| std::env::var(key).ok().filter(|value| !value.trim().is_empty());
        let token = match &self.security_token_env {
            Some(name) => Some(required(name)?),
            None => None,
        };
        AdminCredentials::try_new(required(&self.access_key_env)?, required(&self.secret_key_env)?, token).ok()
    }
}

/// A validated destination from an owner-only contexts.toml file.
/// Deliberately has no Debug or Serialize implementation.
#[derive(Clone)]
pub struct NamedContext {
    name: String,
    request: DoctorRequest,
    tls: TlsPolicy,
    credentials: Option<References>,
}

/// A diagnostic that cannot contain a file path, parser input or credential.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ContextLoadError(&'static str);

impl ContextLoadError {
    pub fn message(self) -> &'static str {
        self.0
    }
}

impl fmt::Display for ContextLoadError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.0)
    }
}

impl std::error::Error for ContextLoadError {}

/// Failure stages for a named read-only session. No underlying error is retained.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ContextOpenError {
    TlsUnavailable,
    MissingCredential,
    SessionFailed,
}

impl fmt::Display for ContextOpenError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::TlsUnavailable => "The selected context requires verified TLS.",
            Self::MissingCredential => "A credential referenced by the selected context is missing or invalid.",
            Self::SessionFailed => "Could not start a read-only session for the selected context.",
        })
    }
}

impl std::error::Error for ContextOpenError {}

impl NamedContext {
    /// Read an explicit absolute file or the current user's default context file.
    /// Validates all definitions, including those not selected. This is blocking
    /// file I/O. Call from startup or the runtime's blocking executor.
    ///
    /// # Errors
    /// Rejects inaccessible or non-private files, invalid definitions and unknown names.
    pub fn load(name: &str, file: Option<&Path>) -> Result<Self, ContextLoadError> {
        Self::validated(file)?
            .into_iter()
            .find(|context| context.name == name)
            .ok_or(ContextLoadError(
                "Unknown context. Check its exact name in contexts.toml.",
            ))
    }

    /// List the registered names in sorted order, without resolving credentials.
    /// Uses the same blocking, owner-only file read and validation as [Self::load].
    ///
    /// # Errors
    /// Rejects an unreadable or non-private file and any invalid definition.
    pub fn names(file: Option<&Path>) -> Result<Vec<String>, ContextLoadError> {
        Ok(Self::validated(file)?.into_iter().map(|context| context.name).collect())
    }

    fn validated(file: Option<&Path>) -> Result<Vec<Self>, ContextLoadError> {
        let profile;
        let path = if let Some(path) = file {
            path
        } else {
            let variable = if cfg!(windows) { "USERPROFILE" } else { "HOME" };
            let home = std::env::var_os(variable).ok_or(ContextLoadError("No user profile. Supply --context-file."))?;
            profile = PathBuf::from(home).join(".config/rocketmq/contexts.toml");
            &profile
        };
        let text = private_file::read(path, FILE_LIMIT).map_err(|_| {
            ContextLoadError("Check the file path, owner-only permissions, regular file type and 64 KiB limit.")
        })?;
        Self::parse(&text).map_err(ContextLoadError)
    }

    fn parse(text: &str) -> Result<Vec<Self>, &'static str> {
        let config: Config = toml::from_str(text)
            .map_err(|_| "Check contexts.toml for invalid fields, duplicate names or incomplete references.")?;
        if config.contexts.is_empty() || config.contexts.len() > MAX_CONTEXTS {
            return Err("Define between 1 and 32 contexts.");
        }
        let mut contexts = Vec::with_capacity(config.contexts.len());
        let mut names = BTreeSet::new();
        for (name, definition) in config.contexts {
            if !matches!(name.as_bytes().first(), Some(b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9'))
                || name.len() > 64
                || !name.bytes().all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
                || !names.insert(name.to_ascii_lowercase())
            {
                return Err("Check for invalid or ambiguous context names.");
            }
            if definition.credentials.as_ref().is_some_and(|refs| !refs.valid()) {
                return Err("Use distinct uppercase environment variable names for credential references.");
            }
            let request = DoctorRequest::try_new(
                definition.nameserver,
                definition.expected_cluster,
                definition.route_topic,
                definition.expected_masters,
            )
            .map_err(|_| "Check the expected cluster, route topic, NameServer and 1 to 64 unique master endpoints.")?;
            contexts.push(Self {
                name,
                request,
                tls: definition.tls,
                credentials: definition.credentials,
            });
        }
        Ok(contexts)
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn request(&self) -> &DoctorRequest {
        &self.request
    }

    pub fn requires_tls(&self) -> bool {
        self.tls == TlsPolicy::Required
    }

    pub fn has_references(&self) -> bool {
        self.credentials.is_some()
    }

    /// Detect conflicts with other uses of an environment variable without reading it.
    pub fn references_env(&self, name: &str) -> bool {
        self.credentials.as_ref().is_some_and(|creds| {
            creds.access_key_env == name
                || creds.secret_key_env == name
                || creds.security_token_env.as_deref() == Some(name)
        })
    }

    /// Open an isolated read session and return the exact signing identity used
    /// for it. An anonymous definition never reads ambient ACL credentials.
    /// The caller must shut down the session after the last read on every path.
    ///
    /// # Errors
    /// Fails before connecting if verified TLS is unavailable or a configured
    /// reference cannot be resolved. Session errors expose no endpoint or identity.
    pub async fn open(
        &self,
        runtime: Arc<ClientRuntime>,
    ) -> Result<(ReadAdminSession, Option<AdminCredentials>), ContextOpenError> {
        if self.requires_tls() && !cfg!(feature = "tls") {
            return Err(ContextOpenError::TlsUnavailable);
        }
        let credentials = self
            .credentials
            .as_ref()
            .map(|references| references.resolve().ok_or(ContextOpenError::MissingCredential))
            .transpose()?;
        let session = Self::open_pinned(runtime, &self.request, self.requires_tls(), credentials.clone()).await?;
        Ok((session, credentials))
    }

    pub(crate) async fn open_pinned(
        runtime: Arc<ClientRuntime>,
        request: &DoctorRequest,
        requires_tls: bool,
        credentials: Option<AdminCredentials>,
    ) -> Result<ReadAdminSession, ContextOpenError> {
        if requires_tls && !cfg!(feature = "tls") {
            return Err(ContextOpenError::TlsUnavailable);
        }
        // A unique instance prevents the SDK pool from sharing an authenticated
        // connection with a different context in an embedded process.
        let id = SESSION_ID.fetch_add(1, Ordering::Relaxed);
        let mut builder = ReadAdminBuilder::new(runtime)
            .namesrv_addr(request.nameserver())
            .instance_name(format!("admin-doctor-{id}"))
            .admin_group(format!("admin-doctor-{id}"))
            .vip_channel_enabled(false)
            .timeout_millis(2_000);
        builder = if requires_tls {
            builder.require_verified_tls()
        } else {
            builder.use_tls(false)
        };
        if let Some(credentials) = credentials {
            builder = builder.credentials(credentials);
        }
        builder
            .build_and_start()
            .await
            .map_err(|_| ContextOpenError::SessionFailed)
    }
}
