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

use super::super::secret_provider::valid_secret_reference;
use crate::ControlPlaneRequestFailure;
use serde::Deserialize;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use uuid::Uuid;

#[derive(Clone, Default)]
pub(crate) struct GithubSources(Arc<BTreeMap<Uuid, Mapping>>);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Mapping {
    pub(super) id: Uuid,
    pub(super) revision: i32,
    pub(super) tenant_id: Uuid,
    pub(super) cluster_id: Uuid,
    pub(super) resource: String,
    pub(super) environment: String,
    pub(super) repository_id: i64,
    pub(super) repository: String,
    pub(super) workflow_id: i64,
    pub(super) workflow_path: String,
    pub(super) branch: String,
    pub(super) trigger: String,
    pub(super) secret_reference: String,
}

impl GithubSources {
    pub(crate) fn from_env() -> Result<Self, ControlPlaneRequestFailure> {
        let value = match std::env::var("ROCKETMQ_SRE_GITHUB_ACTIONS_MAPPINGS") {
            Ok(value) => value,
            Err(std::env::VarError::NotPresent) => return Ok(Self::default()),
            Err(_) => return Err(invalid()),
        };
        if value.len() > 131072 {
            return Err(invalid());
        }
        let entries: Vec<Mapping> = serde_json::from_str(&value).map_err(|_| invalid())?;
        if entries.len() > 128 {
            return Err(invalid());
        }
        let mut mappings = BTreeMap::new();
        let mut identities = BTreeSet::new();
        for m in entries {
            let repo_parts: Vec<_> = m.repository.split('/').collect();
            if m.id.is_nil()
                || m.tenant_id.is_nil()
                || m.cluster_id.is_nil()
                || m.revision <= 0
                || m.repository_id <= 0
                || m.workflow_id <= 0
                || repo_parts.len() != 2
                || !repo_parts.iter().all(|part| bounded_name(part, 100))
                || !m
                    .workflow_path
                    .strip_prefix(".github/workflows/")
                    .is_some_and(|p| bounded_name(p, 128) && (p.ends_with(".yml") || p.ends_with(".yaml")))
                || !bounded_name(&m.trigger, 64)
                || !bounded_name(&m.environment, 128)
                || !bounded_path(&m.resource, 512)
                || !bounded_path(&m.branch, 255)
                || !valid_secret_reference(&m.secret_reference)
                || !identities.insert((m.repository_id, m.workflow_id, m.branch.clone(), m.trigger.clone()))
                || mappings.insert(m.id, m).is_some()
            {
                return Err(invalid());
            }
        }
        Ok(Self(Arc::new(mappings)))
    }
    pub(super) fn get(&self, id: &Uuid) -> Option<&Mapping> {
        self.0.get(id)
    }
}

fn invalid() -> ControlPlaneRequestFailure {
    ControlPlaneRequestFailure::configuration("invalid GitHub workflow scope configuration")
}
fn bounded_name(s: &str, max: usize) -> bool {
    !s.is_empty()
        && s.len() <= max
        && s != "."
        && s != ".."
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'))
}
fn bounded_path(s: &str, max: usize) -> bool {
    s.len() <= max && s.split('/').all(|p| bounded_name(p, max))
}
