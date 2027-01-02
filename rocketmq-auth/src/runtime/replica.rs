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

//! Full snapshots of broker-managed users and ACLs. Keep these records out of
//! Debug and error chains because both the credentials and policies are private.

use std::collections::BTreeMap;

use rocketmq_security_api::Action;
use serde::Deserialize;
use serde::Serialize;

use super::*;
use crate::authentication::acl_client_rpc_hook::INNER_CLIENT_CREDENTIALS_FILE_ENV;
use crate::authorization::enums::decision::Decision;
use crate::authorization::model::environment::Environment;

#[cfg(test)]
mod tests;

const FORMAT_VERSION: u8 = 1;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Snapshot {
    version: u8,
    users: Vec<Account>,
}

// Nest the ACL under its owner so a wire record can never name a second subject.
// A required empty policies array represents a user without an ACL.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Account {
    username: CheetahString,
    password: CheetahString,
    user_type: UserType,
    user_status: UserStatus,
    policies: Vec<PolicyRecord>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct PolicyRecord {
    policy_type: PolicyType,
    entries: Vec<EntryRecord>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct EntryRecord {
    resource: String,
    actions: Vec<u8>,
    source_ips: Vec<String>,
    decision: u8,
}

#[derive(Default)]
struct DynamicMetadata {
    users: BTreeMap<String, User>,
    acls: BTreeMap<String, Acl>,
}

fn invalid_snapshot() -> AuthServiceError {
    AuthServiceError::serialization_failed(AuthOperation::DecodeMetadata)
}

fn invalid_source() -> AuthServiceError {
    AuthServiceError::serialization_failed(AuthOperation::EncodeMetadata)
}

impl ProviderRegistry {
    /// Serializes a Broker admin write with other writes, ACL imports, and
    /// replica installations that share these providers. This covers the entire
    /// user/ACL operation, including the checks before the first provider write.
    ///
    /// The operation must use the metadata handles directly. Capturing or
    /// installing a replica snapshot, importing ACLs, or starting another admin
    /// write here would wait on the same gate. Publish only after this returns.
    pub async fn with_admin_mutation<F: std::future::Future>(&self, operation: F) -> F::Output {
        let _guard = self.replica_gate.lock().await;
        let _invalidate = InvalidateOnDrop(Some(self));
        operation.await
    }

    // Called on the bounded provider startup lane. An unavailable secret must
    // prevent replication without changing startup for unrelated auth users.
    pub(super) fn load_mounted_inner_user(&mut self, config: &AuthConfig) {
        if config.inner_client_authentication_credentials.trim().is_empty() {
            self.mounted_inner_user = crate::AclClientRpcHook::from_auth_config(config)
                .ok()
                .flatten()
                .map(|hook| hook.access_key().clone());
        }
    }

    fn local_identities(&self, config: &AuthConfig) -> AuthServiceResult<HashSet<String>> {
        let mut local = self.acl_managed_access_keys()?;
        local.extend(initial_users(config).map(|user| user.username().to_string()));
        // The signing hook also accepts legacy spellings of accessKey and
        // trims whitespace. Protect its principal even if it wasn't seeded.
        if let Some(hook) = crate::AclClientRpcHook::from_credentials_json(
            config.inner_client_authentication_credentials.as_str(),
            config.signature_algorithm,
        )? {
            local.insert(hook.access_key().to_string());
        }
        if let Some(name) = &self.mounted_inner_user {
            local.insert(name.to_string());
        } else if config.inner_client_authentication_credentials.trim().is_empty()
            && std::env::var_os(INNER_CLIENT_CREDENTIALS_FILE_ENV).is_some()
        {
            return Err(AuthServiceError::new(
                AuthOperation::LoadSecret,
                AuthFailureKind::Unavailable,
            ));
        }
        Ok(local)
    }

    /// Captures a deterministic, versioned snapshot containing credentials and policies.
    /// Callers must serialize admin mutations with capture and restrict the returned
    /// bytes to authenticated replica traffic. Never log or expose the payload.
    /// Use [`Self::capture_durable_replica_snapshot`] for HA publication and acknowledgement.
    ///
    /// # Errors
    /// Returns an error if a provider cannot be read or a record cannot be represented.
    pub async fn capture_replica_snapshot(&self, config: &AuthConfig) -> AuthServiceResult<Vec<u8>> {
        let _guard = self.replica_gate.lock().await;
        let _operation = self.owner.admission.enter()?;
        self.encode_replica_snapshot(config).await
    }

    /// Captures private replica bytes only when both local snapshots are durable.
    /// A retry confirms interrupted writes even when memory already matches the
    /// requested revision. Restrict the payload to authenticated replica traffic.
    ///
    /// # Errors
    /// Requires a file-backed registry with a metadata I/O actor. Returns an error
    /// if encoding or either durability confirmation fails. A blank file loaded
    /// at startup requires a complete installation before publication.
    pub async fn capture_durable_replica_snapshot(&self, config: &AuthConfig) -> AuthServiceResult<Vec<u8>> {
        let _guard = self.replica_gate.lock().await;
        let _operation = self.owner.admission.enter()?;
        let store = self.replica_store.as_ref().ok_or_else(|| {
            AuthServiceError::new(AuthOperation::WriteMetadata, AuthFailureKind::InvalidConfiguration)
        })?;
        let bytes = self.encode_replica_snapshot(config).await?;
        store.confirm_publication().await?;
        Ok(bytes)
    }

    async fn encode_replica_snapshot(&self, config: &AuthConfig) -> AuthServiceResult<Vec<u8>> {
        let local = self.local_identities(config)?;
        let metadata = self.dynamic_metadata(&local).await?;
        serde_json::to_vec(&metadata.into_snapshot()?).map_err(|_| invalid_source())
    }

    /// Replaces dynamic metadata only. The caller must verify the source and
    /// freshness of the snapshot and serialize admin mutations with installation.
    /// File-backed local providers with a metadata I/O actor confirm both snapshots
    /// before returning success. Other providers retain their own write semantics.
    ///
    /// # Errors
    /// Rejects invalid snapshots and local identity collisions before any write.
    /// Provider errors can interrupt individual writes. Retry the full snapshot to
    /// converge and only acknowledge successful installation.
    pub async fn install_replica_snapshot(&self, config: &AuthConfig, bytes: &[u8]) -> AuthServiceResult<()> {
        let snapshot: Snapshot = serde_json::from_slice(bytes).map_err(|_| invalid_snapshot())?;
        let _guard = self.replica_gate.lock().await;
        let _operation = self.owner.admission.enter()?;
        let local = self.local_identities(config)?;
        let desired = snapshot.into_metadata(&local)?;
        let current = self.dynamic_metadata(&local).await?;
        if let Some(store) = &self.replica_store {
            store.reconcile_pending().await?;
        }
        self.replace_dynamic_metadata(current, desired).await?;
        if let Some(store) = &self.replica_store {
            store.confirm_installation().await?;
        }
        Ok(())
    }

    async fn dynamic_metadata(&self, local: &HashSet<String>) -> AuthServiceResult<DynamicMetadata> {
        let mut metadata = DynamicMetadata::default();
        for user in self.owner.users.list_user(None).await? {
            let name = user.username().as_str();
            if !local.contains(name) && metadata.users.insert(name.to_owned(), user).is_some() {
                return Err(invalid_source());
            }
        }
        for acl in self.owner.acls.list_acl(None, None).await? {
            let name = acl.subject_key().strip_prefix("User:").ok_or_else(invalid_source)?;
            if !local.contains(name) && metadata.acls.insert(name.to_owned(), acl).is_some() {
                return Err(invalid_source());
            }
        }
        Ok(metadata)
    }

    async fn replace_dynamic_metadata(
        &self,
        current: DynamicMetadata,
        desired: DynamicMetadata,
    ) -> AuthServiceResult<()> {
        let mut invalidate = InvalidateOnDrop(None);
        let users = &self.owner.users;
        let acls = &self.owner.acls;

        // Revoke removed credentials first. If both credentials and grants
        // change, the old principal must never see its replacement's grants.
        for (name, previous) in &current.users {
            match desired.users.get(name) {
                None => {
                    invalidate.0 = Some(self);
                    users.delete_user(name).await?;
                }
                Some(next)
                    if !same_user(previous, next)
                        && previous.user_status() != Some(UserStatus::Disable)
                        && current.acls.get(name) != desired.acls.get(name) =>
                {
                    let mut disabled = previous.clone();
                    disabled.set_user_status(UserStatus::Disable);
                    invalidate.0 = Some(self);
                    users.update_user(disabled).await?;
                }
                _ => {}
            }
        }
        // Replace complete policies, including removals. This also cleans up
        // orphaned ACLs left by a previous interrupted installation.
        for name in current.acls.keys() {
            if !desired.acls.contains_key(name) {
                invalidate.0 = Some(self);
                acls.delete_acl(&User::of(name.as_str())).await?;
            }
        }
        for (name, acl) in desired.acls {
            match current.acls.get(&name) {
                Some(previous) if *previous == acl => continue,
                Some(_) => {
                    invalidate.0 = Some(self);
                    acls.update_acl(acl).await?;
                }
                None => {
                    invalidate.0 = Some(self);
                    acls.create_acl(acl).await?;
                }
            }
        }
        // Users are enabled only after their final policies are in place.
        for (name, user) in desired.users {
            match current.users.get(&name) {
                Some(previous) if same_user(previous, &user) => continue,
                Some(_) => {
                    invalidate.0 = Some(self);
                    users.update_user(user).await?;
                }
                None => {
                    invalidate.0 = Some(self);
                    users.create_user(user).await?;
                }
            }
        }
        Ok(())
    }
}

// A cancelled or failed write may already have changed the backing provider.
pub(super) struct InvalidateOnDrop<'a>(pub(super) Option<&'a ProviderRegistry>);

impl Drop for InvalidateOnDrop<'_> {
    fn drop(&mut self) {
        if let Some(registry) = self.0 {
            registry.advance_acl_generation();
        }
    }
}

fn same_user(left: &User, right: &User) -> bool {
    left.username() == right.username()
        && left.password() == right.password()
        && left.user_type() == right.user_type()
        && left.user_status() == right.user_status()
}

impl DynamicMetadata {
    fn into_snapshot(mut self) -> AuthServiceResult<Snapshot> {
        let mut users = Vec::with_capacity(self.users.len());
        for (name, user) in self.users {
            let password = user
                .password()
                .filter(|value| !value.trim().is_empty())
                .ok_or_else(invalid_source)?;
            if name.trim().is_empty() {
                return Err(invalid_source());
            }
            let policies = match self.acls.remove(&name) {
                None => Vec::new(),
                Some(acl) if acl.policies().is_empty() => return Err(invalid_source()),
                Some(acl) => acl
                    .policies()
                    .iter()
                    .map(PolicyRecord::from_policy)
                    .collect::<AuthServiceResult<_>>()?,
            };
            users.push(Account {
                username: user.username().clone(),
                password: password.clone(),
                user_type: user.user_type().ok_or_else(invalid_source)?,
                user_status: user.user_status().ok_or_else(invalid_source)?,
                policies,
            });
        }
        if !self.acls.is_empty() {
            return Err(invalid_source());
        }
        Ok(Snapshot {
            version: FORMAT_VERSION,
            users,
        })
    }
}

impl Snapshot {
    fn into_metadata(self, local: &HashSet<String>) -> AuthServiceResult<DynamicMetadata> {
        if self.version != FORMAT_VERSION {
            return Err(invalid_snapshot());
        }
        let mut metadata = DynamicMetadata::default();
        for account in self.users {
            let name = account.username.to_string();
            if name.trim().is_empty()
                || account.password.trim().is_empty()
                || local.contains(&name)
                || metadata.users.contains_key(&name)
            {
                return Err(invalid_snapshot());
            }
            let mut user = User::of_with_type(account.username, account.password, account.user_type);
            user.set_user_status(account.user_status);
            if !account.policies.is_empty() {
                let mut types = HashSet::new();
                let mut policies = Vec::with_capacity(account.policies.len());
                for record in account.policies {
                    if !types.insert(record.policy_type.code()) {
                        return Err(invalid_snapshot());
                    }
                    policies.push(record.into_policy()?);
                }
                metadata
                    .acls
                    .insert(name.clone(), Acl::of_subject_and_policies(&user, policies));
            }
            metadata.users.insert(name, user);
        }
        Ok(metadata)
    }
}

impl PolicyRecord {
    fn from_policy(policy: &Policy) -> AuthServiceResult<Self> {
        let mut entries = Vec::with_capacity(policy.entries().len());
        for entry in policy.entries() {
            entries.push(EntryRecord {
                resource: entry.resource().resource_key().ok_or_else(invalid_source)?,
                actions: entry.actions().iter().map(|action| action.code()).collect(),
                source_ips: entry
                    .environment()
                    .map(|env| env.source_ips().clone())
                    .unwrap_or_default(),
                decision: entry.decision().code(),
            });
        }
        Ok(Self {
            policy_type: policy.policy_type(),
            entries,
        })
    }

    fn into_policy(self) -> AuthServiceResult<Policy> {
        if self.entries.is_empty() {
            return Err(invalid_snapshot());
        }
        let mut resources = HashSet::new();
        let mut entries = Vec::with_capacity(self.entries.len());
        for record in self.entries {
            let resource = Resource::of_str(&record.resource).ok_or_else(invalid_snapshot)?;
            if resource.resource_type() == ResourceType::Unknown
                || resource.resource_key().as_ref() != Some(&record.resource)
                || !resources.insert(record.resource)
                || record.actions.is_empty()
                || record.source_ips.iter().any(|ip| ip.trim().is_empty())
            {
                return Err(invalid_snapshot());
            }
            let mut actions = Vec::with_capacity(record.actions.len());
            for code in record.actions {
                let action = Action::try_from(code).map_err(|_| invalid_snapshot())?;
                if matches!(action, Action::Unknown | Action::Any) || actions.contains(&action) {
                    return Err(invalid_snapshot());
                }
                actions.push(action);
            }
            let decision = Decision::try_from(record.decision).map_err(|_| invalid_snapshot())?;
            entries.push(PolicyEntry::of(
                resource,
                actions,
                Environment::of_list(record.source_ips),
                decision,
            ));
        }
        Ok(Policy::of_entries(self.policy_type, entries))
    }
}
