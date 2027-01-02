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

//! Conservative state checks after a lost acknowledgement. A read failure or
//! an ambiguous identity never justifies a second write or a success result.

use super::*;
use crate::client_adapter::services::auth::copy::{exact_acl, CopyAdmin};
use crate::core::acl_workspace::{canonical_resource, canonical_subject};

impl Mutation<'_> {
    pub(super) async fn observed(&self, admin: &impl CopyAdmin, addr: &CheetahString) -> bool {
        match self {
            Self::CreateUser(r) => {
                matches_user(
                    admin,
                    addr,
                    &r.username,
                    Some(&r.password),
                    Some(if r.user_type.is_empty() {
                        "Normal"
                    } else {
                        r.user_type.as_str()
                    }),
                    Some("Enable"),
                )
                .await
            }
            Self::UpdateUser(r) => {
                matches_user(admin, addr, &r.username, r.password(), r.user_type(), r.user_status()).await
            }
            Self::DeleteUser(r) => {
                let subject = CheetahString::from(format!("User:{}", r.username));
                canonical_subject(&subject)
                    && matches!(admin.get_user(addr.clone(), r.username.clone()).await, Ok(None))
                    && matches!(admin.list_users(addr.clone(), r.username.clone()).await, Ok(rows)
                        if reconcile::absent_from_listing(&rows, &r.username))
                    && matches!(exact_acl(admin, addr, &subject).await, Ok(None))
            }
            Self::CreateAcl(r) => matches_acl(admin, addr, &r.subject, &r.build_acl_info()).await,
            Self::UpdateAcl(r) => matches_acl(admin, addr, &r.subject, &r.build_acl_info()).await,
            Self::DeleteAcl(r) => deleted_acl(admin, addr, r).await,
        }
    }
}

// Broker accepts a bare username and normalizes the subject. Never infer absence
// by searching the returned records for an unnormalized key.
fn user_subject(subject: &str) -> Option<CheetahString> {
    let name = match subject.split_once(':') {
        Some((kind, name)) if kind.eq_ignore_ascii_case("User") => name.trim(),
        Some(_) => return None,
        None => subject.trim(),
    };
    let key = format!("User:{name}");
    canonical_subject(&key).then(|| key.into())
}

async fn deleted_acl(admin: &impl CopyAdmin, addr: &CheetahString, req: &DeleteAclRequest) -> bool {
    let Some(subject) = user_subject(&req.subject) else {
        return false;
    };
    let acl = match exact_acl(admin, addr, &subject).await {
        Ok(None) => return true,
        Ok(Some(acl)) => acl,
        Err(_) => return false,
    };
    // Scoped deletes without a policy type only affect Custom. Non-canonical
    // resource aliases may still resolve to an existing entry on the Broker.
    let Some(resource) = req.resource().filter(|r| canonical_resource(r)) else {
        return false;
    };
    let Some(policies) = acl.policies.as_deref().filter(|p| !p.is_empty()) else {
        return false;
    };
    let mut seen_custom = false;
    for policy in policies {
        let kind = policy.policy_type.as_deref().unwrap_or("Custom");
        if kind.eq_ignore_ascii_case("Default") {
            continue;
        }
        if seen_custom || !kind.eq_ignore_ascii_case("Custom") {
            return false;
        }
        seen_custom = true;
        let Some(entries) = policy.entries.as_deref() else {
            return false;
        };
        if !entries.iter().all(|entry| {
            entry
                .resource
                .as_deref()
                .is_some_and(|name| canonical_resource(name) && name != resource)
        }) {
            return false;
        }
    }
    true
}

async fn matches_user(
    admin: &impl CopyAdmin,
    addr: &CheetahString,
    username: &CheetahString,
    password: Option<&str>,
    user_type: Option<&str>,
    status: Option<&str>,
) -> bool {
    let Ok(Some(user)) = admin.get_user(addr.clone(), username.clone()).await else {
        return false;
    };
    user.username.as_ref() == Some(username)
        && password
            .is_none_or(|secret| reconcile::credential_available(secret) && user.password.as_deref() == Some(secret))
        && user_type.is_none_or(|kind| user.user_type.as_deref().is_some_and(|s| s.eq_ignore_ascii_case(kind)))
        && status.is_none_or(|state| {
            user.user_status
                .as_deref()
                .is_some_and(|s| s.eq_ignore_ascii_case(state))
        })
}

async fn matches_acl(
    admin: &impl CopyAdmin,
    addr: &CheetahString,
    subject: &CheetahString,
    requested: &AclInfo,
) -> bool {
    let Some(subject) = user_subject(subject) else {
        return false;
    };
    let Ok(Some(actual)) = exact_acl(admin, addr, &subject).await else {
        return false;
    };
    let Some(policies) = actual.policies.as_ref() else {
        return false;
    };
    // An ACL update merges entries. Ignore unrelated grants but never count
    // an entry on the wrong resource or in a different policy as evidence.
    let Some(wanted) = requested
        .policies
        .as_ref()
        .and_then(|p| p.first())
        .and_then(|p| p.entries.as_ref())
    else {
        return false;
    };
    let mut custom = policies.iter().filter(|p| {
        p.policy_type
            .as_deref()
            .is_none_or(|t| t.eq_ignore_ascii_case("Custom"))
    });
    let Some(entries) = custom.next().and_then(|p| p.entries.as_ref()) else {
        return false;
    };
    custom.next().is_none()
        && !wanted.is_empty()
        && wanted.iter().all(|expected| {
            let mut found = entries.iter().filter(|e| e.resource == expected.resource);
            let Some(entry) = found.next() else { return false };
            found.next().is_none()
                && expected.resource.is_some()
                && entry
                    .decision
                    .as_ref()
                    .zip(expected.decision.as_ref())
                    .is_some_and(|(a, b)| a.eq_ignore_ascii_case(b))
                && same_values(entry.actions.as_deref(), expected.actions.as_deref())
                && same_values(entry.source_ips.as_deref(), expected.source_ips.as_deref())
        })
}

fn same_values(left: Option<&[CheetahString]>, right: Option<&[CheetahString]>) -> bool {
    let mut left = left.unwrap_or_default().to_vec();
    let mut right = right.unwrap_or_default().to_vec();
    left.sort_unstable();
    right.sort_unstable();
    left == right
}
