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

use super::*;
use crate::client_adapter::services::errors;
use rocketmq_client_rust::ClientResult;
use std::collections::HashSet;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Write {
    Create,
    Update,
}

pub(super) trait CopyAdmin {
    async fn get_user(&self, broker: CheetahString, name: CheetahString) -> ClientResult<Option<UserInfo>>;
    async fn list_users(&self, broker: CheetahString, filter: CheetahString) -> ClientResult<Vec<UserInfo>>;
    async fn list_acl(
        &self,
        broker: CheetahString,
        subject: CheetahString,
        resource: CheetahString,
    ) -> ClientResult<Vec<AclInfo>>;
    async fn write_user(&self, broker: CheetahString, action: Write, user: UserInfo) -> ClientResult<()>;
    async fn write_acl(&self, broker: CheetahString, action: Write, acl: AclInfo) -> ClientResult<()>;
}

impl CopyAdmin for DefaultMQAdminExt {
    async fn get_user(&self, broker: CheetahString, name: CheetahString) -> ClientResult<Option<UserInfo>> {
        rocketmq_client_rust::AuthAdmin::get_user(self, broker, name).await
    }
    async fn list_users(&self, broker: CheetahString, filter: CheetahString) -> ClientResult<Vec<UserInfo>> {
        rocketmq_client_rust::AuthAdmin::list_users(self, broker, filter).await
    }
    async fn list_acl(
        &self,
        broker: CheetahString,
        subject: CheetahString,
        resource: CheetahString,
    ) -> ClientResult<Vec<AclInfo>> {
        rocketmq_client_rust::AuthAdmin::list_acl(self, broker, subject, resource).await
    }
    async fn write_user(&self, broker: CheetahString, action: Write, user: UserInfo) -> ClientResult<()> {
        match action {
            Write::Create => self.create_user_with_user_info(broker, user).await,
            Write::Update => self.update_user_with_user_info(broker, user).await,
        }
    }
    async fn write_acl(&self, broker: CheetahString, action: Write, acl: AclInfo) -> ClientResult<()> {
        match action {
            Write::Create => self.create_acl_with_acl_info(broker, acl).await,
            Write::Update => self.update_acl_with_acl_info(broker, acl).await,
        }
    }
}

fn invalid_identity() -> CanonicalError {
    errors::broker_operation_failed(
        "copy authentication data",
        "missing, duplicate or inconsistent identity",
    )
}

fn identity(value: Option<&CheetahString>) -> CanonicalResult<&CheetahString> {
    value
        .filter(|name| !name.is_empty() && name.trim() == name.as_str())
        .ok_or_else(invalid_identity)
}

// List filters may return substring matches. Validate the whole response before
// trusting the selected identity, even if a match appears in the first row.
pub(super) async fn exact_acl(
    admin: &impl CopyAdmin,
    broker: &CheetahString,
    subject: &CheetahString,
) -> CanonicalResult<Option<AclInfo>> {
    let records = admin
        .list_acl(broker.clone(), subject.clone(), CheetahString::default())
        .await
        .map_err(|error| errors::mutation_error("copyAcl", error))?;
    let mut names = HashSet::new();
    let mut matched = None;
    for record in records {
        let name = identity(record.subject.as_ref())?;
        if !names.insert(name.clone()) {
            return Err(invalid_identity());
        }
        if name == subject {
            matched = Some(record);
        }
    }
    Ok(matched)
}

#[derive(Default)]
struct WriteReport {
    copied: Vec<CheetahString>,
    failures: Vec<AuthOperationFailure>,
    first_denial: Option<CanonicalError>,
}

impl WriteReport {
    // An uncertain group acknowledgement also leaves the publication fence
    // uncertain. Distinguish the attempted write from the untouched remainder.
    fn stop_group(
        &mut self,
        broker: &CheetahString,
        operation: &'static str,
        attempted: CheetahString,
        remaining: impl Iterator<Item = CheetahString>,
    ) {
        let error = errors::broker_operation_failed(operation, "unconfirmed group write");
        let failure = |name, status| {
            AuthOperationFailure::from_operation_error(broker.clone(), format!("{operation} {name} {status}"), &error)
        };
        self.failures
            .push(failure(attempted, AuthWriteStatus::ReplicationUnconfirmed.as_str()));
        self.failures
            .extend(remaining.map(|name| failure(name, "not_attempted")));
    }

    fn record(
        &mut self,
        broker: &CheetahString,
        operation: &'static str,
        name: CheetahString,
        result: CanonicalResult<()>,
    ) {
        match result {
            Ok(()) => self.copied.push(name),
            Err(error) => {
                self.failures.push(AuthOperationFailure::from_operation_error(
                    broker.clone(),
                    format!("{operation} {name}"),
                    &error,
                ));
                if self.first_denial.is_none() && error.code() == rocketmq_error::AUTH_PERMISSION_DENIED.code() {
                    self.first_denial = Some(error);
                }
            }
        }
    }

    // Only a uniform rejection is a permission error. Preserve every item in a
    // mixed outcome so the caller can distinguish applied and failed writes.
    fn finish(self) -> CanonicalResult<(Vec<CheetahString>, Vec<AuthOperationFailure>)> {
        if let Some(denial) = self.first_denial {
            if self.copied.is_empty()
                && self
                    .failures
                    .iter()
                    .all(|failure| failure.error_code == denial.code().as_str())
            {
                return Err(denial);
            }
        }
        Ok((self.copied, self.failures))
    }
}

fn unconfirmed_group_write(group: Option<&str>, result: &ClientResult<()>) -> bool {
    group.is_some()
        && result
            .as_ref()
            .is_err_and(|error| fanout::classify(error) == AuthWriteStatus::Unconfirmed)
}

async fn confirm_user(
    admin: &impl CopyAdmin,
    broker: &CheetahString,
    name: &CheetahString,
    user: &UserInfo,
) -> CanonicalResult<()> {
    // A rejected or inconclusive read after an acknowledged write is a partial
    // result. Never classify it as permission denial of the original mutation.
    match admin.get_user(broker.clone(), name.clone()).await {
        Ok(Some(actual)) if reconcile::same_user(&actual, user) => Ok(()),
        _ => Err(errors::broker_operation_failed(
            "copyUser",
            "cannot confirm copied user",
        )),
    }
}

pub(super) async fn copy_users(admin: &impl CopyAdmin, request: &CopyUsersRequest) -> CanonicalResult<CopyUsersResult> {
    // Java listUsers may omit passwords. Use the list only for discovery, then
    // fetch the complete record under the caller's own read permissions.
    let names = if let Some(names) = request.usernames() {
        names.to_vec()
    } else {
        admin
            .list_users(request.from_broker().clone(), CheetahString::default())
            .await
            .map_err(|error| errors::mutation_error("copyUser", error))?
            .into_iter()
            .map(|row| identity(row.username.as_ref()).cloned())
            .collect::<CanonicalResult<Vec<_>>>()?
    };
    let mut skipped_usernames = Vec::new();
    let mut users = Vec::with_capacity(names.len());
    let mut seen = HashSet::new();
    for name in names {
        if !seen.insert(name.clone()) {
            return Err(invalid_identity());
        }
        match admin
            .get_user(request.from_broker().clone(), name.clone())
            .await
            .map_err(|error| errors::mutation_error("copyUser", error))?
        {
            Some(user) if reconcile::complete_user(&user, &name) => users.push((name, user)),
            // A listed user or an approved proposal must still exist.
            None if request.usernames().is_some() && !super::super::operator::active() => skipped_usernames.push(name),
            _ => return Err(invalid_identity()),
        }
    }

    // A failed lookup anywhere in this batch must leave the destination untouched.
    let mut plan = Vec::with_capacity(users.len());
    for (name, user) in users {
        let action = match admin
            .get_user(request.to_broker().clone(), name.clone())
            .await
            .map_err(|error| errors::mutation_error("copyUser", error))?
        {
            Some(target) if reconcile::complete_user(&target, &name) => Write::Update,
            Some(_) => return Err(invalid_identity()),
            None => Write::Create,
        };
        plan.push((name, action, user));
    }

    let mut report = WriteReport::default();
    let mut plan = plan.into_iter();
    while let Some((name, action, user)) = plan.next() {
        let result = admin
            .write_user(request.to_broker().clone(), action, user.clone())
            .await;
        if unconfirmed_group_write(request.target_group.as_deref(), &result) {
            report.stop_group(request.to_broker(), "copyUser", name, plan.map(|(name, ..)| name));
            break;
        }
        let result = match result {
            Ok(()) => confirm_user(admin, request.to_broker(), &name, &user).await,
            Err(error) => Err(errors::mutation_error("copyUser", error)),
        };
        report.record(request.to_broker(), "copyUser", name, result);
    }
    let (copied_usernames, failures) = report.finish()?;
    Ok(CopyUsersResult {
        copied_usernames,
        skipped_usernames,
        failures,
    })
}

pub(super) async fn copy_acl(admin: &impl CopyAdmin, request: &CopyAclRequest) -> CanonicalResult<CopyAclResult> {
    let acls = if let Some(subjects) = request.subjects() {
        let mut acls = Vec::with_capacity(subjects.len());
        for subject in subjects {
            let acl = exact_acl(admin, request.from_broker(), subject)
                .await?
                .ok_or_else(invalid_identity)?;
            acls.push(acl);
        }
        acls
    } else {
        admin
            .list_acl(
                request.from_broker().clone(),
                CheetahString::default(),
                CheetahString::default(),
            )
            .await
            .map_err(|error| errors::mutation_error("copyAcl", error))?
    };

    let mut plan = Vec::with_capacity(acls.len());
    let mut seen = HashSet::new();
    for acl in acls {
        let subject = identity(acl.subject.as_ref())?.clone();
        if !seen.insert(subject.clone()) {
            return Err(invalid_identity());
        }
        let action = if exact_acl(admin, request.to_broker(), &subject).await?.is_some() {
            Write::Update
        } else {
            Write::Create
        };
        plan.push((subject, action, acl));
    }

    let mut report = WriteReport::default();
    let mut plan = plan.into_iter();
    while let Some((subject, action, acl)) = plan.next() {
        let result = admin.write_acl(request.to_broker().clone(), action, acl).await;
        if unconfirmed_group_write(request.target_group.as_deref(), &result) {
            report.stop_group(
                request.to_broker(),
                "copyAcl",
                subject,
                plan.map(|(subject, ..)| subject),
            );
            break;
        }
        let result = result.map_err(|error| errors::mutation_error("copyAcl", error));
        report.record(request.to_broker(), "copyAcl", subject, result);
    }
    let (copied_subjects, failures) = report.finish()?;
    Ok(CopyAclResult {
        copied_subjects,
        skipped_subjects: Vec::new(),
        failures,
    })
}

#[cfg(test)]
mod tests;
