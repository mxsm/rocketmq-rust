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

//! Exact, operator-initiated repair of one dynamic identity between two brokers.

use super::copy::{self, CopyAdmin};
use super::*;
use crate::client_adapter::services::errors;
use crate::core::acl_workspace::{AclEntryWrite, AclExactWrite};
use crate::core::security::AdminCredentials;
use rocketmq_client_rust::{AclWorkspaceWrite, ClientRuntime, MQAdminAclWorkspaceMutationExt};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReconcileMode {
    Check,
    Apply,
    /// Also remove entries, or the entire user, missing at the source.
    ApplyAndPrune,
}

/// Exactly one source, destination, and username. No wildcard or cluster expansion.
pub struct ReconcileRequest {
    source: CheetahString,
    target: CheetahString,
    username: CheetahString,
    mode: ReconcileMode,
    target_group: Option<String>,
}

impl ReconcileRequest {
    /// # Errors
    /// Rejects blank addresses, identical endpoints and ambiguous user selectors.
    pub fn try_new(source: &str, target: &str, username: &str, mode: ReconcileMode) -> CanonicalResult<Self> {
        let source = trim_required_cheetah("fromBroker", source)?;
        let target = trim_required_cheetah("toBroker", target)?;
        let username = trim_required_cheetah("username", username)?;
        if source.eq_ignore_ascii_case(&target)
            || !fanout::valid_endpoint(&source)
            || !fanout::valid_endpoint(&target)
            || username.as_str().contains([':', ',', '*'])
            || username.chars().any(char::is_control)
        {
            return Err(errors::admin_validation_failed(
                "reconcile",
                "select two brokers and one username",
            ));
        }
        Ok(Self {
            source,
            target,
            username,
            mode,
            target_group: None,
        })
    }

    /// Opt into writes to the named Controller HA group. Checks remain read-only.
    pub fn with_target_group(mut self, group: Option<String>) -> Self {
        self.target_group = group;
        self
    }

    fn subject(&self) -> CheetahString {
        format!("User:{}", self.username).into()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UserChange {
    Unchanged,
    Create,
    Update,
    Delete,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReconcileStatus {
    Consistent,
    Drift,
    PruneRequired,
    Repaired,
    /// No rollback was attempted. Recheck both addresses before another repair.
    Incomplete,
    /// The target may have applied a write without confirming group replication.
    ReplicationUnconfirmed,
}

/// Only change counts are exposed. User data and policy documents stay inside the adapter.
#[derive(Clone, Debug)]
pub struct ReconcileReport {
    pub status: ReconcileStatus,
    pub user: UserChange,
    pub acl_upserts: usize,
    pub acl_removals: usize,
    pub confirmed_writes: usize,
}

impl AuthService {
    /// Checks or repairs one destination from an explicit authoritative broker.
    /// Changes to the destination are sequential and do not form a transaction.
    ///
    /// # Errors
    /// Returns invalid request data, failed preflight reads or a confirmed initial rejection.
    /// Check the report for drift, incomplete operations and required prune permission.
    pub async fn reconcile_with_credentials(
        request: ReconcileRequest,
        credentials: Option<AdminCredentials>,
        client_runtime: Arc<ClientRuntime>,
    ) -> CanonicalResult<ReconcileReport> {
        let builder = admin_builder_with_credentials(AdminBuilder::new(), credentials, client_runtime);
        let mut admin = if request.mode == ReconcileMode::Check {
            builder.build_and_start().await?
        } else {
            scope::maintenance_session(
                builder,
                &request.source,
                &request.target,
                request.target_group.as_deref(),
            )
            .await?
        };
        let result = reconcile(&*admin, &request).await;
        admin.shutdown().await;
        result
    }
}

type EntryKey = (CheetahString, CheetahString);

#[derive(Clone, PartialEq, Eq)]
struct Rule {
    actions: Vec<String>,
    source_ips: Vec<String>,
    decision: String,
}

#[derive(Default)]
struct Snapshot {
    user: Option<UserInfo>,
    rules: BTreeMap<EntryKey, Rule>,
}

fn invalid_metadata() -> CanonicalError {
    errors::broker_operation_failed("reconcile", "unverifiable authentication metadata")
}

fn sorted(values: Option<&[CheetahString]>) -> CanonicalResult<Vec<String>> {
    let mut out = Vec::new();
    for value in values.unwrap_or_default() {
        if value.is_empty() || value.trim() != value.as_str() {
            return Err(invalid_metadata());
        }
        out.push(value.to_string());
    }
    out.sort_unstable();
    out.dedup();
    Ok(out)
}

pub(super) fn credential_available(password: &str) -> bool {
    let value = password.trim();
    !value.is_empty()
        && !value.chars().all(|c| matches!(c, '*' | '•'))
        && ![REDACTED, "[redacted]", "<masked>", "[masked]"]
            .iter()
            .any(|mask| value.eq_ignore_ascii_case(mask))
}

pub(super) fn complete_user(user: &UserInfo, name: &CheetahString) -> bool {
    !name.is_empty()
        && name.trim() == name.as_str()
        && user.username.as_ref() == Some(name)
        && matches!(user.user_type.as_deref(), Some("Normal" | "Super"))
        && matches!(user.user_status.as_deref(), Some("enable" | "disable"))
        && user.password.as_deref().is_some_and(credential_available)
}

pub(super) fn same_user(left: &UserInfo, right: &UserInfo) -> bool {
    left.username == right.username
        && left.user_type == right.user_type
        && left.user_status == right.user_status
        && left.password == right.password
}

pub(super) fn absent_from_listing(users: &[UserInfo], username: &CheetahString) -> bool {
    users.iter().all(|row| {
        row.username
            .as_ref()
            .is_some_and(|name| !name.trim().is_empty() && name.trim() == name.as_str() && name != username)
    })
}

impl Snapshot {
    async fn read(admin: &impl CopyAdmin, req: &ReconcileRequest, addr: &CheetahString) -> CanonicalResult<Self> {
        let user = admin
            .get_user(addr.clone(), req.username.clone())
            .await
            .map_err(|err| errors::mutation_error("reconcile", err))?;
        if let Some(user) = &user {
            if !complete_user(user, &req.username) {
                return Err(invalid_metadata());
            }
        } else if addr == &req.source {
            // A successful GET without a body is the wire representation of absence.
            // Require an independent successful list before treating it as a withdrawal.
            let users = admin
                .list_users(addr.clone(), req.username.clone())
                .await
                .map_err(|err| errors::mutation_error("reconcile", err))?;
            if !absent_from_listing(&users, &req.username) {
                return Err(invalid_metadata());
            }
        }
        let subject = req.subject();
        let acl = copy::exact_acl(admin, addr, &subject).await?;
        let mut rules = BTreeMap::new();
        if let Some(acl) = &acl {
            if user.is_none() {
                return Err(invalid_metadata());
            }
            let mut policy_types = BTreeSet::new();
            for policy in policy_rows(acl.policies.as_deref())? {
                let kind = policy.policy_type.as_deref().unwrap_or("Custom");
                if !policy_types.insert(kind) {
                    return Err(invalid_metadata());
                }
                for entry in policy_rows(policy.entries.as_deref())? {
                    let resource = entry.resource.as_ref().ok_or_else(invalid_metadata)?;
                    let rule = Rule {
                        actions: sorted(entry.actions.as_deref())?,
                        source_ips: sorted(entry.source_ips.as_deref())?,
                        decision: entry.decision.as_ref().ok_or_else(invalid_metadata)?.to_string(),
                    };
                    AclExactWrite::Policy {
                        create: false,
                        subject: subject.to_string(),
                        policy_type: kind.into(),
                        entry: AclEntryWrite {
                            resource: resource.to_string(),
                            actions: rule.actions.clone(),
                            source_ips: rule.source_ips.clone(),
                            decision: rule.decision.clone(),
                        },
                    }
                    .validate(addr.as_str())
                    .map_err(|_| invalid_metadata())?;
                    if rules.insert((kind.into(), resource.clone()), rule).is_some() {
                        return Err(invalid_metadata());
                    }
                }
            }
        }
        Ok(Self { user, rules })
    }

    // Both brokers merge by (policy type, resource). Keep unchanged entries off
    // the wire, including native actions that a Java destination cannot represent.
    fn acl_delta(&self, target: &Self, subject: CheetahString) -> CanonicalResult<AclInfo> {
        let mut delta = BTreeMap::<CheetahString, Vec<PolicyEntryInfo>>::new();
        for (key, rule) in &self.rules {
            if target.rules.get(key) == Some(rule) {
                continue;
            }
            // Java AclConverter skips unknown actions, potentially dropping part of a deny.
            if rule.actions.iter().any(|action| {
                !matches!(
                    action.as_str(),
                    "All" | "Pub" | "Sub" | "Create" | "Update" | "Delete" | "Get" | "List"
                )
            }) {
                return Err(invalid_metadata());
            }
            delta.entry(key.0.clone()).or_default().push(PolicyEntryInfo {
                resource: Some(key.1.clone()),
                actions: Some(rule.actions.iter().map(|s| s.as_str().into()).collect()),
                source_ips: (!rule.source_ips.is_empty())
                    .then(|| rule.source_ips.iter().map(|s| s.as_str().into()).collect()),
                decision: Some(rule.decision.as_str().into()),
            });
        }
        let policies = delta
            .into_iter()
            .map(|(kind, entries)| PolicyInfo {
                policy_type: Some(kind),
                entries: Some(entries),
            })
            .collect();
        Ok(AclInfo {
            subject: Some(subject),
            policies: Some(policies),
        })
    }

    fn change(&self, target: &Self) -> UserChange {
        match (&self.user, &target.user) {
            (Some(_), None) => UserChange::Create,
            (None, Some(_)) => UserChange::Delete,
            (Some(a), Some(b)) if !same_user(a, b) => UserChange::Update,
            _ => UserChange::Unchanged,
        }
    }

    fn same(&self, other: &Self) -> bool {
        self.change(other) == UserChange::Unchanged && self.rules == other.rules
    }

    fn report(&self, target: &Self) -> ReconcileReport {
        let user = self.change(target);
        let acl_upserts = self
            .rules
            .iter()
            .filter(|(k, v)| target.rules.get(*k) != Some(*v))
            .count();
        let acl_removals = target.rules.keys().filter(|k| !self.rules.contains_key(*k)).count();
        ReconcileReport {
            status: if user == UserChange::Unchanged && acl_upserts == 0 && acl_removals == 0 {
                ReconcileStatus::Consistent
            } else {
                ReconcileStatus::Drift
            },
            user,
            acl_upserts,
            acl_removals,
            confirmed_writes: 0,
        }
    }
}

fn policy_rows<T>(rows: Option<&[T]>) -> CanonicalResult<&[T]> {
    rows.filter(|items| !items.is_empty()).ok_or_else(invalid_metadata)
}

fn set_status(name: &CheetahString, status: &'static str) -> AclWorkspaceWrite {
    // Both Rust and Java preserve omitted fields on update. Avoid replaying
    // credentials while disabling the old identity or activating the new one.
    AclWorkspaceWrite::UpdateUser(UserInfo {
        username: Some(name.clone()),
        user_status: Some(status.into()),
        ..Default::default()
    })
}

fn plan(
    req: &ReconcileRequest,
    source: &Snapshot,
    target: &Snapshot,
    report: &ReconcileReport,
) -> CanonicalResult<Vec<AclWorkspaceWrite>> {
    if report.user == UserChange::Delete {
        // Broker deletion also removes this user's ACL. Verify both after the RPC.
        return Ok(vec![AclWorkspaceWrite::DeleteUser {
            username: req.username.clone(),
        }]);
    }
    let desired = source.user.as_ref().ok_or_else(invalid_metadata)?;
    if report.acl_upserts == 0 && report.acl_removals == 0 {
        return Ok(match report.user {
            UserChange::Create => vec![AclWorkspaceWrite::CreateUser(desired.clone())],
            UserChange::Update => vec![AclWorkspaceWrite::UpdateUser(desired.clone())],
            UserChange::Unchanged => Vec::new(),
            UserChange::Delete => return Err(invalid_metadata()),
        });
    }

    // Verify each stage before proceeding. In particular no new credentials can
    // be used with the destination's old grants, even if pruning is interrupted.
    let mut writes = Vec::new();
    let mut staged = desired.clone();
    staged.user_status = Some("disable".into());
    if let Some(previous) = &target.user {
        if previous.user_status.as_deref() == Some("enable") {
            writes.push(set_status(&req.username, "disable"));
        }
        if previous.password != staged.password || previous.user_type != staged.user_type {
            writes.push(AclWorkspaceWrite::UpdateUser(staged));
        }
    } else {
        writes.push(AclWorkspaceWrite::CreateUser(staged));
    }
    // Both brokers merge by (policy type, resource). An update cannot remove a stale grant.
    if report.acl_upserts > 0 {
        let acl = source.acl_delta(target, req.subject())?;
        writes.push(if target.rules.is_empty() {
            AclWorkspaceWrite::CreatePolicy(acl)
        } else {
            AclWorkspaceWrite::UpdatePolicy(acl)
        });
    }
    // Retain target-only denies until all grants have been reconciled.
    for decision in ["Allow", "Deny"] {
        for (key, rule) in &target.rules {
            if !source.rules.contains_key(key) && rule.decision == decision {
                writes.push(AclWorkspaceWrite::DeleteEntry {
                    subject: req.subject(),
                    policy_type: key.0.clone(),
                    resource: key.1.clone(),
                });
            }
        }
    }
    if desired.user_status.as_deref() == Some("enable") {
        writes.push(set_status(&req.username, "enable"));
    }
    Ok(writes)
}

async fn reconcile(
    admin: &(impl CopyAdmin + MQAdminAclWorkspaceMutationExt),
    req: &ReconcileRequest,
) -> CanonicalResult<ReconcileReport> {
    let source = Snapshot::read(admin, req, &req.source).await?;
    let mut expected = Snapshot::read(admin, req, &req.target).await?;
    let mut report = source.report(&expected);
    if req.mode == ReconcileMode::Check || report.status == ReconcileStatus::Consistent {
        return Ok(report);
    }
    if req.mode != ReconcileMode::ApplyAndPrune && (report.user == UserChange::Delete || report.acl_removals > 0) {
        report.status = ReconcileStatus::PruneRequired;
        return Ok(report);
    }
    let plan = plan(req, &source, &expected, &report)?;
    // Standalone and Java Brokers have no conditional write. Stop on observed
    // concurrent changes and never attempt a rollback that could re-grant access.
    if !source.same(&Snapshot::read(admin, req, &req.source).await?)
        || !expected.same(&Snapshot::read(admin, req, &req.target).await?)
    {
        return Err(invalid_metadata());
    }
    report.status = ReconcileStatus::Incomplete;
    for write in plan {
        if let Err(err) = admin.apply_acl_at(req.target.clone(), &write).await {
            if fanout::classify(&err) != AuthWriteStatus::Unconfirmed {
                if report.confirmed_writes == 0 {
                    return Err(errors::mutation_error("reconcile", err));
                }
                return Ok(report);
            }
            if req.target_group.is_some() {
                // A matching local read cannot acknowledge replication or
                // supply the next publication required by the group fence.
                report.status = ReconcileStatus::ReplicationUnconfirmed;
                return Ok(report);
            }
        }
        match write {
            AclWorkspaceWrite::CreateUser(user) => expected.user = Some(user),
            AclWorkspaceWrite::UpdateUser(mut user) => {
                let Some(previous) = expected.user.take() else {
                    return Ok(report);
                };
                user.password = user.password.or(previous.password);
                user.user_type = user.user_type.or(previous.user_type);
                expected.user = Some(user);
            }
            AclWorkspaceWrite::DeleteUser { .. } => expected = Snapshot::default(),
            AclWorkspaceWrite::CreatePolicy(_) | AclWorkspaceWrite::UpdatePolicy(_) => {
                expected.rules.extend(source.rules.clone())
            }
            AclWorkspaceWrite::DeleteEntry {
                policy_type, resource, ..
            } => {
                expected.rules.remove(&(policy_type, resource));
            }
        }
        // Confirm even acknowledged writes. Only local maintenance can use
        // readback after a lost response. Never retry or broaden a typed delete.
        if !Snapshot::read(admin, req, &req.target)
            .await
            .is_ok_and(|current| expected.same(&current))
        {
            return Ok(report);
        }
        report.confirmed_writes += 1;
        if !Snapshot::read(admin, req, &req.source)
            .await
            .is_ok_and(|current| source.same(&current))
        {
            return Ok(report);
        }
    }
    if source.same(&expected) {
        report.status = ReconcileStatus::Repaired;
    }
    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rocketmq_client_rust::{ClientError, ClientResult};
    use rocketmq_protocol::code::response_code::ResponseCode;
    use std::cell::RefCell;

    #[derive(Clone, Default)]
    struct State {
        user: Option<UserInfo>,
        acl: Option<AclInfo>,
    }

    fn user(password: &str) -> State {
        State {
            user: Some(UserInfo {
                username: Some("alice".into()),
                password: Some(password.into()),
                user_type: Some("Normal".into()),
                user_status: Some("enable".into()),
            }),
            acl: None,
        }
    }

    fn disabled(mut state: State) -> State {
        state.user.as_mut().unwrap().user_status = Some("disable".into());
        state
    }

    fn with_acl(mut state: State, kinds: &[&str]) -> State {
        state.acl = Some(AclInfo {
            subject: Some("User:alice".into()),
            policies: Some(
                kinds
                    .iter()
                    .map(|kind| PolicyInfo {
                        policy_type: Some((*kind).into()),
                        entries: Some(vec![PolicyEntryInfo {
                            resource: Some("Topic:private".into()),
                            actions: Some(vec!["Pub".into(), "Sub".into()]),
                            source_ips: Some(vec!["127.0.0.1".into(), "127.0.0.2".into()]),
                            decision: Some("Allow".into()),
                        }]),
                    })
                    .collect(),
            ),
        });
        state
    }

    // The observed state after each attempt is independent of the RPC response.
    #[derive(Default)]
    struct Recorder {
        source: State,
        targets: Vec<State>,
        writes: RefCell<Vec<&'static str>>,
        get_error: Option<i32>,
        contradictory_list: bool,
        write_error: Option<(usize, i32)>,
        change_source: bool,
    }

    impl Recorder {
        fn new(source: State, targets: Vec<State>) -> Self {
            Self {
                source,
                targets,
                ..Default::default()
            }
        }

        fn state(&self, addr: &str) -> &State {
            if addr == "from:10911" {
                &self.source
            } else {
                assert_eq!(addr, "to:10911");
                &self.targets[self.writes.borrow().len()]
            }
        }

        async fn run(&self, mode: ReconcileMode) -> CanonicalResult<ReconcileReport> {
            let req = ReconcileRequest::try_new("from:10911", "to:10911", "alice", mode).unwrap();
            reconcile(self, &req).await
        }
    }

    impl CopyAdmin for Recorder {
        async fn get_user(&self, broker: CheetahString, name: CheetahString) -> ClientResult<Option<UserInfo>> {
            assert_eq!(name.as_str(), "alice");
            if let Some(code) = self.get_error {
                return Err(ClientError::broker_operation_failed("getUser", code, "secret remark"));
            }
            if self.change_source && broker.as_str() == "from:10911" && !self.writes.borrow().is_empty() {
                return Ok(user("changed").user);
            }
            Ok(self.state(&broker).user.clone())
        }

        async fn list_users(&self, broker: CheetahString, filter: CheetahString) -> ClientResult<Vec<UserInfo>> {
            assert_eq!(broker.as_str(), "from:10911");
            assert_eq!(filter.as_str(), "alice");
            Ok(if self.contradictory_list {
                vec![user("source").user.unwrap()]
            } else {
                vec![]
            })
        }

        async fn list_acl(
            &self,
            broker: CheetahString,
            subject: CheetahString,
            resource: CheetahString,
        ) -> ClientResult<Vec<AclInfo>> {
            assert_eq!(subject.as_str(), "User:alice");
            assert!(resource.is_empty());
            Ok(self.state(&broker).acl.clone().into_iter().collect())
        }

        async fn write_user(&self, _: CheetahString, _: copy::Write, _: UserInfo) -> ClientResult<()> {
            panic!("unexpected copy fallback")
        }
        async fn write_acl(&self, _: CheetahString, _: copy::Write, _: AclInfo) -> ClientResult<()> {
            panic!("unexpected copy fallback")
        }
    }

    impl MQAdminAclWorkspaceMutationExt for Recorder {
        async fn apply_acl_at(&self, address: CheetahString, op: &AclWorkspaceWrite) -> ClientResult<()> {
            assert_eq!(address.as_str(), "to:10911");
            let mut writes = self.writes.borrow_mut();
            writes.push(match op {
                AclWorkspaceWrite::CreateUser(u) => {
                    if self.source.acl.is_some() {
                        assert_eq!(u.user_status.as_deref(), Some("disable"));
                    }
                    "createUser"
                }
                AclWorkspaceWrite::UpdateUser(u) if u.password.is_none() => {
                    assert_eq!(u.username.as_deref(), Some("alice"));
                    assert!(u.user_type.is_none());
                    match u.user_status.as_deref() {
                        Some("disable") => "disable",
                        Some("enable") => "enable",
                        _ => panic!("invalid status patch"),
                    }
                }
                AclWorkspaceWrite::UpdateUser(_) => "updateUser",
                AclWorkspaceWrite::CreatePolicy(_) => "createAcl",
                AclWorkspaceWrite::UpdatePolicy(_) => "updateAcl",
                AclWorkspaceWrite::DeleteUser { username } => {
                    assert_eq!(username.as_str(), "alice");
                    "deleteUser"
                }
                AclWorkspaceWrite::DeleteEntry {
                    subject,
                    policy_type,
                    resource,
                } => {
                    assert_eq!(
                        (subject.as_str(), policy_type.as_str(), resource.as_str()),
                        ("User:alice", "Default", "Topic:private")
                    );
                    "deleteEntry"
                }
            });
            if let Some((index, code)) = self.write_error {
                if index == writes.len() {
                    return Err(ClientError::broker_operation_failed("write", code, "secret remark"));
                }
            }
            Ok(())
        }
    }

    #[test]
    fn rejects_ambiguous_targets_and_selectors() {
        for (from, to, name) in [
            ("a", "A", "alice"),
            ("a", "b,c", "alice"),
            ("a", "b", "*"),
            ("a", "b", "User:alice"),
        ] {
            assert!(ReconcileRequest::try_new(from, to, name, ReconcileMode::Check).is_err());
        }
    }

    #[tokio::test]
    async fn dry_run_and_unapproved_prune_are_read_only_and_redacted() {
        let source = with_acl(user("new-secret"), &["Custom"]);
        let stale = with_acl(user("old-secret"), &["Custom", "Default"]);
        let admin = Recorder::new(
            source.clone(),
            vec![
                stale.clone(),
                disabled(stale),
                disabled(with_acl(user("new-secret"), &["Custom", "Default"])),
                disabled(source.clone()),
                source,
            ],
        );
        let check = admin.run(ReconcileMode::Check).await.unwrap();
        assert_eq!(check.status, ReconcileStatus::Drift);
        assert_eq!(check.user, UserChange::Update);
        assert_eq!((check.acl_upserts, check.acl_removals), (0, 1));
        assert!(!format!("{check:?}").contains("secret"));
        assert!(!format!("{check:?}").contains("private"));
        assert_eq!(
            admin.run(ReconcileMode::Apply).await.unwrap().status,
            ReconcileStatus::PruneRequired
        );
        assert!(admin.writes.borrow().is_empty());
        assert_eq!(
            admin.run(ReconcileMode::ApplyAndPrune).await.unwrap().status,
            ReconcileStatus::Repaired
        );
        assert_eq!(
            *admin.writes.borrow(),
            ["disable", "updateUser", "deleteEntry", "enable"]
        );
    }

    #[tokio::test]
    async fn action_and_source_ip_order_do_not_cause_drift() {
        let source = with_acl(user("secret"), &["Custom"]);
        let mut target = source.clone();
        let policy = &mut target.acl.as_mut().unwrap().policies.as_mut().unwrap()[0];
        let entry = &mut policy.entries.as_mut().unwrap()[0];
        entry.actions.as_mut().unwrap().reverse();
        entry.source_ips.as_mut().unwrap().reverse();
        let admin = Recorder::new(source, vec![target]);
        assert_eq!(
            admin.run(ReconcileMode::Apply).await.unwrap().status,
            ReconcileStatus::Consistent
        );
        assert!(admin.writes.borrow().is_empty());
    }

    #[tokio::test]
    async fn java_incompatible_acl_is_rejected_before_creating_the_user() {
        let mut source = with_acl(user("secret"), &["Custom"]);
        let policy = &mut source.acl.as_mut().unwrap().policies.as_mut().unwrap()[0];
        let entry = &mut policy.entries.as_mut().unwrap()[0];
        entry.actions.as_mut().unwrap().push("Manage".into());
        entry.decision = Some("Deny".into());
        let admin = Recorder::new(source, vec![State::default()]);
        assert!(admin.run(ReconcileMode::Apply).await.is_err());
        assert!(admin.writes.borrow().is_empty());
    }

    #[tokio::test]
    async fn upsert_only_sends_changed_entries_and_rejects_split_policies() {
        let mut target = with_acl(user("secret"), &["Custom"]);
        let entries = target.acl.as_mut().unwrap().policies.as_mut().unwrap()[0]
            .entries
            .as_mut()
            .unwrap();
        entries[0].actions = Some(vec!["Manage".into()]);
        let mut changed = entries[0].clone();
        changed.resource = Some("Topic:changed".into());
        changed.actions = Some(vec!["Pub".into()]);
        let mut source = target.clone();
        source.acl.as_mut().unwrap().policies.as_mut().unwrap()[0]
            .entries
            .as_mut()
            .unwrap()
            .push(changed);
        let admin = Recorder::new(
            source.clone(),
            vec![
                target.clone(),
                disabled(target.clone()),
                disabled(source.clone()),
                source,
            ],
        );
        let req = ReconcileRequest::try_new("from:10911", "to:10911", "alice", ReconcileMode::Apply).unwrap();
        let from = Snapshot::read(&admin, &req, &req.source).await.unwrap();
        let to = Snapshot::read(&admin, &req, &req.target).await.unwrap();
        let acl = from.acl_delta(&to, req.subject()).unwrap();
        let policies = acl.policies.unwrap();
        assert_eq!(policies.len(), 1);
        let delta = policies[0].entries.as_ref().unwrap();
        assert_eq!(delta.len(), 1);
        assert_eq!(delta[0].resource.as_deref(), Some("Topic:changed"));
        assert_eq!(
            admin.run(ReconcileMode::Apply).await.unwrap().status,
            ReconcileStatus::Repaired
        );
        assert_eq!(*admin.writes.borrow(), ["disable", "updateAcl", "enable"]);

        let mut split = with_acl(user("new"), &["Custom", "Custom"]);
        split.acl.as_mut().unwrap().policies.as_mut().unwrap()[1]
            .entries
            .as_mut()
            .unwrap()[0]
            .resource = Some("Group:other".into());
        let admin = Recorder::new(split, vec![target]);
        assert!(admin.run(ReconcileMode::ApplyAndPrune).await.is_err());
        assert!(admin.writes.borrow().is_empty());
    }

    #[tokio::test]
    async fn failed_prune_does_not_reactivate_a_disabled_user() {
        let stale = disabled(with_acl(user("new"), &["Custom", "Default"]));
        let mut admin = Recorder::new(with_acl(user("new"), &["Custom"]), vec![stale]);
        admin.write_error = Some((1, ResponseCode::RequestCodeNotSupported as i32));
        assert!(admin.run(ReconcileMode::ApplyAndPrune).await.is_err());
        assert_eq!(*admin.writes.borrow(), ["deleteEntry"]);
    }

    #[tokio::test]
    async fn new_identity_stays_disabled_until_its_policies_are_confirmed() {
        let source = with_acl(user("new"), &["Custom"]);
        let staged = disabled(user("new"));
        let admin = Recorder::new(
            source.clone(),
            vec![
                State::default(),
                staged.clone(),
                disabled(source.clone()),
                source.clone(),
            ],
        );
        let report = admin.run(ReconcileMode::Apply).await.unwrap();
        assert_eq!(report.status, ReconcileStatus::Repaired);
        assert_eq!(*admin.writes.borrow(), ["createUser", "createAcl", "enable"]);

        // A successful RPC followed by a missing policy must never trigger activation.
        let admin = Recorder::new(source, vec![State::default(), staged.clone(), staged]);
        let report = admin.run(ReconcileMode::Apply).await.unwrap();
        assert_eq!(report.status, ReconcileStatus::Incomplete);
        assert_eq!(*admin.writes.borrow(), ["createUser", "createAcl"]);
    }

    #[tokio::test]
    async fn interrupted_repair_resumes_from_each_confirmed_disabled_state() {
        let source = with_acl(user("new"), &["Custom"]);
        let old = with_acl(user("old"), &["Default"]);
        let stages = [
            old.clone(),
            disabled(old),
            disabled(with_acl(user("new"), &["Default"])),
            disabled(with_acl(user("new"), &["Default", "Custom"])),
            disabled(source.clone()),
            source.clone(),
        ];
        let operations = ["disable", "updateUser", "updateAcl", "deleteEntry", "enable"];
        for failed in 2..=operations.len() {
            let mut admin = Recorder::new(source.clone(), stages[..failed].to_vec());
            admin.write_error = Some((failed, ResponseCode::NoPermission as i32));
            let report = admin.run(ReconcileMode::ApplyAndPrune).await.unwrap();
            assert_eq!(report.status, ReconcileStatus::Incomplete);
            assert_eq!(report.confirmed_writes, failed - 1);
            assert_eq!(admin.writes.borrow().as_slice(), &operations[..failed]);

            let retry = Recorder::new(source.clone(), stages[failed - 1..].to_vec());
            let report = retry.run(ReconcileMode::ApplyAndPrune).await.unwrap();
            assert_eq!(report.status, ReconcileStatus::Repaired);
            assert_eq!(report.confirmed_writes, operations.len() + 1 - failed);
            assert_eq!(
                retry.run(ReconcileMode::ApplyAndPrune).await.unwrap().status,
                ReconcileStatus::Consistent
            );
        }
    }

    #[tokio::test]
    async fn disabled_creation_after_lost_response_requires_readback_and_is_idempotent() {
        let mut disabled = user("new-secret");
        disabled.user.as_mut().unwrap().user_status = Some("disable".into());
        let source = with_acl(disabled.clone(), &["Custom"]);
        let mut admin = Recorder::new(source.clone(), vec![State::default(), disabled, source]);
        admin.write_error = Some((1, ResponseCode::RpcTimeOut as i32));
        let repair = admin.run(ReconcileMode::Apply).await.unwrap();
        assert_eq!((repair.status, repair.confirmed_writes), (ReconcileStatus::Repaired, 2));
        assert_eq!(
            admin.run(ReconcileMode::Apply).await.unwrap().status,
            ReconcileStatus::Consistent
        );
        assert_eq!(*admin.writes.borrow(), ["createUser", "createAcl"]);
    }

    #[tokio::test]
    async fn group_repair_stops_at_the_first_unconfirmed_write_even_if_the_local_copy_matches() {
        let req = ReconcileRequest::try_new("from:10911", "to:10911", "alice", ReconcileMode::Apply)
            .unwrap()
            .with_target_group(Some("east/a".into()));
        let created = disabled(user("new-secret"));
        let source = with_acl(created.clone(), &["Custom"]);
        for failed in [1, 2] {
            let mut admin = Recorder::new(source.clone(), vec![State::default(), created.clone(), source.clone()]);
            admin.write_error = Some((failed, ResponseCode::RpcTimeOut as i32));
            let report = reconcile(&admin, &req).await.unwrap();
            assert_eq!(report.status, ReconcileStatus::ReplicationUnconfirmed);
            assert_eq!(report.confirmed_writes, failed - 1);
            assert_eq!(admin.writes.borrow().len(), failed);
            assert!(!format!("{report:?}").contains("secret"));
        }
    }

    #[tokio::test]
    async fn mask_missing_password_and_duplicate_entries_block_all_writes() {
        let mut absent = user("x");
        absent.user.as_mut().unwrap().password = None;
        for source in [
            absent,
            user("********"),
            user(REDACTED),
            with_acl(user("new"), &["Custom", "Custom"]),
        ] {
            let admin = Recorder::new(source, vec![user("old")]);
            assert!(admin.run(ReconcileMode::ApplyAndPrune).await.is_err());
            assert!(admin.writes.borrow().is_empty());
        }
    }

    #[tokio::test]
    async fn deleting_a_user_requires_verified_absence_and_prune() {
        let mut admin = Recorder::new(
            State::default(),
            vec![with_acl(user("old"), &["Custom"]), State::default()],
        );
        for code in [1, 3, 16] {
            admin.get_error = Some(code);
            assert!(admin.run(ReconcileMode::ApplyAndPrune).await.is_err());
        }
        admin.get_error = None;
        admin.contradictory_list = true;
        assert!(admin.run(ReconcileMode::ApplyAndPrune).await.is_err());
        admin.contradictory_list = false;
        assert_eq!(
            admin.run(ReconcileMode::Apply).await.unwrap().status,
            ReconcileStatus::PruneRequired
        );
        assert!(admin.writes.borrow().is_empty());
        assert_eq!(
            admin.run(ReconcileMode::ApplyAndPrune).await.unwrap().status,
            ReconcileStatus::Repaired
        );
        assert_eq!(*admin.writes.borrow(), ["deleteUser"]);
    }

    #[tokio::test]
    async fn stop_on_denial_incomplete_readback_or_concurrent_source_change() {
        let source = with_acl(user("new"), &["Custom"]);
        let mut admin = Recorder::new(source.clone(), vec![user("old")]);
        admin.write_error = Some((1, 16));
        let err = admin.run(ReconcileMode::Apply).await.unwrap_err();
        assert_eq!(err.code(), rocketmq_error::AUTH_PERMISSION_DENIED.code());
        assert!(!format!("{err:?}").contains("secret remark"));
        assert_eq!(*admin.writes.borrow(), ["disable"]);

        for change in [false, true] {
            let mut admin = Recorder::new(
                source.clone(),
                vec![user("old"), if change { disabled(user("old")) } else { user("old") }],
            );
            admin.change_source = change;
            let result = admin.run(ReconcileMode::Apply).await.unwrap();
            assert_eq!(result.status, ReconcileStatus::Incomplete);
            assert_eq!(result.confirmed_writes, usize::from(change));
            assert_eq!(*admin.writes.borrow(), ["disable"]);
        }
    }
}
