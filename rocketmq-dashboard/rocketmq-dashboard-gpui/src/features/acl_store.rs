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

use super::dashboard_store::ResourceSlot;
use crate::components::list_panel::page_after_resize;
use rocketmq_dashboard_common::*;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum AclTab {
    #[default]
    Users,
    Policies,
}
/// One resource entry of a policy. The Broker keeps the other entries when it changes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AclEntryRow {
    pub target: BrokerIdentity,
    pub subject: String,
    pub policy_type: String,
    /// A policy without entries still has a row.
    pub entry: Option<AclPolicyEntry>,
    pub read_only: bool,
}
#[derive(Clone)]
pub enum AclRow {
    User(AclUser),
    Policy(AclEntryRow),
}
impl AclRow {
    pub fn is_read_only(&self) -> bool {
        match self {
            Self::User(user) => user.read_only,
            Self::Policy(row) => row.read_only || row.entry.is_none(),
        }
    }
}
#[derive(Default)]
pub struct AclStore {
    pub inventory: ResourceSlot<Vec<BrokerInventoryItem>>,
    pub confirmed: Option<AclScope>,
    pub draft_cluster: String,
    pub draft_broker: Option<String>,
    pub users: ResourceSlot<AclRead<AclUser>>,
    pub policies: ResourceSlot<AclRead<AclPolicy>>,
    pub tab: AclTab,
    pub users_search: String,
    pub policies_search: String,
    pub users_page: usize,
    pub policies_page: usize,
    pub visible: Vec<AclRow>,
    pub filtered_count: usize,
    /// Rows of a page, when more than the fewest fit.
    fitting: usize,
    /// Whether returned passwords were removed after the last read.
    pub secrets_cleared: bool,
}
impl AclStore {
    pub fn clear_secrets(&mut self) {
        use crate::state::Loadable;
        let result = match &mut self.users.state {
            Loadable::Ready(result)
            | Loadable::Refreshing(result)
            | Loadable::Failed {
                previous: Some(result), ..
            } => Some(result),
            _ => None,
        };
        if let Some(result) = result {
            for user in &mut result.items {
                self.secrets_cleared |= user.password.is_some();
                user.clear_secret();
            }
        }
        for row in &mut self.visible {
            if let AclRow::User(user) = row {
                user.clear_secret();
            }
        }
    }
    /// Whether a returned password is still held.
    pub fn has_secrets(&self) -> bool {
        self.users
            .state
            .value()
            .is_some_and(|result| result.items.iter().any(|user| user.password.is_some()))
    }
    pub fn identities(&self) -> Vec<BrokerIdentity> {
        self.inventory
            .state
            .value()
            .into_iter()
            .flatten()
            .map(|item| item.identity.clone())
            .collect()
    }
    pub fn invalidate_scope(&mut self) {
        self.confirmed = None;
        self.users.clear();
        self.policies.clear();
        self.visible.clear();
        self.users_page = 0;
        self.policies_page = 0;
        self.filtered_count = 0;
        self.secrets_cleared = false;
    }
    /// What a confirmation would freeze.
    pub fn draft_scope(&self) -> Result<AclScope, AclValidationError> {
        AclScope::confirm(&self.identities(), &self.draft_cluster, self.draft_broker.as_deref())
    }
    pub fn confirm(&mut self) -> Result<(), AclValidationError> {
        let scope = self.draft_scope()?;
        self.invalidate_scope();
        self.confirmed = Some(scope);
        Ok(())
    }
    pub fn change_tab(&mut self, tab: AclTab) {
        // Backend-returned user passwords never survive a tab change, including an in-flight read.
        self.users.clear();
        self.policies.invalidate();
        self.visible.clear();
        self.secrets_cleared = false;
        self.tab = tab;
        self.rebuild();
    }
    pub fn page_size(&self) -> usize {
        self.fitting.max(ACL_PAGE_SIZE)
    }
    /// Shows `rows` on a page and keeps the first row of the current page visible.
    pub fn set_page_size(&mut self, rows: usize) {
        let before = self.page_size();
        for page in [&mut self.users_page, &mut self.policies_page] {
            *page = page_after_resize(*page + 1, before, rows) - 1;
        }
        self.fitting = rows;
        self.rebuild();
    }
    pub fn rebuild(&mut self) {
        let size = self.page_size();
        let (count, page, visible) = match self.tab {
            AclTab::Users => {
                let users = self.users.state.value().map_or(&[][..], |result| &result.items);
                let mut rows = users
                    .iter()
                    .filter(|user| {
                        matches(
                            &self.users_search,
                            [
                                user.username.as_str(),
                                user.user_type.as_deref().unwrap_or_default(),
                                user.status.as_deref().unwrap_or_default(),
                                &user.target.broker_name,
                            ],
                        )
                    })
                    .collect::<Vec<_>>();
                rows.sort_by_key(|user| (&user.username, &user.target));
                let page = last_page(self.users_page, rows.len(), size);
                let visible = shown(&rows, page, size)
                    .map(|user| AclRow::User((*user).clone()))
                    .collect();
                (rows.len(), page, visible)
            }
            AclTab::Policies => {
                let policies = self.policies.state.value().map_or(&[][..], |result| &result.items);
                let mut rows = policies
                    .iter()
                    .flat_map(|policy| (0..policy.entries.len().max(1)).map(move |index| (policy, index)))
                    .filter(|(policy, index)| {
                        let entry = policy.entries.get(*index);
                        let values = entry
                            .into_iter()
                            .flat_map(|entry| [&entry.resource, &entry.decision].into_iter())
                            .chain(
                                entry
                                    .into_iter()
                                    .flat_map(|entry| entry.actions.iter().chain(&entry.source_ips)),
                            )
                            .map(String::as_str);
                        matches(
                            &self.policies_search,
                            [policy.subject.as_str(), &policy.policy_type, &policy.target.broker_name]
                                .into_iter()
                                .chain(values),
                        )
                    })
                    .collect::<Vec<_>>();
                rows.sort_by_key(|(policy, index)| (&policy.subject, &policy.policy_type, &policy.target, *index));
                let page = last_page(self.policies_page, rows.len(), size);
                let visible = shown(&rows, page, size)
                    .map(|(policy, index)| {
                        AclRow::Policy(AclEntryRow {
                            target: policy.target.clone(),
                            subject: policy.subject.clone(),
                            policy_type: policy.policy_type.clone(),
                            entry: policy.entries.get(*index).cloned(),
                            read_only: policy.read_only,
                        })
                    })
                    .collect();
                (rows.len(), page, visible)
            }
        };
        self.filtered_count = count;
        self.visible = visible;
        match self.tab {
            AclTab::Users => self.users_page = page,
            AclTab::Policies => self.policies_page = page,
        }
    }
    pub fn is_filtered(&self) -> bool {
        match self.tab {
            AclTab::Users => !self.users_search.is_empty(),
            AclTab::Policies => !self.policies_search.is_empty(),
        }
    }
    pub fn search(&mut self, value: &str) {
        match self.tab {
            AclTab::Users => {
                self.users_search = value.trim().to_lowercase();
                self.users_page = 0;
            }
            AclTab::Policies => {
                self.policies_search = value.trim().to_lowercase();
                self.policies_page = 0;
            }
        }
        self.rebuild();
    }
    pub fn page(&self) -> usize {
        match self.tab {
            AclTab::Users => self.users_page,
            AclTab::Policies => self.policies_page,
        }
    }
    pub fn move_page(&mut self, next: bool) {
        let page = match self.tab {
            AclTab::Users => &mut self.users_page,
            AclTab::Policies => &mut self.policies_page,
        };
        *page = if next {
            page.saturating_add(1)
        } else {
            page.saturating_sub(1)
        };
        self.rebuild();
    }
}
fn matches<'a>(search: &str, values: impl IntoIterator<Item = &'a str>) -> bool {
    search.is_empty() || values.into_iter().any(|value| value.to_lowercase().contains(search))
}
/// The page, or the last one when fewer rows are left.
fn last_page(page: usize, rows: usize, size: usize) -> usize {
    page.min(rows.saturating_sub(1) / size)
}
fn shown<T>(rows: &[T], page: usize, size: usize) -> impl Iterator<Item = &T> {
    rows.iter().skip(page * size).take(size)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn acl_scope_edit_clears_both_tabs_secrets_and_pending_epochs() {
        let mut store = AclStore::default();
        let old = store.users.begin(4).unwrap();
        store.policies_search = "topic".into();
        store.invalidate_scope();
        assert!(!store.users.finish(old, 4, Ok(Some(AclRead::default()))));
        assert!(store.users.state.value().is_none());
        assert!(store.confirmed.is_none());
        assert_eq!(store.policies_search, "topic");
        assert!(store.confirm().is_err());
    }
    #[test]
    fn acl_entries_keep_their_order_and_cleared_passwords_are_remembered() {
        let target = BrokerIdentity {
            cluster: "a".into(),
            broker_name: "broker".into(),
            broker_id: 0,
            address: "broker:10911".into(),
        };
        let mut store = AclStore {
            tab: AclTab::Policies,
            ..Default::default()
        };
        store.policies.replace(AclRead {
            items: vec![AclPolicy {
                target: target.clone(),
                subject: "User:alice".into(),
                policy_type: "Custom".into(),
                entries: (0..12)
                    .map(|index| AclPolicyEntry {
                        resource: format!("Topic:t{index}"),
                        actions: vec!["Pub".into()],
                        source_ips: Vec::new(),
                        decision: "Allow".into(),
                    })
                    .collect(),
                read_only: false,
            }],
            ..Default::default()
        });
        store.rebuild();
        assert_eq!((store.filtered_count, store.visible.len()), (12, 10));
        let last = store.visible.last();
        assert!(matches!(last, Some(AclRow::Policy(row)) if row.entry.as_ref().unwrap().resource == "Topic:t9"));
        store.move_page(true);
        store.search("T3");
        assert_eq!((store.filtered_count, store.page()), (1, 0));

        store.change_tab(AclTab::Users);
        store.users.replace(AclRead {
            items: vec![AclUser {
                target,
                username: "alice".into(),
                user_type: None,
                status: None,
                password: Some(AclSecret::new("secret".into())),
                read_only: true,
            }],
            ..Default::default()
        });
        assert!(store.has_secrets() && !store.secrets_cleared);
        store.clear_secrets();
        assert!(!store.has_secrets() && store.secrets_cleared);
    }
}
