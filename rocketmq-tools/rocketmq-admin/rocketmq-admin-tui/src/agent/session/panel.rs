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

//! UI-owned display state. The peer task cannot open this panel or decide.
use std::fmt;

use super::{Owner, Permission, Session, Slot};
use crate::agent::proposal_panel::ProposalPanel;
use tokio::time::Instant;

#[derive(PartialEq, Eq)]
pub(crate) enum Status {
    Listening,
    Pairing { short_code: String },
    Paired,
    Disabled,
}

pub(crate) struct MonitorReview {
    pub(crate) id: u64,
    pub(crate) paused: bool,
    pub(crate) cluster: rocketmq_tui_protocol::ClusterName,
    pub(crate) params: rocketmq_tui_protocol::MonitoringParams,
}

pub(crate) struct Panel {
    /// The operator took the result pane back from this particular peer.
    pub(crate) paused: bool,
    pub(crate) permission: Permission,
    pub(crate) pending_changes: usize,
    pub(crate) proposal: Option<ProposalPanel>,
    pub(crate) monitoring: Option<MonitorReview>,
    pub(crate) alias: String,
    pub(crate) context: String,
    pub(crate) status: Status,
    pub(crate) open: bool,
    session: Session,
    namesrv: String,
    reviewed: Option<Owner>,
}

impl fmt::Debug for Panel {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Panel")
            .field("open", &self.open)
            .finish_non_exhaustive()
    }
}

impl Panel {
    pub(crate) fn new(session: Session, namesrv: &str) -> Self {
        Self {
            paused: false,
            permission: Permission::QueryOnly,
            pending_changes: 0,
            proposal: None,
            monitoring: None,
            alias: session.0.alias.clone(),
            context: session.0.context.clone(),
            status: Status::Listening,
            open: false,
            session,
            namesrv: namesrv.to_owned(),
            reviewed: None,
        }
    }

    /// A new request must be opened and drawn separately, even if its short
    /// code happens to match the previous one. Never transfer the old review.
    pub(crate) fn refresh(&mut self, context: Option<&str>, namesrv: &str) -> bool {
        if (context != Some(&self.context) || self.namesrv != namesrv) && self.status != Status::Disabled {
            self.session.disable();
        }
        let slot = self.session.current(Instant::now());
        let same_peer = self.reviewed.as_ref().is_some_and(|peer| slot.belongs_to(peer));
        let next = match &*slot {
            Slot::Listening => Status::Listening,
            Slot::Disabled => Status::Disabled,
            Slot::Pairing { .. } if same_peer => return false,
            Slot::Pairing { code, .. } => Status::Pairing {
                short_code: code.clone(),
            },
            Slot::Paired { .. } => Status::Paired,
        };
        if self.status == next && (slot.owner().is_none() || same_peer) {
            return false;
        }
        self.reviewed = slot.owner().cloned();
        self.permission = match &*slot {
            Slot::Paired { permission, .. } => *permission,
            _ => Permission::QueryOnly,
        };
        self.status = next;
        self.proposal = None;
        self.pending_changes = 0;
        self.paused = false;
        self.monitoring = None;
        self.open = false;
        true
    }

    pub(crate) fn approve(&mut self) {
        if self.open && matches!(self.status, Status::Pairing { .. }) {
            if let Some(owner) = &self.reviewed {
                self.session.approve(owner, Instant::now(), self.permission);
            }
            self.open = false;
        }
    }

    pub(crate) fn revoke(&mut self) {
        if let Some(owner) = &self.reviewed {
            self.session.revoke(owner);
        }
        self.open = false;
    }

    pub(crate) fn disable(&self) {
        self.session.disable();
    }

    pub(crate) fn proposal_trial(&self) -> bool {
        self.session.0.proposal_trial
    }

    pub(crate) fn owns(&self, grant: &super::Grant) -> bool {
        std::sync::Arc::ptr_eq(&self.session.0, &grant.session.0)
    }

    #[cfg(test)]
    pub(crate) fn fixture(alias: &str, context: &str, status: Status, open: bool) -> Self {
        let session = Session::new(
            &rocketmq_tui_protocol::SessionInfo {
                alias: alias.to_owned(),
                session_id: rocketmq_tui_protocol::SessionId::from_bytes([1; 16]),
                protocol_version: rocketmq_tui_protocol::PROTOCOL_VERSION,
                pairable: true,
            },
            context,
            false,
        );
        let mut panel = Self::new(session, "");
        panel.status = status;
        panel.open = open;
        panel
    }
}
