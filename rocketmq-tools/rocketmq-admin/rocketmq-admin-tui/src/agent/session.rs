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

//! Authorization for one verified window. Only a live transport can create a
//! peer. The UI can approve the exact peer it reviewed, never a numeric code.
mod panel;

use std::sync::{Arc, Mutex, MutexGuard};

use rocketmq_tui_protocol::limits::{AUTH_IDLE_TIMEOUT, AUTH_LIFETIME, PAIRING_TIMEOUT};
use rocketmq_tui_protocol::{Connection, ErrorCode, Permission, SessionId, SessionInfo};
use tokio::sync::watch;
use tokio::time::Instant;

pub(crate) use panel::{MonitorReview, Panel, Status};

// A fresh channel per handshake is both the unforgeable in-process identity
// and the wakeup for a blocked reader/writer. Never compare labels or codes.
type Owner = watch::Sender<Option<ErrorCode>>;

#[derive(Clone)]
pub(crate) struct Session(Arc<Window>);

struct Window {
    id: SessionId,
    alias: String,
    context: String,
    proposal_trial: bool,
    slot: Mutex<Slot>,
    available: watch::Sender<bool>,
}

enum Slot {
    Listening,
    Pairing {
        owner: Owner,
        code: String,
        deadline: Instant,
    },
    Paired {
        owner: Owner,
        idle: Instant,
        absolute: Instant,
        permission: Permission,
    },
    Disabled,
}

impl Slot {
    fn owner(&self) -> Option<&Owner> {
        match self {
            Self::Pairing { owner, .. } | Self::Paired { owner, .. } => Some(owner),
            Self::Listening | Self::Disabled => None,
        }
    }

    fn belongs_to(&self, peer: &Owner) -> bool {
        self.owner().is_some_and(|owner| owner.same_channel(peer))
    }

    fn deadline(&self) -> Option<Instant> {
        match self {
            Self::Pairing { deadline, .. } => Some(*deadline),
            Self::Paired { idle, absolute, .. } => Some((*idle).min(*absolute)),
            Self::Listening | Self::Disabled => None,
        }
    }
}

impl Session {
    pub(super) fn new(info: &SessionInfo, context: &str, proposal_trial: bool) -> Self {
        Self(Arc::new(Window {
            id: info.session_id.clone(),
            alias: info.alias.clone(),
            context: context.to_owned(),
            proposal_trial,
            slot: Mutex::new(Slot::Listening),
            available: watch::Sender::new(true),
        }))
    }

    pub(super) fn availability(&self) -> watch::Receiver<bool> {
        self.0.available.subscribe()
    }

    pub(super) fn peer(&self) -> Peer {
        Peer {
            session: self.clone(),
            owner: watch::Sender::new(None),
        }
    }

    fn lock(&self) -> MutexGuard<'_, Slot> {
        self.0.slot.lock().unwrap_or_else(|poisoned| {
            // A partially applied decision must never grant access.
            let mut slot = poisoned.into_inner();
            self.retire(&mut slot, ErrorCode::NotPaired, Slot::Disabled);
            slot
        })
    }

    fn current(&self, now: Instant) -> MutexGuard<'_, Slot> {
        let mut slot = self.lock();
        if slot.deadline().is_some_and(|deadline| now >= deadline) {
            // An expired pairing or grant is a session error: the host must
            // pair again. DEADLINE_EXCEEDED would tell it to retry the query.
            self.retire(&mut slot, ErrorCode::NotPaired, Slot::Listening);
        }
        slot
    }

    fn retire(&self, slot: &mut Slot, reason: ErrorCode, next: Slot) {
        if let Some(owner) = slot.owner() {
            owner.send_replace(Some(reason));
        }
        *slot = next;
        self.0.available.send_replace(matches!(slot, Slot::Listening));
    }

    pub(crate) fn disable(&self) {
        self.retire(&mut self.lock(), ErrorCode::ContextChanged, Slot::Disabled);
    }

    fn approve(&self, reviewed: &Owner, now: Instant, permission: Permission) {
        let mut slot = self.current(now);
        if matches!(&*slot, Slot::Pairing { owner, .. } if owner.same_channel(reviewed)) {
            *slot = Slot::Paired {
                owner: reviewed.clone(),
                idle: now + AUTH_IDLE_TIMEOUT,
                absolute: now + AUTH_LIFETIME,
                permission,
            };
        }
    }

    fn revoke(&self, reviewed: &Owner) {
        let mut slot = self.lock();
        if slot.belongs_to(reviewed) {
            self.retire(&mut slot, ErrorCode::NotPaired, Slot::Listening);
        }
    }
}

/// Exactly one guard is held for the lifetime of the stream, including
/// partially read frames, write errors, task cancellation and disconnect.
pub(super) struct Peer {
    session: Session,
    owner: Owner,
}

/// A queued request can outlive its stream. Keeping the identity here never
/// keeps the peer alive and never extends the idle deadline.
#[derive(Clone)]
pub(crate) struct Grant {
    session: Session,
    owner: Owner,
}

impl Grant {
    pub(crate) fn check(&self, now: Instant) -> Result<(), ErrorCode> {
        let slot = self.session.current(now);
        if let Some(reason) = *self.owner.borrow() {
            return Err(reason);
        }
        match &*slot {
            Slot::Paired { owner, .. } if owner.same_channel(&self.owner) => Ok(()),
            Slot::Disabled => Err(ErrorCode::ContextChanged),
            Slot::Listening | Slot::Pairing { .. } | Slot::Paired { .. } => Err(ErrorCode::NotPaired),
        }
    }

    pub(crate) fn proposal_trial(&self) -> bool {
        self.session.0.proposal_trial
    }

    pub(crate) fn can_propose(&self, now: Instant) -> bool {
        let slot = self.session.current(now);
        matches!(&*slot, Slot::Paired { owner, permission: Permission::ProposeChange, .. } if owner.same_channel(&self.owner))
    }

    pub(crate) fn same_peer(&self, other: &Self) -> bool {
        self.owner.same_channel(&other.owner)
    }

    pub(crate) fn context(&self) -> &str {
        &self.session.0.context
    }

    pub(crate) fn targets(&self, id: &SessionId) -> bool {
        &self.session.0.id == id
    }
}

impl Drop for Peer {
    fn drop(&mut self) {
        self.session.revoke(&self.owner);
    }
}

impl Peer {
    pub(super) fn grant(&self) -> Grant {
        Grant {
            session: self.session.clone(),
            owner: self.owner.clone(),
        }
    }

    fn check(&self, id: &SessionId, now: Instant) -> Result<MutexGuard<'_, Slot>, ErrorCode> {
        if id != &self.session.0.id {
            return Err(ErrorCode::SessionGone);
        }
        let slot = self.session.current(now);
        if let Some(reason) = *self.owner.borrow() {
            return Err(reason);
        }
        if matches!(*slot, Slot::Disabled) {
            return Err(ErrorCode::ContextChanged);
        }
        Ok(slot)
    }

    // The adapter owns wait_ms. Each IPC poll immediately returns the same
    // pending request or its current decision, without extending a deadline.
    pub(super) fn connect(&self, id: &SessionId, now: Instant) -> Result<Connection, ErrorCode> {
        let mut slot = self.check(id, now)?;
        match &*slot {
            Slot::Listening => {
                let code = rocketmq_tui_transport::pairing_code().map_err(|_| ErrorCode::RpcFailed)?;
                *slot = Slot::Pairing {
                    owner: self.owner.clone(),
                    code: code.clone(),
                    deadline: now + PAIRING_TIMEOUT,
                };
                self.session.0.available.send_replace(false);
                Ok(Connection::Pairing { short_code: code })
            }
            Slot::Pairing { owner, code, .. } if owner.same_channel(&self.owner) => Ok(Connection::Pairing {
                short_code: code.clone(),
            }),
            Slot::Paired {
                owner,
                idle,
                absolute,
                permission,
            } if owner.same_channel(&self.owner) => {
                let remaining = (*idle).min(*absolute).saturating_duration_since(now);
                Ok(Connection::Paired {
                    context: self.session.0.context.clone(),
                    permission: *permission,
                    expires_in_ms: u32::try_from(remaining.as_millis()).unwrap_or(u32::MAX),
                })
            }
            Slot::Pairing { .. } | Slot::Paired { .. } => Err(ErrorCode::Busy),
            Slot::Disabled => Err(ErrorCode::ContextChanged),
        }
    }

    /// Check every typed request before admission. Polling a pairing status
    /// does not count as activity. Only the owner may renew the idle budget.
    pub(super) fn authorize(&self, id: &SessionId, now: Instant) -> Result<(), ErrorCode> {
        let mut slot = self.check(id, now)?;
        if let Slot::Paired { owner, idle, .. } = &mut *slot {
            if owner.same_channel(&self.owner) {
                *idle = now + AUTH_IDLE_TIMEOUT;
                return Ok(());
            }
        }
        Err(ErrorCode::NotPaired)
    }

    /// An unclaimed stream has a finite lifetime too. A deadline can move
    /// later on approval/activity, so recheck it under the same lock as calls.
    pub(super) async fn closed(&self) {
        let mut revoked = self.owner.subscribe();
        let unclaimed = Instant::now() + PAIRING_TIMEOUT;
        loop {
            let now = Instant::now();
            let deadline = {
                let slot = self.session.current(now);
                if slot.belongs_to(&self.owner) {
                    slot.deadline().unwrap_or(unclaimed)
                } else {
                    unclaimed
                }
            };
            if revoked.borrow_and_update().is_some() || now >= deadline {
                return;
            }
            tokio::select! {
                _ = revoked.changed() => return,
                _ = tokio::time::sleep_until(deadline) => {}
            }
        }
    }
}

#[cfg(test)]
mod tests;
