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

use std::time::Duration;

use rocketmq_tui_protocol::PROTOCOL_VERSION;

use super::*;

const TICK: Duration = Duration::from_millis(1);

fn window() -> (Session, SessionId) {
    let info = SessionInfo {
        alias: "demo".into(),
        session_id: SessionId::from_bytes([1; 16]),
        protocol_version: PROTOCOL_VERSION,
        pairable: true,
    };
    (Session::new(&info, "east", false), info.session_id)
}

fn pair(session: &Session, id: &SessionId, now: Instant) -> Peer {
    let peer = session.peer();
    assert!(matches!(peer.connect(id, now), Ok(Connection::Pairing { .. })));
    session.approve(&peer.owner, now, Permission::QueryOnly);
    peer
}

#[test]
fn only_the_approved_connection_to_this_instance_can_reach_protected_work() {
    let (session, id) = window();
    let stale = SessionId::from_bytes([2; 16]);
    let now = Instant::now();
    let first = session.peer();
    let other = session.peer();
    let mut calls = 0;
    let mut attempt = |peer: &Peer, target: &SessionId, at| -> Result<(), ErrorCode> {
        peer.authorize(target, at)?;
        calls += 1;
        Ok(())
    };

    assert_eq!(attempt(&first, &id, now), Err(ErrorCode::NotPaired));
    assert_eq!(first.connect(&stale, now), Err(ErrorCode::SessionGone));
    first.connect(&id, now).unwrap();
    assert_eq!(attempt(&first, &id, now), Err(ErrorCode::NotPaired));
    assert_eq!(other.connect(&id, now), Err(ErrorCode::Busy));

    session.approve(&first.owner, now, Permission::QueryOnly);
    assert_eq!(other.connect(&id, now), Err(ErrorCode::Busy));
    assert_eq!(attempt(&other, &id, now), Err(ErrorCode::NotPaired));
    assert_eq!(attempt(&first, &stale, now), Err(ErrorCode::SessionGone));
    first.authorize(&id, now).unwrap();
    session.revoke(&first.owner);
    assert_eq!(attempt(&first, &id, now), Err(ErrorCode::NotPaired));
    assert_eq!(first.connect(&id, now), Err(ErrorCode::NotPaired));

    let expired = pair(&session, &id, now);
    let deadline = now + AUTH_IDLE_TIMEOUT;
    assert_eq!(attempt(&expired, &id, deadline), Err(ErrorCode::DeadlineExceeded));
    let replacement = pair(&session, &id, deadline);
    session.disable();
    assert_eq!(attempt(&replacement, &id, deadline), Err(ErrorCode::ContextChanged));
    assert_eq!(session.peer().connect(&id, deadline), Err(ErrorCode::ContextChanged));
    assert!(!*session.availability().borrow());
    assert_eq!(calls, 0);
}

#[test]
fn repeated_pairing_keeps_the_code_and_cannot_extend_the_review_deadline() {
    let (session, id) = window();
    let peer = session.peer();
    let start = Instant::now();
    let deadline = start + PAIRING_TIMEOUT;
    let request = peer.connect(&id, start).unwrap();
    assert!(matches!(&request, Connection::Pairing { short_code }
        if short_code.len() == 6 && short_code.bytes().all(|b| b.is_ascii_digit())));
    assert_eq!(peer.connect(&id, deadline - TICK).unwrap(), request);

    session.approve(&peer.owner, deadline, Permission::QueryOnly);
    assert_eq!(peer.authorize(&id, deadline), Err(ErrorCode::DeadlineExceeded));
    assert!(*session.availability().borrow());
    pair(&session, &id, deadline).authorize(&id, deadline).unwrap();
}

#[test]
fn an_old_decision_or_late_disconnect_cannot_affect_a_replacement() {
    let (session, id) = window();
    let available = session.availability();
    let now = Instant::now();
    let first = session.peer();
    first.connect(&id, now).unwrap();
    session.revoke(&first.owner);
    let next = session.peer();
    next.connect(&id, now).unwrap();
    session.approve(&first.owner, now, Permission::QueryOnly);
    assert_eq!(next.authorize(&id, now), Err(ErrorCode::NotPaired));
    session.approve(&next.owner, now, Permission::QueryOnly);
    session.revoke(&first.owner);
    drop(first);
    assert!(!*available.borrow());
    next.authorize(&id, now).unwrap();

    drop(next);
    assert!(*available.borrow());
    let pending = session.peer();
    pending.connect(&id, now).unwrap();
    assert!(!*available.borrow());
    drop(pending);
    assert!(*available.borrow());
}

#[test]
fn neither_status_polls_nor_a_second_client_renew_idle_authorization() {
    let (session, id) = window();
    let start = Instant::now();
    let peer = pair(&session, &id, start);
    let deadline = start + AUTH_IDLE_TIMEOUT;
    assert_eq!(
        session.peer().authorize(&id, deadline - TICK),
        Err(ErrorCode::NotPaired)
    );
    assert_eq!(
        peer.connect(&id, deadline - TICK).unwrap(),
        Connection::Paired {
            context: "east".into(),
            permission: Permission::QueryOnly,
            expires_in_ms: 1,
        }
    );
    assert_eq!(peer.authorize(&id, deadline), Err(ErrorCode::DeadlineExceeded));
    assert!(*session.availability().borrow());
}

#[test]
fn owner_activity_renews_idle_time_only_until_the_absolute_limit_from_approval() {
    let (session, id) = window();
    let start = Instant::now();
    let peer = session.peer();
    peer.connect(&id, start).unwrap();
    let approved = start + PAIRING_TIMEOUT - TICK;
    session.approve(&peer.owner, approved, Permission::QueryOnly);
    let deadline = approved + AUTH_LIFETIME;
    let mut now = approved + AUTH_IDLE_TIMEOUT / 2;
    while now < deadline {
        peer.authorize(&id, now).unwrap();
        now += AUTH_IDLE_TIMEOUT / 2;
    }
    peer.authorize(&id, deadline - TICK).unwrap();
    assert!(matches!(
        peer.connect(&id, deadline - TICK),
        Ok(Connection::Paired { expires_in_ms: 1, .. })
    ));
    assert_eq!(peer.authorize(&id, deadline), Err(ErrorCode::DeadlineExceeded));
    assert!(*session.availability().borrow());
}
