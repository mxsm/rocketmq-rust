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

//! The Controller-registered endpoint must independently confirm its exact
//! in-flight poll, including the installed revision or forwarded command.

use std::collections::HashSet;

use cheetah_string::CheetahString;
use parking_lot::Mutex;
use rocketmq_protocol::protocol::body::broker_replicas_info::ReplicasInfo;

use super::AuthSync;
use super::Pull;
use crate::controller::replicas_manager::SyncStateSetReportTarget;

pub(super) const CONFIRM: &[u8] = b"RMQ-AUTH-CONFIRM-1";
const RECEIPT: &[u8] = b"ok";

#[derive(Default)]
pub(super) struct Pending(Mutex<HashSet<Vec<u8>>>);

struct Registration<'a>(&'a Pending, &'a [u8]);

impl Drop for Registration<'_> {
    fn drop(&mut self) {
        self.0.consume(self.1);
    }
}

impl Pending {
    fn register<'a>(&'a self, request: &'a [u8]) -> Option<Registration<'a>> {
        self.0
            .lock()
            .insert(request.to_vec())
            .then(|| Registration(self, request))
    }

    fn consume(&self, request: &[u8]) -> bool {
        self.0.lock().remove(request)
    }
}

fn endpoint(
    info: &ReplicasInfo,
    target: &SyncStateSetReportTarget,
    group: &str,
    replica: u64,
) -> Option<CheetahString> {
    let master = u64::try_from(target.master_broker_id).ok()?;
    if info.get_master_broker_id() != master
        || info.get_master_epoch() != target.master_epoch
        || info.get_sync_state_set_epoch() != target.sync_state_set_epoch
        || info.get_in_sync_replicas().len() != target.sync_state_set.len()
        || !info.is_exist_in_sync(group, master, info.get_master_address())
        || replica == master
        || replica == 0
    {
        return None;
    }
    let mut expected = target.sync_state_set.clone();
    for member in info.get_in_sync_replicas() {
        if !expected.remove(&i64::try_from(member.get_broker_id()).ok()?) {
            return None;
        }
    }
    // Controller "alive" includes promotion readiness. Bootstrap and recovery need
    // a snapshot before they can report that bit. The reverse RPC tests liveness.
    let mut address = None;
    for member in info
        .get_in_sync_replicas()
        .iter()
        .chain(info.get_not_in_sync_replicas())
    {
        if member.get_broker_name().as_str() != group {
            return None;
        }
        if member.get_broker_id() == replica {
            if address.is_some()
                || member.get_broker_address().is_empty()
                || member.get_broker_address().as_str() == info.get_master_address()
            {
                return None;
            }
            address = Some(member.get_broker_address().clone());
        }
    }
    address
}

impl AuthSync {
    pub(super) async fn send_pull(&self, master: &CheetahString, poll: &Pull, timeout: u64) -> Option<Vec<u8>> {
        let request = self.channel.seal_request(&serde_json::to_vec(poll).ok()?).ok()?;
        let _pending = self.pending.register(&request)?;
        let response = self.outer.fetch_auth_metadata(master, request.clone(), timeout).await?;
        self.channel.open_response(&request, &response).ok()
    }

    // The reverse call consumes one live request. Neither caller-provided addresses
    // nor identities from a prior process can authorize a snapshot or a write.
    pub(super) fn confirm(&self, sealed: &[u8]) -> Option<Vec<u8>> {
        self.pending.consume(sealed).then_some(())?;
        self.channel.seal_response(sealed, RECEIPT).ok()
    }

    pub(super) async fn verify_replica(&self, pull: &Pull, sealed: &[u8]) -> Option<SyncStateSetReportTarget> {
        let manager = self.controller.replicas_snapshot()?;
        let target = manager.sync_state_set_report_target()?;
        let table = self
            .outer
            .auth_replica_membership(&target.controller_leader_address, &pull.group)
            .await?;
        let info = table.get_replicas_info_table().get(pull.group.as_str())?;
        if info.get_master_address() != manager.broker_address().as_str() {
            return None;
        }
        let addr = endpoint(info, &target, &pull.group, pull.replica)?;
        let answer = self
            .outer
            .fetch_auth_metadata(&addr, [CONFIRM, sealed].concat(), 500)
            .await?;
        (self.channel.open_response(sealed, &answer).ok()? == RECEIPT).then_some(target)
    }
}

#[cfg(test)]
mod tests {
    use rocketmq_protocol::protocol::body::broker_replicas_info::ReplicaIdentity;

    use super::*;

    #[test]
    fn confirmation_is_single_use_and_cancel_safe() {
        let pending = Pending::default();
        let first = pending.register(b"one").unwrap();
        let second = pending.register(b"two").unwrap();
        assert!(!pending.consume(b"other"));
        assert!(pending.consume(b"one"));
        assert!(!pending.consume(b"one"));
        drop(first);
        drop(second);
        assert!(!pending.consume(b"two"));
    }

    #[test]
    fn only_a_unique_registration_in_the_exact_controller_view_can_confirm() {
        let mut target = SyncStateSetReportTarget {
            controller_leader_address: "leader".into(),
            master_broker_id: 1,
            master_epoch: 4,
            sync_state_set: HashSet::from([1, 2]),
            sync_state_set_epoch: 9,
        };
        let member = |id, addr: &str, alive| ReplicaIdentity::new_with_alive("group", id, addr.to_owned(), alive);
        let returning = member(3, "returning", true);
        let mut info = ReplicasInfo::new(
            1,
            "primary",
            4,
            9,
            vec![member(1, "primary", true), member(2, "follower", true)],
            vec![returning.clone(), member(4, "offline", false)],
        );
        assert_eq!(endpoint(&info, &target, "group", 2).unwrap(), "follower");
        assert_eq!(endpoint(&info, &target, "group", 3).unwrap(), "returning");
        assert!(endpoint(&info, &target, "group", 4).is_some());
        for id in [0, 1, 5] {
            assert!(endpoint(&info, &target, "group", id).is_none());
        }
        assert!(endpoint(&info, &target, "other", 2).is_none());
        target.sync_state_set_epoch += 1;
        assert!(endpoint(&info, &target, "group", 2).is_none());
        target.sync_state_set_epoch -= 1;
        info.set_not_in_sync_replicas(vec![returning, member(3, "different", true)]);
        assert!(endpoint(&info, &target, "group", 3).is_none());
        target.sync_state_set = HashSet::from([1, 3]);
        assert!(endpoint(&info, &target, "group", 2).is_none());
    }
}
