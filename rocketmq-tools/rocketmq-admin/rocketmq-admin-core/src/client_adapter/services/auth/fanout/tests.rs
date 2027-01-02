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
use crate::client_adapter::services::auth::copy::{CopyAdmin, Write};
use rocketmq_protocol::protocol::route::route_data_view::BrokerData;
use std::collections::{HashMap, HashSet};

fn broker(name: &str, addrs: &[(u64, &str)]) -> BrokerData {
    BrokerData::new(
        "east".into(),
        name.into(),
        addrs.iter().map(|(id, addr)| (*id, (*addr).into())).collect(),
        None,
    )
}

fn cluster() -> ClusterInfo {
    ClusterInfo::new(
        Some(HashMap::from([
            ("a".into(), broker("a", &[(0, "host:2"), (1, "host:1"), (2, "host:2")])),
            ("b".into(), broker("b", &[(3, "host:3")])),
        ])),
        Some(HashMap::from([(
            "east".into(),
            HashSet::from(["a".into(), "b".into()]),
        )])),
    )
}

#[test]
fn discovery_includes_every_group_and_replica_exactly_once() {
    let snapshot = cluster();
    let targets = cluster_targets(&snapshot, "east").unwrap();
    assert_eq!(
        targets.iter().map(|a| a.as_str()).collect::<Vec<_>>(),
        ["host:1", "host:2", "host:3"]
    );
    assert!(cluster_targets(&snapshot, "west").is_err());
}

#[test]
fn rejects_inconsistent_snapshots_before_dispatch() {
    for bad in [
        broker("b", &[]),
        broker("b", &[(0, "host:2")]),
        broker("wrong", &[(0, "broker:2")]),
        broker("b", &[(1, "host:0")]),
        BrokerData::new("other".into(), "b".into(), HashMap::from([(0, "host:4".into())]), None),
    ] {
        let mut snapshot = cluster();
        snapshot.broker_addr_table.as_mut().unwrap().insert("b".into(), bad);
        assert!(cluster_targets(&snapshot, "east").is_err());
    }
    let mut incomplete = cluster();
    incomplete
        .cluster_addr_table
        .as_mut()
        .unwrap()
        .get_mut("east")
        .unwrap()
        .remove("b");
    assert!(cluster_targets(&incomplete, "east").is_err());
    let mut snapshot = cluster();
    snapshot.broker_addr_table.as_mut().unwrap().remove("a");
    assert!(cluster_targets(&snapshot, "east").is_err());
    snapshot
        .cluster_addr_table
        .as_mut()
        .unwrap()
        .get_mut("east")
        .unwrap()
        .clear();
    assert!(cluster_targets(&snapshot, "east").is_err());
    assert!(cluster_targets(&ClusterInfo::new(None, None), "east").is_err());
}

#[test]
fn expected_members_are_validated_and_deduplicated() {
    let cluster = AuthTarget::ClusterName("east".into());
    for addr in [
        "",
        "host",
        "a:0",
        ":1",
        "a:65536",
        "b:2,c:3",
        "a:4\nHost:2",
        "host?query:1",
        "user@host:2",
    ] {
        assert!(expected_brokers(&cluster, vec![addr.into()]).is_err());
    }
    assert!(expected_brokers(&AuthTarget::BrokerAddr("a:1".into()), vec!["a:1".into()]).is_err());
    let members = expected_brokers(&cluster, vec![" a:1 ".into(), "a:1".into(), "[::1]:2".into()]).unwrap();
    assert_eq!(members.len(), 2);
}

#[test]
fn aggregate_retains_permission_error_only_for_uniform_denials() {
    use AuthWriteStatus::*;
    let report = |statuses: &[AuthWriteStatus]| AuthWriteReport {
        outcomes: statuses
            .iter()
            .enumerate()
            .map(|(i, status)| AuthWriteOutcome {
                broker_addr: format!("host:{}", i + 1).into(),
                status: *status,
            })
            .collect(),
    };
    assert_eq!(
        report(&[Denied, Denied]).into_result().unwrap_err().code(),
        rocketmq_error::AUTH_PERMISSION_DENIED.code()
    );
    for status in [Failed, Missing, Unconfirmed, ReplicationUnconfirmed, Denied] {
        let err = report(&[Applied, status, Verified]).into_result().unwrap_err();
        assert_eq!(err.code(), rocketmq_error::BROKER_OPERATION_FAILED.code());
    }
    assert!(report(&[]).into_result().is_err());
    assert_eq!(
        report(&[Applied, Verified]).into_result().unwrap().broker_addrs.len(),
        2
    );
    assert_eq!(
        classify(&ClientError::from_error(errors::broker_response_failed("op", 16))),
        Denied
    );
    assert_eq!(
        classify(&ClientError::from_error(errors::broker_response_failed("op", 3))),
        Failed
    );
    assert_eq!(classify(&ClientError::timeout("op", 100)), Unconfirmed);
    assert_eq!(ReplicationUnconfirmed.as_str(), "replication_unconfirmed");
}

#[derive(Default)]
struct Readback {
    user: Option<UserInfo>,
    acls: Vec<AclInfo>,
}

impl CopyAdmin for Readback {
    async fn get_user(&self, _: CheetahString, _: CheetahString) -> ClientResult<Option<UserInfo>> {
        Ok(self.user.clone())
    }
    async fn list_users(&self, _: CheetahString, _: CheetahString) -> ClientResult<Vec<UserInfo>> {
        Ok(self.user.clone().into_iter().collect())
    }
    async fn list_acl(&self, _: CheetahString, _: CheetahString, _: CheetahString) -> ClientResult<Vec<AclInfo>> {
        Ok(self.acls.clone())
    }
    async fn write_user(&self, _: CheetahString, _: Write, _: UserInfo) -> ClientResult<()> {
        panic!("readback must not replay a write")
    }
    async fn write_acl(&self, _: CheetahString, _: Write, _: AclInfo) -> ClientResult<()> {
        panic!("readback must not replay a write")
    }
}

#[tokio::test]
async fn user_readback_matches_only_requested_fields_and_rejects_masked_credentials() {
    let addr = "host:1".into();
    let mut state = Readback {
        user: Some(UserInfo {
            username: Some("alice".into()),
            user_status: Some("disable".into()),
            password: Some("****".into()),
            ..Default::default()
        }),
        ..Default::default()
    };
    let update =
        UpdateUserRequest::try_new(None, Some("east".into()), "alice", None, None, Some("Disable".into())).unwrap();
    assert!(Mutation::UpdateUser(&update).observed(&state, &addr).await);
    let masked =
        UpdateUserRequest::try_new(None, Some("east".into()), "alice", Some("****".into()), None, None).unwrap();
    assert!(!Mutation::UpdateUser(&masked).observed(&state, &addr).await);
    state.user.as_mut().unwrap().username = Some("alice2".into());
    assert!(!Mutation::UpdateUser(&update).observed(&state, &addr).await);
}

#[tokio::test]
async fn deletion_checks_normalized_subject_custom_policy_and_canonical_resource() {
    let addr = "host:1".into();
    let create =
        CreateAclRequest::try_new(None, Some("east".into()), "User:alice", "Topic:A", "Pub", "Allow", None).unwrap();
    let mut state = Readback {
        user: None,
        acls: vec![create.build_acl_info()],
    };
    let delete = |subject: &str, resource: Option<&str>| {
        DeleteAclRequest::try_new(None, Some("east".into()), subject, resource.map(str::to_owned)).unwrap()
    };
    for subject in ["alice", "user:alice", "User:alice"] {
        for resource in [None, Some("topic:A"), Some("Topic:A")] {
            assert!(
                !Mutation::DeleteAcl(&delete(subject, resource))
                    .observed(&state, &addr)
                    .await
            );
        }
    }
    state.acls[0].policies.as_mut().unwrap()[0].policy_type = Some("Default".into());
    assert!(
        Mutation::DeleteAcl(&delete("alice", Some("Topic:A")))
            .observed(&state, &addr)
            .await
    );
    assert!(
        !Mutation::DeleteAcl(&delete("alice", None))
            .observed(&state, &addr)
            .await
    );
}

#[tokio::test]
async fn acl_readback_requires_every_resource_and_distinguishes_scoped_delete() {
    let addr = "host:1".into();
    let update = UpdateAclRequest::try_new(
        None,
        Some("east".into()),
        "User:alice",
        "Topic:A,Group:B",
        "Pub,Sub",
        "Deny",
        None,
    )
    .unwrap();
    let mut state = Readback {
        user: None,
        acls: vec![update.build_acl_info()],
    };
    let entries = state.acls[0].policies.as_mut().unwrap()[0].entries.as_mut().unwrap();
    assert_eq!(entries.len(), 2);
    entries[0].actions.as_mut().unwrap().reverse();
    assert!(Mutation::UpdateAcl(&update).observed(&state, &addr).await);
    let delete = DeleteAclRequest::try_new(None, Some("east".into()), "User:alice", Some("Group:B".into())).unwrap();
    assert!(!Mutation::DeleteAcl(&delete).observed(&state, &addr).await);
    state.acls[0].policies.as_mut().unwrap()[0]
        .entries
        .as_mut()
        .unwrap()
        .pop();
    assert!(!Mutation::UpdateAcl(&update).observed(&state, &addr).await);
    assert!(Mutation::DeleteAcl(&delete).observed(&state, &addr).await);
    let user = DeleteUserRequest::try_new(None, Some("east".into()), "alice").unwrap();
    assert!(!Mutation::DeleteUser(&user).observed(&state, &addr).await);
    state.acls.clear();
    assert!(Mutation::DeleteUser(&user).observed(&state, &addr).await);
}
