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
use errors::permission_tests::{assert_denied, denied_responses};
use rocketmq_client_rust::ClientError;
use std::cell::RefCell;

fn user(name: &str) -> UserInfo {
    UserInfo {
        username: Some(name.into()),
        password: Some("source-secret".into()),
        user_type: Some("Normal".into()),
        user_status: Some("enable".into()),
    }
}

fn acl(subject: &str) -> AclInfo {
    AclInfo {
        subject: Some(subject.into()),
        ..Default::default()
    }
}

#[derive(Default)]
struct Recorder {
    reads: RefCell<Vec<String>>,
    writes: RefCell<Vec<(Write, String)>>,
    fail_read: Option<(usize, ClientError)>,
    fail_write: Option<usize>,
    deny_writes: Option<ClientError>,
    target_user: Option<UserInfo>,
    source_get: Option<UserInfo>,
    written_users: RefCell<Vec<UserInfo>>,
    observed_user: Option<UserInfo>,
    target_acls: Option<Vec<AclInfo>>,
    source_users: Vec<UserInfo>,
    source_acls: Vec<AclInfo>,
}

impl Recorder {
    fn read(&self, broker: &str, name: &str) -> ClientResult<()> {
        if let Some((_, last)) = self.writes.borrow().last() {
            assert_eq!((broker, name), ("to", last.as_str()), "only confirm the current write");
        }
        let mut reads = self.reads.borrow_mut();
        reads.push(format!("{broker}/{name}"));
        if let Some((index, error)) = &self.fail_read {
            if *index == reads.len() {
                return Err(error.clone());
            }
        }
        Ok(())
    }

    fn write(&self, broker: &str, action: Write, name: &str) -> ClientResult<()> {
        assert_eq!(broker, "to");
        let mut writes = self.writes.borrow_mut();
        writes.push((action, name.to_owned()));
        if let Some(error) = &self.deny_writes {
            return Err(error.clone());
        }
        if self.fail_write == Some(writes.len()) {
            return Err(ClientError::from(
                rocketmq_client_rust::MQClientException::new_with_code(16, "secret broker remark"),
            ));
        }
        Ok(())
    }
}

impl CopyAdmin for Recorder {
    async fn get_user(&self, broker: CheetahString, name: CheetahString) -> ClientResult<Option<UserInfo>> {
        self.read(&broker, &name)?;
        if broker.as_str() == "from" {
            if let Some(source) = &self.source_get {
                return Ok(Some(source.clone()));
            }
            return Ok((name.as_str() != "absent").then(|| user(&name)));
        }
        if let Some(written) = self.written_users.borrow().last() {
            return Ok(Some(self.observed_user.as_ref().unwrap_or(written).clone()));
        }
        Ok(self
            .target_user
            .clone()
            .or_else(|| (name.as_str() == "bob").then(|| user(&name))))
    }

    async fn list_users(&self, broker: CheetahString, filter: CheetahString) -> ClientResult<Vec<UserInfo>> {
        assert_eq!(broker.as_str(), "from");
        assert!(filter.is_empty());
        self.read(&broker, "*")?;
        Ok(self.source_users.clone())
    }

    async fn list_acl(
        &self,
        broker: CheetahString,
        subject: CheetahString,
        resource: CheetahString,
    ) -> ClientResult<Vec<AclInfo>> {
        assert!(resource.is_empty());
        self.read(&broker, &subject)?;
        if broker.as_str() == "from" {
            if !subject.is_empty() && self.source_acls.is_empty() {
                return Ok(vec![acl(&format!("{subject}-other")), acl(&subject)]);
            }
            return Ok(self.source_acls.clone());
        }
        assert!(!subject.is_empty());
        Ok(self.target_acls.clone().unwrap_or_else(|| {
            let mut matches = vec![acl(&format!("{subject}-other"))];
            if subject.as_str() == "User:bob" {
                matches.push(acl(&subject));
            }
            matches
        }))
    }

    async fn write_user(&self, broker: CheetahString, action: Write, user: UserInfo) -> ClientResult<()> {
        self.write(&broker, action, user.username.as_deref().unwrap())?;
        self.written_users.borrow_mut().push(user);
        Ok(())
    }

    async fn write_acl(&self, broker: CheetahString, action: Write, acl: AclInfo) -> ClientResult<()> {
        self.write(&broker, action, &acl.subject.unwrap())
    }
}

fn users_request() -> CopyUsersRequest {
    CopyUsersRequest::try_new("from", "to", Some("alice,bob".into())).unwrap()
}

fn acl_request() -> CopyAclRequest {
    CopyAclRequest::try_new("from", "to", Some("User:alice,User:bob".into())).unwrap()
}

#[tokio::test]
async fn copy_users_read_failures_abort_the_entire_batch() {
    for descriptor in [
        &rocketmq_error::AUTH_PERMISSION_DENIED,
        &rocketmq_error::CORE_OPERATION_TIMED_OUT,
    ] {
        for read in [3, 4, 2, 1] {
            let admin = Recorder {
                fail_read: Some((read, ClientError::from_error(CanonicalError::new(descriptor)))),
                ..Default::default()
            };
            let result = copy_users(&admin, &users_request()).await;
            assert!(admin.writes.borrow().is_empty(), "writes after failing read {read}");
            assert_eq!(result.unwrap_err().code(), descriptor.code());
            assert_eq!(admin.reads.borrow().len(), read);
        }
    }
}

#[tokio::test]
async fn copy_acl_read_failures_abort_the_entire_batch() {
    for descriptor in [
        &rocketmq_error::AUTH_PERMISSION_DENIED,
        &rocketmq_error::CORE_OPERATION_TIMED_OUT,
    ] {
        for read in [3, 4, 2, 1] {
            let admin = Recorder {
                fail_read: Some((read, ClientError::from_error(CanonicalError::new(descriptor)))),
                ..Default::default()
            };
            let result = copy_acl(&admin, &acl_request()).await;
            assert!(admin.writes.borrow().is_empty(), "writes after failing read {read}");
            assert_eq!(result.unwrap_err().code(), descriptor.code());
            assert_eq!(admin.reads.borrow().len(), read);
        }
    }
}

#[tokio::test]
async fn copy_users_creates_only_for_absence_and_updates_an_exact_match() {
    let admin = Recorder::default();
    let request = CopyUsersRequest::try_new("from", "to", Some("alice,absent,bob".into())).unwrap();
    let result = copy_users(&admin, &request).await.unwrap();
    assert_eq!(
        *admin.reads.borrow(),
        [
            "from/alice",
            "from/absent",
            "from/bob",
            "to/alice",
            "to/bob",
            "to/alice",
            "to/bob"
        ]
    );
    assert_eq!(
        *admin.writes.borrow(),
        [(Write::Create, "alice".into()), (Write::Update, "bob".into())]
    );
    assert_eq!(result.copied_usernames.len(), 2);
    assert_eq!(result.skipped_usernames[0].as_str(), "absent");
    assert!(result.failures.is_empty());
}

#[tokio::test]
async fn copy_all_uses_full_get_after_java_listing_and_preserves_disabled_users() {
    let request = CopyUsersRequest::try_new("from", "to", None).unwrap();
    for (name, action) in [("alice", Write::Create), ("bob", Write::Update)] {
        let mut disabled = user(name);
        disabled.user_status = Some("disable".into());
        disabled.user_type = Some("Super".into());
        let admin = Recorder {
            source_users: vec![UserInfo {
                username: Some(name.into()),
                ..Default::default()
            }],
            source_get: Some(disabled.clone()),
            ..Default::default()
        };
        let report = copy_users(&admin, &request).await.unwrap();
        assert!(report.failures.is_empty());
        assert_eq!(*admin.writes.borrow(), [(action, name.to_owned())]);
        assert!(reconcile::same_user(&admin.written_users.borrow()[0], &disabled));
        assert_eq!(admin.reads.borrow()[1], format!("from/{name}"));
    }
}

#[tokio::test]
async fn copy_rejects_redacted_partial_or_disappeared_users_before_writes() {
    let list = CopyUsersRequest::try_new("from", "to", None).unwrap();
    let selected = CopyUsersRequest::try_new("from", "to", Some("bob".into())).unwrap();
    let mut invalid = Vec::new();
    for password in [None, Some(""), Some("******"), Some(REDACTED), Some("[masked]")] {
        let mut row = user("bob");
        row.password = password.map(Into::into);
        invalid.push(row);
    }
    let mut incomplete = user("bob");
    incomplete.user_status = None;
    invalid.push(incomplete);
    let mut invalid_type = user("bob");
    invalid_type.user_type = Some("other".into());
    invalid.push(invalid_type);
    invalid.push(user("different"));
    for row in invalid {
        for request in [&list, &selected] {
            let admin = Recorder {
                source_users: vec![user("bob")],
                source_get: Some(row.clone()),
                ..Default::default()
            };
            assert!(copy_users(&admin, request).await.is_err());
            assert!(admin.writes.borrow().is_empty());
        }
    }
    let admin = Recorder {
        source_users: vec![user("alice"), user("absent")],
        ..Default::default()
    };
    assert!(copy_users(&admin, &list).await.is_err());
    assert!(admin.writes.borrow().is_empty());
}

#[tokio::test]
async fn copy_never_reports_an_unverified_user_as_copied() {
    let request = CopyUsersRequest::try_new("from", "to", Some("alice".into())).unwrap();
    let mut disabled = user("alice");
    disabled.user_status = Some("disable".into());
    let mut old_credential = disabled.clone();
    old_credential.password = Some("target-secret".into());
    let mut different_type = disabled.clone();
    different_type.user_type = Some("Super".into());
    for observed in [Some(old_credential), Some(user("alice")), Some(different_type), None] {
        let admin = Recorder {
            source_get: Some(disabled.clone()),
            fail_read: observed.is_none().then(|| {
                (
                    3,
                    ClientError::from_error(CanonicalError::new(&rocketmq_error::AUTH_PERMISSION_DENIED)),
                )
            }),
            observed_user: observed,
            ..Default::default()
        };
        let report = copy_users(&admin, &request).await.unwrap();
        assert!(report.copied_usernames.is_empty());
        assert_eq!(report.failures.len(), 1);
        assert!(!format!("{report:?}").contains("secret"));
        assert_eq!(admin.writes.borrow().len(), 1);
    }
}

#[tokio::test]
async fn copy_acl_requires_an_exact_match_in_a_successful_list() {
    let admin = Recorder::default();
    let result = copy_acl(&admin, &acl_request()).await.unwrap();
    assert_eq!(
        *admin.reads.borrow(),
        ["from/User:alice", "from/User:bob", "to/User:alice", "to/User:bob"]
    );
    assert_eq!(
        *admin.writes.borrow(),
        [(Write::Create, "User:alice".into()), (Write::Update, "User:bob".into())]
    );
    assert_eq!(result.copied_subjects.len(), 2);
    assert!(result.failures.is_empty());
}

#[tokio::test]
async fn copy_all_handles_empty_sources_and_source_list_errors_without_writes() {
    let users = CopyUsersRequest::try_new("from", "to", None).unwrap();
    let acls = CopyAclRequest::try_new("from", "to", None).unwrap();
    let admin = Recorder::default();
    assert!(copy_users(&admin, &users).await.unwrap().copied_usernames.is_empty());
    assert!(copy_acl(&admin, &acls).await.unwrap().copied_subjects.is_empty());
    assert!(admin.writes.borrow().is_empty());

    for index in [1, 2] {
        let admin = Recorder {
            fail_read: Some((
                index,
                ClientError::from_error(CanonicalError::new(&rocketmq_error::AUTH_PERMISSION_DENIED)),
            )),
            ..Default::default()
        };
        assert_eq!(copy_users(&admin, &users).await.is_err(), index == 1);
        assert_eq!(copy_acl(&admin, &acls).await.is_err(), index == 2);
        assert!(admin.writes.borrow().is_empty());
    }
}

#[tokio::test]
async fn copy_rejects_ambiguous_records_before_any_write() {
    for target in [UserInfo::default(), user(""), user("bob")] {
        let admin = Recorder {
            target_user: Some(target),
            ..Default::default()
        };
        assert!(copy_users(&admin, &users_request()).await.is_err());
        assert!(admin.writes.borrow().is_empty());
    }
    for targets in [
        vec![AclInfo::default()],
        vec![acl("User:alice"), acl(" ")],
        vec![acl("User:alice"), acl("User:alice")],
        vec![acl(" User:alice ")],
    ] {
        let admin = Recorder {
            target_acls: Some(targets),
            ..Default::default()
        };
        assert!(copy_acl(&admin, &acl_request()).await.is_err());
        assert!(admin.writes.borrow().is_empty());
    }
    let admin = Recorder {
        source_users: vec![user("alice"), UserInfo::default()],
        source_acls: vec![acl("User:alice"), acl("User:alice")],
        ..Default::default()
    };
    assert!(
        copy_users(&admin, &CopyUsersRequest::try_new("from", "to", None).unwrap())
            .await
            .is_err()
    );
    assert!(copy_acl(&admin, &CopyAclRequest::try_new("from", "to", None).unwrap())
        .await
        .is_err());
    assert!(admin.writes.borrow().is_empty());
}

#[test]
fn empty_copy_selectors_do_not_expand_into_copy_all() {
    assert!(CopyUsersRequest::try_new("from", "to", Some(",  ".into())).is_err());
    assert!(CopyAclRequest::try_new("from", "to", Some(" ".into())).is_err());
}

#[tokio::test]
async fn copy_reports_partial_writes_without_replaying_successes() {
    let admin = Recorder {
        fail_write: Some(2),
        source_users: vec![user("alice"), user("bob")],
        ..Default::default()
    };
    let result = copy_users(&admin, &CopyUsersRequest::try_new("from", "to", None).unwrap())
        .await
        .unwrap();
    assert_eq!(admin.writes.borrow().len(), 2);
    assert_eq!(result.copied_usernames[0].as_str(), "alice");
    assert_eq!(result.failures.len(), 1);
    assert_eq!(result.failures[0].error_code, "auth.permission.denied");
    assert!(!result.failures[0].error.contains("secret broker remark"));
    assert!(result.failures[0].error.contains("bob"));

    let admin = Recorder {
        fail_write: Some(1),
        source_acls: vec![acl("User:alice"), acl("User:bob")],
        target_acls: Some(vec![]),
        ..Default::default()
    };
    let result = copy_acl(&admin, &CopyAclRequest::try_new("from", "to", None).unwrap())
        .await
        .unwrap();
    assert_eq!(
        *admin.writes.borrow(),
        [(Write::Create, "User:alice".into()), (Write::Create, "User:bob".into())]
    );
    assert_eq!(result.copied_subjects[0].as_str(), "User:bob");
    assert_eq!(result.failures.len(), 1);
    assert_eq!(result.failures[0].error_code, "auth.permission.denied");
    assert!(!result.failures[0].error.contains("secret broker remark"));
    assert!(result.failures[0].error.contains("User:alice"));
}

#[tokio::test]
async fn an_uncertain_group_copy_stops_before_the_next_user_or_acl() {
    let timeout = ClientError::broker_operation_failed("write", -1006, "secret broker remark");
    for error in [timeout, ClientError::timeout("write", 100)] {
        let users = Recorder {
            deny_writes: Some(error.clone()),
            ..Default::default()
        };
        let acls = Recorder {
            deny_writes: Some(error),
            ..Default::default()
        };
        let group = Some("east/a".to_owned());
        let user_report = copy_users(&users, &users_request().with_target_group(group.clone()))
            .await
            .unwrap();
        let acl_report = copy_acl(&acls, &acl_request().with_target_group(group)).await.unwrap();
        assert!(user_report.copied_usernames.is_empty());
        assert!(acl_report.copied_subjects.is_empty());
        for (admin, failures) in [(&users, user_report.failures), (&acls, acl_report.failures)] {
            assert_eq!(admin.writes.borrow().len(), 1);
            assert_eq!(failures.len(), 2);
            assert!(failures[0].error.contains("alice replication_unconfirmed"));
            assert!(failures[1].error.contains("bob not_attempted"));
            assert!(!format!("{failures:?}").contains("secret"));
        }
    }
}

#[tokio::test]
async fn copy_rpc_denials_keep_their_source_and_prevent_all_writes() {
    for denied in denied_responses() {
        for read in 1..=4 {
            let users = Recorder {
                fail_read: Some((read, denied.clone())),
                ..Default::default()
            };
            assert_denied(&copy_users(&users, &users_request()).await.unwrap_err());
            assert!(users.writes.borrow().is_empty());

            let acls = Recorder {
                fail_read: Some((read, denied.clone())),
                ..Default::default()
            };
            assert_denied(&copy_acl(&acls, &acl_request()).await.unwrap_err());
            assert!(acls.writes.borrow().is_empty());
        }
    }
}

#[tokio::test]
async fn copy_rpc_denials_on_every_write_are_permission_errors() {
    for denied in denied_responses() {
        let users = Recorder {
            deny_writes: Some(denied.clone()),
            ..Default::default()
        };
        assert_denied(&copy_users(&users, &users_request()).await.unwrap_err());
        assert_eq!(users.writes.borrow().len(), 2);

        let acls = Recorder {
            deny_writes: Some(denied),
            ..Default::default()
        };
        assert_denied(&copy_acl(&acls, &acl_request()).await.unwrap_err());
        assert_eq!(acls.writes.borrow().len(), 2);
    }
}

#[tokio::test]
async fn copy_selected_source_acl_requires_one_exact_record() {
    for source_acls in [
        vec![acl("User:alice"), acl("User:bob"), acl("User:bob")],
        vec![acl("User:alice"), acl("User:bob-other")],
        vec![acl("User:alice"), AclInfo::default()],
    ] {
        let admin = Recorder {
            source_acls,
            ..Default::default()
        };
        assert!(copy_acl(&admin, &acl_request()).await.is_err());
        assert!(admin.writes.borrow().is_empty());
        assert!(admin.reads.borrow().iter().all(|read| read.starts_with("from/")));
    }
}
