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

use std::fs;

use rocketmq_auth::Policy;
use rocketmq_auth::PolicyDecision;

use super::*;

fn memory_service() -> AuthAdminService {
    AuthAdminService::with_provider_registry(ProviderRegistry::local(&AuthConfig::default()).unwrap())
}

async fn file_service(config: &AuthConfig) -> AuthAdminService {
    AuthAdminService::new(config.clone(), crate::test_service_context("auth-admin-delete"))
        .await
        .unwrap()
}

fn grant(name: &str) -> Acl {
    Acl::of_subject_and_policy(
        &User::of(name),
        Policy::of(
            vec![PolicyResource::of_topic("events")],
            vec![Action::Pub],
            None,
            PolicyDecision::Allow,
        ),
    )
}

async fn account(admin: &AuthAdminService, name: &str) {
    admin.create_user(User::of_with_password(name, "first")).await.unwrap();
    admin.create_acl(grant(name)).await.unwrap();
}

#[tokio::test]
async fn delete_retry_repairs_an_orphan_after_acl_write_failure_and_restart() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("metadata");
    let config = AuthConfig {
        auth_config_path: root.to_string_lossy().into_owned().into(),
        ..AuthConfig::default()
    };
    let admin = file_service(&config).await;
    account(&admin, "alice").await;
    let replica = ProviderRegistry::local(&AuthConfig::default()).unwrap();
    let before = admin.provider_registry.capture_replica_snapshot(&config).await.unwrap();
    replica.install_replica_snapshot(&config, &before).await.unwrap();

    // Keep the previous ACL file, but make its replacement fail after the user
    // file has been written. Restore the file before reopening the providers.
    let path = root.join("acls.json");
    let backup = root.join("saved-acls.json");
    fs::rename(&path, &backup).unwrap();
    fs::create_dir(&path).unwrap();
    assert!(admin.delete_user("alice").await.is_err());
    assert!(admin.get_user("alice").await.unwrap().is_none());
    drop(admin);
    fs::remove_dir(&path).unwrap();
    fs::rename(backup, path).unwrap();

    let restarted = file_service(&config).await;
    let replacement = User::of_with_password("alice", "replacement");
    assert!(restarted
        .provider_registry
        .capture_replica_snapshot(&config)
        .await
        .is_err());
    let conflict = restarted.create_user(replacement.clone()).await.unwrap_err();
    assert_eq!(conflict.descriptor(), &rocketmq_error::AUTH_OPERATION_FAILED);
    assert!(restarted.get_user("alice").await.unwrap().is_none());
    assert!(restarted
        .authorization_provider
        .get_acl(&replacement)
        .await
        .unwrap()
        .is_some());

    restarted.delete_user("alice").await.unwrap();
    restarted.delete_user("alice").await.unwrap();
    let after = restarted
        .provider_registry
        .capture_replica_snapshot(&config)
        .await
        .unwrap();
    replica.install_replica_snapshot(&config, &after).await.unwrap();
    assert!(replica
        .authentication_metadata_provider()
        .list_user(None)
        .await
        .unwrap()
        .is_empty());
    assert!(replica
        .authorization_metadata_provider()
        .get_acl(&replacement)
        .await
        .unwrap()
        .is_none());
    drop(restarted);

    let recovered = file_service(&config).await;
    recovered.create_user(replacement).await.unwrap();
    assert!(recovered.get_acl("User:alice").await.unwrap().is_none());
}

#[tokio::test]
async fn interrupted_delete_excludes_concurrent_recreation_and_snapshot_across_services() {
    let config = AuthConfig::default();
    let admin = memory_service();
    let registry = &admin.provider_registry;
    let other = AuthAdminService::with_provider_registry(registry.clone());
    account(&admin, "alice").await;
    let generation = registry.acl_generation();
    // Pause at the exact boundary between the two provider calls, without
    // introducing a timer or a scheduling race in the test.
    let mut deleting = Box::pin(admin.mutate(async {
        admin.authentication_provider.delete_user("alice").await.unwrap();
        std::future::pending().await
    }));
    assert!(futures::poll!(&mut deleting).is_pending());
    assert!(other.get_user("alice").await.unwrap().is_none());
    let mut creating = Box::pin(other.create_user(User::of_with_password("alice", "replacement")));
    let mut snapshot = Box::pin(registry.capture_replica_snapshot(&config));
    assert!(futures::poll!(&mut creating).is_pending());
    assert!(futures::poll!(&mut snapshot).is_pending());
    drop(deleting);
    assert!(registry.acl_generation() > generation);
    assert!(creating.await.is_err());
    assert!(snapshot.await.is_err());
    other.delete_user("alice").await.unwrap();
    assert!(registry.capture_replica_snapshot(&config).await.is_ok());
}

#[tokio::test]
async fn delete_user_uses_the_literal_username_and_keeps_missing_acl_semantics() {
    let admin = memory_service();
    account(&admin, "alice").await;
    account(&admin, "User:alice").await;
    admin.delete_user("User:alice").await.unwrap();
    assert!(admin.get_acl("User:alice").await.unwrap().is_some());
    assert!(admin
        .authorization_provider
        .get_acl(&User::of("User:alice"))
        .await
        .unwrap()
        .is_none());
    admin.delete_user("User:alice").await.unwrap();
    assert!(admin.get_acl("User:alice").await.unwrap().is_some());
    assert!(admin.delete_acl("User:User:alice", None, None).await.is_err());
    admin.delete_acl("User:alice", None, None).await.unwrap();
    assert!(admin.delete_acl("User:alice", None, None).await.is_err());
}

#[tokio::test]
async fn subject_validation_and_acl_storage_must_use_the_same_key() {
    let admin = memory_service();
    admin
        .create_user(User::of_with_password("alice", "first"))
        .await
        .unwrap();
    assert!(admin.create_acl(grant(" alice")).await.is_err());
    assert!(admin.update_acl(grant("alice ")).await.is_err());
    assert!(admin.list_acls(None, None).await.unwrap().is_empty());
}
