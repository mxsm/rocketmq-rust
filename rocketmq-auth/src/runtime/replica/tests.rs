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

use std::path::Path;
use std::sync::Mutex;

use rocketmq_runtime::LocalMetadataFileSystem;
use rocketmq_runtime::MetadataDeadline;
use rocketmq_runtime::MetadataFileSystem;
use rocketmq_runtime::MetadataIoOperation;

use super::*;

fn user(name: &str, password: &str) -> User {
    let mut user = User::of_with_type(name, password, UserType::Normal);
    user.set_user_status(UserStatus::Enable);
    user
}

fn acl(user: &User) -> Acl {
    Acl::of_subject_and_policies(
        user,
        vec![
            Policy::of(
                vec![Resource::of_topic("private"), Resource::of_topic("events")],
                vec![Action::Pub, Action::Sub],
                Environment::of("192.0.2.0/24"),
                Decision::Allow,
            ),
            Policy::of_type(
                PolicyType::Default,
                vec![Resource::of_str("Topic:*").unwrap()],
                vec![Action::All],
                None,
                Decision::Deny,
            ),
        ],
    )
}

async fn add_account(registry: &ProviderRegistry, name: &str) {
    let user = user(name, "example");
    registry.owner.users.create_user(user.clone()).await.unwrap();
    registry.owner.acls.create_acl(acl(&user)).await.unwrap();
}

#[tokio::test]
async fn replica_snapshot_is_deterministic_and_replaces_grants_and_credentials() {
    let config = AuthConfig::default();
    let source = ProviderRegistry::local(&config).unwrap();
    let target = ProviderRegistry::local(&config).unwrap();
    add_account(&source, "bob").await;
    add_account(&source, "alice").await;
    add_account(&target, "alice").await;
    add_account(&target, "bob").await;
    let original = source.capture_replica_snapshot(&config).await.unwrap();
    assert!(original == target.capture_replica_snapshot(&config).await.unwrap());
    target.install_replica_snapshot(&config, &original).await.unwrap();
    assert_eq!(target.acl_generation(), 0);

    let mut alice = user("alice", "rotated");
    alice.set_user_status(UserStatus::Disable);
    source.owner.users.update_user(alice.clone()).await.unwrap();
    let reduced = Acl::of_subject_and_policy(
        &alice,
        Policy::of(
            vec![Resource::of_topic("events")],
            vec![Action::Sub],
            None,
            Decision::Deny,
        ),
    );
    source.owner.acls.update_acl(reduced.clone()).await.unwrap();
    source.owner.acls.delete_acl(&User::of("bob")).await.unwrap();
    source.owner.users.delete_user("bob").await.unwrap();
    let next = source.capture_replica_snapshot(&config).await.unwrap();
    target.install_replica_snapshot(&config, &next).await.unwrap();
    assert!(same_user(&alice, &target.owner.users.get_user("alice").await.unwrap()));
    assert!(target.owner.acls.get_acl(&alice).await.unwrap() == Some(reduced));
    assert_eq!(
        target.owner.users.get_user("bob").await.unwrap_err().kind(),
        AuthFailureKind::NotFound
    );
    assert!(target.owner.acls.get_acl(&User::of("bob")).await.unwrap().is_none());
    let generation = target.acl_generation();
    assert!(generation > 0);
    target.install_replica_snapshot(&config, &next).await.unwrap();
    assert_eq!(target.acl_generation(), generation);
    source.owner.acls.delete_acl(&alice).await.unwrap();
    let revoked = source.capture_replica_snapshot(&config).await.unwrap();
    target.install_replica_snapshot(&config, &revoked).await.unwrap();
    assert!(target.owner.acls.get_acl(&alice).await.unwrap().is_none());
    assert!(revoked == target.capture_replica_snapshot(&config).await.unwrap());
}

#[tokio::test]
async fn replica_snapshot_excludes_local_seeds_and_acl_imports_and_rejects_collisions() {
    let config = AuthConfig {
        init_authentication_user: "owner:local".into(),
        inner_client_authentication_credentials: r#"{"accessKey":"inner","secretKey":"private"}"#.into(),
        ..AuthConfig::default()
    };
    let mut target = ProviderRegistry::local(&config).unwrap();
    target.mounted_inner_user = Some("mounted".into());
    seed_initial_users(&target, &config).await.unwrap();
    add_account(&target, "mounted").await;
    let mut account = PlainAccessConfig::new();
    account.set_access_key("local".into());
    account.set_secret_key("example".into());
    account.set_default_topic_perm("PUB".into());
    let mut imported = AclConfig::new();
    imported.set_plain_access_configs(vec![account]);
    apply_acl_config(&target, &imported).await.unwrap();

    let remote_config = AuthConfig::default();
    let source = ProviderRegistry::local(&remote_config).unwrap();
    let empty = source.capture_replica_snapshot(&remote_config).await.unwrap();
    assert!(empty == target.capture_replica_snapshot(&config).await.unwrap());
    add_account(&target, "dynamic").await;
    target.install_replica_snapshot(&config, &empty).await.unwrap();
    assert_eq!(target.owner.users.list_user(None).await.unwrap().len(), 4);
    assert!(target.owner.acls.get_acl(&User::of("local")).await.unwrap().is_some());
    for name in ["owner", "inner", "mounted", "local"] {
        let collision = ProviderRegistry::local(&remote_config).unwrap();
        add_account(&collision, name).await;
        let bytes = collision.capture_replica_snapshot(&remote_config).await.unwrap();
        let original = target.owner.users.get_user(name).await.unwrap();
        assert!(target.install_replica_snapshot(&config, &bytes).await.is_err());
        assert!(same_user(&original, &target.owner.users.get_user(name).await.unwrap()));
    }
}

#[tokio::test]
async fn replica_snapshot_validates_all_records_before_writing_and_repairs_stale_orphans() {
    let config = AuthConfig::default();
    let source = ProviderRegistry::local(&config).unwrap();
    let target = ProviderRegistry::local(&config).unwrap();
    add_account(&source, "alice").await;
    add_account(&target, "bob").await;
    let before = target.capture_replica_snapshot(&config).await.unwrap();
    let next = source.capture_replica_snapshot(&config).await.unwrap();
    let valid: serde_json::Value = serde_json::from_slice(&next).unwrap();
    let mut duplicate = valid.clone();
    duplicate["users"]
        .as_array_mut()
        .unwrap()
        .push(valid["users"][0].clone());
    let mut malformed = valid.clone();
    malformed["users"][0]["policies"][0]["entries"][1]["actions"] = serde_json::json!([255]);
    let mut orphan = valid.clone();
    orphan["acls"] = serde_json::json!([{"subject": "User:missing"}]);
    for invalid in [
        duplicate,
        malformed,
        orphan,
        serde_json::json!({"version": 2, "users": []}),
        serde_json::json!({"version": 1}),
    ] {
        let bytes = serde_json::to_vec(&invalid).unwrap();
        let error = target.install_replica_snapshot(&config, &bytes).await.unwrap_err();
        assert_eq!(error.kind(), AuthFailureKind::InvalidData);
        assert!(!format!("{error:?}").contains("example"));
        assert!(before == target.capture_replica_snapshot(&config).await.unwrap());
        assert_eq!(target.acl_generation(), 0);
    }
    target.owner.users.delete_user("bob").await.unwrap();
    assert!(target.capture_replica_snapshot(&config).await.is_err());
    target.install_replica_snapshot(&config, &next).await.unwrap();
    assert!(next == target.capture_replica_snapshot(&config).await.unwrap());
}

async fn open_runtime(config: &AuthConfig) -> AuthRuntime {
    let context = rocketmq_runtime::RuntimeContext::try_from_current("replica-restart-test").unwrap();
    AuthRuntimeBuilder::new(config.clone(), context.service_context("auth.replica"))
        .build()
        .await
        .unwrap()
}

#[tokio::test]
async fn replica_snapshot_install_and_deletion_survive_provider_restart() {
    let temp = tempfile::tempdir().unwrap();
    let config = AuthConfig {
        auth_config_path: CheetahString::from(temp.path().join("auth.json").to_string_lossy().as_ref()),
        ..AuthConfig::default()
    };
    let source = ProviderRegistry::local(&AuthConfig::default()).unwrap();
    let empty = source.capture_replica_snapshot(&config).await.unwrap();
    add_account(&source, "persistent").await;
    let populated = source.capture_replica_snapshot(&config).await.unwrap();
    for bytes in [populated, empty] {
        let runtime = open_runtime(&config).await;
        runtime
            .provider_registry()
            .install_replica_snapshot(&config, &bytes)
            .await
            .unwrap();
        runtime.shutdown().await.unwrap();
        let restarted = open_runtime(&config).await;
        assert!(
            bytes
                == restarted
                    .provider_registry()
                    .capture_replica_snapshot(&config)
                    .await
                    .unwrap()
        );
        restarted.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn replica_snapshot_failed_acl_write_invalidates_cache_and_retry_finishes_install() {
    let temp = tempfile::tempdir().unwrap();
    let config = AuthConfig {
        auth_config_path: CheetahString::from(temp.path().join("auth").to_string_lossy().as_ref()),
        ..AuthConfig::default()
    };
    let source = ProviderRegistry::local(&AuthConfig::default()).unwrap();
    add_account(&source, "alice").await;
    let bytes = source.capture_replica_snapshot(&config).await.unwrap();
    let runtime = open_runtime(&config).await;
    let target = runtime.provider_registry();
    target.owner.users.create_user(user("alice", "previous")).await.unwrap();
    let generation = target.acl_generation();
    // Force an ACL write error only after the user store is writable.
    let obstruction = temp.path().join("auth").join("acls.json");
    std::fs::create_dir(&obstruction).unwrap();
    assert!(target.install_replica_snapshot(&config, &bytes).await.is_err());
    assert!(target.acl_generation() > generation);
    assert_eq!(
        target.owner.users.get_user("alice").await.unwrap().user_status(),
        Some(UserStatus::Disable)
    );
    std::fs::remove_dir(&obstruction).unwrap();
    target.install_replica_snapshot(&config, &bytes).await.unwrap();
    assert!(bytes == target.capture_replica_snapshot(&config).await.unwrap());
    runtime.shutdown().await.unwrap();
}

#[derive(Debug, Default)]
struct FaultStore {
    failure: Mutex<Option<(&'static str, MetadataIoOperation)>>,
    attempts: AtomicU64,
}

impl FaultStore {
    fn fail_next(&self, file: &'static str, operation: MetadataIoOperation) {
        assert!(self.failure.lock().unwrap().replace((file, operation)).is_none());
    }
}

impl MetadataFileSystem for FaultStore {
    fn persist_atomic(&self, target: &Path, bytes: &[u8]) -> rocketmq_runtime::RuntimeResult<()> {
        self.attempts.fetch_add(1, AtomicOrdering::Relaxed);
        let fault = self
            .failure
            .lock()
            .unwrap()
            .take_if(|(file, _)| target.ends_with(*file));
        if let Some((_, operation)) = fault {
            // For an uncertain parent sync, model a lost replacement by leaving
            // the previous file in place. Only a confirmed retry repairs it.
            return Err(rocketmq_runtime::RuntimeError::io(
                operation.runtime_operation(),
                std::io::Error::other("injected metadata failure"),
            ));
        }
        LocalMetadataFileSystem.persist_atomic(target, bytes)
    }
}

fn fault_registry(temp: &Path) -> (AuthConfig, ProviderRegistry, MetadataIoActor, Arc<FaultStore>) {
    let context = rocketmq_runtime::RuntimeContext::try_from_current("replica-fault-test").unwrap();
    let fs = Arc::new(FaultStore::default());
    let actor = MetadataIoConfig::default()
        .into_plan()
        .unwrap()
        .start_with_file_system(&context.service_context("auth.replica"), fs.clone())
        .unwrap();
    let config = AuthConfig {
        auth_config_path: temp.join("auth").to_string_lossy().into_owned().into(),
        ..AuthConfig::default()
    };
    let registry = ProviderRegistry::local_with_metadata_io(&config, Some(actor.clone())).unwrap();
    (config, registry, actor, fs)
}

async fn stop_actor(actor: MetadataIoActor) {
    let report = actor
        .shutdown_until(MetadataDeadline::after(Duration::from_secs(5)))
        .await;
    assert!(!report.timed_out);
}

#[tokio::test]
async fn replica_snapshot_durable_capture_requires_a_persistent_actor() {
    let temp = tempfile::tempdir().unwrap();
    let config = AuthConfig {
        auth_config_path: temp.path().join("auth").to_string_lossy().into_owned().into(),
        ..AuthConfig::default()
    };
    for registry in [
        ProviderRegistry::local(&AuthConfig::default()).unwrap(),
        ProviderRegistry::local(&config).unwrap(),
    ] {
        let bytes = registry.capture_replica_snapshot(&config).await.unwrap();
        registry.install_replica_snapshot(&config, &bytes).await.unwrap();
        let error = registry.capture_durable_replica_snapshot(&config).await.unwrap_err();
        assert_eq!(error.kind(), AuthFailureKind::InvalidConfiguration);
    }
}

#[tokio::test]
async fn replica_snapshot_blank_files_must_be_repaired_before_publication() {
    for (file, contents) in [("users.json", b"".as_slice()), ("acls.json", b"  \n".as_slice())] {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("auth");
        std::fs::create_dir(&root).unwrap();
        std::fs::write(root.join(file), contents).unwrap();
        let (config, registry, actor, fs) = fault_registry(temp.path());
        let source = ProviderRegistry::local(&AuthConfig::default()).unwrap();
        let empty = source.capture_replica_snapshot(&config).await.unwrap();
        assert!(empty == registry.capture_replica_snapshot(&config).await.unwrap());
        let error = registry.capture_durable_replica_snapshot(&config).await.unwrap_err();
        assert_eq!(error.kind(), AuthFailureKind::InvalidData);
        assert_eq!(fs.attempts.load(AtomicOrdering::Relaxed), 0);
        fs.fail_next(file, MetadataIoOperation::WriteTemporary);
        assert!(registry.install_replica_snapshot(&config, &empty).await.is_err());
        assert!(registry.capture_durable_replica_snapshot(&config).await.is_err());
        registry.install_replica_snapshot(&config, &empty).await.unwrap();
        assert!(empty == registry.capture_durable_replica_snapshot(&config).await.unwrap());
        let restarted = ProviderRegistry::local_with_metadata_io(&config, Some(actor.clone())).unwrap();
        assert!(empty == restarted.capture_durable_replica_snapshot(&config).await.unwrap());
        stop_actor(actor).await;
    }
}

#[tokio::test]
async fn replica_snapshot_equal_retry_must_repair_unconfirmed_users_and_acls_before_ack() {
    for file in ["users.json", "acls.json"] {
        let temp = tempfile::tempdir().unwrap();
        let (config, target, actor, fs) = fault_registry(temp.path());
        let source = ProviderRegistry::local(&AuthConfig::default()).unwrap();
        let alice = user("alice", "before");
        source.owner.users.create_user(alice.clone()).await.unwrap();
        let initial = source.capture_replica_snapshot(&config).await.unwrap();
        target.install_replica_snapshot(&config, &initial).await.unwrap();
        if file == "users.json" {
            source.owner.users.update_user(user("alice", "after")).await.unwrap();
        } else {
            source.owner.acls.create_acl(acl(&alice)).await.unwrap();
        }
        let next = source.capture_replica_snapshot(&config).await.unwrap();
        fs.fail_next(file, MetadataIoOperation::SyncParent);
        assert!(target.install_replica_snapshot(&config, &next).await.is_err());
        assert!(next == target.capture_replica_snapshot(&config).await.unwrap());
        let disk = ProviderRegistry::local(&config).unwrap();
        assert!(initial == disk.capture_replica_snapshot(&config).await.unwrap());

        fs.fail_next(file, MetadataIoOperation::WriteTemporary);
        assert!(target.capture_durable_replica_snapshot(&config).await.is_err());
        fs.fail_next(file, MetadataIoOperation::WriteTemporary);
        assert!(target.install_replica_snapshot(&config, &next).await.is_err());
        let attempts = fs.attempts.load(AtomicOrdering::Relaxed);
        target.install_replica_snapshot(&config, &next).await.unwrap();
        assert!(next == target.capture_durable_replica_snapshot(&config).await.unwrap());
        target.install_replica_snapshot(&config, &next).await.unwrap();
        assert_eq!(fs.attempts.load(AtomicOrdering::Relaxed), attempts + 1);

        // No shutdown flush can conceal a missing write. A new provider must
        // also confirm the loaded files once before publishing after restart.
        drop(target);
        let restarted = ProviderRegistry::local_with_metadata_io(&config, Some(actor.clone())).unwrap();
        assert!(next == restarted.capture_replica_snapshot(&config).await.unwrap());
        fs.fail_next(file, MetadataIoOperation::WriteTemporary);
        assert!(restarted.capture_durable_replica_snapshot(&config).await.is_err());
        assert!(next == restarted.capture_durable_replica_snapshot(&config).await.unwrap());
        stop_actor(actor).await;
    }
}

#[tokio::test]
async fn replica_snapshot_unconfirmed_disable_blocks_the_next_policy_step() {
    let temp = tempfile::tempdir().unwrap();
    let (config, target, actor, fs) = fault_registry(temp.path());
    let source = ProviderRegistry::local(&AuthConfig::default()).unwrap();
    add_account(&source, "alice").await;
    let next = source.capture_replica_snapshot(&config).await.unwrap();
    let previous = user("alice", "previous");
    target.owner.users.create_user(previous.clone()).await.unwrap();
    fs.fail_next("users.json", MetadataIoOperation::SyncParent);
    assert!(target.install_replica_snapshot(&config, &next).await.is_err());
    assert_eq!(
        target.owner.users.get_user("alice").await.unwrap().user_status(),
        Some(UserStatus::Disable)
    );
    fs.fail_next("users.json", MetadataIoOperation::WriteTemporary);
    assert!(target.install_replica_snapshot(&config, &next).await.is_err());
    assert!(target.owner.acls.get_acl(&previous).await.unwrap().is_none());
    target.install_replica_snapshot(&config, &next).await.unwrap();
    let disk = ProviderRegistry::local(&config).unwrap();
    assert!(next == disk.capture_replica_snapshot(&config).await.unwrap());
    stop_actor(actor).await;
}

#[tokio::test]
async fn replica_snapshot_cancelled_write_requires_reconciliation_before_publication() {
    let temp = tempfile::tempdir().unwrap();
    let (config, registry, actor, fs) = fault_registry(temp.path());
    let initial = registry.capture_durable_replica_snapshot(&config).await.unwrap();
    {
        // Poll only through admission on this current-thread runtime. Dropping
        // the waiting provider future leaves the actor free to finish the write.
        let mut write = Box::pin(registry.owner.users.create_user(user("alice", "example")));
        tokio::select! {
            biased;
            _ = &mut write => panic!("write unexpectedly completed before the actor ran"),
            _ = std::future::ready(()) => {}
        }
        assert_eq!(actor.snapshot().pending_operations, 1);
    }
    assert!(registry.capture_durable_replica_snapshot(&config).await.is_err());
    tokio::time::timeout(Duration::from_secs(5), async {
        while actor.snapshot().pending_operations != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let attempts = fs.attempts.load(AtomicOrdering::Relaxed);
    assert!(initial == registry.capture_durable_replica_snapshot(&config).await.unwrap());
    assert!(fs.attempts.load(AtomicOrdering::Relaxed) > attempts);
    let disk = ProviderRegistry::local(&config).unwrap();
    assert!(initial == disk.capture_replica_snapshot(&config).await.unwrap());
    stop_actor(actor).await;
}
