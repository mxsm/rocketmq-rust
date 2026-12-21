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
use std::num::NonZeroUsize;
use std::path::Path;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use rocketmq_error::CanonicalCondition;
use rocketmq_runtime::BlockingExecutor;
use rocketmq_runtime::BlockingKind;
use rocketmq_runtime::BlockingLane;
use rocketmq_runtime::BlockingLanePolicies;
use rocketmq_runtime::BlockingPoolPolicy;
use rocketmq_runtime::MissedTickPolicy;
use rocketmq_runtime::OperationContext;
use rocketmq_runtime::RuntimeComponent;
use rocketmq_runtime::RuntimeConfig;
use rocketmq_runtime::RuntimeContext;
use rocketmq_runtime::RuntimeDiagnosticsViewV1;
use rocketmq_runtime::RuntimeErrorKind;
use rocketmq_runtime::RuntimeOperation;
use rocketmq_runtime::RuntimeOwner;
use rocketmq_runtime::ScheduledExecutionPolicy;
use rocketmq_runtime::ScheduledTaskConfig;
use rocketmq_runtime::ScheduledTaskControl;
use rocketmq_runtime::ScheduledTaskRegistrationStatus;
use rocketmq_runtime::ShutdownDeadline;
use rocketmq_runtime::ShutdownReport;
use rocketmq_runtime::TaskGroupLifecycleState;
use rocketmq_runtime::TaskKind;
use tokio::sync::oneshot;
use tokio::sync::Barrier;
use tokio::sync::Notify;

struct DropCounter(Arc<AtomicUsize>);

#[test]
fn canonical_runtime_diagnostics_compile_from_the_crate_root() {
    fn accepts_view(_: RuntimeDiagnosticsViewV1) {}

    let _accepts_view = accepts_view as fn(RuntimeDiagnosticsViewV1);
    let _component = RuntimeComponent::Broker;
}

impl Drop for DropCounter {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::Release);
    }
}

fn entrypoint_source(entrypoint: &str) -> String {
    let workspace_root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("runtime crate should be inside the workspace");
    fs::read_to_string(workspace_root.join(entrypoint))
        .unwrap_or_else(|error| panic!("failed to read {entrypoint}: {error}"))
}

// Follow only the receiver chain. A plan in an argument or a separate statement
// does not make an unrelated builder the runtime owner.
fn builds_runtime_owner(mut expr: &syn::Expr) -> bool {
    let mut saw_build = false;
    loop {
        match expr {
            syn::Expr::Try(attempt) => expr = &attempt.expr,
            syn::Expr::Paren(paren) => expr = &paren.expr,
            syn::Expr::MethodCall(method) => {
                saw_build |= method.method == "build" && method.args.is_empty();
                expr = &method.receiver;
            }
            syn::Expr::Call(call) if saw_build => {
                let syn::Expr::Path(callee) = call.func.as_ref() else {
                    return false;
                };
                let mut path = callee.path.segments.iter().rev();
                return path.next().is_some_and(|segment| segment.ident == "plan")
                    && path.next().is_some_and(|segment| segment.ident == "RuntimeOwner");
            }
            _ => return false,
        }
    }
}

fn is_test_only(attrs: &[syn::Attribute]) -> bool {
    attrs.iter().any(|attr| {
        attr.path().is_ident("cfg") && attr.parse_args::<syn::Path>().is_ok_and(|path| path.is_ident("test"))
    })
}

fn entrypoint_builds_runtime(source: &str, function: &str) -> bool {
    let file = syn::parse_file(source).expect("entrypoint must parse as Rust");
    file.items.iter().any(|item| {
        let syn::Item::Fn(item) = item else {
            return false;
        };
        item.sig.ident == function
            && !is_test_only(&item.attrs)
            && item.block.stmts.iter().any(|stmt| {
                let syn::Stmt::Local(local) = stmt else {
                    return false;
                };
                !is_test_only(&local.attrs) && local.init.as_ref().is_some_and(|init| builds_runtime_owner(&init.expr))
            })
    })
}

fn read_owned_entrypoint(entrypoint: &str, function: &str) -> String {
    let source = entrypoint_source(entrypoint);
    assert!(
        entrypoint_builds_runtime(&source, function),
        "{entrypoint} must build a RuntimeOwner in {function}"
    );
    source
}

#[test]
fn ownership_check_accepts_computed_configuration() {
    let source = r#"
        fn try_main() {
            let runtime = rocketmq_runtime::RuntimeOwner::plan(
                broker_runtime_config(startup.config.sections().resources()),
            ).context("invalid configuration")?.build()?;
        }
    "#;
    assert!(entrypoint_builds_runtime(source, "try_main"));
}

#[test]
fn ownership_check_requires_a_build_in_the_entrypoint() {
    let source = r#"
        fn try_main() {
            // let owner = RuntimeOwner::plan(config)?.build()?;
            #[cfg(test)]
            let test_owner = RuntimeOwner::plan(config)?.build()?;
            let plan = RuntimeOwner::plan(config)?;
            let other = Builder::new(RuntimeOwner::plan(config)?).build()?;
        }
        #[cfg(test)]
        mod tests {
            fn try_main() {
                let owner = RuntimeOwner::plan(config)?.build()?;
            }
        }
    "#;
    assert!(!entrypoint_builds_runtime(source, "try_main"));
}

#[test]
fn owned_runtime_entrypoints_use_runtime_owner() {
    let runtime_owner_entrypoints = [
        (
            "rocketmq-broker/src/bin/broker_bootstrap_server.rs",
            "try_main",
            "broker runtime shutdown report is unhealthy",
        ),
        (
            "rocketmq-namesrv/src/bin/namesrv_bootstrap_server.rs",
            "try_main",
            "namesrv runtime shutdown report is unhealthy",
        ),
        (
            "rocketmq-proxy/src/bin/rocketmq_proxy_rust.rs",
            "try_main",
            "proxy runtime shutdown report is unhealthy",
        ),
        (
            "rocketmq-controller/src/bin/controller_bootstrap.rs",
            "try_main",
            "controller runtime shutdown report is unhealthy",
        ),
        (
            "rocketmq-tools/rocketmq-admin/rocketmq-admin-tui/src/main.rs",
            "main",
            "rocketmq-admin-tui runtime shutdown report is unhealthy",
        ),
        (
            "rocketmq-tools/rocketmq-admin/rocketmq-admin-cli/src/rocketmq_cli/process.rs",
            "with_owner",
            "rocketmq-admin-cli runtime shutdown report is unhealthy",
        ),
    ];

    for (entrypoint, function, shutdown_warning) in runtime_owner_entrypoints {
        let source = read_owned_entrypoint(entrypoint, function);
        assert!(
            source.contains(shutdown_warning),
            "{entrypoint} must keep the runtime shutdown health warning"
        );
    }

    // Both CLI binaries delegate to the shared entry point, where the dispatcher
    // can run synchronous commands without creating a runtime.
    let admin_cli = "rocketmq-tools/rocketmq-admin/rocketmq-admin-cli/src/entry.rs";
    let source = entrypoint_source(admin_cli);
    assert!(
        source.contains("cli.run(admin_cli_runtime_config())"),
        "{admin_cli} must pass its runtime configuration to the CLI dispatcher"
    );
}

#[test]
fn broker_entrypoint_uses_runtime_owner_and_service_context() {
    let entrypoint = "rocketmq-broker/src/bin/broker_bootstrap_server.rs";
    let source = read_owned_entrypoint(entrypoint, "try_main");

    assert!(
        !source.contains("ENTRYPOINT_MAX_BLOCKING_THREADS"),
        "{entrypoint} must derive the blocking-thread budget from RuntimeConfig"
    );
    assert!(
        source.contains("Builder::new(service_context, telemetry_guard)"),
        "{entrypoint} must inject a ServiceContext into the broker bootstrap"
    );
    assert!(
        source.contains("broker runtime shutdown report is unhealthy"),
        "{entrypoint} must keep the broker-specific runtime shutdown health warning"
    );
}

#[test]
fn namesrv_entrypoint_uses_runtime_owner_and_service_context() {
    let entrypoint = "rocketmq-namesrv/src/bin/namesrv_bootstrap_server.rs";
    let source = read_owned_entrypoint(entrypoint, "try_main");

    assert!(
        !source.contains("ENTRYPOINT_MAX_BLOCKING_THREADS"),
        "{entrypoint} must derive the blocking-thread budget from RuntimeConfig"
    );
    assert!(
        source.contains("Builder::new(service_context.clone(), telemetry_guard.handle())"),
        "{entrypoint} must inject a ServiceContext into the namesrv bootstrap"
    );
    assert!(
        source.contains("namesrv runtime shutdown report is unhealthy"),
        "{entrypoint} must keep the namesrv-specific runtime shutdown health warning"
    );
}

#[test]
fn namesrv_runtime_config_uses_namesrv_thread_name() {
    let config = RuntimeConfig::namesrv_default();

    assert_eq!(config.thread_name, "rocketmq-namesrv");
    assert!(config.worker_threads > 0);
    assert!(config.max_blocking_threads > 0);
    assert!(config.enable_io);
    assert!(config.enable_time);
}

#[test]
fn server_runtime_config_supports_optional_thread_stack_size() {
    let mut config = RuntimeConfig::server_default("rocketmq-admin-cli");
    assert_eq!(config.thread_stack_size, None);

    config.thread_stack_size = Some(16 * 1024 * 1024);
    RuntimeOwner::plan(config)
        .expect("test runtime config is valid")
        .build()
        .expect("runtime owner should accept a positive thread stack size")
        .shutdown_runtime_blocking()
        .expect("runtime owner should shutdown outside Tokio runtime");

    let mut invalid = RuntimeConfig::server_default("invalid-stack-runtime");
    invalid.thread_stack_size = Some(0);
    let Err(error) = RuntimeOwner::plan(invalid) else {
        panic!("zero stack size must be rejected");
    };
    assert!(matches!(
        error,
        rocketmq_runtime::RuntimeContractViolation::InvalidConfiguration { .. }
    ));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn diagnostics_snapshot_reports_runtime_state() {
    let context = RuntimeContext::from_current("diagnostics-root");
    let service = context.service_context("diagnostics-service");
    let scheduled = service.scheduled_tasks("diagnostics-scheduled");

    assert_eq!(scheduled.group().name(), "diagnostics-scheduled");

    let service_token = service.task_group().cancellation_token();
    service
        .spawn_service("diagnostics-service-task", async move {
            service_token.cancelled().await;
        })
        .expect("diagnostics service task should spawn");
    context
        .blocking(BlockingLane::StorageIo)
        .spawn_io("diagnostics-blocking-io", || 42)
        .await
        .expect("diagnostics blocking task should complete");

    tokio::time::sleep(Duration::from_millis(10)).await;

    let context_snapshot = context.diagnostics_snapshot();
    let service_snapshot = service.diagnostics_snapshot();

    assert!(!context_snapshot.runtime_id.is_empty(), "{context_snapshot:?}");
    assert_eq!(context_snapshot.runtime_id, service_snapshot.runtime_id);
    assert_eq!(context_snapshot.root_name, "diagnostics-root");
    assert_eq!(service_snapshot.root_name, "diagnostics-service");
    assert_eq!(context_snapshot.group_id, context.root_group().id());
    assert_eq!(context_snapshot.parent_group_id, None);
    assert_eq!(context_snapshot.lifecycle_state, TaskGroupLifecycleState::Open);
    assert_eq!(context_snapshot.task_count, 0);
    assert_eq!(context_snapshot.child_count, 1, "{context_snapshot:?}");
    assert_eq!(service_snapshot.group_id, service.task_group().id());
    assert_eq!(service_snapshot.parent_group_id, Some(context.root_group().id()));
    assert_eq!(service_snapshot.lifecycle_state, TaskGroupLifecycleState::Open);
    assert_eq!(service_snapshot.task_count, 1);
    assert_eq!(service_snapshot.child_count, 1);
    assert_eq!(context_snapshot.blocking_lanes.len(), 4);
    assert!(
        context_snapshot
            .blocking_lanes
            .iter()
            .any(|snapshot| snapshot.name.ends_with("consume-listener")),
        "the consume listener lane is reported with the managed lanes"
    );
    let storage_lane = context_snapshot
        .blocking_lanes
        .iter()
        .find(|snapshot| snapshot.name.ends_with("storage-io"))
        .expect("storage I/O lane should be present");
    assert_eq!(storage_lane.blocking_still_running, 0);
    assert!(storage_lane.tasks.is_empty(), "{context_snapshot:?}");

    let report = context.shutdown_tasks(Duration::from_secs(1)).await;
    assert!(report.is_healthy(), "{}", report.to_json());
}

#[tokio::test]
async fn service_context_component_preserves_parent_runtime_and_blocking_executor() {
    let context = RuntimeContext::from_current("service-context-parent-test");
    let parent = context.service_context("parent-service");
    let child = parent.component("child-service");

    assert_eq!(child.name(), "child-service");
    assert_eq!(child.task_group().parent_id(), Some(parent.task_group().id()));
    assert_eq!(child.storage_io().snapshot().name, parent.storage_io().snapshot().name);
    assert_eq!(
        child.diagnostics_snapshot().runtime_id,
        parent.diagnostics_snapshot().runtime_id
    );

    let report = context.shutdown_tasks(Duration::from_secs(1)).await;
    assert!(report.is_healthy(), "{}", report.to_json());
}

#[tokio::test]
async fn task_capability_spawns_only_parent_owned_work() {
    let context = RuntimeContext::from_current("task-capability-test");
    let service = context.service_context("task-capability-service");
    let spawner = service.task_spawner();
    let owner_cancellation = spawner.cancellation_token();
    let (completed_tx, completed_rx) = oneshot::channel();

    spawner
        .spawn_service("owned-task", async move {
            let _ = completed_tx.send(());
        })
        .expect("task capability should spawn while its owner is open");
    completed_rx.await.expect("owned task should complete");

    let report = context.shutdown_tasks(Duration::from_secs(1)).await;
    assert!(report.is_healthy(), "{}", report.to_json());
    assert!(owner_cancellation.is_cancelled());
    let error = spawner.spawn_service("late-task", async {}).unwrap_err();
    assert_eq!(error.kind(), RuntimeErrorKind::Closed);
}

#[tokio::test]
async fn cancellable_service_apis_exit_on_owner_cancellation_without_abort() {
    let context = RuntimeContext::from_current("cancellable-service-api-test");
    let service = context.service_context("cancellable-service");
    let group = service.task_group().clone();
    let spawner = service.task_spawner();
    let started = Arc::new(Barrier::new(4));

    let group_started = Arc::clone(&started);
    group
        .spawn_cancellable_service("task-group-service", async move {
            group_started.wait().await;
            std::future::pending::<()>().await;
        })
        .expect("task-group cancellable service should spawn");

    let context_started = Arc::clone(&started);
    service
        .spawn_cancellable_service("service-context-service", async move {
            context_started.wait().await;
            std::future::pending::<()>().await;
        })
        .expect("service-context cancellable service should spawn");

    let spawner_started = Arc::clone(&started);
    spawner
        .spawn_cancellable_service("task-spawner-service", async move {
            spawner_started.wait().await;
            std::future::pending::<()>().await;
        })
        .expect("task-spawner cancellable service should spawn");

    started.wait().await;

    let report = group.shutdown(Duration::from_secs(1)).await;
    assert!(report.is_healthy(), "{}", report.to_json());
    assert_eq!(report.cancelled, 3, "{}", report.to_json());
    assert_eq!(report.aborted, 0, "{}", report.to_json());
    assert_eq!(report.timed_out, 0, "{}", report.to_json());
    assert_eq!(group.task_count(), 0);

    let root_report = context.shutdown_tasks(Duration::from_secs(1)).await;
    assert!(root_report.is_healthy(), "{}", root_report.to_json());
}

#[test]
fn task_capability_source_does_not_expose_raw_runtime_or_detached_spawn() {
    let source = include_str!("../src/task_spawner.rs");

    assert!(!source.contains("RuntimeHandle"));
    assert!(!source.contains("spawn_detached"));
    assert!(!source.contains("tokio::runtime::Handle"));
}

#[tokio::test]
async fn parent_context_shutdown_cancels_and_joins_descendant_tasks() {
    let context = RuntimeContext::from_current("service-context-cancellation-test");
    let parent = context.service_context("parent");
    let child = parent.component("child");
    let descendant = child.component("descendant");
    let dropped = Arc::new(AtomicUsize::new(0));
    let started = Arc::new(Notify::new());
    let started_task = Arc::clone(&started);
    let drop_counter = DropCounter(Arc::clone(&dropped));
    let cancellation = descendant.task_group().cancellation_token();

    descendant
        .spawn_service("cooperative-descendant", async move {
            let _drop_counter = drop_counter;
            started_task.notify_one();
            cancellation.cancelled().await;
        })
        .expect("descendant task should spawn");
    started.notified().await;

    let report = parent.task_group().shutdown(Duration::from_secs(1)).await;

    assert!(report.is_healthy(), "{}", report.to_json());
    assert_eq!(dropped.load(Ordering::Acquire), 1);
    assert_eq!(
        child.task_group().lifecycle_state(),
        TaskGroupLifecycleState::ShutdownCompleted
    );
    assert_eq!(
        descendant.task_group().lifecycle_state(),
        TaskGroupLifecycleState::ShutdownCompleted
    );
    assert!(descendant.spawn_service("late-descendant", async {}).is_err());
}

#[tokio::test]
async fn task_group_shutdown_waits_for_completed_tasks() {
    let context = RuntimeContext::from_current("task-group-complete-test");
    let group = context.service_context("service").task_group().clone();
    let notify = Arc::new(Notify::new());
    let notify_task = notify.clone();

    group
        .spawn_service("complete-task", async move {
            notify_task.notify_one();
        })
        .unwrap();

    notify.notified().await;
    tokio::time::sleep(Duration::from_millis(10)).await;

    let report = group.shutdown(Duration::from_secs(1)).await;
    assert!(report.is_healthy(), "{}", report.to_json());
    assert_eq!(report.completed, 1);
}

#[tokio::test]
async fn draining_operation_survives_owner_cancellation_until_release() {
    let context = RuntimeContext::from_current("draining-operation-test");
    let service = context.service_context("draining-operation-service");
    let group = service.task_group().clone();
    let operation = OperationContext::without_deadline(TaskKind::Worker);
    let started = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let (completed_tx, completed_rx) = oneshot::channel();
    let task_started = Arc::clone(&started);
    let task_release = Arc::clone(&release);

    group
        .spawn_draining_operation(&operation, "accepted-work", async move {
            task_started.notify_one();
            task_release.notified().await;
            let _ = completed_tx.send(());
        })
        .expect("accepted operation should spawn");
    started.notified().await;

    group.cancel();
    tokio::task::yield_now().await;
    assert_eq!(operation.active_task_count(), 1);

    release.notify_one();
    assert!(
        operation.wait(&group, Duration::from_secs(1)).await.unwrap(),
        "accepted work should drain before the shutdown deadline"
    );
    completed_rx.await.expect("draining operation should complete");

    let report = context.shutdown_tasks(Duration::from_secs(1)).await;
    assert!(report.is_healthy(), "{}", report.to_json());
}

#[tokio::test]
async fn child_cancel_does_not_cancel_parent_or_sibling() {
    let context = RuntimeContext::from_current("task-group-child-cancel-test");
    let parent = context.service_context("service").task_group().clone();
    let child = parent.try_child("child").expect("child task group");
    let sibling = parent.try_child("sibling").expect("sibling task group");

    child.cancel();

    assert!(child.cancellation_token().is_cancelled());
    assert!(!parent.cancellation_token().is_cancelled());
    assert!(!sibling.cancellation_token().is_cancelled());

    let report = parent.shutdown(Duration::from_secs(1)).await;
    assert!(report.is_healthy(), "{}", report.to_json());
}

#[tokio::test]
async fn parent_cancel_propagates_to_children() {
    let context = RuntimeContext::from_current("task-group-parent-cancel-test");
    let parent = context.service_context("service").task_group().clone();
    let child = parent.try_child("child").expect("child task group");
    let sibling = parent.try_child("sibling").expect("sibling task group");

    parent.cancel();

    assert!(parent.cancellation_token().is_cancelled());
    assert!(child.cancellation_token().is_cancelled());
    assert!(sibling.cancellation_token().is_cancelled());

    let report = parent.shutdown(Duration::from_secs(1)).await;
    assert!(report.is_healthy(), "{}", report.to_json());
}

#[tokio::test]
async fn last_child_drop_unregisters_component() {
    let context = RuntimeContext::from_current("task-group-child-drop-test");
    let parent = context.service_context("service").task_group().clone();
    let child = parent.try_child("child").expect("child task group");
    let child_clone = child.clone();

    assert_eq!(parent.component_count(), 1);
    drop(child);
    assert_eq!(parent.component_count(), 1);
    drop(child_clone);
    assert_eq!(parent.component_count(), 0);

    let report = parent.shutdown(Duration::from_secs(1)).await;
    assert!(report.is_healthy(), "{}", report.to_json());
}

#[tokio::test]
async fn child_creation_fails_after_parent_closing() {
    let context = RuntimeContext::from_current("task-group-child-closing-test");
    let service = context.service_context("service");
    let parent = service.task_group().clone();
    let report = parent.shutdown(Duration::from_secs(1)).await;
    assert!(report.is_healthy(), "{}", report.to_json());

    assert_eq!(
        parent
            .try_child("late-child")
            .expect_err("closed task group must reject children")
            .condition(),
        CanonicalCondition::Unavailable
    );
    assert_eq!(
        service
            .try_component("late-component")
            .expect_err("closed service context must reject components")
            .condition(),
        CanonicalCondition::Unavailable
    );
}

#[tokio::test]
async fn task_group_shutdown_reports_panics() {
    let context = RuntimeContext::from_current("task-group-panic-test");
    let group = context.service_context("service").task_group().clone();

    group
        .spawn("panic-task", TaskKind::Worker, async move {
            panic!("expected panic for runtime task accounting");
        })
        .unwrap();

    tokio::time::sleep(Duration::from_millis(20)).await;

    let report = group.shutdown(Duration::from_secs(1)).await;
    assert_eq!(report.panicked, 1);
    assert!(!report.is_healthy());
}

#[tokio::test]
async fn task_group_enters_poisoned_state_after_task_panic_and_rejects_new_work() {
    let context = RuntimeContext::from_current("task-group-poisoned-test");
    let service = context.service_context("service");
    let group = service.task_group();
    let spawner = service.task_spawner();

    group
        .spawn("panic-task", TaskKind::Worker, async move {
            panic!("expected panic for poisoned task group accounting");
        })
        .unwrap();

    tokio::time::timeout(Duration::from_secs(1), async {
        loop {
            if group.lifecycle_state() == TaskGroupLifecycleState::Poisoned {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("task group should enter poisoned state after task panic");
    assert_eq!(group.event_counts().poisoned_groups, 1);

    let error = spawner.spawn_service("late-service", async {}).unwrap_err();
    assert_eq!(error.kind(), RuntimeErrorKind::Poisoned);
    let error = group
        .spawn_service("late-task-after-panic", async {})
        .expect_err("poisoned task group should reject new tasks");
    assert_eq!(error.condition(), CanonicalCondition::Unavailable);
    assert_eq!(error.kind(), RuntimeErrorKind::Poisoned);
    assert_eq!(
        group.try_child("late-child").unwrap_err().kind(),
        RuntimeErrorKind::Poisoned
    );
    let report = group.shutdown(Duration::from_secs(1)).await;
    assert_eq!(report.panicked, 1, "{}", report.to_json());
    assert_eq!(group.lifecycle_state(), TaskGroupLifecycleState::ShutdownCompleted);
}

#[tokio::test]
async fn rejected_submissions_report_why_they_were_rejected() {
    let context = RuntimeContext::from_current("rejection-kinds");
    let group = context.service_context("service").task_group().clone();

    let operation = OperationContext::without_deadline(TaskKind::Worker);
    operation.close_admission();
    let error = group
        .spawn_operation(&operation, "late-operation-task", async {})
        .unwrap_err();
    assert_eq!(error.kind(), RuntimeErrorKind::Closed);
    assert_eq!(error.operation(), RuntimeOperation::SpawnOperation);

    assert!(group.shutdown(Duration::from_secs(1)).await.is_healthy());
    let error = group.spawn_service("late-task", async {}).unwrap_err();
    assert_eq!(error.kind(), RuntimeErrorKind::Closed);
    assert_eq!(error.operation(), RuntimeOperation::SpawnTaskGroupTask);
    let error = group.try_child("late-child").unwrap_err();
    assert_eq!(error.kind(), RuntimeErrorKind::Closed);
    assert_eq!(error.operation(), RuntimeOperation::CreateTaskGroupChild);
    // Closed and poisoned owners share the unavailable condition; only the
    // kind tells them apart.
    assert_eq!(error.condition(), CanonicalCondition::Unavailable);
}

#[tokio::test]
async fn task_group_spawn_service_with_handle_remains_tracked() {
    let context = RuntimeContext::from_current("task-group-handle-test");
    let group = context.service_context("service").task_group().clone();

    let (_task_id, handle) = group.spawn_service_with_handle("handled-task", async move {}).unwrap();

    handle.await.expect("tracked task should join");

    let report = group.shutdown(Duration::from_secs(1)).await;
    assert!(report.is_healthy(), "{}", report.to_json());
    assert_eq!(report.completed, 1);
}

#[tokio::test]
async fn task_group_wait_task_observes_completion_without_shutdown() {
    let context = RuntimeContext::from_current("task-group-wait-task-test");
    let group = context.service_context("service").task_group().clone();
    let release = Arc::new(Notify::new());
    let release_task = release.clone();

    let task_id = group
        .spawn_service("waited-task", async move {
            release_task.notified().await;
        })
        .unwrap();

    assert!(!group.wait_task(task_id, Duration::from_millis(1)).await);
    assert_eq!(group.task_count(), 1);
    release.notify_one();
    assert!(group.wait_task(task_id, Duration::from_secs(1)).await);

    let report = group.shutdown(Duration::from_secs(1)).await;
    assert!(report.is_healthy(), "{}", report.to_json());
    assert_eq!(report.completed, 1);
}

#[tokio::test]
async fn task_group_abort_task_removes_metadata_and_reports_abort() {
    let context = RuntimeContext::from_current("task-group-abort-task-test");
    let group = context.service_context("service").task_group().clone();
    let started = Arc::new(Notify::new());
    let started_task = started.clone();
    let dropped = Arc::new(AtomicUsize::new(0));
    let dropped_task = dropped.clone();

    let task_id = group
        .spawn_service("abortable-task", async move {
            let _drop_counter = DropCounter(dropped_task);
            started_task.notify_one();
            std::future::pending::<()>().await;
        })
        .unwrap();

    started.notified().await;
    assert_eq!(group.task_count(), 1);

    assert!(group.abort_task_and_wait(task_id, Duration::from_secs(1)).await);
    assert_eq!(group.task_count(), 0);
    assert_eq!(
        dropped.load(Ordering::Acquire),
        1,
        "abort_task_and_wait should wait until the task future is dropped"
    );

    let report = group.shutdown(Duration::from_secs(1)).await;
    assert!(report.is_healthy(), "{}", report.to_json());
    assert_eq!(report.aborted, 1);
    assert_eq!(report.completed, 0);
    assert_eq!(report.leaked, 0);
}

#[tokio::test]
async fn task_group_shutdown_aborts_after_timeout_without_leak() {
    let context = RuntimeContext::from_current("task-group-abort-test");
    let group = context.service_context("service").task_group().clone();

    group
        .spawn_service("pending-task", async move {
            std::future::pending::<()>().await;
        })
        .unwrap();

    let report = group.shutdown(Duration::from_millis(20)).await;
    assert_eq!(report.aborted, 1, "{}", report.to_json());
    assert_eq!(report.leaked, 0, "{}", report.to_json());
    assert_eq!(report.timed_out, 1, "{}", report.to_json());
}

#[tokio::test]
async fn task_group_shutdown_now_aborts_without_async_wait() {
    let context = RuntimeContext::from_current("task-group-shutdown-now-test");
    let group = context.service_context("service").task_group().clone();

    let (task_id, handle) = group
        .spawn_service_with_handle("pending-task", async move {
            std::future::pending::<()>().await;
        })
        .unwrap();

    let report = group.shutdown_now();
    assert_eq!(report.aborted, 0, "{}", report.to_json());
    assert_eq!(report.leaked, 1, "{}", report.to_json());
    assert!(group.contains_task(task_id));
    assert_eq!(
        group.lifecycle_state(),
        rocketmq_runtime::TaskGroupLifecycleState::ShutdownCompleted
    );
    assert!(group.spawn_service("late-task", async {}).is_err());

    assert!(handle.await.unwrap_err().is_cancelled());
    assert!(!group.contains_task(task_id));
    let second_report = group.shutdown(Duration::from_secs(1)).await;
    assert_eq!(second_report.aborted, 0, "{}", second_report.to_json());
    assert_eq!(second_report.leaked, 1, "{}", second_report.to_json());
}

#[tokio::test]
async fn task_group_shutdown_starts_components_concurrently() {
    let context = RuntimeContext::from_current("task-group-child-shutdown-test");
    let service = context.service_context("service");
    let group = service.task_group().clone();
    let first_child = service.component("first-child").task_group().clone();
    let second_child = service.component("second-child").task_group().clone();
    let second_child_observer = second_child.clone();

    first_child
        .spawn_service("wait-for-sibling-shutdown", async move {
            loop {
                match second_child_observer.lifecycle_state() {
                    rocketmq_runtime::TaskGroupLifecycleState::Closing
                    | rocketmq_runtime::TaskGroupLifecycleState::Closed
                    | rocketmq_runtime::TaskGroupLifecycleState::ShutdownCompleted
                    | rocketmq_runtime::TaskGroupLifecycleState::Poisoned => break,
                    rocketmq_runtime::TaskGroupLifecycleState::Open => tokio::task::yield_now().await,
                }
            }
        })
        .unwrap();

    let report = group.shutdown(Duration::from_millis(500)).await;

    assert!(report.is_healthy(), "{}", report.to_json());
    assert_eq!(report.children.len(), 2, "{}", report.to_json());
    assert_eq!(report.timed_out, 0, "{}", report.to_json());
    assert!(
        report.children.iter().all(|child| child.timed_out == 0),
        "{}",
        report.to_json()
    );
}

#[tokio::test]
async fn shared_shutdown_deadline_bounds_sequential_group_shutdown() {
    let context = RuntimeContext::from_current("shared-shutdown-deadline");
    let first = context.service_context("first-hung-group").task_group().clone();
    let second = context.service_context("second-hung-group").task_group().clone();
    first
        .spawn_service("first-hung-task", std::future::pending())
        .expect("first task should spawn");
    second
        .spawn_service("second-hung-task", std::future::pending())
        .expect("second task should spawn");
    let deadline = ShutdownDeadline::after(Duration::from_millis(50));
    let started = std::time::Instant::now();

    let first_report = first.shutdown_until(deadline).await;
    let second_report = second.shutdown_until(deadline).await;

    assert!(
        first_report.timed_out > 0 || first_report.aborted > 0,
        "{}",
        first_report.to_json()
    );
    assert!(
        second_report.timed_out > 0 || second_report.aborted > 0,
        "{}",
        second_report.to_json()
    );
    assert!(started.elapsed() < Duration::from_millis(200));
}

#[tokio::test]
async fn task_group_exposes_the_earliest_installed_shutdown_deadline() {
    let context = RuntimeContext::from_current("installed-shutdown-deadline");
    let group = context.service_context("service").task_group().clone();
    let later = ShutdownDeadline::after(Duration::from_secs(5));
    let earlier = ShutdownDeadline::after(Duration::from_secs(1));

    drop(group.shutdown_until(later));
    assert_eq!(group.shutdown_deadline(), Some(later));
    drop(group.shutdown_until(earlier));
    assert_eq!(group.shutdown_deadline(), Some(earlier));
    drop(group.shutdown_until(later));
    assert_eq!(group.shutdown_deadline(), Some(earlier));

    let report = group.shutdown_now();
    assert!(report.is_healthy(), "{}", report.to_json());
}

#[tokio::test]
async fn service_context_rejects_component_work_after_shutdown() {
    let context = RuntimeContext::from_current("task-group-late-child-test");
    let service = context.service_context("service");
    let group = service.task_group().clone();

    let report = group.shutdown(Duration::from_secs(1)).await;
    assert!(report.is_healthy(), "{}", report.to_json());
    assert_eq!(
        group.lifecycle_state(),
        rocketmq_runtime::TaskGroupLifecycleState::ShutdownCompleted
    );

    let late_child = service.component("late-component");
    assert_eq!(
        late_child.task_group().lifecycle_state(),
        rocketmq_runtime::TaskGroupLifecycleState::ShutdownCompleted
    );
    assert!(late_child.spawn_service("late-task", async {}).is_err());
    assert_eq!(group.event_counts().closed_component_requests, 1);
    let _second_late_child = service.component("late-component");
    assert_eq!(group.event_counts().closed_component_requests, 2);
}

#[tokio::test]
async fn a_component_requested_while_closing_is_noted_in_the_shutdown_report() {
    let context = RuntimeContext::from_current("task-group-closing-child-test");
    let service = context.service_context("service");
    let group = service.task_group().clone();
    let token = group.cancellation_token();
    let late = service.clone();
    group
        .spawn_service("requests-component-on-cancel", async move {
            token.cancelled().await;
            let child = late.component("during-shutdown");
            assert!(child.spawn_service("rejected", async {}).is_err());
        })
        .unwrap();

    let report = group.shutdown(Duration::from_secs(1)).await;
    assert!(
        report.annotations.iter().any(
            |annotation| annotation.message == "1 component requests after admission closed received closed groups"
        ),
        "{}",
        report.to_json()
    );
    assert_eq!(group.event_counts().closed_component_requests, 1);
    assert_eq!(context.diagnostics_snapshot().events.closed_component_requests, 1);
}

#[tokio::test]
async fn component_groups_with_same_name_keep_distinct_identity() {
    let context = RuntimeContext::from_current("task-group-duplicate-child-name-test");
    let service = context.service_context("service");
    let group = service.task_group().clone();
    let first_child = service.component("duplicate-worker").task_group().clone();
    let second_child = service.component("duplicate-worker").task_group().clone();

    assert_ne!(first_child.id(), second_child.id());
    assert_eq!(first_child.parent_id(), Some(group.id()));
    assert_eq!(second_child.parent_id(), Some(group.id()));
    assert_eq!(first_child.name(), second_child.name());

    first_child.spawn_service("first-task", async {}).unwrap();
    second_child.spawn_service("second-task", async {}).unwrap();

    tokio::time::sleep(Duration::from_millis(10)).await;
    let report = group.shutdown(Duration::from_secs(1)).await;

    assert!(report.is_healthy(), "{}", report.to_json());
    assert_eq!(report.children.len(), 2, "{}", report.to_json());
    assert!(report.children.iter().all(|child| child.name == "duplicate-worker"));
    assert_eq!(
        report.children.iter().map(|child| child.completed).sum::<usize>(),
        2,
        "{}",
        report.to_json()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn task_group_concurrent_spawn_shutdown_leaves_no_metadata() {
    const PRODUCERS: usize = 8;
    const TASKS: usize = 10_000;

    let context = RuntimeContext::from_current("task-group-concurrent-spawn-shutdown-test");
    let group = context.service_context("service").task_group().clone();
    let start = Arc::new(Barrier::new(PRODUCERS + 1));
    let first_spawned = Arc::new(Notify::new());
    let accepted = Arc::new(AtomicUsize::new(0));
    let rejected = Arc::new(AtomicUsize::new(0));
    let mut producers = Vec::with_capacity(PRODUCERS);

    for producer_id in 0..PRODUCERS {
        let group = group.clone();
        let start = start.clone();
        let first_spawned = first_spawned.clone();
        let accepted = accepted.clone();
        let rejected = rejected.clone();
        producers.push(tokio::spawn(async move {
            start.wait().await;
            let start_index = producer_id * (TASKS / PRODUCERS);
            let end_index = if producer_id + 1 == PRODUCERS {
                TASKS
            } else {
                start_index + (TASKS / PRODUCERS)
            };

            for task_index in start_index..end_index {
                match group.spawn_service(format!("short-task-{task_index}"), async {}) {
                    Ok(_task_id) => {
                        if accepted.fetch_add(1, Ordering::SeqCst) == 0 {
                            first_spawned.notify_one();
                        }
                    }
                    Err(error) if error.condition() == CanonicalCondition::Unavailable => {
                        rejected.fetch_add(1, Ordering::SeqCst);
                    }
                    Err(error) => panic!("unexpected task group spawn error: {error}"),
                }

                if task_index.is_multiple_of(64) {
                    tokio::task::yield_now().await;
                }
            }
        }));
    }

    let shutdown_group = group.clone();
    let shutdown_start = start.clone();
    let shutdown_first_spawned = first_spawned.clone();
    let shutdown = tokio::spawn(async move {
        shutdown_start.wait().await;
        shutdown_first_spawned.notified().await;
        shutdown_group.shutdown(Duration::from_secs(5)).await
    });

    for producer in producers {
        producer.await.expect("producer task should not panic");
    }

    let report = shutdown.await.expect("shutdown task should not panic");
    let accepted = accepted.load(Ordering::SeqCst);
    let rejected = rejected.load(Ordering::SeqCst);

    assert!(accepted > 0, "at least one task should be registered before shutdown");
    assert_eq!(accepted + rejected, TASKS);
    assert_eq!(group.lifecycle_state(), TaskGroupLifecycleState::ShutdownCompleted);
    assert_eq!(group.task_count(), 0, "{}", report.to_json());
    assert_eq!(report.leaked, 0, "{}", report.to_json());
    assert!(report.remaining_tasks.is_empty(), "{}", report.to_json());

    let second_report = group.shutdown(Duration::from_secs(1)).await;
    assert!(second_report.remaining_tasks.is_empty(), "{}", second_report.to_json());
    assert_eq!(second_report.leaked, 0, "{}", second_report.to_json());
}

#[tokio::test]
async fn scheduled_no_overlap_skips_while_previous_run_is_active() {
    let context = RuntimeContext::from_current("scheduled-test");
    let service = context.service_context("service");
    let scheduled = service.scheduled_tasks("scheduled");
    let config = ScheduledTaskConfig::fixed_rate_no_overlap("slow-task", Duration::from_millis(10));

    scheduled
        .schedule(config, ScheduledExecutionPolicy::default(), || async {
            tokio::time::sleep(Duration::from_millis(50)).await;
        })
        .unwrap();

    tokio::time::sleep(Duration::from_millis(90)).await;
    let snapshot = scheduled
        .snapshot()
        .into_iter()
        .find(|task| task.name == "slow-task")
        .expect("scheduled task snapshot should exist");

    assert!(snapshot.runs >= 1, "{snapshot:?}");
    assert!(snapshot.skips >= 1, "{snapshot:?}");
    assert_eq!(snapshot.overlaps, 0, "{snapshot:?}");

    let report = scheduled.shutdown(Duration::from_secs(1)).await;
    assert!(report.is_healthy(), "{}", report.to_json());
    assert!(report.leaked == 0, "{}", report.to_json());
    assert!(report.completed + report.cancelled > 0, "{}", report.to_json());
}

#[tokio::test]
async fn scheduled_fixed_rate_allows_overlap_and_reports_overlap_metrics() {
    let context = RuntimeContext::from_current("scheduled-overlap-test");
    let service = context.service_context("service");
    let scheduled = service.scheduled_tasks("scheduled");
    let config = ScheduledTaskConfig::fixed_rate("overlap-task", Duration::from_millis(10));

    // About five runs overlap at this rate. A stalled test thread wakes to
    // several overdue ticks at once, and ticks beyond the free slots are
    // skipped; with this bound a skip needs a stall of about five seconds.
    let policy = ScheduledExecutionPolicy::bounded(NonZeroUsize::new(512).unwrap(), MissedTickPolicy::Skip);
    scheduled
        .schedule(config, policy, || async {
            tokio::time::sleep(Duration::from_millis(50)).await;
        })
        .unwrap();

    tokio::time::sleep(Duration::from_millis(90)).await;
    let snapshot = scheduled
        .snapshot()
        .into_iter()
        .find(|task| task.name == "overlap-task")
        .expect("scheduled task snapshot should exist");

    assert_eq!(snapshot.mode, rocketmq_runtime::ScheduleMode::FixedRateAllowOverlap);
    assert_eq!(snapshot.skips, 0, "{snapshot:?}");
    assert!(snapshot.overlaps >= 1, "{snapshot:?}");
    assert!(snapshot.active_runs >= 1, "{snapshot:?}");
    assert!(snapshot.max_elapsed_ms >= 40, "{snapshot:?}");

    let report = scheduled.shutdown(Duration::from_secs(1)).await;
    assert!(report.is_healthy(), "{}", report.to_json());
}

#[tokio::test]
async fn scheduled_fixed_delay_controlled_stops_when_task_requests_stop() {
    let context = RuntimeContext::from_current("scheduled-controlled-stop-test");
    let service = context.service_context("service");
    let scheduled = service.scheduled_tasks("scheduled");
    let runs = Arc::new(AtomicUsize::new(0));
    let runs_in_task = runs.clone();

    scheduled
        .schedule_controlled(
            ScheduledTaskConfig::fixed_delay("self-stopping-task", Duration::from_millis(5)),
            move || {
                let runs = runs_in_task.clone();
                async move {
                    if runs.fetch_add(1, Ordering::AcqRel) == 0 {
                        ScheduledTaskControl::Continue
                    } else {
                        ScheduledTaskControl::Stop
                    }
                }
            },
        )
        .unwrap();

    for _ in 0..100 {
        if runs.load(Ordering::Acquire) >= 2 && scheduled.group().task_count() == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }

    let snapshot = scheduled
        .snapshot()
        .into_iter()
        .find(|task| task.name == "self-stopping-task")
        .expect("scheduled task snapshot should exist");

    assert_eq!(runs.load(Ordering::Acquire), 2, "{snapshot:?}");
    assert_eq!(snapshot.runs, 2, "{snapshot:?}");
    assert_eq!(snapshot.failures, 0, "{snapshot:?}");
    assert_eq!(scheduled.group().task_count(), 0, "{snapshot:?}");

    let report = scheduled.shutdown(Duration::from_secs(1)).await;
    assert!(report.is_healthy(), "{}", report.to_json());
}

#[tokio::test]
async fn scheduled_spawn_failure_rolls_back_registered_metrics() {
    let context = RuntimeContext::from_current("scheduled-rollback-test");
    let scheduled = context.service_context("scheduled").scheduled_tasks("driver");
    let report = scheduled.shutdown(Duration::from_secs(1)).await;
    assert!(report.is_healthy(), "{}", report.to_json());

    let result = scheduled.schedule(
        ScheduledTaskConfig::fixed_delay("late-task", Duration::from_secs(1)),
        ScheduledExecutionPolicy::default(),
        || async {},
    );

    assert!(result.is_err());
    assert!(
        scheduled.snapshot().into_iter().all(|task| task.name != "late-task"),
        "failed schedule should not leave a metrics snapshot"
    );
}

#[tokio::test]
async fn scheduled_duplicate_is_an_outcome_without_replacing_driver_or_metrics() {
    let context = RuntimeContext::from_current("scheduled-duplicate-test");
    let scheduled = context.service_context("scheduled").scheduled_tasks("duplicate");

    let first = scheduled
        .schedule(
            ScheduledTaskConfig::fixed_delay("stable-task", Duration::from_secs(60)),
            ScheduledExecutionPolicy::default(),
            || async {},
        )
        .expect("first schedule should start");
    assert!(matches!(first, ScheduledTaskRegistrationStatus::Scheduled(_)));
    let before = scheduled.snapshot();

    let duplicate = scheduled
        .schedule(
            ScheduledTaskConfig::fixed_rate_no_overlap("stable-task", Duration::from_millis(1)),
            ScheduledExecutionPolicy::default(),
            || async {},
        )
        .expect("duplicate registration is a normal outcome");
    assert_eq!(duplicate, ScheduledTaskRegistrationStatus::AlreadyPresent);
    assert_eq!(scheduled.snapshot().len(), 1);
    assert_eq!(scheduled.snapshot()[0].mode, before[0].mode);
    assert_eq!(scheduled.group().task_count(), 1);

    let report = scheduled.shutdown(Duration::from_secs(1)).await;
    assert!(report.is_healthy(), "{}", report.to_json());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn blocking_executor_limits_concurrency() {
    let context = RuntimeContext::from_current("blocking-test");
    let policy = BlockingPoolPolicy {
        max_concurrency: 1,
        queue_timeout: Duration::from_secs(1),
        task_timeout: Duration::from_secs(1),
        ..BlockingPoolPolicy::default()
    };
    let executor = BlockingExecutor::new(policy, context.service_context("blocking").task_group().clone()).unwrap();
    let active = Arc::new(AtomicUsize::new(0));
    let max_active = Arc::new(AtomicUsize::new(0));

    let first = run_limited_blocking_task(executor.clone(), active.clone(), max_active.clone());
    let second = run_limited_blocking_task(executor, active, max_active.clone());
    let (first, second) = tokio::join!(first, second);

    first.unwrap();
    second.unwrap();
    assert_eq!(max_active.load(Ordering::Relaxed), 1);
}

#[test]
fn blocking_lanes_share_one_global_budget_and_preserve_waiting_lane_reservations() {
    let lane_policy = BlockingPoolPolicy {
        max_concurrency: 3,
        max_queue_depth: 4,
        queue_timeout: Duration::from_secs(1),
        task_timeout: Duration::from_secs(2),
        ..BlockingPoolPolicy::default()
    };
    let config = RuntimeConfig {
        worker_threads: 2,
        max_blocking_threads: 3,
        blocking_lane_policies: BlockingLanePolicies::uniform(lane_policy),
        ..RuntimeConfig::default()
    };
    let owner = RuntimeOwner::plan(config)
        .expect("runtime config should be valid")
        .build()
        .expect("runtime owner should start");
    let context = owner.root_context().component("global-blocking-budget-test");

    owner.block_on(async {
        let mut storage_tasks = Vec::new();
        let mut storage_releases = Vec::new();
        for task_number in 0..3 {
            let executor = context.storage_io().clone();
            let (started_tx, started_rx) = oneshot::channel();
            let (release_tx, release_rx) = std::sync::mpsc::channel();
            storage_tasks.push(tokio::spawn(async move {
                executor
                    .spawn_io(format!("storage-borrower-{task_number}"), move || {
                        let _ = started_tx.send(());
                        let _ = release_rx.recv();
                    })
                    .await
            }));
            storage_releases.push(release_tx);
            started_rx.await.expect("storage borrower should start");
        }

        let saturated = context.metadata_io().snapshot();
        assert_eq!(saturated.global_capacity, 3, "{saturated:?}");
        assert_eq!(saturated.global_running, 3, "{saturated:?}");
        assert_eq!(context.storage_io().snapshot().lane_borrowed, 2);

        let metadata_started = Arc::new(Notify::new());
        let metadata_started_signal = Arc::clone(&metadata_started);
        let (metadata_release_tx, metadata_release_rx) = std::sync::mpsc::channel();
        let metadata_executor = context.metadata_io().clone();
        let metadata_task = tokio::spawn(async move {
            metadata_executor
                .spawn_io("metadata-reservation-waiter", move || {
                    metadata_started_signal.notify_one();
                    let _ = metadata_release_rx.recv();
                })
                .await
        });

        let extra_storage_started = Arc::new(Notify::new());
        let extra_storage_started_signal = Arc::clone(&extra_storage_started);
        let (extra_storage_release_tx, extra_storage_release_rx) = std::sync::mpsc::channel();
        let storage_executor = context.storage_io().clone();
        let extra_storage_task = tokio::spawn(async move {
            storage_executor
                .spawn_io("extra-storage-borrower", move || {
                    extra_storage_started_signal.notify_one();
                    let _ = extra_storage_release_rx.recv();
                })
                .await
        });

        tokio::time::timeout(Duration::from_secs(1), async {
            while context.metadata_io().snapshot().queued != 1 || context.storage_io().snapshot().queued != 1 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("both lane waiters should enter admission");

        storage_releases
            .pop()
            .expect("one storage release should remain")
            .send(())
            .expect("storage borrower should accept release");
        tokio::time::timeout(Duration::from_secs(1), metadata_started.notified())
            .await
            .expect("the waiting metadata lane should receive its reservation");
        assert_eq!(
            context.storage_io().snapshot().queued,
            1,
            "a new storage borrower must not steal the metadata reservation"
        );

        metadata_release_tx
            .send(())
            .expect("metadata waiter should accept release");
        tokio::time::timeout(Duration::from_secs(1), extra_storage_started.notified())
            .await
            .expect("the storage borrower should start after metadata releases capacity");
        extra_storage_release_tx
            .send(())
            .expect("extra storage borrower should accept release");
        for release in storage_releases {
            release.send(()).expect("storage borrower should accept release");
        }

        metadata_task
            .await
            .expect("metadata task should join")
            .expect("metadata blocking work should succeed");
        extra_storage_task
            .await
            .expect("extra storage task should join")
            .expect("extra storage blocking work should succeed");
        for task in storage_tasks {
            task.await
                .expect("storage task should join")
                .expect("storage blocking work should succeed");
        }
    });
}

#[test]
fn blocking_global_budget_rejects_capacity_without_one_reservation_per_lane() {
    let config = RuntimeConfig {
        max_blocking_threads: 2,
        ..RuntimeConfig::default()
    };

    let error = match RuntimeOwner::plan(config) {
        Ok(_) => panic!("three lanes require three minimum reservations"),
        Err(error) => error,
    };
    assert!(matches!(
        error,
        rocketmq_runtime::RuntimeContractViolation::InvalidConfiguration { .. }
    ));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn blocking_executor_rejects_work_when_bounded_queue_is_full() {
    let context = RuntimeContext::from_current("blocking-queue-capacity-test");
    let executor = BlockingExecutor::new(
        BlockingPoolPolicy {
            name: "blocking-queue-capacity-test".to_string(),
            max_concurrency: 1,
            max_queue_depth: 1,
            queue_timeout: Duration::from_secs(2),
            task_timeout: Duration::from_secs(2),
            ..BlockingPoolPolicy::default()
        },
        context.service_context("blocking").task_group().clone(),
    )
    .expect("bounded blocking executor should start");
    let (started_tx, started_rx) = oneshot::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();

    let first_executor = executor.clone();
    let first = tokio::spawn(async move {
        first_executor
            .spawn_io("running", move || {
                let _ = started_tx.send(());
                let _ = release_rx.recv();
                1usize
            })
            .await
    });
    started_rx.await.expect("first blocking task should start");

    let second_executor = executor.clone();
    let second = tokio::spawn(async move { second_executor.spawn_io("queued", || 2usize).await });
    tokio::time::timeout(Duration::from_secs(1), async {
        while executor.snapshot().queued != 1 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("second task should occupy the only queue slot");

    let error = executor
        .spawn_io("rejected", || 3usize)
        .await
        .expect_err("work beyond max_queue_depth must be rejected");
    assert_eq!(error.condition(), CanonicalCondition::ResourceExhausted);

    release_tx.send(()).expect("running task should be released");
    assert_eq!(
        first.await.expect("first task should join").expect("first task result"),
        1
    );
    assert_eq!(
        second
            .await
            .expect("second task should join")
            .expect("second task result"),
        2
    );
    assert_eq!(executor.snapshot().queued, 0);
}

#[tokio::test]
async fn blocking_executor_rejects_expired_deadline_before_running_operation() {
    let context = RuntimeContext::from_current("blocking-expired-deadline-test");
    let executor = BlockingExecutor::new(
        BlockingPoolPolicy::default(),
        context.service_context("blocking").task_group().clone(),
    )
    .expect("blocking executor should start");
    let calls = Arc::new(AtomicUsize::new(0));
    let operation_calls = Arc::clone(&calls);

    let error = executor
        .spawn_io_until("expired", ShutdownDeadline::after(Duration::ZERO), move || {
            operation_calls.fetch_add(1, Ordering::SeqCst);
        })
        .await
        .expect_err("an expired deadline must reject blocking work");

    assert_eq!(error.condition(), CanonicalCondition::DeadlineExceeded);
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert!(executor.snapshot().tasks.is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn blocking_executor_absolute_deadline_bounds_running_task_and_reaps_it() {
    let context = RuntimeContext::from_current("blocking-absolute-deadline-test");
    let executor = BlockingExecutor::new(
        BlockingPoolPolicy {
            name: "blocking-absolute-deadline-test".to_string(),
            task_timeout: Duration::from_secs(30),
            ..BlockingPoolPolicy::default()
        },
        context.service_context("blocking").task_group().clone(),
    )
    .expect("blocking executor should start");
    let (started_tx, started_rx) = oneshot::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();

    let task_executor = executor.clone();
    let task = tokio::spawn(async move {
        task_executor
            .spawn_io_until(
                "deadline-bound",
                ShutdownDeadline::after(Duration::from_millis(200)),
                move || {
                    let _ = started_tx.send(());
                    let _ = release_rx.recv();
                },
            )
            .await
    });
    tokio::time::timeout(Duration::from_secs(1), started_rx)
        .await
        .expect("the blocking operation should start before its deadline")
        .expect("the blocking operation should report that it started");
    let error = task
        .await
        .expect("the deadline-bound task should join")
        .expect_err("the absolute deadline must bound a running blocking task");
    assert_eq!(error.condition(), CanonicalCondition::DeadlineExceeded);
    assert_eq!(executor.snapshot().timed_out_still_running, 1);

    release_tx
        .send(())
        .expect("the timed-out blocking operation should be released");
    tokio::time::timeout(Duration::from_secs(1), async {
        while !executor.snapshot().tasks.is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the blocking reaper should remove the completed task");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelling_queued_blocking_work_removes_its_task_entry() {
    let context = RuntimeContext::from_current("blocking-queued-cancellation-test");
    let executor = BlockingExecutor::new(
        BlockingPoolPolicy {
            name: "blocking-queued-cancellation-test".to_string(),
            max_concurrency: 1,
            queue_timeout: Duration::from_secs(30),
            task_timeout: Duration::from_secs(30),
            ..BlockingPoolPolicy::default()
        },
        context.service_context("blocking").task_group().clone(),
    )
    .expect("blocking executor should start");
    let (started_tx, started_rx) = oneshot::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();

    let running_executor = executor.clone();
    let running = tokio::spawn(async move {
        running_executor
            .spawn_io("running", move || {
                let _ = started_tx.send(());
                let _ = release_rx.recv();
            })
            .await
    });
    started_rx.await.expect("the first blocking operation should start");

    let queued_executor = executor.clone();
    let queued = tokio::spawn(async move { queued_executor.spawn_io("queued", || ()).await });
    tokio::time::timeout(Duration::from_secs(1), async {
        while executor.snapshot().queued != 1 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the second blocking operation should enter the bounded queue");

    queued.abort();
    let cancelled = queued.await.expect_err("the queued caller should be cancelled");
    assert!(cancelled.is_cancelled());
    assert_eq!(executor.snapshot().queued, 0);

    release_tx
        .send(())
        .expect("the running blocking operation should be released");
    running
        .await
        .expect("the running caller should join")
        .expect("the running blocking operation should complete");
    assert!(executor.snapshot().tasks.is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelling_running_blocking_work_hands_its_join_to_the_reaper() {
    let context = RuntimeContext::from_current("blocking-running-cancellation-test");
    let executor = BlockingExecutor::new(
        BlockingPoolPolicy {
            name: "blocking-running-cancellation-test".to_string(),
            task_timeout: Duration::from_secs(30),
            ..BlockingPoolPolicy::default()
        },
        context.service_context("blocking").task_group().clone(),
    )
    .expect("blocking executor should start");
    let (started_tx, started_rx) = oneshot::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();

    let task_executor = executor.clone();
    let task = tokio::spawn(async move {
        task_executor
            .spawn_io("cancelled-running", move || {
                let _ = started_tx.send(());
                let _ = release_rx.recv();
            })
            .await
    });
    started_rx
        .await
        .expect("the blocking operation should report that it started");

    task.abort();
    let cancelled = task.await.expect_err("the running caller should be cancelled");
    assert!(cancelled.is_cancelled());
    assert_eq!(executor.snapshot().timed_out_still_running, 1);

    release_tx
        .send(())
        .expect("the cancelled blocking operation should be released");
    tokio::time::timeout(Duration::from_secs(1), async {
        while !executor.snapshot().tasks.is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the blocking reaper should remove the cancelled task");
}

#[tokio::test]
async fn blocking_executor_rejects_long_running_spawn_blocking() {
    let context = RuntimeContext::from_current("blocking-long-running-test");

    let error = context
        .blocking(BlockingLane::StorageIo)
        .spawn("legacy-loop", BlockingKind::LongRunning, || ())
        .await
        .expect_err("long-running blocking work must use a dedicated thread");

    assert_eq!(error.condition(), CanonicalCondition::Unimplemented);
    let snapshot = context.blocking(BlockingLane::StorageIo).snapshot();
    assert_eq!(snapshot.blocking_still_running, 0);
    assert!(snapshot.tasks.is_empty(), "{snapshot:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn blocking_executor_reports_timeout_until_reaper_cleans_late_exit() {
    let context = RuntimeContext::from_current("blocking-reaper-test");
    let policy = BlockingPoolPolicy {
        name: "blocking-reaper-test".to_string(),
        max_concurrency: 1,
        queue_timeout: Duration::from_secs(1),
        task_timeout: Duration::from_millis(20),
        ..BlockingPoolPolicy::default()
    };
    let executor = BlockingExecutor::new(policy, context.service_context("blocking").task_group().clone()).unwrap();
    let (started_tx, started_rx) = oneshot::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();

    let run = {
        let executor = executor.clone();
        tokio::spawn(async move {
            executor
                .spawn_io("slow-io", move || {
                    let _ = started_tx.send(());
                    let _ = release_rx.recv();
                })
                .await
        })
    };

    tokio::time::timeout(Duration::from_secs(1), started_rx)
        .await
        .expect("blocking task should start before caller timeout")
        .expect("blocking task should signal start");

    let error = tokio::time::timeout(Duration::from_secs(1), run)
        .await
        .expect("caller should receive task timeout")
        .expect("spawn task should join")
        .expect_err("blocking timeout should be reported while closure is still running");
    assert_eq!(error.condition(), CanonicalCondition::DeadlineExceeded);

    let snapshot = executor.snapshot();
    assert_eq!(snapshot.timed_out_still_running, 1, "{snapshot:?}");
    assert_eq!(executor.blocking_still_running(), 1);

    let mut report = ShutdownReport::new("blocking-reaper-test", Duration::ZERO);
    report.merge_blocking(snapshot);
    assert_eq!(report.blocking_still_running, 1, "{}", report.to_json());
    assert!(!report.is_healthy(), "{}", report.to_json());

    release_tx
        .send(())
        .expect("blocking task release signal should be accepted");
    tokio::time::timeout(Duration::from_secs(1), async {
        loop {
            if executor.blocking_still_running() == 0 && executor.snapshot().tasks.is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("blocking reaper should remove the late-exiting task");
}

#[test]
fn runtime_owner_uses_configured_blocking_policy_in_shutdown_report() {
    let mut config = RuntimeConfig {
        worker_threads: 2,
        max_blocking_threads: 3,
        shutdown_timeout: Duration::from_millis(50),
        ..RuntimeConfig::default()
    };
    config.blocking_lane_policies.storage_io = BlockingPoolPolicy {
        name: "configured-blocking-test.storage-io".to_string(),
        max_concurrency: 1,
        queue_timeout: Duration::from_secs(1),
        task_timeout: Duration::from_millis(20),
        ..BlockingPoolPolicy::default()
    };
    let owner = RuntimeOwner::plan(config)
        .expect("runtime config should be valid")
        .build()
        .expect("runtime owner should start");
    let context = owner.root_context().component("configured-blocking-test");
    let (started_tx, started_rx) = oneshot::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();

    let report = owner.block_on(async {
        let error = context
            .storage_io()
            .spawn_io("context-slow-io", move || {
                let _ = started_tx.send(());
                let _ = release_rx.recv();
            })
            .await
            .expect_err("configured task_timeout should return while blocking closure is still running");
        assert_eq!(error.condition(), CanonicalCondition::DeadlineExceeded);

        started_rx.await.expect("blocking task should signal that it started");

        let report = owner.shutdown_tasks().await;
        assert_eq!(report.blocking_still_running, 1, "{}", report.to_json());
        assert!(!report.blocking_tasks.is_empty(), "{}", report.to_json());
        assert!(!report.is_healthy(), "{}", report.to_json());

        release_tx
            .send(())
            .expect("blocking task release signal should be accepted");
        tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                if context.storage_io().blocking_still_running() == 0
                    && context.storage_io().snapshot().tasks.is_empty()
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("blocking reaper should clean the configured runtime context task");

        report
    });

    assert_eq!(report.blocking_tasks[0].name, "context-slow-io");
}

#[test]
fn runtime_owner_drop_shutdowns_root_group_when_not_explicitly_closed() {
    let config = RuntimeConfig {
        worker_threads: 2,
        max_blocking_threads: 3,
        shutdown_timeout: Duration::from_millis(50),
        ..RuntimeConfig::default()
    };
    let owner = RuntimeOwner::plan(config)
        .expect("runtime config should be valid")
        .build()
        .expect("runtime owner should start");
    let context = owner.root_context().component("owner-drop-test");

    owner.block_on(async {
        context
            .task_group()
            .spawn_service("owner-drop-pending-task", async {
                std::future::pending::<()>().await;
            })
            .expect("pending task should spawn");
        tokio::task::yield_now().await;
    });

    drop(owner);

    assert_eq!(
        context.task_group().lifecycle_state(),
        TaskGroupLifecycleState::ShutdownCompleted
    );
    assert!(context.task_group().spawn_service("late-task", async {}).is_err());
}

#[test]
fn runtime_owner_shutdown_background_closes_root_group_without_drop_fallback() {
    let config = RuntimeConfig {
        worker_threads: 2,
        max_blocking_threads: 3,
        shutdown_timeout: Duration::from_millis(50),
        ..RuntimeConfig::default()
    };
    let owner = RuntimeOwner::plan(config)
        .expect("runtime config should be valid")
        .build()
        .expect("runtime owner should start");
    let context = owner.root_context().component("owner-background-test");

    owner.block_on(async {
        context
            .task_group()
            .spawn_service("owner-background-pending-task", async {
                std::future::pending::<()>().await;
            })
            .expect("pending task should spawn");
        tokio::task::yield_now().await;
    });

    let report = owner.shutdown_background();

    assert!(
        report.children.iter().any(|child| {
            child.name == "owner-background-test" && child.cancelled + child.aborted + child.leaked == 1
        }),
        "{}",
        report.to_json()
    );
    assert_eq!(
        context.task_group().lifecycle_state(),
        TaskGroupLifecycleState::ShutdownCompleted
    );
    assert!(context.task_group().spawn_service("late-task", async {}).is_err());
}

async fn run_limited_blocking_task(
    executor: BlockingExecutor,
    active: Arc<AtomicUsize>,
    max_active: Arc<AtomicUsize>,
) -> rocketmq_runtime::RuntimeResult<()> {
    executor
        .spawn_io("limited-io", move || {
            let current = active.fetch_add(1, Ordering::SeqCst) + 1;
            max_active.fetch_max(current, Ordering::SeqCst);
            std::thread::sleep(Duration::from_millis(50));
            active.fetch_sub(1, Ordering::SeqCst);
        })
        .await
}
