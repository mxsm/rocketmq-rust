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

use std::{cell::RefCell, rc::Rc, sync::Arc};

use gpui::{AppContext as _, KeyUpEvent, Keystroke, point, px, size};
use gpui_component::{Root, WindowExt as _, dialog::Dialog, notification::Notification};

use super::{ReadyScreen, SensitiveFeatureCache, StartupRequest, StartupState};
use crate::{
    infrastructure::{
        admin_provider::GpuiAdminProvider,
        auth_state::{DesktopAuthState, LOGIN_PASSWORD_ENV, LOGIN_USERNAME_ENV, MapEnvironment},
        client_runtime::DesktopClientRuntime,
        config_store::{AuthConfig, DesktopConfig, DesktopConfigStore},
    },
    route::{AppRoute, BrokerTab, PageCapability, RouteKey, TopicTab},
    services::{
        AppServices, ConfigRouteTransition, ConfigUpdatePhase, ConfigUpdated, FakeAuthService, FakeStartupService,
        StartupSnapshot, UnavailableTestConfig, dashboard_broker::test_support::FakeDashboardBrokerOperations,
    },
    state::{RequestEpoch, UiError, UiErrorCode},
};
use rocketmq_admin_core::read_client_adapter::TelemetryHandle;
use rocketmq_runtime::{ProcessMemoryLimit, RuntimeConfig, RuntimeOwner};

fn background_completion(name: &str) -> bool {
    name == "gpui-authority-refresh" || name.starts_with("gpui-dashboard-") || name.starts_with("gpui-broker-")
}

pub(crate) fn next_owned_completion(completion: &std::sync::mpsc::Receiver<&'static str>) -> &'static str {
    loop {
        let name = completion
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("owned service completion");
        // Eager page reads and configuration observation are independent of the user operation.
        if !background_completion(name) {
            return name;
        }
    }
}

fn try_owned_completion(
    completion: &std::sync::mpsc::Receiver<&'static str>,
) -> Result<&'static str, std::sync::mpsc::TryRecvError> {
    loop {
        let name = completion.try_recv()?;
        if !background_completion(name) {
            return Ok(name);
        }
    }
}

pub(super) fn broker_item(address: &str) -> rocketmq_dashboard_common::BrokerInventoryItem {
    rocketmq_dashboard_common::BrokerInventoryItem {
        identity: rocketmq_dashboard_common::BrokerIdentity {
            cluster: "cluster-a".into(),
            broker_name: "broker-a".into(),
            broker_id: 0,
            address: address.into(),
        },
        role: rocketmq_dashboard_common::BrokerRole::Master,
        version: rocketmq_dashboard_common::Observed::Observed("5.3.2".into()),
        availability: rocketmq_dashboard_common::EndpointAvailability::Available,
        produce_tps: rocketmq_dashboard_common::Observed::Observed(1.0),
        consume_tps: rocketmq_dashboard_common::Observed::Observed(2.0),
    }
}

pub(super) fn topic_item(name: &str) -> rocketmq_dashboard_common::TopicInventoryItem {
    rocketmq_dashboard_common::TopicInventoryItem {
        identity: rocketmq_dashboard_common::TopicIdentity::parse(name).expect("static Topic"),
        category: rocketmq_dashboard_common::TopicCategory::Application,
        message_type: rocketmq_dashboard_common::TopicMessageType::Normal,
        clusters: vec!["cluster-a".into()],
        brokers: vec!["broker-a".into()],
        read_queue_count: Some(8),
        write_queue_count: Some(8),
        permission: rocketmq_dashboard_common::TopicPermission::parse(6).ok(),
        ordered: Some(false),
    }
}

pub(super) fn services(snapshot: StartupSnapshot, auth: FakeAuthService) -> AppServices {
    AppServices::injected_for_test(
        Arc::new(FakeStartupService::ready(snapshot)),
        Arc::new(UnavailableTestConfig),
        Arc::new(auth),
    )
}

#[gpui::test]
fn environment_profile_controls_create_switch_and_clear_previous_resource_state(cx: &mut gpui::TestAppContext) {
    use rocketmq_dashboard_common::{
        ConnectionScope, ConsumerCapabilities, ConsumerCategory, ConsumerClientIdentity, ConsumerConnectionState,
        ConsumerGroupObservation, ConsumerIdentity, ConsumerInventory, ConsumerObservation, ConsumerObservationState,
    };

    cx.update(gpui_component::init);
    let directory = tempfile::tempdir().unwrap();
    let config_path = directory.path().join("config.json");
    std::fs::write(
        &config_path,
        serde_json::to_vec(&DesktopConfig {
            schema_version: 1,
            nameservers: vec!["first:9876".into()],
            current_nameserver: Some("first:9876".into()),
            proxies: vec!["proxy:8080".into()],
            current_proxy: Some("proxy:8080".into()),
            scope: ConnectionScope::Proxy,
            ..DesktopConfig::default()
        })
        .unwrap(),
    )
    .unwrap();
    let runtime = RuntimeOwner::plan(RuntimeConfig::for_parallelism("gpui-profile-test", 1))
        .unwrap()
        .with_memory_limit(ProcessMemoryLimit::configured(256 * 1024 * 1024).unwrap())
        .build()
        .unwrap();
    let store = DesktopConfigStore::new(config_path, runtime.root_context().component("config"));
    let (completion_tx, completion_rx) = std::sync::mpsc::channel();
    let services = AppServices::desktop_with_fake_provider(
        store,
        DesktopAuthState::new(Arc::new(MapEnvironment::new([] as [(&str, &str); 0]))),
        runtime.root_context().component("services"),
        runtime.root_context().component("history"),
        runtime.root_context().component("monitor"),
    )
    .with_runtime_completion(completion_tx);
    let capture = Rc::new(RefCell::new(None));
    let capture_dashboard = capture.clone();
    let (root, cx) = cx.add_window_view(move |window, cx| {
        let dashboard = cx.new(|cx| super::RocketmqDashboard::with_services(window, services, cx));
        capture_dashboard.replace(Some(dashboard.clone()));
        Root::new(dashboard, window, cx)
    });
    let dashboard = capture.borrow_mut().take().unwrap();
    assert_eq!(next_owned_completion(&completion_rx), "gpui-bootstrap");
    cx.run_until_parked();
    cx.simulate_resize(size(px(1440.), px(900.)));
    let original_id = cx.update(|window, app| {
        dashboard.update(app, |dashboard, cx| {
            dashboard.navigate(AppRoute::OpsSettings, window, cx);
            dashboard.sensitive_feature_cache = SensitiveFeatureCache::with_entries(2);
            dashboard.legacy_pages.topics.update(cx, |topics, _| {
                let item = topic_item("orders");
                topics
                    .store
                    .replace_inventory(rocketmq_dashboard_common::TopicInventory {
                        items: vec![item],
                        targets: Vec::new(),
                        completeness: rocketmq_dashboard_common::TopicCompleteness::Complete,
                        failures: Vec::new(),
                    });
                topics.store.open_route(
                    rocketmq_dashboard_common::TopicIdentity::parse("orders").unwrap(),
                    TopicTab::Configuration,
                );
            });
            dashboard.legacy_pages.consumers.update(cx, |consumers, _| {
                let group = ConsumerIdentity::parse("same-group").unwrap();
                consumers.store.inventory.replace(ConsumerInventory {
                    groups: vec![ConsumerGroupObservation {
                        identity: group.clone(),
                        category: ConsumerCategory::Application,
                        connection_state: ConsumerObservation::Complete(ConsumerConnectionState::Disconnected),
                        client_count: ConsumerObservation::Complete(0),
                        lag: ConsumerObservation::Complete(7),
                        consume_type: ConsumerObservation::Complete("PUSH".into()),
                        message_model: ConsumerObservation::Complete("CLUSTERING".into()),
                        targets: Vec::new(),
                    }],
                    targets: Vec::new(),
                    target_observation: ConsumerObservationState::Unknown,
                    group_observation: ConsumerObservationState::Complete,
                    observation: ConsumerObservationState::Complete,
                    failures: Vec::new(),
                    capabilities: ConsumerCapabilities::for_scope(ConnectionScope::NameServer),
                });
                consumers.store.open_route(group, crate::route::ConsumerTab::Clients);
            });
            dashboard.legacy_pages.producers.update(cx, |producers, _| {
                producers.store.draft_query.topic = "orders".into();
                producers.store.draft_query.group = "same-producer".into();
                producers.store.apply_query().unwrap();
                producers.store.selected_client = Some(ConsumerClientIdentity::parse("client-a").unwrap());
            });
            let ops = dashboard.legacy_pages.ops.clone();
            ops.update(cx, |ops, cx| {
                ops.environment_name_input_for_test()
                    .update(cx, |input, cx| input.set_value("Staging", window, cx));
                ops.mark_transport_dirty(cx);
            });
            dashboard.environment_id.clone().unwrap()
        })
    });
    cx.draw(point(px(0.), px(0.)), size(px(1440.), px(900.)), |_, _| root.clone());
    let environments = cx.debug_bounds("ops-environments").unwrap();
    cx.simulate_click(environments.center(), gpui::Modifiers::default());
    cx.draw(point(px(0.), px(0.)), size(px(1440.), px(900.)), |_, _| root.clone());
    let create = cx.debug_bounds("create-environment").unwrap();
    cx.simulate_click(create.center(), gpui::Modifiers::default());
    cx.draw(point(px(0.), px(0.)), size(px(1440.), px(900.)), |_, _| root.clone());
    cx.simulate_keystrokes("escape");
    cx.update(|_, app| {
        let dashboard = dashboard.read(app);
        assert_eq!(dashboard.environment_id.as_ref(), Some(&original_id));
        assert!(dashboard.legacy_pages.ops.read(app).has_unsaved_transport());
        assert_eq!(
            dashboard.legacy_pages.topics.read(app).store.visible_page().items.len(),
            1
        );
    });
    cx.draw(point(px(0.), px(0.)), size(px(1440.), px(900.)), |_, _| root.clone());
    let create = cx.debug_bounds("create-environment").unwrap();
    cx.simulate_click(create.center(), gpui::Modifiers::default());
    cx.draw(point(px(0.), px(0.)), size(px(1440.), px(900.)), |_, _| root.clone());
    let confirm = cx.debug_bounds("confirm-dialog-ok").unwrap();
    cx.simulate_click(confirm.center(), gpui::Modifiers::default());
    assert_eq!(next_owned_completion(&completion_rx), "gpui-config-mutation");
    cx.run_until_parked();
    cx.update(|_, app| {
        let dashboard = dashboard.read(app);
        let state = dashboard.services.connection_state();
        let catalog = state.environments.unwrap();
        assert_ne!(catalog.active_id, original_id);
        assert_eq!(catalog.profiles.len(), 2);
        assert_eq!(catalog.profiles[1].name, "Staging");
        assert!(state.config.nameservers.is_empty());
        assert_eq!(dashboard.sensitive_feature_cache.entries, 0);
        assert!(
            dashboard
                .legacy_pages
                .topics
                .read(app)
                .store
                .inventory
                .state
                .value()
                .is_none()
        );
        assert!(dashboard.legacy_pages.topics.read(app).store.detail.is_none());
        assert!(
            dashboard
                .legacy_pages
                .consumers
                .read(app)
                .store
                .inventory
                .state
                .value()
                .is_none()
        );
        assert!(dashboard.legacy_pages.consumers.read(app).store.detail.is_none());
        assert!(dashboard.legacy_pages.producers.read(app).store.applied_query.is_none());
        assert!(
            dashboard
                .legacy_pages
                .producers
                .read(app)
                .store
                .selected_client
                .is_none()
        );
        assert_eq!(dashboard.history.current(), &AppRoute::OpsSettings);
        assert!(dashboard.history.back_target().is_none());
    });
    cx.draw(point(px(0.), px(0.)), size(px(1440.), px(900.)), |_, _| root.clone());
    let switch = cx.debug_bounds("switch-environment-0").unwrap();
    cx.simulate_click(switch.center(), gpui::Modifiers::default());
    cx.draw(point(px(0.), px(0.)), size(px(1440.), px(900.)), |_, _| root.clone());
    let confirm = cx.debug_bounds("confirm-dialog-ok").unwrap();
    cx.simulate_click(confirm.center(), gpui::Modifiers::default());
    assert_eq!(next_owned_completion(&completion_rx), "gpui-config-mutation");
    cx.run_until_parked();
    cx.update(|_, app| {
        let dashboard = dashboard.read(app);
        assert_eq!(dashboard.environment_id.as_ref(), Some(&original_id));
        let state = dashboard.services.connection_state();
        assert_eq!(state.config.current_nameserver.as_deref(), Some("first:9876"));
        assert_eq!(state.config.scope, ConnectionScope::Proxy);
        assert!(!dashboard.legacy_pages.ops.read(app).has_unsaved_transport());
    });
    cx.update(|window, app| {
        dashboard.update(app, |dashboard, cx| {
            dashboard.legacy_pages.topics.update(cx, |topics, _| {
                topics
                    .store
                    .replace_inventory(rocketmq_dashboard_common::TopicInventory {
                        items: vec![topic_item("orders")],
                        targets: Vec::new(),
                        completeness: rocketmq_dashboard_common::TopicCompleteness::Complete,
                        failures: Vec::new(),
                    });
            });
            dashboard.legacy_pages.ops.update(cx, |ops, cx| {
                ops.add_nameserver_for_test("second:9876", window, cx);
            });
        });
    });
    cx.run_until_parked();
    assert_eq!(next_owned_completion(&completion_rx), "gpui-config-mutation");
    cx.run_until_parked();
    cx.update(|_, app| {
        let dashboard = dashboard.read(app);
        let state = dashboard.services.connection_state();
        assert_eq!(dashboard.environment_id.as_ref(), Some(&original_id));
        assert_eq!(state.environments.unwrap().profiles.len(), 2);
        assert_eq!(state.config.scope, ConnectionScope::Proxy);
        assert!(state.config.nameservers.contains(&"second:9876".to_owned()));
        assert_eq!(
            dashboard.legacy_pages.topics.read(app).store.visible_page().items.len(),
            1,
            "same-environment endpoint edits preserve the established retained-data refresh"
        );
    });
    runtime.shutdown_runtime_blocking().unwrap();
}

fn assert_topbar_layout(cx: &mut gpui::VisualTestContext, width: f32, height: f32) {
    let layout = crate::components::app_shell::ShellLayout::new(size(px(width), px(height)));
    let topbar = cx.debug_bounds("topbar").expect("Topbar should be drawn");
    let content = cx.debug_bounds("page-content").expect("page content should be drawn");

    assert_eq!(topbar.size.height, layout.topbar);
    assert!(content.top() >= topbar.bottom());
    for selector in [
        "navigation-trigger",
        "go-back",
        "go-forward",
        "topbar-environment",
        "topbar-connection-status",
        "toggle-theme",
        "toggle-fullscreen",
    ] {
        let bounds = cx
            .debug_bounds(selector)
            .unwrap_or_else(|| panic!("missing Topbar control: {selector}"));
        assert!(
            bounds.left() >= topbar.left()
                && bounds.right() <= topbar.right()
                && bounds.top() >= topbar.top()
                && bounds.bottom() <= topbar.bottom(),
            "{selector} must stay inside the Topbar: {bounds:?} in {topbar:?}"
        );
    }
}

/// Opens the connection panel with the keyboard and reads every field inside the window.
fn assert_connection_panel_with_keyboard(width: f32, height: f32, cx: &mut gpui::TestAppContext) {
    cx.update(gpui_component::init);
    let app_services = services(
        StartupSnapshot {
            configuration_revision: 7,
            login_required: false,
            has_valid_session: false,
        },
        FakeAuthService::authenticated(),
    );
    let capture = Rc::new(RefCell::new(None));
    let captured = capture.clone();
    let (root, cx) = cx.add_window_view(move |window, cx| {
        let dashboard = cx.new(|cx| super::RocketmqDashboard::with_services(window, app_services, cx));
        captured.replace(Some(dashboard.clone()));
        Root::new(dashboard, window, cx)
    });
    cx.run_until_parked();
    let dashboard = capture.borrow_mut().take().unwrap();
    let area = size(px(width), px(height));
    cx.simulate_resize(area);
    let draw = |cx: &mut gpui::VisualTestContext| {
        for _ in 0..2 {
            cx.draw(point(px(0.), px(0.)), area, |_, _| root.clone());
        }
    };
    draw(cx);
    assert_topbar_layout(cx, width, height);
    // Disabled authentication has no operator and nothing to sign out from.
    assert!(cx.debug_bounds("topbar-account").is_none());
    assert!(cx.debug_bounds("sign-out").is_none());
    assert!(cx.debug_bounds("connection-panel").is_none());

    cx.update(|window, app| dashboard.read(app).connection_trigger_focus.focus(window));
    draw(cx);
    cx.simulate_event(KeyUpEvent {
        keystroke: Keystroke::parse("enter").unwrap(),
    });
    draw(cx);
    for selector in [
        "connection-nameserver",
        "connection-scope",
        "connection-tls",
        "connection-revision",
        "connection-admin",
        "connection-session",
        "connection-health",
        "refresh-settings",
        "open-ops-settings",
    ] {
        let bounds = cx
            .debug_bounds(selector)
            .unwrap_or_else(|| panic!("missing connection field: {selector}"));
        assert!(
            bounds.left() >= px(0.) && bounds.right() <= px(width) && bounds.bottom() <= px(height),
            "{selector} must be readable at {width}: {bounds:?}"
        );
    }

    cx.simulate_keystrokes("escape");
    draw(cx);
    cx.update(|window, app| {
        let dashboard = dashboard.read(app);
        assert!(!dashboard.panels.connection);
        assert!(dashboard.connection_trigger_focus.is_focused(window));
    });
}

#[gpui::test]
fn consumer_page_description_stays_inside_narrow_content(cx: &mut gpui::TestAppContext) {
    cx.update(gpui_component::init);
    let app_services = services(
        StartupSnapshot {
            configuration_revision: 7,
            login_required: false,
            has_valid_session: false,
        },
        FakeAuthService::authenticated(),
    );
    let capture = Rc::new(RefCell::new(None));
    let captured = capture.clone();
    let (root, cx) = cx.add_window_view(move |window, cx| {
        let dashboard = cx.new(|cx| super::RocketmqDashboard::with_services(window, app_services, cx));
        captured.replace(Some(dashboard.clone()));
        Root::new(dashboard, window, cx)
    });
    cx.run_until_parked();
    let dashboard = capture.borrow_mut().take().unwrap();
    cx.update(|window, app| dashboard.update(app, |dashboard, cx| dashboard.navigate(AppRoute::Consumers, window, cx)));
    for width in [930., 580.] {
        cx.simulate_resize(size(px(width), px(620.)));
        cx.draw(point(px(0.), px(0.)), size(px(width), px(620.)), |_, _| root.clone());
        cx.draw(point(px(0.), px(0.)), size(px(width), px(620.)), |_, _| root.clone());
        let content = cx.debug_bounds("page-content").unwrap();
        let description = cx.debug_bounds("page-description").unwrap();
        assert!(description.origin.x >= content.origin.x);
        assert!(description.origin.x + description.size.width <= content.origin.x + content.size.width);
        if width == 580. {
            assert!(
                description.size.height > px(24.),
                "the complete description should wrap at the narrow width"
            );
        }
    }
}

#[gpui::test]
fn topbar_layout_is_fixed_and_complete_at_1440(cx: &mut gpui::TestAppContext) {
    assert_connection_panel_with_keyboard(1440., 900., cx);
}

#[gpui::test]
fn topbar_layout_is_fixed_and_compact_at_960(cx: &mut gpui::TestAppContext) {
    assert_connection_panel_with_keyboard(960., 640., cx);
}

#[test]
fn startup_decision_selects_login_or_shell_without_session_material() {
    let login = StartupSnapshot {
        configuration_revision: 1,
        login_required: true,
        has_valid_session: false,
    };
    let shell = StartupSnapshot {
        configuration_revision: 2,
        login_required: true,
        has_valid_session: true,
    };

    assert_eq!(login.destination(), AppRoute::Login);
    assert_eq!(ReadyScreen::from_route(&login.destination()), ReadyScreen::Login);
    assert_eq!(shell.destination(), AppRoute::Dashboard);
    assert_eq!(ReadyScreen::from_route(&shell.destination()), ReadyScreen::MainShell);
}

#[test]
fn old_startup_epoch_is_rejected_before_it_can_change_navigation() {
    let mut latest = RequestEpoch::initial();
    let first = latest.advance().expect("first startup epoch is available");
    let second = latest.advance().expect("second startup epoch is available");

    assert!(!latest.accepts(first));
    assert!(latest.accepts(second));
}

#[test]
fn older_configuration_revision_cannot_override_newer_startup_state() {
    let mut latest = RequestEpoch::initial();
    let request = super::StartupRequest {
        epoch: latest.advance().expect("startup epoch is available"),
        configuration_revision: 9,
    };

    assert!(super::accepts_startup_attempt(latest, request, 9));
    assert!(!super::accepts_startup_attempt(latest, request, 10));
}

#[test]
fn login_success_and_failure_share_epoch_and_revision_staleness_rules() {
    let mut latest = RequestEpoch::initial();
    let first = latest.advance().expect("first login epoch");
    let second = latest.advance().expect("second login epoch");

    assert!(!super::accepts_login_attempt(
        latest,
        super::LoginRequest {
            epoch: first,
            configuration_revision: 7,
        },
        7,
    ));
    assert!(!super::accepts_login_attempt(
        latest,
        super::LoginRequest {
            epoch: second,
            configuration_revision: 7,
        },
        8,
    ));
    assert!(super::accepts_login_attempt(
        latest,
        super::LoginRequest {
            epoch: second,
            configuration_revision: 8,
        },
        8,
    ));
}

#[test]
fn startup_errors_only_offer_retry_when_the_error_is_recoverable() {
    let recoverable = StartupState::Failed(UiError::new(
        "Configuration is temporarily unavailable.",
        UiErrorCode::Configuration,
        true,
    ));
    let permanent = StartupState::Failed(UiError::new(
        "Configuration is invalid.",
        UiErrorCode::Configuration,
        false,
    ));

    assert!(recoverable.can_retry());
    assert!(!permanent.can_retry());
}

#[gpui::test]
fn app_startup_uses_its_owned_task_to_choose_the_safe_destination(cx: &mut gpui::TestAppContext) {
    cx.update(gpui_component::init);
    let login_services = services(
        StartupSnapshot {
            configuration_revision: 1,
            login_required: true,
            has_valid_session: false,
        },
        FakeAuthService::authenticated(),
    );
    let mount = |services: AppServices, cx: &mut gpui::TestAppContext| {
        let window = cx.add_window(move |window, cx| {
            let dashboard = cx.new(|cx| super::RocketmqDashboard::with_services(window, services, cx));
            Root::new(dashboard, window, cx)
        });
        cx.run_until_parked();
        window
            .root(cx)
            .unwrap()
            .read_with(cx, |root, _| root.view().clone())
            .downcast::<super::RocketmqDashboard>()
            .unwrap()
    };
    let login = mount(login_services, cx);

    assert_eq!(
        cx.read(|app| login.read(app).startup_state.clone()),
        StartupState::Ready(ReadyScreen::Login)
    );

    let shell_services = services(
        StartupSnapshot {
            configuration_revision: 2,
            login_required: false,
            has_valid_session: false,
        },
        FakeAuthService::authenticated(),
    );
    let shell = mount(shell_services, cx);

    assert_eq!(
        cx.read(|app| shell.read(app).startup_state.clone()),
        StartupState::Ready(ReadyScreen::MainShell)
    );
    assert!(!cx.read(|app| shell.read(app).can_sign_out()));
}

#[gpui::test]
fn real_desktop_services_bootstrap_on_the_gpui_executor_without_a_tokio_reactor(cx: &mut gpui::TestAppContext) {
    cx.update(gpui_component::init);
    let directory = tempfile::tempdir().expect("temporary configuration directory");
    let runtime = DesktopClientRuntime::new(TelemetryHandle::noop()).expect("desktop runtime");
    let auth = DesktopAuthState::from_process_environment();
    let store = DesktopConfigStore::new(
        directory.path().join("config.json"),
        runtime.provider_component("test-config-store"),
    );
    let provider = GpuiAdminProvider::new(
        runtime.provider_component("test-admin-provider"),
        runtime.client_runtime(),
        Arc::clone(&auth),
    );
    let (completion_tx, completion_rx) = std::sync::mpsc::channel();
    let services = AppServices::desktop(
        Arc::clone(&store),
        Arc::clone(&provider),
        auth,
        runtime.component("test-services"),
        runtime.component("test-history"),
        runtime.component("test-monitor"),
    )
    .with_runtime_completion(completion_tx);

    let (dashboard, cx) =
        cx.add_window_view(move |window, cx| super::RocketmqDashboard::with_services(window, services, cx));
    assert_eq!(next_owned_completion(&completion_rx), "gpui-bootstrap");
    cx.run_until_parked();

    assert_eq!(
        cx.read(|app| dashboard.read(app).startup_state.clone()),
        StartupState::Ready(ReadyScreen::MainShell)
    );
    let report = runtime
        .shutdown(Some(provider), Some(store))
        .expect("clean desktop runtime shutdown");
    assert_eq!(report.leaked, 0);
    assert_eq!(report.timed_out, 0);
}

#[gpui::test]
fn real_product_app_path_uses_store_fake_provider_enter_login_security_sign_out_and_disable_auth(
    cx: &mut gpui::TestAppContext,
) {
    cx.update(gpui_component::init);
    let directory = tempfile::tempdir().expect("temporary configuration directory");
    let config_path = directory.path().join("config.json");
    let config = DesktopConfig {
        schema_version: 1,
        nameservers: vec![
            "cluster-a-nameserver-primary.production.message-platform.eu-central-1.internal.example:9876".into(),
        ],
        current_nameserver: Some(
            "cluster-a-nameserver-primary.production.message-platform.eu-central-1.internal.example:9876".into(),
        ),
        auth: AuthConfig {
            enabled: true,
            credential_source: Default::default(),
        },
        ..DesktopConfig::default()
    };
    std::fs::write(
        &config_path,
        serde_json::to_vec_pretty(&config).expect("serialize test config"),
    )
    .expect("write test config");
    let runtime = RuntimeOwner::plan(RuntimeConfig::for_parallelism("gpui-product-app", 1))
        .expect("test runtime configuration is valid")
        .with_memory_limit(ProcessMemoryLimit::configured(256 * 1024 * 1024).expect("memory limit"))
        .build()
        .expect("runtime");
    let store = DesktopConfigStore::new(config_path, runtime.root_context().component("config"));
    let auth = DesktopAuthState::new(Arc::new(MapEnvironment::new([
        (LOGIN_USERNAME_ENV, "operator"),
        (LOGIN_PASSWORD_ENV, "sensitive-password"),
    ])));
    assert!(
        auth.authenticate("operator", "sensitive-password")
            .expect("injected auth environment")
            .is_authenticated()
    );
    auth.sign_out();
    let (completion_tx, completion_rx) = std::sync::mpsc::channel();
    let app_services = AppServices::desktop_with_fake_provider(
        store,
        auth,
        runtime.root_context().component("services"),
        runtime.root_context().component("history"),
        runtime.root_context().component("monitor"),
    )
    .with_runtime_completion(completion_tx);
    let dashboard_handle = Rc::new(RefCell::new(None));
    let dashboard_capture = dashboard_handle.clone();
    let (root, cx) = cx.add_window_view(move |window, cx| {
        let dashboard = cx.new(|cx| super::RocketmqDashboard::with_services(window, app_services, cx));
        dashboard_capture.replace(Some(dashboard.clone()));
        Root::new(dashboard, window, cx)
    });
    let dashboard = dashboard_handle.borrow_mut().take().expect("product dashboard entity");
    assert_eq!(next_owned_completion(&completion_rx), "gpui-bootstrap");
    cx.run_until_parked();
    assert_eq!(
        cx.read(|app| dashboard.read(app).startup_state.clone()),
        StartupState::Ready(ReadyScreen::Login)
    );
    cx.draw(point(px(0.), px(0.)), size(px(1024.), px(720.)), |_, _| root.clone());

    cx.update(|window, app| {
        dashboard.update(app, |dashboard, cx| {
            dashboard.login.set_values("operator", "sensitive-password", window, cx);
            dashboard.login.focus_password(window, cx);
            let (username, password) = dashboard.login.values(cx);
            assert_eq!(username, "operator");
            assert!(!password.is_empty());
        });
    });
    cx.simulate_keystrokes("enter");
    assert_eq!(next_owned_completion(&completion_rx), "gpui-authenticate");
    cx.run_until_parked();
    assert_eq!(
        try_owned_completion(&completion_rx),
        Err(std::sync::mpsc::TryRecvError::Empty),
        "Enter must schedule exactly one authentication"
    );
    cx.update(|_, app| {
        let dashboard = dashboard.read(app);
        assert_eq!(
            dashboard.startup_state,
            StartupState::Ready(ReadyScreen::MainShell),
            "session={:?}, submitting={}, error={:?}",
            dashboard.session,
            dashboard.login.is_submitting(),
            dashboard.login.error_summary()
        );
        assert!(dashboard.session.is_authenticated());
    });

    cx.simulate_resize(size(px(1024.), px(720.)));
    cx.draw(point(px(0.), px(0.)), size(px(1024.), px(720.)), |_, _| root.clone());
    assert_topbar_layout(cx, 1024., 720.);
    let topbar = cx.debug_bounds("topbar").unwrap();
    let fullscreen = cx.debug_bounds("toggle-fullscreen").unwrap();
    assert!(fullscreen.size.width > px(0.));
    assert!(fullscreen.origin.x >= topbar.origin.x);
    assert!(
        fullscreen.right() <= topbar.right(),
        "The fullscreen control must remain visible beside a fixed sidebar"
    );
    assert!(fullscreen.origin.y >= topbar.origin.y && fullscreen.bottom() <= topbar.bottom());
    cx.simulate_click(fullscreen.center(), gpui::Modifiers::default());
    cx.update(|window, _| assert!(window.is_fullscreen()));
    cx.simulate_click(fullscreen.center(), gpui::Modifiers::default());
    cx.update(|window, _| assert!(!window.is_fullscreen()));

    cx.update(|window, app| {
        dashboard.update(app, |dashboard, cx| {
            dashboard.navigate(AppRoute::OpsSettings, window, cx);
        });
        let ops = dashboard.read(app).legacy_pages.ops.clone();
        ops.update(app, |_ops, cx| {
            cx.emit(crate::features::ops::OpsIntent::SignOut);
        });
        let _ = window;
    });
    cx.run_until_parked();
    cx.update(|window, app| assert!(window.has_active_dialog(app)));
    cx.draw(point(px(0.), px(0.)), size(px(1024.), px(720.)), |_, _| root.clone());
    cx.simulate_keystrokes("enter");
    assert_eq!(next_owned_completion(&completion_rx), "gpui-sign-out");
    cx.run_until_parked();
    cx.update(|_, app| {
        dashboard.update(app, |dashboard, cx| {
            assert_eq!(dashboard.startup_state, StartupState::Ready(ReadyScreen::Login));
            assert!(!dashboard.session.is_authenticated());
            dashboard.open_login_security(cx);
            assert!(dashboard.login_security_recovery);
        });
    });
    cx.run_until_parked();
    // Without a session, the recovery page asks before it opens the protected pages to everyone.
    let press = |selector: &'static str, cx: &mut gpui::VisualTestContext| {
        for _ in 0..2 {
            cx.draw(point(px(0.), px(0.)), size(px(1024.), px(720.)), |_, _| root.clone());
        }
        let button = cx.debug_bounds(selector).unwrap_or_else(|| panic!("{selector}"));
        cx.simulate_click(button.center(), gpui::Modifiers::default());
        cx.run_until_parked();
    };
    press("toggle-local-auth", cx);
    cx.update(|window, app| {
        assert!(window.has_active_dialog(app));
        assert!(dashboard.read(app).services.connection_state().config.auth.enabled);
    });
    press("confirm-dialog-ok", cx);
    assert_eq!(next_owned_completion(&completion_rx), "gpui-config-mutation");
    cx.run_until_parked();
    cx.update(|_, app| {
        let dashboard = dashboard.read(app);
        assert_eq!(dashboard.startup_state, StartupState::Ready(ReadyScreen::MainShell));
        assert!(!dashboard.services.connection_state().config.auth.enabled);
    });

    cx.update(|window, app| {
        dashboard.update(app, |dashboard, cx| {
            dashboard.navigate(AppRoute::OpsSettings, window, cx);
            dashboard.legacy_pages.ops.update(cx, |ops, cx| {
                ops.add_nameserver_for_test("first:9876", window, cx);
            });
        });
    });
    cx.run_until_parked();
    assert_eq!(next_owned_completion(&completion_rx), "gpui-config-mutation");
    cx.run_until_parked();
    cx.update(|_, app| assert_eq!(dashboard.read(app).history.current(), &AppRoute::OpsSettings));

    cx.update(|window, app| {
        let ops = dashboard.read(app).legacy_pages.ops.clone();
        ops.update(app, |ops, cx| ops.save_transport_for_test(window, cx));
    });
    cx.run_until_parked();
    assert_eq!(next_owned_completion(&completion_rx), "gpui-config-mutation");
    cx.run_until_parked();
    cx.update(|_, app| assert_eq!(dashboard.read(app).history.current(), &AppRoute::OpsSettings));

    cx.update(|window, app| {
        dashboard.update(app, |dashboard, cx| {
            dashboard.navigate(AppRoute::Proxy, window, cx);
            dashboard.legacy_pages.proxy.update(cx, |proxy, cx| {
                proxy.add_proxy_for_test("first:8080", window, cx);
            });
        });
    });
    cx.run_until_parked();
    assert_eq!(next_owned_completion(&completion_rx), "gpui-config-mutation");
    cx.run_until_parked();
    cx.update(|_, app| {
        dashboard.update(app, |dashboard, _| {
            assert_eq!(dashboard.history.current(), &AppRoute::Proxy);
            assert_eq!(dashboard.history.back(), Some(&AppRoute::OpsSettings));
            assert_eq!(dashboard.history.forward(), Some(&AppRoute::Proxy));
        });
    });
    runtime.shutdown_runtime_blocking().expect("owned runtime shutdown");
}

#[gpui::test]
fn dirty_transport_draft_blocks_window_close_until_explicit_discard(cx: &mut gpui::TestAppContext) {
    cx.update(gpui_component::init);
    let app_services = services(
        StartupSnapshot {
            configuration_revision: 1,
            login_required: false,
            has_valid_session: false,
        },
        FakeAuthService::authenticated(),
    );
    let dashboard_handle = Rc::new(RefCell::new(None));
    let dashboard_capture = dashboard_handle.clone();
    let (_root, cx) = cx.add_window_view(move |window, cx| {
        let dashboard = cx.new(|cx| super::RocketmqDashboard::with_services(window, app_services, cx));
        dashboard_capture.replace(Some(dashboard.clone()));
        Root::new(dashboard, window, cx)
    });
    let dashboard = dashboard_handle
        .borrow_mut()
        .take()
        .expect("dirty draft dashboard entity");
    cx.update(|window, app| {
        dashboard.update(app, |dashboard, cx| {
            dashboard.navigate(AppRoute::OpsSettings, window, cx);
            dashboard
                .legacy_pages
                .ops
                .update(cx, |ops, cx| ops.mark_transport_dirty(cx));
        });
    });

    assert!(!cx.simulate_close());
    cx.update(|window, app| assert!(window.has_active_dialog(app)));
    cx.simulate_keystrokes("escape");
    cx.update(|_, app| {
        let dashboard = dashboard.read(app);
        assert!(dashboard.legacy_pages.ops.read(app).has_unsaved_transport());
    });
    cx.update(|_, app| {
        let ops = dashboard.read(app).legacy_pages.ops.clone();
        ops.update(app, |ops, cx| ops.discard_unsaved_transport(cx));
    });
    assert!(cx.simulate_close());
}

#[gpui::test]
fn invalidation_preserves_broker_sheet_closes_dialogs_and_success_preserves_ops_history(cx: &mut gpui::TestAppContext) {
    cx.update(gpui_component::init);
    let app_services = services(
        StartupSnapshot {
            configuration_revision: 1,
            login_required: false,
            has_valid_session: false,
        },
        FakeAuthService::authenticated(),
    );
    let dashboard_handle = Rc::new(RefCell::new(None));
    let dashboard_capture = dashboard_handle.clone();
    let (_root, cx) = cx.add_window_view(move |window, cx| {
        let dashboard = cx.new(|cx| super::RocketmqDashboard::with_services(window, app_services, cx));
        dashboard_capture.replace(Some(dashboard.clone()));
        Root::new(dashboard, window, cx)
    });
    let dashboard = dashboard_handle.borrow_mut().take().expect("dashboard entity");

    cx.update(|window, app| {
        dashboard.update(app, |dashboard, cx| {
            dashboard.navigate(AppRoute::OpsSettings, window, cx);
            dashboard.sensitive_feature_cache = SensitiveFeatureCache::with_entries(3);
            dashboard.legacy_pages.ops.update(cx, |ops, cx| {
                ops.set_recoverable_error_for_test(
                    UiError::new("Older recoverable OPS error.", UiErrorCode::Connection, true),
                    cx,
                );
            });
            dashboard.legacy_pages.proxy.update(cx, |proxy, cx| {
                proxy.set_recoverable_error_for_test(
                    UiError::new("Older recoverable Proxy error.", UiErrorCode::Connection, true),
                    cx,
                );
            });
        });
        window.open_sheet(app, |sheet, _, _| sheet.title("Scope details"));
        window.open_dialog(app, |dialog: Dialog, _, _| {
            dialog.title("Sensitive confirmation").alert()
        });
        window.push_notification(Notification::info("Old scope result"), app);
        assert!(window.has_active_sheet(app));
        assert!(window.has_active_dialog(app));
        assert!(!window.notifications(app).is_empty());

        dashboard.update(app, |dashboard, cx| {
            dashboard.handle_config_updated(
                ConfigUpdated {
                    revision: 2,
                    phase: ConfigUpdatePhase::Invalidated,
                    route_transition: ConfigRouteTransition::None,
                },
                window,
                cx,
            );
        });
        assert!(window.has_active_sheet(app));
        assert!(!window.has_active_dialog(app));
        assert!(window.notifications(app).is_empty());
    });
    cx.update(|window, app| {
        dashboard.update(app, |dashboard, cx| {
            assert_eq!(dashboard.history.current(), &AppRoute::OpsSettings);
            assert_eq!(dashboard.sensitive_feature_cache.entries, 0);
            assert!(dashboard.legacy_pages.ops.read(cx).has_recoverable_error());
            assert!(dashboard.legacy_pages.proxy.read(cx).has_recoverable_error());
            dashboard.handle_config_updated(
                ConfigUpdated {
                    revision: 2,
                    phase: ConfigUpdatePhase::Completed,
                    route_transition: ConfigRouteTransition::None,
                },
                window,
                cx,
            );
            assert_eq!(dashboard.history.current(), &AppRoute::OpsSettings);
            assert!(!dashboard.legacy_pages.ops.read(cx).has_recoverable_error());
            assert!(!dashboard.legacy_pages.proxy.read(cx).has_recoverable_error());
        });
    });
}

#[gpui::test]
fn dirty_navigation_confirm_restores_stable_focus_and_reopens_with_keyboard(cx: &mut gpui::TestAppContext) {
    cx.update(gpui_component::init);
    let app_services = services(
        StartupSnapshot {
            configuration_revision: 1,
            login_required: false,
            has_valid_session: false,
        },
        FakeAuthService::authenticated(),
    );
    let dashboard_handle = Rc::new(RefCell::new(None));
    let dashboard_capture = dashboard_handle.clone();
    let (root, cx) = cx.add_window_view(move |window, cx| {
        let dashboard = cx.new(|cx| super::RocketmqDashboard::with_services(window, app_services, cx));
        dashboard_capture.replace(Some(dashboard.clone()));
        Root::new(dashboard, window, cx)
    });
    let dashboard = dashboard_handle.borrow_mut().take().expect("dashboard entity");
    cx.simulate_resize(size(px(960.), px(640.)));
    cx.update(|window, app| {
        dashboard.update(app, |dashboard, cx| {
            dashboard.navigate(AppRoute::OpsSettings, window, cx);
            dashboard
                .legacy_pages
                .ops
                .update(cx, |ops, cx| ops.mark_transport_dirty(cx));
            dashboard.navigate(AppRoute::Proxy, window, cx);
        });
        assert!(window.has_active_dialog(app));
    });
    cx.draw(point(px(0.), px(0.)), size(px(960.), px(640.)), |_, _| root.clone());

    cx.simulate_keystrokes("escape");
    cx.update(|window, app| {
        assert!(!window.has_active_dialog(app));
        assert!(dashboard.read(app).dirty_confirmation_focus.is_focused(window));
    });
    cx.draw(point(px(0.), px(0.)), size(px(960.), px(640.)), |_, _| root.clone());
    cx.simulate_event(KeyUpEvent {
        keystroke: Keystroke::parse("enter").expect("valid Enter keystroke"),
    });
    cx.update(|window, app| assert!(window.has_active_dialog(app)));

    cx.simulate_keystrokes("escape");
    cx.draw(point(px(0.), px(0.)), size(px(960.), px(640.)), |_, _| root.clone());
    cx.simulate_event(KeyUpEvent {
        keystroke: Keystroke::parse("space").expect("valid Space keystroke"),
    });
    cx.update(|window, app| assert!(window.has_active_dialog(app)));
    cx.simulate_keystrokes("enter");
    cx.update(|_, app| {
        let dashboard = dashboard.read(app);
        assert_eq!(dashboard.history.current(), &AppRoute::Proxy);
        assert!(dashboard.pending_discard.is_none());
        assert!(!dashboard.legacy_pages.ops.read(app).has_unsaved_transport());
    });
}

#[gpui::test]
fn default_unconfigured_app_never_offers_sign_out_or_an_unusable_login(cx: &mut gpui::TestAppContext) {
    cx.update(gpui_component::init);
    let (dashboard, cx) = cx.add_window_view(super::RocketmqDashboard::new);

    assert_eq!(
        cx.read(|app| dashboard.read(app).startup_state.clone()),
        StartupState::Ready(ReadyScreen::MainShell)
    );
    assert!(!cx.read(|app| dashboard.read(app).can_sign_out()));
    assert_ne!(
        cx.read(|app| dashboard.read(app).history.current().clone()),
        AppRoute::Login
    );
}

#[gpui::test]
fn stale_startup_error_cannot_replace_the_newer_attempt(cx: &mut gpui::TestAppContext) {
    cx.update(gpui_component::init);
    let app_services = services(
        StartupSnapshot {
            configuration_revision: 0,
            login_required: false,
            has_valid_session: false,
        },
        FakeAuthService::authenticated(),
    );
    let dashboard_handle = Rc::new(RefCell::new(None));
    let dashboard_capture = dashboard_handle.clone();
    let (_root, cx) = cx.add_window_view(move |window, cx| {
        let dashboard = cx.new(|cx| super::RocketmqDashboard::with_services(window, app_services, cx));
        dashboard_capture.replace(Some(dashboard.clone()));
        gpui_component::Root::new(dashboard, window, cx)
    });
    let dashboard = dashboard_handle
        .borrow_mut()
        .take()
        .expect("test root retains the dashboard entity");

    cx.update(|window, app| {
        dashboard.update(app, |dashboard, cx| {
            let stale = StartupRequest {
                epoch: dashboard.startup_epoch,
                configuration_revision: dashboard.configuration_revision,
            };
            dashboard.start_bootstrap(window, cx);
            dashboard.finish_bootstrap(
                stale,
                Err(UiError::new(
                    "An older startup attempt failed.",
                    UiErrorCode::Configuration,
                    true,
                )),
                window,
                cx,
            );

            assert!(matches!(dashboard.startup_state, StartupState::Booting));
            assert!(dashboard.startup_task.is_some());
            let stale_revision = StartupRequest {
                epoch: dashboard.startup_epoch,
                configuration_revision: dashboard.configuration_revision,
            };
            dashboard.configuration_revision = dashboard.configuration_revision.saturating_add(1);
            dashboard.finish_bootstrap(
                stale_revision,
                Err(UiError::new(
                    "A configuration revision superseded this startup error.",
                    UiErrorCode::Configuration,
                    true,
                )),
                window,
                cx,
            );
            assert!(matches!(dashboard.startup_state, StartupState::Booting));
            let _ = window;
        });
    });
}

#[gpui::test]
fn login_success_clears_the_stable_password_input_before_entering_the_shell(cx: &mut gpui::TestAppContext) {
    cx.update(gpui_component::init);
    let app_services = services(
        StartupSnapshot {
            configuration_revision: 1,
            login_required: true,
            has_valid_session: false,
        },
        FakeAuthService::authenticated(),
    );
    let captured = Rc::new(RefCell::new(None));
    let capture = captured.clone();
    let (_root, cx) = cx.add_window_view(move |window, cx| {
        let dashboard = cx.new(|cx| super::RocketmqDashboard::with_services(window, app_services, cx));
        capture.replace(Some(dashboard.clone()));
        gpui_component::Root::new(dashboard, window, cx)
    });
    let dashboard = captured.borrow_mut().take().unwrap();

    let password_entity = cx.update(|window, app| {
        dashboard.update(app, |dashboard, cx| {
            let password_entity = dashboard.login.password_entity_id();
            dashboard.login.set_values("operator", "secret-password", window, cx);

            dashboard.submit_login(window, cx);
            password_entity
        })
    });
    cx.run_until_parked();
    cx.update(|_, app| {
        dashboard.update(app, |dashboard, cx| {
            assert_eq!(dashboard.login.password_entity_id(), password_entity);
            let (username, password) = dashboard.login.values(cx);
            assert_eq!(username, "operator");
            assert!(password.is_empty());
            assert!(dashboard.session.is_authenticated());
            assert_eq!(dashboard.startup_state, StartupState::Ready(ReadyScreen::MainShell));
            assert_eq!(dashboard.history.current(), &AppRoute::Dashboard);
        });
    });
}

#[gpui::test]
fn login_failure_preserves_username_and_clears_password(cx: &mut gpui::TestAppContext) {
    cx.update(gpui_component::init);
    let app_services = services(
        StartupSnapshot {
            configuration_revision: 1,
            login_required: true,
            has_valid_session: false,
        },
        FakeAuthService::failed(UiError::new(
            "Authentication was rejected.",
            UiErrorCode::Authentication,
            false,
        )),
    );
    let dashboard_handle = Rc::new(RefCell::new(None));
    let dashboard_capture = dashboard_handle.clone();
    let (_root, cx) = cx.add_window_view(move |window, cx| {
        let dashboard = cx.new(|cx| super::RocketmqDashboard::with_services(window, app_services, cx));
        dashboard_capture.replace(Some(dashboard.clone()));
        gpui_component::Root::new(dashboard, window, cx)
    });
    let dashboard = dashboard_handle
        .borrow_mut()
        .take()
        .expect("test root retains the dashboard entity");

    cx.update(|window, app| {
        dashboard.update(app, |dashboard, cx| {
            dashboard.login.set_values("operator", "secret-password", window, cx);

            dashboard.submit_login(window, cx);
        });
    });
    cx.run_until_parked();
    cx.update(|_, app| {
        dashboard.update(app, |dashboard, cx| {
            let (username, password) = dashboard.login.values(cx);
            assert_eq!(username, "operator");
            assert!(password.is_empty());
            assert!(!dashboard.session.is_authenticated());
            assert_eq!(dashboard.startup_state, StartupState::Ready(ReadyScreen::Login));
        });
    });
}

#[gpui::test]
fn sign_out_clears_history_sensitive_state_and_rebuilds_page_entities(cx: &mut gpui::TestAppContext) {
    cx.update(gpui_component::init);
    let app_services = services(
        StartupSnapshot {
            configuration_revision: 1,
            login_required: true,
            has_valid_session: true,
        },
        FakeAuthService::authenticated(),
    );
    let capture = Rc::new(RefCell::new(None));
    let captured = capture.clone();
    let (_root, cx) = cx.add_window_view(move |window, cx| {
        let dashboard = cx.new(|cx| super::RocketmqDashboard::with_services(window, app_services, cx));
        captured.replace(Some(dashboard.clone()));
        Root::new(dashboard, window, cx)
    });
    let dashboard = capture.borrow_mut().take().unwrap();

    cx.update(|window, app| {
        dashboard.update(app, |dashboard, cx| {
            let old_page_entities = dashboard.legacy_pages.entity_ids();
            let password_entity = dashboard.login.password_entity_id();
            dashboard.history.navigate(AppRoute::Brokers);
            dashboard.history.navigate(AppRoute::Topics);
            dashboard.sensitive_feature_cache = SensitiveFeatureCache::with_entries(2);
            dashboard.login.set_values("operator", "session-secret", window, cx);

            dashboard.sign_out(window, cx);

            assert_eq!(dashboard.login.password_entity_id(), password_entity);
            assert!(dashboard.login.values(cx).1.is_empty());
            assert!(!dashboard.session.is_authenticated());
            assert_eq!(dashboard.sensitive_feature_cache.entries, 0);
            assert_eq!(dashboard.history.current(), &AppRoute::Login);
            assert_eq!(dashboard.history.back(), None);
            assert_eq!(dashboard.history.forward(), None);
            for (old_entity, new_entity) in old_page_entities.into_iter().zip(dashboard.legacy_pages.entity_ids()) {
                assert_ne!(old_entity, new_entity);
            }
            assert_eq!(dashboard.startup_state, StartupState::Ready(ReadyScreen::Login));
        });
    });
}

#[gpui::test]
fn dlq_route_and_manual_group_reload_never_query_proxy_and_resume_in_nameserver_scope(cx: &mut gpui::TestAppContext) {
    use crate::services::{
        ConfigMutation, consumers::test_support::FakeConsumerBackend, dlq::test_support::group_inventory,
    };
    use rocketmq_dashboard_common::{ConnectionScope, ConsumerQueryScope};
    cx.update(gpui_component::init);
    let directory = tempfile::tempdir().unwrap();
    let config_path = directory.path().join("config.json");
    std::fs::write(
        &config_path,
        serde_json::to_vec(&DesktopConfig {
            schema_version: 1,
            nameservers: vec!["one:9876".into()],
            current_nameserver: Some("one:9876".into()),
            proxies: vec!["proxy:8080".into()],
            current_proxy: Some("proxy:8080".into()),
            scope: ConnectionScope::Proxy,
            ..DesktopConfig::default()
        })
        .unwrap(),
    )
    .unwrap();
    let runtime = RuntimeOwner::plan(RuntimeConfig::for_parallelism("dlq-route-scope", 1))
        .unwrap()
        .with_memory_limit(ProcessMemoryLimit::configured(256 * 1024 * 1024).unwrap())
        .build()
        .unwrap();
    let consumers = Arc::new(FakeConsumerBackend::default());
    let store = DesktopConfigStore::new(config_path, runtime.root_context().component("storage"));
    let application = runtime.root_context().component("application");
    let services = AppServices::desktop_with_fake_provider(
        store.clone(),
        DesktopAuthState::new(Arc::new(MapEnvironment::new([]))),
        application.clone(),
        runtime.root_context().component("history"),
        runtime.root_context().component("monitor"),
    )
    .with_consumer_backend(consumers.clone());
    let (completion, completed) = std::sync::mpsc::channel();
    let view_services = services.clone().with_runtime_completion(completion);
    let capture = Rc::new(RefCell::new(None));
    let captured = capture.clone();
    let (root, cx) = cx.add_window_view(move |window, cx| {
        let dashboard = cx.new(|cx| super::RocketmqDashboard::with_services(window, view_services, cx));
        captured.replace(Some(dashboard.clone()));
        Root::new(dashboard, window, cx)
    });
    let dashboard = capture.borrow_mut().take().unwrap();
    assert_eq!(next_owned_completion(&completed), "gpui-bootstrap");
    cx.run_until_parked();
    cx.simulate_resize(size(px(1440.), px(900.)));
    cx.update(|window, app| {
        dashboard.update(app, |dashboard, cx| {
            dashboard.navigate(AppRoute::DlqMessages, window, cx)
        })
    });
    for _ in 0..2 {
        cx.draw(point(px(0.), px(0.)), size(px(1440.), px(900.)), |_, _| root.clone());
    }
    assert!(cx.debug_bounds("dlq-groups-status").is_some());
    assert!(cx.debug_bounds("topbar-scope").is_some());
    assert!(
        consumers.calls().inventory.is_empty(),
        "route entry must not discover through Proxy"
    );
    let refresh = cx.debug_bounds("dlq-groups-refresh").unwrap();
    cx.simulate_click(refresh.center(), gpui::Modifiers::default());
    cx.run_until_parked();
    assert!(
        consumers.calls().inventory.is_empty(),
        "manual refresh must not discover through Proxy"
    );
    // The page says why it is empty and leads to the settings.
    assert!(cx.debug_bounds("scope-notice").is_some());
    let open = cx.debug_bounds("scope-notice-open").unwrap();
    cx.simulate_click(open.center(), gpui::Modifiers::default());
    cx.run_until_parked();
    cx.read(|app| assert_eq!(dashboard.read(app).current_page_capability(), PageCapability::Proxy));
    let (progress, mut events) = tokio::sync::mpsc::unbounded_channel();
    runtime
        .block_on(services.mutate_with_progress(ConfigMutation::UseNameServer, progress))
        .unwrap();
    assert_eq!(services.connection_state().config.scope, ConnectionScope::NameServer);
    consumers.queue_inventory(Ok(group_inventory()));
    cx.update(|window, app| {
        dashboard.update(app, |dashboard, cx| {
            while let Ok(event) = events.try_recv() {
                dashboard.handle_config_updated(event, window, cx);
            }
            dashboard.navigate(AppRoute::Dashboard, window, cx);
            dashboard.navigate(AppRoute::DlqMessages, window, cx);
        })
    });
    cx.run_until_parked();
    assert_eq!(next_owned_completion(&completed), "gpui-service-consumer-inventory");
    assert_eq!(consumers.calls().inventory.len(), 1);
    assert_eq!(
        consumers.calls().inventory[0].query_scope,
        ConsumerQueryScope::Configured
    );
    assert_eq!(
        consumers.calls().inventory[0].revision,
        services.connection_state().config.revision
    );
    runtime.block_on(async {
        assert!(
            application
                .task_group()
                .shutdown(std::time::Duration::from_secs(5))
                .await
                .is_healthy()
        );
        store.close().await.unwrap();
    });
    let shutdown = runtime.shutdown_runtime_blocking().unwrap();
    assert!(shutdown.is_healthy(), "{shutdown:?}");
}
#[gpui::test]
fn topology_route_is_lazy_and_real_entity_control_prefills_the_producer_workspace(cx: &mut gpui::TestAppContext) {
    use crate::services::{consumers::test_support::FakeConsumerBackend, topology::test_support::FakeTopologyBackend};
    cx.update(gpui_component::init);
    let backend = Arc::new(FakeTopologyBackend::default());
    let consumers = Arc::new(FakeConsumerBackend::default());
    let app_services = services(
        StartupSnapshot {
            configuration_revision: 0,
            login_required: false,
            has_valid_session: false,
        },
        FakeAuthService::authenticated(),
    )
    .with_topology_backend(backend.clone())
    .with_consumer_backend(consumers.clone());
    let capture = Rc::new(RefCell::new(None));
    let captured = capture.clone();
    let (root, cx) = cx.add_window_view(move |window, cx| {
        let dashboard = cx.new(|cx| super::RocketmqDashboard::with_services(window, app_services, cx));
        captured.replace(Some(dashboard.clone()));
        Root::new(dashboard, window, cx)
    });
    let dashboard = capture.borrow_mut().take().unwrap();
    cx.deactivate_window();
    cx.update(|window, _| window.activate_window());
    cx.run_until_parked();
    assert!(backend.calls().is_empty(), "hidden Topology must not query");
    cx.simulate_resize(size(px(1440.), px(900.)));
    cx.update(|window, app| dashboard.update(app, |dashboard, cx| dashboard.navigate(AppRoute::Topology, window, cx)));
    cx.run_until_parked();
    for _ in 0..2 {
        cx.draw(point(px(0.), px(0.)), size(px(1440.), px(900.)), |_, _| root.clone());
    }
    assert_eq!(backend.calls().len(), 6);
    assert!(cx.debug_bounds("topology-workspace").is_some());
    let topology = cx.read(|app| dashboard.read(app).legacy_pages.topology.clone());
    let picker = cx.debug_bounds("topology-node-picker").unwrap();
    cx.simulate_click(picker.center(), gpui::Modifiers::default());
    cx.simulate_input("producer-a");
    cx.run_until_parked();
    cx.simulate_keystrokes("down enter");
    cx.run_until_parked();
    for _ in 0..2 {
        cx.draw(point(px(0.), px(0.)), size(px(1440.), px(900.)), |_, _| root.clone());
    }
    let open = cx.debug_bounds("topology-open-entity").unwrap();
    cx.simulate_click(open.center(), gpui::Modifiers::default());
    cx.run_until_parked();
    cx.read(|app| {
        let dashboard = dashboard.read(app);
        assert_eq!(dashboard.history.current(), &AppRoute::Producers);
        let (topic, group) = dashboard.legacy_pages.producers.read(app).query_inputs_for_test();
        assert!(topic.read(app).value().is_empty());
        assert_eq!(group.read(app).value().as_ref(), "producer-a");
    });
    assert!(consumers.calls().producer_connections.is_empty());
    cx.update(|window, app| dashboard.update(app, |dashboard, cx| dashboard.sign_out(window, cx)));
    cx.run_until_parked();
    cx.read(|app| {
        let store = &topology.read(app).store;
        assert!(store.cache.snapshot().is_none() && store.layout.edges.is_empty() && store.selection.is_none());
    });
}
#[gpui::test]
fn app_route_mapping_uses_current_page_capabilities(cx: &mut gpui::TestAppContext) {
    cx.update(gpui_component::init);
    let app_services = services(
        StartupSnapshot {
            configuration_revision: 1,
            login_required: false,
            has_valid_session: false,
        },
        FakeAuthService::authenticated(),
    );
    let (dashboard, cx) =
        cx.add_window_view(move |window, cx| super::RocketmqDashboard::with_services(window, app_services, cx));

    cx.update(|_, app| {
        dashboard.update(app, |dashboard, cx| {
            assert_eq!(dashboard.current_page_capability(), PageCapability::Dashboard);
            dashboard.history.navigate(AppRoute::Brokers);
            assert_eq!(dashboard.current_page_capability(), PageCapability::Brokers);
            dashboard.history.navigate(AppRoute::OpsSettings);
            assert_eq!(dashboard.current_page_capability(), PageCapability::OpsSettings);
            cx.notify();
        });
    });
}

#[gpui::test]
fn production_message_and_dlq_routes_have_no_sample_or_implicit_query_through_navigation_and_relogin(
    cx: &mut gpui::TestAppContext,
) {
    cx.update(gpui_component::init);
    let fake = Arc::new(FakeDashboardBrokerOperations::default());
    let app_services = services(
        StartupSnapshot {
            configuration_revision: 1,
            login_required: true,
            has_valid_session: true,
        },
        FakeAuthService::authenticated(),
    )
    .with_dashboard_broker_operations(fake.clone());
    let capture = Rc::new(RefCell::new(None));
    let capture_dashboard = capture.clone();
    let (root, cx) = cx.add_window_view(move |window, cx| {
        let dashboard = cx.new(|cx| super::RocketmqDashboard::with_services(window, app_services, cx));
        capture_dashboard.replace(Some(dashboard.clone()));
        Root::new(dashboard, window, cx)
    });
    let dashboard = capture.borrow_mut().take().expect("dashboard entity");
    cx.run_until_parked();
    cx.simulate_resize(size(px(1440.), px(900.)));

    cx.update(|window, app| {
        dashboard.update(app, |dashboard, cx| {
            dashboard.navigate(AppRoute::OpsSettings, window, cx);
            dashboard.navigate(AppRoute::Messages, window, cx);
        });
    });
    cx.draw(point(px(0.), px(0.)), size(px(1440.), px(900.)), |_, _| root.clone());
    assert!(cx.debug_bounds("messages-workspace").is_some());

    let back = cx.debug_bounds("go-back").expect("Back button");
    cx.simulate_click(back.center(), gpui::Modifiers::default());
    cx.run_until_parked();
    cx.update(|_, app| {
        assert_eq!(dashboard.read(app).history.current(), &AppRoute::OpsSettings);
        assert_eq!(
            dashboard.read(app).current_page_capability(),
            PageCapability::OpsSettings
        );
    });
    cx.draw(point(px(0.), px(0.)), size(px(1440.), px(900.)), |_, _| root.clone());

    let forward = cx.debug_bounds("go-forward").expect("Forward button");
    cx.simulate_click(forward.center(), gpui::Modifiers::default());
    cx.run_until_parked();
    cx.update(|_, app| assert_eq!(dashboard.read(app).history.current(), &AppRoute::Messages));
    cx.draw(point(px(0.), px(0.)), size(px(1440.), px(900.)), |_, _| root.clone());
    assert!(cx.debug_bounds("messages-workspace").is_some());
    cx.update(|_, app| {
        assert_eq!(dashboard.read(app).current_page_capability(), PageCapability::Messages);
        let messages = dashboard.read(app).legacy_pages.messages.read(app);
        assert!(messages.search_is_idle());
    });

    cx.update(|window, app| {
        dashboard.update(app, |dashboard, cx| {
            dashboard.sign_out(window, cx);
            dashboard.login.set_values("operator", "password", window, cx);
        });
    });
    cx.draw(point(px(0.), px(0.)), size(px(1440.), px(900.)), |_, _| root.clone());
    let submit = cx.debug_bounds("login-submit").expect("Sign in button");
    cx.simulate_click(submit.center(), gpui::Modifiers::default());
    cx.run_until_parked();
    cx.update(|_, app| assert!(dashboard.read(app).session.is_authenticated()));

    let call_count = || {
        let calls = fake.calls();
        calls.overview_revisions.len()
            + calls.topic_current_revisions.len()
            + calls.broker_current_revisions.len()
            + calls.topic_history.len()
            + calls.broker_history.len()
            + calls.inventory_revisions.len()
            + calls.runtime.len()
            + calls.config.len()
            + calls.patches.len()
    };
    let before_message_workspaces = call_count();
    cx.update(|window, app| {
        dashboard.update(app, |dashboard, cx| {
            dashboard.navigate(AppRoute::DlqMessages, window, cx)
        })
    });
    cx.draw(point(px(0.), px(0.)), size(px(1440.), px(900.)), |_, _| root.clone());
    assert!(cx.debug_bounds("dlq-workspace").is_some());
    cx.read(|app| {
        assert_eq!(
            dashboard.read(app).current_page_capability(),
            PageCapability::DlqMessages
        );
        assert!(dashboard.read(app).legacy_pages.dlq.read(app).query_is_idle());
    });
    cx.update(|window, app| {
        dashboard.update(app, |dashboard, cx| {
            dashboard.navigate(AppRoute::MessageTrace, window, cx)
        });
    });
    cx.draw(point(px(0.), px(0.)), size(px(1440.), px(900.)), |_, _| root.clone());
    cx.run_until_parked();
    assert!(cx.debug_bounds("message-trace-workspace").is_some());
    assert!(cx.debug_bounds("trace-find").is_some());
    cx.read(|app| {
        assert_eq!(
            dashboard.read(app).current_page_capability(),
            PageCapability::MessageTrace
        );
        assert!(dashboard.read(app).legacy_pages.message_trace.read(app).query_is_idle());
    });
    assert_eq!(
        call_count(),
        before_message_workspaces,
        "Message workspace navigation must not query Dashboard or Broker resources"
    );
}

#[gpui::test]
fn ops_and_proxy_product_pages_render_at_the_960_drawer_breakpoint(cx: &mut gpui::TestAppContext) {
    cx.update(gpui_component::init);
    cx.update(|cx| crate::theme::apply(gpui_component::ThemeMode::Dark, cx));
    let app_services = services(
        StartupSnapshot {
            configuration_revision: 1,
            login_required: false,
            has_valid_session: false,
        },
        FakeAuthService::authenticated(),
    );
    let dashboard_handle = Rc::new(RefCell::new(None));
    let dashboard_capture = dashboard_handle.clone();
    let (root, cx) = cx.add_window_view(move |window, cx| {
        let dashboard = cx.new(|cx| super::RocketmqDashboard::with_services(window, app_services, cx));
        dashboard_capture.replace(Some(dashboard.clone()));
        Root::new(dashboard, window, cx)
    });
    let dashboard = dashboard_handle
        .borrow_mut()
        .take()
        .expect("test root retains the dashboard entity");
    cx.run_until_parked();
    cx.simulate_resize(size(px(960.), px(640.)));

    cx.update(|window, app| {
        dashboard.update(app, |dashboard, cx| {
            dashboard.navigate(AppRoute::OpsSettings, window, cx)
        });
    });
    cx.draw(point(px(0.), px(0.)), size(px(960.), px(640.)), |_, _| root.clone());
    cx.update(|window, app| {
        dashboard.update(app, |dashboard, cx| dashboard.navigate(AppRoute::Proxy, window, cx));
    });
    cx.draw(point(px(0.), px(0.)), size(px(960.), px(640.)), |_, _| root.clone());
    cx.update(|_, app| assert_eq!(dashboard.read(app).current_page_capability(), PageCapability::Proxy));
}

#[gpui::test]
fn fullscreen_button_supports_keyboard_startup_and_shell_without_changing_overlay_escape(
    cx: &mut gpui::TestAppContext,
) {
    cx.update(gpui_component::init);
    let capture = Rc::new(RefCell::new(None));
    let capture_dashboard = capture.clone();
    let (root, cx) = cx.add_window_view(move |window, cx| {
        let dashboard = cx.new(|cx| super::RocketmqDashboard::new(window, cx));
        capture_dashboard.replace(Some(dashboard.clone()));
        Root::new(dashboard, window, cx)
    });
    let dashboard = capture.borrow_mut().take().unwrap();
    cx.run_until_parked();
    cx.simulate_resize(size(px(960.), px(640.)));
    cx.update(|window, app| {
        dashboard.update(app, |dashboard, cx| {
            dashboard.startup_state = StartupState::Booting;
            cx.notify();
        });
        window.activate_window();
        window.blur();
        window.toggle_fullscreen();
    });
    cx.draw(point(px(0.), px(0.)), size(px(960.), px(640.)), |_, _| root.clone());
    // Commit the startup frame before traversing its tab stops in the in-memory window.
    // The theme button precedes the fullscreen button.
    cx.simulate_keystrokes("tab");
    cx.update(|window, _| {
        window.focus_next();
        window.focus_next();
    });
    cx.draw(point(px(0.), px(0.)), size(px(960.), px(640.)), |_, _| root.clone());
    cx.simulate_keystrokes("enter");
    cx.simulate_event(KeyUpEvent {
        keystroke: Keystroke::parse("enter").unwrap(),
    });
    cx.update(|window, app| {
        assert!(
            !window.is_fullscreen(),
            "The startup button accepts Enter after keyboard focus traversal"
        );
        dashboard.update(app, |dashboard, cx| {
            dashboard.startup_state = StartupState::Ready(ReadyScreen::MainShell);
            cx.notify();
        });
    });
    cx.draw(point(px(0.), px(0.)), size(px(960.), px(640.)), |_, _| root.clone());
    let toggle = cx.debug_bounds("toggle-fullscreen").unwrap();
    cx.simulate_click(toggle.center(), gpui::Modifiers::default());
    cx.update(|window, app| {
        assert!(window.is_fullscreen());
        window.open_dialog(app, |dialog: Dialog, _, _| dialog.title("Fullscreen dialog").alert());
    });
    cx.draw(point(px(0.), px(0.)), size(px(960.), px(640.)), |_, _| root.clone());
    cx.simulate_keystrokes("escape");
    cx.update(|window, app| {
        assert!(!window.has_active_dialog(app));
        assert!(window.is_fullscreen());
        window.open_sheet(app, |sheet, _, _| sheet.title("Fullscreen sheet"));
    });
    cx.draw(point(px(0.), px(0.)), size(px(960.), px(640.)), |_, _| root.clone());
    cx.simulate_keystrokes("escape");
    cx.update(|window, app| {
        assert!(!window.has_active_sheet(app));
        assert!(window.is_fullscreen());
    });
    cx.draw(point(px(0.), px(0.)), size(px(960.), px(640.)), |_, _| root.clone());
    let toggle = cx.debug_bounds("toggle-fullscreen").unwrap();
    cx.simulate_click(toggle.center(), gpui::Modifiers::default());
    cx.update(|window, _| assert!(!window.is_fullscreen()));
}

#[gpui::test]
fn root_owned_sheet_notification_and_dialog_layers_render_and_handle_input(cx: &mut gpui::TestAppContext) {
    cx.update(gpui_component::init);
    cx.update(|cx| crate::theme::apply(gpui_component::ThemeMode::Dark, cx));
    let dashboard_handle = Rc::new(RefCell::new(None));
    let dashboard_capture = dashboard_handle.clone();
    let (root, cx) = cx.add_window_view(move |window, cx| {
        let dashboard = cx.new(|cx| super::RocketmqDashboard::new(window, cx));
        dashboard_capture.replace(Some(dashboard.clone()));
        Root::new(dashboard, window, cx)
    });
    let _dashboard = dashboard_handle
        .borrow_mut()
        .take()
        .expect("test root retains the dashboard entity");

    cx.update(|window, app| {
        window.open_sheet(app, |sheet, _, _| sheet.title("Navigation"));
        assert!(window.has_active_sheet(app));
    });
    cx.draw(point(px(0.), px(0.)), size(px(1024.), px(640.)), |_, _| root.clone());
    cx.simulate_keystrokes("escape");
    cx.update(|window, app| {
        assert!(!window.has_active_sheet(app));
        window.open_dialog(app, |dialog: Dialog, _, _| dialog.title("Confirm").alert());
        assert!(window.has_active_dialog(app));
    });
    cx.draw(point(px(0.), px(0.)), size(px(1024.), px(640.)), |_, _| root.clone());
    cx.simulate_keystrokes("enter");
    cx.update(|window, app| {
        assert!(!window.has_active_dialog(app));
        window.push_notification(Notification::info("Configuration requires attention."), app);
        assert_eq!(window.notifications(app).len(), 1);
        assert!(Root::render_notification_layer(window, app).is_some());
    });
    cx.draw(point(px(0.), px(0.)), size(px(1024.), px(640.)), |_, _| root.clone());
}

#[gpui::test]
fn navigation_trigger_restores_focus_after_drawer_close_and_reopens_with_keyboard(cx: &mut gpui::TestAppContext) {
    cx.update(gpui_component::init);
    cx.update(|cx| crate::theme::apply(gpui_component::ThemeMode::Dark, cx));
    let dashboard_handle = Rc::new(RefCell::new(None));
    let dashboard_capture = dashboard_handle.clone();
    let (root, cx) = cx.add_window_view(move |window, cx| {
        let dashboard = cx.new(|cx| super::RocketmqDashboard::new(window, cx));
        dashboard_capture.replace(Some(dashboard.clone()));
        Root::new(dashboard, window, cx)
    });
    let dashboard = dashboard_handle
        .borrow_mut()
        .take()
        .expect("test root retains the dashboard entity");

    cx.simulate_resize(size(px(960.), px(640.)));
    cx.draw(point(px(0.), px(0.)), size(px(960.), px(640.)), |_, _| root.clone());
    cx.simulate_click(point(px(32.), px(28.)), gpui::Modifiers::default());
    cx.update(|window, app| assert!(window.has_active_sheet(app)));

    cx.draw(point(px(0.), px(0.)), size(px(960.), px(640.)), |_, _| root.clone());
    cx.simulate_keystrokes("escape");
    cx.update(|window, app| {
        assert!(!window.has_active_sheet(app));
        assert!(dashboard.read(app).navigation_trigger_focus.tab_stop);
        assert!(dashboard.read(app).navigation_trigger_focus.is_focused(window));
    });

    cx.draw(point(px(0.), px(0.)), size(px(960.), px(640.)), |_, _| root.clone());
    cx.simulate_event(KeyUpEvent {
        keystroke: Keystroke::parse("enter").expect("enter is a valid GPUI keystroke"),
    });
    cx.update(|window, app| assert!(window.has_active_sheet(app)));

    cx.draw(point(px(0.), px(0.)), size(px(960.), px(640.)), |_, _| root.clone());
    cx.simulate_keystrokes("escape");
    cx.draw(point(px(0.), px(0.)), size(px(960.), px(640.)), |_, _| root.clone());
    cx.simulate_event(KeyUpEvent {
        keystroke: Keystroke::parse("space").expect("space is a valid GPUI keystroke"),
    });
    cx.update(|window, app| assert!(window.has_active_sheet(app)));
}

#[test]
fn sign_out_cleanup_contract_clears_sensitive_feature_cache() {
    let mut cache = SensitiveFeatureCache::with_entries(3);
    cache.clear();

    assert_eq!(cache.entries, 0);
}

#[gpui::test]
fn audit_production_route_environment_progress_and_signout_clear_protected_rows_and_details(
    cx: &mut gpui::TestAppContext,
) {
    use crate::features::audit::tests::Fixture;
    use crate::services::ConfigMutation;

    let fixture = Fixture::new(true);
    fixture.seed(70);
    fixture.sign_in("operator", "test-password").unwrap();
    let (sender, completion) = std::sync::mpsc::channel();
    let app_services = fixture.services.clone().with_runtime_completion(sender);
    cx.update(gpui_component::init);
    let capture = Rc::new(RefCell::new(None));
    let captured = capture.clone();
    let (root, cx) = cx.add_window_view(move |window, cx| {
        let dashboard = cx.new(|cx| super::RocketmqDashboard::with_services(window, app_services, cx));
        captured.replace(Some(dashboard.clone()));
        Root::new(dashboard, window, cx)
    });
    let dashboard = capture.borrow_mut().take().unwrap();
    assert_eq!(next_owned_completion(&completion), "gpui-bootstrap");
    cx.run_until_parked();
    cx.update(|window, app| dashboard.update(app, |view, cx| view.navigate(AppRoute::Audit, window, cx)));
    cx.run_until_parked();
    let mut audit = cx.read(|app| dashboard.read(app).legacy_pages.audit.clone());
    crate::features::audit::tests::wait_for_audit_read(&completion, cx);
    assert_eq!(cx.read(|app| audit.read(app).retained_record_count()), 25);
    cx.simulate_resize(size(px(1200.), px(900.)));
    for _ in 0..2 {
        cx.draw(point(px(0.), px(0.)), size(px(1200.), px(900.)), |_, _| root.clone());
    }
    let open = cx.debug_bounds("audit-open-0").unwrap();
    cx.simulate_click(open.center(), gpui::Modifiers::default());
    cx.run_until_parked();
    crate::features::audit::tests::settle_audit_read(&audit, &completion, cx);
    assert!(cx.read(|app| audit.read(app).has_detail()));
    let (progress, mut events) = tokio::sync::mpsc::unbounded_channel();
    fixture
        .runtime
        .block_on(
            fixture
                .services
                .mutate_with_progress(ConfigMutation::CreateEnvironment("Audit staging".into()), progress),
        )
        .unwrap();
    while let Ok(event) = events.try_recv() {
        cx.update(|window, app| dashboard.update(app, |view, cx| view.handle_config_updated(event, window, cx)));
    }
    cx.run_until_parked();
    assert_ne!(
        fixture.services.connection_state().environments.unwrap().active_id,
        fixture.active
    );
    assert_eq!(cx.read(|app| audit.read(app).retained_record_count()), 0);
    assert!(!cx.read(|app| audit.read(app).has_detail()));
    assert!(!cx.update(|window, app| window.has_active_sheet(app)));
    cx.update(|window, app| {
        dashboard.update(app, |view, cx| {
            assert_eq!(view.history.current(), &AppRoute::Login);
            view.login.set_values("operator", "test-password", window, cx);
            view.submit_login(window, cx);
        })
    });
    cx.run_until_parked();
    assert_eq!(next_owned_completion(&completion), "gpui-authenticate");
    cx.run_until_parked();
    let (progress, mut events) = tokio::sync::mpsc::unbounded_channel();
    fixture
        .runtime
        .block_on(
            fixture
                .services
                .mutate_with_progress(ConfigMutation::SwitchEnvironment(fixture.active.clone()), progress),
        )
        .unwrap();
    while let Ok(event) = events.try_recv() {
        cx.update(|window, app| dashboard.update(app, |view, cx| view.handle_config_updated(event, window, cx)));
    }
    cx.run_until_parked();
    cx.update(|window, app| {
        dashboard.update(app, |view, cx| {
            assert_eq!(view.history.current(), &AppRoute::Login);
            view.login.set_values("operator", "test-password", window, cx);
            view.submit_login(window, cx);
        })
    });
    cx.run_until_parked();
    assert_eq!(next_owned_completion(&completion), "gpui-authenticate");
    cx.run_until_parked();
    cx.update(|window, app| dashboard.update(app, |view, cx| view.navigate(AppRoute::Audit, window, cx)));
    audit = cx.read(|app| dashboard.read(app).legacy_pages.audit.clone());
    crate::features::audit::tests::settle_audit_read(&audit, &completion, cx);
    assert!(cx.read(|app| audit.read(app).retained_record_count()) >= 25);
    for _ in 0..2 {
        cx.draw(point(px(0.), px(0.)), size(px(1200.), px(900.)), |_, _| root.clone());
    }
    let next = cx.debug_bounds("audit-next").unwrap();
    cx.simulate_click(next.center(), gpui::Modifiers::default());
    cx.run_until_parked();
    crate::features::audit::tests::settle_audit_read(&audit, &completion, cx);
    let (query_started, query_release) = cx.update(|_, app| audit.update(app, |view, _| view.hold_next_query()));
    for _ in 0..2 {
        cx.draw(point(px(0.), px(0.)), size(px(1200.), px(900.)), |_, _| root.clone());
    }
    let next = cx.debug_bounds("audit-next").unwrap();
    cx.simulate_click(next.center(), gpui::Modifiers::default());
    cx.run_until_parked();
    crate::features::audit::tests::wait_for_audit_read(&completion, cx);
    fixture.runtime.block_on(async {
        tokio::time::timeout(std::time::Duration::from_secs(5), query_started)
            .await
            .unwrap()
            .unwrap();
    });
    assert_eq!(cx.read(|app| audit.read(app).retained_record_count()), 50);
    for _ in 0..2 {
        cx.draw(point(px(0.), px(0.)), size(px(1200.), px(900.)), |_, _| root.clone());
    }
    let open = cx.debug_bounds("audit-open-0").unwrap();
    cx.simulate_click(open.center(), gpui::Modifiers::default());
    cx.run_until_parked();
    crate::features::audit::tests::settle_audit_detail(&audit, cx);
    assert!(cx.read(|app| audit.read(app).has_detail()));
    let topology = cx.read(|app| dashboard.read(app).legacy_pages.topology.clone());
    let topology_context = fixture.services.topology_context();
    let topology_time = crate::services::topology::now_ms().unwrap();
    cx.update(|_, app| {
        topology.update(app, |view, _| {
            view.store.apply(rocketmq_dashboard_common::TopologySnapshot {
                context: topology_context,
                generated_at_ms: topology_time,
                layers: std::collections::BTreeMap::from([(
                    rocketmq_dashboard_common::TopologySource::Brokers,
                    crate::services::topology::test_support::layer(
                        rocketmq_dashboard_common::TopologySource::Brokers,
                        topology_time,
                    ),
                )]),
            });
            view.store.select(rocketmq_dashboard_common::TopologyNodeId::Broker(
                crate::services::topology::test_support::broker("a"),
            ));
        })
    });
    assert!(cx.read(|app| topology.read(app).store.selection.is_some()));
    let (logout_started, logout_release) = fixture.services.hold_next_audit_terminal();
    cx.update(|window, app| dashboard.update(app, |view, cx| view.request_sign_out(window, cx)));
    cx.draw(point(px(0.), px(0.)), size(px(1200.), px(900.)), |_, _| root.clone());
    let confirm = cx.debug_bounds("confirm-dialog-ok").unwrap();
    cx.simulate_click(confirm.center(), gpui::Modifiers::default());
    assert_eq!(
        cx.read(|app| audit.read(app).retained_record_count()),
        0,
        "Confirmation must clear cached records before logout persistence completes"
    );
    cx.read(|app| {
        let store = &topology.read(app).store;
        assert!(store.cache.snapshot().is_none() && store.layout.edges.is_empty() && store.selection.is_none());
    });
    assert!(!cx.read(|app| audit.read(app).has_detail()));
    let _ = query_release.send(());
    cx.run_until_parked();
    fixture.runtime.block_on(async {
        tokio::time::timeout(std::time::Duration::from_secs(5), logout_started)
            .await
            .unwrap()
            .unwrap();
    });
    assert!(!fixture.auth.session().is_authenticated());
    assert!(
        try_owned_completion(&completion).is_err(),
        "Logout must still be awaiting its held terminal write"
    );
    assert!(
        !fixture
            .persisted_events()
            .iter()
            .any(|event| event.operation.action == rocketmq_dashboard_common::AuditAction::LocalLogout)
    );
    assert_eq!(cx.read(|app| audit.read(app).retained_record_count()), 0);
    assert!(!cx.read(|app| audit.read(app).has_detail()));
    logout_release.send(()).unwrap();
    assert_eq!(next_owned_completion(&completion), "gpui-sign-out");
    cx.run_until_parked();
    assert_eq!(cx.read(|app| audit.read(app).retained_record_count()), 0);
    assert!(!cx.read(|app| audit.read(app).has_detail()));
    assert_eq!(
        cx.read(|app| dashboard.read(app).history.current().clone()),
        AppRoute::Login
    );
    assert_ne!(
        cx.read(|app| dashboard.read(app).legacy_pages.audit.entity_id()),
        audit.entity_id()
    );
    let persisted = fixture.persisted_events();
    let logouts = persisted
        .iter()
        .filter(|event| event.operation.action == rocketmq_dashboard_common::AuditAction::LocalLogout)
        .collect::<Vec<_>>();
    assert_eq!(
        logouts.len(),
        1,
        "Owned logout must persist once after its waiter clears protected UI"
    );
    assert_eq!(
        logouts[0].operation.context.actor,
        rocketmq_dashboard_common::OperationActor::LocalOperator {
            username: "operator".into()
        }
    );
    assert_eq!(logouts[0].outcome, rocketmq_dashboard_common::AuditOutcome::Succeeded);
    fixture.runtime.shutdown_runtime_blocking().unwrap();
}

#[test]
fn page_capabilities_preserve_implemented_pages_and_exclude_unimplemented_destinations() {
    let implemented = [
        (AppRoute::Login, PageCapability::Login),
        (AppRoute::Dashboard, PageCapability::Dashboard),
        (AppRoute::Topology, PageCapability::Topology),
        (AppRoute::Brokers, PageCapability::Brokers),
        (AppRoute::Topics, PageCapability::Topics),
        (AppRoute::Consumers, PageCapability::Consumers),
        (AppRoute::Producers, PageCapability::Producers),
        (AppRoute::Messages, PageCapability::Messages),
        (AppRoute::MessageTrace, PageCapability::MessageTrace),
        (AppRoute::Monitors, PageCapability::Monitors),
        (AppRoute::Acl, PageCapability::Acl),
        (AppRoute::DlqMessages, PageCapability::DlqMessages),
        (AppRoute::Audit, PageCapability::Audit),
        (AppRoute::Sessions, PageCapability::Sessions),
        (AppRoute::OpsSettings, PageCapability::OpsSettings),
        (AppRoute::Proxy, PageCapability::Proxy),
        (
            AppRoute::BrokerDetail {
                broker: RouteKey::parse("broker-a").unwrap(),
                tab: BrokerTab::Configuration,
            },
            PageCapability::Brokers,
        ),
        (
            AppRoute::TopicDetail {
                topic: RouteKey::parse("orders").unwrap(),
                tab: TopicTab::Consumers,
            },
            PageCapability::Topics,
        ),
        (
            AppRoute::ConsumerDetail {
                group: RouteKey::parse("group-a").unwrap(),
                tab: crate::route::ConsumerTab::Clients,
            },
            PageCapability::Consumers,
        ),
    ];

    for (route, capability) in implemented {
        assert_eq!(route.page_capability(), capability);
    }
}

#[gpui::test]
fn consumer_logout_clears_retained_jstack_and_sheet_before_audit_completes(cx: &mut gpui::TestAppContext) {
    consumer_logout_diagnostic_cleanup(cx, false);
}

#[gpui::test]
fn consumer_logout_rejects_a_late_diagnostic_reply_while_audit_is_held(cx: &mut gpui::TestAppContext) {
    consumer_logout_diagnostic_cleanup(cx, true);
}

fn consumer_logout_diagnostic_cleanup(cx: &mut gpui::TestAppContext, delayed: bool) {
    use crate::{
        features::audit::tests::Fixture,
        route::ConsumerTab,
        services::{consumers::test_support::FakeConsumerBackend, dlq::test_support::group_inventory},
        state::Loadable,
    };
    use rocketmq_dashboard_common::{ConsumerClientIdentity, ConsumerDiagnosticKind, ConsumerDiagnosticPayload};
    let fixture = Fixture::new(true);
    fixture.sign_in("operator", "test-password").unwrap();
    let backend = Arc::new(FakeConsumerBackend::default());
    let (sender, completion) = std::sync::mpsc::channel();
    let services = fixture
        .services
        .clone()
        .with_consumer_backend(backend.clone())
        .with_runtime_completion(sender);
    cx.update(gpui_component::init);
    let capture = Rc::new(RefCell::new(None));
    let captured = capture.clone();
    let (root, cx) = cx.add_window_view(move |window, cx| {
        let dashboard = cx.new(|cx| super::RocketmqDashboard::with_services(window, services, cx));
        captured.replace(Some(dashboard.clone()));
        Root::new(dashboard, window, cx)
    });
    let dashboard = capture.borrow_mut().take().unwrap();
    // Details use the Root Sheet in this window.
    cx.simulate_resize(size(px(960.), px(640.)));
    let completed = |name| assert_eq!(next_owned_completion(&completion), name);
    completed("gpui-bootstrap");
    cx.run_until_parked();
    let consumers = cx.read(|app| dashboard.read(app).legacy_pages.consumers.clone());
    cx.update(|window, app| {
        consumers.update(app, |view, cx| {
            view.store.inventory.replace(group_inventory());
            view.open_route("group-a", ConsumerTab::Clients, window, cx);
        })
    });
    cx.run_until_parked();
    completed("gpui-service-consumer-clients");
    cx.run_until_parked();
    let detail = cx.read(|app| consumers.read(app).detail_for_test().unwrap());
    let payload = || ConsumerDiagnosticPayload::new(Vec::new(), Some("private-jstack".into()), false);
    let diagnostic_started = backend.observe_next_diagnostic();
    let reply = if delayed {
        Some(backend.queue_pending_diagnostic())
    } else {
        backend.queue_diagnostic(Ok(payload()));
        None
    };
    cx.update(|_, app| {
        detail.update(app, |view, cx| {
            view.load_diagnostic_for_test(
                ConsumerClientIdentity::parse("client-a").unwrap(),
                ConsumerDiagnosticKind::Jstack,
                cx,
            )
        })
    });
    cx.run_until_parked();
    fixture.runtime.block_on(async {
        tokio::time::timeout(std::time::Duration::from_secs(5), diagnostic_started)
            .await
            .unwrap()
            .unwrap();
    });
    if !delayed {
        completed("gpui-service-consumer-diagnostic");
        cx.run_until_parked();
        assert_eq!(
            cx.read(|app| detail
                .read(app)
                .store
                .diagnostic
                .state
                .value()
                .unwrap()
                .text()
                .map(str::to_owned)),
            Some("private-jstack".into())
        );
    }
    assert!(cx.update(|window, app| window.has_active_sheet(app)));
    let (logout_started, logout_release) = fixture.services.hold_next_audit_terminal();
    cx.update(|window, app| dashboard.update(app, |view, cx| view.request_sign_out(window, cx)));
    cx.draw(point(px(0.), px(0.)), size(px(960.), px(640.)), |_, _| root.clone());
    let confirm = cx.debug_bounds("confirm-dialog-ok").unwrap();
    cx.simulate_click(confirm.center(), gpui::Modifiers::default());
    assert!(
        cx.read(|app| matches!(detail.read(app).store.diagnostic.state, Loadable::Idle)),
        "Retained detail must clear before logout persistence"
    );
    assert!(
        !cx.update(|window, app| window.has_active_sheet(app)),
        "Root must release the sheet at logout confirmation"
    );
    fixture.runtime.block_on(async {
        tokio::time::timeout(std::time::Duration::from_secs(5), logout_started)
            .await
            .unwrap()
            .unwrap();
    });
    assert!(!fixture.auth.session().is_authenticated());
    if let Some(mut reply) = reply {
        // Read-only work is cancelled when its view task is discarded; accepted mutations
        // use a separate application owner. A delayed diagnostic must lose its receiver.
        fixture.runtime.block_on(async {
            tokio::time::timeout(std::time::Duration::from_secs(5), reply.closed())
                .await
                .unwrap();
        });
        assert!(reply.send(Ok(payload())).is_err());
        completed("gpui-service-consumer-diagnostic");
        cx.run_until_parked();
        assert!(cx.read(|app| matches!(detail.read(app).store.diagnostic.state, Loadable::Idle)));
    }
    assert!(
        try_owned_completion(&completion).is_err(),
        "Logout is still awaiting the held audit write"
    );
    logout_release.send(()).unwrap();
    completed("gpui-sign-out");
    cx.run_until_parked();
    assert!(cx.read(|app| matches!(detail.read(app).store.diagnostic.state, Loadable::Idle)));
    assert!(!cx.update(|window, app| window.has_active_sheet(app)));
    assert_eq!(
        fixture
            .persisted_events()
            .iter()
            .filter(|event| event.operation.action == rocketmq_dashboard_common::AuditAction::LocalLogout)
            .count(),
        1
    );
    fixture.runtime.shutdown_runtime_blocking().unwrap();
}

#[gpui::test]
fn broker_deep_route_back_forward_and_tab_replace_control_the_same_sheet(cx: &mut gpui::TestAppContext) {
    cx.update(gpui_component::init);
    let fake = Arc::new(FakeDashboardBrokerOperations::default());
    let item = broker_item("127.0.0.1:10911");
    for _ in 0..4 {
        fake.queue_inventory(Ok(vec![item.clone()]));
    }
    fake.queue_runtime(Ok(vec![rocketmq_dashboard_common::RuntimeEntry::new(
        "brokerVersion".into(),
        "5.3.2".into(),
    )]));
    fake.queue_runtime(Ok(Vec::new()));
    let app_services = services(
        StartupSnapshot {
            configuration_revision: 7,
            login_required: false,
            has_valid_session: false,
        },
        FakeAuthService::authenticated(),
    )
    .with_dashboard_broker_operations(fake.clone());
    let dashboard_handle = Rc::new(RefCell::new(None));
    let capture = dashboard_handle.clone();
    let (_root, cx) = cx.add_window_view(move |window, cx| {
        let dashboard = cx.new(|cx| super::RocketmqDashboard::with_services(window, app_services, cx));
        capture.replace(Some(dashboard.clone()));
        Root::new(dashboard, window, cx)
    });
    let dashboard = dashboard_handle.borrow_mut().take().expect("dashboard entity");
    // Details use the Root Sheet in this window.
    cx.simulate_resize(gpui::size(gpui::px(960.), gpui::px(640.)));
    cx.run_until_parked();

    let runtime_route = AppRoute::BrokerDetail {
        broker: RouteKey::parse(item.identity.address.clone()).expect("route key"),
        tab: BrokerTab::Runtime,
    };
    cx.update(|window, app| {
        dashboard.update(app, |dashboard, cx| {
            dashboard.navigate(runtime_route.clone(), window, cx)
        });
        assert!(window.has_active_sheet(app));
        assert_eq!(dashboard.read(app).history.current(), &runtime_route);
    });
    cx.run_until_parked();
    assert_eq!(
        fake.calls().runtime.len(),
        1,
        "Runtime is the only lazy detail resource loaded"
    );
    assert!(fake.calls().config.is_empty());

    let config_route = AppRoute::BrokerDetail {
        broker: RouteKey::parse(item.identity.address.clone()).expect("route key"),
        tab: BrokerTab::Configuration,
    };
    cx.update(|window, app| {
        dashboard.update(app, |dashboard, cx| {
            dashboard.handle_brokers_intent(
                crate::features::brokers::BrokersIntent::ReplaceRoute(config_route.clone()),
                window,
                cx,
            );
        });
    });
    cx.update(|_, app| assert_eq!(dashboard.read(app).history.current(), &config_route));

    cx.update(|window, app| {
        dashboard.update(app, |dashboard, cx| dashboard.back(window, cx));
        assert!(!window.has_active_sheet(app));
        assert_eq!(dashboard.read(app).history.current(), &AppRoute::Dashboard);
    });
    cx.update(|window, app| {
        dashboard.update(app, |dashboard, cx| dashboard.forward(window, cx));
        assert!(window.has_active_sheet(app));
        assert_eq!(dashboard.read(app).history.current(), &config_route);
    });
}

#[gpui::test]
fn topic_deep_route_back_forward_closes_and_reopens_the_owned_sheet_without_rewriting_history(
    cx: &mut gpui::TestAppContext,
) {
    cx.update(gpui_component::init);
    let app_services = services(
        StartupSnapshot {
            configuration_revision: 7,
            login_required: false,
            has_valid_session: false,
        },
        FakeAuthService::authenticated(),
    );
    let dashboard_handle = Rc::new(RefCell::new(None));
    let capture = dashboard_handle.clone();
    let (_root, cx) = cx.add_window_view(move |window, cx| {
        let dashboard = cx.new(|cx| super::RocketmqDashboard::with_services(window, app_services, cx));
        capture.replace(Some(dashboard.clone()));
        Root::new(dashboard, window, cx)
    });
    let dashboard = dashboard_handle.borrow_mut().take().expect("dashboard entity");
    // Details use the Root Sheet in this window.
    cx.simulate_resize(gpui::size(gpui::px(960.), gpui::px(640.)));
    cx.run_until_parked();

    let item = topic_item("orders");
    let route = AppRoute::TopicDetail {
        topic: RouteKey::parse("orders").expect("route key"),
        tab: TopicTab::Consumers,
    };
    cx.update(|window, app| {
        dashboard.update(app, |dashboard, cx| {
            dashboard.legacy_pages.topics.update(cx, |topics, _| {
                topics
                    .store
                    .replace_inventory(rocketmq_dashboard_common::TopicInventory {
                        items: vec![item],
                        targets: Vec::new(),
                        completeness: rocketmq_dashboard_common::TopicCompleteness::Complete,
                        failures: Vec::new(),
                    });
            });
            dashboard.navigate(AppRoute::Topics, window, cx);
            dashboard.navigate(route.clone(), window, cx);
        });
        assert!(window.has_active_sheet(app));
        assert_eq!(dashboard.read(app).history.current(), &route);
    });

    cx.update(|window, app| {
        dashboard.update(app, |dashboard, cx| dashboard.back(window, cx));
        assert!(!window.has_active_sheet(app));
        assert_eq!(dashboard.read(app).history.current(), &AppRoute::Topics);
        assert_eq!(dashboard.read(app).history.forward_target(), Some(&route));
        assert!(
            dashboard
                .read(app)
                .legacy_pages
                .topics
                .read(app)
                .row_focus_is_focused(window, app)
        );
    });

    cx.update(|window, app| {
        dashboard.update(app, |dashboard, cx| dashboard.forward(window, cx));
        assert!(window.has_active_sheet(app));
        assert_eq!(dashboard.read(app).history.current(), &route);
    });
}

#[gpui::test]
fn rebuilding_delivery_pages_keeps_root_subscriptions_bounded(cx: &mut gpui::TestAppContext) {
    cx.update(gpui_component::init);
    let app_services = services(
        StartupSnapshot {
            configuration_revision: 1,
            login_required: false,
            has_valid_session: false,
        },
        FakeAuthService::authenticated(),
    );
    let (dashboard, cx) =
        cx.add_window_view(move |window, cx| super::RocketmqDashboard::with_services(window, app_services, cx));
    cx.update(|window, app| {
        dashboard.update(app, |dashboard, cx| {
            let expected = dashboard.subscriptions.len();
            assert!(expected > 0);
            for _ in 0..5 {
                dashboard.rebuild_pages(window, cx);
                assert_eq!(dashboard.subscriptions.len(), expected);
            }
        });
    });
}

#[gpui::test]
fn message_compact_workspace_and_logout_clear_a_retained_inspector_payload(cx: &mut gpui::TestAppContext) {
    use crate::services::messages::test_support::{FakeMessageBackend, page, row};
    use rocketmq_dashboard_common::MessagePayload;
    cx.update(gpui_component::init);
    let backend = Arc::new(FakeMessageBackend::default());
    backend.queue_query(Ok(page()));
    let app_services = services(
        StartupSnapshot {
            configuration_revision: 7,
            login_required: true,
            has_valid_session: true,
        },
        FakeAuthService::authenticated(),
    )
    .with_message_backend(backend.clone());
    let captured = Rc::new(RefCell::new(None));
    let capture = captured.clone();
    let (root, cx) = cx.add_window_view(move |window, cx| {
        let dashboard = cx.new(|cx| super::RocketmqDashboard::with_services(window, app_services, cx));
        capture.replace(Some(dashboard.clone()));
        Root::new(dashboard, window, cx)
    });
    let dashboard = captured.borrow_mut().take().unwrap();
    cx.run_until_parked();
    cx.simulate_resize(size(px(960.), px(640.)));
    let messages = cx.update(|window, app| {
        dashboard.update(app, |dashboard, cx| {
            dashboard.navigate(AppRoute::Messages, window, cx);
            dashboard.legacy_pages.messages.clone()
        })
    });
    cx.update(|window, app| {
        messages
            .read(app)
            .topic_input()
            .update(app, |input, cx| input.set_value("orders", window, cx))
    });
    cx.run_until_parked();
    let draw = |cx: &mut gpui::VisualTestContext| {
        for _ in 0..2 {
            cx.draw(point(px(0.), px(0.)), size(px(960.), px(640.)), |_, _| root.clone());
        }
    };
    draw(cx);
    let search = cx.debug_bounds("message-search").unwrap();
    cx.simulate_click(search.center(), gpui::Modifiers::default());
    cx.run_until_parked();
    draw(cx);
    let open = cx.debug_bounds("message-open-row-0").unwrap();
    cx.simulate_click(open.center(), gpui::Modifiers::default());
    cx.run_until_parked();
    draw(cx);
    let detail = cx.read(|app| messages.read(app).detail_for_test().unwrap());
    backend.queue_payload(Ok(MessagePayload::bounded(
        row().identity,
        b"private-body".to_vec(),
        std::collections::BTreeMap::new(),
    )));
    // The sheet slides while opening; payload setup must not depend on its animated hit targets.
    cx.update(|window, app| detail.update(app, |detail, cx| detail.select_body_for_test(window, cx)));
    cx.run_until_parked();
    assert_eq!(backend.calls().payload.len(), 1);
    assert!(cx.read(|app| detail.read(app).has_payload()));
    assert!(cx.update(|window, app| window.has_active_sheet(app)));
    cx.update(|window, app| dashboard.update(app, |dashboard, cx| dashboard.sign_out(window, cx)));
    cx.run_until_parked();
    assert!(!cx.read(|app| detail.read(app).has_payload()));
    cx.update(|window, app| {
        assert!(!window.has_active_sheet(app));
        assert_eq!(dashboard.read(app).history.current(), &AppRoute::Login);
        assert_ne!(
            dashboard.read(app).legacy_pages.messages.entity_id(),
            messages.entity_id()
        );
        assert!(messages.read(app).search_is_idle());
    });
}

/// Opens a rooted dashboard for the shell baseline and settles its startup work.
pub(super) fn baseline_dashboard(
    snapshot: Result<StartupSnapshot, UiError>,
    fake: &Arc<FakeDashboardBrokerOperations>,
    cx: &mut gpui::TestAppContext,
) -> (
    gpui::Entity<super::RocketmqDashboard>,
    gpui::Entity<Root>,
    gpui::VisualTestContext,
) {
    cx.update(gpui_component::init);
    let startup = match snapshot {
        Ok(snapshot) => FakeStartupService::ready(snapshot),
        Err(error) => FakeStartupService::failed(error),
    };
    let app_services = AppServices::injected_for_test(
        Arc::new(startup),
        Arc::new(UnavailableTestConfig),
        Arc::new(FakeAuthService::authenticated()),
    )
    .with_dashboard_broker_operations(fake.clone());
    let capture = Rc::new(RefCell::new(None));
    let captured = capture.clone();
    let window = cx.add_window(move |window, cx| {
        let dashboard = cx.new(|cx| super::RocketmqDashboard::with_services(window, app_services, cx));
        captured.replace(Some(dashboard.clone()));
        Root::new(dashboard, window, cx)
    });
    let root = window.root(cx).expect("root view");
    let cx = gpui::VisualTestContext::from_window(window.into(), cx);
    cx.run_until_parked();
    let dashboard = capture.borrow_mut().take().expect("dashboard entity");
    (dashboard, root, cx)
}

#[gpui::test]
fn visiting_every_page_repeatedly_adds_no_subscription_entity_or_overview_request(cx: &mut gpui::TestAppContext) {
    let fake = Arc::new(FakeDashboardBrokerOperations::default());
    let ready = StartupSnapshot {
        configuration_revision: 1,
        login_required: false,
        has_valid_session: false,
    };
    let (dashboard, root, mut cx) = baseline_dashboard(Ok(ready), &fake, cx);
    let routes = crate::components::sidebar::navigation_groups()
        .into_iter()
        .flat_map(|group| group.items)
        .map(|item| item.route)
        .collect::<Vec<_>>();
    let mut visit_all = || {
        for route in &routes {
            cx.update(|window, app| {
                dashboard.update(app, |dashboard, cx| dashboard.navigate(route.clone(), window, cx));
            });
            cx.run_until_parked();
            cx.draw(point(px(0.), px(0.)), size(px(1440.), px(900.)), |_, _| root.clone());
            cx.run_until_parked();
            assert_eq!(cx.read(|app| dashboard.read(app).history.current().clone()), *route);
        }
        assert!(cx.debug_bounds("page-content").is_some());
        let calls = fake.calls();
        let requests = [
            calls.overview_revisions.len(),
            calls.topic_current_revisions.len(),
            calls.broker_current_revisions.len(),
            calls.inventory_revisions.len(),
            calls.runtime.len() + calls.config.len() + calls.patches.len(),
        ];
        let owned = cx.read(|app| {
            let dashboard = dashboard.read(app);
            (dashboard.subscriptions.len(), dashboard.legacy_pages.entity_ids())
        });
        (requests, owned)
    };

    let (mut requests, owned) = visit_all();
    assert_eq!(requests[4], 0, "opening a list must not read or write Broker details");
    for _ in 0..3 {
        // ACL reloads its target list each time the page is shown. Nothing else may repeat.
        requests[3] += 1;
        assert_eq!(visit_all(), (requests, owned));
    }
}

#[gpui::test]
fn sign_in_startup_failure_and_session_reset_never_draw_a_protected_page(cx: &mut gpui::TestAppContext) {
    let login = StartupSnapshot {
        configuration_revision: 1,
        login_required: true,
        has_valid_session: false,
    };
    let failure = UiError::new("Storage is unavailable.", UiErrorCode::Configuration, true);
    for (snapshot, signed_in_first) in [
        (Ok(login.clone()), false),
        (Err(failure), false),
        (
            Ok(StartupSnapshot {
                has_valid_session: true,
                ..login
            }),
            true,
        ),
    ] {
        let fake = Arc::new(FakeDashboardBrokerOperations::default());
        let (dashboard, root, mut cx) = baseline_dashboard(snapshot, &fake, cx);
        let draw = |cx: &mut gpui::VisualTestContext| {
            cx.draw(point(px(0.), px(0.)), size(px(1440.), px(900.)), |_, _| root.clone());
        };
        if signed_in_first {
            draw(&mut cx);
            assert!(cx.debug_bounds("page-content").is_some());
            cx.update(|window, app| dashboard.update(app, |dashboard, cx| dashboard.sign_out(window, cx)));
        }
        for route in crate::route::tests::detail_routes().into_iter().chain([
            AppRoute::Dashboard,
            AppRoute::Messages,
            AppRoute::Acl,
        ]) {
            cx.update(|window, app| {
                dashboard.update(app, |dashboard, cx| dashboard.navigate(route.clone(), window, cx));
            });
            draw(&mut cx);
            // Only the main shell draws a page. The test window keeps the bounds of earlier
            // frames, so they prove nothing once a page has been visible.
            assert!(
                cx.read(|app| !matches!(
                    dashboard.read(app).startup_state,
                    super::StartupState::Ready(super::ReadyScreen::MainShell)
                )),
                "{route} must stay hidden"
            );
            assert!(signed_in_first || cx.debug_bounds("page-content").is_none());
        }
    }
}
