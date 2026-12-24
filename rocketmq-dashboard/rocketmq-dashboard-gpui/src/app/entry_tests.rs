// Copyright 2025 The RocketMQ Rust Authors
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

//! Keyboard sign-in, empty fields, repeated submission and startup failures.

use std::{
    cell::RefCell,
    rc::Rc,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};

use gpui::{AppContext as _, Entity, Modifiers, VisualTestContext, point, px, size};
use gpui_component::{Root, ThemeMode};

use super::{ReadyScreen, RocketmqDashboard, StartupState};
use crate::{
    services::{AppServices, FakeStartupService, SessionState, StartupSnapshot, TestAuth, UnavailableTestConfig},
    state::{UiError, UiErrorCode},
    theme,
};

struct CountingAuth {
    calls: AtomicUsize,
}

impl TestAuth for CountingAuth {
    fn authenticate(&self, username: &str, password: &str) -> Result<SessionState, UiError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        assert_eq!(username, "operator");
        if password == "right" {
            Ok(SessionState::restored())
        } else {
            Err(UiError::new(
                "Authentication was rejected.",
                UiErrorCode::Authentication,
                false,
            ))
        }
    }

    fn sign_out(&self) -> Result<(), UiError> {
        Ok(())
    }
}

struct Entry {
    dashboard: Entity<RocketmqDashboard>,
    root: Entity<Root>,
    auth: Arc<CountingAuth>,
    cx: VisualTestContext,
}

impl Entry {
    fn open(startup: Result<StartupSnapshot, UiError>, cx: &mut gpui::TestAppContext) -> Self {
        cx.update(gpui_component::init);
        let auth = Arc::new(CountingAuth {
            calls: AtomicUsize::new(0),
        });
        let services = AppServices::injected_for_test(
            Arc::new(match startup {
                Ok(snapshot) => FakeStartupService::ready(snapshot),
                Err(error) => FakeStartupService::failed(error),
            }),
            Arc::new(UnavailableTestConfig),
            auth.clone(),
        );
        let capture = Rc::new(RefCell::new(None));
        let captured = capture.clone();
        let window = cx.add_window(move |window, cx| {
            let dashboard = cx.new(|cx| RocketmqDashboard::with_services(window, services, cx));
            captured.replace(Some(dashboard.clone()));
            Root::new(dashboard, window, cx)
        });
        let root = window.root(cx).unwrap();
        let mut entry = Self {
            dashboard: capture.borrow_mut().take().unwrap(),
            root,
            auth,
            cx: VisualTestContext::from_window(window.into(), cx),
        };
        entry.draw(960., 640.);
        entry
    }

    fn login(cx: &mut gpui::TestAppContext) -> Self {
        Self::open(
            Ok(StartupSnapshot {
                configuration_revision: 1,
                login_required: true,
                has_valid_session: false,
            }),
            cx,
        )
    }

    fn draw(&mut self, width: f32, height: f32) {
        self.cx.run_until_parked();
        let area = size(px(width), px(height));
        self.cx.simulate_resize(area);
        for _ in 0..2 {
            let root = self.root.clone();
            self.cx.draw(point(px(0.), px(0.)), area, |_, _| root.clone());
        }
    }

    fn click(&mut self, selector: &'static str) {
        self.draw(960., 640.);
        let control = self.cx.debug_bounds(selector).unwrap_or_else(|| panic!("{selector}"));
        self.cx.simulate_click(control.center(), Modifiers::default());
        self.draw(960., 640.);
    }

    fn calls(&self) -> usize {
        self.auth.calls.load(Ordering::SeqCst)
    }

    fn values(&mut self) -> (String, String) {
        let dashboard = self.dashboard.clone();
        self.cx.read(|app| dashboard.read(app).login.values(app))
    }

    fn state(&mut self) -> StartupState {
        let dashboard = self.dashboard.clone();
        self.cx.read(|app| dashboard.read(app).startup_state.clone())
    }
}

#[gpui::test]
fn the_keyboard_alone_completes_a_rejected_and_an_accepted_sign_in(cx: &mut gpui::TestAppContext) {
    let mut entry = Entry::login(cx);
    // The user name has the focus without a click. Enter continues with the password.
    entry.cx.simulate_input("operator");
    entry.cx.simulate_keystrokes("enter");
    assert_eq!(entry.calls(), 0);
    entry.cx.simulate_input("wrong");
    entry.cx.simulate_keystrokes("enter");
    assert_eq!(entry.calls(), 1);
    assert_eq!(entry.values(), ("operator".into(), String::new()));
    entry.draw(960., 640.);
    assert!(entry.cx.debug_bounds("login-error").is_some());
    // The empty password has the focus again. A further Enter does not reach the service.
    entry.cx.simulate_keystrokes("enter");
    assert_eq!(entry.calls(), 1);
    entry.cx.simulate_input("right");
    entry.cx.simulate_keystrokes("enter");
    assert_eq!(entry.calls(), 2);
    assert_eq!(entry.values(), ("operator".into(), String::new()));
    assert_eq!(entry.state(), StartupState::Ready(ReadyScreen::MainShell));
}

#[gpui::test]
fn repeated_submission_while_busy_authenticates_once(cx: &mut gpui::TestAppContext) {
    let mut entry = Entry::login(cx);
    let dashboard = entry.dashboard.clone();
    entry.cx.update(|window, app| {
        dashboard.update(app, |dashboard, cx| {
            dashboard.login.set_values("operator", "wrong", window, cx);
            for _ in 0..3 {
                dashboard.submit_login(window, cx);
            }
            assert!(dashboard.login.is_submitting());
        });
    });
    entry.cx.run_until_parked();
    assert_eq!(entry.calls(), 1);
}

#[gpui::test]
fn an_empty_sign_in_is_explained_without_a_request(cx: &mut gpui::TestAppContext) {
    let mut entry = Entry::login(cx);
    entry.click("login-submit");
    assert_eq!(entry.calls(), 0);
    assert!(entry.cx.debug_bounds("login-error").is_some());
    entry.cx.simulate_input("operator");
    assert_eq!(entry.values().0, "operator");
}

#[gpui::test]
fn disabling_authentication_from_sign_in_needs_a_confirmation(cx: &mut gpui::TestAppContext) {
    let mut entry = Entry::login(cx);
    entry.click("login-disable-auth");
    let dashboard = entry.dashboard.clone();
    assert!(entry.cx.read(|app| dashboard.read(app).session_task.is_none()));
    entry.click("confirm-dialog-cancel");
    assert!(entry.cx.read(|app| dashboard.read(app).session_task.is_none()));
    assert_eq!(entry.state(), StartupState::Ready(ReadyScreen::Login));
}

#[gpui::test]
fn only_a_failure_that_cannot_be_retried_offers_to_quit(cx: &mut gpui::TestAppContext) {
    for retryable in [true, false] {
        let mut entry = Entry::open(
            Err(UiError::new(
                "Storage is unavailable.",
                UiErrorCode::Configuration,
                retryable,
            )),
            cx,
        );
        for (width, height) in [(640., 480.), (960., 640.), (1440., 900.)] {
            entry.draw(width, height);
            let card = entry.cx.debug_bounds("entry-card").unwrap();
            assert!(card.left() >= px(0.) && card.right() <= px(width), "{width}: {card:?}");
            assert!(card.top() >= px(64.), "the window controls must stay clear: {card:?}");
            if height == 900. {
                // The product name above the card moves its center below the middle of the window.
                let offset = card.center().y - px(height / 2.);
                assert!(offset > px(0.) && offset < px(60.), "{card:?}");
            }
        }
        assert_eq!(entry.cx.debug_bounds("startup-quit").is_some(), !retryable);
        assert_eq!(entry.cx.debug_bounds("startup-not-retryable").is_some(), !retryable);
    }
}

#[gpui::test]
fn switching_the_theme_before_sign_in_draws_no_protected_page(cx: &mut gpui::TestAppContext) {
    let mut entry = Entry::login(cx);
    entry.cx.simulate_input("operator");
    for mode in [ThemeMode::Dark, ThemeMode::Light] {
        entry.cx.update(|_, app| theme::apply(mode, app));
        entry.draw(960., 640.);
        assert!(entry.cx.debug_bounds("page-content").is_none());
        assert_eq!(entry.values().0, "operator");
    }
}
