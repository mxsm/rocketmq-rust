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
use std::{sync::mpsc, time::Duration};

use gpui::{Modifiers, VisualTestContext, point, px, size};
use gpui_component::{Root, WindowExt as _};

use super::*;
use crate::services::local_storage::tests::Fixture;

struct Harness(Entity<ProxyView>);

impl Render for Harness {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        div()
            .size_full()
            .child(self.0.clone())
            .children(Root::render_dialog_layer(window, cx))
    }
}

struct Page<'a> {
    root: Entity<Root>,
    completion: mpsc::Receiver<&'static str>,
    cx: &'a mut VisualTestContext,
}

impl<'a> Page<'a> {
    fn open(cx: &'a mut gpui::TestAppContext, fixture: &Fixture) -> Self {
        cx.update(gpui_component::init);
        let (sender, completion) = mpsc::channel();
        let services = fixture.services.clone().with_runtime_completion(sender);
        let (root, cx) = cx.add_window_view(move |window, cx| {
            let view = cx.new(|cx| ProxyView::new(window, services, cx));
            view.update(cx, |view, cx| view.sync_from_services(cx));
            let harness = cx.new(|_| Harness(view));
            Root::new(harness, window, cx)
        });
        cx.simulate_resize(size(px(1440.), px(900.)));
        Self { root, completion, cx }
    }

    fn draw(&mut self) {
        self.cx.run_until_parked();
        for _ in 0..2 {
            let root = self.root.clone();
            self.cx
                .draw(point(px(0.), px(0.)), size(px(1440.), px(900.)), |_, _| root);
        }
    }

    fn click(&mut self, selector: &'static str) {
        self.draw();
        let control = self
            .cx
            .debug_bounds(selector)
            .unwrap_or_else(|| panic!("Missing {selector}"));
        self.cx.simulate_click(control.center(), Modifiers::default());
        self.cx.run_until_parked();
    }

    fn mutated(&mut self) {
        assert_eq!(
            self.completion.recv_timeout(Duration::from_secs(5)).unwrap(),
            "gpui-config-mutation"
        );
        self.draw();
    }

    fn has_dialog(&mut self) -> bool {
        self.cx.update(|window, app| window.has_active_dialog(app))
    }
}

fn connected(fixture: &Fixture, proxies: &[&str]) {
    fixture
        .mutate(ConfigMutation::AddNameServer("one:9876".into()))
        .unwrap();
    for address in proxies {
        fixture.mutate(ConfigMutation::AddProxy((*address).into())).unwrap();
    }
}

#[gpui::test]
fn a_proxy_is_used_only_after_a_choice_and_the_return_keeps_it(cx: &mut gpui::TestAppContext) {
    let fixture = Fixture::new();
    connected(&fixture, &["first:8080"]);
    let config = || fixture.services.connection_state().config;
    // The first endpoint is saved. The queries do not use it yet.
    assert_eq!(config().scope, ConnectionScope::NameServer);
    let mut page = Page::open(cx, &fixture);
    page.draw();
    assert!(page.cx.debug_bounds("proxy-use-nameserver").is_none());
    page.click("switch-proxy-0");
    page.click("confirm-dialog-cancel");
    assert_eq!(config().scope, ConnectionScope::NameServer);
    page.click("switch-proxy-0");
    page.click("confirm-dialog-ok");
    page.mutated();
    assert_eq!(config().scope, ConnectionScope::Proxy);

    page.click("proxy-use-nameserver");
    page.click("confirm-dialog-ok");
    page.mutated();
    assert_eq!(config().scope, ConnectionScope::NameServer);
    assert_eq!(config().proxies, ["first:8080"]);
    fixture.runtime.shutdown_runtime_blocking().unwrap();
}

#[gpui::test]
fn the_current_proxy_is_removed_only_after_a_replacement_was_chosen(cx: &mut gpui::TestAppContext) {
    let fixture = Fixture::new();
    connected(&fixture, &["first:8080", "second:8080", "third:8080"]);
    fixture
        .mutate(ConfigMutation::SwitchProxy("first:8080".into()))
        .unwrap();
    let config = || fixture.services.connection_state().config;
    let mut page = Page::open(cx, &fixture);
    // An endpoint that is not in use needs no replacement.
    page.click("remove-proxy-2");
    page.click("confirm-dialog-ok");
    page.mutated();
    assert_eq!(config().proxies, ["first:8080", "second:8080"]);
    assert_eq!(config().current_proxy.as_deref(), Some("first:8080"));

    page.click("remove-proxy-0");
    page.click("endpoint-replace-confirm");
    assert!(page.has_dialog());
    page.click("endpoint-replace-option-0");
    page.click("endpoint-replace-confirm");
    page.mutated();
    assert_eq!(config().current_proxy.as_deref(), Some("second:8080"));
    assert_eq!(config().scope, ConnectionScope::Proxy);

    // The NameServer is the last choice.
    page.click("remove-proxy-0");
    page.click("endpoint-replace-option-0");
    page.click("endpoint-replace-confirm");
    page.mutated();
    assert!(config().proxies.is_empty());
    assert_eq!(config().scope, ConnectionScope::NameServer);
    fixture.runtime.shutdown_runtime_blocking().unwrap();
}
