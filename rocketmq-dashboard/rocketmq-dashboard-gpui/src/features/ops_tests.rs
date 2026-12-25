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

use std::{cell::RefCell, rc::Rc, sync::mpsc, time::Duration};

use gpui::{Modifiers, VisualTestContext, point, size};
use gpui_component::{Root, WindowExt as _};

use super::*;
use crate::services::local_storage::tests::Fixture;

struct Harness(Entity<OpsView>);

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
    view: Entity<OpsView>,
    completion: mpsc::Receiver<&'static str>,
    cx: &'a mut VisualTestContext,
}

impl<'a> Page<'a> {
    fn open(cx: &'a mut gpui::TestAppContext, fixture: &Fixture) -> Self {
        cx.update(gpui_component::init);
        let (sender, completion) = mpsc::channel();
        let services = fixture.services.clone().with_runtime_completion(sender);
        let capture = Rc::new(RefCell::new(None));
        let captured = capture.clone();
        let (root, cx) = cx.add_window_view(move |window, cx| {
            let view = cx.new(|cx| OpsView::new(window, services, cx));
            view.update(cx, |view, cx| view.sync_from_services(window, cx));
            captured.replace(Some(view.clone()));
            let harness = cx.new(|_| Harness(view));
            Root::new(harness, window, cx)
        });
        let view = capture.borrow_mut().take().unwrap();
        cx.simulate_resize(size(px(1440.), px(900.)));
        Self {
            root,
            view,
            completion,
            cx,
        }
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

#[gpui::test]
fn the_current_nameserver_is_removed_only_after_a_replacement_was_chosen(cx: &mut gpui::TestAppContext) {
    let fixture = Fixture::new();
    fixture
        .mutate(ConfigMutation::AddNameServer("first:9876".into()))
        .unwrap();
    let mut page = Page::open(cx, &fixture);
    // The only endpoint cannot be removed.
    page.click("remove-nameserver-0");
    assert!(!page.has_dialog());

    for address in ["second:9876", "third:9876"] {
        fixture.mutate(ConfigMutation::AddNameServer(address.into())).unwrap();
    }
    let view = page.view.clone();
    page.cx
        .update(|window, app| view.update(app, |view, cx| view.sync_from_services(window, cx)));
    page.click("remove-nameserver-0");
    assert!(page.has_dialog());
    // Nothing is selected at first, so the button does nothing.
    page.click("endpoint-replace-confirm");
    assert!(page.has_dialog());
    page.click("endpoint-replace-close");
    assert!(!page.has_dialog());
    let state = fixture.services.connection_state().config;
    assert_eq!(state.nameservers.len(), 3);
    assert_eq!(state.current_nameserver.as_deref(), Some("first:9876"));

    page.click("remove-nameserver-0");
    page.click("endpoint-replace-option-1");
    page.click("endpoint-replace-confirm");
    page.mutated();
    assert!(!page.has_dialog());
    let state = fixture.services.connection_state().config;
    assert_eq!(state.nameservers, ["second:9876", "third:9876"]);
    assert_eq!(state.current_nameserver.as_deref(), Some("third:9876"));
    fixture.runtime.shutdown_runtime_blocking().unwrap();
}

#[gpui::test]
fn a_transport_draft_survives_other_sections_and_other_changes(cx: &mut gpui::TestAppContext) {
    let fixture = Fixture::new();
    let mut page = Page::open(cx, &fixture);
    let dirty = |page: &Page| page.cx.read(|app| page.view.read(app).has_unsaved_transport());

    // The saved value again is no change.
    page.click("toggle-tls");
    assert!(dirty(&page));
    page.click("toggle-tls");
    assert!(!dirty(&page));

    page.click("toggle-tls");
    page.click("ops-security");
    assert!(!page.has_dialog());
    page.draw();
    assert!(page.cx.debug_bounds("ops-transport-draft").is_some());
    page.click("toggle-admin-credential-source");
    page.mutated();
    assert!(dirty(&page));
    assert!(!fixture.services.connection_state().config.transport.use_tls);

    page.click("ops-show-transport");
    let view = page.view.clone();
    page.cx.update(|window, app| {
        let input = view.read(app).endpoint_input.clone();
        input.update(app, |input, cx| {
            input.set_value("first:9876", window, cx);
            input.focus(window, cx);
        });
    });
    page.draw();
    page.cx.simulate_keystrokes("enter");
    page.mutated();
    assert_eq!(fixture.services.connection_state().config.nameservers, ["first:9876"]);
    assert!(dirty(&page));

    page.click("save-transport");
    page.mutated();
    assert!(!dirty(&page));
    assert!(fixture.services.connection_state().config.transport.use_tls);
    fixture.runtime.shutdown_runtime_blocking().unwrap();
}
