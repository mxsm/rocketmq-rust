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

//! Dialog intent adapters that leave overlay and focus ownership to `gpui-component`.

use std::{cell::Cell, rc::Rc};

use gpui::{
    AnyElement, App, ClickEvent, InteractiveElement as _, IntoElement, ParentElement as _, Styled as _, Window, div,
    prelude::FluentBuilder as _, px,
};
use gpui_component::{
    Icon, IconName, StyledExt as _, WindowExt as _,
    button::ButtonVariant,
    dialog::{Dialog, DialogButtonProps},
};

use crate::{
    components::focus_button::focus_frame,
    i18n::{Message, tr},
    theme::ActivePalette as _,
};

/// A question that names what an action changes before it runs.
pub(crate) struct Confirm {
    title: &'static str,
    impact: Message,
    confirm_label: &'static str,
    target: Option<String>,
    destructive: bool,
    details: Option<Details>,
}

type Details = Rc<dyn Fn(&App) -> AnyElement>;

impl Confirm {
    pub(crate) fn new(title: &'static str, impact: impl Into<Message>, confirm_label: &'static str) -> Self {
        Self {
            title,
            impact: impact.into(),
            confirm_label,
            target: None,
            destructive: false,
            details: None,
        }
    }

    /// Shows what changes below the question, such as the old and new values.
    pub(crate) fn details<E: IntoElement>(mut self, details: impl Fn(&App) -> E + 'static) -> Self {
        self.details = Some(Rc::new(move |cx| details(cx).into_any_element()));
        self
    }

    /// Shows the exact object that the action changes.
    pub(crate) fn target(mut self, target: impl Into<String>) -> Self {
        self.target = Some(target.into());
        self
    }

    /// Marks an action that removes something.
    pub(crate) const fn destructive(mut self) -> Self {
        self.destructive = true;
        self
    }

    /// Opens the question on the root-owned dialog stack.
    ///
    /// `on_confirm` runs once for each opened question. A second click or Enter press that arrives
    /// before the dialog leaves the screen does nothing. When `on_confirm` returns `false`, the
    /// dialog stays open and accepts another answer.
    pub(crate) fn open(
        self,
        on_confirm: impl Fn(&ClickEvent, &mut Window, &mut gpui::App) -> bool + 'static,
        window: &mut Window,
        cx: &mut gpui::App,
    ) {
        let on_confirm = Rc::new(accept_once(on_confirm));
        window.open_dialog(cx, move |dialog: Dialog, _, cx| {
            let on_confirm = on_confirm.clone();
            let palette = cx.palette();
            let tone = if self.destructive {
                palette.danger
            } else {
                palette.primary
            };
            let icon_color = if self.destructive { tone.base } else { palette.accent };
            dialog
                .title(tr(self.title))
                .child(
                    div()
                        .flex()
                        .items_start()
                        .gap_3()
                        .child(
                            div()
                                .size(px(36.))
                                .flex_shrink_0()
                                .flex()
                                .items_center()
                                .justify_center()
                                .rounded(px(9.))
                                .bg(tone.surface)
                                .text_color(icon_color)
                                .child(Icon::new(if self.destructive {
                                    IconName::TriangleAlert
                                } else {
                                    IconName::Info
                                })),
                        )
                        .child(
                            div()
                                .flex_1()
                                .min_w_0()
                                .flex()
                                .flex_col()
                                .gap_2()
                                .text_sm()
                                .when_some(self.target.clone(), |body, target| {
                                    body.child(
                                        div()
                                            .debug_selector(|| "confirm-dialog-target".to_owned())
                                            .font_semibold()
                                            .text_color(palette.heading)
                                            .child(target),
                                    )
                                })
                                .child(self.impact.to_string())
                                .children(self.details.as_ref().map(|details| details(cx))),
                        ),
                )
                .confirm()
                .button_props(DialogButtonProps::default().ok_text(tr(self.confirm_label)).ok_variant(
                    if self.destructive {
                        ButtonVariant::Danger
                    } else {
                        ButtonVariant::Primary
                    },
                ))
                .footer(|ok, cancel, window, cx| {
                    vec![
                        focus_frame("confirm-dialog-cancel", window, cx)
                            .debug_selector(|| "confirm-dialog-cancel".to_owned())
                            .child(cancel(window, cx)),
                        focus_frame("confirm-dialog-ok", window, cx)
                            .debug_selector(|| "confirm-dialog-ok".to_owned())
                            .child(ok(window, cx)),
                    ]
                })
                .on_ok(move |event, window, cx| on_confirm(event, window, cx))
        });
    }
}

/// Ignores answers after the first accepted one. Several can arrive before the dialog is redrawn.
fn accept_once(
    on_confirm: impl Fn(&ClickEvent, &mut Window, &mut gpui::App) -> bool,
) -> impl Fn(&ClickEvent, &mut Window, &mut gpui::App) -> bool {
    let accepted = Cell::new(false);
    move |event, window, cx| {
        if accepted.replace(true) {
            return false;
        }
        let close = on_confirm(event, window, cx);
        accepted.set(close);
        close
    }
}

/// Opens a question about an action that does not remove anything.
pub(crate) fn open_confirm(
    title: &'static str,
    description: impl Into<Message>,
    confirm_label: &'static str,
    on_confirm: impl Fn(&ClickEvent, &mut Window, &mut gpui::App) -> bool + 'static,
    window: &mut Window,
    cx: &mut gpui::App,
) {
    Confirm::new(title, description, confirm_label).open(on_confirm, window, cx);
}

#[cfg(test)]
mod tests {
    use std::{cell::Cell, rc::Rc};

    use gpui::{
        AppContext as _, Context, Entity, IntoElement, ParentElement as _, Render, Styled as _, VisualTestContext,
        Window, div, point, px, size,
    };
    use gpui_component::{Root, WindowExt as _};

    use super::Confirm;

    struct Host;

    impl Render for Host {
        fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
            div().size_full().children(Root::render_dialog_layer(window, cx))
        }
    }

    fn draw(root: &Entity<Root>, cx: &mut VisualTestContext) {
        let area = size(px(960.), px(640.));
        cx.simulate_resize(area);
        cx.draw(point(px(0.), px(0.)), area, |_, _| root.clone());
    }

    #[gpui::test]
    fn a_rejected_answer_keeps_the_question_open(cx: &mut gpui::TestAppContext) {
        cx.update(gpui_component::init);
        let (root, cx) = cx.add_window_view(|window, cx| Root::new(cx.new(|_| Host), window, cx));
        let runs = Rc::new(Cell::new(0));
        let accept = Rc::new(Cell::new(false));
        let (counter, accepted) = (runs.clone(), accept.clone());
        cx.update(|window, app| {
            Confirm::new("Delete Proxy endpoint", "Delete Proxy proxy-a:8081.", "Delete")
                .target("proxy-a:8081")
                .destructive()
                .open(
                    move |_, _, _| {
                        counter.set(counter.get() + 1);
                        accepted.get()
                    },
                    window,
                    app,
                );
        });
        draw(&root, cx);
        assert!(cx.debug_bounds("confirm-dialog-target").is_some());
        let confirm = cx.debug_bounds("confirm-dialog-ok").unwrap().center();

        // A rejected answer keeps the question open, so it can be answered again.
        cx.simulate_click(confirm, gpui::Modifiers::default());
        assert_eq!(runs.get(), 1);
        cx.update(|window, app| assert!(window.has_active_dialog(app)));

        accept.set(true);
        cx.simulate_click(confirm, gpui::Modifiers::default());
        assert_eq!(runs.get(), 2);
        cx.update(|window, app| assert!(!window.has_active_dialog(app)));
    }

    #[gpui::test]
    fn a_double_click_runs_the_confirmed_action_once(cx: &mut gpui::TestAppContext) {
        cx.update(gpui_component::init);
        let (_root, cx) = cx.add_window_view(|window, cx| Root::new(cx.new(|_| Host), window, cx));
        let runs = Cell::new(0);
        let answer = super::accept_once(|_, _, _| {
            runs.set(runs.get() + 1);
            true
        });
        cx.update(|window, app| {
            assert!(answer(&gpui::ClickEvent::default(), window, app));
            assert!(!answer(&gpui::ClickEvent::default(), window, app));
        });
        assert_eq!(runs.get(), 1);
    }
}
