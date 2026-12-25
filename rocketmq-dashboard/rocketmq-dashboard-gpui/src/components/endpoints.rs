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

//! The saved endpoints of a connection, and the choice that replaces the current one.

use std::rc::Rc;

use gpui::{
    AnyElement, App, AppContext as _, Context, Div, Entity, FocusHandle, InteractiveElement as _, IntoElement,
    ParentElement as _, Render, SharedString, Styled as _, Window, div, prelude::FluentBuilder as _, px,
};
use gpui_component::{
    StyledExt as _, WindowExt as _,
    button::Button,
    input::{Input, InputState},
    radio::Radio,
};

use crate::{
    components::{
        figures::fact,
        focus_button::FocusBorder as _,
        form_dialog::{self, CommandForm, FormResult, form_dialog},
        status_badge::{self, BadgeTone},
    },
    i18n::{Message, tr},
    theme::ActivePalette as _,
};

/// One saved endpoint.
pub(crate) struct EndpointRow {
    pub(crate) address: String,
    pub(crate) current: bool,
    /// What the last check found, never a guess.
    pub(crate) status: AnyElement,
    /// The time or the reason of that status.
    pub(crate) note: Option<String>,
    pub(crate) actions: Vec<Button>,
}

/// Shows the endpoints below each other. Rows are named `<name>-row-<index>`.
pub(crate) fn rows(name: &'static str, rows: impl IntoIterator<Item = EndpointRow>, cx: &App) -> Div {
    let palette = cx.palette();
    div()
        .w_full()
        .min_w_0()
        .children(rows.into_iter().enumerate().map(|(index, row)| {
            div()
                .debug_selector(move || format!("{name}-row-{index}"))
                .w_full()
                .min_w_0()
                .px_4()
                .py_2()
                .flex()
                .flex_wrap()
                .items_center()
                .gap_3()
                .text_sm()
                .when(index > 0, |line| line.border_t_1().border_color(palette.rule))
                .child(
                    div()
                        .flex_1()
                        .min_w(px(220.))
                        .flex()
                        .items_center()
                        .gap_2()
                        .child(
                            div()
                                .min_w_0()
                                .whitespace_normal()
                                .font_medium()
                                .text_color(palette.heading)
                                .child(row.address),
                        )
                        .when(row.current, |line| {
                            line.child(status_badge::render(tr("Current"), BadgeTone::Accent, cx))
                        }),
                )
                .child(
                    div()
                        .w(px(230.))
                        .min_w_0()
                        .child(row.status)
                        .children(row.note.map(|note| {
                            div()
                                .w_full()
                                .whitespace_normal()
                                .text_xs()
                                .text_color(palette.auxiliary_text)
                                .child(note)
                        })),
                )
                .child(
                    // The same width in each row keeps the status in one column.
                    div()
                        .w(px(220.))
                        .flex()
                        .flex_none()
                        .justify_end()
                        .gap_2()
                        .children(row.actions),
                )
        }))
}

/// The field for a new endpoint with its buttons.
pub(crate) fn editor(input: &Entity<InputState>, busy: bool, actions: Vec<Button>) -> Div {
    div()
        .w_full()
        .flex()
        .flex_wrap()
        .items_center()
        .gap_2()
        .child(
            div()
                .flex_1()
                .min_w(px(220.))
                .max_w(px(460.))
                .child(Input::new(input).disabled(busy)),
        )
        .children(actions)
}

/// Asks what replaces the current endpoint before it is removed. Nothing is selected at first.
pub(crate) struct ReplacementForm {
    title: &'static str,
    address: String,
    impact: Message,
    options: Vec<SharedString>,
    selected: Option<usize>,
    submitted: bool,
    focus: FocusHandle,
}

impl ReplacementForm {
    /// Opens the question. `on_confirm` receives the position of the chosen option once.
    pub(crate) fn open(
        title: &'static str,
        address: String,
        impact: impl Into<Message>,
        options: Vec<SharedString>,
        on_confirm: impl Fn(usize, &mut Window, &mut App) + 'static,
        window: &mut Window,
        cx: &mut App,
    ) {
        let impact = impact.into();
        let form = cx.new(|cx| Self {
            title,
            address,
            impact,
            options,
            selected: None,
            submitted: false,
            focus: cx.focus_handle(),
        });
        let on_confirm = Rc::new(on_confirm);
        window.open_dialog(cx, move |dialog, window, cx| {
            let owner = form.clone();
            let on_confirm = on_confirm.clone();
            form_dialog(
                "endpoint-replace",
                dialog,
                &form,
                move |_, window, cx| {
                    let choice = owner.update(cx, |form, cx| {
                        let choice = form.selected.filter(|_| !form.submitted);
                        form.submitted |= choice.is_some();
                        cx.notify();
                        choice
                    });
                    if let Some(choice) = choice {
                        window.close_dialog(cx);
                        on_confirm(choice, window, cx);
                    }
                },
                |_, _, _| {},
                window,
                cx,
            )
        });
    }
}

impl CommandForm for ReplacementForm {
    fn title(&self) -> &'static str {
        self.title
    }

    fn confirm_label(&self) -> &'static str {
        "Replace and remove"
    }

    fn is_destructive(&self) -> bool {
        true
    }

    fn can_submit(&self) -> bool {
        self.selected.is_some()
    }

    fn is_submitted(&self) -> bool {
        self.submitted
    }

    fn can_close(&self) -> bool {
        true
    }

    fn focus_handle(&self) -> &FocusHandle {
        &self.focus
    }
}

impl Render for ReplacementForm {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let palette = cx.palette();
        let options = self.options.iter().enumerate().map(|(index, option)| {
            Radio::new(("endpoint-replace-option", index))
                .focus_border()
                .debug_selector(move || format!("endpoint-replace-option-{index}"))
                .label(option.clone())
                .checked(self.selected == Some(index))
                .disabled(self.submitted)
                .on_click(cx.listener(move |form, _, _, cx| {
                    form.selected = Some(index);
                    cx.notify();
                }))
        });
        let choices = div()
            .w_full()
            .min_w_0()
            .p_3()
            .flex()
            .flex_col()
            .gap_3()
            .rounded_lg()
            .border_1()
            .border_color(palette.rule)
            .child(
                div()
                    .text_sm()
                    .font_medium()
                    .text_color(palette.heading)
                    .child(tr("Use instead")),
            )
            .children(options);
        let fields = div()
            .child(fact(tr("Removed endpoint"), self.address.clone(), cx))
            .child(
                div()
                    .w_full()
                    .whitespace_normal()
                    .text_sm()
                    .text_color(palette.secondary_text)
                    .child(self.impact.to_string()),
            )
            .child(choices);
        form_dialog::body("endpoint-replace", &self.focus, Some(fields), FormResult::None, window)
    }
}
