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

//! The dialog around a form that sends one reviewed command and then shows its result.

use gpui::{
    App, ClickEvent, Context, Div, Entity, FocusHandle, InteractiveElement as _, IntoElement, ParentElement as _,
    Pixels, Render, StatefulInteractiveElement as _, Styled as _, Window, div, px,
};
use gpui_component::{
    Disableable as _,
    button::ButtonVariant,
    dialog::{Dialog, DialogButtonProps},
    input::InputState,
};

use crate::{
    components::focus_button::{focus_button, focus_frame},
    i18n::{editable_dialog_title, tr},
    theme::ActivePalette as _,
};

/// A fixed width, because a scrolled form otherwise shrinks to its content.
pub(crate) const FORM_WIDTH: Pixels = px(572.);

pub(crate) trait CommandForm: Render {
    fn title(&self) -> &'static str;
    fn confirm_label(&self) -> &'static str;
    /// Whether the command removes something.
    fn is_destructive(&self) -> bool;
    /// Whether the form has all that the command needs.
    fn can_submit(&self) -> bool {
        true
    }
    /// Whether the command was handed over. The same form never sends it again.
    fn is_submitted(&self) -> bool;
    /// `false` while the command runs.
    fn can_close(&self) -> bool;
    /// Takes the focus when a submission disables the focused control, so that Esc still closes the dialog.
    fn focus_handle(&self) -> &FocusHandle;
}

/// Accepts text without a line break. An Enter press would otherwise reach a single-line input.
pub(crate) fn single_line(text: &str, _: &mut Context<InputState>) -> bool {
    !text.contains(['\r', '\n'])
}

/// Builds the dialog around a form. `submit` never closes it, because the form shows the result.
///
/// The buttons are named `<name>-close` and `<name>-confirm`.
pub(crate) fn form_dialog<F: CommandForm>(
    name: &'static str,
    dialog: Dialog,
    form: &Entity<F>,
    submit: impl Fn(&ClickEvent, &mut Window, &mut App) + 'static,
    close: impl Fn(&ClickEvent, &mut Window, &mut App) + 'static,
    window: &Window,
    cx: &App,
) -> Dialog {
    let (title, confirm, destructive) = {
        let form = form.read(cx);
        (form.title(), form.confirm_label(), form.is_destructive())
    };
    let footer_form = form.clone();
    let cancel_form = form.clone();
    let submitted_form = form.clone();
    dialog
        .title(editable_dialog_title(title))
        .w(FORM_WIDTH + px(48.))
        .margin_top(px(16.))
        .max_h(window.viewport_size().height - px(32.))
        .confirm()
        .child(form.clone())
        .button_props(
            DialogButtonProps::default()
                .ok_text(tr(confirm))
                .ok_variant(if destructive {
                    ButtonVariant::Danger
                } else {
                    ButtonVariant::Primary
                })
                .cancel_text(tr("Close")),
        )
        .footer(move |ok, cancel, window, cx| {
            // The disabled button keeps its place. A second click must not reach the Close button.
            let form = footer_form.read(cx);
            let ok = if form.is_submitted() || !form.can_submit() {
                focus_button((name, 1_usize))
                    .label(tr(confirm))
                    .disabled(true)
                    .into_any_element()
            } else {
                ok(window, cx)
            };
            vec![
                focus_frame((name, 2_usize), window, cx)
                    .debug_selector(move || format!("{name}-close"))
                    .child(cancel(window, cx)),
                focus_frame((name, 3_usize), window, cx)
                    .debug_selector(move || format!("{name}-confirm"))
                    .child(ok),
            ]
        })
        .on_ok(move |event, window, cx| {
            submit(event, window, cx);
            let form = submitted_form.read(cx);
            if form.is_submitted() {
                window.focus(form.focus_handle());
            }
            false
        })
        .on_cancel(move |_, _, cx| cancel_form.read(cx).can_close())
        .on_close(close)
}

/// A form control below its label, with a line that says what it accepts.
pub(crate) fn labeled(label: &'static str, control: Div, hint: Option<&'static str>, cx: &App) -> Div {
    let palette = cx.palette();
    div()
        .w_full()
        .min_w_0()
        .flex()
        .flex_col()
        .gap_1()
        .child(div().text_sm().text_color(palette.secondary_text).child(tr(label)))
        .child(control)
        .children(hint.map(|hint| {
            div()
                .w_full()
                .whitespace_normal()
                .text_xs()
                .text_color(palette.auxiliary_text)
                .child(tr(hint))
        }))
}

/// What a form shows below its fields.
pub(crate) enum FormResult {
    None,
    /// One notice.
    Notice(Div),
    /// A notice with the result of each target.
    Report(Div),
}

/// Puts the result below the fields, so that it stays visible wherever the fields are scrolled to.
///
/// The parts are named `<name>-form` and `<name>-result`.
pub(crate) fn body(
    name: &'static str,
    focus: &FocusHandle,
    fields: Option<Div>,
    result: FormResult,
    window: &Window,
) -> Div {
    const GAP: Pixels = px(12.);
    // Reserve the dialog title, footer, padding and window margins outside the form.
    let room = (window.viewport_size().height - px(200.)).max(px(160.));
    // The parts get fixed limits. A part that shrinks to the free height cuts off wrapped text.
    let (result, reserved) = match result {
        FormResult::None => (None, px(0.)),
        FormResult::Notice(notice) => (Some(notice), px(72.) + GAP),
        FormResult::Report(report) => (Some(report), (room + GAP) * 0.5),
    };
    let result_room = if fields.is_some() { reserved - GAP } else { room };
    let part = |suffix: &'static str, content: Div, room: Pixels| {
        div()
            .id((name, if suffix == "form" { 2_usize } else { 3 }))
            .debug_selector(move || format!("{name}-{suffix}"))
            .flex_none()
            .w(FORM_WIDTH)
            .max_w_full()
            .max_h(room)
            .overflow_y_scroll()
            .child(
                content
                    .w(FORM_WIDTH)
                    .max_w_full()
                    .min_w_0()
                    // The scroll area cuts off the border of a control that touches its edge.
                    .py(px(2.))
                    .flex()
                    .flex_col(),
            )
    };
    div()
        .track_focus(focus)
        .w_full()
        .flex()
        .flex_col()
        .gap(GAP)
        .children(fields.map(|fields| part("form", fields.gap_4(), room - reserved)))
        .children(result.map(|result| part("result", result.gap_2(), result_room)))
}
