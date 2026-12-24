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

//! Shared loading, empty, retained and failed states.
//!
//! These compositions only draw. A caller passes the actions, so no state here can start a request
//! or repeat a command by itself.

use std::time::{Duration, SystemTime};

use gpui::{
    App, ClickEvent, Div, InteractiveElement as _, ParentElement as _, SharedString, Styled as _, Window, div,
    prelude::FluentBuilder as _, px,
};
use gpui_component::{
    Icon, IconName, Sizable as _, StyledExt as _,
    button::{Button, ButtonVariants as _},
    skeleton::Skeleton,
};

use crate::{
    i18n::{tr, tr_format},
    state::Loadable,
    theme::{ActivePalette as _, Palette, Tone, metrics},
};

/// Handler type for a state without a second action.
pub(crate) type NoAction = fn(&ClickEvent, &mut Window, &mut App);

/// Renders the standard startup loading card using the official Skeleton component.
pub(crate) fn loading_state(cx: &App) -> Div {
    let palette = cx.palette();
    div()
        .w(px(520.))
        .max_w_full()
        .p_6()
        .flex()
        .flex_col()
        .gap_4()
        .child(
            div()
                .text_xl()
                .font_semibold()
                .text_color(palette.heading)
                .child(tr("Starting RocketMQ Dashboard")),
        )
        .child(
            div()
                .text_sm()
                .text_color(palette.secondary_text)
                .child(tr("Loading local dashboard settings…")),
        )
        .child(Skeleton::new().h(px(18.)))
        .child(Skeleton::new().secondary().h(px(18.)).w(px(360.)))
}

/// Renders a standard empty or unavailable state without inventing business data.
pub(crate) fn empty_state(title: &str, description: &str, cx: &App) -> Div {
    let palette = cx.palette();
    message(
        IconName::Inbox,
        palette.neutral,
        palette.auxiliary_text,
        title,
        description,
        cx,
    )
}

/// Renders a recoverable error state with caller-owned intents.
pub(crate) fn error_state(
    title: &str,
    description: &str,
    retry: Option<impl Fn(&ClickEvent, &mut Window, &mut App) + 'static>,
    open_config: Option<impl Fn(&ClickEvent, &mut Window, &mut App) + 'static>,
    cx: &App,
) -> Div {
    let tone = cx.palette().danger;
    message(IconName::TriangleAlert, tone.surface, tone.base, title, description, cx).when(
        retry.is_some() || open_config.is_some(),
        |this| {
            this.child(
                div()
                    .mt_2()
                    .flex()
                    .flex_wrap()
                    .justify_center()
                    .gap_2()
                    .when_some(retry, |this, retry| {
                        this.child(
                            Button::new("retry-startup")
                                .label(tr("Retry"))
                                .primary()
                                .on_click(retry),
                        )
                    })
                    .when_some(open_config, |this, open_config| {
                        this.child(
                            Button::new("open-config-location")
                                .label(tr("Open configuration"))
                                .outline()
                                .on_click(open_config),
                        )
                    }),
            )
        },
    )
}

fn message(
    icon: IconName,
    surface: gpui::Hsla,
    foreground: gpui::Hsla,
    title: &str,
    description: &str,
    cx: &App,
) -> Div {
    let palette = cx.palette();
    div()
        .w(px(520.))
        .max_w_full()
        .mx_auto()
        .p_6()
        .flex()
        .flex_col()
        .items_center()
        .gap_2()
        .text_center()
        .child(
            div()
                .size(px(40.))
                .flex_shrink_0()
                .flex()
                .items_center()
                .justify_center()
                .rounded(px(10.))
                .bg(surface)
                .text_color(foreground)
                .child(Icon::new(icon).size(px(20.))),
        )
        .child(
            div()
                .mt_1()
                .font_semibold()
                .text_color(palette.heading)
                .child(title.to_owned()),
        )
        .child(
            div()
                .max_w_full()
                .text_sm()
                .text_color(palette.secondary_text)
                .child(description.to_owned()),
        )
}

/// Meaning of an inline notice.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum NoticeTone {
    /// Progress or a neutral result.
    Info,
    /// Incomplete or outdated data that is still usable.
    Warning,
    /// A failure that needs attention.
    Danger,
}

impl NoticeTone {
    /// Tone for the state of a submitted command.
    ///
    /// `incomplete` covers a partial result, an unknown outcome and an applied change that could not
    /// be read back. None of these is a plain failure, and none may be sent again.
    pub(crate) const fn for_command(incomplete: bool) -> Self {
        if incomplete { Self::Warning } else { Self::Info }
    }

    fn colors(self, palette: &Palette) -> Tone {
        match self {
            Self::Info => palette.info,
            Self::Warning => palette.warning,
            Self::Danger => palette.danger,
        }
    }

    fn icon(self) -> IconName {
        match self {
            Self::Info => IconName::Info,
            Self::Warning | Self::Danger => IconName::TriangleAlert,
        }
    }
}

/// Renders an inline notice. Add details and buttons as children.
/// Fills the width of a column. A full-width style does not do this inside a scrolled column.
pub(crate) fn notice(tone: NoticeTone, summary: impl Into<SharedString>, cx: &App) -> Div {
    let colors = tone.colors(cx.palette());
    div()
        .min_w_0()
        .flex_shrink_0()
        .px_4()
        .py(px(10.))
        .flex()
        .flex_wrap()
        .items_center()
        .gap_x_3()
        .gap_y_2()
        .rounded(metrics::CONTROL_RADIUS)
        .border_1()
        .border_color(colors.base.opacity(0.23))
        .bg(colors.surface)
        .text_sm()
        .text_color(colors.base)
        .child(Icon::new(tone.icon()).size(px(16.)))
        .child(div().flex_1().min_w(px(200.)).child(summary.into()))
}

/// Renders the first-load, empty or failed state of a resource that has no value to show.
pub(crate) fn resource_message<T>(title: &str, state: &Loadable<T>, cx: &App) -> Div {
    let palette = cx.palette();
    let (message, color) = match state {
        Loadable::Idle | Loadable::InitialLoading => (tr("Loading…"), palette.secondary_text),
        Loadable::Refreshing(_) => (tr("Refreshing…"), palette.secondary_text),
        Loadable::Empty => (tr("No data returned."), palette.secondary_text),
        Loadable::Failed { error, .. } => (error.localized_summary(), palette.danger.base),
        Loadable::Ready(_) => ("", palette.secondary_text),
    };
    div()
        .p_4()
        .text_sm()
        .text_color(color)
        .child(tr_format!("%{title}: %{message}", title = title, message = message))
}

/// Renders how current a retained value is.
///
/// A refresh or a failed refresh keeps the time of the value on screen, never the time of the
/// attempt. Only a retryable failure offers `retry`, and it repeats this read alone.
///
/// Elements are named `<id>-refreshing`, `<id>-error`, `<id>-last-updated` and `retry-<id>`.
pub(crate) fn resource_status<T>(
    id: &'static str,
    title: &str,
    state: &Loadable<T>,
    updated_epoch_ms: Option<u64>,
    retry: impl Fn(&ClickEvent, &mut Window, &mut App) + 'static,
    cx: &App,
) -> Option<Div> {
    let muted = cx.palette().secondary_text;
    let updated = updated_epoch_ms.map(|updated| {
        div()
            .debug_selector(move || format!("{id}-last-updated"))
            .text_xs()
            .child(last_updated(updated))
    });
    match state {
        Loadable::Refreshing(_) => Some(
            div()
                .debug_selector(move || format!("{id}-refreshing"))
                .flex()
                .flex_wrap()
                .items_center()
                .gap_2()
                .text_sm()
                .text_color(muted)
                .child(tr_format!("%{title}: Refreshing…", title = title))
                .children(updated),
        ),
        Loadable::Failed {
            previous: Some(_),
            error,
        } => Some(
            notice(
                NoticeTone::Warning,
                tr_format!("%{title}: %{error}", title = title, error = error.localized_summary()),
                cx,
            )
            .debug_selector(move || format!("{id}-error"))
            .children(updated)
            .when(error.is_retryable(), |this| {
                let retry_id = format!("retry-{id}");
                let selector = retry_id.clone();
                this.child(
                    div().debug_selector(move || selector.clone()).child(
                        Button::new(SharedString::from(retry_id))
                            .label(tr("Retry"))
                            .outline()
                            .small()
                            .on_click(retry),
                    ),
                )
            }),
        ),
        Loadable::Ready(_) => updated.map(|updated| div().text_color(muted).child(updated)),
        Loadable::Idle | Loadable::InitialLoading | Loadable::Empty | Loadable::Failed { previous: None, .. } => None,
    }
}

fn last_updated(epoch_ms: u64) -> String {
    let elapsed_seconds = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH + Duration::from_millis(epoch_ms))
        .map_or(0, |elapsed| elapsed.as_secs());
    match elapsed_seconds {
        0..=59 => tr("Last updated: just now").into(),
        60..=3_599 => tr_format!("Last updated: %{minutes}m ago", minutes = elapsed_seconds / 60),
        _ => tr_format!("Last updated: %{hours}h ago", hours = elapsed_seconds / 3_600),
    }
}
