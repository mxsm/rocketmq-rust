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

//! Layout of the storage engine settings and of the storage setup before sign-in.

use gpui::{
    Div, InteractiveElement as _, IntoElement, ParentElement as _, Render, Styled as _, div,
    prelude::FluentBuilder as _, px,
};
use gpui_component::{
    Disableable as _, Sizable as _, StyledExt as _, button::ButtonVariants as _, radio::Radio,
    scroll::ScrollableElement as _,
};

use super::*;
use crate::{
    components::{
        figures::fact,
        focus_button::{FocusBorder as _, MainAction as _, focus_button},
        list_panel::card,
        states::{self, NoticeTone},
        status_badge::{self, BadgeTone},
    },
    features::ops::key_values,
    i18n::tr_format,
    theme::ActivePalette as _,
};

const ENGINES: [StorageEngine; 4] = [
    StorageEngine::File,
    StorageEngine::Sqlite,
    StorageEngine::MySql,
    StorageEngine::Postgres,
];

impl StorageSetupView {
    fn overridden(&self) -> bool {
        self.snapshot
            .as_ref()
            .is_some_and(|snapshot| snapshot.source == SelectionSource::Environment)
    }

    /// The engine in use, and the choice for the next launch.
    fn render_engine(&self, cx: &mut Context<Self>) -> Div {
        let palette = cx.palette();
        let quiet = |text: &'static str| {
            div()
                .w_full()
                .whitespace_normal()
                .text_xs()
                .text_color(palette.auxiliary_text)
                .child(tr(text))
        };
        let overridden = self.overridden();
        let mut body = div().p_4().flex().flex_col().gap_4();
        if let Some(snapshot) = &self.snapshot {
            let source = match snapshot.source {
                SelectionSource::Default => "default",
                SelectionSource::Saved => "saved choice",
                SelectionSource::Environment => "external environment override",
                SelectionSource::Injected => "injected authority",
            };
            let next = if overridden {
                tr("Set by the environment variable").to_owned()
            } else {
                snapshot
                    .saved_engine
                    .map_or(tr("None (File by default)"), engine_label)
                    .to_owned()
            };
            body = body.child(
                div()
                    .w_full()
                    .flex()
                    .flex_col()
                    .gap_3()
                    .child(fact(
                        tr("Used now"),
                        format!(
                            "{} · {}",
                            snapshot.current_engine.map_or(tr("Unavailable"), engine_label),
                            tr(source)
                        ),
                        cx,
                    ))
                    .child(fact(tr("Saved for the next launch"), next, cx))
                    .child(fact(
                        tr("Choice file"),
                        snapshot.selection_path.display().to_string(),
                        cx,
                    )),
            );
            if overridden {
                body = body.child(
                    states::notice(
                        NoticeTone::Info,
                        tr("ROCKETMQ_DASHBOARD_GPUI_STORAGE_ENGINE sets the engine. Change or remove the variable and start Dashboard again to use another engine."),
                        cx,
                    )
                    .debug_selector(|| "storage-engine-override".into()),
                );
            }
            if let Some(error) = &snapshot.selection_error {
                body = body.child(states::notice(
                    NoticeTone::Danger,
                    tr_format!(
                        "The saved choice could not be read. %{error} A new choice replaces it.",
                        error = error.localized_summary()
                    ),
                    cx,
                ));
            }
        }
        let locked = self.busy || self.loading || overridden || self.snapshot.is_none();
        let options = ENGINES.into_iter().enumerate().map(|(index, engine)| {
            let disabled = locked || !engine.is_compiled();
            Radio::new(("storage-engine-choice", index))
                .focus_border()
                .debug_selector(move || format!("storage-engine-{index}"))
                .text_sm()
                .label(format!(
                    "{}{}",
                    engine_label(engine),
                    if engine.is_compiled() {
                        ""
                    } else {
                        tr(" (not compiled)")
                    }
                ))
                .checked(self.draft_engine == engine)
                .disabled(disabled)
                .on_key_down(cx.listener(move |view, event: &gpui::KeyDownEvent, _, cx| {
                    if !disabled && matches!(event.keystroke.key.as_str(), "space" | "enter") {
                        view.draft_engine = engine;
                        cx.stop_propagation();
                        cx.notify();
                    }
                }))
                .on_click(cx.listener(move |view, checked, _, cx| {
                    if *checked {
                        view.draft_engine = engine;
                        cx.notify();
                    }
                }))
        });
        body = body
            .child(div().w_full().min_w_0().flex().flex_wrap().gap_4().children(options))
            .child(quiet(
                "The connection of a database comes only from ROCKETMQ_DASHBOARD_GPUI_DATABASE_URL. Its value is never shown or saved.",
            ))
            .child(
                div().flex().child(
                    focus_button("storage-save-engine")
                        .debug_selector(|| "storage-save-engine".into())
                        .label(tr("Save for the next launch…"))
                        .outline()
                        .disabled(!self.can_save())
                        .on_click(cx.listener(|view, _, window, cx| view.confirm_save(window, cx))),
                ),
            );
        card(
            "Storage engine",
            "One engine keeps the settings, environments, history, monitor rules, sessions and audit records. Another engine is used after a restart.",
            None,
            body,
            cx,
        )
    }

    /// What the last read of the engine found.
    fn render_authority(&self, cx: &mut Context<Self>) -> Div {
        let refresh = focus_button("storage-refresh")
            .debug_selector(|| "storage-refresh".into())
            .label(tr("Refresh engine status"))
            .small()
            .outline()
            .loading(self.loading)
            .disabled(self.busy || self.loading)
            .on_click(cx.listener(|view, _, _, cx| view.refresh(cx)));
        let body = div().p_4();
        let body = match self.snapshot.as_ref().map(|snapshot| (snapshot, &snapshot.status)) {
            None => body
                .text_sm()
                .text_color(cx.palette().auxiliary_text)
                .child(if self.loading {
                    tr("Reading the status…")
                } else {
                    tr("The status was not read.")
                }),
            Some((_, Err(error))) => body.child(
                states::notice(NoticeTone::Danger, error.localized_summary(), cx)
                    .debug_selector(|| "storage-authority-error".into()),
            ),
            Some((snapshot, Ok(status))) => {
                let is_file = status.engine == StorageEngine::File;
                let not_applicable = || tr("Not applicable").to_owned();
                let facts = [
                    ("Authority", engine_label(status.engine).to_owned()),
                    ("Status checked", time_label(snapshot.checked_at_epoch_ms)),
                    (
                        "Workspace",
                        if is_file {
                            tr("One directory of files")
                        } else if status.initialized {
                            tr("Initialized")
                        } else {
                            tr("Empty — explicit setup required")
                        }
                        .to_owned(),
                    ),
                    ("Storage schema", status.schema_version.to_string()),
                    (
                        "Loaded document schema",
                        status
                            .document_schema_version
                            .map_or_else(|| tr("Not present").to_owned(), |value| value.to_string()),
                    ),
                    (
                        if is_file {
                            "Last write observed by this process"
                        } else {
                            "Last write recorded by shared authority"
                        },
                        time_label(status.last_successful_write_epoch_ms),
                    ),
                    (
                        "Pool connections",
                        status
                            .pool_connections
                            .map_or_else(not_applicable, |value| value.to_string()),
                    ),
                    (
                        "Idle connections",
                        status
                            .pool_idle_connections
                            .map_or_else(not_applicable, |value| value.to_string()),
                    ),
                ];
                body.debug_selector(|| "storage-authority-status".into())
                    .child(key_values(facts, cx))
            }
        };
        card(
            "Engine status",
            "Read from the engine that is used now.",
            Some(refresh.into_any_element()),
            body,
            cx,
        )
    }

    /// Prepares an empty database. A workspace with data is never changed here.
    fn render_workspace(&self, cx: &mut Context<Self>) -> Div {
        let palette = cx.palette();
        let ready = self.can_setup();
        let badge = if self.initialized() {
            status_badge::render(tr("Initialized"), BadgeTone::Success, cx)
        } else if ready {
            status_badge::render(tr("Empty"), BadgeTone::Warning, cx)
        } else {
            status_badge::render(tr("Unknown"), BadgeTone::Neutral, cx)
        };
        let reason = if self.initialized() {
            "This workspace is ready. Continue the startup."
        } else if ready {
            "Start with empty records, or import the files of an earlier Dashboard. The files do not change."
        } else {
            "Only a connected and empty SQL workspace can be set up. Read the status again after you corrected the connection."
        };
        let body = div()
            .p_4()
            .flex()
            .flex_col()
            .gap_4()
            .children(
                self.snapshot
                    .as_ref()
                    .and_then(|snapshot| snapshot.status.as_ref().err())
                    .map(|error| states::notice(NoticeTone::Danger, error.localized_summary(), cx)),
            )
            .when(self.must_refresh, |body| {
                body.child(states::notice(
                    NoticeTone::Warning,
                    tr("It is not known whether the setup succeeded. The source files did not change. Refresh the engine status before another attempt."),
                    cx,
                ))
            })
            .child(
                div()
                    .w_full()
                    .whitespace_normal()
                    .text_sm()
                    .text_color(palette.secondary_text)
                    .child(tr(reason)),
            )
            .child(fact(
                tr("Import from"),
                self.source_path.display().to_string(),
                cx,
            ))
            .child(
                div()
                    .flex()
                    .flex_wrap()
                    .gap_2()
                    .child(
                        focus_button("storage-initialize")
                            .debug_selector(|| "storage-initialize".into())
                            .label(tr("Initialize workspace…"))
                            .outline()
                            .disabled(!ready)
                            .on_click(cx.listener(|view, _, window, cx| {
                                view.confirm_setup(WorkspaceSetupAction::Initialize, window, cx)
                            })),
                    )
                    .child(
                        focus_button("storage-import")
                            .debug_selector(|| "storage-import".into())
                            .label(tr("Import workspace…"))
                            .outline()
                            .disabled(!ready || self.source_path.as_os_str().is_empty())
                            .on_click(cx.listener(|view, _, window, cx| {
                                view.confirm_setup(
                                    WorkspaceSetupAction::ImportLegacy {
                                        config_path: view.source_path.clone(),
                                    },
                                    window,
                                    cx,
                                )
                            })),
                    )
                    .child(
                        focus_button("storage-choose-source")
                            .debug_selector(|| "storage-choose-source".into())
                            .label(tr("Choose another file…"))
                            .ghost()
                            .disabled(!ready)
                            .on_click(cx.listener(|view, _, _, cx| view.choose_source(cx))),
                    ),
            );
        card(
            "SQL workspace",
            "The records of Dashboard in the connected database.",
            Some(badge.into_any_element()),
            body,
            cx,
        )
    }

    fn render_feedback(&self, cx: &Context<Self>) -> Vec<Div> {
        let mut notices = Vec::new();
        if self.busy {
            notices.push(states::notice(
                NoticeTone::Info,
                tr("Saving… This continues when you leave this view."),
                cx,
            ));
        }
        if let Some(notice) = &self.notice {
            notices.push(states::notice(NoticeTone::Info, tr(notice).to_owned(), cx));
        }
        if let Some(error) = &self.error {
            notices.push(
                states::notice(NoticeTone::Danger, error.localized_summary(), cx)
                    .debug_selector(|| "storage-setup-error".into()),
            );
        }
        notices
    }

    fn render_recovery(&self, window: &Window, cx: &mut Context<Self>) -> Div {
        let palette = cx.palette();
        let content = self.render_content(cx);
        let width = window.viewport_size().width;
        let footer = div()
            .w(width)
            .flex_none()
            .px_6()
            .py_3()
            .flex()
            .flex_wrap()
            .justify_center()
            .gap_2()
            .bg(palette.panel)
            .border_t_1()
            .border_color(palette.line)
            .child(
                focus_button("storage-back")
                    .debug_selector(|| "storage-back".into())
                    .label(tr("Back"))
                    .outline()
                    .disabled(self.busy)
                    .on_click(cx.listener(|_, _, _, cx| cx.emit(StorageSetupIntent::Back))),
            )
            .child(
                focus_button("storage-quit")
                    .debug_selector(|| "storage-quit".into())
                    .label(tr("Quit Dashboard"))
                    .outline()
                    .disabled(self.busy)
                    .on_click(|_, _, cx| cx.quit()),
            )
            .child(
                focus_button("storage-continue")
                    .debug_selector(|| "storage-continue".into())
                    .label(tr("Continue startup"))
                    .main_action()
                    .disabled(self.busy || self.loading || !self.initialized())
                    .on_click(cx.listener(|_, _, _, cx| cx.emit(StorageSetupIntent::Completed))),
            );
        div()
            .size_full()
            .flex()
            .flex_col()
            .bg(palette.canvas)
            .track_focus(&self.focus_handle)
            // The language, theme and full-screen controls use this space.
            .pt(px(48.))
            .child(
                div()
                    .debug_selector(|| "storage-setup-viewport".into())
                    .w_full()
                    .flex_1()
                    .min_h_0()
                    .child(
                        div().size_full().overflow_y_scrollbar().child(
                            div()
                                .w(width)
                                .px_4()
                                .pt_4()
                                .pb_6()
                                .child(content.w(px(1000.)).max_w_full().mx_auto()),
                        ),
                    ),
            )
            .child(footer)
    }

    fn render_content(&self, cx: &mut Context<Self>) -> Div {
        let recovery = self.mode == StorageSetupMode::Recovery;
        div()
            .debug_selector(|| "storage-setup-content".into())
            .w_full()
            .min_w_0()
            .h_auto()
            .flex_shrink_0()
            .flex()
            .flex_col()
            .gap_4()
            .when(recovery, |content| {
                content.child(
                    div()
                        .text_xl()
                        .font_semibold()
                        .text_color(cx.palette().heading)
                        .child(tr("Storage setup")),
                )
            })
            .children(self.render_feedback(cx))
            // An empty workspace is the usual reason for this view.
            .when(recovery, |content| content.child(self.render_workspace(cx)))
            .child(self.render_engine(cx))
            .child(self.render_authority(cx))
    }
}

impl Render for StorageSetupView {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        match self.mode {
            StorageSetupMode::Recovery => self.render_recovery(window, cx),
            StorageSetupMode::Preferences => self.render_content(cx),
        }
    }
}

fn time_label(value: Option<u64>) -> String {
    value
        .and_then(|value| i64::try_from(value).ok())
        .and_then(chrono::DateTime::from_timestamp_millis)
        .map(|time| time.format("%Y-%m-%d %H:%M:%S UTC").to_string())
        .unwrap_or_else(|| tr("Not observed").into())
}
