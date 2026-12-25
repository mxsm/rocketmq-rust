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

//! Layout of the storage settings.

use gpui::{Div, IntoElement as _};
use gpui_component::{Sizable as _, checkbox::Checkbox};
use rocketmq_dashboard_common::ConnectionScope;
use rocketmq_dashboard_storage::StorageEngine;

use super::*;
use crate::{
    components::{
        figures::{fact, grouped, section},
        focus_button::{FocusBorder as _, MainAction as _, focus_button},
        list_panel::card,
        states::NoticeTone,
        status_badge,
    },
    infrastructure::{
        config_store::{HISTORY_MAX_POINTS_CAP, HISTORY_MAX_SERIES_CAP, HISTORY_MAX_TOTAL_POINTS_CAP},
        history_health::{CollectionAttempt, CollectionSideHealth, CollectionStatus},
        local_storage_status::{FileReadState, FileWriteState, LocalFileStatus},
    },
};

impl OpsView {
    pub(in crate::features::ops) fn render_storage(&self, cx: &mut Context<Self>) -> Div {
        let snapshot = self.storage.status.as_ref();
        let is_file = snapshot.is_some_and(|status| status.native_storage.current_engine == Some(StorageEngine::File));
        div()
            .debug_selector(|| "ops-storage-page".into())
            .w_full()
            .min_w_0()
            .h_auto()
            .flex_shrink_0()
            .flex()
            .flex_col()
            .gap_4()
            .child(
                div()
                    .flex()
                    .flex_wrap()
                    .gap_2()
                    .child(
                        focus_button("refresh-storage-status")
                            .debug_selector(|| "refresh-storage-status".into())
                            .label(tr("Refresh status"))
                            .small()
                            .outline()
                            .loading(self.storage.loading)
                            .disabled(self.storage.loading || self.busy)
                            .on_click(cx.listener(|view, _, window, cx| view.refresh_storage(window, cx))),
                    )
                    .child(
                        focus_button("ops-open-config-directory")
                            .debug_selector(|| "ops-open-config-directory".into())
                            .label(tr("Open config directory"))
                            .small()
                            .outline()
                            .disabled(self.busy)
                            .on_click(cx.listener(|view, _, window, cx| view.open_config_directory(window, cx))),
                    ),
            )
            .children(self.storage.status_error.as_ref().map(|error| {
                states::notice(NoticeTone::Danger, error.localized_summary(), cx)
                    .debug_selector(|| "ops-storage-status-error".into())
            }))
            .child(self.native_storage.clone())
            .children(
                snapshot
                    .filter(|_| is_file)
                    .map(|status| render_files([&status.configuration, &status.history], cx)),
            )
            .child(self.render_history_settings(cx))
            .child(self.render_collection(cx))
    }

    fn render_history_settings(&self, cx: &mut Context<Self>) -> Div {
        let palette = cx.palette();
        let fields = [
            (
                "ops-history-interval",
                "Interval in seconds",
                tr("0 stops the collection").to_owned(),
            ),
            (
                "ops-history-points",
                "Points of each series",
                tr_format!("Up to %{count}", count = grouped(HISTORY_MAX_POINTS_CAP as u64)),
            ),
            (
                "ops-history-series",
                "Series",
                tr_format!("Up to %{count}", count = grouped(HISTORY_MAX_SERIES_CAP as u64)),
            ),
            (
                "ops-history-total",
                "Points in total",
                tr_format!("Up to %{count}", count = grouped(HISTORY_MAX_TOTAL_POINTS_CAP as u64)),
            ),
        ]
        .into_iter()
        .zip(&self.storage.inputs)
        .map(|((name, label, limit), input)| {
            div()
                .flex_1()
                .min_w(px(220.))
                .max_w(px(360.))
                .flex()
                .flex_col()
                .gap_1()
                .child(div().text_xs().text_color(palette.secondary_text).child(tr(label)))
                .child(
                    div()
                        .debug_selector(move || name.into())
                        .child(Input::new(input).disabled(self.busy)),
                )
                .child(div().text_xs().text_color(palette.auxiliary_text).child(limit))
        });
        let stale = self.storage.dirty && self.storage.revision != self.config.revision;
        let conflict = stale.then(|| {
            let saved = HistorySettings::from(self.config.foundations);
            states::notice(
                NoticeTone::Warning,
                tr_format!(
                    "The settings changed after you started (revision %{draft}, now %{current}). Saved now: %{state}, every %{interval} seconds, %{points} points of each series, %{series} series, %{total} points in total.",
                    draft = self.storage.revision,
                    current = self.config.revision,
                    state = tr(if saved.enabled { "Enabled" } else { "Disabled" }),
                    interval = saved.interval_seconds,
                    points = grouped(saved.retention.max_points_per_series as u64),
                    series = grouped(saved.retention.max_series as u64),
                    total = grouped(saved.retention.max_total_points as u64),
                ),
                cx,
            )
            .debug_selector(|| "ops-history-conflict".into())
            .child(
                focus_button("ops-history-use-current-revision")
                    .debug_selector(|| "ops-history-use-current-revision".into())
                    .label(tr("Keep my values"))
                    .small()
                    .outline()
                    .disabled(self.busy)
                    .on_click(cx.listener(|view, _, _, cx| view.rebase_history_draft(cx))),
            )
        });
        let body = div()
            .p_4()
            .flex()
            .flex_col()
            .gap_4()
            .children(conflict)
            .children(
                self.storage
                    .validation
                    .as_ref()
                    .map(|error| states::notice(NoticeTone::Danger, error.localized_summary(), cx)),
            )
            .child(
                Checkbox::new("ops-history-enabled")
                    .focus_border()
                    .debug_selector(|| "ops-history-enabled".into())
                    .text_sm()
                    .label(tr("Collect history"))
                    .checked(self.storage.enabled)
                    .disabled(self.busy)
                    .on_click(cx.listener(|view, enabled: &bool, _, cx| {
                        view.storage.enabled = *enabled;
                        view.history_changed(cx);
                    })),
            )
            .child(div().w_full().flex().flex_wrap().gap_3().children(fields))
            .child(
                div()
                    .w_full()
                    .whitespace_normal()
                    .text_xs()
                    .text_color(palette.auxiliary_text)
                    .child(tr(
                        "A limit of 0 keeps nothing. New limits apply when the next sample is stored.",
                    )),
            )
            .child(
                div()
                    .flex()
                    .flex_wrap()
                    .gap_2()
                    .child(
                        focus_button("ops-save-history")
                            .debug_selector(|| "ops-save-history".into())
                            .label(tr("Save"))
                            .main_action()
                            .disabled(self.busy || !self.storage.dirty)
                            .on_click(cx.listener(|view, _, window, cx| view.save_history_settings(window, cx))),
                    )
                    .child(
                        focus_button("ops-discard-history")
                            .debug_selector(|| "ops-discard-history".into())
                            .label(tr("Discard changes"))
                            .ghost()
                            .disabled(self.busy || !self.storage.dirty)
                            .on_click(cx.listener(|view, _, window, cx| view.discard_history_draft(window, cx))),
                    ),
            );
        let badge = self
            .storage
            .dirty
            .then(|| status_badge::render(tr("Not saved"), BadgeTone::Warning, cx).into_any_element());
        card(
            "History collection",
            "Every Dashboard on the same database shares these settings. Each sample belongs to its environment.",
            badge,
            body,
            cx,
        )
        .debug_selector(|| "ops-history-heading".into())
    }

    fn render_collection(&self, cx: &Context<Self>) -> Div {
        let palette = cx.palette();
        let Some(status) = &self.storage.status else {
            let text = if self.storage.loading {
                tr("Reading the status…")
            } else {
                tr("The status was not read. Select “Refresh status”.")
            };
            let body = div().p_4().text_sm().text_color(palette.auxiliary_text).child(text);
            return card(
                "Collection status",
                "What this Dashboard observed since it started.",
                None,
                body,
                cx,
            );
        };
        let (label, tone) = match status.collection_status {
            Some(CollectionStatus::Disabled) => ("Disabled", BadgeTone::Neutral),
            Some(CollectionStatus::Standby) => ("Standby — waiting for collection ownership", BadgeTone::Neutral),
            Some(CollectionStatus::Warming) => ("Warming up", BadgeTone::Accent),
            Some(CollectionStatus::Normal) => ("Collecting normally", BadgeTone::Success),
            Some(CollectionStatus::Stale) => ("Stale collection", BadgeTone::Warning),
            Some(CollectionStatus::Partial) => ("Partial collection", BadgeTone::Warning),
            None => ("Unknown — clock unavailable", BadgeTone::Neutral),
        };
        let facts = [
            (
                "Collector of this Dashboard",
                if status.collector_running {
                    tr("Running")
                } else {
                    tr("Stopped")
                }
                .to_owned(),
            ),
            (
                "Settings in use",
                history_collection_label(FoundationFlags {
                    history_enabled: status.collection.enabled,
                    history_interval_seconds: status.collection.interval_seconds,
                    ..self.config.foundations
                }),
            ),
            ("Latest stored sample", time_label(status.collection.latest_success())),
            ("Topic samples", collection_label(status.collection.topics)),
            ("Broker samples", collection_label(status.collection.brokers)),
            (
                "Read through",
                match status.scope {
                    ConnectionScope::NameServer => tr("NameServer Direct"),
                    ConnectionScope::Proxy => "Proxy",
                }
                .to_owned(),
            ),
            (
                "Environment",
                format!(
                    "{} · {}",
                    status.environment_id.as_str(),
                    tr_format!("revision %{revision}", revision = status.configuration_revision)
                ),
            ),
            (
                "Monitor rules",
                tr("Stored only. The Dashboard does not evaluate them and sends no notifications.").to_owned(),
            ),
        ];
        let body = div()
            .debug_selector(|| "ops-local-runtime-status".into())
            .p_4()
            .child(key_values(facts, cx));
        card(
            "Collection status",
            "What this Dashboard observed since it started.",
            Some(status_badge::render(tr(label), tone, cx).into_any_element()),
            body,
            cx,
        )
    }
}

fn render_files(files: [&LocalFileStatus; 2], cx: &App) -> Div {
    let titles = ["Settings, monitor rules and audit", "History"];
    let palette = cx.palette();
    let body = div()
        .w_full()
        .flex()
        .flex_wrap()
        .children(titles.into_iter().zip(files).enumerate().map(|(index, (title, file))| {
            div()
                .flex_1()
                .min_w(px(420.))
                .p_4()
                .when(index > 0, |part| part.border_l_1().border_color(palette.rule))
                .child(render_file(title, file, cx))
        }));
    card(
        "Files",
        "One Dashboard at a time writes to this directory. The time of a file is no proof of a successful write.",
        None,
        body,
        cx,
    )
}

fn render_file(title: &'static str, file: &LocalFileStatus, cx: &App) -> Div {
    let (read, tone) = match file.evidence.read {
        FileReadState::Unknown => ("Unknown / not validated", BadgeTone::Neutral),
        FileReadState::Readable => ("Read and validated", BadgeTone::Success),
        FileReadState::Missing => ("File is not present", BadgeTone::Neutral),
        FileReadState::MigrationRequired => ("Older schema, reload to migrate it", BadgeTone::Warning),
        FileReadState::Failed => ("Read or validation failed", BadgeTone::Danger),
    };
    let write = match file.evidence.last_write {
        FileWriteState::NotObserved => tr("Not observed in this process").to_owned(),
        FileWriteState::Succeeded => tr_format!(
            "Succeeded at %{time}",
            time = time_label(file.evidence.last_successful_write_epoch_ms)
        ),
        FileWriteState::Failed => tr_format!(
            "Failed. Last success: %{time}",
            time = time_label(file.evidence.last_successful_write_epoch_ms)
        ),
    };
    let not_available = || tr("Not available").to_owned();
    div()
        .w_full()
        .min_w_0()
        .flex()
        .flex_col()
        .gap_3()
        .child(section(tr(title), Some(status_badge::dot(tr(read), tone, cx)), cx))
        .child(fact(tr("File"), file.path.display().to_string(), cx))
        .child(fact(
            tr("Write lock"),
            if file.writer_owned {
                tr("Held by this Dashboard")
            } else {
                tr("Not held")
            },
            cx,
        ))
        .child(fact(
            tr("Last read"),
            time_label(file.evidence.read_checked_at_epoch_ms),
            cx,
        ))
        .child(fact(tr("Last write"), write, cx))
        .child(fact(
            tr("Schema and revision"),
            format!(
                "{} · {}",
                file.evidence
                    .schema_version
                    .map_or_else(not_available, |value| value.to_string()),
                file.evidence
                    .file_revision
                    .map_or_else(not_available, |value| value.to_string()),
            ),
            cx,
        ))
}

fn time_label(value: Option<u64>) -> String {
    value
        .and_then(|value| i64::try_from(value).ok())
        .and_then(chrono::DateTime::from_timestamp_millis)
        .map(|time| time.format("%Y-%m-%d %H:%M:%S UTC").to_string())
        .unwrap_or_else(|| tr("Not observed in this process").into())
}

fn collection_label(side: CollectionSideHealth) -> String {
    let state = match side.last_attempt {
        None => return tr("No attempt observed").to_owned(),
        Some(CollectionAttempt::OwnershipUnavailable) => tr("Waiting for collection ownership"),
        Some(CollectionAttempt::NoObservations) => tr("No observations returned"),
        Some(CollectionAttempt::NotRetained) => tr("No submitted observations retained"),
        Some(CollectionAttempt::SamplingFailed) => tr("Sampling failed"),
        Some(CollectionAttempt::PersistenceFailed) => tr("History persistence failed"),
        Some(CollectionAttempt::Persisted) => tr("Sample persisted"),
    };
    let time = time_label(side.last_attempt_epoch_ms);
    if side.failed_resources == 0 {
        return format!("{state} · {time}");
    }
    tr_format!(
        "%{state} · %{time} · %{count} resources unavailable or left out",
        state = state,
        time = time,
        count = side.failed_resources,
    )
}
