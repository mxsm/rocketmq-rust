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

//! Native file evidence and explicit, revision-bound History settings drafts.

#[path = "ops_storage_render.rs"]
mod render;

use rocketmq_dashboard_common::HistoryRetention;

use super::*;
use crate::{
    services::local_storage::{HistorySettings, LocalRuntimeStatus},
    state::UiErrorCode,
};

pub(super) struct OpsStorage {
    pub revision: u64,
    pub enabled: bool,
    original: HistorySettings,
    pub inputs: [Entity<InputState>; 4],
    pub dirty: bool,
    pub validation: Option<UiError>,
    pub status: Option<LocalRuntimeStatus>,
    pub status_error: Option<UiError>,
    pub loading: bool,
    request_revision: Option<u64>,
    pub task: Option<Task<()>>,
    _subscriptions: Vec<Subscription>,
}

impl OpsStorage {
    pub fn new(config: &DesktopConfig, window: &mut Window, cx: &mut Context<OpsView>) -> Self {
        let settings = HistorySettings::from(config.foundations);
        let values = [
            settings.interval_seconds.to_string(),
            settings.retention.max_points_per_series.to_string(),
            settings.retention.max_series.to_string(),
            settings.retention.max_total_points.to_string(),
        ];
        let inputs =
            values.map(|value| cx.new(|cx| InputState::new(window, cx).validate(single_line).default_value(value)));
        let subscriptions = inputs
            .iter()
            .map(|input| {
                cx.subscribe_in(input, window, |view: &mut OpsView, _, event, window, cx| match event {
                    InputEvent::Change => view.history_changed(cx),
                    InputEvent::PressEnter { .. } => view.save_history_settings(window, cx),
                    _ => {}
                })
            })
            .collect();
        Self {
            revision: config.revision,
            enabled: settings.enabled,
            original: settings,
            inputs,
            dirty: false,
            validation: None,
            status: None,
            status_error: None,
            loading: false,
            request_revision: None,
            task: None,
            _subscriptions: subscriptions,
        }
    }

    pub fn reset(&mut self, config: &DesktopConfig, window: &mut Window, cx: &mut Context<OpsView>) {
        let settings = HistorySettings::from(config.foundations);
        let values = [
            settings.interval_seconds.to_string(),
            settings.retention.max_points_per_series.to_string(),
            settings.retention.max_series.to_string(),
            settings.retention.max_total_points.to_string(),
        ];
        for (input, value) in self.inputs.iter().zip(values) {
            input.update(cx, |input, cx| input.set_value(value, window, cx));
        }
        self.revision = config.revision;
        self.enabled = settings.enabled;
        self.original = settings;
        self.dirty = false;
        self.validation = None;
    }

    fn read(&self, cx: &App) -> Result<HistorySettings, UiError> {
        let invalid = || {
            UiError::new(
                "Enter whole nonnegative numbers for interval and retention limits.",
                UiErrorCode::Validation,
                false,
            )
        };
        HistorySettings {
            enabled: self.enabled,
            interval_seconds: self.inputs[0].read(cx).value().trim().parse().map_err(|_| invalid())?,
            retention: HistoryRetention {
                max_points_per_series: self.inputs[1].read(cx).value().trim().parse().map_err(|_| invalid())?,
                max_series: self.inputs[2].read(cx).value().trim().parse().map_err(|_| invalid())?,
                max_total_points: self.inputs[3].read(cx).value().trim().parse().map_err(|_| invalid())?,
            },
        }
        .validate()
    }
}

impl OpsView {
    pub fn refresh_visible_storage(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if self.section == OpsSection::Storage
            && (!self.storage.loading
                || self.storage.request_revision != Some(self.services.connection_state().config.revision))
        {
            self.refresh_storage(window, cx);
        }
    }

    pub(super) fn refresh_storage(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.storage.task = None;
        self.storage.loading = true;
        self.storage.status_error = None;
        let services = self.services.clone();
        let connection = services.connection_state();
        let revision = connection.config.revision;
        self.storage.request_revision = Some(revision);
        let environment = connection.environments.map(|catalog| catalog.active_id);
        self.storage.task = Some(cx.spawn_in(window, async move |this, cx| {
            let result = services.local_runtime_status().await;
            let _ = this.update_in(cx, |view, _, cx| {
                view.storage.loading = false;
                let current = services.connection_state();
                if current.config.revision != revision
                    || current.environments.map(|catalog| catalog.active_id) != environment
                {
                    view.storage.status = None;
                    view.storage.status_error = Some(UiError::new(
                        "Configuration changed while storage status was read. Refresh status.",
                        UiErrorCode::Configuration,
                        true,
                    ));
                    cx.notify();
                    return;
                }
                match result {
                    Ok(status) => {
                        view.native_storage
                            .update(cx, |view, cx| view.sync_snapshot(status.native_storage.clone(), cx));
                        view.storage.status = Some(status);
                        view.storage.status_error = None;
                    }
                    Err(error) => {
                        view.native_storage
                            .update(cx, |view, cx| view.status_failed(error.clone(), cx));
                        view.storage.status = None;
                        view.storage.status_error = Some(error);
                    }
                }
                cx.notify();
            });
        }));
        cx.notify();
    }

    /// Compares the draft with the settings that it started from.
    fn history_changed(&mut self, cx: &mut Context<Self>) {
        self.storage.dirty = self.storage.read(cx) != Ok(self.storage.original);
        self.storage.validation = None;
        cx.notify();
    }

    /// Keeps the draft and bases it on the settings that are saved now.
    fn rebase_history_draft(&mut self, cx: &mut Context<Self>) {
        self.storage.revision = self.config.revision;
        self.storage.original = HistorySettings::from(self.config.foundations);
        self.history_changed(cx);
    }

    fn discard_history_draft(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.storage.reset(&self.config, window, cx);
        self.error = None;
        cx.notify();
    }

    fn save_history_settings(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if self.busy || !self.storage.dirty {
            return;
        }
        match self.storage.read(cx) {
            Ok(settings) => self.run_mutation(
                ConfigMutation::SaveHistorySettings {
                    expected_revision: self.storage.revision,
                    settings,
                },
                false,
                window,
                cx,
            ),
            Err(error) => {
                self.storage.validation = Some(error);
                cx.notify();
            }
        }
    }

    fn open_config_directory(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if self.busy {
            return;
        }
        self.busy = true;
        let services = self.services.clone();
        self.task = Some(cx.spawn_in(window, async move |this, cx| {
            let result = services.open_config_location().await;
            let _ = this.update_in(cx, |view, _, cx| {
                view.busy = false;
                view.error = result.err();
                cx.notify();
            });
        }));
        cx.notify();
    }
}

#[cfg(test)]
#[path = "ops_storage_tests.rs"]
mod tests;
