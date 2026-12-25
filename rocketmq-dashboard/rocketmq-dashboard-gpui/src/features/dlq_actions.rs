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

use super::*;
use crate::{
    components::{form_dialog::form_dialog, states::NoticeTone},
    features::dlq_dialogs::{result_tone, summary},
    i18n::Message,
};

impl DlqView {
    pub(super) fn select_all(&mut self, cx: &mut Context<Self>) {
        self.store.select_all();
        self.sync_table(cx);
        cx.notify();
    }
    pub(super) fn clear_selection(&mut self, cx: &mut Context<Self>) {
        self.store.selected.clear();
        self.sync_table(cx);
        cx.notify();
    }
    pub(super) fn review_recovery(&mut self, retry_failed: bool, window: &mut Window, cx: &mut Context<Self>) {
        if self.batch_task.is_some() || self.confirmation.is_some() || !matches!(self.store.rows, Loadable::Ready(_)) {
            return;
        }
        let targets = if retry_failed {
            self.store
                .results
                .as_ref()
                .map_or_else(Vec::new, |result| result.retryable_targets())
        } else {
            self.store.targets()
        };
        if targets.is_empty() {
            return;
        }
        let state = self.services.connection_state();
        let unknown_before = self.store.unknown_before(&targets);
        let confirmation = cx.new(|cx| DlqConfirmation::new(targets, state, retry_failed, unknown_before, cx));
        self.confirmation = Some(confirmation.clone());
        let owner = cx.entity().downgrade();
        window.open_dialog(cx, move |dialog: Dialog, window, cx| {
            let submit = owner.clone();
            let close = owner.clone();
            form_dialog(
                "dlq-confirm",
                dialog,
                &confirmation,
                move |_, window, cx| {
                    let _ = submit.update(cx, |view, cx| view.submit_recovery(window, cx));
                },
                move |_, _, cx| {
                    let _ = close.update(cx, |view, cx| {
                        view.confirmation = None;
                        cx.notify();
                    });
                },
                window,
                cx,
            )
        });
        cx.notify();
    }
    fn submit_recovery(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if self.batch_task.is_some() {
            return;
        }
        let Some(confirmation) = self.confirmation.clone() else {
            return;
        };
        if confirmation.read(cx).is_submitted() {
            return;
        }
        let targets = confirmation.read(cx).targets().to_vec();
        confirmation.update(cx, |form, cx| form.submitted(cx));
        let scope = MessageRequestScope {
            revision: self.revision,
            epoch: self.store.epoch(),
        };
        let services = self.services.clone();
        self.store.selected.clear();
        self.status = Some((
            NoticeTone::Info,
            Message::formatted(
                "Recovering %{count} messages one after another…",
                [("count", targets.len().to_string())],
            ),
        ));
        self.batch_task = Some(cx.spawn_in(window, async move |this, cx| {
            let result = services.recover_dlq(scope, targets).await;
            let _ = this.update_in(cx, |view, _, cx| {
                view.batch_task = None;
                view.finish_recovery(scope, result, &confirmation, cx);
                view.sync_table(cx);
                cx.notify();
            });
        }));
        self.sync_table(cx);
        cx.notify();
    }
    fn finish_recovery(
        &mut self,
        scope: MessageRequestScope,
        result: Result<DlqBatchResult, UiError>,
        confirmation: &Entity<DlqConfirmation>,
        cx: &mut Context<Self>,
    ) {
        if self.revision != scope.revision {
            return;
        }
        let same_page = self.store.epoch() == scope.epoch;
        match &result {
            Ok(result) => {
                self.store.note_unknown(result);
                self.status = (!same_page).then(|| {
                    (
                        result_tone(result),
                        Message::formatted(
                            "The recovery of an earlier page ended. %{summary}",
                            [("summary", summary(result))],
                        ),
                    )
                });
            }
            Err(error) => self.status = Some((NoticeTone::Danger, error.summary().into())),
        }
        confirmation.update(cx, |form, cx| {
            form.finish(
                match &result {
                    Ok(result) => Ok(result.clone()),
                    Err(error) => Err(error.summary().into()),
                },
                cx,
            );
        });
        // The results lock the rows of their own page only.
        if let Ok(result) = result
            && same_page
        {
            self.store.merge_results(result);
            self.outcomes_shown = true;
        }
    }
    pub(super) fn export_page(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if self.export_task.is_some() || !matches!(self.store.rows, Loadable::Ready(_)) {
            return;
        }
        let Some(query) = self.store.applied.clone() else {
            return;
        };
        let expected = self.store.rows.value().map_or_else(Vec::new, |page| {
            page.rows
                .iter()
                .map(|row| row.metadata.identity.clone())
                .collect::<Vec<_>>()
        });
        let directory = dirs::download_dir().or_else(dirs::home_dir).unwrap_or_default();
        let chooser = cx.prompt_for_new_path(&directory, Some(&format!("dlq-page-{}.csv", query.page)));
        self.export_epoch = self.export_epoch.saturating_add(1);
        let epoch = self.export_epoch;
        let scope = MessageRequestScope {
            revision: self.revision,
            epoch: self.store.epoch(),
        };
        let services = self.services.clone();
        self.status = Some((
            NoticeTone::Info,
            "Choose where to save this page. Nothing is written if you cancel.".into(),
        ));
        self.export_task = Some(cx.spawn_in(window, async move |this, cx| {
            let destination = chooser.await;
            let current = this
                .update_in(cx, |view, _, _| {
                    view.revision == scope.revision
                        && view.store.epoch() == scope.epoch
                        && view.export_epoch == epoch
                        && view.store.applied.as_ref() == Some(&query)
                })
                .unwrap_or(false);
            if !current {
                return;
            }
            let result = match destination {
                Ok(Ok(Some(path))) => services.export_dlq_page(scope, query, expected, path).await.map(Some),
                Ok(Ok(None)) => Ok(None),
                _ => Err(UiError::new(
                    "Unable to open the native Save File chooser.",
                    UiErrorCode::Configuration,
                    true,
                )),
            };
            let _ = this.update_in(cx, |view, _, cx| {
                if view.revision != scope.revision || view.store.epoch() != scope.epoch || view.export_epoch != epoch {
                    return;
                }
                view.export_task = None;
                view.status = Some(match result {
                    Ok(Some(bytes)) => (
                        NoticeTone::Info,
                        Message::formatted(
                            "The page was saved as CSV (%{bytes} bytes).",
                            [("bytes", grouped(bytes as u64))],
                        ),
                    ),
                    Ok(None) => (
                        NoticeTone::Info,
                        "The export was cancelled. No file was written.".into(),
                    ),
                    Err(error) => (NoticeTone::Danger, error.summary().into()),
                });
                cx.notify();
            });
        }));
        cx.notify();
    }
}
