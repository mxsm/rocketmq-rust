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

//! The confirmation of one recovery. Its messages are fixed when it opens.

use gpui::{
    App, Context, Div, FocusHandle, InteractiveElement as _, IntoElement, ParentElement as _, Render, Styled as _,
    Window, div,
};
use rocketmq_dashboard_common::{DlqBatchResult, DlqEntryState, DlqResendTarget};

use crate::{
    components::{
        figures::fact,
        form_dialog::{self, CommandForm, FormResult},
        grid::{self, GridRow, flexible, text},
        states::{self, NoticeTone},
        status_badge::BadgeTone,
    },
    i18n::{Message, tr, tr_format},
    services::GlobalConnectionState,
};

use super::message_dialogs::connection_names;

const STATES: [DlqEntryState; 5] = [
    DlqEntryState::Succeeded,
    DlqEntryState::BusinessFailure,
    DlqEntryState::CallFailed,
    DlqEntryState::Unknown,
    DlqEntryState::Unattempted,
];

pub(super) fn state_tone(state: DlqEntryState) -> BadgeTone {
    match state {
        DlqEntryState::Succeeded => BadgeTone::Success,
        DlqEntryState::BusinessFailure | DlqEntryState::CallFailed => BadgeTone::Danger,
        DlqEntryState::Unknown => BadgeTone::Warning,
        DlqEntryState::Unattempted => BadgeTone::Neutral,
    }
}

/// Counts the entries of each state that occurs.
pub(super) fn summary(result: &DlqBatchResult) -> String {
    STATES
        .iter()
        .filter_map(|state| {
            let count = result
                .entries
                .iter()
                .filter(|entry| entry.attempt.state == *state)
                .count();
            (count > 0).then(|| tr_format!("%{state}: %{count}", state = tr(state.label()), count = count))
        })
        .collect::<Vec<_>>()
        .join(" · ")
}

pub(super) fn result_tone(result: &DlqBatchResult) -> NoticeTone {
    NoticeTone::for_command(
        result
            .entries
            .iter()
            .any(|entry| entry.attempt.state != DlqEntryState::Succeeded),
    )
}

enum Progress {
    Review,
    Running,
    Finished(DlqBatchResult),
    Rejected(Message),
}

pub(super) struct DlqConfirmation {
    targets: Vec<DlqResendTarget>,
    connection: [(&'static str, Message); 2],
    retry_failed: bool,
    /// Messages whose earlier attempt has no known result.
    unknown_before: usize,
    progress: Progress,
    focus: FocusHandle,
}

impl DlqConfirmation {
    pub fn new(
        targets: Vec<DlqResendTarget>,
        state: GlobalConnectionState,
        retry_failed: bool,
        unknown_before: usize,
        cx: &mut Context<Self>,
    ) -> Self {
        Self {
            targets,
            connection: connection_names(state),
            retry_failed,
            unknown_before,
            progress: Progress::Review,
            focus: cx.focus_handle(),
        }
    }

    pub fn targets(&self) -> &[DlqResendTarget] {
        &self.targets
    }

    /// Locks the confirmation. It never sends its messages again.
    pub fn submitted(&mut self, cx: &mut Context<Self>) {
        self.progress = Progress::Running;
        cx.notify();
    }

    pub fn finish(&mut self, result: Result<DlqBatchResult, Message>, cx: &mut Context<Self>) {
        self.progress = match result {
            Ok(result) => Progress::Finished(result),
            Err(message) => Progress::Rejected(message),
        };
        cx.notify();
    }

    fn render_result(&self, cx: &App) -> FormResult {
        let (tone, text) = match &self.progress {
            Progress::Review => return FormResult::None,
            Progress::Running => (
                NoticeTone::Info,
                tr("The messages are recovered one after another. This continues when you close the dialog.")
                    .to_owned(),
            ),
            Progress::Finished(result) => (result_tone(result), summary(result)),
            Progress::Rejected(message) => (NoticeTone::Danger, message.to_string()),
        };
        FormResult::Notice(div().child(states::notice(tone, text, cx)))
    }

    fn render_warnings(&self, cx: &App) -> Vec<Div> {
        let mut warnings = vec![states::notice(
            NoticeTone::Warning,
            tr("One client of the group gets each original message again. A message is sent once."),
            cx,
        )];
        if self.unknown_before > 0 {
            warnings.push(
                states::notice(
                    NoticeTone::Warning,
                    tr_format!(
                        "%{count} of these messages have an earlier attempt without a known result. The group can consume them twice.",
                        count = self.unknown_before
                    ),
                    cx,
                )
                .debug_selector(|| "dlq-confirm-unknown".to_owned()),
            );
        }
        warnings
    }
}

impl CommandForm for DlqConfirmation {
    fn title(&self) -> &'static str {
        if self.retry_failed {
            "Retry failed dead-letter messages"
        } else {
            "Recover dead-letter messages"
        }
    }

    fn confirm_label(&self) -> &'static str {
        "Recover once"
    }

    fn is_destructive(&self) -> bool {
        false
    }

    fn is_submitted(&self) -> bool {
        !matches!(self.progress, Progress::Review)
    }

    /// The application owns a submitted batch, so that it ends without this dialog.
    fn can_close(&self) -> bool {
        true
    }

    fn focus_handle(&self) -> &FocusHandle {
        &self.focus
    }
}

impl Render for DlqConfirmation {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let group = self
            .targets
            .first()
            .map(|target| target.consumer_group().to_owned())
            .unwrap_or_default();
        let facts = div()
            .w_full()
            .min_w_0()
            .flex()
            .flex_col()
            .gap_2()
            .children(
                self.connection
                    .iter()
                    .map(|(label, value)| fact(tr(label), value.to_string(), cx)),
            )
            .child(fact(tr("Consumer group"), group, cx))
            .child(fact(tr("Messages"), self.targets.len().to_string(), cx));
        let rows = self.targets.iter().map(|target| GridRow {
            cells: vec![
                target.original().message_id.clone().into(),
                target.original().topic.clone().into(),
            ],
            note: Some(tr_format!("Dead-letter message %{id}", id = target.source().message_id).into()),
        });
        let list = grid::render(
            "dlq-confirm-targets",
            &[flexible("Original Message ID"), text("Original Topic", 170.)],
            rows,
            None,
            cx,
        );
        let fields = div().child(facts).children(self.render_warnings(cx)).child(list);
        form_dialog::body("dlq-confirm", &self.focus, Some(fields), self.render_result(cx), window)
    }
}
