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

//! Explicit Consumer create/edit/delete drafts and exact Broker selection.

use crate::{
    components::{
        figures::{self, fact},
        focus_button::{FocusBorder as _, focus_button},
        form_dialog::{self, CommandForm, FormResult},
        states::{self, NoticeTone},
        target_picker::{self, TargetOption},
    },
    features::consumers::render_consumer_outcome,
    i18n::{Message, tr, tr_format},
    theme::ActivePalette as _,
};
use gpui::prelude::FluentBuilder as _;
use gpui::{
    App, AppContext as _, Context, Entity, EventEmitter, FocusHandle, InteractiveElement as _, IntoElement,
    ParentElement as _, Render, Styled as _, Window, div,
};
use gpui_component::{
    Disableable as _, Sizable as _,
    checkbox::Checkbox,
    input::{Input, InputState},
};
use rocketmq_dashboard_common::{
    ConsumerAclClassification, ConsumerConfigEntries, ConsumerConfigPatch, ConsumerConfigPatchCommand,
    ConsumerConfigSnapshot, ConsumerConnectionState, ConsumerCreateCommand, ConsumerDeleteCommand, ConsumerIdentity,
    ConsumerMutationReport, ConsumerObservation, ConsumerTargetIdentity,
};

#[derive(Clone)]
pub enum ConsumerDialogKind {
    Create {
        targets: Vec<ConsumerTargetIdentity>,
    },
    Edit(ConsumerConfigSnapshot),
    Delete {
        group: ConsumerIdentity,
        targets: Vec<ConsumerTargetIdentity>,
        /// The last observed connection state. The command checks it again before any write.
        connection: Option<ConsumerObservation<ConsumerConnectionState>>,
    },
}

pub enum PreparedConsumerCommand {
    Create(ConsumerCreateCommand),
    Edit(Box<ConsumerConfigPatchCommand>),
    Delete(ConsumerDeleteCommand),
}

#[derive(Clone, Copy)]
pub enum ConsumerNumberField {
    RetryMax,
    RetryQueues,
    Timeout,
    BrokerId,
    SlowBrokerId,
}
impl ConsumerNumberField {
    fn all() -> [Self; 5] {
        [
            Self::RetryMax,
            Self::RetryQueues,
            Self::Timeout,
            Self::BrokerId,
            Self::SlowBrokerId,
        ]
    }
    pub fn index(self) -> usize {
        match self {
            Self::RetryMax => 0,
            Self::RetryQueues => 1,
            Self::Timeout => 2,
            Self::BrokerId => 3,
            Self::SlowBrokerId => 4,
        }
    }
    fn label(self) -> &'static str {
        match self {
            Self::RetryMax => tr("Maximum retries (-1 or greater)"),
            Self::RetryQueues => tr("Retry queues (0 or greater)"),
            Self::Timeout => tr("Consume timeout (minutes)"),
            Self::BrokerId => tr("Broker ID"),
            Self::SlowBrokerId => tr("Slow consumer Broker ID"),
        }
    }
    pub fn selector(self) -> &'static str {
        match self {
            Self::RetryMax => "consumer-field-retry-max",
            Self::RetryQueues => "consumer-field-retry-queues",
            Self::Timeout => "consumer-field-timeout",
            Self::BrokerId => "consumer-field-broker-id",
            Self::SlowBrokerId => "consumer-field-slow-broker-id",
        }
    }
}

pub struct ConsumerDialogForm {
    pub kind: ConsumerDialogKind,
    group: Entity<InputState>,
    numbers: Vec<Entity<InputState>>,
    flags: [bool; 4],
    selected_targets: Vec<bool>,
    busy: bool,
    submitted: bool,
    status: Option<(NoticeTone, Message)>,
    outcome: Option<ConsumerMutationReport>,
    conflicted: bool,
    /// Takes the focus when a submission disables the focused control, so that Esc still closes the dialog.
    focus: FocusHandle,
}

/// The person wants the current version of a configuration that changed while it was edited.
pub struct ReloadConflictedDraft;

impl EventEmitter<ReloadConflictedDraft> for ConsumerDialogForm {}

fn number_values(entries: &ConsumerConfigEntries) -> [String; 5] {
    [
        entries.retry_max_times.to_string(),
        entries.retry_queue_nums.to_string(),
        entries.consume_timeout_minutes.to_string(),
        entries.broker_id.to_string(),
        entries.which_broker_when_consume_slowly.to_string(),
    ]
}

const fn flag_values(entries: &ConsumerConfigEntries) -> [bool; 4] {
    [
        entries.consume_enable,
        entries.consume_from_min_enable,
        entries.consume_broadcast_enable,
        entries.consume_message_orderly,
    ]
}

impl ConsumerDialogForm {
    pub fn new(
        kind: ConsumerDialogKind,
        group: Entity<InputState>,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Self {
        let entries = match &kind {
            ConsumerDialogKind::Edit(snapshot) => snapshot.entries,
            _ => ConsumerConfigEntries::default(),
        };
        let numbers = number_values(&entries)
            .into_iter()
            .map(|value| {
                let input = cx.new(|cx| {
                    InputState::new(window, cx)
                        .validate(form_dialog::single_line)
                        .default_value(value)
                });
                // The form shows the Broker value next to a changed number.
                cx.observe(&input, |_, _, cx| cx.notify()).detach();
                input
            })
            .collect();
        let target_count = match &kind {
            ConsumerDialogKind::Create { targets } | ConsumerDialogKind::Delete { targets, .. } => targets.len(),
            ConsumerDialogKind::Edit(_) => 0,
        };
        Self {
            focus: cx.focus_handle(),
            kind,
            group,
            numbers,
            flags: flag_values(&entries),
            selected_targets: vec![false; target_count],
            busy: false,
            submitted: false,
            status: None,
            outcome: None,
            conflicted: false,
        }
    }
    /// Whether the reviewed command was handed over. The same form never sends it again.
    pub fn is_submitted(&self) -> bool {
        self.busy || self.submitted
    }
    pub fn finish(
        &mut self,
        tone: NoticeTone,
        status: Message,
        outcome: Option<ConsumerMutationReport>,
        cx: &mut Context<Self>,
    ) {
        self.busy = false;
        self.status = Some((tone, status));
        self.outcome = outcome;
        cx.notify();
    }
    pub fn error(&mut self, status: impl Into<Message>, cx: &mut Context<Self>) {
        self.status = Some((NoticeTone::Danger, status.into()));
        cx.notify();
    }
    /// Offers to load the version that made the Broker refuse this edit.
    pub fn mark_conflicted(&mut self, cx: &mut Context<Self>) {
        self.conflicted = true;
        cx.notify();
    }
    pub fn begin_reload(&mut self, cx: &mut Context<Self>) {
        self.busy = true;
        self.conflicted = false;
        self.status = Some((NoticeTone::Info, "Loading the current configuration…".into()));
        cx.notify();
    }
    pub fn reload_failed(&mut self, status: impl Into<Message>, cx: &mut Context<Self>) {
        self.busy = false;
        self.conflicted = true;
        self.error(status, cx);
    }
    /// Moves the draft to another version. Changed fields keep the input of the person and all other
    /// fields take the value of the new version. The form can then be reviewed and sent again.
    pub fn rebase(&mut self, snapshot: ConsumerConfigSnapshot, window: &mut Window, cx: &mut Context<Self>) {
        let ConsumerDialogKind::Edit(base) = &mut self.kind else {
            return;
        };
        let (old, new) = (number_values(&base.entries), number_values(&snapshot.entries));
        for ((input, old), new) in self.numbers.iter().zip(old).zip(new) {
            if input.read(cx).value().trim() == old {
                input.update(cx, |input, cx| input.set_value(new, window, cx));
            }
        }
        let (old, new) = (flag_values(&base.entries), flag_values(&snapshot.entries));
        for ((flag, old), new) in self.flags.iter_mut().zip(old).zip(new) {
            if *flag == old {
                *flag = new;
            }
        }
        self.status = Some((
            NoticeTone::Info,
            Message::formatted(
                "Version %{version} is loaded and your changes are kept. Review them before you apply them.",
                [("version", crate::components::figures::version(snapshot.generation))],
            ),
        ));
        *base = snapshot;
        self.busy = false;
        self.submitted = false;
        self.conflicted = false;
        self.outcome = None;
        cx.notify();
    }
    pub fn begin(&mut self, cx: &mut Context<Self>) -> Result<PreparedConsumerCommand, &'static str> {
        if self.busy || self.submitted {
            return Err("This command has already been submitted. Close and reload before a new command.");
        }
        let command = self.prepare(cx)?;
        self.busy = true;
        self.submitted = true;
        self.status = Some((NoticeTone::Info, "Submitting the reviewed exact targets…".into()));
        cx.notify();
        Ok(command)
    }
    pub fn prepare(&self, cx: &gpui::App) -> Result<PreparedConsumerCommand, &'static str> {
        let selected = |targets: &[ConsumerTargetIdentity]| {
            targets
                .iter()
                .zip(&self.selected_targets)
                .filter(|(_, selected)| **selected)
                .map(|(target, _)| target.clone())
                .collect::<Vec<_>>()
        };
        let authorization = ConsumerAclClassification::Authorized;
        if let ConsumerDialogKind::Delete { group, targets, .. } = &self.kind {
            return ConsumerDeleteCommand {
                group: group.clone(),
                selected_targets: selected(targets),
                authoritative_targets: targets.clone(),
                authorization,
            }
            .validate()
            .map(PreparedConsumerCommand::Delete)
            .map_err(|_| "Select at least one Broker.");
        }
        let value = |field: ConsumerNumberField| self.numbers[field.index()].read(cx).value().trim().to_owned();
        let mut entries = match &self.kind {
            ConsumerDialogKind::Edit(snapshot) => snapshot.entries,
            _ => ConsumerConfigEntries::default(),
        };
        entries.retry_max_times = value(ConsumerNumberField::RetryMax)
            .parse()
            .map_err(|_| "Maximum retries must be an integer (-1 or greater).")?;
        entries.retry_queue_nums = value(ConsumerNumberField::RetryQueues)
            .parse()
            .map_err(|_| "Retry queues must be a non-negative integer.")?;
        entries.consume_timeout_minutes = value(ConsumerNumberField::Timeout)
            .parse()
            .map_err(|_| "Consume timeout must be a positive integer.")?;
        entries.broker_id = value(ConsumerNumberField::BrokerId)
            .parse()
            .map_err(|_| "Broker ID must be a non-negative integer.")?;
        entries.which_broker_when_consume_slowly = value(ConsumerNumberField::SlowBrokerId)
            .parse()
            .map_err(|_| "Slow consumer Broker ID must be a non-negative integer.")?;
        entries.consume_enable = self.flags[0];
        entries.consume_from_min_enable = self.flags[1];
        entries.consume_broadcast_enable = self.flags[2];
        entries.consume_message_orderly = self.flags[3];
        entries
            .validate()
            .map_err(|_| "Retry limits or consume timeout are outside the Broker's legal range.")?;
        match &self.kind {
            ConsumerDialogKind::Create { targets } => {
                let group = ConsumerIdentity::parse(self.group.read(cx).value().to_string())
                    .map_err(|_| "Enter a valid Consumer group.")?;
                ConsumerCreateCommand {
                    group,
                    targets: selected(targets),
                    entries,
                    authorization,
                }
                .validate()
                .map(PreparedConsumerCommand::Create)
                .map_err(|_| "Select at least one Broker target.")
            }
            ConsumerDialogKind::Edit(snapshot) => ConsumerConfigPatchCommand {
                snapshot: snapshot.clone(),
                patch: ConsumerConfigPatch::between(snapshot.entries, entries),
                authorization,
            }
            .validate()
            .map(|command| PreparedConsumerCommand::Edit(Box::new(command)))
            .map_err(|_| "Change at least one editable field before Apply."),
            ConsumerDialogKind::Delete { .. } => Err("The delete form has no editable configuration."),
        }
    }
    #[cfg(test)]
    pub(crate) fn number_input(&self, field: ConsumerNumberField) -> Entity<InputState> {
        self.numbers[field.index()].clone()
    }
}

const FLAGS: [&str; 4] = [
    "Consume enabled",
    "Consume from minimum",
    "Broadcast consume",
    "Orderly consume",
];

impl ConsumerDialogForm {
    /// The Broker value of a field that differs from it in the draft.
    fn broker_value(&self, value: String, cx: &App) -> gpui::Div {
        div()
            .text_xs()
            .text_color(cx.palette().auxiliary_text)
            .child(tr_format!("Broker value: %{value}", value = value))
    }

    fn render_targets(&self, targets: &[ConsumerTargetIdentity], cx: &mut Context<Self>) -> gpui::Div {
        let options = targets
            .iter()
            .zip(&self.selected_targets)
            .map(|(target, selected)| TargetOption {
                cluster: target.cluster_name().to_owned(),
                label: format!("{} · {}", target.broker_name(), target.broker_address()),
                selected: *selected,
            })
            .collect::<Vec<_>>();
        target_picker::render(
            "consumer",
            &options,
            self.is_submitted(),
            |form: &mut Self, targets, selected, _| {
                if !form.is_submitted() {
                    for index in targets {
                        form.selected_targets[*index] = selected;
                    }
                }
            },
            cx,
        )
    }

    fn render_entries(&self, cx: &mut Context<Self>) -> gpui::Div {
        let locked = self.is_submitted();
        let palette = cx.palette();
        let base = match &self.kind {
            ConsumerDialogKind::Edit(snapshot) => Some(snapshot.entries),
            ConsumerDialogKind::Create { .. } | ConsumerDialogKind::Delete { .. } => None,
        };
        let base_numbers = base.as_ref().map(number_values);
        let base_flags = base.as_ref().map(flag_values);
        let numbers = ConsumerNumberField::all().map(|field| {
            let input = &self.numbers[field.index()];
            let changed = base_numbers
                .as_ref()
                .map(|values| values[field.index()].clone())
                .filter(|value| input.read(cx).value().trim() != value);
            div()
                .min_w_0()
                .flex()
                .flex_col()
                .gap_1()
                .child(div().text_sm().text_color(palette.secondary_text).child(field.label()))
                .child(
                    div()
                        .debug_selector(move || field.selector().to_owned())
                        .child(Input::new(input).disabled(locked)),
                )
                .children(changed.map(|value| self.broker_value(value, cx)))
        });
        let flags = std::array::from_fn::<_, 4, _>(|index| {
            let changed = base_flags
                .map(|flags| flags[index])
                .filter(|value| *value != self.flags[index]);
            div()
                .min_w_0()
                .flex()
                .flex_col()
                .gap_1()
                .child(
                    Checkbox::new(("consumer-flag", index))
                        .focus_border()
                        .debug_selector(move || format!("consumer-flag-{index}"))
                        .label(tr(FLAGS[index]))
                        .checked(self.flags[index])
                        .disabled(locked)
                        .on_click(cx.listener(move |form, checked, _, cx| {
                            if !form.is_submitted() {
                                form.flags[index] = *checked;
                                cx.notify();
                            }
                        })),
                )
                .children(changed.map(|value| self.broker_value(tr(if value { "On" } else { "Off" }).to_owned(), cx)))
        });
        div()
            .w_full()
            .min_w_0()
            .flex()
            .flex_col()
            .gap_4()
            .child(figures::section(tr("Limits and routing"), None::<gpui::Div>, cx))
            .child(div().grid().grid_cols(2).gap_3().children(numbers))
            .child(figures::section(tr("Consumption"), None::<gpui::Div>, cx))
            .child(div().grid().grid_cols(2).gap_3().children(flags))
    }

    fn render_delete_facts(&self, cx: &App) -> Option<gpui::Div> {
        let ConsumerDialogKind::Delete { group, connection, .. } = &self.kind else {
            return None;
        };
        let (tone, text) = match connection {
            Some(ConsumerObservation::Complete(ConsumerConnectionState::Disconnected)) => (
                NoticeTone::Info,
                "No client was online. The connections are checked again before anything is deleted.",
            ),
            Some(observation) if observation.value() == Some(&ConsumerConnectionState::Connected) => (
                NoticeTone::Warning,
                "Clients of this group are online. The deletion is refused until every client is offline.",
            ),
            _ => (
                NoticeTone::Warning,
                "It is not known whether clients of this group are online. The deletion is refused unless a new check proves that all of them are offline.",
            ),
        };
        Some(
            div()
                .w_full()
                .min_w_0()
                .flex()
                .flex_col()
                .gap_3()
                .child(fact(tr("Consumer group"), group.as_str().to_owned(), cx))
                .child(states::notice(tone, tr(text), cx).debug_selector(|| "consumer-delete-connection".to_owned())),
        )
    }
}

impl CommandForm for ConsumerDialogForm {
    fn title(&self) -> &'static str {
        match self.kind {
            ConsumerDialogKind::Create { .. } => "Create Consumer group",
            ConsumerDialogKind::Edit(_) => "Edit Consumer configuration",
            ConsumerDialogKind::Delete { .. } => "Delete Consumer group",
        }
    }

    fn confirm_label(&self) -> &'static str {
        match self.kind {
            ConsumerDialogKind::Create { .. } => "Create",
            ConsumerDialogKind::Edit(_) => "Apply",
            ConsumerDialogKind::Delete { .. } => "Delete",
        }
    }

    fn is_destructive(&self) -> bool {
        matches!(self.kind, ConsumerDialogKind::Delete { .. })
    }

    fn is_submitted(&self) -> bool {
        self.is_submitted()
    }

    fn can_close(&self) -> bool {
        !self.busy
    }

    fn focus_handle(&self) -> &FocusHandle {
        &self.focus
    }
}

impl Render for ConsumerDialogForm {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let palette = cx.palette();
        let hint = |text: &'static str| {
            div()
                .w_full()
                .whitespace_normal()
                .text_xs()
                .text_color(palette.auxiliary_text)
                .child(tr(text))
        };
        let body = div();
        let body = match &self.kind {
            ConsumerDialogKind::Create { targets } => {
                let targets = targets.clone();
                body.child(
                    div()
                        .flex()
                        .flex_col()
                        .gap_1()
                        .child(
                            div()
                                .text_sm()
                                .text_color(palette.secondary_text)
                                .child(tr("Consumer group")),
                        )
                        .child(Input::new(&self.group).disabled(self.is_submitted())),
                )
                .child(self.render_targets(&targets, cx))
                .child(self.render_entries(cx))
            }
            ConsumerDialogKind::Edit(snapshot) => {
                let target = &snapshot.identity.target;
                let facts = div()
                    .w_full()
                    .min_w_0()
                    .flex()
                    .flex_col()
                    .gap_1()
                    .child(fact(
                        tr("Consumer group"),
                        snapshot.identity.group.as_str().to_owned(),
                        cx,
                    ))
                    .child(fact(
                        tr("Broker"),
                        format!(
                            "{} / {} / {}",
                            target.cluster_name(),
                            target.broker_name(),
                            target.broker_address()
                        ),
                        cx,
                    ))
                    .child(fact(
                        tr("Version"),
                        crate::components::figures::version(snapshot.generation),
                        cx,
                    ));
                body.child(facts).child(self.render_entries(cx)).child(hint(
                    "Notifications, system flag, retry policy, subscriptions and attributes retain the Broker's existing values during edits.",
                ))
            }
            ConsumerDialogKind::Delete { targets, .. } => {
                let targets = targets.clone();
                body.children(self.render_delete_facts(cx))
                    .child(self.render_targets(&targets, cx))
                    .child(hint(
                        "The retry and dead-letter Topics of the group are removed only when it is deleted from every Broker.",
                    ))
            }
        };
        let result = self.status.as_ref().map(|(tone, status)| {
            div()
                .child(
                    states::notice(*tone, status.to_string(), cx).when(self.conflicted, |notice| {
                        notice.child(
                            focus_button("consumer-reload-draft")
                                .debug_selector(|| "consumer-reload-draft".to_owned())
                                .label(tr("Load the current version and keep my changes"))
                                .small()
                                .outline()
                                .on_click(cx.listener(|form, _, window, cx| {
                                    window.focus(&form.focus);
                                    cx.emit(ReloadConflictedDraft);
                                })),
                        )
                    }),
                )
                .children(self.outcome.as_ref().map(|outcome| {
                    render_consumer_outcome(
                        outcome,
                        div().p_3(),
                        |index, _| format!("consumer-dialog-target-{index}"),
                        cx,
                    )
                }))
        });
        let result = match result {
            None => FormResult::None,
            Some(result) if self.conflicted || self.outcome.is_some() => FormResult::Report(result),
            Some(result) => FormResult::Notice(result),
        };
        form_dialog::body("consumer-dialog", &self.focus, Some(body), result, window)
    }
}
