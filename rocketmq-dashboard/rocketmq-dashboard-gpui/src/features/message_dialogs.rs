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

//! The confirmation of one direct consumption and the meaning of its result.

use gpui::{
    AppContext as _, Context, Div, Entity, FocusHandle, IntoElement, ParentElement as _, Render, Styled as _, Window,
    div,
};
use gpui_component::input::{Input, InputState};
use rocketmq_dashboard_common::{
    ConnectionScope, MessageConsumeCode, MessageConsumeCommand, MessageConsumeReceipt, MessageIdentity,
};

use crate::{
    components::{
        figures::fact,
        form_dialog::{self, CommandForm, FormResult, single_line},
        states::{self, NoticeTone},
    },
    i18n::{Message, placeholder, tr},
    services::GlobalConnectionState,
    state::{UiError, UiErrorCode},
    theme::ActivePalette as _,
};

/// The environment and the NameServer that an operation uses.
fn connection_names(state: GlobalConnectionState) -> [(&'static str, Message); 2] {
    let environment = state.environments.and_then(|catalog| {
        catalog
            .profiles
            .into_iter()
            .find(|profile| profile.id == catalog.active_id)
            .map(|profile| profile.name)
    });
    [
        (
            "Environment",
            environment.map_or_else(|| Message::text("Local desktop"), Message::raw),
        ),
        (
            "NameServer",
            state
                .config
                .current_nameserver
                .map_or_else(|| Message::text("not configured"), Message::raw),
        ),
    ]
}

pub(super) fn connection_message(state: GlobalConnectionState, revision: u64) -> Message {
    let [(_, environment), (_, nameserver)] = connection_names(state);
    Message::with_messages(
        "Environment: %{environment} · NameServer: %{nameserver} · revision %{revision}",
        [
            ("environment", environment),
            ("nameserver", nameserver),
            ("revision", Message::raw(revision.to_string())),
        ],
    )
}

/// What is known after an attempt. Only `CR_SUCCESS` confirms that the client consumed the message.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ConsumeState {
    Running,
    Confirmed,
    /// The client got the message and answered with something else.
    NotConfirmed,
    /// The attempt can have reached the client.
    Unknown,
    /// Nothing was sent.
    Rejected,
}

/// The state of an attempt with the text for the operator. It has no content from the Consumer.
#[derive(Clone)]
pub(super) struct ConsumeOutcome {
    pub state: ConsumeState,
    message: Message,
}

impl ConsumeOutcome {
    pub fn running() -> Self {
        Self {
            state: ConsumeState::Running,
            message: "The consumption is running. It ends on its own, also when you leave.".into(),
        }
    }

    fn rejected(error: &UiError) -> Self {
        Self {
            state: ConsumeState::Rejected,
            message: error.summary().into(),
        }
    }

    pub fn new(result: &Result<MessageConsumeReceipt, UiError>) -> Self {
        let receipt = match result {
            Ok(receipt) => *receipt,
            // Only these failures can come after the request was sent.
            Err(error) if matches!(error.code(), UiErrorCode::Connection | UiErrorCode::Unknown) => {
                return Self {
                    state: ConsumeState::Unknown,
                    message: error.summary().into(),
                };
            }
            Err(error) => return Self::rejected(error),
        };
        let (state, summary) = match receipt.code {
            MessageConsumeCode::Success if receipt.is_success() => {
                (ConsumeState::Confirmed, "The client consumed the message.")
            }
            MessageConsumeCode::Success | MessageConsumeCode::Unknown => (
                ConsumeState::Unknown,
                "The answer is unclear. The client can have consumed the message; check it before you try again.",
            ),
            MessageConsumeCode::Later => (
                ConsumeState::NotConfirmed,
                "The client got the message and asked for a later delivery.",
            ),
            MessageConsumeCode::Rollback => (
                ConsumeState::NotConfirmed,
                "The client got the message and rolled it back.",
            ),
            MessageConsumeCode::Commit => (
                ConsumeState::NotConfirmed,
                "The client answered with a commit, which does not confirm the consumption.",
            ),
            MessageConsumeCode::ThrewException => (
                ConsumeState::NotConfirmed,
                "The listener of the client failed with an exception.",
            ),
            MessageConsumeCode::ReturnedNull => (
                ConsumeState::NotConfirmed,
                "The listener of the client returned no result.",
            ),
        };
        Self {
            state,
            message: Message::with_messages(
                "%{summary} Result: %{code}. %{remark}",
                [
                    ("summary", Message::text(summary)),
                    ("code", Message::raw(receipt.code.label())),
                    ("remark", Message::text(receipt.remark())),
                ],
            ),
        }
    }

    pub fn notice(&self, cx: &gpui::App) -> Div {
        let tone = match self.state {
            ConsumeState::Running | ConsumeState::Confirmed => NoticeTone::Info,
            ConsumeState::NotConfirmed | ConsumeState::Unknown => NoticeTone::Warning,
            ConsumeState::Rejected => NoticeTone::Danger,
        };
        states::notice(tone, self.message.to_string(), cx)
    }
}

pub(super) struct MessageConsumeForm {
    identity: MessageIdentity,
    scope: ConnectionScope,
    connection: [(&'static str, Message); 2],
    /// An earlier attempt with this message has no known result.
    unknown_before: bool,
    pub group: Entity<InputState>,
    pub client: Entity<InputState>,
    submitted: bool,
    outcome: Option<ConsumeOutcome>,
    focus: FocusHandle,
}

impl MessageConsumeForm {
    pub fn new(
        identity: MessageIdentity,
        state: GlobalConnectionState,
        unknown_before: bool,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Self {
        let mut input = |hint| {
            cx.new(|cx| {
                InputState::new(window, cx)
                    .validate(single_line)
                    .placeholder(placeholder(hint, window, cx))
            })
        };
        let (group, client) = (input("Consumer group (required)"), input("Client ID (optional)"));
        Self {
            identity,
            scope: state.config.scope,
            connection: connection_names(state),
            unknown_before,
            group,
            client,
            submitted: false,
            outcome: None,
            focus: cx.focus_handle(),
        }
    }

    #[cfg(test)]
    pub fn repeats_unknown_attempt(&self) -> bool {
        self.unknown_before
    }

    pub fn command(&self, cx: &gpui::App) -> Result<MessageConsumeCommand, UiError> {
        let client = self.client.read(cx).value().trim().to_string();
        let command = MessageConsumeCommand {
            identity: self.identity.clone(),
            scope: self.scope,
            consumer_group: self.group.read(cx).value().trim().to_string(),
            client_id: (!client.is_empty()).then_some(client),
        };
        command
            .validate()
            .map_err(|error| UiError::new(error.summary(), UiErrorCode::Validation, false))?;
        Ok(command)
    }

    /// Shows an error of the fields. The form can still be submitted.
    pub fn reject(&mut self, error: &UiError, cx: &mut Context<Self>) {
        self.outcome = Some(ConsumeOutcome::rejected(error));
        cx.notify();
    }

    /// Locks the form. It never sends its command again.
    pub fn submitted(&mut self, cx: &mut Context<Self>) {
        self.submitted = true;
        self.outcome = Some(ConsumeOutcome::running());
        cx.notify();
    }

    pub fn finish(&mut self, outcome: ConsumeOutcome, cx: &mut Context<Self>) {
        self.outcome = Some(outcome);
        cx.notify();
    }

    pub fn clear(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.group.update(cx, |input, cx| input.set_value("", window, cx));
        self.client.update(cx, |input, cx| input.set_value("", window, cx));
    }
}

impl CommandForm for MessageConsumeForm {
    fn title(&self) -> &'static str {
        "Confirm direct consume"
    }

    fn confirm_label(&self) -> &'static str {
        "Consume once"
    }

    fn is_destructive(&self) -> bool {
        false
    }

    fn is_submitted(&self) -> bool {
        self.submitted
    }

    /// The application owns a submitted command, so that it ends without this dialog.
    fn can_close(&self) -> bool {
        true
    }

    fn focus_handle(&self) -> &FocusHandle {
        &self.focus
    }
}

impl Render for MessageConsumeForm {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let palette = cx.palette();
        let field = |label: &'static str, input: &Entity<InputState>| {
            div()
                .flex()
                .flex_col()
                .gap_1()
                .child(div().text_sm().text_color(palette.secondary_text).child(tr(label)))
                .child(Input::new(input).disabled(self.submitted))
        };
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
            .child(fact(tr("Topic"), self.identity.topic.clone(), cx))
            .child(fact(tr("Message ID"), self.identity.message_id.clone(), cx));
        let warning = if self.unknown_before {
            "An earlier attempt with this message has no known result. The client can consume it twice."
        } else {
            "One client of the group gets this message again, even if the group has already consumed it."
        };
        let fields = div()
            .child(facts)
            .child(states::notice(NoticeTone::Warning, tr(warning), cx))
            .child(field("Consumer group", &self.group))
            .child(field("Client ID", &self.client))
            .child(
                div()
                    .w_full()
                    .whitespace_normal()
                    .text_xs()
                    .text_color(palette.auxiliary_text)
                    .child(tr(
                        "The Broker of the message selects an online client when no Client ID is given.",
                    )),
            );
        let result = self.outcome.as_ref().map_or(FormResult::None, |outcome| {
            FormResult::Notice(div().child(outcome.notice(cx)))
        });
        form_dialog::body("message-consume", &self.focus, Some(fields), result, window)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_confirmed_success_counts_and_every_other_result_keeps_its_own_state() {
        use MessageConsumeCode as Code;
        let answer = |code, reported_success| {
            ConsumeOutcome::new(&Ok(MessageConsumeReceipt {
                code,
                reported_success,
                remark_returned: true,
            }))
        };
        assert_eq!(answer(Code::Success, true).state, ConsumeState::Confirmed);
        assert_eq!(answer(Code::Success, false).state, ConsumeState::Unknown);
        assert_eq!(answer(Code::Unknown, true).state, ConsumeState::Unknown);
        for code in [
            Code::Later,
            Code::Rollback,
            Code::Commit,
            Code::ThrewException,
            Code::ReturnedNull,
        ] {
            let outcome = answer(code, true);
            assert_eq!(outcome.state, ConsumeState::NotConfirmed);
            assert!(outcome.message.to_string().contains(code.label()));
        }
        let failure = |code| ConsumeOutcome::new(&Err(UiError::new("Failed.", code, false))).state;
        assert_eq!(failure(UiErrorCode::Connection), ConsumeState::Unknown);
        assert_eq!(failure(UiErrorCode::Unknown), ConsumeState::Unknown);
        for code in [
            UiErrorCode::Validation,
            UiErrorCode::Authentication,
            UiErrorCode::Configuration,
            UiErrorCode::CapabilityUnavailable,
        ] {
            assert_eq!(failure(code), ConsumeState::Rejected);
        }
    }
}
