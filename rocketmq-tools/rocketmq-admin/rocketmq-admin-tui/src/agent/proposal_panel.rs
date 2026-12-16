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

//! Operator-only review. A draft has no defaults, and opening an editor invalidates
//! the reviewed snapshot before any new input can be saved.

use crossterm::event::{KeyCode, KeyEvent, KeyEventKind, KeyModifiers};
use rocketmq_tui_protocol::TopicProposalParams;

use crate::text_input::{self, TextEdit};
use crate::ui::ViewCache;

pub(crate) enum ProposalAction {
    None,
    Close,
    Next,
    Reject,
    Invalidate,
    Preflight(TopicProposalParams),
    Commit,
}

/// The execution and step that actually reached the screen. A queued key must
/// not act on a replacement proposal or a review still waiting to be drawn.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct DrawnProposal {
    id: u64,
    revision: u64,
    top: usize,
    visible: usize,
    last: usize,
}

pub(crate) enum Scroll {
    Row(usize),
    Selected,
    Changes,
}

pub(crate) enum Step {
    Draft,
    Editing(Entry),
    Checking,
    Ready {
        rows: Vec<String>,
        confirmation: Option<Entry>,
    },
    Submitted,
}

pub(crate) struct ProposalPanel {
    pub(crate) id: u64,
    pub(crate) alias: String,
    pub(crate) context: String,
    pub(crate) reason: String,
    pub(crate) params: TopicProposalParams,
    pub(crate) step: Step,
    pub(crate) scroll: Scroll,
    pub(crate) error: Option<String>,
    selected: usize,
    revision: u64,
}

impl ProposalPanel {
    pub(crate) fn new(id: u64, alias: &str, context: &str, reason: &str, params: TopicProposalParams) -> Self {
        Self {
            id,
            alias: alias.to_owned(),
            context: context.to_owned(),
            reason: reason.to_owned(),
            params,
            step: Step::Draft,
            scroll: Scroll::Row(0),
            error: None,
            selected: 0,
            revision: 0,
        }
    }

    pub(crate) fn drawn(&self, top: usize, visible: usize, total: usize) -> DrawnProposal {
        DrawnProposal {
            id: self.id,
            revision: self.revision,
            top,
            visible,
            last: total.saturating_sub(visible),
        }
    }

    pub(crate) fn ready(&mut self, rows: Vec<String>) {
        if !matches!(self.step, Step::Checking) {
            return;
        }
        if rows.is_empty() {
            self.fail("No targets to review");
            return;
        }
        self.scroll = Scroll::Changes;
        self.transition(Step::Ready {
            rows,
            confirmation: None,
        });
    }

    pub(crate) fn fail(&mut self, error: impl Into<String>) {
        self.transition(Step::Draft);
        self.error = Some(error.into());
        self.scroll = Scroll::Row(0);
    }

    pub(crate) fn selected(&self) -> Field {
        FIELDS[self.selected]
    }

    fn transition(&mut self, step: Step) {
        self.step = step;
        self.error = None;
        self.revision = self.revision.wrapping_add(1);
    }

    pub(crate) fn key(&mut self, key: KeyEvent, view: &ViewCache) -> ProposalAction {
        if key.kind != KeyEventKind::Press || matches!(self.step, Step::Submitted) {
            return ProposalAction::None;
        }
        let plain = key.modifiers.is_empty();
        if key.code == KeyCode::Esc && plain {
            match &mut self.step {
                Step::Editing(_) => self.transition(Step::Draft),
                Step::Ready { confirmation, .. } if confirmation.is_some() => {
                    *confirmation = None;
                    self.revision = self.revision.wrapping_add(1);
                    self.error = None;
                }
                _ => return ProposalAction::Close,
            }
            return ProposalAction::None;
        }
        let Some(drawn) = view
            .drawn_proposal
            .filter(|d| d.id == self.id && d.revision == self.revision)
        else {
            return ProposalAction::None;
        };

        let selected = self.selected();
        match &mut self.step {
            Step::Editing(input) => {
                if plain && key.code == KeyCode::Enter {
                    if let Some(params) = selected.edited(&self.params, &input.text) {
                        self.params = params;
                        self.transition(Step::Draft);
                    } else {
                        self.error = Some(format!("Invalid {}", selected.name()));
                    }
                } else if input.edit(key) {
                    self.error = None;
                }
                return ProposalAction::None;
            }
            Step::Ready {
                confirmation: Some(input),
                ..
            } => {
                if plain && key.code == KeyCode::Enter {
                    if !input.text.is_empty() && self.params.topic.as_ref() == Some(&input.text) {
                        self.transition(Step::Submitted);
                        return ProposalAction::Commit;
                    }
                    self.error = Some("Type the exact topic name".into());
                } else if input.edit(key) {
                    self.error = None;
                } else if plain {
                    self.scroll_with(key.code, drawn);
                }
                return ProposalAction::None;
            }
            _ => {}
        }

        let reverse = key.code == KeyCode::BackTab && key.modifiers == KeyModifiers::SHIFT;
        if !plain && !reverse {
            return ProposalAction::None;
        }
        let checking = matches!(self.step, Step::Checking);
        match key.code {
            KeyCode::F(9) => return ProposalAction::Reject,
            KeyCode::F(6) => return ProposalAction::Next,
            KeyCode::Tab | KeyCode::BackTab if !checking => {
                let delta = if key.code == KeyCode::Tab { 1 } else { FIELDS.len() - 1 };
                self.selected = (self.selected + delta) % FIELDS.len();
                self.scroll = Scroll::Selected;
            }
            KeyCode::Enter if !checking => {
                let discard = matches!(self.step, Step::Ready { .. });
                self.transition(Step::Editing(Entry::new(
                    selected.value(&self.params).unwrap_or_default(),
                )));
                self.scroll = Scroll::Selected;
                if discard {
                    return ProposalAction::Invalidate;
                }
            }
            KeyCode::F(5) if matches!(self.step, Step::Draft) => {
                if self.params.validate().is_err() {
                    self.error = Some("Check the topic parameters".into());
                } else if let Some(field) = self.params.user_fields().first() {
                    self.error = Some(format!("Complete {field} before preflight"));
                } else {
                    self.transition(Step::Checking);
                    return ProposalAction::Preflight(self.params.clone());
                }
            }
            KeyCode::F(7) => {
                if let Step::Ready { confirmation, .. } = &mut self.step {
                    *confirmation = Some(Entry::new(String::new()));
                    self.revision = self.revision.wrapping_add(1);
                    self.scroll = Scroll::Selected;
                    self.selected = 0;
                }
            }
            _ => self.scroll_with(key.code, drawn),
        }
        ProposalAction::None
    }

    fn scroll_with(&mut self, code: KeyCode, drawn: DrawnProposal) {
        let page = drawn.visible.saturating_sub(1).max(1);
        let top = match code {
            KeyCode::Up => drawn.top.saturating_sub(1),
            KeyCode::Down => drawn.top.saturating_add(1),
            KeyCode::PageUp => drawn.top.saturating_sub(page),
            KeyCode::PageDown => drawn.top.saturating_add(page),
            KeyCode::Home => 0,
            KeyCode::End => drawn.last,
            _ => return,
        };
        self.scroll = Scroll::Row(top.min(drawn.last));
    }
}

pub(crate) struct Entry {
    pub(crate) text: String,
    pub(crate) cursor: usize,
}

impl Entry {
    fn new(text: String) -> Self {
        Self {
            cursor: text.chars().count(),
            text,
        }
    }

    fn edit(&mut self, key: KeyEvent) -> bool {
        let edit = match key.code {
            KeyCode::Char('u') if key.modifiers == KeyModifiers::CONTROL => {
                self.cursor = self.text.chars().count();
                TextEdit::ClearBefore
            }
            KeyCode::Char(c)
                if (key.modifiers - KeyModifiers::SHIFT).is_empty() && !c.is_control() && self.text.len() < 256 =>
            {
                TextEdit::Insert(c)
            }
            KeyCode::Left => TextEdit::Left,
            KeyCode::Right => TextEdit::Right,
            KeyCode::Home => TextEdit::Home,
            KeyCode::End => TextEdit::End,
            KeyCode::Backspace => TextEdit::Backspace,
            KeyCode::Delete => TextEdit::Delete,
            _ => return false,
        };
        text_input::apply(&mut self.text, &mut self.cursor, edit)
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Field {
    Topic,
    TargetType,
    Target,
    Read,
    Write,
    Permission,
    Order,
    MessageType,
}

pub(crate) const FIELDS: [Field; 8] = [
    Field::Topic,
    Field::TargetType,
    Field::Target,
    Field::Read,
    Field::Write,
    Field::Permission,
    Field::Order,
    Field::MessageType,
];

impl Field {
    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Topic => "topic",
            Self::TargetType => "target_type",
            Self::Target => "target",
            Self::Read => "read_queue_nums",
            Self::Write => "write_queue_nums",
            Self::Permission => "perm",
            Self::Order => "order",
            Self::MessageType => "message_type",
        }
    }

    pub(crate) fn hint(self) -> &'static str {
        match self {
            Self::Topic => "Topic name",
            Self::TargetType => "broker / cluster",
            Self::Target => "Broker or cluster name",
            Self::Read | Self::Write => "1–128",
            Self::Permission => "2–7",
            Self::Order => "true / false",
            Self::MessageType => "normal fifo delay transaction unspecified",
        }
    }

    pub(crate) fn value(self, p: &TopicProposalParams) -> Option<String> {
        match self {
            Self::Topic => p.topic.clone(),
            Self::TargetType => p.target_type.as_ref().map(|t| t.as_str().to_owned()),
            Self::Target => p.target.clone(),
            Self::Read => p.read_queue_nums.map(|n| n.to_string()),
            Self::Write => p.write_queue_nums.map(|n| n.to_string()),
            Self::Permission => p.perm.map(|n| n.to_string()),
            Self::Order => p.order.map(|v| v.to_string()),
            Self::MessageType => p.message_type.as_ref().map(|t| t.as_str().to_owned()),
        }
    }

    fn edited(self, params: &TopicProposalParams, text: &str) -> Option<TopicProposalParams> {
        let mut next = params.clone();
        let value = (!text.is_empty()).then_some(text);
        match self {
            Self::Topic => next.topic = value.map(str::to_owned),
            Self::TargetType => next.target_type = value.map(str::parse).transpose().ok()?,
            Self::Target => next.target = value.map(str::to_owned),
            Self::Read => next.read_queue_nums = value.map(str::parse).transpose().ok()?,
            Self::Write => next.write_queue_nums = value.map(str::parse).transpose().ok()?,
            Self::Permission => next.perm = value.map(str::parse).transpose().ok()?,
            Self::Order => next.order = value.map(str::parse).transpose().ok()?,
            Self::MessageType => next.message_type = value.map(str::parse).transpose().ok()?,
        }
        next.validate().is_ok().then_some(next)
    }
}
