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

//! Operator-only review. Opening an editor invalidates the reviewed snapshot
//! before any new input can be saved.

use crossterm::event::{KeyCode, KeyEvent, KeyEventKind, KeyModifiers};

use crate::agent::draft::Draft;
use crate::text_input::{self, TextEdit};
use crate::ui::ViewCache;

pub(crate) enum ProposalAction {
    None,
    Close,
    Next,
    Reject,
    Invalidate,
    Preflight(Box<Draft>),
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
    Confirmation,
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
    pub(crate) params: Draft,
    pub(crate) step: Step,
    pub(crate) scroll: Scroll,
    pub(crate) error: Option<String>,
    pub(crate) selected: usize,
    revision: u64,
}

impl ProposalPanel {
    pub(crate) fn new(id: u64, alias: &str, context: &str, reason: &str, params: Draft) -> Self {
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

    fn visible_in(&self, view: &ViewCache) -> Option<DrawnProposal> {
        view.drawn_proposal
            .filter(|d| d.id == self.id && d.revision == self.revision)
    }

    /// Only a visible field editor accepts paste. The confirmation word must
    /// be typed, and multiline input can never turn into an Enter key.
    pub(crate) fn paste(&mut self, pasted: &str, view: &ViewCache) {
        if self.visible_in(view).is_none() {
            return;
        }
        let (Step::Editing(input), Some(field)) = (&mut self.step, self.params.fields().get(self.selected)) else {
            return;
        };
        let text = match field.name {
            "entries" => text_input::single_line(pasted, "; "),
            "body" => pasted.to_owned(),
            _ if pasted.chars().any(char::is_control) => {
                self.error = Some("Use a single line without control characters".into());
                return;
            }
            _ => pasted.to_owned(),
        };
        if text_input::apply(&mut input.text, &mut input.cursor, TextEdit::InsertText(text)) {
            self.error = None;
        }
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
                    self.scroll = Scroll::Changes;
                    self.revision = self.revision.wrapping_add(1);
                    self.error = None;
                }
                _ => return ProposalAction::Close,
            }
            return ProposalAction::None;
        }
        let Some(drawn) = self.visible_in(view) else {
            return ProposalAction::None;
        };

        let fields = self.params.fields();
        match &mut self.step {
            Step::Editing(input) => {
                let Some(field) = fields.get(self.selected) else {
                    return ProposalAction::None;
                };
                let name = field.name;
                if plain && key.code == KeyCode::Enter {
                    match self.params.edit(self.selected, &input.text) {
                        Ok(()) => self.transition(Step::Draft),
                        Err(reason) => self.error = Some(format!("Invalid {name} · {reason}")),
                    }
                } else if plain
                    && matches!(
                        key.code,
                        KeyCode::Up | KeyCode::Down | KeyCode::PageUp | KeyCode::PageDown
                    )
                {
                    self.scroll_with(key.code, drawn);
                } else if input.edit(key, name == "entries") {
                    self.error = None;
                }
                return ProposalAction::None;
            }
            Step::Ready {
                confirmation: Some(input),
                ..
            } => {
                if plain && key.code == KeyCode::Enter {
                    if !input.text.is_empty() && self.params.confirmation(&self.context) == input.text {
                        self.transition(Step::Submitted);
                        return ProposalAction::Commit;
                    }
                    self.error = Some("Type the exact confirmation name".into());
                } else if plain
                    && matches!(
                        key.code,
                        KeyCode::Up | KeyCode::Down | KeyCode::PageUp | KeyCode::PageDown
                    )
                {
                    self.scroll_with(key.code, drawn);
                } else if input.edit(key, false) {
                    self.error = None;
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
            KeyCode::Tab | KeyCode::BackTab if !checking && !fields.is_empty() => {
                let delta = if key.code == KeyCode::Tab { 1 } else { fields.len() - 1 };
                self.selected = (self.selected + delta) % fields.len();
                self.scroll = Scroll::Selected;
            }
            KeyCode::Enter if !checking => {
                let Some(field) = fields.get(self.selected) else {
                    return ProposalAction::None;
                };
                let discard = matches!(self.step, Step::Ready { .. });
                self.transition(Step::Editing(Entry::new(field.value.clone())));
                self.scroll = Scroll::Selected;
                if discard {
                    return ProposalAction::Invalidate;
                }
            }
            KeyCode::F(5) if matches!(self.step, Step::Draft) => {
                if let Err(error) = self.params.validate() {
                    self.error = Some(error);
                    self.scroll = Scroll::Row(0);
                    return ProposalAction::None;
                }
                self.transition(Step::Checking);
                return ProposalAction::Preflight(Box::new(self.params.clone()));
            }
            KeyCode::F(7) => {
                if let Step::Ready { confirmation, .. } = &mut self.step {
                    *confirmation = Some(Entry::new(String::new()));
                    self.revision = self.revision.wrapping_add(1);
                    self.scroll = Scroll::Confirmation;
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

    fn edit(&mut self, key: KeyEvent, entries: bool) -> bool {
        let edit = match key.code {
            KeyCode::Char('u') if key.modifiers == KeyModifiers::CONTROL => {
                self.cursor = self.text.chars().count();
                TextEdit::ClearBefore
            }
            KeyCode::Char('j') if entries && key.modifiers == KeyModifiers::CONTROL => {
                TextEdit::InsertText("; ".to_owned())
            }
            KeyCode::Char(c) if (key.modifiers - KeyModifiers::SHIFT).is_empty() && !c.is_control() => {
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
