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

//! A worker may request one local choice. The receiver lives only as
//! long as the Core inspection and cannot be reused by another execution.
use std::fmt;

use crossterm::event::{KeyCode, KeyEvent};
use rocketmq_admin_core::diagnostics::{self, CandidateOutput};
use rocketmq_admin_core::read_client_adapter::inspect::Choice;
use tokio::sync::{mpsc, oneshot};

#[derive(Clone)]
pub(crate) struct Prompt {
    execution_id: u64,
    sender: mpsc::Sender<Picker>,
}

impl Prompt {
    pub(crate) fn new(execution_id: u64, sender: mpsc::Sender<Picker>) -> Self {
        Self { execution_id, sender }
    }
}

pub(crate) struct Observer(pub Option<Prompt>);

impl diagnostics::Observer for Observer {
    async fn choose(&self, rows: Vec<CandidateOutput>) -> Choice {
        let Some(prompt) = &self.0 else { return Choice::ListOnly };
        let (reply, choice) = oneshot::channel();
        let picker = Picker {
            execution_id: prompt.execution_id,
            rows,
            cursor: 0,
            column: 0,
            drawn: false,
            reply,
        };
        if prompt.sender.send(picker).await.is_err() {
            return Choice::Cancelled;
        }
        choice.await.unwrap_or(Choice::Cancelled)
    }
}

pub(crate) struct Picker {
    pub execution_id: u64,
    pub rows: Vec<CandidateOutput>,
    pub cursor: usize,
    pub column: usize,
    pub drawn: bool,
    reply: oneshot::Sender<Choice>,
}

impl fmt::Debug for Picker {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Picker")
            .field("execution_id", &self.execution_id)
            .finish_non_exhaustive()
    }
}

impl Picker {
    pub(crate) fn closed(&self) -> bool {
        self.reply.is_closed()
    }
}

pub(crate) fn handle_key(active: &mut Option<Picker>, key: KeyEvent) {
    let Some(picker) = active else { return };
    if picker.closed() {
        *active = None;
        return;
    }
    if !key.modifiers.is_empty() {
        return;
    }
    let choice = match key.code {
        KeyCode::Esc => Choice::Cancelled,
        KeyCode::Left | KeyCode::Right => {
            picker.column = if key.code == KeyCode::Left {
                picker.column.saturating_sub(8)
            } else {
                picker.column.saturating_add(8)
            };
            picker.drawn = false;
            return;
        }
        KeyCode::Up | KeyCode::Down => {
            picker.column = 0;
            if key.code == KeyCode::Up {
                picker.cursor = picker.cursor.saturating_sub(1);
            } else if picker.cursor + 1 < picker.rows.len() {
                picker.cursor += 1;
            }
            picker.drawn = false;
            return;
        }
        KeyCode::Enter if picker.drawn && picker.cursor < picker.rows.len() => Choice::Select(picker.cursor + 1),
        _ => return,
    };
    if let Some(picker) = active.take() {
        let _ = picker.reply.send(choice);
    }
}
