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

//! A single replaceable value per execution, independent of the text queue.

use std::sync::Arc;

use tokio::sync::watch;

use super::History;
use super::Phase;
use crate::progress::CommandProgress;
use crate::progress::MonitoringProgress;
#[cfg(feature = "agent-control")]
use crate::view_model::{CommandResultViewModel, TableMetrics};

pub(crate) type Publisher = watch::Sender<Option<Update>>;

#[derive(Debug, Clone)]
pub(crate) enum Update {
    Manual {
        sequence: usize,
        message: String,
        history: Arc<History>,
    },
    #[cfg(feature = "agent-control")]
    Agent {
        summary: rocketmq_tui_protocol::MonitoringSummary,
        result: Arc<CommandResultViewModel>,
    },
}

pub(crate) struct Reader {
    pub(crate) execution_id: u64,
    updates: watch::Receiver<Option<Update>>,
    last_sequence: usize,
    cleared: bool,
}

impl Reader {
    pub(crate) fn channel(execution_id: u64) -> (Publisher, Self) {
        let (tx, updates) = watch::channel(None);
        (
            tx,
            Self {
                execution_id,
                updates,
                last_sequence: 0,
                cleared: false,
            },
        )
    }

    pub(crate) fn clear(&mut self) {
        self.updates.mark_unchanged();
        self.cleared = true;
    }

    pub(crate) fn accept_progress(&mut self, sequence: usize) -> bool {
        if self.cleared || sequence <= self.last_sequence {
            return false;
        }
        self.last_sequence = sequence;
        true
    }

    pub(crate) fn latest(&mut self) -> Option<Update> {
        // The sender can already have dropped during client shutdown. The
        // borrowed value still reports whether the final update is unread.
        let update = self.updates.borrow_and_update();
        if !update.has_changed() {
            return None;
        }
        self.cleared = false;
        update.clone()
    }

    pub(crate) fn slot_bytes(&self, displayed: Option<&Arc<History>>) -> usize {
        // The slot retains its most recent value even if Ctrl+L hides it.
        let slot = self.updates.borrow();
        let shared = |history: &Arc<History>| displayed.is_some_and(|current| Arc::ptr_eq(history, current));
        match slot.as_ref() {
            None => 0,
            Some(Update::Manual { history, message, .. }) => {
                let bytes = message.capacity();
                let history = Arc::clone(history);
                drop(slot);
                if shared(&history) {
                    bytes
                } else {
                    bytes.saturating_add(history.retained_bytes())
                }
            }
            #[cfg(feature = "agent-control")]
            Some(Update::Agent { result, .. }) => {
                let result = Arc::clone(result);
                drop(slot);
                let mut bytes = result.retained_bytes();
                if let CommandResultViewModel::Table(table) = result.as_ref() {
                    if let Some(TableMetrics::Monitoring(history)) = &table.metrics {
                        if shared(history) {
                            bytes = bytes.saturating_sub(history.retained_bytes());
                        }
                    }
                }
                bytes
            }
        }
    }
}

impl History {
    pub(crate) fn observe(&mut self, sender: &Publisher, sequence: usize, event: MonitoringProgress<'_>) {
        self.record(event);
        if sequence == self.options.max_events {
            self.phase = Phase::AtLimit;
        } else if !matches!(event, MonitoringProgress::EndRound { .. }) {
            return;
        }
        let _ = sender.send(Some(Update::Manual {
            sequence,
            message: CommandProgress::Monitoring { sequence, event }.into_message(),
            history: Arc::new(self.snapshot()),
        }));
    }

    /// The scoped scan reports cumulative counters even after retention fills.
    /// Publish only intermediate rounds. The worker delivers the final result
    /// separately after the client scope has shut down.
    #[cfg(feature = "agent-control")]
    pub(crate) fn publish_round(
        sender: &Publisher,
        options: super::MonitorOptions,
        round: &super::MonitoringResult,
    ) -> rocketmq_error::Result<()> {
        if round.rounds_completed < options.rounds {
            // Reuse the terminal projection, including its truncation row and
            // typed history. The watch slot holds only the latest bounded table.
            let _ = sender.send(Some(Update::Agent {
                summary: Self::agent_summary(round)?,
                result: Arc::new(CommandResultViewModel::consumer_monitoring(
                    "Start Monitoring",
                    round,
                    options,
                )),
            }));
        }
        Ok(())
    }

    #[cfg(feature = "agent-control")]
    pub(crate) fn agent_summary(
        result: &super::MonitoringResult,
    ) -> rocketmq_error::Result<rocketmq_tui_protocol::MonitoringSummary> {
        Ok(rocketmq_tui_protocol::MonitoringSummary {
            rounds_completed: result.rounds_completed,
            error_count: u32::try_from(result.error_count)
                .map_err(|_| crate::errors::invariant_violated("monitoring error count exceeds protocol limit"))?,
            truncated: result.truncated,
        })
    }
}
