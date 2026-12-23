// Copyright 2023 The RocketMQ Rust Authors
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

use tokio::time::Instant;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum QueueState {
    #[default]
    Healthy,
    Backoff {
        until: Instant,
        attempts: u32,
    },
    Blocked {
        reason: &'static str,
    },
    Degraded {
        gaps: u64,
    },
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct QueueSummary {
    pub healthy: usize,
    pub backoff: usize,
    pub blocked: usize,
    pub degraded: usize,
    pub gaps: u64,
}

impl QueueSummary {
    pub(super) fn observe(&mut self, state: QueueState) {
        match state {
            QueueState::Healthy => self.healthy += 1,
            QueueState::Backoff { .. } => self.backoff += 1,
            QueueState::Blocked { .. } => self.blocked += 1,
            QueueState::Degraded { gaps } => {
                self.degraded += 1;
                self.gaps += gaps;
            }
        }
    }
}
