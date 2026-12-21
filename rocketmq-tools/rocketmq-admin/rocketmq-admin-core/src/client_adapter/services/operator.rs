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

//! Enforce an operator's frozen endpoint selection while the normal command
//! services run. Only this task sees the additional hook. It is carried by
//! the client when the SDK performs work on its own tasks.

mod dispatch;
mod scope;
mod static_mapping;

pub(super) use dispatch::static_mappings;

pub(in crate::client_adapter) use dispatch::{active, guard_hook};
pub use scope::OperatorScope;

use super::topic::report::{failed, Destination, TopicUpdateTracker, NOT_SENT};
use crate::core::topic::{TopicBrokerResult, TopicUpdateReport};
use dispatch::Dispatch;
use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};

/// A destination is a logical name or an operator-selected entry in the
/// verified topology. Raw controller and replica endpoints are never labels.
#[derive(Clone, Eq, PartialEq, Ord, PartialOrd)]
pub enum OperatorTarget {
    Master(String),
    Replica(String),
    Controller(usize),
    NameServer,
    Local,
}

/// Multi-request operations may send distinct requests to one peer. A
/// missing response closes that peer to later sends in the same operation.
#[derive(Clone, Copy, Eq, PartialEq)]
pub enum OperatorMode {
    Single,
    Multiple,
    RoutedSend,
    Observe,
    Preview,
}

pub struct OperatorStep {
    pub targets: Vec<OperatorTarget>,
    pub mode: OperatorMode,
}

struct Step {
    targets: Vec<OperatorTarget>,
    mode: OperatorMode,
    start: usize,
    used: AtomicBool,
}

/// One ordered batch, installed before execution. Dropping a prepared batch
/// needs no cleanup. Each invocation owns and drains its usual SDK session.
pub struct OperatorBatch {
    scope: OperatorScope,
    tracker: TopicUpdateTracker,
    steps: Vec<Step>,
    initial: TopicUpdateReport,
}

impl OperatorScope {
    /// Freeze the report layout, using only destinations in the verified scope.
    /// Identity checks must be repeated before executing the batch.
    pub fn batch(self, command: &str, steps: Vec<OperatorStep>) -> Option<OperatorBatch> {
        let mut initial = TopicUpdateReport {
            topic: command.to_owned(),
            brokers: Vec::new(),
            order: None,
        };
        let mut frozen = Vec::new();
        // A complete 64-master context may still require one independent
        // NameServer or local export result.
        let mut peers = 0;
        let mut auxiliary = false;
        for step in steps {
            if step.targets.is_empty() {
                return None;
            }
            let start = initial.brokers.len();
            for target in &step.targets {
                let broker = self.label(target)?;
                if matches!(target, OperatorTarget::NameServer | OperatorTarget::Local) {
                    if auxiliary {
                        return None;
                    }
                    auxiliary = true;
                } else {
                    peers += 1;
                }
                if peers > 64 || initial.brokers.iter().any(|row| row.broker == broker) {
                    return None;
                }
                initial.brokers.push(TopicBrokerResult {
                    broker,
                    result: NOT_SENT,
                });
            }
            frozen.push(Step {
                targets: step.targets,
                mode: step.mode,
                start,
                used: AtomicBool::new(false),
            });
        }
        if frozen.is_empty() {
            return None;
        }
        let tracker = TopicUpdateTracker::default();
        tracker.install(initial.clone()).ok()?;
        Some(OperatorBatch {
            scope: self,
            tracker,
            steps: frozen,
            initial,
        })
    }
}

impl OperatorBatch {
    pub fn tracker(&self) -> TopicUpdateTracker {
        self.tracker.clone()
    }

    pub fn destinations(&self) -> impl Iterator<Item = &str> {
        self.initial.brokers.iter().map(|row| row.broker.as_str())
    }

    /// Scope changes invalidate the entire selection. No future is polled.
    pub fn reject(mut self) -> TopicUpdateReport {
        for row in &mut self.initial.brokers {
            row.result = failed("Scope unverified. Not sent.");
        }
        self.initial
    }

    /// Poll a manual command at most once under the verified destination
    /// filter. The optional output is local to the operator.
    pub async fn execute<T>(
        &self,
        current: &OperatorScope,
        index: usize,
        operation: impl Future<Output = rocketmq_error::Result<T>>,
    ) -> Option<T> {
        let step = self.steps.get(index)?;
        if current != &self.scope || self.tracker.cancelled() || step.used.swap(true, Ordering::AcqRel) {
            return None;
        }
        let dispatch = Dispatch::new(&self.initial.topic, &self.scope, step, self.tracker.clone());
        let result = dispatch.run(operation).await;
        for (index, step) in dispatch.outcomes(result.is_ok()).into_iter().enumerate() {
            self.tracker.record(Destination::Broker(dispatch.start + index), step);
        }
        result.ok()
    }

    /// A frozen cancellation report takes precedence over late replies.
    pub fn finish(self) -> TopicUpdateReport {
        self.tracker.finish().unwrap_or(self.initial)
    }
}

#[cfg(test)]
mod tests;
