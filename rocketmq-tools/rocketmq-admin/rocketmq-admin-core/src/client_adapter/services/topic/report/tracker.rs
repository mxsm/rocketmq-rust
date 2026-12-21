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

//! The UI can stop a worker while it awaits a reply. Freeze the known
//! state of every write at the cancellation boundary.
use super::{ResponseCode, TopicUpdateReport, TopicUpdateStep};
use crate::client_adapter::security::rpc_hook_from_credentials;
use crate::client_adapter::services::errors::admin_validation_failed;
use crate::core::security::AdminCredentials;
use rocketmq_client_rust::ClientError;
use rocketmq_error::{Result, SharedError};
use rocketmq_protocol::code::request_code::RequestCode;
use rocketmq_protocol::protocol::RemotingCommand;
use rocketmq_transport::api::RPCHook;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex, MutexGuard};

#[derive(Default)]
struct State {
    report: Option<TopicUpdateReport>,
    dispatched: bool,
    cancelled: bool,
    active: Option<Destination>,
    attempts: usize,
    rejected: Option<TopicUpdateStep>,
}

/// One tracker belongs to one execution. Clones share the same cancellation
/// boundary. A cancelled or completed tracker cannot start a second update.
#[derive(Clone, Default)]
pub struct TopicUpdateTracker(Arc<Mutex<State>>);

#[derive(Clone, Copy)]
pub(crate) enum Destination {
    Broker(usize),
    Order,
}

impl TopicUpdateTracker {
    fn state(&self) -> MutexGuard<'_, State> {
        self.0.lock().unwrap_or_else(|poisoned| {
            let mut state = poisoned.into_inner();
            state.cancelled = true;
            state
        })
    }

    /// Return the known rows once dispatch has begun. An outstanding write
    /// is unknown and an unattempted target is explicitly marked as not sent.
    pub fn snapshot(&self) -> Option<TopicUpdateReport> {
        let state = self.state();
        if state.dispatched {
            state.report.clone()
        } else {
            None
        }
    }

    /// Prevent subsequent writes. A late reply cannot overwrite the frozen
    /// report. Returns `None` when cancelled before the first write.
    pub fn cancel(&self) -> Option<TopicUpdateReport> {
        let mut state = self.state();
        state.cancelled = true;
        if state.dispatched {
            state.report.clone()
        } else {
            None
        }
    }

    pub(crate) fn install(&self, report: TopicUpdateReport) -> Result<()> {
        let mut state = self.state();
        if state.report.is_some() {
            return Err(admin_validation_failed("execution", "write tracker already used"));
        }
        state.report = Some(report);
        Ok(())
    }

    pub(crate) fn cancelled(&self) -> bool {
        self.state().cancelled
    }

    // Operator commands can have several in-flight broker requests. Mark
    // the actual endpoint at the transport boundary, before bytes are sent.
    pub(crate) fn begin_operator_write(&self, index: usize) -> bool {
        let mut state = self.state();
        if state.cancelled {
            return false;
        }
        let Some(step) = state.step(Destination::Broker(index)) else {
            return false;
        };
        *step = super::UNCONFIRMED;
        state.dispatched = true;
        true
    }

    // A batch can contain several independent requests on one Broker.
    // Keep any acknowledged write when a later item is rejected, so a
    // known partial result cannot become a total failure or an unknown.
    pub(crate) fn operator_progress(&self, index: usize, result: TopicUpdateStep, partial: bool) {
        let mut state = self.state();
        if state.cancelled {
            return;
        }
        let Some(report) = state.report.as_mut() else {
            return;
        };
        let Some(row) = report.brokers.get_mut(index) else {
            return;
        };
        row.result = result;
        if partial {
            let mut acknowledged = row.clone();
            acknowledged.result = super::ACKNOWLEDGED;
            if !report.brokers.contains(&acknowledged) {
                report.brokers.push(acknowledged);
            }
        }
    }

    pub(crate) fn start(&self, target: Destination) -> bool {
        let mut state = self.state();
        if state.cancelled {
            return false;
        }
        state.active = Some(target);
        state.attempts = 0;
        state.rejected = None;
        true
    }

    pub(crate) fn hook(&self, credentials: Option<&AdminCredentials>) -> Arc<dyn RPCHook> {
        Arc::new(WriteObserver {
            tracker: self.clone(),
            signer: credentials.map(rpc_hook_from_credentials),
        })
    }

    fn dispatch(&self, code: RequestCode) -> bool {
        let mut state = self.state();
        if state.cancelled {
            return false;
        }
        let destination = match (state.active, code) {
            (Some(key @ Destination::Broker(_)), code) if broker_write(code) && state.attempts == 0 => key,
            (Some(Destination::Order), RequestCode::PutKvConfig | RequestCode::DeleteKvConfig) => Destination::Order,
            _ => return false,
        };
        let Some(step) = state.step(destination) else {
            return false;
        };
        *step = super::UNCONFIRMED;
        state.attempts += 1;
        state.dispatched = true;
        true
    }

    // Supervised reports deliberately erase the underlying SDK error. Only
    // an explicit rejection can rule out a lost acknowledgement after dispatch.
    pub(crate) fn unresolved_write(&self) -> TopicUpdateStep {
        let state = self.state();
        if state.attempts == 0 {
            super::NOT_SENT
        } else {
            state.rejected.unwrap_or(super::UNCONFIRMED)
        }
    }

    pub(super) fn outcome(&self, result: std::result::Result<(), ClientError>) -> TopicUpdateStep {
        let attempts = self.state().attempts;
        match (attempts, result) {
            (0, _) => super::NOT_SENT,
            (_, Ok(())) => super::ACKNOWLEDGED,
            (1, Err(error)) => super::classify(&error),
            // The SDK can fan out to multiple NameServers. One failure
            // does not prove that earlier writes failed.
            (_, Err(_)) => super::UNCONFIRMED,
        }
    }

    pub(crate) fn record(&self, target: Destination, result: TopicUpdateStep) {
        let mut state = self.state();
        state.active = None;
        if !state.cancelled {
            if let Some(step) = state.step(target) {
                *step = result;
            }
        }
    }

    pub(crate) fn finish(&self) -> Result<TopicUpdateReport> {
        self.state()
            .report
            .clone()
            .ok_or_else(|| admin_validation_failed("execution", "missing write report"))
    }
}

impl State {
    fn step(&mut self, target: Destination) -> Option<&mut TopicUpdateStep> {
        let report = self.report.as_mut()?;
        match target {
            Destination::Broker(index) => report.brokers.get_mut(index).map(|b| &mut b.result),
            Destination::Order => report.order.as_mut(),
        }
    }
}

// The direct ordered-topic SDK call first reads the old map. Only the
// transport's write hook can distinguish a failed read from a lost PUT reply.
// The same boundary keeps a cancelled execution from dispatching another RPC.
struct WriteObserver {
    tracker: TopicUpdateTracker,
    signer: Option<Arc<dyn RPCHook>>,
}

fn broker_write(code: RequestCode) -> bool {
    matches!(
        code,
        RequestCode::UpdateAndCreateTopic
            | RequestCode::UpdateTopicConfigStateCas
            | RequestCode::UpdateSubscriptionGroupConfigStateCas
            | RequestCode::SetMessageRequestModeCas
            | RequestCode::UpdateBrokerConfigCas
            | RequestCode::UpdateConsumerOffsetConditional
    )
}

impl RPCHook for WriteObserver {
    fn do_before_request(
        &self,
        remote: SocketAddr,
        request: &mut RemotingCommand,
    ) -> std::result::Result<(), SharedError> {
        if let Some(signer) = &self.signer {
            signer.do_before_request(remote, request)?;
        }
        let code = RequestCode::from(request.code());
        if (broker_write(code) || matches!(code, RequestCode::PutKvConfig | RequestCode::DeleteKvConfig))
            && !self.tracker.dispatch(code)
        {
            return Err(Arc::new(admin_validation_failed(
                "execution",
                "write is no longer active",
            )));
        }
        Ok(())
    }

    fn do_after_response(
        &self,
        remote: SocketAddr,
        request: &RemotingCommand,
        response: &mut RemotingCommand,
    ) -> std::result::Result<(), SharedError> {
        if broker_write(RequestCode::from(request.code())) {
            self.tracker.state().rejected = Some(super::rejection(ResponseCode::from(response.code())));
        }
        if let Some(signer) = &self.signer {
            signer.do_after_response(remote, request, response)?;
        }
        Ok(())
    }
}
