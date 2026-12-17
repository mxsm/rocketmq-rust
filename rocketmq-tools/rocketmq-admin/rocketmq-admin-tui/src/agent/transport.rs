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

//! One child component owns the listener and all accepted streams. The
//! transport has neither a facade nor access to mutable UI state.
mod inbox;

use std::future::Future;
use std::io;
use std::sync::Arc;
use std::time::Duration;

use rocketmq_runtime::ChildServiceContext;
use rocketmq_tui_protocol::limits::INBOX_CAPACITY;
use rocketmq_tui_protocol::{Call, Commands, ErrorCode, Failure, GetResult, Reply, Request, Response};
use rocketmq_tui_transport::{Incoming, Listener, Server};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::sync::Semaphore;
use tokio::time::Instant;

use super::session::{Peer, Session};
pub(crate) use inbox::{Envelope, Inbox};
use inbox::{Ingress, Requests};

pub(crate) struct Window {
    pub(crate) session: Session,
    pub(crate) inbox: Inbox,
}

pub(crate) async fn with_session<E, F>(
    alias: Option<&str>,
    context: Option<&str>,
    proposal_trial: bool,
    parent: &ChildServiceContext,
    ui: impl FnOnce(Option<Window>) -> F,
) -> Result<(), E>
where
    E: From<io::Error>,
    F: Future<Output = Result<(), E>>,
{
    let Some(alias) = alias else {
        return ui(None).await;
    };
    // Only the process startup boundary can publish a verified context.
    let context = context
        .filter(|s| !s.is_empty())
        .ok_or_else(|| io::Error::other("a verified context is required"))?;
    let listener = Arc::new(Listener::bind(alias)?);
    let session = Session::new(listener.info(), context, proposal_trial);
    listener.set_pairable(true)?;
    let scope = parent.try_component("admin-tui-transport").map_err(io::Error::other)?;
    let result = async {
        let (ingress, inbox) = inbox::channel();
        let availability = session.availability();
        scope
            .spawn_service(
                "admin-tui-discovery",
                publish(listener.clone(), scope.clone(), session.clone(), availability),
            )
            .map_err(io::Error::other)?;
        scope
            .spawn_cancellable_service(
                "admin-tui-listen",
                listen(listener.clone(), scope.clone(), session.clone(), ingress),
            )
            .map_err(io::Error::other)?;
        ui(Some(Window {
            session: session.clone(),
            inbox,
        }))
        .await
    }
    .await;
    // Also runs if entering, drawing or restoring the terminal failed.
    session.disable();
    let report = scope.task_group().shutdown(Duration::from_secs(5)).await;
    drop(listener);
    if !report.is_healthy() {
        return Err(io::Error::other("Admin TUI transport did not shut down cleanly").into());
    }
    result
}

// Serialize and coalesce hints outside the UI and connection tasks. Drain
// each admitted write before releasing the listener's last file handle.
async fn publish(
    listener: Arc<Listener>,
    scope: ChildServiceContext,
    session: Session,
    mut available: tokio::sync::watch::Receiver<bool>,
) {
    let stop = scope.task_group().cancellation_token();
    loop {
        tokio::select! {
            _ = stop.cancelled() => return,
            changed = available.changed() => if changed.is_err() { return; },
        }
        let pairable = *available.borrow_and_update();
        let record = listener.clone();
        let result = scope
            .metadata_io()
            .spawn_io("admin-tui-pairable", move || record.set_pairable(pairable))
            .await;
        if !matches!(result, Ok(Ok(()))) {
            session.disable();
            return;
        }
    }
}

async fn listen(listener: Arc<Listener>, scope: ChildServiceContext, session: Session, ingress: Ingress) {
    let slots = Arc::new(Semaphore::new(INBOX_CAPACITY));
    loop {
        let incoming = match listener.accept().await {
            Ok(peer) => peer,
            Err(_) => {
                // A rejected or already disconnected peer is not fatal.
                tokio::time::sleep(Duration::from_millis(50)).await;
                continue;
            }
        };
        let Ok(slot) = slots.clone().try_acquire_owned() else {
            continue;
        };
        let session = session.clone();
        let ingress = ingress.clone();
        if scope
            .spawn_cancellable_service("admin-tui-peer", async move {
                let _slot = slot;
                let _ = serve(incoming, session, ingress).await;
            })
            .is_err()
        {
            return;
        }
    }
}

async fn serve(incoming: Incoming, session: Session, ingress: Ingress) -> io::Result<()> {
    let stream = incoming.handshake().await?;
    // Locals drop in reverse order, including on cancellation. Revoke the
    // peer before dropping reply receivers can wake a pending UI approval.
    let mut requests = Requests::new(ingress);
    let peer = session.peer();
    tokio::select! {
        biased;
        _ = peer.closed() => Ok(()),
        result = exchange(stream, &peer, &mut requests) => result,
    }
}

async fn exchange<S: AsyncRead + AsyncWrite + Unpin>(
    stream: Server<S>,
    peer: &Peer,
    requests: &mut Requests,
) -> io::Result<()> {
    let (mut reader, mut writer) = stream.split();
    loop {
        // Deliver out-of-order receipts without cancelling a partial read.
        // Continue polling for disconnect even if the UI has not replied.
        let receive = reader.receive();
        tokio::pin!(receive);
        let call = loop {
            tokio::select! {
                biased;
                response = requests.next() => writer.send(&response).await?,
                next = &mut receive => break next?,
            }
        };
        let call_id = call.call_id;
        if requests.contains(call_id) {
            // A second in-flight call using the same ID makes replies ambiguous.
            return Err(io::ErrorKind::InvalidData.into());
        }
        let reply = match dispatch(peer, requests, call, Instant::now()) {
            Ok(None) => continue,
            Ok(Some(reply)) => reply,
            Err(error) => Reply::Error(error),
        };
        writer.send(&Response { call_id, reply }).await?;
    }
}

fn refusal(code: ErrorCode) -> Failure {
    Failure {
        code,
        retry_after_ms: None,
    }
}

fn dispatch(peer: &Peer, requests: &mut Requests, call: Call, now: Instant) -> Result<Option<Reply>, Failure> {
    let id = match &call.request {
        Request::TuiConnect(connect) => {
            requests.charge(now)?;
            return peer
                .connect(&connect.session_id, now)
                .map_err(refusal)
                .map(|c| Some(Reply::TuiConnect(c)));
        }
        // Discovery is adapter-local and has no session identifier.
        Request::TuiListSessions(_) => return Err(refusal(ErrorCode::NotAllowed)),
        Request::TuiListCommands(list) => &list.session_id,
        Request::TuiExecute(query) => query.session_id(),
        Request::TuiProposeChange(change) => &change.session_id,
        Request::TuiGetResult(GetResult::ByExecution { session_id, .. } | GetResult::ByRequest { session_id, .. }) => {
            session_id
        }
        Request::TuiCancel(cancel) => &cancel.session_id,
        Request::TuiSetView(change) => &change.session_id,
    };
    peer.authorize(id, now).map_err(refusal)?;
    let grant = peer.grant();
    if let Request::TuiListCommands(list) = &call.request {
        requests.charge(now)?;
        let proposals = grant.can_propose(now);
        let commands = crate::commands::command_catalog()
            .iter()
            .filter_map(|spec| {
                let requested = list.command.as_ref();
                super::exposed_query(spec, requested).or_else(|| {
                    if proposals {
                        super::exposed_proposal(spec, requested, grant.proposal_trial())
                    } else {
                        None
                    }
                })
            })
            .collect();
        return Ok(Some(Reply::TuiListCommands(Commands { commands })));
    }
    // A queued call receives a correlated response from the UI later.
    requests.submit(grant, call, now)?;
    Ok(None)
}

#[cfg(test)]
mod tests;
