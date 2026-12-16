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
use std::future::Future;
use std::io;
use std::sync::Arc;
use std::time::Duration;

use rocketmq_runtime::ChildServiceContext;
use rocketmq_tui_protocol::limits::INBOX_CAPACITY;
use rocketmq_tui_protocol::{Commands, ErrorCode, Execute, Failure, GetResult, Reply, Request, Response};
use rocketmq_tui_transport::{Incoming, Listener};
use tokio::sync::Semaphore;
use tokio::time::Instant;

use super::session::{Peer, Session};

pub(crate) async fn with_session<E, F>(
    alias: Option<&str>,
    context: Option<&str>,
    parent: &ChildServiceContext,
    ui: impl FnOnce(Option<Session>) -> F,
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
    let session = Session::new(listener.info(), context);
    listener.set_pairable(true)?;
    let scope = parent.try_component("admin-tui-transport").map_err(io::Error::other)?;
    let result = async {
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
                listen(listener.clone(), scope.clone(), session.clone()),
            )
            .map_err(io::Error::other)?;
        ui(Some(session.clone())).await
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

async fn listen(listener: Arc<Listener>, scope: ChildServiceContext, session: Session) {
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
        if scope
            .spawn_cancellable_service("admin-tui-peer", async move {
                let _slot = slot;
                let _ = serve(incoming, session).await;
            })
            .is_err()
        {
            return;
        }
    }
}

async fn serve(incoming: Incoming, session: Session) -> io::Result<()> {
    let mut stream = incoming.handshake().await?;
    let peer = session.peer();
    tokio::select! {
        biased;
        _ = peer.closed() => Ok(()),
        result = async {
            loop {
                let call = stream.receive().await?;
                let reply = dispatch(&peer, call.request).unwrap_or_else(|code| Reply::Error(Failure {
                    code, retry_after_ms: None,
                }));
                stream.send(&Response {call_id: call.call_id, reply}).await?;
            }
        } => result,
    }
}

fn dispatch(peer: &Peer, request: Request) -> Result<Reply, ErrorCode> {
    let now = Instant::now();
    let id = match &request {
        Request::TuiConnect(connect) => return peer.connect(&connect.session_id, now).map(Reply::TuiConnect),
        // Discovery is adapter-local and has no session identifier.
        Request::TuiListSessions(_) => return Err(ErrorCode::NotAllowed),
        Request::TuiListCommands(list) => &list.session_id,
        Request::TuiExecute(Execute::ClusterList { session_id, .. })
        | Request::TuiGetResult(GetResult::ByExecution { session_id, .. } | GetResult::ByRequest { session_id, .. }) => {
            session_id
        }
        Request::TuiCancel(cancel) => &cancel.session_id,
    };
    peer.authorize(id, now)?;
    // Pairing alone never enables an executor. Only the explicit query
    // allowlist can contribute entries to the catalogue.
    if let Request::TuiListCommands(list) = request {
        let commands = crate::commands::command_catalog()
            .iter()
            .filter_map(super::exposed_query)
            .filter(|info| list.command.as_ref().is_none_or(|id| id == &info.command))
            .collect();
        return Ok(Reply::TuiListCommands(Commands { commands }));
    }
    Err(ErrorCode::NotAllowed)
}

#[cfg(test)]
mod tests;
