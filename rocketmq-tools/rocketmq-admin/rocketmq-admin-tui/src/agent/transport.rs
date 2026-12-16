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

//! One component owns the listener and every accepted stream. The transport
//! has neither a facade nor a handle to the UI's mutable state.
use std::future::Future;
use std::io;
use std::sync::Arc;
use std::time::Duration;

use rocketmq_runtime::ChildServiceContext;
use rocketmq_tui_protocol::limits::{INBOX_CAPACITY, PAIRING_TIMEOUT};
use rocketmq_tui_protocol::{ErrorCode, Failure, Reply, Response};
use rocketmq_tui_transport::{Incoming, Listener};
use tokio::sync::Semaphore;

pub(crate) async fn with_session<E: From<io::Error>>(
    alias: Option<&str>,
    parent: &ChildServiceContext,
    ui: impl Future<Output = Result<(), E>>,
) -> Result<(), E> {
    let Some(alias) = alias else {
        return ui.await;
    };
    // The caller is the process startup boundary. Context verification has
    // succeeded, but the terminal has not been put into raw mode yet.
    let listener = Arc::new(Listener::bind(alias)?);
    let scope = parent.try_component("admin-tui-transport").map_err(io::Error::other)?;
    scope
        .spawn_cancellable_service("admin-tui-listen", listen(listener.clone(), scope.clone()))
        .map_err(io::Error::other)?;
    let result = ui.await;
    // Also runs if entering, drawing or restoring the terminal failed.
    let report = scope.task_group().shutdown(Duration::from_secs(5)).await;
    // Keep the last handle here so filesystem cleanup runs at the process
    // boundary after the listener and all stream tasks have stopped.
    drop(listener);
    if !report.is_healthy() {
        return Err(io::Error::other("Admin TUI transport did not shut down cleanly").into());
    }
    result
}

async fn listen(listener: Arc<Listener>, scope: ChildServiceContext) {
    // Bound pre-pairing work independently of any later admission queue.
    let slots = Arc::new(Semaphore::new(INBOX_CAPACITY));
    loop {
        let incoming = match listener.accept().await {
            Ok(peer) => peer,
            Err(_) => {
                // A rejected or already disconnected peer is not fatal. Avoid
                // spinning on a persistent OS resource error.
                tokio::time::sleep(Duration::from_millis(50)).await;
                continue;
            }
        };
        let Ok(slot) = slots.clone().try_acquire_owned() else {
            continue;
        };
        if scope
            .spawn_cancellable_service("admin-tui-peer", async move {
                let _slot = slot;
                let _ = tokio::time::timeout(PAIRING_TIMEOUT, serve(incoming)).await;
            })
            .is_err()
        {
            return;
        }
    }
}

// The handshake proves which instance answered, never user approval. Until
// pairing is implemented every well-formed call receives a terminal refusal.
async fn serve(incoming: Incoming) -> io::Result<()> {
    let mut peer = incoming.handshake().await?;
    loop {
        let call = peer.receive().await?;
        peer.send(&Response {
            call_id: call.call_id,
            reply: Reply::Error(Failure {
                code: ErrorCode::NotPaired,
                retry_after_ms: None,
            }),
        })
        .await?;
    }
}

#[cfg(test)]
mod tests;
