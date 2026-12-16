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

//! Hold one verified link for a complete tool invocation. Only an explicit
//! connect can open IPC, even if a new window starts with the same alias.

use std::collections::HashMap;
use std::io;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use rocketmq_runtime::ChildServiceContext;
use rocketmq_tui_protocol::{Connection, ErrorCode, Failure, GetResult, Reply, Request, SessionId, Sessions};
use rocketmq_tui_transport::{discover, Target};
use tokio::sync::OnceCell;

use crate::failure;
use crate::link::{self, Link};
use crate::wait::{self, Wire};

struct Window {
    link: Link,
    pairing_shown: AtomicBool,
}

impl Wire for Window {
    async fn call(&self, request: Request) -> Result<Reply, Failure> {
        self.link.call(request).await
    }

    fn saw_pairing(&self) -> bool {
        self.pairing_shown.load(Ordering::Relaxed)
    }
}

type Slot = Arc<OnceCell<Window>>;

pub(crate) struct Router {
    scope: ChildServiceContext,
    windows: Mutex<HashMap<SessionId, Slot>>,
}

impl Router {
    pub(crate) fn new(scope: ChildServiceContext) -> Self {
        Self {
            scope,
            windows: Mutex::default(),
        }
    }

    pub(crate) async fn route(&self, request: Request) -> Result<Reply, Failure> {
        let slot = match &request {
            Request::TuiListSessions(_) => {
                let sessions = self
                    .scope
                    .metadata_io()
                    .spawn_io("tui-discover", discover)
                    .await
                    .map_err(|_| failure(ErrorCode::RpcFailed))?
                    .map_err(|_| failure(ErrorCode::RpcFailed))?;
                return Ok(Reply::TuiListSessions(Sessions { sessions }));
            }
            Request::TuiConnect(connect) => {
                let id = &connect.session_id;
                let slot = self.connect_slot(id)?;
                slot.get_or_try_init(|| self.open(id.clone())).await?;
                slot
            }
            Request::TuiListCommands(list) => self.existing(&list.session_id)?,
            Request::TuiExecute(query) => self.existing(query.session_id())?,
            Request::TuiGetResult(
                GetResult::ByExecution { session_id, .. } | GetResult::ByRequest { session_id, .. },
            ) => self.existing(session_id)?,
            Request::TuiCancel(cancel) => self.existing(&cancel.session_id)?,
            Request::TuiSetView(change) => self.existing(&change.session_id)?,
            Request::TuiProposeChange(change) => self.existing(&change.session_id)?,
        };
        let window = slot.get().ok_or_else(|| failure(ErrorCode::NotPaired))?;
        let reply = wait::dispatch(window, request).await?;
        if let Reply::TuiConnect(connection) = &reply {
            window
                .pairing_shown
                .store(matches!(connection, Connection::Pairing { .. }), Ordering::Relaxed);
        }
        Ok(reply)
    }

    fn existing(&self, id: &SessionId) -> Result<Slot, Failure> {
        let windows = self.windows.lock().map_err(|_| failure(ErrorCode::RpcFailed))?;
        let slot = windows.get(id).ok_or_else(|| failure(ErrorCode::NotPaired))?;
        if slot.get().is_some_and(|window| window.link.is_closed()) {
            return Err(failure(ErrorCode::SessionGone));
        }
        Ok(slot.clone())
    }

    fn connect_slot(&self, id: &SessionId) -> Result<Slot, Failure> {
        let mut windows = self.windows.lock().map_err(|_| failure(ErrorCode::RpcFailed))?;
        // Concurrent connects to one ID share initialization. Discard abandoned
        // attempts (including cancellation) and dead links on the next connect.
        windows.retain(|_, slot| match slot.get() {
            Some(window) => !window.link.is_closed(),
            None => Arc::strong_count(slot) > 1,
        });
        Ok(windows.entry(id.clone()).or_default().clone())
    }

    async fn open(&self, id: SessionId) -> Result<Window, Failure> {
        let target = self
            .scope
            .metadata_io()
            .spawn_io("tui-select", move || Target::select(&id))
            .await
            .map_err(|_| failure(ErrorCode::RpcFailed))?
            .map_err(connection_failure)?;
        let client = target.connect().await.map_err(connection_failure)?;
        Ok(Window {
            link: link::start(client, &self.scope)?,
            pairing_shown: AtomicBool::new(false),
        })
    }
}

fn connection_failure(error: io::Error) -> Failure {
    let code = error
        .get_ref()
        .and_then(|source| source.downcast_ref::<ErrorCode>())
        .copied();
    failure(code.unwrap_or(ErrorCode::SessionGone))
}
