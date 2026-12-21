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

use rocketmq_runtime::RuntimeContext;
use rocketmq_tui_protocol::{Cancel, CommandInfo, Commands, Execute, ListCommands, Response, SessionId, Tool};
use rocketmq_tui_transport::{in_memory, Server};
use tokio::io::DuplexStream;

use super::*;

type Window = Server<DuplexStream>;

fn id() -> SessionId {
    SessionId::from_bytes([7; 16])
}

fn list() -> Request {
    Request::TuiListCommands(ListCommands {
        session_id: id(),
        command: None,
    })
}

// Exceed the in-memory pipe's capacity while staying within a valid IPC frame.
fn large_call() -> Request {
    Request::TuiListCommands(ListCommands {
        session_id: id(),
        command: Some(format!("cluster.{}", "x".repeat(8192)).try_into().unwrap()),
    })
}

fn execute() -> Request {
    Request::TuiExecute(Execute::ClusterList {
        session_id: id(),
        request_key: "topology".to_owned().try_into().unwrap(),
        params: Default::default(),
        wait_ms: Default::default(),
    })
}

fn cancel() -> Request {
    Request::TuiCancel(Cancel {
        session_id: id(),
        execution_id: "e_query".to_owned().try_into().unwrap(),
    })
}

async fn setup() -> (RuntimeContext, Window, Link) {
    let owner = RuntimeContext::try_from_current("link-test").unwrap();
    let (window, client) = in_memory(&id()).await.unwrap();
    let link = start(client, &owner.service_context("adapter")).unwrap();
    (owner, window, link)
}

async fn respond(window: &mut Window, call_id: u64, reply: Reply) {
    window.send(&Response { call_id, reply }).await.unwrap();
}

// Cancel only the MCP wait, after the window has definitely received the call.
async fn abandon(link: &Link, window: &mut Window, request: Request) -> u64 {
    tokio::select! {
        result = link.call(request.clone()) => panic!("unexpected early response {result:?}"),
        received = window.receive() => {
            let call = received.unwrap();
            assert_eq!(call.request, request);
            call.call_id
        }
    }
}

#[tokio::test(start_paused = true)]
async fn pipelined_cancel_can_reply_before_an_earlier_call() {
    let (owner, mut window, link) = setup().await;
    let mut first = Box::pin(link.call(list()));
    let original = tokio::select! {
        result = &mut first => panic!("unexpected early response {result:?}"),
        received = window.receive() => received.unwrap(),
    };
    let refusal = Failure {
        code: ErrorCode::Busy,
        retry_after_ms: Some(250),
    };
    let (stopped, ()) = tokio::join!(link.call(cancel()), async {
        let stop = window.receive().await.unwrap();
        assert_eq!(stop.request, cancel());
        assert_ne!(stop.call_id, original.call_id);
        respond(&mut window, stop.call_id, Reply::Error(refusal.clone())).await;
    });
    assert_eq!(stopped, Err(refusal));
    let success = Reply::TuiListCommands(Commands { commands: vec![] });
    respond(&mut window, original.call_id, success.clone()).await;
    assert_eq!(first.await, Ok(success));
    drop(link);
    assert!(window.receive().await.is_err());
    assert!(owner.shutdown_tasks(RECEIPT_TIMEOUT).await.is_healthy());
}

#[tokio::test(start_paused = true)]
async fn abandoned_waits_keep_their_slots_and_drain_without_issuing_a_cancel() {
    let (owner, mut window, link) = setup().await;
    let mut ids = vec![abandon(&link, &mut window, execute()).await];
    for _ in 1..INBOX_CAPACITY {
        ids.push(abandon(&link, &mut window, list()).await);
    }
    assert_eq!(link.call(list()).await, Err(failure(ErrorCode::Backpressure)));
    let (result, ()) = tokio::join!(link.call(cancel()), async {
        let stop = window.receive().await.unwrap();
        assert_eq!(stop.request, cancel());
        for id in ids.into_iter().rev() {
            respond(&mut window, id, Reply::Error(failure(ErrorCode::Busy))).await;
        }
        respond(&mut window, stop.call_id, Reply::Error(failure(ErrorCode::NotFound))).await;
    });
    assert_eq!(result, Err(failure(ErrorCode::NotFound)));
    assert!(!link.is_closed());
    abandon(&link, &mut window, list()).await;
    assert!(owner.shutdown_tasks(RECEIPT_TIMEOUT).await.is_healthy());
    assert!(link.is_closed());
}

#[tokio::test(start_paused = true)]
async fn disconnect_marks_only_unacknowledged_admissions_as_uncertain() {
    let (owner, mut window, link) = setup().await;
    let draft = Request::TuiProposeChange(rocketmq_tui_protocol::ProposeChange {
        session_id: id(),
        request_key: "draft".to_owned().try_into().unwrap(),
        command: rocketmq_tui_protocol::ProposalCommand::TopicUpdate,
        params: Default::default(),
        reason: "review".into(),
    });
    let (query, lookup, proposal, ()) =
        tokio::join!(link.call(execute()), link.call(list()), link.call(draft), async move {
            window.receive().await.unwrap();
            window.receive().await.unwrap();
            window.receive().await.unwrap();
            drop(window);
        });
    assert_eq!(query, Err(failure(ErrorCode::AdmissionUnknown)));
    assert_eq!(proposal, Err(failure(ErrorCode::AdmissionUnknown)));
    assert_eq!(lookup, Err(failure(ErrorCode::SessionGone)));
    assert!(link.is_closed());
    assert_eq!(link.call(execute()).await, Err(failure(ErrorCode::SessionGone)));
    assert!(owner.shutdown_tasks(RECEIPT_TIMEOUT).await.is_healthy());
}

#[tokio::test(start_paused = true)]
async fn unknown_receipt_id_closes_the_connection_instead_of_guessing() {
    let (owner, mut window, link) = setup().await;
    let (result, ()) = tokio::join!(link.call(list()), async {
        let call = window.receive().await.unwrap();
        respond(&mut window, call.call_id + 1, Reply::Error(failure(ErrorCode::Busy))).await;
    });
    assert_eq!(result, Err(failure(ErrorCode::SessionGone)));
    assert!(link.is_closed());
    assert!(owner.shutdown_tasks(RECEIPT_TIMEOUT).await.is_healthy());
}

#[tokio::test(start_paused = true)]
async fn replayed_receipt_never_settles_a_different_in_flight_call() {
    let (owner, mut window, link) = setup().await;
    let (first, second, ()) = tokio::join!(biased; link.call(list()), link.call(execute()), async {
        let first = window.receive().await.unwrap();
        let second = window.receive().await.unwrap();
        assert_eq!(first.request, list());
        assert_eq!(second.request, execute());
        assert_ne!(first.call_id, second.call_id);
        for _ in 0..2 {
            respond(&mut window, first.call_id, Reply::Error(failure(ErrorCode::Busy))).await;
        }
    });
    assert_eq!(first, Err(failure(ErrorCode::Busy)));
    assert_eq!(second, Err(failure(ErrorCode::AdmissionUnknown)));
    assert!(link.is_closed());
    assert!(owner.shutdown_tasks(RECEIPT_TIMEOUT).await.is_healthy());
}

#[tokio::test(start_paused = true)]
async fn a_silent_window_expires_outstanding_receipts_but_not_an_idle_link() {
    let (owner, mut window, link) = setup().await;
    tokio::time::advance(RECEIPT_TIMEOUT * 2).await;
    let now = Instant::now();
    let (result, received) = tokio::join!(link.call(execute()), window.receive());
    assert_eq!(received.unwrap().request, execute());
    assert_eq!(result, Err(failure(ErrorCode::AdmissionUnknown)));
    assert!(now.elapsed() >= RECEIPT_TIMEOUT);
    assert!(link.is_closed());
    assert!(owner.shutdown_tasks(RECEIPT_TIMEOUT).await.is_healthy());
}

#[tokio::test(start_paused = true)]
async fn a_blocked_write_still_drains_an_earlier_receipt_larger_than_the_pipe() {
    let (owner, mut window, link) = setup().await;
    let expected = Reply::TuiListCommands(Commands {
        commands: vec![CommandInfo {
            command: "cluster.list".to_owned().try_into().unwrap(),
            purpose: "x".repeat(8192),
            tool: Tool::TuiExecute,
            needs_approval: false,
            params_schema: None,
        }],
    });
    let (first, second, ()) = tokio::join!(biased; link.call(list()), link.call(large_call()), async {
        let list_call = window.receive().await.unwrap();
        assert_eq!(list_call.request, list());
        respond(&mut window, list_call.call_id, expected.clone()).await;
        let second = window.receive().await.unwrap();
        assert_eq!(second.request, large_call());
        respond(&mut window, second.call_id, Reply::Error(failure(ErrorCode::NotFound))).await;
    });
    assert_eq!(first, Ok(expected));
    assert_eq!(second, Err(failure(ErrorCode::NotFound)));
    assert!(owner.shutdown_tasks(RECEIPT_TIMEOUT).await.is_healthy());
}

#[tokio::test(start_paused = true)]
async fn a_stalled_write_closes_the_link_without_claiming_a_queued_execute_was_sent() {
    let (owner, _window, link) = setup().await;
    let now = Instant::now();
    let (write, queued) = tokio::join!(biased; link.call(large_call()), link.call(execute()));
    assert_eq!(write, Err(failure(ErrorCode::SessionGone)));
    assert_eq!(queued, Err(failure(ErrorCode::SessionGone)));
    assert!(now.elapsed() >= RECEIPT_TIMEOUT);
    assert!(link.is_closed());
    assert!(owner.shutdown_tasks(RECEIPT_TIMEOUT).await.is_healthy());
}

#[tokio::test(start_paused = true)]
async fn owner_shutdown_closes_the_stream_and_wakes_waiters() {
    let (owner, mut window, link) = setup().await;
    let (result, ()) = tokio::join!(link.call(list()), async {
        window.receive().await.unwrap();
        assert!(owner.shutdown_tasks(RECEIPT_TIMEOUT).await.is_healthy());
    });
    assert_eq!(result, Err(failure(ErrorCode::SessionGone)));
    assert!(link.is_closed());
    assert!(window.receive().await.is_err());
}
