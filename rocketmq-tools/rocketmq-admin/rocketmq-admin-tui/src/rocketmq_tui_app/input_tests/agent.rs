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

use rocketmq_tui_protocol::{Call, Connect, Connection, ErrorCode, Failure, ListCommands, Permission, Reply, Request};
use rocketmq_tui_transport::{discover, Client, Target};

use super::*;

async fn rpc(client: &mut Client, request: Request) -> Reply {
    client.send(&Call { call_id: 1, request }).await.unwrap();
    tokio::time::timeout(Duration::from_secs(3), client.receive())
        .await
        .unwrap()
        .unwrap()
        .reply
}

fn denied(code: ErrorCode) -> Reply {
    Reply::Error(Failure {
        code,
        retry_after_ms: None,
    })
}

async fn disconnected(client: &mut Client) {
    assert!(tokio::time::timeout(Duration::from_secs(3), client.receive())
        .await
        .unwrap()
        .is_err());
}

#[tokio::test]
async fn only_a_complete_local_review_can_approve_one_live_connection() {
    let runtime = test_client_runtime();
    let alias = format!("ui-agent-{}", std::process::id());
    let facade = TuiAdminFacade::new(runtime.clone()).with_context("east".into(), "127.0.0.1:9876".into(), None);
    let result = crate::agent::transport::with_session(
        Some(&alias),
        Some("east"),
        false,
        runtime.service_context(),
        |session| async {
            let mut app = RocketmqTuiApp::with_admin_facade(facade).with_agent(session);
            let id = discover()?.into_iter().find(|s| s.alias == alias).unwrap().session_id;
            let target = Target::select(&id)?;
            let mut first = target.connect().await?;
            let mut second = target.connect().await?;
            let connect = || {
                Request::TuiConnect(Connect {
                    session_id: id.clone(),
                    wait_ms: Default::default(),
                })
            };
            let list = || {
                Request::TuiListCommands(ListCommands {
                    session_id: id.clone(),
                    command: None,
                })
            };

            ctrl(&mut app, 'f');
            let pending = rpc(&mut first, connect()).await;
            let Reply::TuiConnect(Connection::Pairing { short_code }) = &pending else {
                panic!("expected a pairing challenge");
            };
            assert_eq!(rpc(&mut first, connect()).await, pending);
            assert_eq!(rpc(&mut second, connect()).await, denied(ErrorCode::Busy));
            type_text(&mut app, "topic");
            assert_eq!(app.state.search, "topic");
            locate(&draw_sized(&mut app, 80, 24), "Agent pending");
            press(&mut app, KeyCode::F(7));
            press(&mut app, KeyCode::F(6));
            press(&mut app, KeyCode::F(7));
            assert_eq!(rpc(&mut first, list()).await, denied(ErrorCode::NotPaired));
            let screen = draw_sized(&mut app, 80, 24);
            locate(&screen, short_code);
            locate(&screen, "east");
            locate(&screen, "Query only");
            type_text(&mut app, "x");
            app.handle_event(&Event::Paste("hidden".into()));
            assert_eq!(app.state.search, "topic");
            press(&mut app, KeyCode::Esc);
            press(&mut app, KeyCode::F(6));
            draw(&mut app);
            app.handle_event(&Event::Resize(80, 24));
            press(&mut app, KeyCode::F(7));
            assert_eq!(rpc(&mut first, list()).await, denied(ErrorCode::NotPaired));

            draw(&mut app);
            press(&mut app, KeyCode::F(7));
            assert!(
                matches!(rpc(&mut first, connect()).await, Reply::TuiConnect(Connection::Paired {
            context, permission: Permission::QueryOnly, expires_in_ms
        }) if context == "east" && expires_in_ms > 0)
            );
            let Reply::TuiListCommands(catalog) = rpc(&mut first, list()).await else {
                panic!("an approved connection must see the scoped command");
            };
            let names: std::collections::BTreeSet<_> = catalog.commands.iter().map(|c| c.command.as_str()).collect();
            assert_eq!(names.len(), catalog.commands.len());
            assert_eq!(names, crate::agent::EXPOSED_QUERIES.iter().copied().collect());
            for command in &catalog.commands {
                assert_eq!(
                    command.needs_approval,
                    command.command.as_str() == "consumer.start_monitoring"
                );
            }
            assert!(catalog.commands.iter().all(|command| command.params_schema.is_none()));
            assert_eq!(rpc(&mut second, list()).await, denied(ErrorCode::NotPaired));
            assert_eq!(rpc(&mut second, connect()).await, denied(ErrorCode::Busy));
            press(&mut app, KeyCode::F(8));
            disconnected(&mut first).await;

            assert!(matches!(
                rpc(&mut second, connect()).await,
                Reply::TuiConnect(Connection::Pairing { .. })
            ));
            press(&mut app, KeyCode::F(6));
            draw(&mut app);
            press(&mut app, KeyCode::F(7));
            assert!(matches!(
                rpc(&mut second, connect()).await,
                Reply::TuiConnect(Connection::Paired { .. })
            ));
            press(&mut app, KeyCode::F(6));
            draw(&mut app);
            app.state.context_name = Some("other".into());
            press(&mut app, KeyCode::Char('x'));
            assert_eq!(app.state.search, "topic");
            disconnected(&mut second).await;
            let mut new_peer = target.connect().await?;
            assert_eq!(rpc(&mut new_peer, connect()).await, denied(ErrorCode::ContextChanged));
            Ok::<_, std::io::Error>(())
        },
    )
    .await;
    result.unwrap();
    assert!(runtime.shutdown().await.is_healthy());
}
