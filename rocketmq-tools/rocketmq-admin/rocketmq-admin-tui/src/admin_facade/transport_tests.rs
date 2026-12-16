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

use std::time::Duration;

use rocketmq_admin_core::client_adapter::{ClientRuntime, ClientRuntimeConfig};
use rocketmq_admin_core::read_client_adapter::DoctorRequest;
use rocketmq_runtime::TaskKind;
use tokio::io::AsyncReadExt;
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::time::timeout;

use super::{test_client_runtime, CommandContext, TuiAdminFacade};
use crate::commands::{command_catalog, execute_command_with_progress};
use crate::state::CommandFormState;

#[tokio::test]
async fn verified_tls_reaches_admin_consume_and_producer_in_the_command_runtime() {
    let broker = TcpListener::bind("127.0.0.1:0").await.unwrap();
    for (id, args) in [
        ("topic.list", &[][..]),
        #[cfg(feature = "agent-control")]
        ("cluster.list", &[][..]),
        #[cfg(feature = "agent-control")]
        ("consumer.progress", &[("consumer_group", "orders")]),
        #[cfg(feature = "agent-control")]
        ("consumer.start_monitoring", &[][..]),
        ("message.consume", &[("topic", "Orders")]),
        ("producer.send_message", &[("topic", "Orders"), ("body", "probe")]),
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let scope = DoctorRequest::try_new(
            listener.local_addr().unwrap().to_string(),
            "East".into(),
            "Orders".into(),
            [("master".into(), broker.local_addr().unwrap().to_string())].into(),
        )
        .unwrap();
        let parent = test_client_runtime();
        let child = ClientRuntime::try_new(
            parent.service_context().component("tls-command"),
            ClientRuntimeConfig::default(),
            parent.telemetry_handle().clone(),
        )
        .unwrap();
        let context = CommandContext {
            name: "east".into(),
            scope,
            requires_tls: true,
        };
        let facade = TuiAdminFacade::new(parent.clone())
            .bind_context(context, None)
            .with_client_runtime(child.clone());
        let command = command_catalog().into_iter().find(|spec| spec.id == id).unwrap();
        let mut form = CommandFormState::for_command(&command);
        for &(name, value) in args {
            form.set_value(name, value.into());
        }
        assert!(form.validate_for(&command));

        // Poll the real dispatcher on the same large-stack workers as the TUI.
        let (done, mut completion) = oneshot::channel();
        parent
            .service_context()
            .task_group()
            .spawn("tls-command", TaskKind::Worker, async move {
                let operation = async {
                    #[cfg(feature = "agent-control")]
                    {
                        use crate::agent::admission::ScopedQuery;
                        use rocketmq_admin_core::client_adapter::services::consumer::ScopedConsumerProgressRequest;
                        let query = match command.id {
                            "cluster.list" => Some(ScopedQuery::ClusterList("East".to_owned().try_into().unwrap())),
                            "consumer.progress" => Some(ScopedQuery::ConsumerProgress(
                                ScopedConsumerProgressRequest::try_new("orders", None).unwrap(),
                            )),
                            "consumer.start_monitoring" => Some(ScopedQuery::Monitoring(
                                rocketmq_admin_core::client_adapter::services::consumer::ScopedMonitoringRequest::try_new(1, 1000, 128).unwrap(),
                                crate::monitoring::MonitorOptions { rounds: 1, interval_millis: 1000, lag: true, running_info: false, max_events: 128 },
                            )),
                            _ => None,
                        };
                        if let Some(query) = query {
                            let updates = (command.id == crate::monitoring::COMMAND).then(|| crate::monitoring::Reader::channel(1).0);
                            return crate::commands::execute_agent_query(&facade, &command, query, updates)
                                .await
                                .map(|(view, _)| view);
                        }
                    }
                    execute_command_with_progress(&facade, &command, &form, None, |_| {})
                        .await
                        .map(|output| crate::view_model::CommandResultViewModel::from_output(command.title, output))
                };
                let outcome = timeout(Duration::from_secs(12), operation).await;
                let report = facade.client_runtime().shutdown().await;
                let _ = done.send((matches!(outcome, Ok(Err(_))), report.is_healthy()));
            })
            .unwrap();

        // Reject each handshake, including retries, until the child pool has closed.
        let mut attempts = 0;
        let mut only_client_hellos = true;
        let result = timeout(Duration::from_secs(20), async {
            loop {
                tokio::select! {
                    biased;
                    peer = listener.accept() => {
                        let (mut stream, _) = peer.unwrap();
                        let mut prefix = [0; 6];
                        only_client_hellos &= stream.read_exact(&mut prefix).await.is_ok()
                            && matches!(prefix, [0x16, 0x03, _, _, _, 0x01]);
                        attempts += 1;
                    }
                    result = &mut completion => break result,
                }
            }
        })
        .await;
        assert!(parent.shutdown().await.is_healthy(), "{id}: parent shutdown");
        let (failed, drained) = result.unwrap().unwrap();
        assert!(drained && child.is_shutdown(), "{id}: child shutdown");
        assert!(
            attempts > 0 && only_client_hellos,
            "{id}: expected TLS ClientHello on every connection"
        );
        assert!(failed, "{id}: command must fail after handshake rejection");
    }
}
