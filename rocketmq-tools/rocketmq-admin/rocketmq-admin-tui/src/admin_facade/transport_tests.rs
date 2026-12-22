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

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use rocketmq_admin_core::client_adapter::{ClientRuntime, ClientRuntimeConfig};
use rocketmq_admin_core::read_client_adapter::DoctorRequest;
use rocketmq_model::utils::message_utils::build_message_id;
use rocketmq_runtime::TaskKind;
use tokio::io::AsyncReadExt;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;
use tokio::task::JoinSet;
use tokio::time::timeout;
use tokio_rustls::rustls;
use tokio_rustls::TlsAcceptor;

use super::{test_client_runtime, CommandContext, TuiAdminFacade};
use crate::commands::{command_catalog, execute_command_with_progress, ArgKind, CommandSpec};
use crate::state::CommandFormState;

/// Commands that work only on local input: a message ID, a compaction log file
/// or a local RocksDB directory. Every other catalog command must reach the
/// network, and only through TLS.
const NO_CONNECTION: &[&str] = &[
    "export.metadata_rocksdb",
    "message.decode_id",
    "message.dump_compaction_log",
];

/// What the listener does with each connection.
#[derive(Clone)]
enum Peer {
    /// Read the start of the first record and close the connection.
    RejectHandshake,
    /// Answer the handshake with a certificate that no root trusts.
    Untrusted(TlsAcceptor),
}

/// How one command behaved against the listener.
struct Probe {
    id: String,
    attempts: usize,
    reached_master: bool,
    /// Each connection began with a TLS ClientHello.
    only_client_hellos: bool,
    /// Each untrusted handshake ended with an alert from the client.
    certificates_refused: bool,
    failed: bool,
    /// The command's outcome, for diagnosing a failed assertion.
    outcome: String,
    drained: bool,
}

fn untrusted_server() -> TlsAcceptor {
    let rcgen::CertifiedKey { cert, signing_key } =
        rcgen::generate_simple_self_signed(vec!["127.0.0.1".to_owned(), "localhost".to_owned()]).unwrap();
    let key = rustls::pki_types::PrivateKeyDer::Pkcs8(signing_key.serialize_der().into());
    let config = rustls::ServerConfig::builder_with_provider(Arc::new(rustls::crypto::aws_lc_rs::default_provider()))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(vec![cert.der().clone()], key)
        .unwrap();
    TlsAcceptor::from(Arc::new(config))
}

/// Values that a command needs beyond the catalog's required fields before it
/// contacts the cluster.
const VALUES: &[(&str, &str, &str)] = &[
    ("auth.user.update", "user_status", "ENABLE"),
    ("broker.clean_expired_cq", "dry_run", "false"),
    ("broker.epoch", "broker_name", "master"),
    ("controller.metadata.clean", "cluster_name", "East"),
    ("export.metadata", "topic_only", "true"),
    ("ha.sync_state_set", "broker_name", "master"),
    ("inspect.message", "key", "OrderKey"),
    ("static_topic.remap", "cluster_names", "East"),
];

/// Fill every required field with a value that passes form validation. Address
/// fields name the context's master, which the test also answers.
fn form_for(command: &CommandSpec, address: SocketAddr) -> Result<CommandFormState, String> {
    let mut form = CommandFormState::for_command(command);
    for arg in &command.args {
        let value = match arg.name {
            "broker_addr" | "controller_address" | "from_broker" | "to_broker" => address.to_string(),
            // Physical message IDs carry the Broker socket used for the lookup.
            "message_ids" => build_message_id(address, 0),
            "cluster_name" | "cluster" if arg.required => "East".to_owned(),
            "broker_name" | "broker_names" if arg.required => "master".to_owned(),
            _ if !arg.required || !form.raw_value(arg.name).unwrap_or_default().is_empty() => continue,
            _ => match &arg.kind {
                ArgKind::String { placeholder } => (*placeholder).to_owned(),
                ArgKind::Number { min, .. } => min.unwrap_or(1).to_string(),
                ArgKind::KeyValueMap => "key=value".to_owned(),
                ArgKind::TimestampMillis => "1700000000000".to_owned(),
                ArgKind::OptionalString { .. } | ArgKind::Bool { .. } | ArgKind::Enum { .. } => continue,
            },
        };
        form.set_value(arg.name, value);
    }
    for &(id, name, value) in VALUES {
        if id == command.id {
            form.set_value(name, value.into());
        }
    }
    if form.validate_for(command) {
        Ok(form)
    } else {
        Err(format!("{}: {:?}", command.id, form.validation_errors()))
    }
}

#[cfg(feature = "agent-control")]
fn agent_query(id: &str) -> crate::agent::admission::ScopedQuery {
    use crate::agent::admission::ScopedQuery;
    use rocketmq_admin_core::client_adapter::services::consumer::{
        ScopedConsumerProgressRequest, ScopedMonitoringRequest,
    };
    match id {
        "cluster.list" => ScopedQuery::ClusterList("East".to_owned().try_into().unwrap()),
        "consumer.progress" => {
            ScopedQuery::ConsumerProgress(ScopedConsumerProgressRequest::try_new("orders", None).unwrap())
        }
        "consumer.start_monitoring" => ScopedQuery::Monitoring(
            ScopedMonitoringRequest::try_new(1, 1000, 128).unwrap(),
            crate::monitoring::MonitorOptions {
                rounds: 1,
                interval_millis: 1000,
                lag: true,
                running_info: false,
                max_events: 128,
            },
        ),
        other => panic!("{other} is not an agent query"),
    }
}

/// Counts of what the client sent on the connections the test answered.
struct Answers {
    attempts: usize,
    only_client_hellos: bool,
    certificates_refused: bool,
}

impl Answers {
    async fn answer(&mut self, peer: &Peer, mut stream: TcpStream) {
        self.attempts += 1;
        match peer {
            Peer::RejectHandshake => {
                let mut prefix = [0; 6];
                self.only_client_hellos &=
                    stream.read_exact(&mut prefix).await.is_ok() && matches!(prefix, [0x16, 0x03, _, _, _, 0x01]);
            }
            Peer::Untrusted(acceptor) => {
                let handshake = timeout(Duration::from_secs(5), acceptor.accept(stream)).await;
                self.certificates_refused &= matches!(
                    handshake,
                    Ok(Err(error)) if matches!(
                        error.get_ref().and_then(|inner| inner.downcast_ref::<rustls::Error>()),
                        Some(rustls::Error::AlertReceived(_))
                    )
                );
            }
        }
    }
}

/// Run one command against a NameServer and a master that both answer every
/// connection as `peer` says, until the command and its child pool finish.
async fn probe(command: CommandSpec, agent: bool, peer: Peer) -> Probe {
    let nameserver = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let master = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = master.local_addr().unwrap();
    let scope = DoctorRequest::try_new(
        nameserver.local_addr().unwrap().to_string(),
        "East".into(),
        "Orders".into(),
        [("master".into(), address.to_string())].into(),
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
    let form = form_for(&command, address).unwrap();
    let id = if agent {
        format!("agent:{}", command.id)
    } else {
        command.id.to_owned()
    };

    // Poll the real dispatcher on the same large-stack workers as the TUI.
    let (done, mut completion) = oneshot::channel();
    parent
        .service_context()
        .task_group()
        .spawn("tls-command", TaskKind::Worker, async move {
            let operation = async {
                #[cfg(feature = "agent-control")]
                if agent {
                    let query = agent_query(command.id);
                    let updates =
                        (command.id == crate::monitoring::COMMAND).then(|| crate::monitoring::Reader::channel(1).0);
                    return crate::commands::execute_agent_query(&facade, &command, query, updates)
                        .await
                        .map(|_| ());
                }
                debug_assert!(!agent);
                execute_command_with_progress(&facade, &command, &form, None, |_| {})
                    .await
                    .map(|_| ())
            };
            let outcome = timeout(Duration::from_secs(12), operation).await;
            let report = facade.client_runtime().shutdown().await;
            let shown = match &outcome {
                Ok(Ok(())) => "ok".to_owned(),
                Ok(Err(error)) => format!("{error:?}"),
                Err(_) => "timed out".to_owned(),
            };
            let _ = done.send((matches!(outcome, Ok(Err(_))), shown, report.is_healthy()));
        })
        .unwrap();

    // Answer each connection, including retries, until the child pool has closed.
    let mut answers = Answers {
        attempts: 0,
        only_client_hellos: true,
        certificates_refused: true,
    };
    let mut reached_master = false;
    let result = timeout(Duration::from_secs(20), async {
        loop {
            tokio::select! {
                biased;
                accepted = nameserver.accept() => answers.answer(&peer, accepted.unwrap().0).await,
                accepted = master.accept() => {
                    reached_master = true;
                    answers.answer(&peer, accepted.unwrap().0).await;
                }
                result = &mut completion => break result,
            }
        }
    })
    .await;
    assert!(parent.shutdown().await.is_healthy(), "{id}: parent shutdown");
    let (failed, outcome, drained) = result.unwrap_or_else(|_| panic!("{id}: no completion")).unwrap();
    Probe {
        id,
        attempts: answers.attempts,
        reached_master,
        only_client_hellos: answers.only_client_hellos,
        certificates_refused: answers.certificates_refused,
        failed,
        outcome,
        drained: drained && child.is_shutdown(),
    }
}

#[tokio::test]
async fn every_network_command_in_a_tls_context_opens_only_tls_connections() {
    let address = SocketAddr::from(([127, 0, 0, 1], 10911));
    let invalid: Vec<_> = command_catalog()
        .iter()
        .filter_map(|command| form_for(command, address).err())
        .collect();
    assert!(invalid.is_empty(), "{invalid:#?}");
    let mut probes = JoinSet::new();
    for command in command_catalog() {
        probes.spawn(probe(command, false, Peer::RejectHandshake));
    }
    #[cfg(feature = "agent-control")]
    for id in ["cluster.list", "consumer.progress", "consumer.start_monitoring"] {
        let command = command_catalog().into_iter().find(|spec| spec.id == id).unwrap();
        probes.spawn(probe(command, true, Peer::RejectHandshake));
    }

    let mut silent = BTreeMap::new();
    let mut problems = Vec::new();
    while let Some(probe) = probes.join_next().await {
        let probe = probe.unwrap();
        if !probe.drained {
            problems.push(format!("{}: child pool did not shut down", probe.id));
        }
        if !probe.only_client_hellos {
            problems.push(format!("{}: sent something other than a TLS ClientHello", probe.id));
        }
        // NameServer traffic alone cannot prove a physical ID lookup reached the Broker.
        if matches!(probe.id.as_str(), "message.query_by_id" | "message.track_by_id") && !probe.reached_master {
            problems.push(format!("{}: did not connect to the test Broker", probe.id));
        }
        // A command may report its failures inside a result or keep retrying
        // until the timeout. Either way it may only have offered TLS.
        if probe.attempts == 0 {
            silent.insert(probe.id, probe.outcome);
        }
    }
    assert!(problems.is_empty(), "{problems:#?}");
    let expected: BTreeSet<_> = NO_CONNECTION.iter().map(|id| (*id).to_owned()).collect();
    assert_eq!(
        silent.keys().cloned().collect::<BTreeSet<_>>(),
        expected,
        "commands that opened no connection: {silent:#?}"
    );
}

#[tokio::test]
async fn admin_consumer_producer_and_agent_clients_refuse_an_untrusted_certificate() {
    let acceptor = untrusted_server();
    let mut probes = JoinSet::new();
    let mut cases = vec![
        ("topic.list", false),
        ("message.consume", false),
        ("producer.send_message", false),
    ];
    if cfg!(feature = "agent-control") {
        cases.extend([("cluster.list", true), ("consumer.progress", true)]);
    }
    for (id, agent) in cases {
        let command = command_catalog().into_iter().find(|spec| spec.id == id).unwrap();
        probes.spawn(probe(command, agent, Peer::Untrusted(acceptor.clone())));
    }
    while let Some(probe) = probes.join_next().await {
        let probe = probe.unwrap();
        assert!(probe.attempts > 0, "{}: no connection", probe.id);
        assert!(
            probe.certificates_refused,
            "{}: a handshake completed or ended without a client alert",
            probe.id
        );
        assert!(probe.failed && probe.drained, "{}: must fail and shut down", probe.id);
    }
}
