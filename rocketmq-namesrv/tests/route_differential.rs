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

//! Route differential test between two NameServers.
//!
//! The same registration, unregistration and disconnect sequence is sent over the wire to a
//! "left" and a "right" NameServer. After every step the test reads the route of every corpus
//! topic in both JSON encodings (standard, and the legacy fastjson form that pre-4.9.4 clients
//! receive) plus the cluster view, normalizes them, and compares the two servers. Each server must
//! also give the same route in both encodings, and the route must decode with the Rust client.
//!
//! The in-process tests compare a NameServer that rebuilds every route of a registering broker
//! with one that publishes only the topics a registration changed (`enableRegistrationDelta`).
//! The ignored external test compares any two running NameServers, for example a Java and a Rust
//! one:
//!
//! ```text
//! NAMESRV_DIFF_LEFT=127.0.0.1:9876 NAMESRV_DIFF_RIGHT=127.0.0.1:9877 \
//!     cargo test -p rocketmq-namesrv --test route_differential -- --ignored --nocapture
//! ```
//!
//! Start both external servers fresh and with the same settings. The corpus uses a unique
//! cluster, broker and topic prefix per run, so earlier runs do not change the comparison.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::fmt::Write as _;
use std::net::TcpListener;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use std::time::SystemTime;
use std::time::UNIX_EPOCH;

use anyhow::bail;
use anyhow::Context;
use anyhow::Result;
use cheetah_string::CheetahString;
use rocketmq_model::common::config::TopicConfig;
use rocketmq_model::common::mix_all;
use rocketmq_model::utils::crc32_utils;
use rocketmq_model::version::RocketMqVersion;
use rocketmq_namesrv::bootstrap::Builder;
use rocketmq_namesrv::NameServerResult;
use rocketmq_namesrv::NamesrvConfig;
use rocketmq_protocol::code::request_code::RequestCode;
use rocketmq_protocol::code::response_code::ResponseCode;
use rocketmq_protocol::protocol::body::broker_body::register_broker_body::RegisterBrokerBody;
use rocketmq_protocol::protocol::body::topic_info_wrapper::topic_config_wrapper::TopicConfigAndMappingSerializeWrapper;
use rocketmq_protocol::protocol::header::client_request_header::GetRouteInfoRequestHeader;
use rocketmq_protocol::protocol::header::namesrv::broker_request::UnRegisterBrokerRequestHeader;
use rocketmq_protocol::protocol::header::namesrv::config_header::GetNamesrvConfigRequestHeader;
use rocketmq_protocol::protocol::header::namesrv::kv_config_header::PutKVConfigRequestHeader;
use rocketmq_protocol::protocol::header::namesrv::register_broker_header::RegisterBrokerRequestHeader;
use rocketmq_protocol::protocol::remoting_command::RemotingCommand;
use rocketmq_protocol::protocol::route::topic_route_data::TopicRouteData;
use rocketmq_protocol::protocol::static_topic::topic_queue_mapping_info::TopicQueueMappingInfo;
use rocketmq_runtime::RuntimeContext;
use rocketmq_runtime::ScopeId;
use rocketmq_runtime::ShutdownDeadline;
use rocketmq_transport::api::DefaultRequestProcessor;
use rocketmq_transport::api::OutboundRequestResult;
use rocketmq_transport::api::ServerConfig;
use rocketmq_transport::api::TransportClient;
use rocketmq_transport::api::TransportClientConfig;
use serde_json::Map;
use serde_json::Value;
use sha2::Digest;
use sha2::Sha256;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

const REQUEST_TIMEOUT_MILLIS: u64 = 10_000;
const CONVERGENCE_TIMEOUT: Duration = Duration::from_secs(15);
const STARTUP_TIMEOUT: Duration = Duration::from_secs(10);
const STARTUP_ATTEMPTS: usize = 3;
const CLIENT_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(10);
// Long enough that no corpus broker expires while the corpus runs.
const HEARTBEAT_TIMEOUT_MILLIS: i64 = 300_000;
const ORDER_TOPIC_NAMESPACE: &str = "ORDER_TOPIC_CONFIG";
const LEFT_ENV: &str = "NAMESRV_DIFF_LEFT";
const RIGHT_ENV: &str = "NAMESRV_DIFF_RIGHT";
const REPORTED_MISMATCHES: usize = 20;

type Client = TransportClient<DefaultRequestProcessor>;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn registration_delta_publishes_the_same_routes_as_full_rebuilds() {
    run_in_process(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn registration_delta_publishes_the_same_routes_when_registration_deletes_topics() {
    run_in_process(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs two running NameServers named by NAMESRV_DIFF_LEFT and NAMESRV_DIFF_RIGHT"]
async fn external_name_servers_publish_the_same_routes() {
    let left = std::env::var(LEFT_ENV).unwrap_or_else(|_| panic!("set {LEFT_ENV} to the left NameServer address"));
    let right = std::env::var(RIGHT_ENV).unwrap_or_else(|_| panic!("set {RIGHT_ENV} to the right NameServer address"));
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("the clock is after the Unix epoch")
        .as_millis();
    let names = Names::new(format!("nsdiff{nonce}"));
    let report = run_corpus(
        [
            Endpoint::new("left", CheetahString::from_string(left)),
            Endpoint::new("right", CheetahString::from_string(right)),
        ],
        &names,
    )
    .await
    .expect("run the route differential corpus");
    report.assert_no_mismatch();
}

async fn run_in_process(delete_topic_with_broker_registration: bool) {
    let full_rebuild = OwnedNameServer::start(NamesrvConfig {
        enable_registration_delta: false,
        delete_topic_with_broker_registration,
        order_message_enable: true,
        ..NamesrvConfig::default()
    })
    .await
    .expect("start the full-rebuild NameServer");
    let delta = OwnedNameServer::start(NamesrvConfig {
        enable_registration_delta: true,
        delete_topic_with_broker_registration,
        order_message_enable: true,
        ..NamesrvConfig::default()
    })
    .await
    .expect("start the registration-delta NameServer");

    let names = Names::new("nsdiff".to_string());
    let report = run_corpus(
        [
            Endpoint::new("full-rebuild", full_rebuild.endpoint.clone()),
            Endpoint::new("delta", delta.endpoint.clone()),
        ],
        &names,
    )
    .await
    .expect("run the route differential corpus");

    full_rebuild.shutdown().await.expect("stop the full-rebuild NameServer");
    delta.shutdown().await.expect("stop the registration-delta NameServer");
    report.assert_no_mismatch();
}

// ============================================================================
// Corpus
// ============================================================================

/// Run-unique names, so external servers that ran the corpus before see new brokers and topics.
struct Names {
    prefix: String,
}

impl Names {
    fn new(prefix: String) -> Self {
        Self { prefix }
    }

    fn cluster(&self) -> CheetahString {
        CheetahString::from_string(format!("{}-cluster", self.prefix))
    }

    fn broker(&self, name: &str) -> CheetahString {
        CheetahString::from_string(format!("{}-{name}", self.prefix))
    }

    fn topic(&self, name: &str) -> CheetahString {
        CheetahString::from_string(format!("{}-{name}", self.prefix))
    }
}

/// Broker addresses are never dialled by the NameServer; they only need to be distinct.
fn broker_addr(index: u16) -> CheetahString {
    CheetahString::from_string(format!("127.0.0.1:{}", 20_000 + index))
}

fn ha_addr(index: u16) -> CheetahString {
    CheetahString::from_string(format!("127.0.0.1:{}", 21_000 + index))
}

#[derive(Clone, Debug)]
struct TopicSpec {
    name: CheetahString,
    read_queue_nums: u32,
    write_queue_nums: u32,
    perm: u32,
    topic_sys_flag: u32,
}

impl TopicSpec {
    fn new(name: CheetahString) -> Self {
        Self {
            name,
            read_queue_nums: 4,
            write_queue_nums: 4,
            perm: 6,
            topic_sys_flag: 0,
        }
    }

    fn perm(mut self, perm: u32) -> Self {
        self.perm = perm;
        self
    }

    fn queues(mut self, read_queue_nums: u32, write_queue_nums: u32) -> Self {
        self.read_queue_nums = read_queue_nums;
        self.write_queue_nums = write_queue_nums;
        self
    }

    fn sys_flag(mut self, topic_sys_flag: u32) -> Self {
        self.topic_sys_flag = topic_sys_flag;
        self
    }

    fn config(&self) -> TopicConfig {
        let mut config = TopicConfig::with_perm(
            self.name.clone(),
            self.read_queue_nums,
            self.write_queue_nums,
            self.perm,
        );
        config.topic_sys_flag = self.topic_sys_flag;
        config
    }
}

#[derive(Clone, Debug)]
struct MappingSpec {
    topic: CheetahString,
    total_queues: i32,
    epoch: i64,
    curr_id_map: HashMap<i32, i32>,
}

#[derive(Clone, Debug)]
struct Registration {
    cluster: CheetahString,
    broker_name: CheetahString,
    broker_id: u64,
    broker_addr: CheetahString,
    ha_addr: CheetahString,
    zone: Option<CheetahString>,
    enable_acting_master: Option<bool>,
    topics: Vec<TopicSpec>,
    mappings: Vec<MappingSpec>,
    filter_servers: Vec<CheetahString>,
    state_version: i64,
    timestamp: i64,
    counter: i64,
}

impl Registration {
    fn new(names: &Names, broker: &str, broker_id: u64, addr_index: u16) -> Self {
        Self {
            cluster: names.cluster(),
            broker_name: names.broker(broker),
            broker_id,
            broker_addr: broker_addr(addr_index),
            ha_addr: ha_addr(addr_index),
            zone: None,
            enable_acting_master: Some(false),
            topics: Vec::new(),
            mappings: Vec::new(),
            filter_servers: Vec::new(),
            state_version: 0,
            timestamp: 1_000,
            counter: 1,
        }
    }

    fn topics(mut self, topics: impl IntoIterator<Item = TopicSpec>) -> Self {
        self.topics = topics.into_iter().collect();
        self
    }

    /// Sets the registration's `DataVersion` as `(stateVersion, timestamp, counter)`.
    fn version(mut self, state_version: i64, timestamp: i64, counter: i64) -> Self {
        self.state_version = state_version;
        self.timestamp = timestamp;
        self.counter = counter;
        self
    }

    fn zone(mut self, zone: &str) -> Self {
        self.zone = Some(CheetahString::from_string(zone.to_string()));
        self
    }

    fn acting_master(mut self, enable_acting_master: Option<bool>) -> Self {
        self.enable_acting_master = enable_acting_master;
        self
    }

    fn mapping(mut self, topic: CheetahString, total_queues: i32, epoch: i64, curr_id: i32) -> Self {
        self.mappings.push(MappingSpec {
            topic,
            total_queues,
            epoch,
            curr_id_map: HashMap::from([(curr_id, curr_id)]),
        });
        self
    }

    fn filter_servers(mut self, filter_servers: &[&str]) -> Self {
        self.filter_servers = filter_servers
            .iter()
            .map(|server| CheetahString::from_string((*server).to_string()))
            .collect();
        self
    }

    fn request(&self) -> RemotingCommand {
        let mut wrapper = TopicConfigAndMappingSerializeWrapper::default();
        let data_version = &mut wrapper.topic_config_serialize_wrapper.data_version;
        data_version.set_state_version(self.state_version);
        data_version.set_timestamp(self.timestamp);
        data_version.set_counter(self.counter);
        for topic in &self.topics {
            wrapper
                .topic_config_serialize_wrapper
                .topic_config_table
                .insert(topic.name.clone(), topic.config());
        }
        for mapping in &self.mappings {
            let mut info = TopicQueueMappingInfo::new(
                mapping.topic.clone(),
                mapping.total_queues,
                self.broker_name.clone(),
                mapping.epoch,
            );
            info.curr_id_map = Some(mapping.curr_id_map.clone());
            wrapper.topic_queue_mapping_info_map.insert(mapping.topic.clone(), info);
        }
        let body = RegisterBrokerBody::new(wrapper, self.filter_servers.clone()).encode(false);
        let mut request = RemotingCommand::create_request_command(
            RequestCode::RegisterBroker,
            RegisterBrokerRequestHeader::new(
                self.broker_name.clone(),
                self.broker_addr.clone(),
                self.cluster.clone(),
                self.ha_addr.clone(),
                self.broker_id,
                Some(HEARTBEAT_TIMEOUT_MILLIS),
                self.enable_acting_master,
                false,
                crc32_utils::crc32(body.as_slice()),
            ),
        )
        .set_version(RocketMqVersion::V5_0_0 as i32)
        .set_body(body);
        request.make_custom_header_to_net();
        if let Some(zone) = &self.zone {
            request.add_ext_field(mix_all::ZONE_NAME, zone.clone());
        }
        request
    }

    /// Splits the registration like a Java Broker with `enableSplitRegistration`: every chunk
    /// but the last carries `chunk_size` topics, the last one the rest plus the queue mappings.
    /// `versions` gives each chunk's `(timestamp, counter)`.
    fn split(self, chunk_size: usize, versions: &[(i64, i64)]) -> Vec<Registration> {
        let chunks: Vec<Vec<TopicSpec>> = self.topics.chunks(chunk_size).map(<[TopicSpec]>::to_vec).collect();
        assert_eq!(chunks.len(), versions.len(), "one DataVersion per split chunk");
        let last = chunks.len() - 1;
        chunks
            .into_iter()
            .zip(versions)
            .enumerate()
            .map(|(index, (topics, &(timestamp, counter)))| Registration {
                topics,
                mappings: if index == last {
                    self.mappings.clone()
                } else {
                    Vec::new()
                },
                timestamp,
                counter,
                ..self.clone()
            })
            .collect()
    }
}

#[derive(Clone, Debug)]
enum Action {
    Register(Registration),
    Unregister {
        cluster: CheetahString,
        broker_name: CheetahString,
        broker_id: u64,
        broker_addr: CheetahString,
    },
    /// Closes the Broker's connection, so the NameServer drops it as on a crash.
    Disconnect {
        broker_name: CheetahString,
        broker_addr: CheetahString,
    },
    PutOrderTopicConfig {
        topic: CheetahString,
        value: CheetahString,
    },
}

#[derive(Clone, Debug)]
struct Step {
    label: String,
    action: Action,
}

fn step(label: impl Into<String>, action: Action) -> Step {
    Step {
        label: label.into(),
        action,
    }
}

fn register(label: impl Into<String>, registration: Registration) -> Step {
    step(label, Action::Register(registration))
}

fn unregister(label: impl Into<String>, registration: &Registration) -> Step {
    step(
        label,
        Action::Unregister {
            cluster: registration.cluster.clone(),
            broker_name: registration.broker_name.clone(),
            broker_id: registration.broker_id,
            broker_addr: registration.broker_addr.clone(),
        },
    )
}

fn disconnect(label: impl Into<String>, registration: &Registration) -> Step {
    step(
        label,
        Action::Disconnect {
            broker_name: registration.broker_name.clone(),
            broker_addr: registration.broker_addr.clone(),
        },
    )
}

/// The scenario corpus NS-04 requires: first registration, topic add/remove, perm and queue
/// changes, Broker restart with a reset DataVersion, master/slave switch, split registration
/// (including apache/rocketmq#10425), static topic mappings, zone and acting-master changes,
/// filter servers, rejected registrations, unregistration and disconnects.
///
/// Every registration carries at least two topics unless it tests the single-topic rejection:
/// a Broker's first registration with one topic under an existing name is refused.
fn corpus(names: &Names) -> Vec<Step> {
    let mut steps = Vec::new();
    basic_topic_changes(names, &mut steps);
    shared_topic_zone_and_acting_master(names, &mut steps);
    master_slave_switch(names, &mut steps);
    restart_with_reset_version(names, &mut steps);
    split_registration(names, &mut steps);
    static_topic_mapping(names, &mut steps);
    filter_servers(names, &mut steps);
    steps
}

fn basic_topic_changes(names: &Names, steps: &mut Vec<Step>) {
    let t = |name: &str| TopicSpec::new(names.topic(name));
    let master = Registration::new(names, "basic", 0, 1);
    steps.push(register(
        "basic: first registration",
        master.clone().topics([t("B1"), t("B2")]).version(0, 1_000, 1),
    ));
    steps.push(register(
        "basic: identical heartbeat",
        master.clone().topics([t("B1"), t("B2")]).version(0, 1_000, 1),
    ));
    steps.push(register(
        "basic: add B3, drop B2",
        master.clone().topics([t("B1"), t("B3")]).version(0, 1_000, 2),
    ));
    steps.push(register(
        "basic: B1 read-only with 8 queues",
        master
            .clone()
            .topics([t("B1").perm(4).queues(8, 8), t("B3")])
            .version(0, 1_000, 3),
    ));
    steps.push(register(
        "basic: config change under an unchanged DataVersion",
        master.clone().topics([t("B1").perm(6), t("B3")]).version(0, 1_000, 3),
    ));
    steps.push(register(
        "basic: new topic under an unchanged DataVersion",
        master
            .clone()
            .topics([t("B1").perm(4).queues(8, 8), t("B3"), t("B4")])
            .version(0, 1_000, 3),
    ));
    steps.push(register(
        "basic: B3 system flag and unequal queues",
        master
            .clone()
            .topics([t("B1").perm(4).queues(8, 8), t("B3").sys_flag(1).queues(2, 6), t("B4")])
            .version(0, 1_000, 4),
    ));
    steps.push(step(
        "basic: order topic config for B1",
        Action::PutOrderTopicConfig {
            topic: names.topic("B1"),
            value: CheetahString::from_string(format!("{}:8", names.broker("basic"))),
        },
    ));
    steps.push(register(
        "basic: slave first registration with one topic is rejected",
        Registration::new(names, "basic", 1, 2)
            .topics([t("B1")])
            .version(0, 1_000, 4),
    ));
    steps.push(register(
        "basic: drop every topic",
        master.clone().topics([]).version(0, 1_000, 5),
    ));
    steps.push(register(
        "basic: topics back",
        master.clone().topics([t("B1"), t("B3")]).version(0, 1_000, 6),
    ));
    steps.push(unregister("basic: unregister the master", &master));
}

fn shared_topic_zone_and_acting_master(names: &Names, steps: &mut Vec<Step>) {
    let t = |name: &str| TopicSpec::new(names.topic(name));
    let east = Registration::new(names, "zone-east", 0, 10)
        .zone("zone-a")
        .topics([t("Z1"), t("X")]);
    let west = Registration::new(names, "zone-west", 0, 11)
        .zone("zone-b")
        .topics([t("Z2"), t("X").perm(4)]);
    steps.push(register("zone: east registers", east.clone().version(0, 1_000, 1)));
    steps.push(register("zone: west shares X", west.clone().version(0, 1_000, 1)));
    steps.push(register(
        "zone: east moves zone under an unchanged DataVersion",
        east.clone().zone("zone-c").version(0, 1_000, 1),
    ));
    steps.push(register(
        "zone: east enables acting master",
        east.clone()
            .zone("zone-c")
            .acting_master(Some(true))
            .version(0, 1_000, 1),
    ));
    steps.push(register(
        "zone: east as an old-version Broker",
        east.clone().zone("zone-c").acting_master(None).version(0, 1_000, 1),
    ));
    steps.push(register(
        "zone: west drops X",
        west.clone().topics([t("Z2"), t("Z3")]).version(0, 1_000, 2),
    ));
    steps.push(unregister("zone: unregister east", &east));
}

fn master_slave_switch(names: &Names, steps: &mut Vec<Step>) {
    let t = |name: &str| TopicSpec::new(names.topic(name));
    let topics = || [t("H1"), t("H2")];
    let master = Registration::new(names, "ha", 0, 20)
        .acting_master(Some(true))
        .topics(topics());
    let slave = Registration::new(names, "ha", 1, 21)
        .acting_master(Some(true))
        .topics(topics());
    steps.push(register("ha: master registers", master.clone().version(1, 1_000, 1)));
    steps.push(register(
        "ha: slave learns the master",
        slave.clone().version(1, 1_000, 1),
    ));
    steps.push(register(
        "ha: master adds H3",
        master.clone().topics([t("H1"), t("H2"), t("H3")]).version(1, 1_000, 2),
    ));
    steps.push(unregister("ha: master goes away", &master));
    steps.push(register(
        "ha: slave becomes the acting master",
        slave.clone().topics([t("H1"), t("H2"), t("H3")]).version(1, 1_000, 3),
    ));
    let promoted = Registration::new(names, "ha", 0, 21)
        .acting_master(Some(true))
        .topics([t("H1"), t("H2"), t("H3")]);
    steps.push(register(
        "ha: slave promoted to master",
        promoted.clone().version(2, 2_000, 1),
    ));
    steps.push(register(
        "ha: old master returns as slave",
        Registration::new(names, "ha", 1, 20)
            .acting_master(Some(true))
            .topics([t("H1"), t("H2"), t("H3")])
            .version(2, 2_000, 1),
    ));
    steps.push(register(
        "ha: stale master with an older state version is rejected",
        Registration::new(names, "ha", 0, 22)
            .acting_master(Some(true))
            .topics([t("H1"), t("H2"), t("H3")])
            .version(1, 3_000, 1),
    ));
    steps.push(disconnect("ha: promoted master disconnects", &promoted));
}

fn restart_with_reset_version(names: &Names, steps: &mut Vec<Step>) {
    let t = |name: &str| TopicSpec::new(names.topic(name));
    let broker = Registration::new(names, "restart", 0, 30);
    steps.push(register(
        "restart: first boot",
        broker.clone().topics([t("R1"), t("R2")]).version(0, 1_000, 7),
    ));
    steps.push(register(
        "restart: in-place restart resets the counter",
        broker.clone().topics([t("R1"), t("R2").perm(4)]).version(0, 2_000, 0),
    ));
    steps.push(disconnect("restart: crash", &broker));
    steps.push(register(
        "restart: boot after the crash",
        broker
            .clone()
            .topics([t("R1").queues(2, 2), t("R3")])
            .version(0, 3_000, 0),
    ));
}

fn split_registration(names: &Names, steps: &mut Vec<Step>) {
    let t = |name: &str| TopicSpec::new(names.topic(name));
    let broker = Registration::new(names, "split", 0, 40);
    let topics = |s3: TopicSpec, s4: TopicSpec| [t("S1"), t("S2"), s3, s4, t("S5"), t("S6")];
    for (index, chunk) in broker
        .clone()
        .topics(topics(t("S3"), t("S4")))
        .split(2, &[(1_000, 1), (1_000, 2), (1_000, 3)])
        .into_iter()
        .enumerate()
    {
        steps.push(register(
            format!("split: first registration chunk {}", index + 1),
            chunk,
        ));
    }
    // Java Brokers since apache/rocketmq#10426 advance the DataVersion for every chunk, so a
    // change in a later chunk is applied.
    for (index, chunk) in broker
        .clone()
        .topics(topics(t("S3").perm(4), t("S4")))
        .split(2, &[(1_000, 4), (1_000, 5), (1_000, 6)])
        .into_iter()
        .enumerate()
    {
        steps.push(register(format!("split: S3 changes, chunk {}", index + 1), chunk));
    }
    // Older Java Brokers send every chunk with the same DataVersion (apache/rocketmq#10425):
    // only the first chunk counts as changed. Both servers must agree on the stale result.
    for (index, chunk) in broker
        .clone()
        .topics(topics(t("S3").perm(4), t("S4").queues(8, 8)))
        .split(2, &[(1_000, 7), (1_000, 7), (1_000, 7)])
        .into_iter()
        .enumerate()
    {
        steps.push(register(
            format!("split: S4 changes under one version, chunk {}", index + 1),
            chunk,
        ));
    }
    steps.push(unregister("split: unregister", &broker));
}

fn static_topic_mapping(names: &Names, steps: &mut Vec<Step>) {
    let t = |name: &str| TopicSpec::new(names.topic(name));
    let broker = Registration::new(names, "static", 0, 50);
    steps.push(register(
        "static: mapped topic M1",
        broker
            .clone()
            .topics([t("M1"), t("M2")])
            .mapping(names.topic("M1"), 8, 1, 0)
            .version(0, 1_000, 1),
    ));
    steps.push(register(
        "static: mapping epoch advances",
        broker
            .clone()
            .topics([t("M1"), t("M2")])
            .mapping(names.topic("M1"), 8, 2, 1)
            .version(0, 1_000, 2),
    ));
    steps.push(register(
        "static: M2 dropped while a mapping is present",
        broker
            .clone()
            .topics([t("M1"), t("M3")])
            .mapping(names.topic("M1"), 8, 2, 1)
            .version(0, 1_000, 3),
    ));
    steps.push(register(
        "static: mapping removed",
        broker.clone().topics([t("M1"), t("M3")]).version(0, 1_000, 4),
    ));
    steps.push(disconnect("static: disconnect", &broker));
}

fn filter_servers(names: &Names, steps: &mut Vec<Step>) {
    let t = |name: &str| TopicSpec::new(names.topic(name));
    let broker = Registration::new(names, "filter", 0, 60).topics([t("F1"), t("F2")]);
    steps.push(register(
        "filter: one filter server",
        broker.clone().filter_servers(&["127.0.0.1:22001"]).version(0, 1_000, 1),
    ));
    steps.push(register(
        "filter: second filter server under an unchanged DataVersion",
        broker
            .clone()
            .filter_servers(&["127.0.0.1:22001", "127.0.0.1:22002"])
            .version(0, 1_000, 1),
    ));
    steps.push(register(
        "filter: filter servers removed",
        broker.clone().version(0, 1_000, 1),
    ));
    steps.push(unregister("filter: unregister", &broker));
}

fn corpus_topics(steps: &[Step]) -> BTreeSet<CheetahString> {
    steps
        .iter()
        .flat_map(|step| match &step.action {
            Action::Register(registration) => registration
                .topics
                .iter()
                .map(|topic| topic.name.clone())
                .chain(registration.mappings.iter().map(|mapping| mapping.topic.clone()))
                .collect(),
            Action::PutOrderTopicConfig { topic, .. } => vec![topic.clone()],
            Action::Unregister { .. } | Action::Disconnect { .. } => Vec::new(),
        })
        .collect()
}

// ============================================================================
// Differential runner
// ============================================================================

struct Endpoint {
    label: &'static str,
    addr: CheetahString,
}

impl Endpoint {
    fn new(label: &'static str, addr: CheetahString) -> Self {
        Self { label, addr }
    }
}

struct Side {
    label: &'static str,
    addr: CheetahString,
    admin: Arc<Client>,
    /// One connection per Broker address, as a real Broker has, so a disconnect is per Broker.
    brokers: HashMap<CheetahString, Arc<Client>>,
}

/// What one server answered for one step.
#[derive(Debug, Default)]
struct Observation {
    action: Option<Value>,
    cluster: Value,
    routes: BTreeMap<String, Value>,
}

struct DiffReport {
    labels: [&'static str; 2],
    steps: usize,
    routes_compared: usize,
    mismatches: Vec<String>,
}

impl DiffReport {
    fn assert_no_mismatch(&self) {
        if self.mismatches.is_empty() {
            println!(
                "route differential: {} steps, {} route reads per server, {} and {} agree",
                self.steps, self.routes_compared, self.labels[0], self.labels[1]
            );
            return;
        }
        let mut message = format!(
            "{} and {} disagree in {} places over {} steps:\n",
            self.labels[0],
            self.labels[1],
            self.mismatches.len(),
            self.steps
        );
        for mismatch in self.mismatches.iter().take(REPORTED_MISMATCHES) {
            let _ = writeln!(message, "- {mismatch}");
        }
        if self.mismatches.len() > REPORTED_MISMATCHES {
            let _ = writeln!(message, "- ... {} more", self.mismatches.len() - REPORTED_MISMATCHES);
        }
        panic!("{message}");
    }
}

struct DiffRunner {
    sides: [Side; 2],
    runtime_context: RuntimeContext,
    next_client: usize,
    cluster: CheetahString,
    topics: BTreeSet<CheetahString>,
    mismatches: Vec<String>,
    routes_compared: usize,
}

async fn run_corpus(endpoints: [Endpoint; 2], names: &Names) -> Result<DiffReport> {
    let steps = corpus(names);
    let runtime_context = RuntimeContext::from_current("namesrv-route-differential");
    let mut runner = DiffRunner {
        sides: [
            Side::new(&runtime_context, &endpoints[0], 0)?,
            Side::new(&runtime_context, &endpoints[1], 1)?,
        ],
        runtime_context,
        next_client: 2,
        cluster: names.cluster(),
        topics: corpus_topics(&steps),
        mismatches: Vec::new(),
        routes_compared: 0,
    };
    let result = runner.run(&steps).await;
    runner.shutdown().await?;
    result?;
    Ok(DiffReport {
        labels: [endpoints[0].label, endpoints[1].label],
        steps: steps.len(),
        routes_compared: runner.routes_compared,
        mismatches: runner.mismatches,
    })
}

impl DiffRunner {
    async fn run(&mut self, steps: &[Step]) -> Result<()> {
        for side in &self.sides {
            start_and_wait_until_ready(&side.admin, &side.addr).await?;
        }
        for (index, step) in steps.iter().enumerate() {
            let context = format!("step {:02} [{}]", index + 1, step.label);
            let mut observations = [Observation::default(), Observation::default()];
            for (side, observation) in observations.iter_mut().enumerate() {
                observation.action = self.apply(side, &step.action).await.context(context.clone())?;
            }
            for (side, observation) in observations.iter_mut().enumerate() {
                self.await_convergence(side, &step.action)
                    .await
                    .context(context.clone())?;
                observation.cluster = self.cluster_view(side).await.context(context.clone())?;
                observation.routes = self.routes(side, &context).await?;
            }
            self.compare(&context, &observations);
            println!(
                "{context}: {}={} {}={}",
                self.sides[0].label,
                digest(&observations[0]),
                self.sides[1].label,
                digest(&observations[1])
            );
        }
        Ok(())
    }

    async fn apply(&mut self, side: usize, action: &Action) -> Result<Option<Value>> {
        match action {
            Action::Register(registration) => {
                let client = self.broker_client(side, &registration.broker_addr).await?;
                let response = invoke(&client, &self.sides[side].addr, registration.request()).await?;
                Ok(Some(summarize_register_broker_response(&response)))
            }
            Action::Unregister {
                cluster,
                broker_name,
                broker_id,
                broker_addr,
            } => {
                let client = self.broker_client(side, broker_addr).await?;
                let mut request = RemotingCommand::create_request_command(
                    RequestCode::UnregisterBroker,
                    UnRegisterBrokerRequestHeader {
                        cluster_name: cluster.clone(),
                        broker_addr: broker_addr.clone(),
                        broker_name: broker_name.clone(),
                        broker_id: *broker_id,
                    },
                );
                request.make_custom_header_to_net();
                let response = invoke(&client, &self.sides[side].addr, request).await?;
                Ok(Some(Value::from(response.code())))
            }
            Action::Disconnect { broker_addr, .. } => {
                let client = self.sides[side]
                    .brokers
                    .remove(broker_addr)
                    .with_context(|| format!("no connection to disconnect for Broker {broker_addr}"))?;
                shutdown_client(&client, ShutdownDeadline::after(CLIENT_SHUTDOWN_TIMEOUT)).await?;
                Ok(None)
            }
            Action::PutOrderTopicConfig { topic, value } => {
                let mut request = RemotingCommand::create_request_command(
                    RequestCode::PutKvConfig,
                    PutKVConfigRequestHeader::new(
                        CheetahString::from_static_str(ORDER_TOPIC_NAMESPACE),
                        topic.clone(),
                        value.clone(),
                    ),
                );
                request.make_custom_header_to_net();
                let side = &self.sides[side];
                let response = invoke(&side.admin, &side.addr, request).await?;
                Ok(Some(Value::from(response.code())))
            }
        }
    }

    /// Unregistration and channel close are processed asynchronously by both Java and Rust;
    /// wait until the server no longer lists the Broker address before reading routes.
    async fn await_convergence(&self, side: usize, action: &Action) -> Result<()> {
        let (broker_name, broker_addr) = match action {
            Action::Unregister {
                broker_name,
                broker_addr,
                ..
            }
            | Action::Disconnect {
                broker_name,
                broker_addr,
            } => (broker_name, broker_addr),
            Action::Register(_) | Action::PutOrderTopicConfig { .. } => return Ok(()),
        };
        let deadline = tokio::time::Instant::now() + CONVERGENCE_TIMEOUT;
        loop {
            let cluster = self.cluster_view(side).await?;
            let listed = cluster
                .pointer(&format!("/brokerAddrTable/{broker_name}/brokerAddrs"))
                .and_then(Value::as_object)
                .is_some_and(|addrs| addrs.values().any(|addr| addr.as_str() == Some(broker_addr.as_str())));
            if !listed {
                return Ok(());
            }
            if tokio::time::Instant::now() >= deadline {
                bail!(
                    "{} still lists Broker {broker_name} at {broker_addr} after {CONVERGENCE_TIMEOUT:?}",
                    self.sides[side].label
                );
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// The cluster view restricted to the corpus cluster, so an external server's other
    /// clusters do not take part.
    async fn cluster_view(&self, side: usize) -> Result<Value> {
        let side = &self.sides[side];
        let request = RemotingCommand::create_remoting_command(RequestCode::GetBrokerClusterInfo);
        let response = invoke(&side.admin, &side.addr, request).await?;
        if ResponseCode::from(response.code()) != ResponseCode::Success {
            bail!("{} answered GetBrokerClusterInfo with {}", side.label, response.code());
        }
        let body = response.body().context("cluster info without a body")?;
        let json = TopicRouteData::observation_json(body).context("cluster info is not UTF-8")?;
        let info: Value = serde_json::from_str(&json).context("cluster info is not JSON")?;
        let cluster = self.cluster.as_str();
        let broker_names = info
            .pointer(&format!("/clusterAddrTable/{cluster}"))
            .cloned()
            .unwrap_or(Value::Null);
        let brokers: Map<String, Value> = info
            .get("brokerAddrTable")
            .and_then(Value::as_object)
            .into_iter()
            .flatten()
            .filter(|(_, broker)| broker.get("cluster").and_then(Value::as_str) == Some(cluster))
            .map(|(name, broker)| (name.clone(), broker.clone()))
            .collect();
        Ok(canonical(serde_json::json!({
            "clusterAddrTable": broker_names,
            "brokerAddrTable": brokers,
        })))
    }

    async fn routes(&mut self, side: usize, context: &str) -> Result<BTreeMap<String, Value>> {
        let mut routes = BTreeMap::new();
        let topics: Vec<CheetahString> = self.topics.iter().cloned().collect();
        for topic in topics {
            let standard = self.route(side, &topic, true).await.context(context.to_string())?;
            let legacy = self.route(side, &topic, false).await.context(context.to_string())?;
            self.routes_compared += 2;
            if standard != legacy {
                self.mismatches.push(format!(
                    "{context}: {} gives {topic} different routes per encoding (standard vs legacy): {}",
                    self.sides[side].label,
                    differences(&standard, &legacy)
                ));
            }
            routes.insert(topic.to_string(), standard);
        }
        Ok(routes)
    }

    async fn route(&mut self, side: usize, topic: &CheetahString, standard_json: bool) -> Result<Value> {
        let version = if standard_json {
            RocketMqVersion::V5_0_0
        } else {
            RocketMqVersion::V4_9_3
        };
        let mut request = RemotingCommand::create_request_command(
            RequestCode::GetRouteinfoByTopic,
            GetRouteInfoRequestHeader::new(topic.clone(), Some(standard_json)),
        )
        .set_version(version as i32);
        request.make_custom_header_to_net();
        let side_ref = &self.sides[side];
        let response = invoke(&side_ref.admin, &side_ref.addr, request).await?;
        let Some(body) = response
            .body()
            .filter(|_| response.code() == ResponseCode::Success as i32)
        else {
            return Ok(serde_json::json!({ "code": response.code() }));
        };
        if let Err(error) = TopicRouteData::decode(body) {
            self.mismatches.push(format!(
                "{} sent a route for {topic} (standard JSON: {standard_json}) the Rust client cannot decode: {error}",
                side_ref.label
            ));
        }
        let json = TopicRouteData::observation_json(body).context("route body is not UTF-8")?;
        let route: Value = serde_json::from_str(&json).context("route body is not JSON")?;
        Ok(canonical(
            serde_json::json!({ "code": response.code(), "route": route }),
        ))
    }

    fn compare(&mut self, context: &str, observations: &[Observation; 2]) {
        let [left, right] = observations;
        let [left_label, right_label] = [self.sides[0].label, self.sides[1].label];
        let sides = format!("({left_label} vs {right_label})");
        let left_action = left.action.clone().unwrap_or(Value::Null);
        let right_action = right.action.clone().unwrap_or(Value::Null);
        if left_action != right_action {
            self.mismatches.push(format!(
                "{context}: responses differ {sides}: {}",
                differences(&left_action, &right_action)
            ));
        }
        if left.cluster != right.cluster {
            self.mismatches.push(format!(
                "{context}: cluster views differ {sides}: {}",
                differences(&left.cluster, &right.cluster)
            ));
        }
        for (topic, left_route) in &left.routes {
            let right_route = &right.routes[topic];
            if left_route != right_route {
                self.mismatches.push(format!(
                    "{context}: {topic} routes differ {sides}: {}",
                    differences(left_route, right_route)
                ));
            }
        }
    }

    async fn broker_client(&mut self, side: usize, broker_addr: &CheetahString) -> Result<Arc<Client>> {
        if let Some(client) = self.sides[side].brokers.get(broker_addr) {
            return Ok(client.clone());
        }
        let client = new_client(&self.runtime_context, self.next_client)?;
        self.next_client += 1;
        self.sides[side].brokers.insert(broker_addr.clone(), client.clone());
        start_client(&client, &self.sides[side].addr).await?;
        Ok(client)
    }

    async fn shutdown(&self) -> Result<()> {
        let clients = self
            .sides
            .iter()
            .flat_map(|side| std::iter::once(&side.admin).chain(side.brokers.values()));
        shutdown_clients(&self.runtime_context, clients, CLIENT_SHUTDOWN_TIMEOUT).await
    }
}

impl Side {
    fn new(runtime_context: &RuntimeContext, endpoint: &Endpoint, index: usize) -> Result<Self> {
        Ok(Self {
            label: endpoint.label,
            addr: endpoint.addr.clone(),
            admin: new_client(runtime_context, index)?,
            brokers: HashMap::new(),
        })
    }
}

fn new_client(runtime_context: &RuntimeContext, index: usize) -> Result<Arc<Client>> {
    let scope = ScopeId::try_new(format!("route-diff-client-{index}"))
        .map_err(|error| anyhow::anyhow!("invalid client scope: {error:?}"))?;
    Ok(Arc::new(
        TransportClient::builder(
            Arc::new(TransportClientConfig::default()),
            DefaultRequestProcessor,
            runtime_context.service_context(scope),
        )
        .build()
        .context("build route differential client")?,
    ))
}

async fn start_client(client: &Arc<Client>, addr: &CheetahString) -> Result<()> {
    client.update_name_server_address_list(vec![addr.clone()]).await;
    client.start().await.context("start route differential client")?;
    Ok(())
}

async fn shutdown_client(client: &Client, deadline: ShutdownDeadline) -> Result<()> {
    let report = client.shutdown_graceful(deadline).await;
    if !report.is_healthy() {
        bail!("unhealthy route differential client shutdown: {report:#?}");
    }
    Ok(())
}

async fn shutdown_clients<'a>(
    context: &RuntimeContext,
    clients: impl IntoIterator<Item = &'a Arc<Client>>,
    timeout: Duration,
) -> Result<()> {
    let deadline = ShutdownDeadline::after(timeout);
    let mut result = Ok(());
    // Drain every client before the parent records its final report, even if a client fails.
    for client in clients {
        result = result.and(shutdown_client(client, deadline).await);
    }
    let report = context.shutdown_tasks_until(deadline).await;
    result.and(
        report
            .assert_no_task_leak()
            .map_err(anyhow::Error::msg)
            .context("route differential clients leaked tasks"),
    )
}

async fn invoke(client: &Client, addr: &CheetahString, request: RemotingCommand) -> Result<RemotingCommand> {
    let code = request.code();
    match client
        .invoke_request(Some(addr), request, REQUEST_TIMEOUT_MILLIS)
        .await
        .with_context(|| format!("send request {code} to {addr}"))?
    {
        OutboundRequestResult::Response(response) => Ok(response),
        OutboundRequestResult::Rejected(rejection) => bail!("request {code} to {addr} was rejected: {rejection:?}"),
        OutboundRequestResult::Contract(contract) => bail!("request {code} to {addr} broke the contract: {contract:?}"),
    }
}

async fn start_and_wait_until_ready(client: &Arc<Client>, addr: &CheetahString) -> Result<()> {
    start_client(client, addr).await?;
    let deadline = tokio::time::Instant::now() + STARTUP_TIMEOUT;
    loop {
        let mut request = RemotingCommand::create_request_command(
            RequestCode::GetNamesrvConfig,
            GetNamesrvConfigRequestHeader::default(),
        );
        request.make_custom_header_to_net();
        let failure = match invoke(client, addr, request).await {
            Ok(response) if response.code() == ResponseCode::Success as i32 => return Ok(()),
            Ok(response) => format!("answered {}", response.code()),
            Err(error) => format!("{error:#}"),
        };
        if tokio::time::Instant::now() >= deadline {
            bail!("NameServer {addr} is not ready: {failure}");
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// The code plus the fields a Broker reads from a RegisterBroker response. The body (order
/// topic configs) is left out: an external server keeps the namespace across runs.
fn summarize_register_broker_response(response: &RemotingCommand) -> Value {
    let field = |name: &str| {
        response
            .ext_fields()
            .and_then(|fields| fields.get(name))
            .filter(|value| !value.is_empty())
            .map(|value| Value::from(value.as_str()))
            .unwrap_or(Value::Null)
    };
    serde_json::json!({
        "code": response.code(),
        "masterAddr": field("masterAddr"),
        "haServerAddr": field("haServerAddr"),
    })
}

/// Sorts object keys and arrays and drops null fields: fastjson omits nulls and neither
/// encoding orders the queue and Broker lists.
fn canonical(value: Value) -> Value {
    match value {
        Value::Object(object) => {
            let sorted: BTreeMap<String, Value> = object
                .into_iter()
                .filter(|(_, value)| !value.is_null())
                .map(|(key, value)| (key, canonical(value)))
                .collect();
            Value::Object(sorted.into_iter().collect())
        }
        Value::Array(items) => {
            let mut items: Vec<Value> = items.into_iter().map(canonical).collect();
            items.sort_by_cached_key(Value::to_string);
            Value::Array(items)
        }
        other => other,
    }
}

/// Lists the JSON paths whose values differ, as `path: left != right`.
fn differences(left: &Value, right: &Value) -> String {
    fn walk(path: &str, left: Option<&Value>, right: Option<&Value>, out: &mut Vec<String>) {
        match (left, right) {
            (Some(Value::Object(left)), Some(Value::Object(right))) => {
                let keys: BTreeSet<&String> = left.keys().chain(right.keys()).collect();
                for key in keys {
                    walk(&format!("{path}/{key}"), left.get(key), right.get(key), out);
                }
            }
            (Some(Value::Array(left)), Some(Value::Array(right))) if left.len() == right.len() => {
                for (index, (left, right)) in left.iter().zip(right).enumerate() {
                    walk(&format!("{path}/{index}"), Some(left), Some(right), out);
                }
            }
            (left, right) if left != right => {
                let show = |value: Option<&Value>| value.map_or_else(|| "<absent>".to_string(), Value::to_string);
                out.push(format!("{path}: {} != {}", show(left), show(right)));
            }
            _ => {}
        }
    }
    let mut out = Vec::new();
    walk("", Some(left), Some(right), &mut out);
    out.join("; ")
}

fn digest(observation: &Observation) -> String {
    let mut hasher = Sha256::new();
    hasher.update(format!("{:?}", observation.action));
    hasher.update(observation.cluster.to_string());
    for (topic, route) in &observation.routes {
        hasher.update(topic);
        hasher.update(route.to_string());
    }
    hasher.finalize().iter().take(8).fold(String::new(), |mut hex, byte| {
        let _ = write!(hex, "{byte:02x}");
        hex
    })
}

// ============================================================================
// In-process NameServer
// ============================================================================

struct OwnedNameServer {
    endpoint: CheetahString,
    shutdown: Option<oneshot::Sender<()>>,
    task: JoinHandle<NameServerResult<()>>,
    runtime_context: RuntimeContext,
}

impl OwnedNameServer {
    async fn start(config: NamesrvConfig) -> Result<Self> {
        let mut last_error = None;
        for _ in 0..STARTUP_ATTEMPTS {
            match Self::try_start(config.clone()).await {
                Ok(server) => return Ok(server),
                Err(error) => last_error = Some(error),
            }
        }
        Err(last_error.unwrap_or_else(|| anyhow::anyhow!("NameServer never started")))
    }

    async fn try_start(mut config: NamesrvConfig) -> Result<Self> {
        let port = TcpListener::bind("127.0.0.1:0")
            .context("reserve a local port")?
            .local_addr()
            .context("read the reserved port")?
            .port();
        let data_dir: PathBuf =
            std::env::temp_dir().join(format!("rocketmq-namesrv-route-diff-{}-{port}", std::process::id()));
        std::fs::create_dir_all(&data_dir).context("create the NameServer data directory")?;
        config.kv_config_path = data_dir.join("kvConfig.json").display().to_string();
        config.config_store_path = data_dir.join("rocketmq-namesrv.properties").display().to_string();
        let endpoint = CheetahString::from_string(format!("127.0.0.1:{port}"));
        let runtime_context = RuntimeContext::from_current(format!("namesrv-route-diff-{port}"));
        let bootstrap = Builder::new(
            runtime_context.service_context("namesrv"),
            rocketmq_observability::TelemetryHandle::noop(),
        )
        .set_name_server_config(config)
        .set_server_config(ServerConfig {
            listen_port: u32::from(port),
            bind_address: "127.0.0.1".to_string(),
            ..ServerConfig::default()
        })
        .build();
        let (shutdown_tx, shutdown_rx) = oneshot::channel();
        let task = tokio::spawn(async move {
            bootstrap
                .boot_with_shutdown(async move {
                    let _ = shutdown_rx.await;
                })
                .await
        });
        let server = Self {
            endpoint,
            shutdown: Some(shutdown_tx),
            task,
            runtime_context,
        };
        let probe_context = RuntimeContext::from_current(format!("namesrv-route-diff-probe-{port}"));
        let ready = async {
            let probe = new_client(&probe_context, 0)?;
            let ready = start_and_wait_until_ready(&probe, &server.endpoint).await;
            shutdown_clients(&probe_context, [&probe], Duration::from_secs(5)).await?;
            ready
        }
        .await;
        match ready {
            Ok(()) => Ok(server),
            Err(error) => {
                let _ = server.shutdown().await;
                Err(error)
            }
        }
    }

    async fn shutdown(mut self) -> Result<()> {
        if let Some(shutdown) = self.shutdown.take() {
            let _ = shutdown.send(());
        }
        tokio::time::timeout(Duration::from_secs(20), &mut self.task)
            .await
            .context("wait for the NameServer to stop")?
            .context("the NameServer task panicked")?
            .context("the NameServer stopped with an error")?;
        self.runtime_context
            .shutdown_tasks(Duration::from_secs(5))
            .await
            .assert_no_task_leak()
            .map_err(anyhow::Error::msg)
            .context("the NameServer leaked tasks")
    }
}

impl Drop for OwnedNameServer {
    fn drop(&mut self) {
        if let Some(shutdown) = self.shutdown.take() {
            let _ = shutdown.send(());
        }
    }
}
