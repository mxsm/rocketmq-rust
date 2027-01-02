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

//! Receives and acknowledges messages through a Proxy over gRPC and reports throughput and latency.
//!
//! Every connection is a separate consumer of the group (its own client id), as a gRPC
//! `SimpleConsumer` is. It keeps one receive open for each assigned queue and acknowledges every
//! message with an RPC of its own, with up to `--ack-inflight` acknowledgements outstanding. The
//! release image build uses it to train the Proxy's PGO profile; it also serves as a benchmark.
//!
//! ```text
//! grpc_consume_benchmark --endpoint http://127.0.0.1:8081 --topic BenchTopic --group BenchGroup \
//!     --message-count 200000 --connections 4 --ack-inflight 64
//! ```
//!
//! The topic and the consumer group must already exist. A group without progress may start at the
//! end of the topic, so start the benchmark before the messages are sent. It ends when
//! `--message-count` messages are acknowledged and fails when none is for `--idle-timeout-ms`. The
//! summary is printed as JSON.

use std::error::Error;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::MutexGuard;
use std::sync::PoisonError;
use std::time::Duration;
use std::time::Instant;

use futures::stream::FuturesUnordered;
use futures::StreamExt;
use rocketmq_proxy::v2;
use rocketmq_proxy::v2::messaging_service_client::MessagingServiceClient;
use tokio::sync::mpsc;
use tonic::metadata::MetadataValue;
use tonic::transport::Channel;
use tonic::transport::Endpoint;
use tonic::Request;

type BenchResult<T> = Result<T, Box<dyn Error + Send + Sync>>;
/// Both directions of a client's telemetry stream.
type Telemetry = (
    mpsc::Sender<v2::TelemetryCommand>,
    tonic::Streaming<v2::TelemetryCommand>,
);

const LONG_POLL: Duration = Duration::from_secs(5);
const RPC_TIMEOUT: Duration = Duration::from_secs(10);
const OK: i32 = v2::Code::Ok as i32;

struct Options {
    endpoint: String,
    topic: String,
    group: String,
    message_count: usize,
    connections: usize,
    ack_inflight: usize,
    batch_size: i32,
    idle_timeout: Duration,
}

impl Options {
    fn parse() -> BenchResult<Self> {
        let mut options = Self {
            endpoint: "http://127.0.0.1:8081".to_owned(),
            topic: String::new(),
            group: String::new(),
            message_count: 100_000,
            connections: 1,
            ack_inflight: 64,
            batch_size: 32,
            idle_timeout: Duration::from_secs(20),
        };
        let mut args = std::env::args().skip(1);
        while let Some(flag) = args.next() {
            let mut value = || args.next().ok_or_else(|| format!("{flag} needs a value"));
            match flag.as_str() {
                "--endpoint" => options.endpoint = value()?,
                "--topic" => options.topic = value()?,
                "--group" => options.group = value()?,
                "--message-count" => options.message_count = value()?.parse()?,
                "--connections" => options.connections = value()?.parse()?,
                "--ack-inflight" => options.ack_inflight = value()?.parse()?,
                "--batch-size" => options.batch_size = value()?.parse()?,
                "--idle-timeout-ms" => options.idle_timeout = Duration::from_millis(value()?.parse()?),
                other => return Err(format!("unknown flag {other}").into()),
            }
        }
        if options.topic.is_empty() || options.group.is_empty() {
            return Err("--topic and --group are required".into());
        }
        if options.connections == 0 || options.ack_inflight == 0 || options.batch_size <= 0 {
            return Err("--connections, --ack-inflight and --batch-size must be positive".into());
        }
        Ok(options)
    }
}

#[derive(Default)]
struct ConsumeBenchmarkStats {
    acknowledged: AtomicUsize,
    failed: AtomicUsize,
    ack_latencies_us: Mutex<Vec<u32>>,
    first_error: Mutex<Option<String>>,
}

impl ConsumeBenchmarkStats {
    fn fail(&self, error: String) {
        self.failed.fetch_add(1, Ordering::Relaxed);
        lock(&self.first_error).get_or_insert(error);
    }
}

struct Consumer {
    client: MessagingServiceClient<Channel>,
    client_id: String,
    topic: v2::Resource,
    group: v2::Resource,
    batch_size: i32,
    stats: Arc<ConsumeBenchmarkStats>,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

fn resource(name: &str) -> v2::Resource {
    v2::Resource {
        resource_namespace: String::new(),
        name: name.to_owned(),
    }
}

fn seconds(duration: Duration) -> Option<prost_types::Duration> {
    Some(prost_types::Duration {
        seconds: duration.as_secs() as i64,
        nanos: 0,
    })
}

fn filter() -> Option<v2::FilterExpression> {
    Some(v2::FilterExpression {
        r#type: v2::FilterType::Tag as i32,
        expression: "*".to_owned(),
    })
}

impl Consumer {
    fn request<T>(&self, body: T) -> BenchResult<Request<T>> {
        let mut request = Request::new(body);
        let metadata = request.metadata_mut();
        metadata.insert("x-mq-client-id", MetadataValue::try_from(self.client_id.as_str())?);
        metadata.insert("x-mq-language", MetadataValue::from_static("JAVA"));
        metadata.insert("x-mq-protocol", MetadataValue::from_static("v2"));
        metadata.insert("x-mq-client-version", MetadataValue::from_static("5.0.7"));
        Ok(request)
    }

    /// Registers the client and its subscription. The telemetry stream must stay open.
    async fn register(&self) -> BenchResult<Telemetry> {
        let mut client = self.client.clone();
        let settings = v2::Settings {
            client_type: Some(v2::ClientType::SimpleConsumer as i32),
            request_timeout: seconds(RPC_TIMEOUT),
            pub_sub: Some(v2::settings::PubSub::Subscription(v2::Subscription {
                group: Some(self.group.clone()),
                subscriptions: vec![v2::SubscriptionEntry {
                    topic: Some(self.topic.clone()),
                    expression: filter(),
                }],
                fifo: Some(false),
                receive_batch_size: Some(self.batch_size),
                long_polling_timeout: seconds(LONG_POLL),
                ..Default::default()
            })),
            user_agent: Some(v2::Ua {
                language: v2::Language::Java as i32,
                version: "5.0.7".to_owned(),
                platform: "linux".to_owned(),
                hostname: "benchmark".to_owned(),
            }),
            ..Default::default()
        };
        let (commands, receiver) = mpsc::channel(1);
        commands
            .send(v2::TelemetryCommand {
                command: Some(v2::telemetry_command::Command::Settings(settings)),
                ..Default::default()
            })
            .await?;
        let commands_stream = futures::stream::unfold(receiver, |mut receiver| async move {
            receiver.recv().await.map(|command| (command, receiver))
        });
        let mut replies = client.telemetry(self.request(commands_stream)?).await?.into_inner();
        tokio::time::timeout(RPC_TIMEOUT, replies.next())
            .await?
            .ok_or("the Proxy closed the telemetry stream")??;
        let heartbeat = v2::HeartbeatRequest {
            group: Some(self.group.clone()),
            client_type: v2::ClientType::SimpleConsumer as i32,
        };
        client.heartbeat(self.request(heartbeat)?).await?;
        Ok((commands, replies))
    }

    async fn assigned_queues(&self, endpoint: &str) -> BenchResult<Vec<v2::MessageQueue>> {
        let authority = endpoint.rsplit('/').next().unwrap_or(endpoint);
        let (host, port) = authority.rsplit_once(':').ok_or("--endpoint needs a port")?;
        let request = v2::QueryAssignmentRequest {
            topic: Some(self.topic.clone()),
            group: Some(self.group.clone()),
            endpoints: Some(v2::Endpoints {
                scheme: v2::AddressScheme::IPv4 as i32,
                addresses: vec![v2::Address {
                    host: host.to_owned(),
                    port: port.parse()?,
                }],
            }),
        };
        let response = self
            .client
            .clone()
            .query_assignment(self.request(request)?)
            .await?
            .into_inner();
        let queues: Vec<_> = response
            .assignments
            .into_iter()
            .filter_map(|assignment| assignment.message_queue)
            .collect();
        if queues.is_empty() {
            return Err(format!("no queue is assigned: {:?}", response.status).into());
        }
        Ok(queues)
    }

    /// Receives from one queue and hands every message to the acknowledging task.
    async fn receive(&self, queue: v2::MessageQueue, entries: mpsc::Sender<v2::AckMessageEntry>) -> BenchResult<()> {
        loop {
            let mut request = self.request(v2::ReceiveMessageRequest {
                group: Some(self.group.clone()),
                message_queue: Some(queue.clone()),
                filter_expression: filter(),
                batch_size: self.batch_size,
                invisible_duration: seconds(Duration::from_secs(60)),
                auto_renew: false,
                long_polling_timeout: seconds(LONG_POLL),
                attempt_id: None,
            })?;
            request.set_timeout(LONG_POLL + RPC_TIMEOUT);
            let mut messages = self.client.clone().receive_message(request).await?.into_inner();
            while let Some(item) = messages.next().await {
                match item?.content {
                    Some(v2::receive_message_response::Content::Message(message)) => {
                        let properties = message.system_properties.unwrap_or_default();
                        let entry = v2::AckMessageEntry {
                            message_id: properties.message_id,
                            receipt_handle: properties.receipt_handle.unwrap_or_default(),
                            lite_topic: None,
                        };
                        if entries.send(entry).await.is_err() {
                            return Ok(());
                        }
                    }
                    Some(v2::receive_message_response::Content::Status(status))
                        if status.code != OK && status.code != v2::Code::MessageNotFound as i32 =>
                    {
                        self.stats.fail(format!("receive: {status:?}"));
                    }
                    _ => {}
                }
            }
        }
    }

    async fn acknowledge(&self, entry: v2::AckMessageEntry) -> BenchResult<()> {
        let mut request = self.request(v2::AckMessageRequest {
            group: Some(self.group.clone()),
            topic: Some(self.topic.clone()),
            entries: vec![entry],
        })?;
        request.set_timeout(RPC_TIMEOUT);
        let started = Instant::now();
        let response = self.client.clone().ack_message(request).await?.into_inner();
        if response.status.as_ref().is_some_and(|status| status.code == OK) {
            let latency = u32::try_from(started.elapsed().as_micros()).unwrap_or(u32::MAX);
            lock(&self.stats.ack_latencies_us).push(latency);
            self.stats.acknowledged.fetch_add(1, Ordering::Relaxed);
            Ok(())
        } else {
            Err(format!("acknowledgement: {response:?}").into())
        }
    }

    async fn acknowledge_all(&self, mut entries: mpsc::Receiver<v2::AckMessageEntry>, inflight: usize) {
        let mut pending = FuturesUnordered::new();
        loop {
            tokio::select! {
                Some(()) = pending.next() => {}
                entry = entries.recv(), if pending.len() < inflight => match entry {
                    Some(entry) => pending.push(async move {
                        if let Err(error) = self.acknowledge(entry).await {
                            self.stats.fail(error.to_string());
                        }
                    }),
                    None => return,
                },
            }
        }
    }
}

#[tokio::main]
async fn main() -> BenchResult<()> {
    let options = Options::parse()?;
    let stats = Arc::new(ConsumeBenchmarkStats::default());
    let run_id = std::process::id();
    let mut telemetry = Vec::with_capacity(options.connections);
    for index in 0..options.connections {
        let channel = Endpoint::from_shared(options.endpoint.clone())?
            .tcp_nodelay(true)
            .connect()
            .await?;
        let consumer = Arc::new(Consumer {
            client: MessagingServiceClient::new(channel).max_decoding_message_size(64 << 20),
            client_id: format!("grpc-consume-benchmark-{run_id}-{index}"),
            topic: resource(&options.topic),
            group: resource(&options.group),
            batch_size: options.batch_size,
            stats: stats.clone(),
        });
        telemetry.push(consumer.register().await?);
        let (entries, receiver) = mpsc::channel(1024);
        for queue in consumer.assigned_queues(&options.endpoint).await? {
            let (consumer, entries) = (consumer.clone(), entries.clone());
            tokio::spawn(async move {
                if let Err(error) = consumer.receive(queue, entries).await {
                    consumer.stats.fail(format!("receive: {error}"));
                }
            });
        }
        let ack_inflight = options.ack_inflight;
        // Unconstrained for the reason given in `grpc_send_benchmark`.
        tokio::spawn(tokio::task::unconstrained(async move {
            consumer.acknowledge_all(receiver, ack_inflight).await;
        }));
    }

    // The clock starts with the first acknowledgement, not with the wait for the first message.
    let (mut started, mut before) = (Instant::now(), 0);
    let (mut last_progress, mut acknowledged) = (Instant::now(), 0);
    while acknowledged < options.message_count {
        tokio::time::sleep(Duration::from_millis(10)).await;
        let now = stats.acknowledged.load(Ordering::Relaxed);
        if now > acknowledged {
            if acknowledged == 0 {
                (started, before) = (Instant::now(), now);
            }
            (last_progress, acknowledged) = (Instant::now(), now);
        } else if last_progress.elapsed() > options.idle_timeout {
            let error = lock(&stats.first_error).take();
            return Err(format!("stopped after {acknowledged} messages, first error: {error:?}").into());
        }
    }
    let elapsed = started.elapsed();
    let failed = stats.failed.load(Ordering::Relaxed);
    let mut latencies = std::mem::take(&mut *lock(&stats.ack_latencies_us));
    latencies.sort_unstable();
    let percentile = |fraction: f64| -> u32 {
        let index = (latencies.len().saturating_sub(1) as f64 * fraction) as usize;
        latencies.get(index).copied().unwrap_or(0)
    };
    let summary = serde_json::json!({
        "throughput_messages_per_second": (acknowledged - before) as f64 / elapsed.as_secs_f64(),
        "acknowledged": acknowledged,
        "failed": failed,
        "elapsed_ms": u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX),
        "ack_latency_us": {"p50": percentile(0.5), "p99": percentile(0.99)},
        "first_error": lock(&stats.first_error).as_ref().map(|error| error.chars().take(600).collect::<String>()),
    });
    println!("{summary}");
    if failed > 0 {
        return Err(format!("{failed} requests failed").into());
    }
    Ok(())
}
