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

//! End-to-end Push and POP workloads for the production benchmark client.

mod delivery;
mod source;
#[cfg(test)]
mod tests;

use std::sync::Arc;
use std::time::Duration;

use rocketmq_client_rust::ClientConfig;
use rocketmq_client_rust::ClientError;
use rocketmq_client_rust::ClientResult;
use rocketmq_client_rust::ClientRuntime;
use rocketmq_client_rust::DefaultMQPushConsumer;
use rocketmq_client_rust::MQPushConsumer;
use rocketmq_model::common::consumer::consume_from_where::ConsumeFromWhere;
use serde::Serialize;

use self::delivery::Deliveries;
use super::{acl_hook, build_producer, epoch_ms, Config, LatencySummary, MeasureWindow, Phases, Stats};

const SEQUENCE: &str = "BENCH_SEQ";
const READY: &str = "ready";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum ConsumeScenario {
    Concurrent,
    Batch32,
    Io10,
    Orderly,
    Pop,
    Tag10,
}

impl ConsumeScenario {
    pub(super) fn parse(name: &str) -> ClientResult<Self> {
        match name {
            "push-c1" => Ok(Self::Concurrent),
            "push-c32" => Ok(Self::Batch32),
            "push-io10" => Ok(Self::Io10),
            "push-orderly" => Ok(Self::Orderly),
            "pop-c1" => Ok(Self::Pop),
            "push-tag10" => Ok(Self::Tag10),
            _ => Err(ClientError::illegal_argument(format!(
                "unknown scenario '{name}', expected sync, async, batch, lite-pull, push-c1, push-c32, push-io10, push-orderly, pop-c1, or push-tag10"
            ))),
        }
    }

    pub(super) fn as_str(self) -> &'static str {
        match self {
            Self::Concurrent => "push-c1",
            Self::Batch32 => "push-c32",
            Self::Io10 => "push-io10",
            Self::Orderly => "push-orderly",
            Self::Pop => "pop-c1",
            Self::Tag10 => "push-tag10",
        }
    }

    pub(super) fn listener_batch_size(self) -> u32 {
        if self == Self::Batch32 {
            32
        } else {
            1
        }
    }

    fn stride(self) -> usize {
        if self == Self::Tag10 {
            10
        } else {
            1
        }
    }

    fn subscription(self, tags: &Tags) -> &str {
        if self == Self::Tag10 {
            &tags.matched
        } else {
            "*"
        }
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub(super) enum ConsumeMode {
    #[default]
    CatchUp,
    Follow,
}

impl ConsumeMode {
    pub(super) fn parse(name: &str) -> ClientResult<Self> {
        match name {
            "catch-up" => Ok(Self::CatchUp),
            "follow" => Ok(Self::Follow),
            _ => Err(ClientError::illegal_argument(
                "--consume-mode must be catch-up or follow",
            )),
        }
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize)]
#[serde(rename_all = "lowercase")]
pub(super) enum ConsumeRole {
    #[default]
    All,
    Producer,
    Consumer,
}

impl ConsumeRole {
    pub(super) fn parse(name: &str) -> ClientResult<Self> {
        match name {
            "all" => Ok(Self::All),
            "producer" => Ok(Self::Producer),
            "consumer" => Ok(Self::Consumer),
            _ => Err(ClientError::illegal_argument(
                "--consume-role must be all, producer, or consumer",
            )),
        }
    }
}

#[derive(Clone, Debug)]
pub(super) struct ConsumeOptions {
    pub(super) mode: ConsumeMode,
    pub(super) role: ConsumeRole,
    pub(super) group: Option<String>,
    pub(super) follow_rate: u64,
}

impl Default for ConsumeOptions {
    fn default() -> Self {
        Self {
            mode: ConsumeMode::CatchUp,
            role: ConsumeRole::All,
            group: None,
            follow_rate: 1_000,
        }
    }
}

#[derive(Debug, PartialEq, Serialize)]
pub(super) struct DeliveryReport {
    pub(super) consumed_count: usize,
    pub(super) duplicate_count: usize,
    pub(super) store_to_consume_latency_us: LatencySummary,
}

struct Tags {
    matched: String,
    missed: String,
}

impl Tags {
    fn new(run_id: &str) -> Self {
        Self {
            matched: format!("Bench-{run_id}"),
            missed: format!("Miss-{run_id}"),
        }
    }
}

pub(super) async fn run(
    runtime: Arc<ClientRuntime>,
    config: &Config,
    scenario: ConsumeScenario,
    body: &[u8],
) -> ClientResult<(Stats, Duration, Phases)> {
    let tags = Tags::new(&config.run_id);
    if config.consume.role == ConsumeRole::Producer {
        let mut producer = build_producer(runtime, config)?;
        producer.start().await?;
        let window = MeasureWindow::start();
        let sent = source::publish(&producer, config, scenario, &tags, body).await;
        let (elapsed, phases) = window.finish(None);
        producer.shutdown().await;
        sent?;
        return Ok((
            Stats {
                success_count: config.message_count,
                ..Stats::default()
            },
            elapsed,
            phases,
        ));
    }

    let seed_start = if config.consume.role == ConsumeRole::All && config.consume.mode == ConsumeMode::CatchUp {
        let mut producer = build_producer(Arc::clone(&runtime), config)?;
        producer.start().await?;
        let start = epoch_ms();
        let result = source::publish(&producer, config, scenario, &tags, body).await;
        producer.shutdown().await;
        result?;
        Some(start)
    } else {
        None
    };

    let deliveries = Arc::new(Deliveries::new(config.message_count, scenario, tags)?);
    let mut consumer = build_consumer(Arc::clone(&runtime), config, scenario);
    consumer
        .subscribe(config.topic.as_str(), scenario.subscription(&deliveries.tags))
        .await?;
    if scenario == ConsumeScenario::Orderly {
        consumer.register_message_listener_orderly(delivery::Listener(Arc::clone(&deliveries)));
    } else {
        consumer.register_message_listener_concurrently(delivery::Listener(Arc::clone(&deliveries)));
    }
    consumer.start().await?;
    let result = async {
        if config.consume.mode == ConsumeMode::Follow {
            let mut producer = build_producer(runtime, config)?;
            producer.start().await?;
            let source_result = async {
                source::probe(&producer, &deliveries, config).await?;
                if config.consume.role == ConsumeRole::All {
                    println!("[Phase] consumer-ready");
                    source::publish(&producer, config, scenario, &deliveries.tags, body).await?;
                }
                Ok::<(), ClientError>(())
            }
            .await;
            producer.shutdown().await;
            source_result?;
            if config.consume.role == ConsumeRole::Consumer {
                println!("[Phase] consumer-ready");
            }
        }
        deliveries
            .wait_for_completion(Duration::from_millis(config.timeout_ms))
            .await
    }
    .await;
    consumer.shutdown().await;
    result?;
    deliveries.report(seed_start)
}

fn build_consumer(runtime: Arc<ClientRuntime>, config: &Config, scenario: ConsumeScenario) -> DefaultMQPushConsumer {
    // The follow readiness producer shuts down before the external feeder starts. Give the
    // measured consumer its own client factory so that shutdown cannot disturb its connections.
    let mut client_config = ClientConfig::default();
    client_config.set_instance_name(format!("perf-consumer-{}", std::process::id()).into());
    client_config.set_use_tls(config.use_tls);
    let group = config
        .consume
        .group
        .clone()
        .unwrap_or_else(|| format!("BenchGroup-{}", config.run_id));
    let mut builder = DefaultMQPushConsumer::builder(runtime)
        .client_config(client_config)
        .name_server_addr(config.namesrv_addr.clone())
        .consumer_group(group)
        .consume_from_where(ConsumeFromWhere::ConsumeFromFirstOffset)
        .consume_message_batch_max_size(scenario.listener_batch_size())
        .client_rebalance(scenario != ConsumeScenario::Pop)
        .await_termination_millis_when_shutdown(config.timeout_ms);
    if scenario != ConsumeScenario::Pop {
        builder = builder.consume_thread_min(20).consume_thread_max(20);
    }
    if let Some(hook) = acl_hook(config) {
        builder = builder.rpc_hook(Some(hook));
    }
    builder.build()
}
