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

//! Read one pinned source, close it, then create a disposable loopback session.
//! Neither source credentials nor a source mutation session cross that boundary.

mod metadata;
pub(in crate::next) use metadata::OrderCheck;
mod storage;
mod worker;

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use rocketmq_admin_core::core::config_state::ConditionalObject;
use rocketmq_admin_core::core::security::AdminCredentials;
use rocketmq_admin_core::named_context::NamedContext;
use rocketmq_admin_core::read_client_adapter::{ClientRuntime, ReadAdminBuilder, ReadAdminSession};
use rocketmq_runtime::RuntimeConfig;
use serde_json::{Value, json};
use uuid::Uuid;

use super::change;
use crate::next::Address;
use crate::next::filter::DEFAULT_MAX_CALLS;
use crate::next::plan::operation;
use crate::next::reads::Error;
use crate::next::render::{self, Format, Identity, Report};
use crate::next::target::write_result;
use crate::rocketmq_cli::{interrupt, with_local_runtime};

pub(super) const BROKER: &str = "lab-broker";
const LIMITS: &str = "A rehearsal does not cover performance, rebalancing, failover or disk behavior.";

#[derive(clap::Args)]
#[command(
    after_help = "Example\n  rocketmq-rs lab --from prod:topic/Orders,prod:group/orders --broker broker-b\n\nOnly supported settings are copied. No messages, offsets or credentials are imported.\nKeep this command running and use the printed context in another terminal.\nA rehearsal does not cover performance, rebalancing, failover or disk behavior."
)]
pub(in crate::next) struct Lab {
    /// Comma-separated Topic and group addresses from one registered context.
    #[arg(long, required = true, value_delimiter = ',', value_name = "ADDRESSES")]
    from: Vec<Address>,
    /// One source primary. Defaults to the first logical name in sorted order.
    #[arg(long, value_name = "NAME")]
    broker: Option<String>,
    /// Registered source context.
    #[arg(long, value_name = "NAME")]
    context: Option<String>,
    /// Private source contexts.toml file.
    #[arg(long, value_name = "PATH")]
    context_file: Option<PathBuf>,
    /// Require this exact source cluster.
    #[arg(long, value_name = "NAME")]
    cluster: Option<String>,
    /// Maximum source read calls.
    #[arg(long, value_name="N",default_value_t=DEFAULT_MAX_CALLS)]
    max_calls: usize,
    #[arg(long, value_enum, default_value = "table")]
    pub(in crate::next) output: Format,
}

pub(crate) fn active_lab_file() -> Result<Option<PathBuf>, &'static str> {
    storage::active()
}

pub(super) fn select(source: &NamedContext, requested: Option<&str>) -> Result<String, Error> {
    let pins = source.request();
    let selected = requested
        .or_else(|| pins.masters().min())
        .filter(|name| pins.master_address(name).is_some())
        .ok_or(Error::Usage("Choose one registered source Broker by logical name."))?;
    Ok(selected.to_owned())
}

// The only constructor spawns a child. A context called "lab" from a user
// file cannot acquire this capability.
pub(super) struct Session {
    worker: worker::Worker,
    context: NamedContext,
    file: PathBuf,
    credentials: Option<AdminCredentials>,
    source: Identity,
    broker: String,
    advisory: bool,
    order: Option<Option<u32>>,
}

impl Session {
    /// `order` names a Topic change that may need its source order entry.
    pub(super) fn start(
        runtime: RuntimeConfig,
        source: &NamedContext,
        broker: String,
        objects: &[ConditionalObject],
        order: Option<OrderCheck<'_>>,
        limit: usize,
        signed: bool,
    ) -> Result<Self, Error> {
        let metadata = metadata::capture(runtime.clone(), source, &broker, objects, order, limit)?;
        let (worker, context, file, credentials) = worker::Worker::start(metadata.broker(), signed)?;
        if !signed {
            metadata.seed(runtime, &context)?;
        }
        Ok(Self {
            worker,
            context,
            file,
            credentials,
            broker,
            order: metadata.order(),
            // A signed logger rehearsal starts from the worker's own filter.
            // No source log runtime is read, so its result is always advisory.
            advisory: signed || metadata.advisory(),
            source: Identity {
                context: Some(source.name().to_owned()),
                cluster: source.request().cluster().into(),
                registered: true,
            },
        })
    }

    pub(super) fn context(&self) -> &NamedContext {
        &self.context
    }
    pub(super) fn file(&self) -> &Path {
        &self.file
    }

    pub(super) async fn signed_reader(
        &self,
        client: Arc<ClientRuntime>,
    ) -> Result<(ReadAdminSession, Option<AdminCredentials>), Error> {
        let credentials = self.credentials.clone().ok_or(Error::InventoryChanged)?;
        let id = format!("lab-log-{}", Uuid::new_v4().simple());
        let reader = ReadAdminBuilder::new(client)
            .namesrv_addr(self.context.request().nameserver())
            .instance_name(id.clone())
            .admin_group(id)
            .vip_channel_enabled(false)
            .timeout_millis(2_000)
            .use_tls(false)
            .credentials(credentials.clone())
            .build_and_start()
            .await
            .map_err(|_| Error::Unavailable("Cannot start the local signed preview."))?;
        Ok((reader, Some(credentials)))
    }

    pub(super) fn read(
        &self,
        runtime: RuntimeConfig,
        object: &ConditionalObject,
        limit: usize,
    ) -> Result<Value, Error> {
        metadata::capture(
            runtime,
            &self.context,
            BROKER,
            std::slice::from_ref(object),
            None,
            limit,
        )?
        .values(object)
    }

    /// The source Broker's order entry against the one a live change requires.
    /// The lab prepares its own entry, so its result cannot show a mismatch.
    pub(super) fn order_entry(&self, required: Option<u32>) -> Option<Value> {
        self.order
            .map(|current| json!({"current": current, "required": required, "matches": current == required}))
    }

    pub(super) fn order(&self, runtime: RuntimeConfig, topic: &str, ordered: bool, queues: u32) -> Result<(), Error> {
        metadata::prepare_order(runtime, &self.context, topic, ordered, queues)
    }

    fn render(&self, operation: &str, format: Format, mut data: Value, mut text: String) -> Result<i32, Error> {
        let output = match format {
            Format::Json => {
                data["sourceBroker"] = json!(self.broker);
                data["limits"] = json!(LIMITS);
                data["advisory"] = json!(self.advisory);
                render::poll(operation, "complete", 0, Some(&self.source), &Report::default(), data)?
            }
            Format::Table => {
                text.push_str(&format!(
                    "Source  {}  Broker {} only\n",
                    self.source.cluster, self.broker
                ));
                if self.advisory {
                    text.push_str("Advisory only for Java and legacy Brokers. The lab runs a Rust Broker.\n");
                }
                text.push_str(LIMITS);
                text.push('\n');
                text
            }
        };
        Ok(write_result(&output, 0))
    }

    pub(super) fn report(
        &self,
        format: Format,
        object: &str,
        topic: Option<&str>,
        mut data: Value,
    ) -> Result<i32, Error> {
        data["object"] = json!(object);
        data["rehearsed"] = json!(true);
        if let Some(topic) = topic {
            data["topic"] = json!(topic);
        }
        let mut text = format!("REHEARSED  {object}  local changes only\n");
        if let Some(topic) = topic {
            text.push_str(&format!("Topic   {topic}\n"));
        }
        if data["synthetic"] == true {
            text.push_str("Synthetic messages and positions. Queue numbers refer to the lab only.\n");
        }
        if let (Some(logger), Some(ttl)) = (data["logger"].as_str(), data["ttlSeconds"].as_u64()) {
            text.push_str(&format!(
                "Logger  {logger} for {ttl}s with a fresh local account and local baseline\n"
            ));
        }
        text.push_str(&format!("Before  {}\nAfter   {}\n", data["before"], data["after"]));
        if let Some(notice) = order_notice(&self.broker, &data["orderEntry"]) {
            text.push_str(&notice);
        }
        self.render("set", format, data, text)
    }
}

fn order_notice(broker: &str, entry: &Value) -> Option<String> {
    if entry["matches"] != false {
        return None;
    }
    let queues = |value: &Value| {
        value
            .as_u64()
            .map_or_else(|| "none".to_owned(), |n| format!("{n} queues"))
    };
    Some(format!(
        "BLOCKED  --apply would refuse this change on {broker}. Its source NameServer order entry does not match.\n\
         Order entry  {} now, {} required. Check updateOrderConf first.\n",
        queues(&entry["current"]),
        queues(&entry["required"])
    ))
}

pub(in crate::next) fn failure(format: Format, operation: &str, error: Error) -> i32 {
    render::failure(operation, format, error.code(), format_args!("{error} {LIMITS}"))
}

impl Lab {
    pub(in crate::next) fn run(&self, runtime: RuntimeConfig) -> Result<i32, Error> {
        Ok(self.serve(runtime).unwrap_or_else(|e| failure(self.output, "lab", e)))
    }

    fn serve(&self, runtime: RuntimeConfig) -> Result<i32, Error> {
        let first = self
            .from
            .first()
            .filter(|_| self.from.len() <= 64)
            .ok_or(Error::Usage("Supply 1 to 64 Topic or group addresses."))?;
        let mut objects = Vec::new();
        for address in &self.from {
            let object = operation::object(address)?;
            if objects.contains(&object) {
                return Err(Error::Usage("Specify each lab object once."));
            }
            objects.push(object);
        }
        let source = change::registered(
            first,
            self.context.clone(),
            self.context_file.clone(),
            self.cluster.clone(),
        )?;
        if self
            .from
            .iter()
            .any(|a| a.environment().is_some_and(|n| n != source.name()))
        {
            return Err(Error::Usage(
                "All --from addresses must use the same registered context.",
            ));
        }
        let broker = select(&source, self.broker.as_deref())?;
        let mut session = Session::start(runtime.clone(), &source, broker, &objects, None, self.max_calls, false)?;
        let path = session
            .file
            .to_str()
            .ok_or(Error::Unavailable("The lab path must be UTF-8."))?;
        let data = json!({"contextFile":path,"context":"lab","ready":true,
            "objects":self.from.iter().map(|a|a.object().to_string()).collect::<Vec<_>>()});
        let text = format!(
            "READY  1 NameServer + 1 Broker on loopback - metadata copied, no messages\nUse    rocketmq-rs ls topics --on lab: --context-file {path:?}\nCtrl+C discards this lab.\n"
        );
        with_local_runtime(runtime, |_| async {
            let stop = interrupt();
            tokio::pin!(stop);
            // Arm the signal before publishing READY, including in a pipeline.
            if futures::poll!(stop.as_mut()).is_ready() {
                return Ok(130);
            }
            session.worker.announce()?;
            let code = session.render("lab", self.output, data, text)?;
            if code != 0 {
                return Ok(code);
            }
            loop {
                tokio::select! {
                    _ = &mut stop => return Ok(0),
                    _ = tokio::time::sleep(Duration::from_millis(100)) => {
                        if session.worker.stopped()? {return Err(Error::Unavailable("The local lab worker stopped."));}
                    }
                }
            }
        })
        .map_err(|_| Error::Unavailable("The local lab runtime failed."))?
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_source_order_entry_is_reported_only_when_it_would_block_the_live_change() {
        for (current, required, text) in [
            (None, Some(8), "none now, 8 queues required"),
            (Some(4), Some(8), "4 queues now, 8 queues required"),
            (Some(4), None, "4 queues now, none required"),
        ] {
            let entry = json!({"current": current, "required": required, "matches": false});
            let notice = order_notice("broker-a", &entry).unwrap();
            assert!(notice.starts_with("BLOCKED  --apply would refuse this change on broker-a."));
            assert!(notice.contains(text) && notice.contains("updateOrderConf"), "{notice}");
            assert_eq!(notice.matches('\n').count(), 2);
        }
        let entry = json!({"current": 8, "required": 8, "matches": true});
        assert_eq!(order_notice("broker-a", &entry), None);
        // Other changes do not involve an order entry.
        assert_eq!(order_notice("broker-a", &Value::Null), None);
    }
}
