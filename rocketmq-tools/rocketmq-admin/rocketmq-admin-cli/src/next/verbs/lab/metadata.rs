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

//! The only boundary between the source read session and the disposable
//! worker. Keep names and allowlisted, typed settings. No clients, pins,
//! attribute keys, credentials or source versions survive capture.

mod legacy;
mod local;

use rocketmq_admin_core::core::config_state::{ConditionalObject as Object, ConditionalState as State};
use rocketmq_admin_core::core::supervised_mutation::BrokerMutationConfigState;
use rocketmq_admin_core::named_context::NamedContext;
use rocketmq_runtime::RuntimeConfig;
use serde_json::{Value, json};

use super::super::change::Inspection;
use crate::next::query::context_error;
use crate::next::reads::Error;
use crate::rocketmq_cli::with_preview_client;
pub(super) use local::prepare_order;

/// A Topic change that may depend on its NameServer order entry.
#[derive(Clone, Copy)]
pub(in crate::next) struct OrderCheck<'a> {
    pub(in crate::next) topic: &'a str,
    /// The change sets `order` itself, rather than only the write queue count.
    pub(in crate::next) sets_order: bool,
}

const SOURCE_ORDER: &str = "Could not verify the source NameServer order entries. --apply would refuse this change.";

#[derive(Default)]
pub(super) struct Metadata {
    rows: Vec<(Object, State)>,
    advisory: bool,
    /// The source Broker's order entry, when the caller asked for it.
    order: Option<Option<u32>>,
}

pub(super) fn capture(
    runtime: RuntimeConfig,
    source: &NamedContext,
    broker: &str,
    objects: &[Object],
    order: Option<OrderCheck<'_>>,
    limit: usize,
) -> Result<Metadata, Error> {
    let endpoint = source
        .request()
        .master_address(broker)
        .ok_or(Error::Usage("Choose one registered source Broker by logical name."))?;
    for object in objects {
        object
            .validate()
            .map_err(|_| Error::Usage("Invalid or protected lab object."))?;
    }
    with_preview_client(runtime, |client| async move {
        let (mut reader, _) = Box::pin(source.open(client.clone())).await.map_err(context_error)?;
        let result = async {
            // Identity checks the entire registered cluster. Only the selected
            // primary is eligible for any subsequent Broker read.
            let mut input = Inspection::open(client, source, &mut reader, limit).await?;
            let names = [broker.to_owned()];
            let mut tables = legacy::Tables::default();
            let mut metadata = Metadata::default();
            for object in objects {
                if metadata.find(object).is_some() {
                    continue;
                }
                let mut state = input
                    .read(&names, object)
                    .await?
                    .remove(broker)
                    .ok_or(Error::InventoryChanged)?
                    .state;
                if state == State::Unsupported {
                    state = tables.read(&mut input, broker, endpoint, object).await?;
                    metadata.advisory = true;
                }
                metadata.push(object.clone(), state)?;
            }
            if let Some(topic) = order.and_then(|check| metadata.ordered(check)) {
                input.scope.charge(1)?;
                let entry = input.reader.topic_order_entry(source.request(), topic, broker).await;
                metadata.order = Some(entry.map_err(|_| Error::Unavailable(SOURCE_ORDER))?);
            }
            Ok(metadata)
        }
        .await;
        Box::pin(reader.shutdown()).await;
        result
    })
    .map_err(|_| Error::Unavailable("Could not finish the source read session."))?
}

impl Metadata {
    fn push(&mut self, object: Object, mut state: State) -> Result<(), Error> {
        // Zero is a creation placeholder. Only the lab's own preflights
        // can issue versions authorizing changes to lab objects.
        match (&object, &mut state) {
            (Object::Topic(_), State::Topic { version, .. }) | (Object::Group(_), State::Group { version, .. }) => {
                *version = 0;
            }
            (Object::Broker, State::Broker(config)) => config.generation = 0,
            (Object::RequestMode { .. }, State::RequestMode(_)) => {}
            (_, State::Absent) => return Err(Error::Missing("Object not found on the selected Broker.")),
            (_, State::UnsupportedTopicType | State::StaticTopic) => {
                return Err(Error::Usage(
                    "Static or unsupported Topic types cannot be copied into a lab.",
                ));
            }
            _ => return Err(Error::Unavailable("Incomplete lab source metadata.")),
        }
        self.rows.push((object, state));
        Ok(())
    }

    fn find(&self, object: &Object) -> Option<&State> {
        self.rows.iter().find(|(key, _)| key == object).map(|(_, state)| state)
    }

    pub(super) fn advisory(&self) -> bool {
        self.advisory
    }

    pub(super) fn order(&self) -> Option<Option<u32>> {
        self.order
    }

    /// A queue count alone concerns the order map only on an ordered Topic.
    fn ordered<'a>(&self, check: OrderCheck<'a>) -> Option<&'a str> {
        let current = match self.find(&Object::Topic(check.topic.to_owned())) {
            Some(State::Topic { config, .. }) => config.order,
            _ => false,
        };
        (check.sets_order || current).then_some(check.topic)
    }

    pub(super) fn broker(&self) -> Option<BrokerMutationConfigState> {
        match self.find(&Object::Broker) {
            Some(State::Broker(config)) => Some(*config),
            _ => None,
        }
    }

    /// Compare all supported fields, including fields omitted from the patch.
    /// An unset request mode is distinct from an explicit PULL/0 override.
    pub(super) fn values(&self, object: &Object) -> Result<Value, Error> {
        Ok(match self.find(object) {
            Some(State::Topic { config, .. }) => json!({
                "read-queues": config.read_queue_nums,
                "write-queues": config.write_queue_nums,
                "perm": config.perm,
                "order": config.order,
                "message-type": config.message_type,
            }),
            Some(State::Group { config, .. }) => json!({
                "consume-enable": config.consume_enable,
                "consume-from-min-enable": config.consume_from_min_enable,
                "consume-broadcast-enable": config.consume_broadcast_enable,
                "consume-message-orderly": config.consume_message_orderly,
                "retry-queues": config.retry_queue_nums,
                "retry-max-times": config.retry_max_times,
                "broker-id": config.broker_id,
                "which-broker-when-consume-slowly": config.which_broker_when_consume_slowly,
                "notify-consumer-ids-changed-enable": config.notify_consumer_ids_changed_enable,
                "group-sys-flag": config.group_sys_flag,
                "consume-timeout-minutes": config.consume_timeout_minute,
            }),
            Some(State::Broker(config)) => json!({
                "auto-create-topic-enable": config.auto_create_topic_enable,
                "auto-create-subscription-group": config.auto_create_subscription_group,
                "broker-permission": config.broker_permission,
                "default-topic-queues": config.default_topic_queue_nums,
                "message-index-enable": config.message_index_enable,
                "trace-topic-enable": config.trace_topic_enable,
            }),
            Some(State::RequestMode(Some(config))) => json!({
                "mode": config.mode,
                "pop-share-queue-num": config.pop_share_queue_num,
            }),
            Some(State::RequestMode(None)) => Value::Null,
            _ => return Err(Error::Missing("Requested configuration was not captured.")),
        })
    }
}

#[cfg(test)]
mod tests;
