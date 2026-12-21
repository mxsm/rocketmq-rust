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

//! Static topic commands query only the approved masters, including owners
//! of existing queues. A missing topic is valid only on a new destination.
use std::collections::HashMap;
use std::sync::Mutex;

use cheetah_string::CheetahString;
use rocketmq_client_rust::{DefaultMQAdminExt, TopicAdmin as _};
use rocketmq_protocol::code::response_code::ResponseCode;
use rocketmq_protocol::protocol::static_topic::topic_config_and_queue_mapping::TopicConfigAndQueueMapping;
use rocketmq_protocol::protocol::RemotingCommand;

use super::{OperatorScope, OperatorTarget, Step};
use crate::client_adapter::services::errors;

struct Master {
    name: CheetahString,
    address: CheetahString,
    existing: bool,
}

pub(in crate::client_adapter::services) struct StaticMappings {
    masters: Vec<Master>,
    reply: Mutex<Option<TopicConfigAndQueueMapping>>,
}

impl StaticMappings {
    pub(super) fn new(scope: &OperatorScope, step: &Step) -> Self {
        let masters = scope
            .masters
            .iter()
            .filter(|(name, _)| step.targets.contains(&OperatorTarget::Master(name.to_string())))
            .map(|(name, addr)| Master {
                name: name.as_str().into(),
                address: addr.as_str().into(),
                existing: scope.queue_counts(name).is_some(),
            })
            .collect();
        Self {
            masters,
            reply: Mutex::new(None),
        }
    }

    // TopicAdmin requests logical metadata but returns only TopicConfig.
    // Retain mappingDetail from that same signed response. Reads are serial
    // and the broker, topic and config must match before consuming a reply.
    pub(super) fn observe(&self, response: &RemotingCommand) {
        if let Ok(mut slot) = self.reply.lock() {
            *slot = response
                .get_body()
                .and_then(|body| serde_json::from_slice(body.as_ref()).ok());
        }
    }

    pub(in crate::client_adapter::services) async fn read(
        &self,
        admin: &DefaultMQAdminExt,
        topic: &CheetahString,
    ) -> rocketmq_error::Result<HashMap<CheetahString, TopicConfigAndQueueMapping>> {
        let invalid = || errors::admin_validation_failed("topic", "static topic mapping or ownership changed");
        let mut result = HashMap::new();
        if self.masters.is_empty() {
            return Err(invalid());
        }
        for master in &self.masters {
            self.reply.lock().map_err(|_| invalid())?.take();
            match admin.examine_topic_config(master.address.clone(), topic.clone()).await {
                Err(error)
                    if !master.existing
                        && errors::mutation_response_code(&error) == Some(ResponseCode::TopicNotExist) =>
                {
                    continue
                }
                Err(error) => return Err(errors::mutation_error("static_topic", error)),
                Ok(config) => {
                    let mapping = self.reply.lock().map_err(|_| invalid())?.take().ok_or_else(invalid)?;
                    let detail = mapping.topic_queue_mapping_detail.as_ref().ok_or_else(invalid)?;
                    let info = &detail.topic_queue_mapping_info;
                    if !master.existing
                        || config.topic_name.as_ref() != Some(topic)
                        || mapping.topic_config != config
                        || info.topic.as_ref() != Some(topic)
                        || info.bname.as_ref() != Some(&master.name)
                    {
                        return Err(invalid());
                    }
                    result.insert(master.name.clone(), mapping);
                }
            }
        }
        Ok(result)
    }
}
