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

//! A temporary logger override is scoped to a single registered primary.
//! Its review binds the observed identity without retaining the filter,
//! the Broker address or the operation holder.

use rocketmq_admin_core::core::broker::{BrokerLogLevel, is_logical_broker_name};
use rocketmq_admin_core::core::supervised_operation::BrokerLogFilterOverride;

use super::*;

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::next) struct LogLevelAction {
    pub(in crate::next) broker: String,
    pub(in crate::next) logger: String,
    pub(in crate::next) current: Option<BrokerLogLevel>,
    pub(in crate::next) level: BrokerLogLevel,
    pub(in crate::next) ttl_seconds: u32,
    pub(in crate::next) identity: String,
}

impl LogLevelAction {
    pub(super) fn valid(&self, review: &Review) -> bool {
        is_logical_broker_name(&self.broker)
            && review.object == format!("broker/{}", self.broker)
            && review.brokers.len() == 1
            && review
                .brokers
                .get(&self.broker)
                .is_some_and(|row| row.fields.is_empty())
            && self.identity.len() == 64
            && self
                .identity
                .bytes()
                .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
            && BrokerLogFilterOverride::try_new(&self.logger, self.level, self.ttl_seconds).is_ok()
    }
}

impl RecordedPlan {
    pub(in crate::next) fn log_level(context: &NamedContext, action: LogLevelAction) -> Result<Self, Error> {
        if context.request().master_address(&action.broker).is_none() {
            return Err(Error::InventoryChanged);
        }
        let primary = BrokerChange {
            fields: BTreeMap::new(),
            blocked: None,
        };
        let review = Review {
            environment: context.name().into(),
            cluster: context.request().cluster().into(),
            object: format!("broker/{}", action.broker),
            mode_topic: None,
            brokers: BTreeMap::from([(action.broker.clone(), primary)]),
            action: Some(Action::LogLevel(Box::new(action))),
            binding: None,
            unsupported_fields: false,
            undo: Undo::Unavailable,
        };
        let saved = Self {
            digest: Digest::of(&review)?.full().to_owned(),
            review,
            versions: BTreeMap::new(),
            group_attribute_keys: BTreeMap::new(),
            pins: pins(context),
        };
        saved
            .valid()
            .then_some(saved)
            .ok_or(Error::Unavailable("The temporary log level review is inconsistent."))
    }

    pub(in crate::next) fn log_level_action(&self) -> Option<&LogLevelAction> {
        match &self.review.action {
            Some(Action::LogLevel(action)) => Some(action),
            _ => None,
        }
    }
}
