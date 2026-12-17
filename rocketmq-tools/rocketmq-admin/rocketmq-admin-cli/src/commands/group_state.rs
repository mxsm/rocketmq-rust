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

//! Keep the existing tables for live consumers. For empty queries project
//! only validated identifiers and typed evidence, never Broker error text.

use std::error::Error as _;
use std::fmt;

use rocketmq_admin_core::client_adapter::services::group_state::{GroupPresence, GroupQuery};
use rocketmq_error::{Error, Result};
use rocketmq_protocol::protocol::subscription::subscription_group_config::validate_subscription_group_name;

pub(super) enum Query {
    Progress,
    FilteredProgress,
    Connection,
}

#[derive(Debug)]
enum GroupFailure {
    Missing { group: String, masters: usize },
    Offline { group: String },
    Incomplete { broker: Option<String> },
}

impl fmt::Display for GroupFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("consumer group query has no usable data")
    }
}

impl std::error::Error for GroupFailure {}

pub(super) fn render<T>(query: Query, result: GroupQuery<T>, table: impl FnOnce(T)) -> Result<()> {
    let (group, presence) = match result {
        GroupQuery::Data(data) => {
            table(data);
            return Ok(());
        }
        GroupQuery::Empty { group, presence } => (group, presence),
    };
    validate_subscription_group_name(&group)
        .map_err(|_| crate::errors::argument_invalid("invalid consumer group name"))?;
    let group = group.to_string();
    match presence {
        GroupPresence::Present => match query {
            Query::Progress => crate::rocketmq_cli::write_local_output(
                format!("group {group} exists, no committed offsets yet\n").as_bytes(),
            ),
            Query::FilteredProgress => crate::rocketmq_cli::write_local_output(
                format!("group {group} exists, no offsets returned for this query\n").as_bytes(),
            ),
            Query::Connection => Err(Error::caused_by(
                &rocketmq_error::BROKER_QUERY_NOT_FOUND,
                GroupFailure::Offline { group },
            )),
        },
        GroupPresence::Missing { masters } => Err(Error::caused_by(
            &rocketmq_error::BROKER_SUBSCRIPTION_GROUP_NOT_FOUND,
            GroupFailure::Missing { group, masters },
        )),
        GroupPresence::Incomplete { broker } => {
            let broker = broker
                .filter(|name| {
                    !name.is_empty()
                        && name.len() <= 128
                        && name.bytes().all(|c| c.is_ascii_alphanumeric() || b"-_.".contains(&c))
                })
                .map(|s| s.to_string());
            Err(crate::errors::service_failed_by(
                "consumer_group_membership",
                GroupFailure::Incomplete { broker },
            ))
        }
    }
}

// Select only local evidence for the two group commands. The catalog still
// owns the exit code, and unrelated errors retain their usual projection.
pub(crate) fn diagnostic(error: &Error) -> Option<String> {
    Some(match error.source()?.downcast_ref::<GroupFailure>()? {
        GroupFailure::Missing { group, masters } => format!("group {group} does not exist on any of {masters} Brokers"),
        GroupFailure::Offline { group } => format!("no client of group {group} is online"),
        GroupFailure::Incomplete { broker: Some(broker) } => {
            format!("cannot tell whether the group exists: {broker} did not answer")
        }
        GroupFailure::Incomplete { broker: None } => {
            "cannot tell whether the group exists: incomplete master list".to_string()
        }
    })
}
