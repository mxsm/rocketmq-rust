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

//! Keep replacement updates wire-compatible while surfacing omitted fields before the first write.
use std::fmt::Display;
use std::net::SocketAddr;

use rocketmq_admin_core::client_adapter::ClientRuntime;
use rocketmq_admin_core::client_adapter::services::{BrokerPreview, CurrentConfig};
use rocketmq_admin_core::core::broker::is_logical_broker_name;
use rocketmq_error::Result as CanonicalResult;

use crate::ui::prompt::confirm_with_warning;

#[derive(Default)]
pub(super) struct Resets(String);

impl Resets {
    pub(super) fn omitted<T: PartialEq + Display>(
        &mut self,
        name: &'static str,
        supplied: bool,
        current: T,
        target: T,
    ) {
        if !supplied && current != target {
            self.0.push_str(&format!("  {name:<28} {current} -> {target}\n"));
        }
    }
}

fn warnings<T>(
    command: &'static str,
    brokers: &[BrokerPreview<T>],
    without_master: &[String],
    compare: impl Fn(&T, &mut Resets),
) -> String {
    let mut warning = String::new();
    for name in without_master {
        // A NameServer may return any text as a name.
        let name = if is_logical_broker_name(name) { name } else { "a Broker" };
        warning.push_str(&format!(
            "WARNING  {command} will not change {name}, because it has no registered master. Run the command again \
             after its master returns.\n"
        ));
    }
    for (index, broker) in brokers.iter().enumerate() {
        // A malformed endpoint may contain user-provided text. Only show parsed addresses.
        let target = broker
            .broker_addr
            .parse::<SocketAddr>()
            .map_or_else(|_| format!("Broker #{}", index + 1), |address| address.to_string());
        match &broker.current {
            CurrentConfig::Missing => {}
            CurrentConfig::Unknown => warning.push_str(&format!(
                "WARNING  {command} could not read the current configuration on {target}. Its values are unknown. \
                 Fields not given will use defaults.\n"
            )),
            CurrentConfig::Present(current) => {
                let mut resets = Resets::default();
                compare(current, &mut resets);
                if !resets.0.is_empty() {
                    warning.push_str(&format!(
                        "WARNING  {command} replaces the whole configuration. Not given, but will change on {target}:\n{}",
                        resets.0
                    ));
                }
            }
        }
    }
    warning
}

pub(super) async fn confirm_update<T>(
    runtime: &ClientRuntime,
    command: &'static str,
    brokers: &[BrokerPreview<T>],
    without_master: &[String],
    yes: bool,
    compare: impl Fn(&T, &mut Resets),
) -> CanonicalResult<bool> {
    let warning = warnings(command, brokers, without_master, compare);
    if warning.is_empty() {
        return Ok(true);
    }
    confirm_with_warning(runtime, warning, format!("Continue with {command}?"), yes).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_target_is_checked_without_echoing_malformed_endpoints() {
        let brokers = [
            BrokerPreview {
                broker_addr: "127.0.0.1:1010".into(),
                current: CurrentConfig::Present(4),
            },
            BrokerPreview {
                broker_addr: "unsafe-marker\n".into(),
                current: CurrentConfig::Unknown,
            },
            BrokerPreview {
                broker_addr: "127.0.0.1:3030".into(),
                current: CurrentConfig::Missing,
            },
            BrokerPreview {
                broker_addr: "127.0.0.1:4040".into(),
                current: CurrentConfig::Present(8),
            },
        ];
        let without_master = ["broker-b".to_owned(), "unsafe-marker\n".to_owned()];
        let warning = warnings("updateTopic", &brokers, &without_master, |current, changes| {
            changes.omitted("read-queue-nums", false, *current, 8);
        });
        assert_eq!(warning.matches("WARNING").count(), 4);
        assert!(warning.contains("will not change broker-b,"));
        assert!(warning.contains("127.0.0.1:1010"));
        assert!(warning.contains("4 -> 8"));
        assert!(warning.contains("Broker #2"));
        assert!(warning.contains("unknown"));
        assert!(!warning.contains("unsafe-marker"));
        assert!(!warning.contains("3030"));
        assert!(!warning.contains("4040"));
    }
}
