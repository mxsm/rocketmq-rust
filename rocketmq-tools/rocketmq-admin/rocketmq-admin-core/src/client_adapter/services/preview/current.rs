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

//! Bounded, read-only configuration lookups for previews and group diagnostics.

use cheetah_string::CheetahString;
use futures::{stream, StreamExt};
use rocketmq_client_rust::{ClientResult, ConsumerAdmin, DefaultMQAdminExt};
use rocketmq_protocol::protocol::body::subscription_group_wrapper::SubscriptionGroupWrapper;
use rocketmq_protocol::protocol::subscription::subscription_group_config::{
    validate_subscription_group_name, SubscriptionGroupConfig,
};

/// Only a successful, authoritative negative lookup establishes absence.
/// Failures deliberately retain no remote error text or configuration.
pub enum CurrentConfig<T> {
    Present(T),
    Missing,
    Unknown,
}

/// Configuration observed on one target before a full replacement.
pub struct BrokerPreview<T> {
    pub broker_addr: CheetahString,
    pub current: CurrentConfig<T>,
}

/// Bound the number of simultaneous metadata reads. Preserve write order
/// and keep a row for every broker, including failed reads.
pub(in crate::client_adapter::services) async fn read_brokers<T, F>(
    addresses: &[CheetahString],
    read: impl Fn(CheetahString) -> F,
) -> Vec<BrokerPreview<T>>
where
    F: std::future::Future<Output = CurrentConfig<T>>,
{
    stream::iter(addresses.iter().cloned())
        .map(|broker_addr| {
            let current = read(broker_addr.clone());
            async move {
                BrokerPreview {
                    broker_addr,
                    current: current.await,
                }
            }
        })
        .buffered(8)
        .collect()
        .await
}

/// Request 352 may create missing groups on a Java Broker. The complete
/// group list already includes each configuration, so never fall back to 352.
pub(in crate::client_adapter::services) async fn lookup_subscription_group(
    admin: &DefaultMQAdminExt,
    address: CheetahString,
    group: &CheetahString,
) -> CurrentConfig<SubscriptionGroupConfig> {
    listed_group(admin.get_all_subscription_group(address, 5_000).await, group)
}

fn listed_group(
    groups: ClientResult<SubscriptionGroupWrapper>,
    group: &CheetahString,
) -> CurrentConfig<SubscriptionGroupConfig> {
    let Ok(mut groups) = groups else {
        return CurrentConfig::Unknown;
    };
    if groups
        .subscription_group_table
        .iter()
        .any(|(key, config)| key != config.group_name() || validate_subscription_group_name(key).is_err())
    {
        return CurrentConfig::Unknown;
    }
    match groups.subscription_group_table.remove(group) {
        Some(config) => CurrentConfig::Present(config),
        None => CurrentConfig::Missing,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rocketmq_client_rust::ClientError;

    #[test]
    fn subscription_group_lookup_requires_a_complete_consistent_list() {
        let name = CheetahString::from("billing");
        let mut groups = SubscriptionGroupWrapper::default();
        assert!(matches!(
            listed_group(Ok(groups.clone()), &name),
            CurrentConfig::Missing
        ));
        assert!(matches!(
            listed_group(Err(ClientError::not_started()), &name),
            CurrentConfig::Unknown
        ));
        let mut malformed = SubscriptionGroupWrapper::default();
        malformed
            .subscription_group_table
            .insert("bad.group".into(), SubscriptionGroupConfig::new("bad.group".into()));
        assert!(matches!(listed_group(Ok(malformed), &name), CurrentConfig::Unknown));

        let mut config = SubscriptionGroupConfig::new(name.clone());
        config.set_retry_max_times(3);
        groups.subscription_group_table.insert(name.clone(), config.clone());
        assert!(matches!(
            listed_group(Ok(groups.clone()), &name),
            CurrentConfig::Present(config) if config.retry_max_times() == 3
        ));
        groups.subscription_group_table.clear();
        groups.subscription_group_table.insert("other".into(), config);
        assert!(matches!(
            listed_group(Ok(groups.clone()), &name),
            CurrentConfig::Unknown
        ));
        assert!(matches!(
            listed_group(Ok(groups), &"other".into()),
            CurrentConfig::Unknown
        ));
    }
}
