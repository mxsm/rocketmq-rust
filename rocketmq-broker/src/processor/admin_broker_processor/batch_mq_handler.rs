// Copyright 2023 The RocketMQ Rust Authors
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

use std::collections::HashMap;
use std::collections::HashSet;
use std::time::Duration;

use bytes::Bytes;
use rocketmq_model::common::message::message_queue::MessageQueue;
use rocketmq_protocol::code::request_code::RequestCode;
use rocketmq_protocol::protocol::body::request::lock_batch_request_body::LockBatchRequestBody;
use rocketmq_protocol::protocol::body::response::lock_batch_response_body::LockBatchResponseBody;
use rocketmq_protocol::protocol::body::unlock_batch_request_body::UnlockBatchRequestBody;
use rocketmq_protocol::protocol::remoting_command::RemotingCommand;
use rocketmq_protocol::protocol::RemotingDeserializable;
use rocketmq_protocol::protocol::RemotingSerializable;
use rocketmq_store::BrokerAdminStore;
use tokio::time::timeout;
use tracing::warn;

use crate::broker::broker_admin_runtime::BrokerAdminRuntime;

pub(super) struct BatchMqHandler;

impl BatchMqHandler {
    pub(super) const fn new() -> Self {
        Self
    }

    pub async fn lock_batch_mq<MS: BrokerAdminStore>(
        &self,
        broker_runtime_inner: &BrokerAdminRuntime<MS>,
        _request_code: RequestCode,
        request: &mut RemotingCommand,
    ) -> crate::broker_error::BrokerResult<Option<RemotingCommand>> {
        let Some(body) = request.get_body() else {
            return Err(crate::broker_error::invalid_argument(
                "lockBatchMQ request body is required",
            ));
        };
        let mut request_body = LockBatchRequestBody::decode(body)
            .map_err(|error| crate::broker_error::request_body_source("LOCK_BATCH_MQ", error))?;
        let mut lock_ok_mqset = HashSet::new();
        let (Some(consumer_group), Some(client_id)) =
            (request_body.consumer_group.as_ref(), request_body.client_id.as_ref())
        else {
            return Err(crate::broker_error::invalid_argument(
                "lockBatchMQ consumerGroup and clientId are required",
            ));
        };
        let self_lock_okmqset = broker_runtime_inner.rebalance_lock_manager().try_lock_batch(
            consumer_group,
            &request_body.mq_set,
            client_id,
        );
        if request_body.only_this_broker || !broker_runtime_inner.broker_config().lock_in_strict_mode {
            lock_ok_mqset = self_lock_okmqset;
        } else {
            let replica_size = broker_runtime_inner.message_store_config().total_replicas;
            let quorum = replica_size / 2 + 1;
            if quorum <= 1 {
                lock_ok_mqset = self_lock_okmqset;
            } else {
                let mut mq_lock_map = HashMap::with_capacity(32);
                for mq in self_lock_okmqset.iter() {
                    *mq_lock_map.entry(mq.clone()).or_insert(0) += 1;
                }
                let mut addr_map = HashMap::with_capacity(8);
                addr_map.extend(broker_runtime_inner.broker_member_group().broker_addrs.clone());
                addr_map.remove(&broker_runtime_inner.broker_config().broker_identity.broker_id);

                restrict_to_locally_locked(&mut request_body, self_lock_okmqset);
                let request_body = Bytes::from(request_body.encode().expect("lockBatchMQ encode error"));
                let broker_outer_api = broker_runtime_inner.broker_outer_api().clone();
                let futures = addr_map.into_values().map(|broker_addr| {
                    let broker_outer_api = broker_outer_api.clone();
                    let request_body_cloned = request_body.clone();
                    async move {
                        (
                            broker_addr.clone(),
                            broker_outer_api
                                .lock_batch_mq_async(&broker_addr, request_body_cloned, 1000)
                                .await,
                        )
                    }
                });

                if let Ok(results) = timeout(Duration::from_secs(2), futures::future::join_all(futures)).await {
                    for (broker_addr, result) in results {
                        match result {
                            Ok(lock_ok_mqs) => {
                                for mq in lock_ok_mqs {
                                    *mq_lock_map.entry(mq).or_insert(0) += 1;
                                }
                            }
                            Err(e) => {
                                warn!("lockBatchMQAsync failed on {}, {:?}", broker_addr, e);
                            }
                        }
                    }
                }

                for (mq, count) in &mq_lock_map {
                    if *count >= quorum {
                        lock_ok_mqset.insert(mq.clone());
                    }
                }
            }
        }
        let response_body = LockBatchResponseBody {
            lock_ok_mq_set: lock_ok_mqset,
        };
        Ok(Some(
            RemotingCommand::create_success_response_command()
                .set_body(response_body.encode().expect("lockBatchMQ encode error")),
        ))
    }

    pub async fn unlock_batch_mq<MS: BrokerAdminStore>(
        &self,
        broker_runtime_inner: &BrokerAdminRuntime<MS>,
        _request_code: RequestCode,
        request: &mut RemotingCommand,
    ) -> crate::broker_error::BrokerResult<Option<RemotingCommand>> {
        let Some(body) = request.get_body() else {
            return Err(crate::broker_error::invalid_argument(
                "unlockBatchMQ request body is required",
            ));
        };
        let mut request_body = UnlockBatchRequestBody::decode(body)
            .map_err(|error| crate::broker_error::request_body_source("UNLOCK_BATCH_MQ", error))?;
        if request_body.only_this_broker || !broker_runtime_inner.broker_config().lock_in_strict_mode {
            let (Some(consumer_group), Some(client_id)) =
                (request_body.consumer_group.as_ref(), request_body.client_id.as_ref())
            else {
                return Err(crate::broker_error::invalid_argument(
                    "unlockBatchMQ consumerGroup and clientId are required",
                ));
            };
            broker_runtime_inner
                .rebalance_lock_manager()
                .unlock_batch(consumer_group, &request_body.mq_set, client_id);
        } else {
            request_body.only_this_broker = true;
            let request_body = Bytes::from(request_body.encode().expect("unlockBatchMQ encode error"));
            for broker_addr in broker_runtime_inner.broker_member_group().broker_addrs.values() {
                match broker_runtime_inner
                    .broker_outer_api()
                    .unlock_batch_mq_async(broker_addr, request_body.clone(), 1000)
                    .await
                {
                    Ok(_) => {}
                    Err(e) => {
                        warn!("unlockBatchMQ exception on {}, {}", broker_addr, e);
                    }
                }
            }
        }
        Ok(Some(RemotingCommand::create_success_response_command()))
    }
}

/// Narrows a strict-mode lock request to the queues this broker has just locked before it is sent
/// to the replicas. A queue that another client holds here must not reach the quorum through the
/// replicas alone.
fn restrict_to_locally_locked(request_body: &mut LockBatchRequestBody, locked: HashSet<MessageQueue>) {
    request_body.only_this_broker = true;
    request_body.mq_set = locked;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn replicas_are_only_asked_for_the_queues_locked_on_this_broker() {
        let held_by_another_client = MessageQueue::from_parts("topic-a", "broker-a", 0);
        let locked_here = MessageQueue::from_parts("topic-a", "broker-a", 1);
        let mut request_body = LockBatchRequestBody {
            consumer_group: Some("group-a".into()),
            client_id: Some("client-a".into()),
            only_this_broker: false,
            mq_set: HashSet::from([held_by_another_client, locked_here.clone()]),
        };

        restrict_to_locally_locked(&mut request_body, HashSet::from([locked_here.clone()]));

        assert!(request_body.only_this_broker);
        assert_eq!(request_body.mq_set, HashSet::from([locked_here]));
        assert_eq!(request_body.client_id.as_deref(), Some("client-a"));
    }
}
