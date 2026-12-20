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

//! The NameServer order map that a conditional Topic change must match. Read
//! it here so that a review or rehearsal needs no mutation session.

use rocketmq_client_rust::RouteAdmin as _;

use super::{promote_to_admin_error, DoctorRequest, ReadAdminSession};
use crate::core::config_state::ConditionalObject;
use crate::core::topic::parse_order;
use crate::core::{AdminError, AdminResult};

const OPERATION: &str = "topic_order_entry";
const NAMESPACE: &str = "ORDER_TOPIC_CONFIG";

impl ReadAdminSession {
    /// Reads one registered Broker's queue count from the order map of
    /// `topic`. Returns `None` when the map has no entry for that Broker.
    ///
    /// # Errors
    /// Rejects an unregistered Broker, an invalid Topic, a failed read, and a
    /// map that a conditional change would refuse: malformed, or naming a
    /// Broker outside `context`. The error names none of its entries.
    pub async fn topic_order_entry(
        &mut self,
        context: &DoctorRequest,
        topic: &str,
        broker: &str,
    ) -> AdminResult<Option<u32>> {
        ConditionalObject::Topic(topic.to_owned()).validate()?;
        if context.master_address(broker).is_none() {
            return Err(AdminError::invalid_argument("broker", "not a registered Broker"));
        }
        self.ensure_open()?;
        // This capability reports an absent key as empty text.
        let value = self
            .inner
            .get_kv_config(NAMESPACE.into(), topic.into())
            .await
            .map_err(|source| promote_to_admin_error(OPERATION, source))?;
        let entries = parse_order((!value.is_empty()).then(|| value.to_string()))?;
        if entries.keys().any(|name| !context.pins().contains_key(name)) {
            return Err(AdminError::operation_failed(
                OPERATION,
                "the order map names an unregistered Broker",
            ));
        }
        Ok(entries.get(broker).copied())
    }
}

#[cfg(test)]
mod tests {
    use std::cell::{Cell, RefCell};
    use std::time::Duration;

    use rocketmq_protocol::code::request_code::RequestCode;
    use rocketmq_protocol::code::response_code::ResponseCode;
    use rocketmq_protocol::protocol::header::namesrv::kv_config_header::GetKVConfigResponseHeader;
    use rocketmq_protocol::protocol::RemotingCommand;
    use rocketmq_runtime::{RuntimeConfig, RuntimeOwner};
    use tokio::net::TcpListener;

    use super::super::{ClientRuntime, ClientRuntimeConfig, ReadAdminBuilder, TelemetryHandle};
    use super::*;
    use crate::test_server::serve;

    #[test]
    fn an_entry_is_read_for_one_registered_broker_and_bad_maps_are_refused() {
        let owner = RuntimeOwner::plan(RuntimeConfig::server_default("order-entry"))
            .unwrap()
            .build()
            .unwrap();
        let runtime = ClientRuntime::try_new(
            owner.root_context().component("client"),
            ClientRuntimeConfig::default(),
            TelemetryHandle::noop(),
        )
        .unwrap();
        owner.block_on(async {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let nameserver = listener.local_addr().unwrap().to_string();
            let masters = [("a", "127.0.0.1:1"), ("b", "127.0.0.1:2")].map(|(n, e)| (n.to_owned(), e.to_owned()));
            let pins =
                DoctorRequest::try_new(nameserver.clone(), "east".into(), "Orders".into(), masters.into()).unwrap();
            // None is the reply for a Topic without an order map.
            let map = RefCell::new(None);
            let calls = Cell::new(0);
            let respond = |command: &RemotingCommand| {
                assert_eq!(RequestCode::from(command.code()), RequestCode::GetKvConfig);
                assert_eq!(command.ext_field("namespace"), Some(NAMESPACE));
                assert_eq!(command.ext_field("key"), Some("Orders"));
                calls.set(calls.get() + 1);
                match *map.borrow() {
                    Some("denied") => RemotingCommand::create_response_command_with_code(ResponseCode::NoPermission),
                    Some(value) => {
                        let value = cheetah_string::CheetahString::from_static_str(value);
                        RemotingCommand::create_success_response_command_with_header(GetKVConfigResponseHeader::new(
                            Some(value),
                        ))
                    }
                    None => RemotingCommand::create_response_command_with_code(ResponseCode::QueryNotFound),
                }
            };
            let check = async {
                let mut reader = ReadAdminBuilder::new(runtime.clone())
                    .namesrv_addr(nameserver.clone())
                    .vip_channel_enabled(false)
                    .use_tls(false)
                    .build_and_start()
                    .await
                    .unwrap();
                for (value, expected) in [
                    (None, None),
                    (Some("a:8"), Some(8)),
                    (Some("b:3"), None),
                    (Some("a:4;b:3"), Some(4)),
                ] {
                    *map.borrow_mut() = value;
                    assert_eq!(
                        reader.topic_order_entry(&pins, "Orders", "a").await.unwrap(),
                        expected,
                        "{value:?}"
                    );
                }
                for value in ["a", "a:0", "a:4;a:4", "a:4;west-1:6", "denied"] {
                    *map.borrow_mut() = Some(value);
                    let error = reader.topic_order_entry(&pins, "Orders", "a").await.unwrap_err();
                    let text = error.to_string();
                    assert!(
                        !text.contains("west-1") && !text.contains("remote-secret-marker"),
                        "{text}"
                    );
                }
                // Invalid selections are rejected before the read.
                let before = calls.get();
                assert!(reader.topic_order_entry(&pins, "Orders", "c").await.is_err());
                assert!(reader.topic_order_entry(&pins, "bad topic", "a").await.is_err());
                assert_eq!(calls.get(), before);
                reader.shutdown().await;
            };
            tokio::select! {
                _ = serve(&listener, respond) => unreachable!(),
                _ = check => {}
                _ = tokio::time::sleep(Duration::from_secs(15)) => panic!("the read did not finish"),
            }
        });
        assert!(owner.block_on(runtime.shutdown()).is_healthy());
        assert!(owner.block_on(owner.shutdown_tasks()).is_healthy());
        assert!(owner.shutdown_background().is_healthy());
    }
}
