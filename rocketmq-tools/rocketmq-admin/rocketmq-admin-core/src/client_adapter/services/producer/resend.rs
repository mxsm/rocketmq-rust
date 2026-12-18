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

use std::net::SocketAddr;
use std::sync::Arc;

use rocketmq_client_rust::{ClientConfig, ClientResult, ClientRuntime, SendResult, SendStatus};
use rocketmq_error::SharedError;
use rocketmq_model::common::message::message_single::Message;
use rocketmq_model::common::message::MessageConst;
use rocketmq_model::message::{MessageQueue, StoredMessage, SystemKey, UserKey};
use rocketmq_protocol::code::request_code::RequestCode;
use rocketmq_protocol::protocol::RemotingCommand;
use rocketmq_runtime::common::time_utils::current_millis;
use rocketmq_transport::api::RPCHook;

use super::{build_producer, trim_required_cheetah, ProducerService, SendMessageResult};
use crate::client_adapter::services::errors;
use crate::core::security::AdminCredentials;
use rocketmq_error::Result as CanonicalResult;

const RESEND_GROUP: &str = "ReSendMsgById";

// A producer resolves the queue's broker name again on a route refresh.
// Bind delivery to the selected master's socket at the transport boundary.
struct ResendGuard {
    master: SocketAddr,
    inner: Option<Arc<dyn RPCHook>>,
}

impl RPCHook for ResendGuard {
    fn do_before_request(&self, remote: SocketAddr, request: &mut RemotingCommand) -> Result<(), SharedError> {
        let canonical = |mut addr: SocketAddr| {
            addr.set_ip(addr.ip().to_canonical());
            addr
        };
        // Only discovery and producer lifecycle RPCs can go to other peers.
        if canonical(remote) != canonical(self.master)
            && !matches!(
                RequestCode::from(request.code()),
                RequestCode::GetRouteinfoByTopic | RequestCode::HeartBeat | RequestCode::UnregisterClient
            )
        {
            return Err(Arc::new(errors::broker_operation_failed(
                "resend_message",
                "destination outside selected route",
            )));
        }
        if let Some(hook) = &self.inner {
            hook.do_before_request(remote, request)?;
        }
        Ok(())
    }

    fn do_after_response(
        &self,
        remote: SocketAddr,
        request: &RemotingCommand,
        response: &mut RemotingCommand,
    ) -> Result<(), SharedError> {
        if let Some(hook) = &self.inner {
            hook.do_after_response(remote, request, response)?;
        }
        Ok(())
    }
}

impl ProducerService {
    /// One explicit resend gets one send attempt, even if the acknowledgement is lost.
    pub(in crate::client_adapter::services) async fn resend_stored_message_with_credentials(
        message: &StoredMessage,
        logical_queue: Option<&str>,
        unit_name: Option<&str>,
        namesrv_addr: Option<&str>,
        target: Option<(MessageQueue, SocketAddr)>,
        credentials: Option<AdminCredentials>,
        client_runtime: Arc<ClientRuntime>,
    ) -> CanonicalResult<SendMessageResult> {
        if target
            .as_ref()
            .is_some_and(|(queue, _)| queue.topic() != message.topic())
        {
            return Err(errors::admin_validation_failed(
                "topic",
                "resend target does not match stored topic",
            ));
        }
        let outgoing = resend_message(message, logical_queue)?;
        let mut config = resend_config(unit_name)?;
        if target.is_some() {
            config.set_vip_channel_enabled(false);
        }
        let mut producer = build_producer(
            client_runtime,
            credentials,
            RESEND_GROUP.to_owned(),
            Some(config),
            namesrv_addr,
        )?;
        if let Some((_, master)) = &target {
            producer.set_rpc_hook(Arc::new(ResendGuard {
                master: *master,
                inner: producer.rpc_hook(),
            }));
        }
        producer.set_retry_times_when_send_failed(0);
        producer.set_retry_another_broker_when_not_store_ok(false);

        let result = async {
            producer
                .start()
                .await
                .map_err(|error| errors::admin_response_failed_by("start_producer", error))?;
            let receipt = match target {
                Some((queue, _)) => producer.send_to_queue(outgoing, queue).await,
                None => producer.send(outgoing).await,
            };
            acknowledged_send(receipt)
        }
        .await;
        producer.shutdown().await;
        result
    }
}

fn resend_config(unit_name: Option<&str>) -> CanonicalResult<ClientConfig> {
    let mut config = ClientConfig::default();
    config.set_instance_name(format!("{RESEND_GROUP}_{}", current_millis()).into());
    if let Some(unit) = unit_name {
        config.set_unit_name(trim_required_cheetah("unitName", unit)?);
    }
    Ok(config)
}

fn resend_message(source: &StoredMessage, logical_queue: Option<&str>) -> CanonicalResult<Message> {
    let body = source
        .body()
        .ok_or_else(|| errors::broker_operation_failed("resend_message", "stored body unavailable"))?;
    let mut builder = Message::builder()
        .topic(source.topic().clone())
        .body(body.clone())
        .flag_bits(source.flag());

    // The producer sends to the verified physical parent. Rebuild the selected
    // dispatch target only, never the list of siblings or stored queue offsets.
    let lite_topic = source.property(MessageConst::PROPERTY_LITE_TOPIC);
    if let Some(queue) = logical_queue {
        builder = builder.property(SystemKey::InnerMultiDispatch, queue);
    } else if lite_topic.is_some() || source.property(SystemKey::InnerMultiDispatch).is_some() {
        return Err(errors::admin_validation_failed(
            "topic",
            "choose one logical queue for resend",
        ));
    }

    // A resend needs a fresh ID and delivery metadata.
    if let Some(tags) = source.tags() {
        builder = builder.tags(tags);
    }
    if let Some(keys) = source.keys() {
        builder = builder.key(keys);
    }
    for (key, value) in source.properties().iter() {
        if UserKey::is_reserved(key)
            || key.starts_with(MessageConst::PROPERTY_TRANSIENT_PREFIX)
            || matches!(key, "TRANSACTION_PREPARED" | "TRANSACTION_STATE")
        {
            continue;
        }
        builder = builder
            .raw_property(key, value)
            .map_err(|error| errors::admin_validation_failed_by("message", error))?;
    }
    let mut message = builder
        .build()
        .map_err(|error| errors::admin_validation_failed_by("message", error))?;
    if let Some(child) = lite_topic {
        message
            .put_property(MessageConst::PROPERTY_LITE_TOPIC, child)
            .map_err(|error| errors::admin_validation_failed_by("message", error))?;
    }
    Ok(message)
}

fn acknowledged_send(result: ClientResult<Option<SendResult>>) -> CanonicalResult<SendMessageResult> {
    let result = result.map_err(|error| errors::mutation_error("resend_message", error))?;
    if result
        .as_ref()
        .is_none_or(|receipt| receipt.send_status != SendStatus::SendOk)
    {
        return Err(errors::broker_operation_failed(
            "resend_message",
            "missing successful acknowledgement",
        ));
    }
    Ok(ProducerService::send_message_result(result))
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::*;

    #[test]
    fn scoped_resend_checks_the_actual_peer_after_route_refresh() {
        let master = "127.0.0.1:10911".parse().unwrap();
        let hook = ResendGuard { master, inner: None };
        let mapped = "[::ffff:127.0.0.1]:10911".parse().unwrap();
        let other = "127.0.0.2:10911".parse().unwrap();
        let wrong_port = "127.0.0.1:10912".parse().unwrap();
        for code in [
            RequestCode::SendMessage,
            RequestCode::SendMessageV2,
            RequestCode::SendBatchMessage,
            RequestCode::SendReplyMessage,
            RequestCode::SendReplyMessageV2,
        ] {
            let mut request = RemotingCommand::default().set_code(code);
            hook.do_before_request(master, &mut request).unwrap();
            hook.do_before_request(mapped, &mut request).unwrap();
            assert!(hook.do_before_request(other, &mut request).is_err());
            assert!(hook.do_before_request(wrong_port, &mut request).is_err());
        }
    }

    #[test]
    fn scoped_resend_delegates_admitted_requests_and_responses_only() {
        struct Inner;
        impl RPCHook for Inner {
            fn do_before_request(&self, _: SocketAddr, request: &mut RemotingCommand) -> Result<(), SharedError> {
                request.add_ext_field("before", "called");
                Ok(())
            }

            fn do_after_response(
                &self,
                _: SocketAddr,
                _: &RemotingCommand,
                response: &mut RemotingCommand,
            ) -> Result<(), SharedError> {
                response.add_ext_field("after", "called");
                Ok(())
            }
        }

        let master = "[::ffff:127.0.0.1]:10911".parse().unwrap();
        let broker = "127.0.0.1:10911".parse().unwrap();
        let namesrv = "127.0.0.1:9876".parse().unwrap();
        let hook = ResendGuard {
            master,
            inner: Some(Arc::new(Inner)),
        };
        for (addr, code) in [
            (namesrv, RequestCode::GetRouteinfoByTopic),
            (broker, RequestCode::SendMessageV2),
        ] {
            let mut request = RemotingCommand::default().set_code(code);
            let mut response = RemotingCommand::default();
            hook.do_before_request(addr, &mut request).unwrap();
            assert_eq!(request.ext_field("before"), Some("called"));
            hook.do_after_response(addr, &request, &mut response).unwrap();
            assert_eq!(response.ext_field("after"), Some("called"));
        }
        let mut rejected = RemotingCommand::default().set_code(RequestCode::SendMessage);
        assert!(hook.do_before_request(namesrv, &mut rejected).is_err());
        assert_eq!(rejected.ext_field("before"), None);
    }

    #[test]
    fn resend_preserves_binary_content_and_user_fields_without_reusing_broker_metadata() {
        let mut source = StoredMessage {
            topic: "Orders".into(),
            body: Some(Bytes::from_static(b"\x00\xff\x80  \n")),
            ..StoredMessage::default()
        };
        source.meta.flag = 0x1234;
        source.properties.set(SystemKey::Tags, "created").unwrap();
        source.properties.set(SystemKey::Keys, "a b").unwrap();
        source.properties.set("tenant", "blue").unwrap();
        for key in [
            SystemKey::UniqueClientMsgId,
            SystemKey::TransactionPrepared,
            SystemKey::TransactionId,
            SystemKey::RealTopic,
            SystemKey::RealQueueId,
            SystemKey::DelayTimeLevel,
            SystemKey::DeliverTimeMs,
            SystemKey::TimerDeliveryToken,
            SystemKey::RetryTopic,
            SystemKey::ProducerGroup,
            SystemKey::OriginMessageId,
        ] {
            source.properties.set(key, "old").unwrap();
        }
        source.properties.set(SystemKey::WaitStoreMsgOk, "false").unwrap();
        source.properties.set("TRANSACTION_PREPARED", "true").unwrap();
        source.properties.set("TRANSACTION_STATE", "old").unwrap();
        source.properties.set("__RMQ.TRANSIENT.ROUTE", "old").unwrap();

        let outgoing = resend_message(&source, None).unwrap();
        assert_eq!(outgoing.topic(), source.topic());
        assert_eq!(outgoing.body(), source.body);
        assert_eq!(outgoing.flag(), source.flag());
        assert_eq!(outgoing.tags(), Some("created"));
        assert_eq!(outgoing.properties().get(SystemKey::Keys), Some("a b"));
        assert_eq!(outgoing.property("tenant"), Some("blue"));
        assert_eq!(outgoing.properties().get(SystemKey::WaitStoreMsgOk), Some("true"));
        assert_eq!(outgoing.properties().iter().count(), 4);
        assert_eq!(source.property(SystemKey::UniqueClientMsgId), Some("old"));
    }

    #[test]
    fn resend_rejects_a_body_skipped_by_the_decoder() {
        let source = StoredMessage {
            topic: "Orders".into(),
            ..StoredMessage::default()
        };
        assert!(resend_message(&source, None).is_err());
    }

    #[test]
    fn resend_unit_changes_the_producer_client_id() {
        let configured = resend_config(Some("west")).unwrap();
        assert_eq!(configured.get_unit_name().map(|unit| unit.as_str()), Some("west"));
        assert!(configured.build_mq_client_id().split('@').any(|part| part == "west"));
        assert!(resend_config(None).unwrap().get_unit_name().is_none());
        assert!(resend_config(Some("  ")).is_err());
    }

    #[test]
    fn resend_preserves_typed_permission_denials_without_broker_remarks() {
        for denied in errors::permission_tests::denied_responses() {
            errors::permission_tests::assert_denied(&acknowledged_send(Err(denied)).unwrap_err());
        }
    }

    #[test]
    fn resend_needs_a_successful_broker_acknowledgement() {
        assert!(acknowledged_send(Ok(None)).is_err());
        for status in [
            SendStatus::FlushDiskTimeout,
            SendStatus::FlushSlaveTimeout,
            SendStatus::SlaveNotAvailable,
        ] {
            let result = SendResult {
                send_status: status,
                ..SendResult::default()
            };
            assert!(acknowledged_send(Ok(Some(result))).is_err());
        }

        let result = SendResult::new(
            SendStatus::SendOk,
            Some("new-id".into()),
            None,
            Some(MessageQueue::from_parts("Orders", "broker-a", 2)),
            1,
        );
        let receipt = acknowledged_send(Ok(Some(result))).unwrap();
        assert_eq!(receipt.row.send_status, "SEND_OK");
        assert_eq!(receipt.row.broker_name, "broker-a");
        assert_eq!(receipt.row.queue_id, "2");
        assert_eq!(receipt.row.msg_id, "new-id");
    }
}
