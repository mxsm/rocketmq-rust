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

use std::time::Duration;
use std::time::Instant;

use bytes::Bytes;
use rocketmq_error::SharedError;
use rocketmq_model::utils::crc32_utils;
use rocketmq_model::version::RocketMqVersion;
use rocketmq_protocol::protocol::body::broker_body::register_broker_body::RegisterBrokerDecodeLimits;
use rocketmq_protocol::protocol::body::broker_body::register_broker_body::RouteRegistrationBody;
use rocketmq_protocol::protocol::body::topic_info_wrapper::topic_config_wrapper::RouteRegistrationTopics;
use rocketmq_protocol::protocol::header::namesrv::register_broker_header::RegisterBrokerRequestHeader;
use rocketmq_protocol::protocol::remoting_command::RemotingCommand;
use rocketmq_protocol::protocol::DataVersion;
use rocketmq_protocol::protocol::RemotingDeserializable;
use rocketmq_runtime::blocking::BlockingExecutor;
use rocketmq_runtime::BlockingKind;
use rocketmq_runtime::RuntimeErrorKind;
use rocketmq_runtime::RuntimeOperation;
use tracing::debug;
use tracing::warn;

// CRC and decoding stayed under 1 ms for 241 kB of JSON and 3.7 kB compressed in the release
// trace. At 289 kB and 4.5 kB respectively the same workload crossed 1 ms on the worker.
const JSON_OFFLOAD_BYTES: usize = 256 * 1024;
const COMPRESSED_OFFLOAD_BYTES: usize = 4 * 1024;

pub(super) struct DecodedRegistration {
    pub(super) body: RouteRegistrationBody,
    pub(super) decode_duration: Duration,
}

#[derive(Debug)]
pub(super) enum RegistrationDecodeError {
    ChecksumMismatch,
    Request(SharedError),
}

impl From<rocketmq_error::Error> for RegistrationDecodeError {
    fn from(error: rocketmq_error::Error) -> Self {
        Self::Request(crate::namesrv_error::from_error(error))
    }
}

#[derive(Clone, Copy)]
struct WireFormat {
    version: u32,
    crc32: u32,
    compressed: bool,
    limits: RegisterBrokerDecodeLimits,
}

pub(super) async fn decode_registration(
    request: &RemotingCommand,
    header: &RegisterBrokerRequestHeader,
    limits: RegisterBrokerDecodeLimits,
    executor: &BlockingExecutor,
) -> Result<DecodedRegistration, RegistrationDecodeError> {
    let format = WireFormat {
        version: request.version() as u32,
        crc32: header.body_crc32,
        compressed: header.compressed,
        limits,
    };
    let body = request.body();
    let threshold = if format.compressed {
        COMPRESSED_OFFLOAD_BYTES
    } else {
        JSON_OFFLOAD_BYTES
    };
    let Some(large_body) = body.filter(|bytes| bytes.len() >= threshold) else {
        return format.decode(body);
    };

    // The closure only owns wire bytes. Dropping the request while an admitted decode finishes
    // cannot register a broker or alter its session. Bytes::clone shares the original frame.
    let owned = large_body.clone();
    match executor
        .spawn("namesrv-register-broker-decode", BlockingKind::CpuBound, move || {
            format.decode(Some(&owned))
        })
        .await
    {
        Ok(result) => result,
        Err(error)
            if error.operation() == RuntimeOperation::BlockingQueueAdmission
                && matches!(
                    error.kind(),
                    RuntimeErrorKind::CapacityExhausted | RuntimeErrorKind::Closed | RuntimeErrorKind::TimedOut
                ) =>
        {
            debug!(reason = ?error.kind(), "Decoding registration inline after the blocking executor rejected admission");
            format.decode(body)
        }
        Err(error) => Err(RegistrationDecodeError::Request(crate::runtime_error(error))),
    }
}

impl WireFormat {
    fn decode(self, bytes: Option<&Bytes>) -> Result<DecodedRegistration, RegistrationDecodeError> {
        if self.crc32 != 0 {
            let actual = crc32_utils::crc32_bytes(bytes);
            if self.crc32 != actual {
                warn!(
                    "receive registerBroker request,crc32 not match,origin:{}, cal:{}",
                    self.crc32, actual
                );
                return Err(RegistrationDecodeError::ChecksumMismatch);
            }
        }

        // Java checks the CRC before validating the version or interpreting the body.
        let version = RocketMqVersion::try_from(self.version)?;
        let started = Instant::now();
        let bytes = bytes.filter(|bytes| !bytes.is_empty());
        let modern = version >= RocketMqVersion::V3_0_11;
        let body = match bytes {
            Some(bytes) if modern => {
                RouteRegistrationBody::decode_with_limits(bytes, self.compressed, version, self.limits)
                    .inspect_err(|error| warn!("Failed to decode RegisterBrokerBody: {:?}", error))?
            }
            Some(bytes) => RouteRegistrationBody::new(
                RouteRegistrationTopics::decode(bytes).inspect_err(|error| {
                    warn!("Failed to decode TopicConfigAndMappingSerializeWrapper: {:?}", error)
                })?,
                Vec::new(),
            ),
            None => {
                let mut body = RouteRegistrationBody::default();
                let wrapper = &mut body.topic_config_serialize_wrapper;
                if modern {
                    wrapper.mapping_data_version = DataVersion::with_values(0, 0, 0);
                } else {
                    wrapper.topic_config_serialize_wrapper.data_version = DataVersion::with_values(0, 0, 0);
                }
                body
            }
        };
        Ok(DecodedRegistration {
            body,
            decode_duration: started.elapsed(),
        })
    }
}

#[cfg(test)]
mod tests {
    use rocketmq_protocol::protocol::body::broker_body::register_broker_body::RegisterBrokerBody;
    use std::sync::mpsc;

    use rocketmq_protocol::code::request_code::RequestCode;
    use rocketmq_runtime::BlockingPoolPolicy;
    use rocketmq_runtime::RuntimeContext;

    use super::*;

    fn json_request(body: Vec<u8>) -> (RemotingCommand, RegisterBrokerRequestHeader) {
        let header = RegisterBrokerRequestHeader {
            body_crc32: crc32_utils::crc32(&body),
            ..Default::default()
        };
        let request = RemotingCommand::create_remoting_command(RequestCode::RegisterBroker)
            .set_version(RocketMqVersion::V5_0_0 as i32)
            .set_body(body);
        (request, header)
    }

    #[tokio::test]
    async fn large_decode_uses_the_lane_and_falls_back_only_when_admission_is_rejected() {
        let context = RuntimeContext::from_current("register-decode").service_context("decoder");
        let executor = BlockingExecutor::new_isolated(
            BlockingPoolPolicy {
                max_concurrency: 1,
                max_queue_depth: 1,
                ..Default::default()
            },
            context.task_group().clone(),
        )
        .unwrap();
        let (entered, started) = tokio::sync::oneshot::channel();
        let (release, wait) = mpsc::channel();
        let busy = executor.spawn("occupy-decode-slot", BlockingKind::CpuBound, move || {
            entered.send(()).unwrap();
            wait.recv().unwrap();
        });
        tokio::pin!(busy);
        assert!(futures::poll!(&mut busy).is_pending());
        started.await.unwrap();

        let fixture = RegisterBrokerBody::new(Default::default(), vec!["filter-a".into()]);
        let mut bytes = fixture.encode(false);
        let (small, small_header) = json_request(bytes.clone());
        bytes.resize(JSON_OFFLOAD_BYTES, b' ');
        let (large, large_header) = json_request(bytes);

        let queued = decode_registration(&large, &large_header, Default::default(), &executor);
        tokio::pin!(queued);
        assert!(futures::poll!(&mut queued).is_pending());
        assert_eq!(executor.snapshot().queued, 1);
        let inline = decode_registration(&small, &small_header, Default::default(), &executor)
            .await
            .unwrap();
        assert_eq!(inline.body.filter_server_list, fixture.filter_server_list);
        assert_eq!(executor.snapshot().rejected, 0);

        let full = decode_registration(&large, &large_header, Default::default(), &executor)
            .await
            .unwrap();
        assert_eq!(full.body.filter_server_list, inline.body.filter_server_list);
        assert_eq!(
            full.body.topic_config_serialize_wrapper.topic_config_serialize_wrapper,
            inline
                .body
                .topic_config_serialize_wrapper
                .topic_config_serialize_wrapper
        );
        assert_eq!(executor.snapshot().rejected, 1);
        release.send(()).unwrap();
        busy.await.unwrap();
        let admitted = queued.await.unwrap();
        assert_eq!(admitted.body.filter_server_list, inline.body.filter_server_list);
        assert_eq!(
            admitted
                .body
                .topic_config_serialize_wrapper
                .topic_config_serialize_wrapper,
            inline
                .body
                .topic_config_serialize_wrapper
                .topic_config_serialize_wrapper
        );

        executor.stop_admission().unwrap();
        let closed = decode_registration(&large, &large_header, Default::default(), &executor)
            .await
            .unwrap();
        assert_eq!(closed.body.filter_server_list, inline.body.filter_server_list);
        assert_eq!(
            closed
                .body
                .topic_config_serialize_wrapper
                .topic_config_serialize_wrapper,
            inline
                .body
                .topic_config_serialize_wrapper
                .topic_config_serialize_wrapper
        );
        assert_eq!(executor.snapshot().rejected, 2);
    }

    #[tokio::test]
    async fn compressed_frames_use_the_smaller_wire_cutoff() {
        let scope = RuntimeContext::from_current("register-compressed").service_context("decoder");
        scope.task_group().cancel();
        let small = RegisterBrokerBody::new(Default::default(), vec!["filter-a".into()]);
        let filters = (0_u64..2048)
            .map(|n| format!("filter-{:016x}", n.wrapping_mul(0x9e37_79b9_7f4a_7c15)).into())
            .collect();
        let large = RegisterBrokerBody::new(Default::default(), filters);
        for (expected, offloaded) in [(small, false), (large, true)] {
            let bytes = expected.encode(true);
            assert!(bytes.len() < JSON_OFFLOAD_BYTES);
            assert_eq!(bytes.len() >= COMPRESSED_OFFLOAD_BYTES, offloaded);
            let (request, mut header) = json_request(bytes);
            header.compressed = true;
            let decoded = decode_registration(&request, &header, Default::default(), scope.cpu_crypto())
                .await
                .unwrap();
            assert_eq!(decoded.body.filter_server_list, expected.filter_server_list);
            assert_eq!(scope.cpu_crypto().snapshot().rejected, u64::from(offloaded));
        }
    }

    #[tokio::test]
    async fn invalid_and_corrupt_frames_keep_error_precedence_on_both_paths() {
        let context = RuntimeContext::from_current("register-errors").service_context("decoder");
        let mut invalid_body_code = None;
        for size in [1, JSON_OFFLOAD_BYTES] {
            let (mut request, mut header) = json_request(vec![b'!'; size]);
            let Err(RegistrationDecodeError::Request(error)) =
                decode_registration(&request, &header, Default::default(), context.cpu_crypto()).await
            else {
                panic!("invalid JSON should return the protocol decoder error");
            };
            assert_eq!(*invalid_body_code.get_or_insert(error.code()), error.code());
            request.set_version_ref(-1);
            header.body_crc32 ^= 1;
            assert!(matches!(
                decode_registration(&request, &header, Default::default(), context.cpu_crypto()).await,
                Err(RegistrationDecodeError::ChecksumMismatch)
            ));
        }
    }

    #[test]
    fn absent_and_empty_bodies_zero_the_version_for_each_wire_layout() {
        for bytes in [None, Some(&Bytes::new())] {
            for version in [RocketMqVersion::V3_0_10, RocketMqVersion::V3_0_11] {
                let format = WireFormat {
                    version: version.ordinal(),
                    crc32: 0,
                    compressed: false,
                    limits: RegisterBrokerDecodeLimits::default(),
                };
                let wrapper = format.decode(bytes).unwrap().body.topic_config_serialize_wrapper;
                let data_version = if version == RocketMqVersion::V3_0_10 {
                    wrapper.topic_config_serialize_wrapper.data_version
                } else {
                    wrapper.mapping_data_version
                };
                assert_eq!(data_version.get_counter(), 0);
                assert_eq!(data_version.get_timestamp(), 0);
                assert_eq!(data_version.get_state_version(), 0);
            }
        }
    }
}
