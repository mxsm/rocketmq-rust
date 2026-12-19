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

//! Populate empty queues on the private lab Broker. The resulting evidence
//! authorizes just the synthetic 1 → 0 rewind for this session and group.

use std::net::{Ipv4Addr, SocketAddrV4};
use std::time::Duration;

use bytes::BytesMut;
use rocketmq_admin_core::core::topic::{GetTopicRouteRequest, TopicQueryAdmin};
use rocketmq_admin_core::read_client_adapter::offset_plan::{Blocker, PlanError};
use rocketmq_model::common::constant::PermName;
use rocketmq_protocol::code::response_code::ResponseCode;
use rocketmq_protocol::protocol::header::get_max_offset_request_header::GetMaxOffsetRequestHeader;
use rocketmq_protocol::protocol::header::message_operation_header::send_message_request_header::SendMessageRequestHeader;
use rocketmq_protocol::protocol::header::message_operation_header::send_message_response_header::SendMessageResponseHeader;
use rocketmq_protocol::protocol::header::update_consumer_offset_header::UpdateConsumerOffsetRequestHeader;
use rocketmq_protocol::{EncodedFrame, RemotingCommand, RequestCode};
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::{sleep, timeout};

use super::*;
use crate::next::verbs::lab::{BROKER, Session};

const MAX_QUEUES: usize = 16;
const INVALID: Error = Error::Usage("Offset rehearsal requires the private loopback lab.");
const SHAPE: Error = Error::Usage("Use a readable, writable lab Topic with 1 to 16 equal read and write queues.");
const SETUP: Error = Error::Unavailable("Could not verify synthetic messages and offsets in the lab.");
const VERIFY: Error = Error::Unavailable("Could not verify every synthetic rewind in the lab.");

fn local(endpoint: &str) -> Result<SocketAddrV4, Error> {
    endpoint
        .parse::<SocketAddrV4>()
        .ok()
        .filter(|addr| addr.ip() == &Ipv4Addr::LOCALHOST && addr.port() > 1024)
        .ok_or(INVALID)
}

// Reserve 4 + 3N for the empty-table check, 1 for writable routing
// and 3N for SEND, GET_MAX_OFFSET and the initial commit. Keep 12 + 10N
// for the two previews, rebuild, CAS and readback, even while polling.
fn reserve(limit: usize, count: usize) -> Result<(usize, usize), Error> {
    if !(1..=MAX_QUEUES).contains(&count) {
        return Err(SHAPE);
    }
    let required = 12 + 10 * count;
    let remaining = limit
        .checked_sub(5 + 6 * count)
        .filter(|n| *n >= required)
        .ok_or(Error::Budget)?;
    Ok((remaining, required))
}

pub(super) fn plan(context: &NamedContext, group: &str, topic: &str, instant: &str) -> Result<OffsetPlan, Error> {
    let plan = rewind(context, group, topic, instant)?;
    if plan.request().timestamp >= Utc::now().timestamp_millis() {
        return Err(Error::Usage("Use a past time to rewind the synthetic lab messages."));
    }
    Ok(plan)
}

pub(super) fn validate(lab: &Session, options: &Options<'_>) -> Result<(), Error> {
    let context = lab.context();
    let pins = context.request();
    if context.name() != "lab"
        || context.requires_tls()
        || context.has_references()
        || pins.cluster() != "LabCluster"
        || pins.masters().len() != 1
        || !options.apply
        || options.expect
        || options.annotation.has_note()
        || options.file != Some(lab.file())
    {
        return Err(INVALID);
    }
    local(pins.nameserver())?;
    local(pins.master_address(BROKER).ok_or(INVALID)?)?;
    Ok(())
}

pub(super) struct Seed<'a> {
    owner: &'a Session,
    group: &'a str,
    topic: &'a str,
    count: usize,
    remaining: usize,
}

impl Seed<'_> {
    pub(super) fn remaining(&self) -> usize {
        self.remaining
    }

    pub(super) fn verify(self, lab: &Session, file: &Path, action: &OffsetAction) -> Result<(), Error> {
        if !std::ptr::eq(self.owner, lab)
            || file != lab.file()
            || action.source.is_some()
            || action.group != self.group
            || action.topic != self.topic
            || action.rows.len() != self.count
            || !action.rows.iter().enumerate().all(|(id, row)| {
                row.broker_name == BROKER
                    && row.queue_id == id as i32
                    && row.current_offset == 1
                    && row.planned_offset == 0
                    && row.changed
            })
        {
            return Err(VERIFY);
        }
        Ok(())
    }
}

pub(super) async fn seed<'a>(
    lab: &'a Session,
    reader: &mut ReadAdminSession,
    group: &'a str,
    topic: &'a str,
    limit: usize,
) -> Result<Seed<'a>, Error> {
    timeout(Duration::from_secs(15), async {
        let pins = lab.context().request();
        let address = pins.master_address(BROKER).ok_or(INVALID)?;
        let mut remaining = limit;
        // Core checks both discovery and route twice, validates every
        // queue's table proof, and bounds the work before probing queues.
        let positions = loop {
            let budget = remaining.min(4 + 3 * MAX_QUEUES);
            match reader
                .observe_offset_positions(pins, group, topic, budget, std::future::pending())
                .await
            {
                Ok(positions) => break positions,
                Err(PlanError::MissingTopic) => {
                    remaining = remaining.checked_sub(2).ok_or(Error::Budget)?;
                    sleep(Duration::from_millis(50)).await;
                }
                Err(PlanError::Budget { required }) if required > 4 + 3 * MAX_QUEUES => return Err(SHAPE),
                Err(PlanError::Budget { .. }) => return Err(Error::Budget),
                Err(_) => return Err(SETUP),
            }
        };
        let count = positions.rows().len();
        let (mut remaining, required) = reserve(remaining, count)?;
        if !positions.rows().iter().enumerate().all(|(id, row)| {
            row.broker == BROKER
                && row.queue_id == id as i32
                && row.blocker == Some(Blocker::Uncommitted)
                && row.pending_reset == Some(false)
                && row.minimum == Some(0)
                && row.maximum == Some(0)
        }) {
            return Err(SETUP);
        }
        let request = GetTopicRouteRequest::try_new(topic).map_err(|_| SHAPE)?;
        let route = reader
            .get_topic_route(&request)
            .await
            .map_err(|_| SETUP)?
            .ok_or(SETUP)?;
        let ([master], [queue]) = (route.brokers.as_slice(), route.queues.as_slice()) else {
            return Err(Error::InventoryChanged);
        };
        if master.cluster != pins.cluster()
            || master.broker_name != BROKER
            || master.broker_addrs.len() != 1
            || master.broker_addrs.get(&0).map(String::as_str) != Some(address)
            || queue.broker_name != BROKER
        {
            return Err(Error::InventoryChanged);
        }
        if queue.read_queue_nums as usize != count
            || queue.write_queue_nums != queue.read_queue_nums
            || !PermName::is_readable(queue.perm)
            || !PermName::is_writeable(queue.perm)
        {
            return Err(SHAPE);
        }
        // Keep every fixture operation on one connection to the exact
        // session pin. Never follow a route address or retry a mutation.
        let mut socket = TcpStream::connect(local(address)?).await.map_err(|_| SETUP)?;
        for queue_id in 0..count as i32 {
            let header = SendMessageRequestHeader {
                producer_group: "LabOffsetProducer".into(),
                topic: topic.into(),
                default_topic: topic.into(),
                default_topic_queue_nums: count as i32,
                queue_id,
                born_timestamp: Utc::now().timestamp_millis(),
                ..Default::default()
            };
            let send = RemotingCommand::create_request_command(RequestCode::SendMessage, header).set_body("lab-offset");
            let saved = request_once(&mut socket, send)
                .await?
                .decode_command_custom_header::<SendMessageResponseHeader>()
                .map_err(|_| SETUP)?;
            if saved.queue_id() != queue_id || saved.queue_offset() != 0 {
                return Err(SETUP);
            }
        }
        for queue_id in 0..count as i32 {
            let header = GetMaxOffsetRequestHeader {
                topic: topic.into(),
                queue_id,
                committed: true,
                topic_request_header: None,
            };
            loop {
                let read = RemotingCommand::create_request_command(RequestCode::GetMaxOffset, header.clone());
                match request_once(&mut socket, read).await?.ext_field("offset") {
                    Some("1") => break,
                    Some("0") if remaining > required => {
                        remaining -= 1;
                        sleep(Duration::from_millis(20)).await;
                    }
                    Some("0") => return Err(Error::Budget),
                    _ => return Err(SETUP),
                }
            }
            let header = UpdateConsumerOffsetRequestHeader {
                consumer_group: group.into(),
                topic: topic.into(),
                queue_id,
                commit_offset: 1,
                topic_request_header: None,
            };
            let commit = RemotingCommand::create_request_command(RequestCode::UpdateConsumerOffset, header);
            request_once(&mut socket, commit).await?;
        }
        Ok(Seed {
            owner: lab,
            group,
            topic,
            count,
            remaining,
        })
    })
    .await
    .map_err(|_| SETUP)?
}

// Only the three synthetic fixture commands above use this connection.
// Normal offset planning, execution and verification all use Core.
async fn request_once(socket: &mut TcpStream, command: RemotingCommand) -> Result<RemotingCommand, Error> {
    const MAX_FRAME: usize = 64 * 1024;
    let opaque = command.opaque();
    let bytes = EncodedFrame::from_command(command).map_err(|_| SETUP)?.into_bytes();
    socket.write_all(&bytes).await.map_err(|_| SETUP)?;
    let size = socket.read_u32().await.map_err(|_| SETUP)?;
    if size as usize > MAX_FRAME - 4 {
        return Err(SETUP);
    }
    let mut frame = BytesMut::zeroed(4 + size as usize);
    frame[..4].copy_from_slice(&size.to_be_bytes());
    socket.read_exact(&mut frame[4..]).await.map_err(|_| SETUP)?;
    RemotingCommand::decode_with_max_frame_bytes(&mut frame, MAX_FRAME)
        .map_err(|_| SETUP)?
        .filter(|r| r.is_response_type() && r.opaque() == opaque && r.code() == ResponseCode::Success.to_i32())
        .ok_or(SETUP)
}

pub(super) fn result(outcome: Outcome, clean: bool) -> Result<Value, Error> {
    let Outcome::Executed(_, recorded) = outcome else {
        return Err(VERIFY);
    };
    let execution = recorded.output;
    if !clean
        || !recorded.saved
        || execution.code != 0
        || execution.stopped.is_some()
        || !(1..=MAX_QUEUES).contains(&execution.rows.len())
    {
        return Err(VERIFY);
    }
    let mut before = BTreeMap::new();
    let mut after = BTreeMap::new();
    for (id, row) in execution.rows.into_iter().enumerate() {
        if row.broker_name != BROKER
            || row.queue_id != id as i32
            || row.expected_offset != 1
            || row.planned_offset != 0
            || offsets::state(&row) != Some(State::Verified)
        {
            return Err(VERIFY);
        }
        before.insert(row.queue_id, row.expected_offset.to_string());
        after.insert(row.queue_id, row.observed_offset.ok_or(VERIFY)?.to_string());
    }
    Ok(json!({"before":before, "after":after, "synthetic":true}))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn require_an_exact_worker_endpoint_and_bounded_setup() {
        assert!(local("127.0.0.1:32100").is_ok());
        for other in ["127.0.0.1:0", "localhost:32100", "127.0.0.2:32100", "0.0.0.0:32100"] {
            assert!(local(other).is_err());
        }
        assert!(reserve(usize::MAX, 0).is_err());
        assert!(reserve(usize::MAX, MAX_QUEUES + 1).is_err());
        assert!(matches!(reserve(272, MAX_QUEUES), Err(Error::Budget)));
        assert_eq!(reserve(273, MAX_QUEUES).unwrap(), (172, 172));
    }

    fn receipt(observed: Option<i64>, applied: Option<bool>) -> Outcome {
        let row = OffsetResetTargetReport {
            broker_name: BROKER.into(),
            queue_id: 0,
            expected_offset: 1,
            planned_offset: 0,
            observed_offset: observed,
            changed: true,
            applied,
            failure: None,
            retryable: false,
        };
        Outcome::Executed(
            String::new(),
            Recorded {
                id: String::new(),
                prefix: String::new(),
                output: apply::Execution {
                    rows: vec![row],
                    code: 0,
                    stopped: None,
                },
                saved: true,
            },
        )
    }

    #[test]
    fn require_acknowledgment_readback_and_clean_shutdown() {
        let data = result(receipt(Some(0), Some(true)), true).unwrap();
        assert_eq!(data, json!({"before":{"0":"1"},"after":{"0":"0"},"synthetic":true}));
        assert!(result(receipt(Some(0), None), true).is_err());
        assert!(result(receipt(None, Some(true)), true).is_err());
        assert!(result(receipt(Some(1), Some(true)), true).is_err());
        assert!(result(receipt(Some(0), Some(true)), false).is_err());
        assert!(result(Outcome::Cancelled(String::new()), true).is_err());
    }
}
