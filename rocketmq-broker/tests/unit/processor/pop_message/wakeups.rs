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

use std::sync::Arc;
use std::time::Duration;
use std::time::Instant;

use cheetah_string::CheetahString;
use rocketmq_protocol::code::request_code::RequestCode;
use rocketmq_protocol::protocol::remoting_command::RemotingCommand;
use rocketmq_transport::api::AdmissionController;
use rocketmq_transport::api::AdmissionLimits;

use super::tag_filter_tests::Broker;
use super::tag_filter_tests::GROUP;
use super::tests::deferred_service;
use super::tests::ArcHeldPopProcessor;
use crate::processor::pop_message_processor::resume::PopCallerHost;
use crate::processor::pop_message_processor::resume::PopStoreReadRequest;
use crate::processor::pop_message_processor::QueueLockManager;
use crate::processor::processor_test_support::start_processor_server;

const LONG_POLL: u64 = 60_000;

/// Why the POP under test finds nothing at first.
#[derive(Clone, Copy, PartialEq)]
enum Obstacle {
    QueueInUse,
    /// The last consumer took the messages in order and is gone.
    Invisible,
}

/// How the messages left came back to a POP that has to wait on the network path.
#[derive(Debug, PartialEq)]
struct Announced {
    /// The consumer groups that are told.
    groups: Vec<CheetahString>,
    /// Whether the producer is told to pass them on right now, not in its next round.
    at_once: bool,
    waiting: usize,
}

async fn announced_to_a_waiting_pop(expression: &str, obstacle: Obstacle) -> Announced {
    let mut broker = Broker::new().await;
    let topic = broker.store("wake-waiting", [Some("B"), Some("A")]).await;
    let controller = Arc::new(AdmissionController::new(AdmissionLimits::default()));
    let deferred = deferred_service(controller.as_ref());
    let processor = Arc::clone(&broker.fixture.processor);
    assert!(processor.install_pop_deferred_service(Arc::clone(&deferred)).is_ok());

    let mut header = broker.header(&topic, expression);
    let locks = processor.queue_lock_manager().clone();
    match obstacle {
        // When the POP that reads this queue is done before the second one waits, it wakes nobody.
        Obstacle::QueueInUse => assert!(locks.try_lock(&topic, &GROUP, 0).await),
        Obstacle::Invisible => {
            processor.start().await;
            header.order = Some(true);
            let mut first = header.clone();
            first.invisible_time = 1_500;
            assert!(broker.pop(first).await.is_some());
        }
    }
    let (mut client, server) =
        start_processor_server("pop-wake-waiting", ArcHeldPopProcessor { inner: processor }, controller).await;
    header.poll_time = LONG_POLL;
    let mut command = RemotingCommand::create_request_command(RequestCode::PopMessage, header);
    command.make_custom_header_to_net();
    client.send_command(command).await.expect("send POP request");
    let announced = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let reservation = deferred.pending_arrival_reservations().pop();
            if let Some(mut pending) = reservation.and_then(|reservation| reservation.claim()) {
                return deferred
                    .pending_consumer_group_batch(pending.value_mut())
                    .into_consumer_groups();
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await;
    let at_once = futures::poll!(Box::pin(deferred.backlog_latched())).is_ready();
    let waiting = deferred.index_snapshot().live();
    // Nobody waits in this group, so there is nobody to tell.
    let before = deferred.pending_arrival_reservations().len();
    assert!(!deferred.latch_backlog(&topic, 0, &"another-group".into()));
    assert_eq!(deferred.pending_arrival_reservations().len(), before);
    locks.unlock(&topic, &GROUP, 0).await;

    let _ = deferred.shutdown();
    drop(client);
    server.finish().await;
    drop(deferred);
    broker.close().await;
    Announced {
        groups: announced.unwrap_or_default(),
        at_once,
        waiting,
    }
}

#[tokio::test]
async fn a_pop_that_waits_with_messages_left_is_woken_for_them() {
    // The Broker filters the first expression itself, the second one takes every message.
    for expression in ["A", "*"] {
        let announced = announced_to_a_waiting_pop(expression, Obstacle::QueueInUse).await;
        // The queue may still be in use, so the POP comes back in the next round of the producer.
        let expected = Announced {
            groups: vec![GROUP],
            at_once: false,
            waiting: 1,
        };
        assert_eq!(announced, expected, "{expression}");
    }
}

#[tokio::test]
async fn an_ordered_pop_on_the_network_path_is_woken_when_the_messages_are_visible_again() {
    let expected = Announced {
        groups: vec![GROUP],
        at_once: true,
        waiting: 1,
    };
    assert_eq!(announced_to_a_waiting_pop("*", Obstacle::Invisible).await, expected);
}

#[tokio::test]
async fn an_ordered_pop_comes_back_to_a_queue_that_was_in_use() {
    let mut broker = Broker::new().await;
    let topic = broker.store("wake-in-use", [None, None]).await;
    let processor = Arc::clone(&broker.fixture.processor);
    processor.start().await;
    let mut header = broker.header(&topic, "*");
    header.order = Some(true);
    header.poll_time = LONG_POLL;
    let locks = processor.queue_lock_manager().clone();
    assert!(locks.try_lock(&topic, &GROUP, 0).await);
    let popped = {
        let mut pop = std::pin::pin!(broker.pop(header));
        let early = tokio::time::timeout(Duration::from_millis(100), &mut pop).await;
        assert!(early.is_err(), "{early:?}");
        // The holder leaves without a word, like a request whose client is gone.
        locks.unlock(&topic, &GROUP, 0).await;
        tokio::time::timeout(Duration::from_secs(10), pop).await
    };
    drop(processor);
    broker.close().await;
    assert_eq!(popped, Ok(Some("0 0 0,1".to_owned())));
}

#[tokio::test]
async fn an_ordered_pop_gets_the_messages_that_the_last_consumer_did_not_acknowledge() {
    let mut broker = Broker::new().await;
    let topic = broker.store("wake-order", [None, None]).await;
    let processor = Arc::clone(&broker.fixture.processor);
    processor.start().await;
    let ordered = |attempt: &'static str, invisible_time, poll_time| {
        let mut header = broker.header(&topic, "*");
        header.order = Some(true);
        header.attempt_id = Some(CheetahString::from_static_str(attempt));
        header.invisible_time = invisible_time;
        header.poll_time = poll_time;
        header
    };
    let first = broker.pop(ordered("first", 1_500, 0)).await;
    let blocked = broker.pop(ordered("second", 30_000, 0)).await;
    let start = Instant::now();
    let second = tokio::time::timeout(
        Duration::from_secs(10),
        broker.pop(ordered("second", 30_000, LONG_POLL)),
    )
    .await;
    let waited = start.elapsed();
    drop(processor);
    broker.close().await;

    assert_eq!(first.as_deref(), Some("0 0 0,1"));
    assert_eq!(blocked, None);
    assert_eq!(second, Ok(first), "after {waited:?}");
}

#[tokio::test]
async fn a_pop_that_is_dropped_halfway_releases_its_queue() {
    let mut broker = Broker::new().await;
    let topic = broker.store("wake-dropped", [None, None]).await;
    let mut header = broker.header(&topic, "*");
    header.max_msg_nums = 1;
    assert_eq!(broker.pop(header.clone()).await.as_deref(), Some("0 0 0"));

    let processor = Arc::clone(&broker.fixture.processor);
    let topic_config = processor.context.topics.select_topic_config(&topic).unwrap();
    let policy = processor.context.policy.snapshot();
    let retry_policy = processor.retry_policy_for_group(&GROUP);
    let host = CheetahString::from_static_str("198.51.100.20:50001");
    let locks = processor.queue_lock_manager();
    let lock_key = CheetahString::from_string(QueueLockManager::build_lock_key(&topic, &GROUP, 0));
    let merge = &broker.fixture.merge;

    // The POP reads the start offset before and after it locks the queue. It waits at the second read.
    let before = merge.hold_offsets(&lock_key).await;
    let mut pop = Box::pin(processor.read_pop_store(PopStoreReadRequest::new(
        &header,
        &topic_config,
        &policy,
        &retry_policy,
        0,
        None,
        PopCallerHost::Retained(&host),
        0,
    )));
    assert!(futures::poll!(&mut pop).is_pending());
    let mut after = Box::pin(merge.hold_offsets(&lock_key));
    assert!(futures::poll!(&mut after).is_pending());
    drop(before);
    assert!(futures::poll!(&mut pop).is_pending());
    let in_use = !locks.try_lock(&topic, &GROUP, 0).await;
    // A client that disconnects drops its running request.
    drop(pop);
    drop(after.await);
    let next = broker.pop(header.clone()).await;

    drop(processor);
    broker.close().await;
    assert!(in_use, "the POP holds the queue while it reads");
    assert_eq!(next.as_deref(), Some("0 0 1"));
}
