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

//! Consumers of one group: their receives, acknowledgements and forwarded requests overlap.

use rocketmq_protocol::code::request_code::RequestCode;
use rocketmq_protocol::code::response_code::ResponseCode;
use tokio::sync::Semaphore;
use tokio::task::JoinSet;

use super::*;

/// Makes Broker calls wait at a gate, so a test can see how many overlap.
pub(super) struct CallGate {
    active: AtomicUsize,
    permits: Semaphore,
}

/// Counts a call as active until it returns or its future is dropped.
struct ActiveCall<'a>(&'a AtomicUsize);

impl Drop for ActiveCall<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

impl CallGate {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            active: AtomicUsize::new(0),
            permits: Semaphore::new(0),
        })
    }

    pub(super) async fn pass(&self) {
        self.active.fetch_add(1, Ordering::AcqRel);
        let _active = ActiveCall(&self.active);
        self.permits.acquire().await.expect("the gate is never closed").forget();
    }

    fn active(&self) -> usize {
        self.active.load(Ordering::Acquire)
    }

    fn open(&self, calls: usize) {
        self.permits.add_permits(calls);
    }
}

fn gated_client() -> (Arc<ScriptedClientIo>, Arc<CallGate>) {
    let gate = CallGate::new();
    let mut client = ScriptedClientIo::new(Arc::new(Mutex::new(Vec::new())));
    client.call_gate = Some(gate.clone());
    (Arc::new(client), gate)
}

fn unused_producers(client: &ScriptedClientIo) -> Arc<ScriptedProducerFactory> {
    Arc::new(ScriptedProducerFactory {
        events: client.events.clone(),
        send_results: Arc::new(Mutex::new(VecDeque::new())),
        start_control: None,
    })
}

fn receive_request(fifo: bool) -> ReceiveMessageRequest {
    ReceiveMessageRequest {
        group: ResourceIdentity::new("", "GroupA"),
        target: ReceiveTarget {
            topic: ResourceIdentity::new("", "TopicA"),
            queue_id: if fifo { 0 } else { -1 },
            broker_name: Some("broker-a".to_owned()),
            broker_addr: Some("127.0.0.1:10911".to_owned()),
            fifo,
        },
        filter_expression: filter_expression(),
        batch_size: 16,
        invisible_duration: Duration::from_secs(30),
        auto_renew: false,
        long_polling_timeout: Duration::from_secs(20),
        attempt_id: None,
    }
}

fn empty_pop() -> PopResult {
    PopResult {
        msg_found_list: None,
        pop_status: PopStatus::PollingNotFound,
        pop_time: 1,
        invisible_time: 30_000,
        rest_num: 0,
        undecodable: None,
    }
}

/// Runs `count` calls at once and returns when each has a result. The gate opens only after all
/// of them wait at the Broker, so calls that run one after another never finish.
async fn run_overlapping<T, Call, Running>(gate: &CallGate, count: usize, call: Call) -> Vec<ProxyResult<T>>
where
    T: Send + 'static,
    Call: Fn() -> Running,
    Running: Future<Output = ProxyResult<T>> + Send + 'static,
{
    let mut calls = JoinSet::new();
    for _ in 0..count {
        calls.spawn(call());
    }
    wait_until(|| gate.active() == count).await;
    gate.open(count);
    calls.join_all().await
}

fn spawn_receive(receives: &mut JoinSet<ProxyResult<ReceiveMessagePlan>>, executor: &ClusterTaskExecutor) {
    let executor = executor.clone();
    receives.spawn(async move {
        executor
            .receive_message(receive_request(false), Some(Duration::from_secs(25)))
            .await
    });
}

#[tokio::test]
async fn idle_consumers_of_one_group_poll_a_broker_together() {
    // More consumers than the 256 long polls that the default policy used to admit.
    const CONSUMERS: usize = 300;
    for fifo in [false, true] {
        let (client, gate) = gated_client();
        for _ in 0..CONSUMERS {
            client.push_pop(empty_pop());
        }
        let factory = unused_producers(&client);
        run_test_worker(client, factory, |executor, _| async move {
            let results = run_overlapping(&gate, CONSUMERS, || {
                let executor = executor.clone();
                async move {
                    executor
                        .receive_message(receive_request(fifo), Some(Duration::from_secs(25)))
                        .await
                }
            })
            .await;
            assert!(results.iter().all(Result::is_ok), "fifo: {fifo}");
            assert_eq!(executor.lanes.snapshot().active_keys, 1);
        })
        .await;
    }
}

#[tokio::test]
async fn acknowledgements_of_one_group_and_topic_overlap() {
    let (client, gate) = gated_client();
    for _ in 0..64 {
        client.push_ack(AckResult::default());
    }
    let factory = unused_producers(&client);
    run_test_worker(client.clone(), factory, |executor, _| async move {
        let results = run_overlapping(&gate, 64, || {
            let executor = executor.clone();
            async move {
                executor
                    .ack_message(ack_request("GroupA"), Some(Duration::from_secs(3)))
                    .await
            }
        })
        .await;
        for result in results {
            assert!(result.expect("acknowledgement")[0].status.is_ok());
        }
        assert_eq!(client.ack_calls.load(Ordering::Acquire), 64);
    })
    .await;
}

#[tokio::test]
async fn forwarded_remoting_requests_with_one_code_and_broker_overlap() {
    let (client, gate) = gated_client();
    for _ in 0..8 {
        client
            .metadata_responses
            .lock()
            .unwrap()
            .push_back(Ok(RemotingCommand::create_response_command_with_code(
                ResponseCode::Success,
            )));
    }
    let factory = unused_producers(&client);
    run_test_worker(client, factory, |executor, _| async move {
        let results = run_overlapping(&gate, 8, || {
            let executor = executor.clone();
            async move {
                let request = RemotingCommand::create_remoting_command(RequestCode::GetBrokerRuntimeInfo);
                executor.forward_remoting("broker-a".to_owned(), request, 3_000).await
            }
        })
        .await;
        assert!(results.iter().all(Result::is_ok));
    })
    .await;
}

#[tokio::test]
async fn detached_receives_count_against_the_long_poll_limit_and_return_their_permits() {
    let (client, gate) = gated_client();
    let state = ClusterWorkerState::with_test_runtime(client.clone(), unused_producers(&client));
    let policy = ClusterExecutionPolicy {
        long_poll_max_inflight: 2,
        ..ClusterExecutionPolicy::default()
    };
    run_scripted_worker_with_policy(ClusterConfig::default(), state, policy, |executor, _| async move {
        let mut receives = JoinSet::new();
        for _ in 0..3 {
            spawn_receive(&mut receives, &executor);
        }
        // The third receive has a queue slot but no long-poll permit.
        wait_until(|| gate.active() == 2 && executor.lanes.snapshot().long_poll_queued_and_active == 3).await;
        assert_eq!(executor.lanes.snapshot().current_long_poll_inflight, 2);

        // Consumers that go away give their permits back, and the lane serves the next ones.
        receives.shutdown().await;
        wait_until(|| executor.lanes.snapshot().long_poll_queued_and_active == 0).await;
        assert_eq!(executor.lanes.snapshot().current_inflight, 0);
        assert_eq!(gate.active(), 0);
        client.push_pop(empty_pop());
        gate.open(1);
        executor
            .receive_message(receive_request(false), Some(Duration::from_secs(25)))
            .await
            .expect("a receive after the cancelled ones");
    })
    .await;
}

#[tokio::test]
async fn shutdown_cancels_detached_receives_before_the_client_shuts_down() {
    let (client, gate) = gated_client();
    let factory = unused_producers(&client);
    let events = client.events.clone();
    let error = run_test_worker(client, factory, |executor, cancellation| async move {
        let receive = executor.receive_message(receive_request(false), Some(Duration::from_secs(25)));
        let cancel = async {
            wait_until(|| gate.active() == 1).await;
            cancellation.cancel();
        };
        let (result, ()) = tokio::join!(receive, cancel);
        assert_eq!(gate.active(), 0, "the Broker call was dropped");
        result.expect_err("a cancelled receive must not produce a response")
    })
    .await;

    assert_eq!(error.descriptor(), &rocketmq_error::PROXY_TRANSPORT_UNAVAILABLE);
    assert_eq!(
        events.lock().expect("event log lock poisoned").as_slice(),
        ["client.start", "client.pop", "client.shutdown"]
    );
}
