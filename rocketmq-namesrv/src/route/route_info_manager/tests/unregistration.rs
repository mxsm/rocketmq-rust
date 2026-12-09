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

use super::*;

async fn register(
    manager: &RouteInfoManager,
    name: &'static str,
    port: u16,
    id: u64,
    version: u32,
) -> BrokerUnregistrationRequest {
    let topics = [(&"shared-topic".into(), version), (&"second-topic".into(), version)];
    register_topics(manager, name, port, id, version, &topics).await
}

async fn register_topics(
    manager: &RouteInfoManager,
    name: &'static str,
    port: u16,
    id: u64,
    version: u32,
    topics: &[(&CheetahString, u32)],
) -> BrokerUnregistrationRequest {
    let cluster = CheetahString::from_static_str("cluster");
    let broker = CheetahString::from_static_str(name);
    let address = SocketAddr::from(([127, 0, 0, 1], port));
    let mut registration = master_registration(
        &cluster,
        &broker,
        registration_wrapper_with_topics(i64::from(version), topics),
    );
    registration.broker_id = id;
    registration.enable_acting_master = Some(true);
    registration.broker_addr = address.to_string().into();
    registration.ha_server_addr = registration.broker_addr.clone();
    registration.broker_session = test_broker_session(address);
    let header = UnRegisterBrokerRequestHeader {
        cluster_name: cluster.clone(),
        broker_name: broker,
        broker_addr: registration.broker_addr.clone(),
        broker_id: id,
    };
    let _turn = manager.mutation_request_turn().await;
    manager
        .register_broker_cooperatively(registration)
        .await
        .unwrap()
        .unwrap();
    let live = manager
        .broker_live_table
        .get(&BrokerAddrInfo::new(cluster, header.broker_addr.clone()))
        .unwrap();
    BrokerUnregistrationRequest::channel_guarded(header, live.channel_id.clone(), live.generation())
}

#[tokio::test]
async fn registration_between_broker_removals_matches_the_serial_routes() {
    let (_bootstrap, manager) = test_route_manager();
    let first = register(&manager, "a", 10911, 0, 1).await;
    let second = register(&manager, "b", 10912, 0, 1).await;
    let mut batch = Box::pin(manager.un_register_broker_requests_cooperatively(vec![first, second]));
    assert!(futures::poll!(&mut batch).is_pending());
    assert!(!manager.broker_addr_table.contains("a"));
    assert!(manager.broker_addr_table.contains("b"));
    register(&manager, "b", 10912, 0, 2).await;
    batch.await;

    let (_serial_bootstrap, serial) = test_route_manager();
    let first = register(&serial, "a", 10911, 0, 1).await;
    let second = register(&serial, "b", 10912, 0, 1).await;
    serial.un_register_broker_requests(vec![first, second]);
    register(&serial, "b", 10912, 0, 2).await;
    let route = |manager: &RouteInfoManager| expect_found(manager.pickup_topic_route_data("shared-topic"), "new route");
    assert_eq!(route(&manager), route(&serial));
}

#[tokio::test]
async fn explicit_unregistrations_finish_before_a_later_registration_gets_a_turn() {
    let (_bootstrap, manager) = test_route_manager();
    let first = register(&manager, "a", 10911, 0, 1).await;
    let second = register(&manager, "b", 10912, 0, 1).await;
    let mut batch = Box::pin(manager.un_register_broker_requests_cooperatively(vec![
        BrokerUnregistrationRequest::explicit(first.header),
        BrokerUnregistrationRequest::explicit(second.header),
    ]));
    assert!(futures::poll!(&mut batch).is_pending());
    let mut later = Box::pin(register(&manager, "b", 10912, 0, 2));
    assert!(futures::poll!(&mut later).is_pending());
    batch.await;
    later.await;
    let route = expect_found(
        manager.pickup_topic_route_data("shared-topic"),
        "new registration must survive",
    );
    assert_eq!(route.queue_datas[0].read_queue_nums(), 2);
}

#[tokio::test]
async fn cancellation_after_one_broker_finishes_the_remaining_work_and_publication() {
    let (_bootstrap, manager) = test_route_manager();
    let master = register(&manager, "a", 10911, 0, 1).await;
    let other = register(&manager, "b", 10912, 0, 1).await;
    let slave = register(&manager, "a", 10913, 1, 1).await;
    let mut batch = Box::pin(manager.un_register_broker_requests_cooperatively(vec![master, other, slave]));
    assert!(futures::poll!(&mut batch).is_pending());
    // Both addresses of a were removed in the first hold, despite b's position in the queue.
    assert!(!manager.broker_addr_table.contains("a"));
    assert!(manager.broker_addr_table.contains("b"));
    drop(batch);
    assert!(!manager.broker_addr_table.contains("b"));
    assert!(matches!(
        manager.pickup_topic_route_data("shared-topic").unwrap(),
        TopicRouteLookupStatus::NotFound
    ));
}

#[tokio::test]
async fn minimum_id_notice_names_only_final_survivors_and_is_discarded_when_the_whole_broker_leaves() {
    for remove_all in [false, true] {
        let (_bootstrap, manager) = test_route_manager_with_config(crate::NamesrvConfig {
            notify_min_broker_id_changed: true,
            ..Default::default()
        });
        let master = register(&manager, "a", 10911, 0, 1).await;
        let slave = register(&manager, "a", 10912, 1, 1).await;
        let second_slave = register(&manager, "a", 10913, 2, 1).await;
        let mut requests = vec![master, second_slave];
        if remove_all {
            requests.push(slave);
        }
        let mutation = manager.route_mutations.begin_mutation();
        let applied = manager.apply_unregistrations(&mutation, requests);
        if remove_all {
            assert!(applied.notices.is_empty());
        } else {
            let [notice] = applied.notices.as_slice() else {
                panic!("expected one election notice")
            };
            assert_eq!(notice.recipients, [CheetahString::from("127.0.0.1:10912")]);
            assert_eq!(notice.header.min_broker_id, Some(1));
            assert_eq!(notice.header.offline_broker_addr.as_deref(), Some("127.0.0.1:10911"));
        }
    }
}

#[tokio::test]
async fn cancelling_route_publication_cannot_supersede_a_recovered_master() {
    let (_bootstrap, manager) = test_route_manager_with_config(crate::NamesrvConfig {
        notify_min_broker_id_changed: true,
        ..Default::default()
    });
    let names: Vec<CheetahString> = (0..=cooperative::ROUTE_PUBLISH_CHUNK)
        .map(|i| format!("topic-{i}").into())
        .collect();
    let topics: Vec<_> = names.iter().map(|name| (name, 1)).collect();
    let master = register_topics(&manager, "a", 10911, 0, 1, &topics).await;
    register_topics(&manager, "a", 10912, 1, 1, &topics).await;
    let applied = {
        let mutation = manager.route_mutations.begin_mutation();
        manager.apply_unregistrations(&mutation, vec![master])
    };
    let [notice] = applied.notices.as_slice() else {
        panic!("expected the surviving slave's notice")
    };
    assert_eq!(notice.header.min_broker_id, Some(1));
    let offline_version = notice.version;
    let mut publication = Box::pin(manager.publish_route_snapshots_in_chunks(applied.affected_topics, applied.notices));
    assert!(futures::poll!(&mut publication).is_pending());

    register_topics(&manager, "a", 10911, 0, 2, &topics).await;
    let recovered_version = manager.min_broker_notify_sequence.load(Ordering::Relaxed);
    assert!(recovered_version > offline_version);
    drop(publication);
    assert_eq!(
        manager.min_broker_notify_sequence.load(Ordering::Relaxed),
        recovered_version
    );
    assert!(manager
        .broker_addr_table
        .get("a")
        .unwrap()
        .broker_addrs()
        .contains_key(&0));
    for name in &names {
        let route = expect_found(manager.pickup_topic_route_data(name), "republished route");
        assert!(route.broker_datas[0].broker_addrs().contains_key(&0));
    }
}

#[tokio::test]
async fn cancelling_an_explicit_batch_releases_the_mutation_gate_and_turn_before_logging() {
    use std::sync::mpsc;
    use std::time::Duration;

    use futures::FutureExt;
    use tracing::span::{Attributes, Id, Record};
    use tracing::{Event, Metadata, Subscriber};

    // Block the first removal log until another thread obtains both forms of route access.
    struct BlockingLog {
        channels: parking_lot::Mutex<Option<(mpsc::Sender<()>, mpsc::Receiver<bool>)>>,
        available: Arc<OnceLock<bool>>,
    }
    impl Subscriber for BlockingLog {
        fn enabled(&self, metadata: &Metadata<'_>) -> bool {
            metadata.is_event()
                && *metadata.level() == tracing::Level::INFO
                && metadata.target().ends_with("::route_info_manager")
        }

        fn event(&self, _: &Event<'_>) {
            if let Some((start, result)) = self.channels.lock().take() {
                start.send(()).unwrap();
                self.available
                    .set(result.recv_timeout(Duration::from_secs(5)).unwrap_or(false))
                    .unwrap();
            }
        }

        fn new_span(&self, _: &Attributes<'_>) -> Id {
            Id::from_u64(1)
        }
        fn record(&self, _: &Id, _: &Record<'_>) {}
        fn record_follows_from(&self, _: &Id, _: &Id) {}
        fn enter(&self, _: &Id) {}
        fn exit(&self, _: &Id) {}
    }

    let (_bootstrap, manager) = test_route_manager();
    let a = register(&manager, "a", 10911, 0, 1).await;
    let b = register(&manager, "b", 10912, 0, 1).await;
    let mut batch = Box::pin(manager.un_register_broker_requests_cooperatively(vec![
        BrokerUnregistrationRequest::explicit(a.header),
        BrokerUnregistrationRequest::explicit(b.header),
    ]));
    assert!(futures::poll!(&mut batch).is_pending());
    assert!(!manager.broker_addr_table.contains("a"));
    assert!(manager.broker_addr_table.contains("b"));

    let (start, sink_entered) = mpsc::channel();
    let (reply, result) = mpsc::channel();
    let reader = Arc::clone(&manager);
    let worker = std::thread::spawn(move || {
        sink_entered.recv_timeout(Duration::from_secs(5)).unwrap();
        reader.get_all_cluster_info();
        let turn = reader.mutation_request_turn().now_or_never().flatten();
        let _ = reply.send(turn.is_some());
    });
    let available = Arc::new(OnceLock::new());
    // With a single registered dispatcher, tracing-core registers a callsite first reached on
    // another test thread against that thread's default and caches `never`, skipping
    // `BlockingLog`. A second live dispatcher makes registration consult every dispatcher.
    let _second_dispatcher = tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default());
    tracing::subscriber::with_default(
        BlockingLog {
            channels: parking_lot::Mutex::new(Some((start, result))),
            available: Arc::clone(&available),
        },
        || {
            // Recompute interest a registration in progress may have cached before both existed.
            tracing::callsite::rebuild_interest_cache();
            drop(batch)
        },
    );
    worker.join().unwrap();
    assert_eq!(available.get(), Some(&true));
    assert!(!manager.broker_addr_table.contains("b"));
}
