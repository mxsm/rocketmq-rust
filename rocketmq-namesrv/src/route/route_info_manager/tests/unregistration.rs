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
    let cluster = CheetahString::from_static_str("cluster");
    let broker = CheetahString::from_static_str(name);
    let address = SocketAddr::from(([127, 0, 0, 1], port));
    let mut registration = master_registration(
        &cluster,
        &broker,
        // A single-topic update is refused before a new slave ID has registered a full table.
        registration_wrapper_with_topics(
            i64::from(version),
            &[(&"shared-topic".into(), version), (&"second-topic".into(), version)],
        ),
    );
    registration.broker_id = id;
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
async fn minimum_id_notice_names_the_survivor_and_is_discarded_when_the_whole_broker_leaves() {
    for remove_slave in [false, true] {
        let (_bootstrap, manager) = test_route_manager();
        let master = register(&manager, "a", 10911, 0, 1).await;
        let slave = register(&manager, "a", 10912, 1, 1).await;
        let mut requests = vec![master];
        if remove_slave {
            requests.push(slave);
        }
        let mutation = manager.route_mutations.begin_mutation();
        let applied = manager.apply_unregistrations(&mutation, requests).unwrap();
        if remove_slave {
            assert!(applied.need_notify_broker_map.is_empty());
        } else {
            let (addresses, offline) = &applied.need_notify_broker_map["a"];
            assert_eq!(addresses, &HashMap::from([(1, CheetahString::from("127.0.0.1:10912"))]));
            assert_eq!(offline.as_str(), "127.0.0.1:10911");
        }
    }
}
