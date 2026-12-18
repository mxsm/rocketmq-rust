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

use super::*;

fn round_trip(input: &str) -> Address {
    let address = input.parse::<Address>().unwrap_or_else(|e| panic!("{input}: {e}"));
    let printed = address.to_string();
    assert_eq!(printed, input);
    assert_eq!(printed.parse::<Address>().unwrap(), address);
    address
}

#[test]
fn environment_and_facet_are_independent_of_the_object() {
    assert_eq!(
        round_trip("prod:group/order-service/config"),
        Address {
            env: Some("prod".into()),
            object: Object::Group("order-service".into()),
            facet: Some(Facet::Config),
        }
    );
    assert_eq!(round_trip("prod:").object, Object::Environment);
    assert_eq!(round_trip("prod:").env.as_deref(), Some("prod"));
    assert_eq!(round_trip("group/order-service").env, None);
    assert_eq!(round_trip("group/order-service").facet, None);
    assert_eq!(
        round_trip("broker/broker-b:1").object,
        Object::Broker {
            name: "broker-b".into(),
            id: Some(1)
        }
    );
    assert_eq!(round_trip("ns/[::1]:9876").env, None);
    assert_eq!(round_trip("acl/User:alice").object, Object::Acl("User:alice".into()));
}

#[test]
fn queue_identity_is_shared_with_message_positions() {
    let queue = QueueRef {
        topic: "OrderCreated".into(),
        broker_name: "broker-b".into(),
        queue_id: 4,
    };
    assert_eq!(
        round_trip("queue/OrderCreated@broker-b:4").object,
        Object::Queue(queue.clone())
    );
    let at = round_trip("dev:msg/OrderCreated@broker-b:4#3201/trace");
    assert_eq!(at.object, Object::Message(Message::Position { queue, offset: 3201 }));
    assert_eq!(at.facet, Some(Facet::Trace));
    round_trip("msg/T@b:0#0");
    round_trip("msg/T@b:2147483647#9223372036854775807");
    round_trip("broker/b:18446744073709551615");
    assert_eq!("msg/T@b:04#0007".parse::<Address>().unwrap().to_string(), "msg/T@b:4#7");
}

#[test]
fn identifiers_keep_embedded_delimiters() {
    let client = "10.0.0.1@instance:2@unit#3";
    assert_eq!(
        round_trip(&format!("client/{client}")).object,
        Object::Client(client.into())
    );
    let msg = "7F00@unique#id:42";
    let address = round_trip(&format!("qa:msg/{msg}/trace"));
    assert_eq!(address.object, Object::Message(Message::Id(msg.into())));
    assert_eq!(address.facet, Some(Facet::Trace));
    round_trip("client/app/worker@1#2/offsets");
    for id in ["id@part:region#token", "opaque/part@host:port#key", "id@host/part:1#2"] {
        assert_eq!(
            round_trip(&format!("msg/{id}")).object,
            Object::Message(Message::Id(id.into()))
        );
    }
}

#[test]
fn a_second_facet_cannot_become_part_of_an_identifier() {
    for input in [
        "msg/7F00/trace/trace",
        "client/app/trace/offsets",
        "client/app/lite/offsets",
        "msg/7F00/trace/extra",
    ] {
        assert!(input.parse::<Address>().unwrap_err().to_string().contains("facet"));
    }
    let error = "msg/Orders@b:1#2/typo".parse::<Address>().unwrap_err().to_string();
    assert!(error.contains("facet") && error.contains("/trace"), "{error}");
}

#[test]
fn facets_follow_the_kind_in_the_migration_hints() {
    for (object, facets) in [
        ("topic/Orders", "route assignment mapping order lite"),
        ("group/orders", "config retry dlq lite"),
        (
            "broker/b:1",
            "replicas config epoch cold-flow read-ahead lite cq-progress",
        ),
        ("client/app@1#2", "offsets lite"),
        ("controller/ctrl", "config"),
        ("msg/7F00", "trace"),
        ("queue/Orders@b:4", "cq"),
        ("ns/ns.example:9876", "config"),
    ] {
        for facet in facets.split_whitespace() {
            assert!(round_trip(&format!("{object}/{facet}")).facet.is_some());
        }
    }
    round_trip("prod:ns/config");
    round_trip("ns/kv/ORDER_TOPIC_CONFIG/Orders");
}

#[test]
fn invalid_segments_explain_the_expected_form_without_echoing_inputs() {
    for (input, segment) in [
        ("", "kind"),
        (":topic/secret", "environment"),
        ("bad name:group/secret", "environment"),
        ("_prod:group/secret", "environment"),
        ("prod:qa:topic/secret", "kind"),
        ("prod:/topic/secret", "kind"),
        ("prod:secret/x", "kind"),
        ("topic", "name"),
        ("topic/", "topic"),
        ("topic/secret:retry", "topic"),
        ("user/secret:config", "user"),
        ("group/secret:config", "group"),
        ("group/secret name", "group"),
        ("group/secret/", "facet"),
        ("group/secret/trace", "facet"),
        ("broker/secret/retry", "facet"),
        ("msg/secret/config", "facet"),
        ("client/secret/trace", "facet"),
        ("topic/secret/route/route", "facet"),
        ("user/secret/config", "facet"),
        ("queue/secret", "queue"),
        ("queue/secret@:2", "broker"),
        ("queue/secret@b:-1", "queue"),
        ("queue/secret@b:2147483648", "queue"),
        ("queue/secret@b:1#2", "queue"),
        ("msg/secret@b:4#-1", "offset"),
        ("msg/secret@b:4#9223372036854775808", "offset"),
        ("msg/secret@b:4#", "offset"),
        ("msg/secret@b:-1#3", "queue"),
        ("msg/secret@b:4#bad", "offset"),
        ("broker/secret:+1", "broker"),
        ("broker/secret:18446744073709551616", "broker"),
        ("client/", "client"),
        ("msg/", "message"),
        ("lite/secret", "lite"),
        ("lite/secret/", "lite"),
        ("lite/secret/child$more", "lite"),
        ("ns/secret:0", "nameserver"),
        ("proxy/secret@host:80", "proxy"),
        ("ns/kv/secret", "key"),
        ("op/secret\n", "operation"),
    ] {
        let error = input.parse::<Address>().unwrap_err();
        let text = error.to_string();
        assert!(text.contains(segment) && text.contains("expected"), "{input}: {text}");
        assert!(!format!("{error:?}{text}").contains("secret"));
    }
}

#[test]
fn topic_and_group_names_use_their_respective_contracts() {
    use rocketmq_model::common::topic::TOPIC_MAX_LENGTH;
    use rocketmq_protocol::protocol::subscription::subscription_group_config::SUBSCRIPTION_GROUP_NAME_MAX_LENGTH;
    for (kind, limit) in [
        ("topic", TOPIC_MAX_LENGTH),
        ("group", SUBSCRIPTION_GROUP_NAME_MAX_LENGTH),
    ] {
        round_trip(&format!("{kind}/%a|b_-09"));
        round_trip(&format!("{kind}/{}", "a".repeat(limit)));
        assert!(format!("{kind}/{}", "a".repeat(limit + 1)).parse::<Address>().is_err());
    }
}

#[test]
fn generated_names_round_trip_for_every_kind() {
    // A fixed seed makes failures reproducible without a new random-number dependency.
    let mut seed = 0x1234_abcd_u32;
    let mut next = || {
        seed = seed.wrapping_mul(1664525).wrapping_add(1013904223);
        seed >> 16
    };
    const LETTERS: &[u8] = b"abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-";
    for _ in 0..512 {
        let name: String = (0..1 + next() % 30)
            .map(|_| LETTERS[next() as usize % LETTERS.len()] as char)
            .collect();
        let id = next();
        let env = if next() & 1 == 0 { "" } else { "prod.eu-2:" };
        for object in [
            format!("topic/{name}|%{id}"),
            format!("group/{name}/retry"),
            format!("queue/{name}@b-{name}:{id}"),
            format!("msg/{name}@b:{id}#{}", next()),
            format!("msg/{name}#{id}/trace"),
            format!("broker/b-{name}:{id}"),
            format!("client/{name}@instance#{id}"),
            format!("proxy/p{id}.example:8081"),
            format!("lite/{name}/child-{id}"),
            format!("controller/{name}"),
            format!("ns/ns{id}.example:9876"),
            format!("cluster/{name}"),
            format!("user/{name}"),
            format!("acl/User:{name}"),
            format!("op/{name}"),
        ] {
            round_trip(&format!("{env}{object}"));
        }
    }
}
