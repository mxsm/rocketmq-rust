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

use std::io::Cursor;

use serde_json::json;

use super::*;

#[test]
fn remove_residual_names_in_keys_values_and_embedded_strings() {
    let names = ["private-order", "broker-secret", "127.0.0.1:10911"]
        .into_iter()
        .map(str::to_owned)
        .collect();
    let scan = Scan::new(&names).unwrap();
    for text in [
        r#"{"private-order":1}"#,
        r#"{"name":"broker-secret"}"#,
        "prefix:127.0.0.1:10911:end",
    ] {
        assert!(scan.check(Cursor::new(text)).is_err());
    }
    scan.check(Cursor::new("no original identifiers")).unwrap();
}

#[test]
fn ranking_preserves_selection_and_domain_boundaries() {
    let mut names = Names::default();
    let mut discover = Pass::Collect(&mut names);
    for name in ["PrivateZ", "PrivateB", "PrivateA"] {
        discover.name(Role::Topic, name).unwrap();
        discover.name(Role::Broker, name).unwrap();
        discover.name(Role::Group, name).unwrap();
    }
    let aliases = names.seal().unwrap();
    let mut replace = Pass::Apply(&aliases);
    let first = replace.name(Role::Topic, "PrivateA").unwrap();
    assert!(first < replace.name(Role::Topic, "PrivateB").unwrap());
    assert_ne!(first, replace.name(Role::Group, "PrivateA").unwrap());
    assert_ne!(first, replace.name(Role::Broker, "PrivateA").unwrap());
    assert!(replace.name(Role::Group, "AddedLater").is_err());
}

#[test]
fn remap_offset_ids_and_endpoints_together() {
    let id = "7F00000100002A9F000000000000002A";
    let mut names = Names::default();
    let mut discover = Pass::Collect(&mut names);
    discover.name(Role::Message, id).unwrap();
    let aliases = names.seal().unwrap();
    let mut replace = Pass::Apply(&aliases);
    let encoded = replace.name(Role::Message, id).unwrap();
    let mapped = decode_message_id(&encoded).unwrap();
    assert_eq!(mapped.offset, 42);
    assert_eq!(
        mapped.address.to_string(),
        replace.name(Role::Endpoint, "127.0.0.1:10911").unwrap()
    );
    assert!(!encoded.starts_with("7F000001"));
}

#[test]
fn rewrite_lookup_keys_as_well_as_nested_broker_failures_and_client_relays() {
    let mut data = json!({
        "q":"query_consumer_connections_pinned",
        "req":{"request":{"cluster":"east-lab","consumer_group":"order-private"},"masters":{"master-private":"127.0.0.1:10911"}},
        "ok":{"data":{"brokers_by_client":{"private-host@1234":["master-private"]},"subscriptions":["Secrets","%DLQ%order-private"]},
              "source_failures":[{"logical_target":"master-private","source":"consumer_connection","code":"timeout"}]}
    });
    let mut names = Names::default();
    Pass::Collect(&mut names).call(&mut data).unwrap();
    let aliases = names.seal().unwrap();
    Pass::Apply(&aliases).call(&mut data).unwrap();
    let broker = data["req"]["masters"].as_object().unwrap().keys().next().unwrap();
    assert_eq!(data["ok"]["source_failures"][0]["logical_target"], *broker);
    assert_eq!(data["ok"]["source_failures"][0]["code"], "timeout");
    let clients = data["ok"]["data"]["brokers_by_client"].as_object().unwrap();
    assert_eq!(clients.values().next().unwrap()[0], *broker);
    assert!(!clients.contains_key("private-host@1234"));
    let group = data["req"]["request"]["consumer_group"].as_str().unwrap();
    assert!(
        data["ok"]["data"]["subscriptions"]
            .as_array()
            .unwrap()
            .contains(&json!(format!("%DLQ%{group}")))
    );
    names.scanner().unwrap().check(Cursor::new(data.to_string())).unwrap();
}

#[test]
fn health_inventory_ha_and_per_instance_keys_share_the_same_aliases() {
    let broker =
        json!({"broker_name":"broker-private","broker_addrs":{"0":"master-private:10911","1":"replica-private:10911"}});
    let instance = json!({"broker_name":"broker-private","broker_id":1,"broker_addr":"replica-private:10911"});
    let mut calls = [
        json!({"q":"query_health_inventory","req":{"cluster":"east-lab"},"ok":[broker]}),
        json!({"q":"query_health_ha","req":{"cluster":"east-lab","broker":broker},
               "ok":{"connections":[{"replica":{"broker_name":"broker-private","broker_id":1}}]}}),
        json!({"q":"query_health_runtime","req":{"instance":instance},"ok":{"broker_active":true}}),
        json!({"q":"query_health_config","req":{"instance":instance},"ok":{"broker_id":1}}),
    ];
    let mut names = Names::default();
    for call in &mut calls {
        Pass::Collect(&mut names).call(call).unwrap();
    }
    let aliases = names.seal().unwrap();
    let scan = names.scanner().unwrap();
    for call in &mut calls {
        Pass::Apply(&aliases).call(call).unwrap();
        scan.check(Cursor::new(call.to_string())).unwrap();
    }
    let inventory = &calls[0]["ok"][0];
    assert_eq!(inventory, &calls[1]["req"]["broker"]);
    let replica = &calls[1]["ok"]["connections"][0]["replica"];
    assert_eq!(inventory["broker_name"], replica["broker_name"]);
    assert_eq!(calls[2]["req"], calls[3]["req"]);
    let arg = &calls[2]["req"]["instance"];
    assert_eq!(arg["broker_name"], replica["broker_name"]);
    assert_eq!(arg["broker_addr"], inventory["broker_addrs"]["1"]);
}

#[test]
fn expanded_and_compact_ipv6_keep_the_same_owner_for_message_replay() {
    let expanded = "[2001:0db8:0:0:0:0:0:1]:10911";
    let socket = "[2001:db8::1]:10911".parse::<SocketAddr>().unwrap();
    let id = format_offset_msg_id(socket.into(), 17).to_string();
    let mut names = Names::default();
    let mut discover = Pass::Collect(&mut names);
    discover.name(Role::Endpoint, expanded).unwrap();
    discover.name(Role::Message, &id).unwrap();
    let aliases = names.seal().unwrap();
    let mut apply = Pass::Apply(&aliases);
    let encoded = apply.name(Role::Message, &id).unwrap();
    let decoded = decode_message_id(&encoded).unwrap();
    assert_eq!(
        decoded.address.to_string(),
        apply.name(Role::Endpoint, expanded).unwrap()
    );
    assert_eq!(decoded.offset, 17);
    let scan = names.scanner().unwrap();
    for original in ["2001:0db8:0:0:0:0:0:1", "2001:db8::1"] {
        assert!(scan.check(Cursor::new(original)).is_err());
    }
}
