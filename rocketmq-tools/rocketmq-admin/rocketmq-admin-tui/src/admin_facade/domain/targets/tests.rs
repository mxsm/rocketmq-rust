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
use crate::commands::command_catalog;

fn pins() -> DoctorRequest {
    DoctorRequest::try_new(
        "127.0.0.1:9876".into(),
        "east".into(),
        "Probe".into(),
        [
            ("a".into(), "127.0.0.1:10911".into()),
            ("b".into(), "127.0.0.1:10912".into()),
        ]
        .into(),
    )
    .unwrap()
}

fn form(id: &str) -> CommandFormState {
    let catalog = command_catalog();
    CommandFormState::for_command(catalog.iter().find(|s| s.id == id).unwrap())
}

#[test]
fn credentials_are_required_locally_and_cluster_is_bound_to_one_direct_call_per_master() {
    let pins = pins();
    let catalog = command_catalog();
    let spec = catalog.iter().find(|s| s.id == "auth.user.create").unwrap();
    let mut input = CommandFormState::for_command(spec);
    input.set_value("username", "local-user".into());
    input.set_value("cluster_name", "east".into());
    assert!(!input.validate_for(spec));
    assert!(input.validation_errors().contains_key("password"));
    input.set_value("password", "user-secret".into());
    assert!(input.validate_for(spec));
    validate(&pins, spec.id, &input).unwrap();
    let mut selection = Selection::new();
    direct(&pins, None, spec.id, &input, &mut selection).unwrap();
    assert_eq!(selection.steps.len(), 2);
    assert!(!selection.keep_output);
    for (index, name) in pins.masters().enumerate() {
        let frozen = &selection.forms[index];
        assert_eq!(frozen.raw_value("broker_addr"), pins.master_address(name));
        assert!(frozen.optional_string("cluster_name").is_none());
        assert_eq!(frozen.raw_value("password"), Some("user-secret"));
        assert!(selection.steps[index].targets == [OperatorTarget::Master(name.into())]);
        assert!(selection.steps[index].mode == OperatorMode::Single);
    }
    let mut lines = Vec::new();
    items(spec.id, &input, &mut lines).unwrap();
    assert!(lines.is_empty());
    input.set_value("cluster_name", "west".into());
    assert_eq!(validate(&pins, spec.id, &input), Err(OUTSIDE));
    input.set_value("cluster_name", "east".into());
    input.set_value("broker_addr", "127.0.0.1:10911".into());
    assert_eq!(validate(&pins, spec.id, &input), Err(INVALID));
    input.set_value("cluster_name", String::new());
    input.set_value("broker_addr", "127.0.0.1:10913".into());
    assert_eq!(validate(&pins, spec.id, &input), Err(OUTSIDE));
}

#[test]
fn batch_review_lists_every_item_and_rejects_duplicate_or_partial_destinations() {
    let id = "consumer.update_subscription_group_list";
    let mut input = form(id);
    input.set_value("group_names", "a, b,c,d,e,f,g,h,i,j".into());
    let mut lines = Vec::new();
    items(id, &input, &mut lines).unwrap();
    assert_eq!(lines.len(), 11);
    assert_eq!(lines[10], "  10. j");
    for invalid in ["a,b, a", "a,,c", "a,b,"] {
        input.set_value("group_names", invalid.into());
        assert_eq!(items(id, &input, &mut Vec::new()), Err(INVALID));
    }
    let id = "controller.metadata.clean";
    let mut input = form(id);
    input.set_value("broker_controller_ids", "1;3;5".into());
    let mut lines = Vec::new();
    items(id, &input, &mut lines).unwrap();
    assert_eq!(lines[3], "  3. 5");
    let id = "controller.config.update";
    let mut input = form(id);
    input.set_value("controller_address", "127.0.0.1:9878;127.0.0.1:9879".into());
    assert_eq!(controllers(id, &input).unwrap().len(), 2);
    assert!(controllers("controller.elect_master", &input).is_err());
    input.set_value("controller_address", "127.0.0.1:9878;127.0.0.1:9878".into());
    assert!(controllers(id, &input).is_err());
    input.set_value(
        "controller_address",
        (0..65)
            .map(|n| format!("127.0.0.1:{}", 9000 + n))
            .collect::<Vec<_>>()
            .join(";"),
    );
    assert!(controllers(id, &input).is_err());
}

#[test]
fn ordered_topic_changes_need_unambiguous_pinned_brokers() {
    let pins = pins();
    let id = "topic.order_conf";
    let mut input = form(id);
    input.set_value("method", "put".into());
    for invalid in ["", "a", "a:0", "other:1", "a:1;a:2"] {
        input.set_value("order_conf", invalid.into());
        assert!(validate(&pins, id, &input).is_err());
    }
    input.set_value("order_conf", "a:1;b:2".into());
    assert!(validate(&pins, id, &input).is_ok());
}

#[test]
fn send_and_consume_must_not_expand_an_incomplete_queue_selection() {
    let pins = pins();
    for id in ["producer.send_message", "message.consume"] {
        let mut input = form(id);
        input.set_value("broker_name", "a".into());
        assert_eq!(validate(&pins, id, &input), Err(INVALID));
        input.set_value("queue_id", "0".into());
        validate(&pins, id, &input).unwrap();
        input.set_value("broker_name", String::new());
        assert_eq!(validate(&pins, id, &input), Err(INVALID));
    }
    let mut input = form("producer.send_message");
    input.set_value("msg_trace_enable", "true".into());
    assert!(validate(&pins, "producer.send_message", &input).is_err());
    let mut input = form("message.consume");
    input.set_value("offset", "123".into());
    assert_eq!(validate(&pins, "message.consume", &input), Err(INVALID));
}

#[test]
fn clone_follows_the_sdk_source_retry_route_and_message_status_includes_warmup() {
    let id = "offset.clone_group";
    let mut input = form(id);
    input.set_value("src_group", "Source".into());
    input.set_value("topic", "Business".into());
    assert_eq!(route(id, &input).unwrap().as_deref(), Some("%RETRY%Source"));
    let id = "producer.send_message_status";
    let mut input = form(id);
    input.set_value("count", "1".into());
    let mut lines = Vec::new();
    items(id, &input, &mut lines).unwrap();
    assert!(lines[0].contains("2 total = 1 warm-up"));
}

#[test]
fn group_deletion_reviews_each_broker_and_preserves_retry_and_dead_letter_topics() {
    let id = "consumer.delete_subscription_group";
    let pins = pins();
    let mut input = form(id);
    input.set_value("group_name", "workers".into());
    input.set_value("cluster_name", "east".into());
    let mut selection = Selection::new();
    direct(&pins, None, id, &input, &mut selection).unwrap();
    assert_eq!(selection.forms.len(), 2);
    for (name, frozen) in pins.masters().zip(&selection.forms) {
        assert_eq!(frozen.raw_value("broker_addr"), pins.master_address(name));
        assert!(frozen.optional_string("cluster_name").is_none());
    }
    let mut lines = Vec::new();
    items(id, &input, &mut lines).unwrap();
    assert!(lines
        .iter()
        .any(|line| line.contains("Retry and dead-letter topics will be kept")));
}
