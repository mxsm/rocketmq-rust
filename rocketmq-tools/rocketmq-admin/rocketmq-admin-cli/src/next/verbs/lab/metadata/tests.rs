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
use crate::next::plan::operation;
use crate::next::verbs::new::create;
use rocketmq_admin_core::core::supervised_mutation::{RequestMode, RequestModeValue};

#[test]
fn copied_settings_round_trip_through_set_without_source_counters() {
    let mut metadata = Metadata::default();
    let topic = Object::Topic("Orders".into());
    let group = Object::Group("workers".into());
    for object in [&topic, &group] {
        let mut state = create::defaults(object).unwrap();
        match &mut state {
            State::Topic { version, .. } | State::Group { version, .. } => *version = 47,
            _ => unreachable!(),
        }
        metadata.push(object.clone(), state).unwrap();
        assert_eq!(metadata.find(object), create::defaults(object).as_ref());
    }
    metadata
        .push(
            Object::Broker,
            State::Broker(BrokerMutationConfigState {
                generation: 95,
                auto_create_topic_enable: true,
                auto_create_subscription_group: false,
                broker_permission: 6,
                default_topic_queue_nums: 8,
                message_index_enable: false,
                trace_topic_enable: true,
            }),
        )
        .unwrap();
    assert_eq!(metadata.broker().unwrap().generation, 0);
    let mode = Object::RequestMode {
        topic: "Orders".into(),
        group: "workers".into(),
    };
    metadata
        .push(
            mode.clone(),
            State::RequestMode(Some(RequestModeValue {
                mode: RequestMode::Pull,
                pop_share_queue_num: 0,
            })),
        )
        .unwrap();
    for (object, count) in [(topic, 5), (group, 11), (Object::Broker, 6), (mode, 2)] {
        let values = metadata.values(&object).unwrap();
        let args = values
            .as_object()
            .unwrap()
            .iter()
            .map(|(name, value)| {
                let text = value.as_str().map(str::to_owned).unwrap_or_else(|| value.to_string());
                format!("{name}={text}")
            })
            .collect::<Vec<_>>();
        let parsed = operation::parse_fields(&object, &args).unwrap();
        assert_eq!(parsed.len(), count);
        assert_eq!(serde_json::to_value(parsed).unwrap(), values);
    }
}

#[test]
fn the_source_order_map_is_read_only_for_a_change_that_depends_on_it() {
    use crate::next::plan::Request;

    let check = |fields: &[(&str, &str)], ordered: bool| {
        let address = "prod:topic/Orders".parse().unwrap();
        let request = Request::new(&address, None, &[], fields).unwrap();
        let topic = Object::Topic("Orders".into());
        let mut state = create::defaults(&topic).unwrap();
        let State::Topic { config, .. } = &mut state else {
            unreachable!()
        };
        config.order = ordered;
        let mut metadata = Metadata::default();
        metadata.push(topic, state).unwrap();
        request
            .order_check()
            .and_then(|check| metadata.ordered(check))
            .map(str::to_owned)
    };
    for (fields, ordered, needed) in [
        (&[("order", "true")][..], false, true),
        (&[("order", "false")], true, true),
        (&[("write-queues", "4")], true, true),
        (&[("write-queues", "4")], false, false),
        (&[("perm", "4"), ("read-queues", "4")], true, false),
    ] {
        assert_eq!(
            check(fields, ordered).as_deref(),
            needed.then_some("Orders"),
            "{fields:?}"
        );
    }
}

#[test]
fn unset_mode_is_not_a_missing_object_or_explicit_pull() {
    let mut metadata = Metadata::default();
    let mode = Object::RequestMode {
        topic: "Orders".into(),
        group: "workers".into(),
    };
    assert!(metadata.values(&mode).is_err());
    metadata.push(mode.clone(), State::RequestMode(None)).unwrap();
    assert_eq!(metadata.values(&mode).unwrap(), Value::Null);
    let topic = Object::Topic("Orders".into());
    for state in [
        State::Absent,
        State::StaticTopic,
        State::UnsupportedTopicType,
        State::Unsupported,
        State::RequestMode(None),
    ] {
        assert!(metadata.push(topic.clone(), state).is_err());
    }
    assert!(metadata.values(&topic).is_err());
    assert!(!metadata.advisory());
}
