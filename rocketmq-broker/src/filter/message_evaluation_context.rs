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

use std::collections::HashMap;

use cheetah_string::CheetahString;
use rocketmq_filter::expression::evaluation_context::EvaluationContext;

use rocketmq_model::common::message::message_property::MessageProperties;
use rocketmq_model::message::Properties;
use std::cell::OnceCell;

type PropertyMap = HashMap<CheetahString, CheetahString>;

enum PropertySource<'a> {
    Map(&'a PropertyMap),
    Indexed(&'a MessageProperties),
    Text(&'a str),
}

pub struct MessageEvaluationContext<'a> {
    properties: Option<PropertySource<'a>>,
    // Custom expressions can request map-backed references through EvaluationContext::get.
    map: OnceCell<PropertyMap>,
}

impl<'a> MessageEvaluationContext<'a> {
    pub fn new(properties: Option<&'a PropertyMap>) -> Self {
        Self {
            properties: properties.map(PropertySource::Map),
            map: OnceCell::new(),
        }
    }

    pub(super) fn from_message(properties: Option<&'a MessageProperties>) -> Self {
        Self {
            properties: properties.map(PropertySource::Indexed),
            map: OnceCell::new(),
        }
    }

    pub(super) fn from_wire(properties: Option<&'a str>) -> Self {
        Self {
            properties: properties.filter(|text| !text.is_empty()).map(PropertySource::Text),
            map: OnceCell::new(),
        }
    }

    fn as_property_map(&self) -> Option<&PropertyMap> {
        Some(match self.properties.as_ref()? {
            PropertySource::Map(map) => map,
            PropertySource::Indexed(properties) => self.map.get_or_init(|| {
                properties
                    .iter()
                    .map(|(key, value)| (key.into(), value.into()))
                    .collect()
            }),
            PropertySource::Text(text) => self.map.get_or_init(|| Properties::decode_map(text, 0)),
        })
    }
}

impl EvaluationContext for MessageEvaluationContext<'_> {
    fn get(&self, name: &str) -> Option<&CheetahString> {
        self.as_property_map()?.get(name)
    }

    fn get_str(&self, name: &str) -> Option<&str> {
        match self.properties.as_ref()? {
            PropertySource::Map(map) => map.get(name).map(CheetahString::as_str),
            PropertySource::Indexed(properties) => properties.get_str(name),
            PropertySource::Text(text) => Properties::get_from_text(text, name),
        }
    }

    fn get_string(&self, name: &str) -> Option<CheetahString> {
        if let Some(PropertySource::Map(map)) = &self.properties {
            map.get(name).cloned()
        } else {
            self.get_str(name).map(CheetahString::from_slice)
        }
    }

    fn key_values(&self) -> Option<PropertyMap> {
        self.as_property_map().cloned()
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use cheetah_string::CheetahString;

    use super::*;

    #[test]
    fn borrowed_and_map_lookups_agree_on_received_property_semantics() {
        let text = "ignored\u{2}color\u{1}red\u{2}empty\u{1}\u{2}color\u{1}blue";
        let properties = MessageProperties::from_encoded(bytes::Bytes::from_static(text.as_bytes()));
        for context in [
            MessageEvaluationContext::from_wire(Some(text)),
            MessageEvaluationContext::from_message(Some(&properties)),
        ] {
            assert_eq!(context.get_str("color"), Some("blue"));
            assert_eq!(context.get_string("color").as_deref(), Some("blue"));
            assert_eq!(context.get_str("empty"), None);
            assert_eq!(context.get_str("ignored"), None);
            assert!(context.map.get().is_none());
            assert_eq!(context.get("color").map(CheetahString::as_str), Some("blue"));
            assert_eq!(
                context.key_values().unwrap(),
                HashMap::from([("color".into(), "blue".into())])
            );
        }
        assert!(MessageEvaluationContext::from_wire(Some("")).key_values().is_none());
    }

    #[tokio::test]
    async fn get_returns_value_when_key_exists() {
        let mut properties = HashMap::new();
        properties.insert(CheetahString::from_slice("key1"), CheetahString::from_slice("value1"));
        let context = MessageEvaluationContext::new(Some(&properties));

        let result = context.get("key1");

        assert_eq!(result, Some(&CheetahString::from_slice("value1")));
    }

    #[tokio::test]
    async fn get_returns_none_when_key_does_not_exist() {
        let mut properties = HashMap::new();
        properties.insert(CheetahString::from_slice("key1"), CheetahString::from_slice("value1"));
        let context = MessageEvaluationContext::new(Some(&properties));

        let result = context.get("key2");

        assert!(result.is_none());
    }

    #[tokio::test]
    async fn get_returns_none_when_properties_are_none() {
        let context = MessageEvaluationContext::new(None);

        let result = context.get("key1");

        assert!(result.is_none());
    }

    #[tokio::test]
    async fn key_values_returns_all_properties_when_present() {
        let mut properties = HashMap::new();
        properties.insert(CheetahString::from_slice("key1"), CheetahString::from_slice("value1"));
        properties.insert(CheetahString::from_slice("key2"), CheetahString::from_slice("value2"));
        let context = MessageEvaluationContext::new(Some(&properties));

        let result = context.key_values();

        assert_eq!(result, Some(properties));
    }

    #[tokio::test]
    async fn key_values_returns_none_when_properties_are_none() {
        let context = MessageEvaluationContext::new(None);

        let result = context.key_values();

        assert!(result.is_none());
    }
}
