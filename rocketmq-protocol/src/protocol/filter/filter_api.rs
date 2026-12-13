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

use cheetah_string::CheetahString;
use rocketmq_model::common::filter::expression_type::ExpressionType;
use rocketmq_model::common::hasher::string_hasher::JavaStringHasher;

use crate::protocol::heartbeat::subscription_data::SubscriptionData;

pub struct FilterAPI;

impl FilterAPI {
    pub fn build_subscription_data(
        topic: &CheetahString,
        sub_string: &CheetahString,
    ) -> Result<SubscriptionData, String> {
        let mut subscription_data = SubscriptionData {
            topic: topic.clone(),
            sub_string: sub_string.clone(),
            ..Default::default()
        };

        if sub_string.is_empty() || sub_string == SubscriptionData::SUB_ALL {
            subscription_data.sub_string = CheetahString::from_static_str(SubscriptionData::SUB_ALL);
            return Ok(subscription_data);
        }

        // Java's String.split drops trailing empty fields before trimming the remaining tags.
        let mut tags = sub_string.split_str("||").filter(|tag| !tag.is_empty()).peekable();
        if tags.peek().is_none() {
            return Err("subString split error".to_string());
        }

        for tag in tags {
            // Match java.lang.String.trim() when deriving both the tag name and its broker filter code.
            let tag = tag.trim_matches(|c| c <= '\u{20}');
            if !tag.is_empty() {
                subscription_data.tags_set.insert(tag.into());
                subscription_data.code_set.insert(JavaStringHasher::hash_str(tag));
            }
        }

        Ok(subscription_data)
    }

    pub fn build_subscription_data_with_expression_type(
        topic: &CheetahString,
        sub_string: &CheetahString,
        expression_type: Option<CheetahString>,
    ) -> Result<SubscriptionData, CheetahString> {
        let mut subscription_data = FilterAPI::build_subscription_data(topic, sub_string)?;
        if let Some(expr_type) = expression_type {
            subscription_data.expression_type = expr_type;
        }
        Ok(subscription_data)
    }

    pub fn build(
        topic: &CheetahString,
        sub_string: &CheetahString,
        type_: Option<CheetahString>,
    ) -> Result<SubscriptionData, String> {
        let Some(expression_type) = type_ else {
            return FilterAPI::build_subscription_data(topic, sub_string);
        };

        if expression_type.as_str() == ExpressionType::TAG {
            return FilterAPI::build_subscription_data(topic, sub_string);
        }

        if sub_string.is_empty() {
            return Err(format!("Expression can't be null! {expression_type}"));
        }

        let mut subscription_data = SubscriptionData {
            topic: topic.clone(),
            sub_string: sub_string.clone(),
            ..Default::default()
        };
        subscription_data.expression_type = expression_type;
        Ok(subscription_data)
    }
}

#[cfg(test)]
mod tests {

    use super::*;

    #[test]
    fn build_subscription_data_creates_correct_subscription_data() {
        let topic = "test_topic".into();
        let sub_string = "tag1 || tag2".into();
        let subscription_data = FilterAPI::build_subscription_data(&topic, &sub_string).unwrap();

        assert_eq!(subscription_data.topic.as_str(), topic.as_str());
        assert_eq!(subscription_data.sub_string.as_str(), sub_string.as_str());
        assert!(subscription_data.tags_set.contains("tag1"));
        assert!(subscription_data.tags_set.contains("tag2"));
        for tag in ["tag1", "tag2"] {
            assert!(subscription_data.code_set.contains(&JavaStringHasher::hash_str(tag)));
        }
    }

    #[test]
    fn tag_subscriptions_reject_only_separators_before_trimming() {
        let topic = "orders".into();
        for expression in ["||", "||||"] {
            let error = FilterAPI::build(&topic, &expression.into(), Some(ExpressionType::TAG.into())).unwrap_err();
            assert_eq!(error, "subString split error");
        }

        let mixed = FilterAPI::build_subscription_data(&topic, &"||blue||||green||".into()).unwrap();
        assert_eq!(mixed.tags_set, ["blue".into(), "green".into()].into());
        let blank = FilterAPI::build_subscription_data(&topic, &"|| ||".into()).unwrap();
        assert!(blank.tags_set.is_empty());
    }

    #[test]
    fn tag_subscriptions_trim_only_java_boundary_characters() {
        let topic = "orders".into();
        let expression = " \u{a0}blue\u{a0} || \u{1f}green\u{1f}".into();
        let subscription = FilterAPI::build_subscription_data(&topic, &expression).unwrap();

        assert_eq!(subscription.sub_string, expression);
        for tag in ["\u{a0}blue\u{a0}", "green"] {
            assert!(subscription.tags_set.contains(tag));
            assert!(subscription.code_set.contains(&JavaStringHasher::hash_str(tag)));
        }
        assert!(!subscription.code_set.contains(&JavaStringHasher::hash_str("blue")));
    }

    #[test]
    fn build_subscription_data_with_empty_sub_string_creates_subscription_data_with_sub_all() {
        let topic = "test_topic".into();
        let sub_string = "".into();
        let subscription_data = FilterAPI::build_subscription_data(&topic, &sub_string).unwrap();

        assert_eq!(subscription_data.topic.as_str(), topic.as_str());
        assert_eq!(subscription_data.sub_string, SubscriptionData::SUB_ALL);
    }

    #[test]
    fn build_subscription_data_with_expression_type_sets_expression_type() {
        let topic = "test_topic".into();
        let sub_string = "tag1||tag2".into();
        let expression_type: CheetahString = "SQL92".into();
        let subscription_data =
            FilterAPI::build_subscription_data_with_expression_type(&topic, &sub_string, Some(expression_type.clone()))
                .unwrap();

        assert_eq!(subscription_data.topic.as_str(), topic.as_str());
        assert_eq!(subscription_data.sub_string.as_str(), sub_string.as_str());
        assert_eq!(subscription_data.expression_type, expression_type);
    }

    #[test]
    fn build_creates_correct_subscription_data_for_tag_expression_type() {
        let topic = "test_topic".into();
        let sub_string = "tag1||tag2".into();
        let type_ = Some(ExpressionType::TAG.into());
        let subscription_data = FilterAPI::build(&topic, &sub_string, type_).unwrap();

        assert_eq!(subscription_data.topic.as_str(), topic);
        assert_eq!(subscription_data.sub_string.as_str(), sub_string.as_str());
    }

    #[test]
    fn build_creates_tag_subscription_for_none_expression_type_like_java() {
        let topic = "test_topic".into();
        let sub_string = "tag1||tag2".into();
        let subscription_data = FilterAPI::build(&topic, &sub_string, None).unwrap();

        assert_eq!(subscription_data.topic.as_str(), topic);
        assert_eq!(subscription_data.sub_string.as_str(), sub_string.as_str());
        assert!(subscription_data.tags_set.contains("tag1"));
        assert!(subscription_data.tags_set.contains("tag2"));
    }

    #[test]
    fn build_treats_empty_tag_expression_as_sub_all_like_java() {
        let topic = "test_topic".into();
        let sub_string = "".into();
        let type_ = Some(ExpressionType::TAG.into());
        let subscription_data = FilterAPI::build(&topic, &sub_string, type_).unwrap();

        assert_eq!(subscription_data.topic.as_str(), topic);
        assert_eq!(subscription_data.sub_string, SubscriptionData::SUB_ALL);
    }

    #[test]
    fn build_returns_error_for_empty_sub_string_and_non_tag_expression_type() {
        let topic = "test_topic".into();
        let sub_string = "".into();
        let type_ = Some(ExpressionType::SQL92.into());
        let result = FilterAPI::build(&topic, &sub_string, type_);

        assert!(result.is_err());
    }
}
