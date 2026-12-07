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

use std::sync::Arc;

use rocketmq_error::Error;
use rocketmq_filter::expression::MessageEvaluationContext;
use rocketmq_filter::expression::Value;
use rocketmq_filter::filter::Filter;
use rocketmq_filter::filter::FilterCompileErrorKind;
use rocketmq_filter::filter::FilterCompileSource;
use rocketmq_filter::filter::FilterCompileStage;
use rocketmq_filter::filter::FilterFactory;

fn sql92_filter_from_factory() -> Arc<dyn Filter> {
    FilterFactory::instance()
        .get("SQL92")
        .expect("the factory registers SQL92 during static initialization")
}

#[test]
fn factory_trait_object_compiles_and_evaluates_through_the_typed_api() {
    let filter = sql92_filter_from_factory();
    let expression = filter
        .try_compile("color = 'blue' AND retries >= 3")
        .expect("valid SQL92 expression should compile");
    let mut context = MessageEvaluationContext::new();
    context.put("color", "blue");
    context.put("retries", "5");

    assert_eq!(expression.evaluate(&context).unwrap(), Value::Boolean(true));
}

#[test]
fn sql92_accepts_fractional_literals_without_a_leading_zero() {
    let filter = sql92_filter_from_factory();
    let mut context = MessageEvaluationContext::new();
    context.put("ratio", "0.5");

    for (selector, expected) in [
        ("ratio = .5", true),
        ("ratio > -.5", true),
        ("ratio = -.5", false),
        ("ratio = .5E+0", true),
        ("ratio < .5e-1", false),
    ] {
        let expression = filter.try_compile(selector).unwrap();
        assert_eq!(
            expression.evaluate(&context).unwrap(),
            Value::Boolean(expected),
            "{selector}"
        );
    }

    for selector in ["ratio = .", "ratio = -.", "ratio = .E1"] {
        let Err(error) = filter.try_compile(selector) else {
            panic!("expected {selector} to fail");
        };
        assert_eq!(error.kind(), FilterCompileErrorKind::UnexpectedToken);
        assert_eq!(error.position(), Some(8));
    }
}

#[test]
fn sql92_string_literals_preserve_utf8_and_escaped_quotes() {
    let filter = sql92_filter_from_factory();
    let mut context = MessageEvaluationContext::new();
    context.put("label", "café'猫🚀");
    for selector in ["label = 'café''猫🚀'", "label CONTAINS '猫🚀'"] {
        let expression = filter.try_compile(selector).unwrap();
        assert_eq!(
            expression.evaluate(&context).unwrap(),
            Value::Boolean(true),
            "{selector}"
        );
    }
}

#[test]
fn factory_trait_object_typed_failures_preserve_safe_canonical_metadata() {
    let filter = sql92_filter_from_factory();
    let submitted = "  name = '秘密' @";
    let error = match filter.try_compile(submitted) {
        Ok(_) => panic!("the unexpected token should be rejected"),
        Err(error) => error,
    };

    assert_eq!(error.kind(), FilterCompileErrorKind::UnexpectedToken);
    assert_eq!(error.stage(), FilterCompileStage::Lex);
    assert_eq!(error.position(), submitted.find('@'));
    assert_eq!(error.source(), Some(FilterCompileSource::Sql92));

    let canonical: Error = error.into();
    assert_eq!(canonical.descriptor(), &rocketmq_error::PROTOCOL_FILTER_INVALID);
    for rendered in [
        error.to_string(),
        format!("{error:?}"),
        error.context().to_string(),
        canonical.to_string(),
        format!("{canonical:?}"),
        canonical.context().to_string(),
    ] {
        assert!(!rendered.contains(submitted));
        assert!(!rendered.contains("秘密"));
    }
}
