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
use crate::next::ops::{BrokerResult, Results};
use crate::next::plan::{RecordedPlan, restore::Baseline, wire::operation_plan};

fn baseline(second: Outcome) -> Baseline {
    let original = RecordedPlan::capture(&operation_plan(true, true)).unwrap();
    let result = |outcome| BrokerResult {
        outcome,
        version: Some(3),
    };
    let receipts = Results::from([
        ("broker-a".into(), result(Outcome::Verified)),
        ("broker-b".into(), result(second)),
    ]);
    Baseline::new("7e91b0f4".into(), original, receipts).unwrap()
}

fn preview(baseline: &Baseline, enabled: bool) -> Review<'_> {
    let mut live = operation_plan(enabled, enabled);
    live.review
        .brokers
        .retain(|broker, _| !baseline.excluded.contains_key(broker));
    Review {
        baseline,
        inverse: live.inverse(baseline, None).unwrap(),
        step: None,
        queues: Default::default(),
        probe_cost: 0,
    }
}

fn options() -> change::Options {
    change::Options {
        context: None,
        context_file: None,
        cluster: None,
        apply: false,
        expect: None,
        annotation: Default::default(),
        max_calls: DEFAULT_MAX_CALLS,
        output: Format::Table,
    }
}

#[test]
fn apply_is_separate_from_the_prompt_and_wait_is_a_read() {
    let baseline = baseline(Outcome::Verified);
    let review = preview(&baseline, false);
    let mut options = options();
    assert_eq!(
        review.apply_command(&options, false).unwrap(),
        "rocketmq-rs undo op/7e91b0f4 --apply"
    );
    assert!(review.apply_command(&options, true).is_none());
    assert!(!review.to_string().contains("--apply"));
    options.apply = true;
    assert!(review.apply_command(&options, false).is_none());
    let hint = review.recovery_hint(&options).unwrap();
    assert_eq!(
        hint.command(),
        "rocketmq-rs wait prod:group/orders --until 'lag < 100' --hold 2m --timeout 15m"
    );
    let action = json!(hint);
    assert_eq!(action["effect"], "read");
    assert_eq!(action["argv"][4], "lag < 100");
    assert!(!action.to_string().contains("--apply"));
}

#[test]
fn keep_custom_target_and_budget_or_suppress_the_command() {
    let baseline = baseline(Outcome::Verified);
    let review = preview(&baseline, false);
    let mut options = options();
    options.max_calls = 80;
    options.cluster = Some("East".into());
    options.context_file = Some("/custom directory/contexts.toml".into());
    for cmd in [
        review.apply_command(&options, false).unwrap(),
        review.recovery_hint(&options).unwrap().command(),
    ] {
        assert!(cmd.contains("--context-file '/custom directory/contexts.toml'"));
        assert!(cmd.contains("--cluster East --max-calls 80"));
    }
    options.context_file = Some("/custom\nfile".into());
    assert!(review.apply_command(&options, false).is_none());
    assert!(review.recovery_hint(&options).is_none());
}

#[test]
fn no_recovery_for_no_op_excluded_or_reversed_changes() {
    let full = baseline(Outcome::Verified);
    let options = options();
    let noop = preview(&full, true);
    assert!(noop.apply_command(&options, false).is_none());
    assert!(noop.recovery_hint(&options).is_none());
    let mut inverse = preview(&full, false);
    let broker = inverse.inverse.plan.review.brokers.get_mut("broker-a").unwrap();
    let field = broker.fields.get_mut("consume-enable").unwrap();
    field.current = Some(Value::Toggle(true));
    field.target = Value::Toggle(false);
    assert!(inverse.recovery_hint(&options).is_none());
    let partial = baseline(Outcome::Unknown);
    let excluded = preview(&partial, false);
    assert!(excluded.apply_command(&options, false).is_none());
    assert!(excluded.recovery_hint(&options).is_none());
}
