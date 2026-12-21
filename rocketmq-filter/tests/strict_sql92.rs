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

use rocketmq_filter::expression::{EvaluationContext, EvaluationError, MessageEvaluationContext, Value};
use rocketmq_filter::filter::StrictMatch::{Match, NoMatch, Unknown};
use rocketmq_filter::filter::{compile_strict, Filter, SqlFilter};

#[test]
fn a_timeout_is_neither_zero_nor_a_confirmed_null() {
    let selector = compile_strict("lag > 10000 AND clients = 0").unwrap();
    assert_eq!(selector.columns(), &["clients".into(), "lag".into()].into());
    let row = |lag, clients: Option<Value>| {
        selector
            .evaluate(|name| match name {
                "lag" => Some(Value::Long(lag)),
                "clients" => clients.clone(),
                _ => panic!("unexpected column {name}"),
            })
            .unwrap()
    };
    assert_eq!(row(5, None), NoMatch);
    assert_eq!(row(20_000, None), Unknown);
    assert_eq!(row(20_000, Some(Value::Null)), NoMatch);
    assert_eq!(row(20_000, Some(Value::Long(0))), Match);

    let owner = compile_strict("owner IS NULL").unwrap();
    assert_eq!(owner.evaluate(|_| None).unwrap(), Unknown);
    assert_eq!(owner.evaluate(|_| Some(Value::Null)).unwrap(), Match);
    assert_eq!(
        owner.evaluate(|_| Some(Value::String("orders".into()))).unwrap(),
        NoMatch
    );
}

#[test]
fn column_names_come_from_all_operands_even_if_never_read() {
    let selector = compile_strict(
        "TRUE OR (a.b BETWEEN floor AND ceiling AND a.b > other AND tag IN ('ignored', 'a.b') AND stamp <= NOW)",
    )
    .unwrap();
    assert_eq!(
        selector.columns().iter().map(String::as_str).collect::<Vec<_>>(),
        ["a.b", "ceiling", "floor", "other", "stamp", "tag"]
    );
    assert_eq!(selector.evaluate(|_| panic!("short-circuited branch")).unwrap(), Match);
    assert!(compile_strict("TRUE").unwrap().columns().is_empty());
}

#[test]
fn null_remains_a_distinct_outcome_inside_nested_predicates() {
    for (condition, expected) in [
        ("FALSE AND flag", NoMatch),
        ("TRUE OR flag", Match),
        ("TRUE AND flag", Unknown),
        ("FALSE OR flag", Unknown),
        ("NOT flag", Unknown),
        ("NULL AND flag", NoMatch),
        ("NOT (NULL AND flag)", Unknown),
        ("NULL OR flag", Unknown),
        ("NOT (NULL OR flag)", NoMatch),
        ("NOT (flag AND FALSE)", Match),
        ("(flag = 1) = (other = 0)", Unknown),
        ("(flag IS NULL) = (TRUE)", Unknown),
        ("flag > 5 OR flag <= 5", Unknown),
        ("flag IS NULL OR flag IS NOT NULL", Unknown),
    ] {
        let predicate = compile_strict(condition).unwrap();
        assert_eq!(predicate.evaluate(|_| None).unwrap(), expected, "{condition}");
    }
}

#[test]
fn unread_predicates_have_their_own_nullability() {
    for (condition, possible_null) in [
        ("x = 3", true),
        ("3 < x", true),
        ("x <> y", true),
        ("x IN ('a', 'b')", true),
        ("x NOT IN ('a', 'b')", true),
        ("x BETWEEN 2 AND 5", true),
        ("x NOT BETWEEN 2 AND 5", true),
        ("x IS NULL", false),
        ("x IS NOT NULL", false),
        ("x STARTSWITH 'a'", false),
        ("x NOT ENDSWITH 'b'", false),
        ("x CONTAINS 'c'", false),
    ] {
        let selector = compile_strict(condition).unwrap();
        assert_eq!(selector.evaluate(|_| None).unwrap(), Unknown, "{condition}");
        let nested = compile_strict(&format!("({condition}) IS NULL")).unwrap();
        assert_eq!(
            nested.evaluate(|_| None).unwrap(),
            if possible_null { Unknown } else { NoMatch },
            "{condition}"
        );
    }
}

#[test]
fn known_columns_keep_sql92_comparisons_and_short_circuits() {
    let lookup = |name: &str| {
        Some(match name {
            "in_sync" => Value::Boolean(false),
            "disk" => Value::Double(0.9),
            "lag" => Value::Long(9_007_199_254_740_993),
            "word" => Value::String("false".into()),
            "empty" => Value::Null,
            "unreachable" => panic!("short-circuited operand was read"),
            _ => return None,
        })
    };
    for (condition, expected) in [
        ("disk > 0.8 OR in_sync = FALSE", Match),
        ("NOT in_sync", Match),
        ("lag > 9007199254740992", Match),
        ("word", NoMatch),
        ("empty NOT CONTAINS 'x'", NoMatch),
        ("NOT (empty CONTAINS 'x')", Match),
        ("(word > 2) CONTAINS ''", NoMatch),
        ("unreachable NOT CONTAINS ''", NoMatch),
        ("unreachable STARTSWITH ''", NoMatch),
        ("unreachable ENDSWITH ''", NoMatch),
        ("NOT (empty = 5)", NoMatch),
        ("lag NOT IN (1, 2, NULL)", NoMatch),
        ("1 BETWEEN 2 AND unreachable", NoMatch),
        ("1 NOT BETWEEN 2 AND unreachable", Match),
        ("(empty = 2) = (empty = 1)", Match),
        ("FALSE AND word > 2", NoMatch),
    ] {
        assert_eq!(
            compile_strict(condition).unwrap().evaluate(lookup).unwrap(),
            expected,
            "{condition}"
        );
    }
    assert!(matches!(
        compile_strict("word > 2").unwrap().evaluate(lookup),
        Err(EvaluationError::InvalidOperation(_))
    ));
}

#[test]
fn compilation_reports_the_same_redacted_errors_and_limits_as_message_sql() {
    for text in [
        "".to_owned(),
        "  x = 'secret' AND )".to_owned(),
        "  x = (NULL)".to_owned(),
        " x BETWEEN 4 AND 1".to_owned(),
        format!("  {}", "a".repeat(65_537)),
        "a OR ".repeat(2_048) + "a",
        "NOT ".repeat(129) + "a",
    ] {
        let expected = SqlFilter.try_compile(&text).err().unwrap();
        assert_eq!(compile_strict(&text).unwrap_err(), expected);
    }
    let selector = compile_strict("name = 'secret'").unwrap();
    assert!(!format!("{selector:?}").contains("secret"));
}

#[test]
fn long_flat_chains_do_not_require_a_recursive_walk_per_term() {
    let filter = compile_strict(&("a OR ".repeat(2_047) + "b")).unwrap();
    assert_eq!(filter.columns().len(), 2);
    assert_eq!(filter.evaluate(|n| Some(Value::Boolean(n == "b"))).unwrap(), Match);
    assert_eq!(filter.evaluate(|_| None).unwrap(), Unknown);
}

// Use the unmodified message evaluator as an independent oracle on complete rows.
// A missing message property corresponds to a *confirmed* null in an admin row.
fn check_substitutions(condition: &str, samples: &[&str]) {
    let strict = compile_strict(condition).unwrap();
    let message = SqlFilter.try_compile(condition).unwrap();
    let values = samples.iter().copied().map(Some).chain([None]).collect::<Vec<_>>();
    for &a in &values {
        for &b in &values {
            for &c in &values {
                let mut context = MessageEvaluationContext::new();
                for (name, value) in [("a", a), ("b", b), ("c", c)] {
                    if let Some(text) = value {
                        context.put(name, text);
                    }
                }
                let observed = |key: &str| context.get_string(key).map(Value::String).unwrap_or(Value::Null);
                let expected = match message.evaluate(&context).unwrap() {
                    Value::Boolean(true) => Match,
                    Value::Boolean(false) | Value::Null => NoMatch,
                    value => panic!("unexpected SQL predicate result {value:?}"),
                };
                assert_eq!(
                    strict.evaluate(|key| Some(observed(key))).unwrap(),
                    expected,
                    "{condition} {context:?}"
                );
                for missing in strict.columns() {
                    let decision = strict.evaluate(|key| (key != missing).then(|| observed(key))).unwrap();
                    if decision != Unknown {
                        assert_eq!(decision, expected, "{condition} without {missing} in {context:?}");
                    }
                }
            }
        }
    }
}

#[test]
fn definite_decisions_survive_every_column_substitution() {
    for condition in [
        "a > 10000 AND b = 0 OR c IS NULL",
        "a BETWEEN b AND c",
        "NOT (a NOT BETWEEN b AND c) OR b >= 1",
        "a <= b AND (b <> c OR a = c)",
        "a NOT IN (0, 1, NULL) OR b IS NOT NULL AND c < 2",
        "NOT (a IS NULL AND b > 0) AND c IN (0, 1)",
        "(a = 1) = (b = 2) OR c IS NULL",
        "a > 5 OR a <= 5 AND b > c",
    ] {
        check_substitutions(condition, &["-1", "0", "1", "2", "5", "10000", "20000"]);
    }
    for condition in [
        "a STARTSWITH 'q' AND (b ENDSWITH 'z' OR c CONTAINS 'x')",
        "a NOT CONTAINS 'x' OR b NOT STARTSWITH 'q' AND c NOT ENDSWITH 'z'",
        "a IN ('q', 'x', 'z') OR NOT (b IS NULL AND c = 'q')",
        "NOT (a AND b) OR c IS NULL",
        "(a IS NULL) = (b IS NOT NULL) AND c <> 'true'",
    ] {
        check_substitutions(condition, &["", "q", "x", "z", "qxz", "true", "false"]);
    }
}
