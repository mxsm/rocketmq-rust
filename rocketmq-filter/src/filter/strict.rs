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

//! SQL92 selectors for admin rows with incomplete observations.

use std::collections::BTreeSet;
use std::fmt;

use rocketmq_error::{FilterCompileError, FilterCompileErrorKind};

use super::{
    compile_error, current_millis, eval_compare_values, grouped_equality, CompareOp, ExprNode, LogicalOp,
    OperandSyntax, Parser, StringMatchOp, MAX_EXPRESSION_BYTES,
};
use crate::expression::{EvaluationError, Value};

/// The decision for one row, after applying SQL's rule that only true selects a row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StrictMatch {
    /// Every possible outcome selects the row.
    Match,
    /// No possible outcome selects the row, including a confirmed SQL null.
    NoMatch,
    /// The available columns leave both possibilities open.
    Unknown,
}

/// An admin selector compiled once for repeated evaluation across rows.
pub struct StrictExpression {
    root: ExprNode,
    syntax: OperandSyntax,
    columns: BTreeSet<String>,
}

impl fmt::Debug for StrictExpression {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StrictExpression").finish_non_exhaustive()
    }
}

/// Compile a SQL92 condition for admin queries, keeping unread columns distinct from null.
///
/// # Errors
/// Returns the same structured syntax, semantic and size errors as the message parser.
///
/// # Examples
/// ```
/// use rocketmq_filter::expression::Value;
/// use rocketmq_filter::filter::{compile_strict, StrictMatch};
///
/// let filter = compile_strict("lag > 10000 AND clients = 0")?;
/// assert!(filter.columns().contains("clients"));
/// let decision = filter.evaluate(|column| match column {
///     "lag" => Some(Value::Long(20_000)),
///     _ => None, // No reply for the client count.
/// })?;
/// assert_eq!(decision, StrictMatch::Unknown);
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
pub fn compile_strict(expr: &str) -> Result<StrictExpression, FilterCompileError> {
    let trimmed = expr.trim();
    if trimmed.is_empty() {
        return Err(compile_error::empty_expression());
    }
    let offset = expr.len() - expr.trim_start().len();
    if trimmed.len() > MAX_EXPRESSION_BYTES {
        return Err(compile_error::lex_error(
            FilterCompileErrorKind::ExpressionTooLarge,
            offset + MAX_EXPRESSION_BYTES,
        ));
    }
    let mut parser = Parser::new(trimmed, offset)?;
    let root = parser.parse_selector()?;
    Ok(StrictExpression {
        columns: collect_columns(&root),
        syntax: parser.syntax,
        root,
    })
}

impl StrictExpression {
    /// Distinct column names in lexical order, including short-circuited branches.
    pub fn columns(&self) -> &BTreeSet<String> {
        &self.columns
    }

    /// Evaluate a row. Return `Some(Value::Null)` for a confirmed null and `None`
    /// for an unread column. Supply the same observation for each use of a name.
    /// Repeated uses of unread columns are considered independently, so the
    /// result can be conservative even when the conditions are correlated.
    ///
    /// # Errors
    /// Returns an evaluation error for invalid operations on observed values,
    /// such as ordering non-numeric strings.
    pub fn evaluate(&self, lookup: impl Fn(&str) -> Option<Value>) -> Result<StrictMatch, EvaluationError> {
        let row = Row {
            lookup: &lookup,
            syntax: self.syntax,
        };
        Ok(row.predicate(&self.root)?.decision())
    }
}

fn collect_columns(root: &ExprNode) -> BTreeSet<String> {
    let mut names = BTreeSet::new();
    let mut pending = vec![root];
    while let Some(node) = pending.pop() {
        match node {
            ExprNode::Property(name) => {
                names.insert(name.to_string());
            }
            ExprNode::Literal(_) | ExprNode::NegatedNumber(_) | ExprNode::Now => {}
            ExprNode::Not(expr)
            | ExprNode::IsNull { expr, .. }
            | ExprNode::InList { expr, .. }
            | ExprNode::StringMatch { expr, .. } => pending.push(expr),
            ExprNode::Logical { left, right, .. } | ExprNode::Compare { left, right, .. } => {
                pending.push(left);
                pending.push(right);
            }
            ExprNode::Between { expr, low, high, .. } => {
                pending.push(expr);
                pending.push(low);
                pending.push(high);
            }
        }
    }
    names
}

// Keep SQL null in the set until the final decision. For example, NOT must
// turn false into true while leaving null unchanged.
#[derive(Clone, Copy, PartialEq, Eq)]
struct SqlTruthSet(u8);

impl SqlTruthSet {
    const TRUE: Self = Self(1);
    const FALSE: Self = Self(2);
    const NULL: Self = Self(4);
    const BOOLEAN: Self = Self(Self::TRUE.0 | Self::FALSE.0);
    const ANY: Self = Self(Self::BOOLEAN.0 | Self::NULL.0);

    fn one(value: Option<bool>) -> Self {
        match value {
            Some(true) => Self::TRUE,
            Some(false) => Self::FALSE,
            None => Self::NULL,
        }
    }

    fn decision(self) -> StrictMatch {
        if self == Self::TRUE {
            StrictMatch::Match
        } else if self.0 & Self::TRUE.0 == 0 {
            StrictMatch::NoMatch
        } else {
            StrictMatch::Unknown
        }
    }

    fn union(self, apply: impl Fn(Option<bool>) -> Result<Self, EvaluationError>) -> Result<Self, EvaluationError> {
        let mut result = 0;
        for value in [Some(true), Some(false), None] {
            if self.0 & Self::one(value).0 != 0 {
                result |= apply(value)?.0;
            }
        }
        Ok(Self(result))
    }

    fn negate(self) -> Result<Self, EvaluationError> {
        self.union(|v| Ok(Self::one(v.map(|b| !b))))
    }

    fn logical(
        self,
        op: LogicalOp,
        right: impl FnOnce() -> Result<Self, EvaluationError>,
    ) -> Result<Self, EvaluationError> {
        if matches!((op, self), (LogicalOp::And, Self::FALSE) | (LogicalOp::Or, Self::TRUE)) {
            return Ok(self);
        }
        let right = right()?;
        self.union(|a| right.union(|b| op.eval(a, || Ok(b)).map(Self::one)))
    }
}

// A grouped predicate can itself be an operand, for example (lag > 5) IS NULL.
// Preserve its exact set instead of treating it as an unread scalar.
enum Operand {
    Known(Value),
    Unread,
    Predicate(SqlTruthSet),
}

impl Operand {
    fn test(
        &self,
        unread: SqlTruthSet,
        apply: impl Fn(&Value) -> Result<SqlTruthSet, EvaluationError>,
    ) -> Result<SqlTruthSet, EvaluationError> {
        match self {
            Self::Unread => Ok(unread),
            Self::Known(value) => apply(value),
            Self::Predicate(values) => values.union(|v| apply(&v.map_or(Value::Null, Value::Boolean))),
        }
    }

    fn compare(&self, op: CompareOp, other: &Self, syntax: OperandSyntax) -> Result<SqlTruthSet, EvaluationError> {
        self.test(SqlTruthSet::ANY, |left| {
            other.test(SqlTruthSet::ANY, |right| {
                let result = match (syntax, op) {
                    (OperandSyntax::Grouped, CompareOp::Eq | CompareOp::Ne) => {
                        grouped_equality(left, right)?.map(|equal| equal ^ (op == CompareOp::Ne))
                    }
                    _ => eval_compare_values(op, left, right)?,
                };
                Ok(SqlTruthSet::one(result))
            })
        })
    }
}

struct Row<'a> {
    lookup: &'a dyn Fn(&str) -> Option<Value>,
    syntax: OperandSyntax,
}

impl Row<'_> {
    fn operand(&self, expr: &ExprNode) -> Result<Operand, EvaluationError> {
        let result = match expr {
            ExprNode::Literal(value) | ExprNode::NegatedNumber(value) => return Ok(Operand::Known(value.clone())),
            ExprNode::Property(name) => return Ok((self.lookup)(name.as_str()).map_or(Operand::Unread, Operand::Known)),
            ExprNode::Now => return Ok(Operand::Known(Value::Long(current_millis() as i64))),
            ExprNode::Not(inner) => self.predicate(inner)?.negate()?,
            ExprNode::Logical { op, left, right } => self.left_chain(left)?.logical(*op, || self.predicate(right))?,
            ExprNode::Compare { op, left, right } => {
                self.operand(left)?.compare(*op, &self.operand(right)?, self.syntax)?
            }
            ExprNode::IsNull { expr, negated } => self.operand(expr)?.test(SqlTruthSet::BOOLEAN, |value| {
                Ok(SqlTruthSet::one(Some(value.is_null() ^ *negated)))
            })?,
            ExprNode::StringMatch { search, .. } if search.is_empty() => SqlTruthSet::FALSE,
            ExprNode::StringMatch {
                op,
                expr,
                search,
                negated,
            } => self.operand(expr)?.test(SqlTruthSet::BOOLEAN, |value| {
                let Value::String(text) = value else {
                    return Ok(SqlTruthSet::FALSE);
                };
                let matched = match op {
                    StringMatchOp::Contains => text.contains(search.as_str()),
                    StringMatchOp::StartsWith => text.starts_with(search.as_str()),
                    StringMatchOp::EndsWith => text.ends_with(search.as_str()),
                };
                Ok(SqlTruthSet::one(Some(matched ^ *negated)))
            })?,
            ExprNode::InList { expr, items, negated } => self.operand(expr)?.test(SqlTruthSet::ANY, |value| {
                let mut unmatched = SqlTruthSet::one(Some(*negated));
                for item in items {
                    match eval_compare_values(CompareOp::Eq, value, item)? {
                        Some(true) => return Ok(SqlTruthSet::one(Some(!*negated))),
                        Some(false) => {}
                        None => unmatched = SqlTruthSet::NULL,
                    }
                }
                Ok(unmatched)
            })?,
            ExprNode::Between {
                expr,
                low,
                high,
                negated,
            } => {
                let value = self.operand(expr)?;
                let lower = value.compare(CompareOp::Gte, &self.operand(low)?, self.syntax)?;
                let inside = lower.logical(LogicalOp::And, || {
                    value.compare(CompareOp::Lte, &self.operand(high)?, self.syntax)
                })?;
                if *negated {
                    inside.negate()?
                } else {
                    inside
                }
            }
        };
        Ok(Operand::Predicate(result))
    }

    fn predicate(&self, expr: &ExprNode) -> Result<SqlTruthSet, EvaluationError> {
        // Use SQL's boolean cast. In particular, the string "false" is not truthy.
        let value = match self.operand(expr)? {
            Operand::Unread => return Ok(SqlTruthSet::ANY),
            Operand::Predicate(values) => return Ok(values),
            Operand::Known(value) => value,
        };
        Ok(SqlTruthSet::one(match value {
            Value::Null => None,
            Value::Boolean(v) => Some(v),
            Value::Long(n) => Some(n != 0),
            Value::Double(n) => Some(n != 0.0),
            Value::String(s) => Some(self.syntax == OperandSyntax::Legacy && s.eq_ignore_ascii_case("true")),
        }))
    }

    // The parser bounds parenthesis nesting, but a flat chain of ANDs or ORs
    // can have thousands of nodes on the left. A single binary operator
    // needs no allocation here.
    fn left_chain(&self, mut node: &ExprNode) -> Result<SqlTruthSet, EvaluationError> {
        let mut pending = Vec::new();
        while let ExprNode::Logical { op, left, right } = node {
            pending.push((*op, right.as_ref()));
            node = left;
        }
        let mut result = self.predicate(node)?;
        for (op, right) in pending.into_iter().rev() {
            result = result.logical(op, || self.predicate(right))?;
        }
        Ok(result)
    }
}
