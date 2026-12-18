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

use std::cmp::Ordering;
use std::fmt;
use std::time::SystemTime;
use std::time::UNIX_EPOCH;

use cheetah_string::CheetahString;
use rocketmq_error::{FilterCompileError, FilterCompileErrorKind};

use crate::expression::EvaluationContext;
use crate::expression::EvaluationError;
use crate::expression::Expression;
use crate::expression::Value;

mod compile_error;
// The admin evaluator shares the private parser and tree without exposing either.
#[path = "strict.rs"]
pub(super) mod strict;

use compile_error::SpannedToken;

const MAX_EXPRESSION_BYTES: usize = 64 * 1024;
const MAX_SQL_TOKENS: usize = 4_096;
const MAX_PARSE_NESTING: usize = 128;

fn current_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

pub(crate) fn compile_expression(expr: &str) -> Result<Box<dyn Expression>, FilterCompileError> {
    let trimmed = expr.trim();
    if trimmed.is_empty() {
        return Err(compile_error::empty_expression());
    }
    let position_offset = expr.len() - expr.trim_start().len();
    if trimmed.len() > MAX_EXPRESSION_BYTES {
        return Err(compile_error::lex_error(
            FilterCompileErrorKind::ExpressionTooLarge,
            position_offset + MAX_EXPRESSION_BYTES,
        ));
    }

    let mut parser = Parser::new(trimmed, position_offset)?;
    let root = parser.parse_selector()?;
    Ok(Box::new(SqlExpression {
        source: trimmed.to_string(),
        root,
        syntax: parser.syntax,
    }))
}

struct SqlExpression {
    source: String,
    root: ExprNode,
    syntax: OperandSyntax,
}

impl Expression for SqlExpression {
    fn evaluate(&self, context: &dyn EvaluationContext) -> Result<Value, EvaluationError> {
        Ok(match self.root.evaluate_bool(context, self.syntax)? {
            Some(value) => Value::Boolean(value),
            None => Value::Null,
        })
    }
}

impl fmt::Display for SqlExpression {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.source)
    }
}

#[derive(Debug, Clone, PartialEq)]
enum ExprNode {
    Literal(Value),
    // Java represents unary minus as an expression, even when the numeric value is folded.
    NegatedNumber(Value),
    Property(CheetahString),
    Now,
    Not(Box<ExprNode>),
    Logical {
        op: LogicalOp,
        left: Box<ExprNode>,
        right: Box<ExprNode>,
    },
    Compare {
        op: CompareOp,
        left: Box<ExprNode>,
        right: Box<ExprNode>,
    },
    IsNull {
        expr: Box<ExprNode>,
        negated: bool,
    },
    InList {
        expr: Box<ExprNode>,
        items: Vec<Value>,
        negated: bool,
    },
    Between {
        expr: Box<ExprNode>,
        low: Box<ExprNode>,
        high: Box<ExprNode>,
        negated: bool,
    },
    StringMatch {
        op: StringMatchOp,
        expr: Box<ExprNode>,
        search: CheetahString,
        negated: bool,
    },
}

impl ExprNode {
    fn literal(&self) -> Option<&Value> {
        match self {
            Self::Literal(value) | Self::NegatedNumber(value) => Some(value),
            _ => None,
        }
    }

    fn evaluate(&self, context: &dyn EvaluationContext, syntax: OperandSyntax) -> Result<Value, EvaluationError> {
        match self {
            ExprNode::Literal(value) | ExprNode::NegatedNumber(value) => Ok(value.clone()),
            ExprNode::Property(name) => Ok(context
                .get_string(name.as_str())
                .map(Value::String)
                .unwrap_or(Value::Null)),
            ExprNode::Now => Ok(Value::Long(current_millis() as i64)),
            ExprNode::Not(expr) => Ok(match expr.evaluate_bool(context, syntax)? {
                Some(value) => Value::Boolean(!value),
                None => Value::Null,
            }),
            ExprNode::Logical { op, left, right } => {
                let left = left.evaluate_bool(context, syntax)?;
                Ok(match op.eval(left, || right.evaluate_bool(context, syntax))? {
                    Some(value) => Value::Boolean(value),
                    None => Value::Null,
                })
            }
            ExprNode::Compare { op, left, right } => {
                let left = left.evaluate(context, syntax)?;
                let right = right.evaluate(context, syntax)?;
                let result = match (syntax, op) {
                    (OperandSyntax::Grouped, CompareOp::Eq | CompareOp::Ne) => {
                        grouped_equality(&left, &right)?.map(|equal| equal ^ (*op == CompareOp::Ne))
                    }
                    _ => eval_compare_values(*op, &left, &right)?,
                };
                Ok(match result {
                    Some(value) => Value::Boolean(value),
                    None => Value::Null,
                })
            }
            ExprNode::IsNull { expr, negated } => {
                let is_null = matches!(expr.evaluate(context, syntax)?, Value::Null);
                Ok(Value::Boolean(if *negated { !is_null } else { is_null }))
            }
            ExprNode::InList { expr, items, negated } => {
                let value = expr.evaluate(context, syntax)?;
                if matches!(value, Value::Null) {
                    return Ok(Value::Null);
                }

                let mut result_if_unmatched = Value::Boolean(*negated);
                for item in items {
                    match eval_compare_values(CompareOp::Eq, &value, item)? {
                        Some(true) => return Ok(Value::Boolean(!*negated)),
                        Some(false) => {}
                        None => result_if_unmatched = Value::Null,
                    }
                }

                Ok(result_if_unmatched)
            }
            ExprNode::Between {
                expr,
                low,
                high,
                negated,
            } => {
                let value = expr.evaluate(context, syntax)?;
                let (logical, lower_op, upper_op) = if *negated {
                    (LogicalOp::Or, CompareOp::Lt, CompareOp::Gt)
                } else {
                    (LogicalOp::And, CompareOp::Gte, CompareOp::Lte)
                };
                let lower = eval_compare_values(lower_op, &value, &low.evaluate(context, syntax)?)?;
                let result = logical.eval(lower, || {
                    eval_compare_values(upper_op, &value, &high.evaluate(context, syntax)?)
                })?;
                Ok(match result {
                    Some(value) => Value::Boolean(value),
                    None => Value::Null,
                })
            }
            ExprNode::StringMatch {
                op,
                expr,
                search,
                negated,
            } => {
                if search.is_empty() {
                    return Ok(Value::Boolean(false));
                }

                let Value::String(subject) = expr.evaluate(context, syntax)? else {
                    return Ok(Value::Boolean(false));
                };

                let matched = match op {
                    StringMatchOp::Contains => subject.contains(search.as_str()),
                    StringMatchOp::StartsWith => subject.starts_with(search.as_str()),
                    StringMatchOp::EndsWith => subject.ends_with(search.as_str()),
                };

                Ok(Value::Boolean(if *negated { !matched } else { matched }))
            }
        }
    }

    fn evaluate_bool(
        &self,
        context: &dyn EvaluationContext,
        syntax: OperandSyntax,
    ) -> Result<Option<bool>, EvaluationError> {
        Ok(match self.evaluate(context, syntax)? {
            Value::Null => None,
            Value::Boolean(value) => Some(value),
            Value::Long(number) => Some(number != 0),
            Value::Double(number) => Some(number != 0.0),
            // Java's boolean cast only accepts an actual Boolean property value.
            Value::String(string) => Some(syntax == OperandSyntax::Legacy && string.eq_ignore_ascii_case("true")),
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LogicalOp {
    And,
    Or,
}

impl LogicalOp {
    fn eval(
        self,
        left: Option<bool>,
        evaluate_right: impl FnOnce() -> Result<Option<bool>, EvaluationError>,
    ) -> Result<Option<bool>, EvaluationError> {
        match self {
            LogicalOp::And => {
                if left == Some(false) {
                    return Ok(Some(false));
                }
                let right = evaluate_right()?;
                Ok(match (left, right) {
                    (Some(true), Some(false)) | (None, Some(false)) => Some(false),
                    (Some(true), Some(true)) => Some(true),
                    (Some(true), None) | (None, Some(true)) | (None, None) => None,
                    _ => unreachable!("left was already checked for false"),
                })
            }
            LogicalOp::Or => {
                if left == Some(true) {
                    return Ok(Some(true));
                }
                let right = evaluate_right()?;
                Ok(match (left, right) {
                    (Some(false), Some(true)) | (None, Some(true)) => Some(true),
                    (Some(false), Some(false)) => Some(false),
                    (Some(false), None) | (None, Some(false)) | (None, None) => None,
                    _ => unreachable!("left was already checked for true"),
                })
            }
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CompareOp {
    Eq,
    Ne,
    Gt,
    Gte,
    Lt,
    Lte,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StringMatchOp {
    Contains,
    StartsWith,
    EndsWith,
}

fn grouped_equality(left: &Value, right: &Value) -> Result<Option<bool>, EvaluationError> {
    // ComparisonExpression.createEqual tests the left operand first when exactly
    // one side is null. Two null results compare equal.
    let equal = match (left, right) {
        (Value::Null, Value::Null) => true,
        (Value::Null, _) => return Ok(None),
        (_, Value::Null) => false,
        (Value::String(text), Value::Boolean(value)) => text.eq_ignore_ascii_case("true") == *value,
        // The Java 5.5 comparator accepts string-to-boolean conversion only with
        // the string on the left. The reverse order fails during evaluation.
        (Value::Boolean(_), Value::String(_)) => {
            return Err(EvaluationError::InvalidOperation(CheetahString::from_static_str(
                "cannot compare a boolean left operand with a string right operand",
            )))
        }
        (Value::String(text), Value::Long(value)) | (Value::Long(value), Value::String(text)) => {
            // Java narrows the unsigned decimal literal to Integer before applying unary minus.
            let parsed = if value.unsigned_abs() <= i32::MAX as u64 {
                text.parse::<i32>().map(i64::from)
            } else {
                text.parse::<i64>()
            };
            parsed.map_err(|_| {
                EvaluationError::InvalidOperation(CheetahString::from_static_str("invalid integer comparison operand"))
            })? == *value
        }
        (Value::String(text), Value::Double(value)) | (Value::Double(value), Value::String(text)) => {
            let text = text.trim_matches(|c: char| c <= ' ');
            let text = text.strip_suffix(['f', 'F', 'd', 'D']).unwrap_or(text);
            let parsed = text.parse::<f64>().map_err(|_| {
                EvaluationError::InvalidOperation(CheetahString::from_static_str(
                    "invalid floating-point comparison operand",
                ))
            })?;
            parsed.total_cmp(value) == Ordering::Equal
        }
        _ => return eval_compare_values(CompareOp::Eq, left, right),
    };
    Ok(Some(equal))
}

fn eval_compare_values(op: CompareOp, left: &Value, right: &Value) -> Result<Option<bool>, EvaluationError> {
    if matches!(left, Value::Null) || matches!(right, Value::Null) {
        return Ok(None);
    }

    match (op, left, right) {
        (CompareOp::Eq, Value::String(left), Value::String(right)) => return Ok(Some(left == right)),
        (CompareOp::Ne, Value::String(left), Value::String(right)) => return Ok(Some(left != right)),
        _ => {}
    }

    if let (Some(left), Some(right)) = (coerce_numeric(left), coerce_numeric(right)) {
        let ordering = left.partial_cmp(&right).ok_or_else(|| {
            EvaluationError::InvalidOperation(CheetahString::from_static_str(
                "numeric comparison returned no ordering",
            ))
        })?;

        return Ok(Some(match op {
            CompareOp::Eq => ordering == Ordering::Equal,
            CompareOp::Ne => ordering != Ordering::Equal,
            CompareOp::Gt => ordering == Ordering::Greater,
            CompareOp::Gte => matches!(ordering, Ordering::Greater | Ordering::Equal),
            CompareOp::Lt => ordering == Ordering::Less,
            CompareOp::Lte => matches!(ordering, Ordering::Less | Ordering::Equal),
        }));
    }

    if let (Some(left), Some(right)) = (coerce_boolean_literal(left), coerce_boolean_literal(right)) {
        return match op {
            CompareOp::Eq => Ok(Some(left == right)),
            CompareOp::Ne => Ok(Some(left != right)),
            CompareOp::Gt | CompareOp::Gte | CompareOp::Lt | CompareOp::Lte => Err(EvaluationError::InvalidOperation(
                CheetahString::from_static_str("boolean ordering comparison is not supported"),
            )),
        };
    }

    match op {
        CompareOp::Eq => Ok(Some(stringify_value(left) == stringify_value(right))),
        CompareOp::Ne => Ok(Some(stringify_value(left) != stringify_value(right))),
        CompareOp::Gt | CompareOp::Gte | CompareOp::Lt | CompareOp::Lte => Err(EvaluationError::InvalidOperation(
            CheetahString::from_static_str("ordering comparison requires numeric operands"),
        )),
    }
}

fn coerce_boolean_literal(value: &Value) -> Option<bool> {
    match value {
        Value::Boolean(boolean) => Some(*boolean),
        Value::String(string) if string.eq_ignore_ascii_case("true") => Some(true),
        Value::String(string) if string.eq_ignore_ascii_case("false") => Some(false),
        _ => None,
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Number {
    Long(i64),
    Double(f64),
}

impl From<Number> for Value {
    fn from(number: Number) -> Self {
        match number {
            Number::Long(value) => Self::Long(value),
            Number::Double(value) => Self::Double(value),
        }
    }
}

impl Number {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        match (self, other) {
            (Self::Long(left), Self::Long(right)) => Some(left.cmp(right)),
            (Self::Double(left), Self::Double(right)) => left.partial_cmp(right),
            (Self::Long(left), Self::Double(right)) => (*left as f64).partial_cmp(right),
            (Self::Double(left), Self::Long(right)) => left.partial_cmp(&(*right as f64)),
        }
    }
}

fn coerce_numeric(value: &Value) -> Option<Number> {
    match value {
        Value::Long(number) => Some(Number::Long(*number)),
        Value::Double(number) => Some(Number::Double(*number)),
        Value::String(string) => {
            if let Ok(number) = string.parse::<i64>() {
                Some(Number::Long(number))
            } else if let Ok(number) = string.parse::<f64>() {
                number.is_finite().then_some(Number::Double(number))
            } else {
                None
            }
        }
        _ => None,
    }
}

fn stringify_value(value: &Value) -> String {
    match value {
        Value::Boolean(boolean) => boolean.to_string(),
        Value::String(string) => string.to_string(),
        Value::Long(number) => number.to_string(),
        Value::Double(number) => number.to_string(),
        Value::Null => "null".to_string(),
    }
}

#[derive(Debug, Clone, PartialEq)]
enum Token {
    Plus,
    Ident(CheetahString),
    String(CheetahString),
    Number(Number),
    NegatedNumber(Number),
    Boolean(bool),
    Null,
    Now,
    LParen,
    RParen,
    Comma,
    Eq,
    Ne,
    Gt,
    Gte,
    Lt,
    Lte,
    And,
    Or,
    Not,
    Is,
    In,
    Between,
    Contains,
    StartsWith,
    EndsWith,
    End,
}

impl Token {
    fn is_predicate_suffix(&self) -> bool {
        matches!(
            self,
            Self::Eq
                | Self::Ne
                | Self::Lt
                | Self::Lte
                | Self::Gt
                | Self::Gte
                | Self::Is
                | Self::Not
                | Self::In
                | Self::Between
                | Self::Contains
                | Self::StartsWith
                | Self::EndsWith
        )
    }

    fn matches_kind(&self, expected: &Self) -> bool {
        std::mem::discriminant(self) == std::mem::discriminant(expected)
    }

    fn into_constant(self) -> Option<Value> {
        match self {
            Self::String(value) => Some(Value::String(value)),
            Self::Number(value) | Self::NegatedNumber(value) => Some(value.into()),
            Self::Boolean(value) => Some(Value::Boolean(value)),
            Self::Null => Some(Value::Null),
            _ => None,
        }
    }

    fn into_expression(self) -> Option<ExprNode> {
        match self {
            Self::Ident(name) => Some(ExprNode::Property(name)),
            Self::Now => Some(ExprNode::Now),
            Self::NegatedNumber(value) => Some(ExprNode::NegatedNumber(value.into())),
            token => token.into_constant().map(ExprNode::Literal),
        }
    }
}

struct Lexer<'a> {
    input: &'a str,
    bytes: &'a [u8],
    cursor: usize,
    position_offset: usize,
}

impl<'a> Lexer<'a> {
    fn new(input: &'a str, position_offset: usize) -> Self {
        Self {
            input,
            bytes: input.as_bytes(),
            cursor: 0,
            position_offset,
        }
    }

    fn next_token(&mut self) -> Result<SpannedToken, FilterCompileError> {
        self.skip_whitespace_and_comments()?;
        if self.cursor >= self.bytes.len() {
            return Ok(SpannedToken::new(Token::End, self.position_offset + self.cursor));
        }

        let position = self.position_offset + self.cursor;
        let byte = self.bytes[self.cursor];
        let token = match byte {
            b'+' => {
                self.cursor += 1;
                Token::Plus
            }
            b'(' => {
                self.cursor += 1;
                Token::LParen
            }
            b')' => {
                self.cursor += 1;
                Token::RParen
            }
            b',' => {
                self.cursor += 1;
                Token::Comma
            }
            b'=' => {
                self.cursor += 1;
                Token::Eq
            }
            b'!' if self.peek_byte(1) == Some(b'=') => {
                self.cursor += 2;
                Token::Ne
            }
            b'!' => {
                return Err(compile_error::lex_error(
                    FilterCompileErrorKind::UnexpectedToken,
                    position,
                ))
            }
            b'<' => {
                if self.peek_byte(1) == Some(b'=') {
                    self.cursor += 2;
                    Token::Lte
                } else if self.peek_byte(1) == Some(b'>') {
                    self.cursor += 2;
                    Token::Ne
                } else {
                    self.cursor += 1;
                    Token::Lt
                }
            }
            b'>' => {
                if self.peek_byte(1) == Some(b'=') {
                    self.cursor += 2;
                    Token::Gte
                } else {
                    self.cursor += 1;
                    Token::Gt
                }
            }
            b'\'' => self.read_string(position)?,
            b'0'..=b'9' | b'.' => Token::Number(self.read_number(position)?),
            b'-' => Token::NegatedNumber(self.read_number(position)?),
            _ if is_ident_start(byte) => self.read_identifier(),
            _ => {
                return Err(compile_error::lex_error(
                    FilterCompileErrorKind::UnexpectedToken,
                    position,
                ))
            }
        };
        Ok(SpannedToken::new(token, position))
    }

    fn read_string(&mut self, position: usize) -> Result<Token, FilterCompileError> {
        self.cursor += 1;
        let mut string = String::new();
        let mut start = self.cursor;
        while self.cursor < self.bytes.len() {
            if self.bytes[self.cursor] == b'\'' {
                string.push_str(&self.input[start..self.cursor]);
                if self.peek_byte(1) == Some(b'\'') {
                    string.push('\'');
                    self.cursor += 2;
                    start = self.cursor;
                    continue;
                }
                self.cursor += 1;
                return Ok(Token::String(CheetahString::from_string(string)));
            }

            self.cursor += 1;
        }

        Err(compile_error::lex_error(
            FilterCompileErrorKind::UnexpectedToken,
            position,
        ))
    }

    fn read_number(&mut self, position: usize) -> Result<Number, FilterCompileError> {
        let start = self.cursor;
        if self.bytes[self.cursor] == b'-' {
            self.cursor += 1;
            self.skip_whitespace_and_comments()?;
        }
        let magnitude_start = self.cursor;
        if !matches!(self.bytes[self.cursor..], [b'0'..=b'9', ..] | [b'.', b'0'..=b'9', ..]) {
            return Err(compile_error::lex_error(
                FilterCompileErrorKind::UnexpectedToken,
                position,
            ));
        }
        while self.cursor < self.bytes.len() && self.bytes[self.cursor].is_ascii_digit() {
            self.cursor += 1;
        }

        let mut is_double = false;
        if self.cursor < self.bytes.len() && self.bytes[self.cursor] == b'.' {
            is_double = true;
            self.cursor += 1;
            while self.cursor < self.bytes.len() && self.bytes[self.cursor].is_ascii_digit() {
                self.cursor += 1;
            }
        }

        if self.cursor < self.bytes.len() && matches!(self.bytes[self.cursor], b'e' | b'E') {
            is_double = true;
            self.cursor += 1;
            if self.cursor < self.bytes.len() && matches!(self.bytes[self.cursor], b'+' | b'-') {
                self.cursor += 1;
            }
            let exponent_start = self.cursor;
            while self.cursor < self.bytes.len() && self.bytes[self.cursor].is_ascii_digit() {
                self.cursor += 1;
            }
            if exponent_start == self.cursor {
                return Err(compile_error::lex_error(
                    FilterCompileErrorKind::InvalidNumber,
                    position,
                ));
            }
        }

        // Keep parsing the signed literal as a whole so i64::MIN stays representable.
        let signed;
        let token = if magnitude_start > start + 1 {
            signed = format!("-{}", &self.input[magnitude_start..self.cursor]);
            signed.as_str()
        } else {
            &self.input[start..self.cursor]
        };
        if is_double {
            let value = token
                .parse::<f64>()
                .map_err(|_| compile_error::lex_error(FilterCompileErrorKind::InvalidNumber, position))?;
            if !value.is_finite() {
                return Err(compile_error::lex_error(
                    FilterCompileErrorKind::InvalidNumber,
                    position,
                ));
            }
            Ok(Number::Double(value))
        } else {
            if matches!(self.peek_byte(0), Some(b'l' | b'L')) && !token.trim_start_matches('-').starts_with('0') {
                self.cursor += 1;
            }
            token
                .parse::<i64>()
                .map(Number::Long)
                .map_err(|_| compile_error::lex_error(FilterCompileErrorKind::InvalidNumber, position))
        }
    }

    fn read_identifier(&mut self) -> Token {
        let start = self.cursor;
        self.cursor += 1;
        while self.cursor < self.bytes.len() && is_ident_part(self.bytes[self.cursor]) {
            self.cursor += 1;
        }

        let ident = &self.input[start..self.cursor];
        match ident {
            word if word.eq_ignore_ascii_case("AND") => Token::And,
            word if word.eq_ignore_ascii_case("OR") => Token::Or,
            word if word.eq_ignore_ascii_case("NOT") => Token::Not,
            word if word.eq_ignore_ascii_case("IS") => Token::Is,
            word if word.eq_ignore_ascii_case("IN") => Token::In,
            word if word.eq_ignore_ascii_case("BETWEEN") => Token::Between,
            word if word.eq_ignore_ascii_case("CONTAINS") => Token::Contains,
            word if word.eq_ignore_ascii_case("STARTSWITH") => Token::StartsWith,
            word if word.eq_ignore_ascii_case("ENDSWITH") => Token::EndsWith,
            word if word.eq_ignore_ascii_case("TRUE") => Token::Boolean(true),
            word if word.eq_ignore_ascii_case("FALSE") => Token::Boolean(false),
            word if word.eq_ignore_ascii_case("NULL") => Token::Null,
            word if word.eq_ignore_ascii_case("NOW") => Token::Now,
            _ => Token::Ident(CheetahString::from_slice(ident)),
        }
    }

    fn peek_byte(&self, offset: usize) -> Option<u8> {
        self.bytes.get(self.cursor + offset).copied()
    }

    fn skip_whitespace_and_comments(&mut self) -> Result<(), FilterCompileError> {
        loop {
            while self.cursor < self.bytes.len() && self.bytes[self.cursor].is_ascii_whitespace() {
                self.cursor += 1;
            }
            let remaining = &self.input[self.cursor..];
            if let Some(comment) = remaining.strip_prefix("/*") {
                let end = comment.find("*/").ok_or_else(|| {
                    compile_error::lex_error(
                        FilterCompileErrorKind::UnexpectedToken,
                        self.position_offset + self.cursor,
                    )
                })?;
                self.cursor += 2 + end + 2;
            } else if remaining.starts_with("--") {
                self.cursor += remaining.find(['\r', '\n']).unwrap_or(remaining.len());
            } else {
                return Ok(());
            }
        }
    }
}

fn is_ident_start(byte: u8) -> bool {
    byte.is_ascii_alphabetic() || matches!(byte, b'_' | b'$')
}

fn is_ident_part(byte: u8) -> bool {
    is_ident_start(byte) || byte.is_ascii_digit() || matches!(byte, b'.')
}

struct ParsedOperand {
    expr: ExprNode,
    position: usize,
    grouped: bool,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum OperandSyntax {
    Legacy,
    Grouped,
}

impl ParsedOperand {
    fn unsupported(&self) -> FilterCompileError {
        compile_error::semantic_error(FilterCompileErrorKind::UnsupportedOperand, self.position)
    }

    fn check_ordering(&self) -> Result<(), FilterCompileError> {
        match self.expr {
            ExprNode::Property(_)
            | ExprNode::Now
            | ExprNode::NegatedNumber(_)
            | ExprNode::Literal(Value::Long(_) | Value::Double(_)) => Ok(()),
            _ => Err(self.unsupported()),
        }
    }

    fn check_equality(&self, right: &Self) -> Result<(), FilterCompileError> {
        if matches!(self.expr, ExprNode::Literal(Value::Null)) {
            return Err(self.unsupported());
        }
        // Java checks constant compatibility in operand order. Predicates and unary
        // expressions can evaluate to the same values without being constants.
        match (&self.expr, &right.expr) {
            (_, ExprNode::Literal(Value::Null))
            | (
                ExprNode::Literal(Value::Boolean(_)),
                ExprNode::Literal(Value::Long(_) | Value::Double(_) | Value::String(_)),
            ) => Err(right.unsupported()),
            _ => Ok(()),
        }
    }
}

struct Parser {
    tokens: Vec<SpannedToken>,
    cursor: usize,
    nesting: usize,
    syntax: OperandSyntax,
    uses_grouped_operand: bool,
}

impl Parser {
    fn new(expr: &str, position_offset: usize) -> Result<Self, FilterCompileError> {
        let mut lexer = Lexer::new(expr, position_offset);
        let mut tokens = Vec::new();
        loop {
            let token = lexer.next_token()?;
            let is_end = token.token == Token::End;
            tokens.push(token);
            if tokens.len() > MAX_SQL_TOKENS {
                return Err(compile_error::lex_error(
                    FilterCompileErrorKind::TooManyTokens,
                    tokens
                        .last()
                        .map_or(position_offset + expr.len(), |token| token.position),
                ));
            }
            if is_end {
                break;
            }
        }

        Ok(Self {
            tokens,
            cursor: 0,
            nesting: 0,
            syntax: OperandSyntax::Legacy,
            uses_grouped_operand: false,
        })
    }

    fn parse_selector(&mut self) -> Result<ExprNode, FilterCompileError> {
        let legacy_error = match self.parse_complete_expression() {
            Ok(expr) => return Ok(expr),
            Err(error) => error,
        };
        if !self.uses_grouped_operand && !self.tokens.iter().any(|token| token.token == Token::LParen) {
            return Err(legacy_error);
        }

        // Reuse the tokens. A group used as an operand selects Java precedence and
        // comparison semantics for the expression, including earlier subexpressions.
        let legacy_saw_operand_group = self.uses_grouped_operand;
        self.cursor = 0;
        self.syntax = OperandSyntax::Grouped;
        self.uses_grouped_operand = false;
        let result = self.parse_complete_expression();
        if legacy_saw_operand_group || self.uses_grouped_operand {
            result
        } else {
            Err(legacy_error)
        }
    }

    fn parse_complete_expression(&mut self) -> Result<ExprNode, FilterCompileError> {
        let position = self.position();
        let root = self.parse_expression()?;
        self.expect_end()?;
        self.check_boolean(&root, position)?;
        Ok(root)
    }

    fn check_boolean(&self, expr: &ExprNode, position: usize) -> Result<(), FilterCompileError> {
        if self.syntax == OperandSyntax::Grouped
            && matches!(
                expr,
                ExprNode::NegatedNumber(_) | ExprNode::Literal(Value::Long(_) | Value::Double(_) | Value::String(_))
            )
        {
            return Err(compile_error::semantic_error(
                FilterCompileErrorKind::UnsupportedOperand,
                position,
            ));
        }
        Ok(())
    }

    fn nested<T>(
        &mut self,
        parse: impl FnOnce(&mut Self) -> Result<T, FilterCompileError>,
    ) -> Result<T, FilterCompileError> {
        if self.nesting >= MAX_PARSE_NESTING {
            return Err(compile_error::nesting_limit_exceeded(self.position()));
        }
        self.nesting += 1;
        let result = parse(self);
        self.nesting -= 1;
        result
    }

    fn parse_expression(&mut self) -> Result<ExprNode, FilterCompileError> {
        self.parse_or()
    }

    fn parse_or(&mut self) -> Result<ExprNode, FilterCompileError> {
        let left_position = self.position();
        let mut expr = self.parse_and()?;
        while self.consume(Token::Or) {
            self.check_boolean(&expr, left_position)?;
            let right_position = self.position();
            let right = self.parse_and()?;
            self.check_boolean(&right, right_position)?;
            expr = ExprNode::Logical {
                op: LogicalOp::Or,
                left: Box::new(expr),
                right: Box::new(right),
            };
        }
        Ok(expr)
    }

    fn parse_and(&mut self) -> Result<ExprNode, FilterCompileError> {
        let left_position = self.position();
        let mut expr = self.parse_not()?;
        while self.consume(Token::And) {
            self.check_boolean(&expr, left_position)?;
            let right_position = self.position();
            let right = self.parse_not()?;
            self.check_boolean(&right, right_position)?;
            expr = ExprNode::Logical {
                op: LogicalOp::And,
                left: Box::new(expr),
                right: Box::new(right),
            };
        }
        Ok(expr)
    }

    fn parse_not(&mut self) -> Result<ExprNode, FilterCompileError> {
        if self.syntax == OperandSyntax::Legacy && self.consume(Token::Not) {
            let expression = self.nested(Self::parse_not)?;
            return Ok(ExprNode::Not(Box::new(expression)));
        }

        self.parse_primary()
    }

    fn parse_primary(&mut self) -> Result<ExprNode, FilterCompileError> {
        if self.syntax == OperandSyntax::Legacy && self.consume(Token::LParen) {
            let expr = self.nested(Self::parse_expression)?;
            self.expect(Token::RParen)?;
            self.uses_grouped_operand |= self.peek().token.is_predicate_suffix();
            return Ok(expr);
        }
        let left = self.parse_value()?;
        let grouped = left.grouped;
        let suffix_start = self.cursor;
        let expr = self.parse_predicate(left);
        self.uses_grouped_operand |= grouped && self.cursor != suffix_start;
        expr
    }

    fn parse_predicate(&mut self, left: ParsedOperand) -> Result<ExprNode, FilterCompileError> {
        if self.consume(Token::Is) {
            let negated = self.consume(Token::Not);
            self.expect(Token::Null)?;
            return Ok(ExprNode::IsNull {
                expr: Box::new(left.expr),
                negated,
            });
        }

        let negated_special = self.consume(Token::Not);
        if self.consume(Token::In) {
            if self.syntax == OperandSyntax::Grouped && !matches!(left.expr, ExprNode::Property(_)) {
                return Err(left.unsupported());
            }
            return self.parse_in_list(left.expr, negated_special);
        }
        if self.consume(Token::Between) {
            return self.parse_between(left, negated_special);
        }
        if self.consume(Token::Contains) {
            return self.parse_string_match(left.expr, StringMatchOp::Contains, negated_special);
        }
        if self.consume(Token::StartsWith) {
            return self.parse_string_match(left.expr, StringMatchOp::StartsWith, negated_special);
        }
        if self.consume(Token::EndsWith) {
            return self.parse_string_match(left.expr, StringMatchOp::EndsWith, negated_special);
        }
        if negated_special {
            return Err(compile_error::parse_error(self.position()));
        }

        if let Some(op) = self.parse_compare_op() {
            let right = self.parse_value()?;
            self.uses_grouped_operand |= right.grouped;
            if self.syntax == OperandSyntax::Grouped {
                match op {
                    CompareOp::Eq | CompareOp::Ne => left.check_equality(&right)?,
                    CompareOp::Lt | CompareOp::Lte | CompareOp::Gt | CompareOp::Gte => {
                        left.check_ordering()?;
                        right.check_ordering()?;
                    }
                }
            }
            return Ok(ExprNode::Compare {
                op,
                left: Box::new(left.expr),
                right: Box::new(right.expr),
            });
        }

        Ok(left.expr)
    }

    fn parse_value(&mut self) -> Result<ParsedOperand, FilterCompileError> {
        // Java treats unary plus as the identity on the following operand.
        let has_unary_plus = self.peek().token == Token::Plus;
        while self.consume(Token::Plus) {}
        let SpannedToken { token, position } = self.next();
        if self.syntax == OperandSyntax::Grouped && token == Token::Not {
            let operand = self.nested(Self::parse_value)?;
            self.check_boolean(&operand.expr, operand.position)?;
            return Ok(ParsedOperand {
                expr: ExprNode::Not(Box::new(operand.expr)),
                position,
                grouped: operand.grouped,
            });
        }
        if token == Token::LParen {
            if self.syntax == OperandSyntax::Legacy {
                self.uses_grouped_operand = true;
                return Err(compile_error::parse_error(position));
            }
            self.uses_grouped_operand |= has_unary_plus;
            let expr = self.nested(Self::parse_expression)?;
            self.expect(Token::RParen)?;
            return Ok(ParsedOperand {
                expr,
                position,
                grouped: true,
            });
        }

        let expr = token
            .into_expression()
            .ok_or_else(|| compile_error::parse_error(position))?;
        Ok(ParsedOperand {
            expr,
            position,
            grouped: false,
        })
    }

    fn parse_constant_value(&mut self) -> Result<Value, FilterCompileError> {
        let SpannedToken { token, position } = self.next();
        let value = token
            .into_constant()
            .ok_or_else(|| compile_error::parse_error(position))?;
        if self.syntax == OperandSyntax::Grouped && !matches!(value, Value::String(_)) {
            return Err(compile_error::semantic_error(
                FilterCompileErrorKind::UnsupportedOperand,
                position,
            ));
        }
        Ok(value)
    }

    fn parse_in_list(&mut self, left: ExprNode, negated: bool) -> Result<ExprNode, FilterCompileError> {
        self.expect(Token::LParen)?;
        let mut items = vec![self.parse_constant_value()?];
        while self.consume(Token::Comma) {
            items.push(self.parse_constant_value()?);
        }
        self.expect(Token::RParen)?;
        Ok(ExprNode::InList {
            expr: Box::new(left),
            items,
            negated,
        })
    }

    fn parse_between(&mut self, left: ParsedOperand, negated: bool) -> Result<ExprNode, FilterCompileError> {
        let low_position = self.position();
        let low = self.parse_value()?;
        self.expect(Token::And)?;
        let high_position = self.position();
        let high = self.parse_value()?;
        self.uses_grouped_operand |= low.grouped || high.grouped;
        if self.syntax == OperandSyntax::Grouped {
            left.check_ordering()?;
            low.check_ordering()?;
            high.check_ordering()?;
        }

        // Java checks bound order only for BETWEEN with two constants.
        let check_bounds = self.syntax == OperandSyntax::Legacy
            || (!negated && matches!((&low.expr, &high.expr), (ExprNode::Literal(_), ExprNode::Literal(_))));
        if let Some((low_value, high_value)) = low.expr.literal().zip(high.expr.literal()).filter(|_| check_bounds) {
            let error = if matches!(low_value, Value::Null) || matches!(high_value, Value::Null) {
                Some(compile_error::semantic_error(
                    FilterCompileErrorKind::InvalidBetweenBounds,
                    if matches!(low_value, Value::Null) {
                        low_position
                    } else {
                        high_position
                    },
                ))
            } else {
                match eval_compare_values(CompareOp::Lte, low_value, high_value) {
                    Ok(Some(false)) => Some(compile_error::semantic_error(
                        FilterCompileErrorKind::InvalidBetweenBounds,
                        high_position,
                    )),
                    Ok(Some(true) | None) => None,
                    Err(_) => Some(compile_error::semantic_error(
                        FilterCompileErrorKind::UnsupportedOperand,
                        high_position,
                    )),
                }
            };
            if let Some(error) = error {
                return Err(error);
            }
        }

        Ok(ExprNode::Between {
            expr: Box::new(left.expr),
            low: Box::new(low.expr),
            high: Box::new(high.expr),
            negated,
        })
    }

    fn parse_string_match(
        &mut self,
        left: ExprNode,
        op: StringMatchOp,
        negated: bool,
    ) -> Result<ExprNode, FilterCompileError> {
        let token = self.next();
        let Token::String(search) = token.token else {
            return Err(compile_error::semantic_error(
                FilterCompileErrorKind::UnsupportedOperand,
                token.position,
            ));
        };
        Ok(ExprNode::StringMatch {
            op,
            expr: Box::new(left),
            search,
            negated,
        })
    }

    fn parse_compare_op(&mut self) -> Option<CompareOp> {
        if self.consume(Token::Eq) {
            Some(CompareOp::Eq)
        } else if self.consume(Token::Ne) {
            Some(CompareOp::Ne)
        } else if self.consume(Token::Gte) {
            Some(CompareOp::Gte)
        } else if self.consume(Token::Gt) {
            Some(CompareOp::Gt)
        } else if self.consume(Token::Lte) {
            Some(CompareOp::Lte)
        } else if self.consume(Token::Lt) {
            Some(CompareOp::Lt)
        } else {
            None
        }
    }

    fn expect_end(&self) -> Result<(), FilterCompileError> {
        match &self.peek().token {
            Token::End => Ok(()),
            _ => Err(compile_error::parse_error(self.position())),
        }
    }

    fn expect(&mut self, kind: Token) -> Result<(), FilterCompileError> {
        if self.consume(kind) {
            Ok(())
        } else {
            Err(compile_error::parse_error(self.position()))
        }
    }

    fn consume(&mut self, kind: Token) -> bool {
        if self.peek().token.matches_kind(&kind) {
            self.cursor += 1;
            true
        } else {
            false
        }
    }

    fn next(&mut self) -> SpannedToken {
        let token = self.peek().clone();
        self.cursor += 1;
        token
    }

    fn peek(&self) -> &SpannedToken {
        self.tokens
            .get(self.cursor)
            .unwrap_or_else(|| self.tokens.last().expect("parser always has EOF"))
    }

    fn position(&self) -> usize {
        self.peek().position
    }
}

#[cfg(test)]
mod tests {
    use super::compile_expression;
    use super::current_millis;
    use super::MAX_EXPRESSION_BYTES;
    use super::MAX_PARSE_NESTING;
    use super::MAX_SQL_TOKENS;
    use crate::expression::EmptyEvaluationContext;
    use crate::expression::EvaluationError;
    use crate::expression::MessageEvaluationContext;
    use crate::expression::Value;

    fn evaluate(expr: &str, pairs: &[(&str, &str)]) -> Result<Value, EvaluationError> {
        let expression = compile_expression(expr).expect("expression should compile");
        let mut context = MessageEvaluationContext::new();
        for (key, value) in pairs {
            context.put(*key, *value);
        }
        expression.evaluate(&context)
    }

    fn compile_error(expr: &str) -> rocketmq_error::FilterCompileError {
        match compile_expression(expr) {
            Ok(_) => panic!("expression should be rejected"),
            Err(error) => error,
        }
    }

    #[test]
    fn compile_rejects_empty_expression() {
        let error = compile_error("   ");
        assert_eq!(error.kind(), rocketmq_error::FilterCompileErrorKind::EmptyExpression);
    }

    #[test]
    fn compile_rejects_oversized_and_deeply_nested_expressions() {
        let oversized = "x".repeat(MAX_EXPRESSION_BYTES + 1);
        assert_eq!(
            compile_error(&oversized).kind(),
            rocketmq_error::FilterCompileErrorKind::ExpressionTooLarge
        );

        let deeply_nested = format!(
            "{}flag{}",
            "(".repeat(MAX_PARSE_NESTING + 1),
            ")".repeat(MAX_PARSE_NESTING + 1)
        );
        assert_eq!(
            compile_error(&deeply_nested).kind(),
            rocketmq_error::FilterCompileErrorKind::NestingLimitExceeded
        );

        let too_many_tokens = "flag OR ".repeat(MAX_SQL_TOKENS / 2 + 1) + "flag";
        assert_eq!(
            compile_error(&too_many_tokens).kind(),
            rocketmq_error::FilterCompileErrorKind::TooManyTokens
        );
    }

    #[test]
    fn evaluate_basic_comparison() {
        let value = evaluate(
            "color = 'blue' AND retries >= 3",
            &[("color", "blue"), ("retries", "3")],
        )
        .expect("evaluation should succeed");
        assert_eq!(value, Value::Boolean(true));
    }

    #[test]
    fn evaluate_adjacent_large_integer_properties() {
        let pairs = [("id", "9007199254740993")];
        for (selector, expected) in [
            ("id = 9007199254740992", false),
            ("id > 9007199254740992", true),
            ("id IN (9007199254740992, 9007199254740994)", false),
            ("id BETWEEN 9007199254740993 AND 9007199254740993", true),
        ] {
            assert_eq!(
                evaluate(selector, &pairs).unwrap(),
                Value::Boolean(expected),
                "{selector}"
            );
        }
    }

    #[test]
    fn evaluate_distinct_small_floats_consistently() {
        let value = evaluate("ratio <> 1e-17 AND ratio < 1e-17", &[("ratio", "0.0")]).unwrap();
        assert_eq!(value, Value::Boolean(true));
    }

    #[test]
    fn string_equality_preserves_spelling_in_comparisons_and_in_lists() {
        let pairs = [("code", "001"), ("flag", "TRUE")];
        for (selector, expected) in [
            ("code = '1'", false),
            ("code <> '1'", true),
            ("code IN ('1', '002')", false),
            ("code NOT IN ('1', '002')", true),
            ("code NOT IN ('001', '002')", false),
            ("flag = 'true'", false),
            ("code = 1 AND flag = TRUE", true),
        ] {
            assert_eq!(
                evaluate(selector, &pairs).unwrap(),
                Value::Boolean(expected),
                "{selector}"
            );
        }
    }

    #[test]
    fn compile_rejects_reversed_adjacent_large_integer_bounds() {
        let error = compile_error("id BETWEEN 9223372036854775807 AND 9223372036854775806");
        assert_eq!(
            error.kind(),
            rocketmq_error::FilterCompileErrorKind::InvalidBetweenBounds
        );
    }

    #[test]
    fn evaluate_boolean_cast_and_null_logic() {
        let expression = compile_expression("flag OR missing").expect("expression should compile");
        let mut context = MessageEvaluationContext::new();
        context.put("flag", "false");
        assert_eq!(expression.evaluate(&context).unwrap(), Value::Null);

        let expression = compile_expression("flag AND missing").expect("expression should compile");
        assert_eq!(expression.evaluate(&context).unwrap(), Value::Boolean(false));
    }

    #[test]
    fn evaluate_is_null() {
        let value = evaluate("missing IS NULL", &[]).expect("evaluation should succeed");
        assert_eq!(value, Value::Boolean(true));

        let value = evaluate("present IS NOT NULL", &[("present", "x")]).expect("evaluation should succeed");
        assert_eq!(value, Value::Boolean(true));
    }

    #[test]
    fn evaluate_in_and_not_in() {
        let value = evaluate("region IN ('hz', 'sh', 'bj')", &[("region", "sh")]).expect("evaluation should succeed");
        assert_eq!(value, Value::Boolean(true));

        let value =
            evaluate("region NOT IN ('hz', 'sh', 'bj')", &[("region", "cd")]).expect("evaluation should succeed");
        assert_eq!(value, Value::Boolean(true));

        let value = evaluate("region NOT IN ('hz', 'sh', 'bj')", &[]).expect("evaluation should succeed");
        assert_eq!(value, Value::Null);
    }

    #[test]
    fn evaluate_in_lists_with_null_members() {
        let properties = [("region", "cd")];
        for (selector, expected) in [
            ("region NOT IN ('hz', NULL)", Value::Null),
            ("region IN (NULL, 'hz')", Value::Null),
            ("region IN (NULL, 'cd')", Value::Boolean(true)),
            ("region NOT IN (NULL, 'cd')", Value::Boolean(false)),
            ("region IN ('cd', NULL)", Value::Boolean(true)),
            ("region NOT IN ('cd', NULL)", Value::Boolean(false)),
        ] {
            assert_eq!(evaluate(selector, &properties).unwrap(), expected, "{selector}");
        }
    }

    #[test]
    fn evaluate_between_and_not_between() {
        let value = evaluate("price BETWEEN 10 AND 20", &[("price", "15")]).expect("evaluation should succeed");
        assert_eq!(value, Value::Boolean(true));

        let value = evaluate("price NOT BETWEEN 10 AND 20", &[("price", "25")]).expect("evaluation should succeed");
        assert_eq!(value, Value::Boolean(true));
    }

    #[test]
    fn range_predicates_only_compare_the_upper_bound_when_needed() {
        for (selector, expected) in [
            ("price BETWEEN 10 AND upper", false),
            ("price NOT BETWEEN 10 AND upper", true),
        ] {
            assert_eq!(
                evaluate(selector, &[("price", "5"), ("upper", "bad")]).unwrap(),
                Value::Boolean(expected),
                "{selector}"
            );
            assert!(matches!(
                evaluate(selector, &[("price", "12"), ("upper", "bad")]),
                Err(EvaluationError::InvalidOperation(_))
            ));
        }
    }

    #[test]
    fn range_predicates_combine_unknown_lower_bounds_with_the_upper_bound() {
        let properties = [("price", "5")];
        for (selector, expected) in [
            ("price BETWEEN missing AND 4", Value::Boolean(false)),
            ("price NOT BETWEEN missing AND 4", Value::Boolean(true)),
            ("price BETWEEN missing AND 6", Value::Null),
            ("price NOT BETWEEN missing AND 6", Value::Null),
        ] {
            assert_eq!(evaluate(selector, &properties).unwrap(), expected, "{selector}");
        }
    }

    #[test]
    fn evaluate_string_match_extensions() {
        let value = evaluate("name CONTAINS 'mq'", &[("name", "rocketmq-rust")]).expect("evaluation should succeed");
        assert_eq!(value, Value::Boolean(true));

        let value =
            evaluate("name STARTSWITH 'rocket'", &[("name", "rocketmq-rust")]).expect("evaluation should succeed");
        assert_eq!(value, Value::Boolean(true));

        let value = evaluate("name ENDSWITH 'rust'", &[("name", "rocketmq-rust")]).expect("evaluation should succeed");
        assert_eq!(value, Value::Boolean(true));

        let value =
            evaluate("name NOT CONTAINS 'java'", &[("name", "rocketmq-rust")]).expect("evaluation should succeed");
        assert_eq!(value, Value::Boolean(true));

        let value = evaluate("missing NOT CONTAINS 'java'", &[]).expect("evaluation should succeed");
        assert_eq!(value, Value::Boolean(false));
    }

    #[test]
    fn evaluate_now_keyword() {
        let before = current_millis() as i64 - 1;
        let value = evaluate("ts <= NOW", &[("ts", &before.to_string())]).expect("evaluation should succeed");
        assert_eq!(value, Value::Boolean(true));
    }

    #[test]
    fn evaluate_boolean_literal_comparison() {
        let value =
            evaluate("a = TRUE OR b = FALSE", &[("a", "true"), ("b", "true")]).expect("evaluation should succeed");
        assert_eq!(value, Value::Boolean(true));
    }

    #[test]
    fn ordering_comparison_rejects_non_numeric_strings() {
        let error = evaluate("a BETWEEN 0 AND 100", &[("a", "abc")]).expect_err("evaluation should fail");
        assert!(matches!(error, EvaluationError::InvalidOperation(_)));
        assert!(error.to_string().contains("numeric operands"));
    }

    #[test]
    fn compile_rejects_illegal_between_bounds() {
        let error = compile_error("a BETWEEN 10 AND 0");
        assert_eq!(
            error.kind(),
            rocketmq_error::FilterCompileErrorKind::InvalidBetweenBounds
        );
    }

    #[test]
    fn compile_rejects_non_string_contains_operand() {
        let error = compile_error("a CONTAINS 1");
        assert_eq!(error.kind(), rocketmq_error::FilterCompileErrorKind::UnsupportedOperand);
    }

    #[test]
    fn evaluates_parenthesized_operands() {
        let properties = [("amount", "2"), ("flag", "1")];
        for (selector, expected) in [
            ("amount = (2)", Value::Boolean(true)),
            ("(amount) = (2)", Value::Boolean(true)),
            ("(amount) > (flag)", Value::Boolean(true)),
            ("amount > ((2))", Value::Boolean(false)),
            ("amount BETWEEN (1) AND (3)", Value::Boolean(true)),
            ("(amount) IN ('2')", Value::Boolean(true)),
            ("(amount) NOT IN ('2')", Value::Boolean(false)),
            ("(amount = 2) = (flag = 1)", Value::Boolean(true)),
            ("(amount = 2) AND (flag = 1)", Value::Boolean(true)),
            ("(missing) = (2)", Value::Null),
            ("NOT ((amount) = 3 OR (missing) IS NOT NULL)", Value::Boolean(true)),
        ] {
            assert_eq!(evaluate(selector, &properties).unwrap(), expected, "{selector}");
        }
        for selector in ["amount = ()", "amount = (2", "amount BETWEEN (3) AND (1)"] {
            assert!(compile_expression(selector).is_err(), "{selector}");
        }
    }

    #[test]
    fn rejects_invalid_grouped_operands_at_compile_time() {
        for selector in [
            "amount > (flag = 1)",
            "(amount = 2) < flag",
            "amount >= +(TRUE)",
            "amount <= ('2')",
            "(amount = 2) BETWEEN 1 AND 2",
            "amount BETWEEN (flag = 1) AND 2",
            "amount NOT BETWEEN 1 AND (flag = 1)",
            "(amount = 2) IN ('true')",
            "((amount = 2)) NOT IN ('false')",
            "(2) IN ('2')",
        ] {
            let error = compile_error(selector);
            assert_eq!(
                error.kind(),
                rocketmq_error::FilterCompileErrorKind::UnsupportedOperand,
                "{selector}"
            );
            assert_eq!(error.position(), selector.find('('), "{selector}");
        }
    }

    #[test]
    fn grouped_selectors_bind_prefix_not_before_the_predicate() {
        let properties = [("amount", "2")];
        for (selector, expected) in [
            ("NOT (amount) = 3", false),
            ("NOT amount = (3)", false),
            ("NOT ((amount) = 3)", true),
            ("(amount) NOT IN ('3')", true),
            ("NOT NOT (amount) = FALSE", true),
            ("NOT amount = 3", true),
        ] {
            assert_eq!(
                evaluate(selector, &properties).unwrap(),
                Value::Boolean(expected),
                "{selector}"
            );
        }
        assert_eq!(evaluate("(missing) = NOT (amount)", &properties).unwrap(), Value::Null);
        assert_eq!(
            compile_error("NOT (amount) IN ('3')").kind(),
            rocketmq_error::FilterCompileErrorKind::UnsupportedOperand
        );
    }

    #[test]
    fn grouped_equality_distinguishes_left_right_and_two_null_results() {
        let properties = [("amount", "2")];
        for (selector, expected) in [
            ("(amount = 2) <> (missing = 1)", Value::Boolean(true)),
            ("(missing = 2) = (missing = 1)", Value::Boolean(true)),
            ("(missing = 1) <> (amount = 2)", Value::Null),
            ("(missing = 2) <> (missing = 1)", Value::Boolean(false)),
            ("(amount) = (missing)", Value::Boolean(false)),
            ("(missing) = (2)", Value::Null),
            ("amount <> missing", Value::Null),
        ] {
            assert_eq!(evaluate(selector, &properties).unwrap(), expected, "{selector}");
        }
    }

    #[test]
    fn grouped_equality_converts_property_values_in_operand_order() {
        let properties = [("text", "true"), ("other", "abc"), ("number", "2")];
        for (selector, expected) in [
            ("NOT (text) = TRUE", true),
            ("(text) = (TRUE)", true),
            ("(other) = (FALSE)", true),
            ("(number) <> (2)", false),
            ("(2.0) = (number)", true),
        ] {
            assert_eq!(
                evaluate(selector, &properties).unwrap(),
                Value::Boolean(expected),
                "{selector}"
            );
        }
        for selector in ["(TRUE) = (text)", "(other) = (2)", "(2.5) = (other)"] {
            assert!(evaluate(selector, &properties).is_err(), "{selector}");
        }
    }

    #[test]
    fn grouped_equality_rejects_invalid_operands_during_compilation() {
        for (selector, invalid) in [
            ("amount = (NULL) OR amount = 2", "(NULL)"),
            ("(NULL) <> amount", "(NULL)"),
            ("(amount) = NULL", "NULL"),
            ("NULL <> (amount)", "NULL"),
            ("(TRUE) = (1)", "(1)"),
            ("FALSE <> (('false'))", "(('false'))"),
            ("(+TRUE) = 2.5", "2.5"),
            ("flag = 1 AND (amount = ((NULL)))", "((NULL))"),
            ("amount = (TRUE = 1)", "1"),
            ("amount = (NOT 1)", "1"),
            ("(TRUE) = (flag OR 'x')", "'x'"),
            ("(amount = NULL) = (flag = 1)", "NULL"),
            ("amount = NULL OR amount = (2)", "NULL"),
        ] {
            let error = compile_error(selector);
            assert_eq!(
                error.kind(),
                rocketmq_error::FilterCompileErrorKind::UnsupportedOperand,
                "{selector}"
            );
            assert_eq!(error.position(), selector.find(invalid), "{selector}");
        }
    }

    #[test]
    fn grouped_equality_preserves_valid_operands_and_ungrouped_selectors() {
        let properties = [("amount", "2"), ("flag", "1")];
        for (selector, expected) in [
            ("(NULL) IS NULL", Value::Boolean(true)),
            ("(missing) = (2)", Value::Null),
            ("(amount = 2) = (flag = 1)", Value::Boolean(true)),
            ("(1) = (TRUE)", Value::Boolean(false)),
            ("(FALSE) <> (TRUE)", Value::Boolean(true)),
            ("TRUE = ((-0))", Value::Boolean(false)),
            ("(FALSE) <> -2.5", Value::Boolean(true)),
            ("(TRUE) = (amount = 2)", Value::Boolean(true)),
            ("(amount = NULL)", Value::Null),
            ("TRUE = 1", Value::Boolean(false)),
        ] {
            assert_eq!(evaluate(selector, &properties).unwrap(), expected, "{selector}");
        }
    }

    #[test]
    fn grouped_comparisons_check_the_other_operands() {
        for (selector, invalid) in [
            ("(amount) < TRUE", "TRUE"),
            ("'2' > (amount)", "'2'"),
            ("(amount) BETWEEN 1 AND '3'", "'3'"),
            ("(amount) NOT IN ('2', 3)", "3"),
        ] {
            let error = compile_error(selector);
            assert_eq!(
                error.kind(),
                rocketmq_error::FilterCompileErrorKind::UnsupportedOperand,
                "{selector}"
            );
            assert_eq!(error.position(), selector.find(invalid), "{selector}");
        }
        for (selector, expected) in [
            ("amount NOT BETWEEN (4) AND 2", true),
            ("amount BETWEEN (-1) AND (-2)", false),
            ("(amount NOT BETWEEN 4 AND 2) = (TRUE)", true),
            ("amount IN (1, 2)", true),
        ] {
            assert_eq!(
                evaluate(selector, &[("amount", "2")]).unwrap(),
                Value::Boolean(expected),
                "{selector}"
            );
        }
    }

    #[test]
    fn evaluates_unary_plus_on_scalar_operands() {
        let properties = [("amount", "2"), ("minimum", "1")];
        for (selector, expected) in [
            ("amount >= +2", true),
            ("amount > +2", false),
            ("amount BETWEEN + 1 AND +2L", true),
            ("+amount = ++amount", true),
            ("amount > +.5", true),
            ("amount > + /* bound */ minimum", true),
        ] {
            assert_eq!(
                evaluate(selector, &properties).unwrap(),
                Value::Boolean(expected),
                "{selector}"
            );
        }
        for selector in ["amount > +", "amount + 2 = 4"] {
            assert!(compile_expression(selector).is_err(), "{selector}");
        }
    }

    #[test]
    fn unary_minus_allows_whitespace_and_comments_before_numbers() {
        for (selector, expected) in [
            ("temperature <= - 2", true),
            ("temperature > - 2", false),
            ("temperature BETWEEN - 4 AND - 1", true),
            ("temperature = - /* bound */ 3L", true),
            ("temperature = - -- bound\n3", true),
            ("temperature < - .5", true),
            ("temperature > - 1e1", true),
        ] {
            let value = evaluate(selector, &[("temperature", "-3")]).unwrap();
            assert_eq!(value, Value::Boolean(expected), "{selector}");
        }
        for selector in [
            "temperature > -",
            "temperature > - /* missing */",
            "temperature - 2 = 1",
        ] {
            assert!(compile_expression(selector).is_err(), "{selector}");
        }
    }

    #[test]
    fn decimal_long_suffix_in_selectors() {
        for (selector, property) in [
            ("id = 42L", "42"),
            ("id = -42l", "-42"),
            ("id BETWEEN 9007199254740993l AND 9007199254740993L", "9007199254740993"),
            ("id = 9223372036854775807L", "9223372036854775807"),
        ] {
            assert_eq!(evaluate(selector, &[("id", property)]).unwrap(), Value::Boolean(true));
        }
        for selector in [
            "id = 0L",
            "id = 01L",
            "id = 1.5L",
            "id = 1e2L",
            "id = 1LL",
            "id = 9223372036854775808L",
        ] {
            assert!(compile_expression(selector).is_err(), "{selector}");
        }
    }

    #[test]
    fn compile_rejects_invalid_number_exponent() {
        let error = compile_error("a = 1e");
        assert_eq!(error.kind(), rocketmq_error::FilterCompileErrorKind::InvalidNumber);
    }

    #[test]
    fn ignores_comments_between_sql_tokens() {
        for (selector, expected) in [
            ("price /* unit */ >= 9", true),
            ("price /* unit */ >= 10", false),
            ("price -- unit\r\n >= 9", true),
            ("price -- unit\n >= 10", false),
            ("price >= 9 -- trailing", true),
            ("/*价*/price/**/-- unit\r>=-1", true),
            ("note = '/* -- */'", true),
        ] {
            let actual = evaluate(selector, &[("price", "9"), ("note", "/* -- */")]).unwrap();
            assert_eq!(actual, Value::Boolean(expected), "{selector}");
        }
        assert_eq!(compile_error("  price /* unfinished").position(), Some(8));
        assert!(compile_expression("/* only */").is_err());
    }

    #[test]
    fn compile_supports_escaped_quotes() {
        let value = evaluate("name = 'rock''et'", &[("name", "rock'et")]).expect("evaluation should succeed");
        assert_eq!(value, Value::Boolean(true));
    }

    #[test]
    fn compile_rejects_trailing_tokens() {
        let error = compile_error("a = 1 2");
        assert_eq!(error.kind(), rocketmq_error::FilterCompileErrorKind::UnexpectedToken);
    }

    #[test]
    fn evaluate_missing_value_as_null() {
        let expression = compile_expression("missing").expect("expression should compile");
        let value = expression
            .evaluate(&EmptyEvaluationContext)
            .expect("evaluation should succeed");
        assert_eq!(value, Value::Null);
    }
}
