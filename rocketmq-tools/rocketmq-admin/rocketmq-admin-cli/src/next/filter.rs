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

//! Bind a strict SQL92 condition to physical reads before any cluster access.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::{self, Write};

use rocketmq_filter::expression::Value;
use rocketmq_filter::filter::{FilterCompileError, StrictExpression, StrictMatch, compile_strict};

use super::columns::{Kind, Read, UNITS, Unit};
use super::reads::Error;
use super::render::Record;

#[cfg(test)]
mod tests;

pub(super) const DEFAULT_MAX_CALLS: usize = 200;

#[derive(Debug)]
pub(super) enum PlanError {
    Condition(FilterCompileError),
    Column(&'static str),
    Evaluation,
    NoBrokers,
    Overflow,
    Budget {
        required: usize,
        limit: usize,
        symbolic: bool,
    },
    Incomplete,
    InventoryChanged,
}

impl fmt::Display for PlanError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Condition(error) => write!(f, "Invalid --where condition. {error}"),
            Self::Column(name) => write!(f, "Unknown column. Did you mean '{name}'? See --columns."),
            Self::Evaluation => f.write_str("Invalid SQL92 operation in --where."),
            Self::NoBrokers => f.write_str("Use a positive --broker-count."),
            Self::Overflow => f.write_str("Call count exceeds the supported range. Reduce the query scope."),
            Self::Budget {
                required,
                limit,
                symbolic,
            } => {
                let qualifier = if *symbolic { "at least " } else { "" };
                let noun = call_unit(*required);
                write!(
                    f,
                    "Query needs {qualifier}{required} {noun}, above the limit of {limit}. "
                )?;
                if *symbolic {
                    f.write_str("Supply missing counts before raising --max-calls.")
                } else {
                    write!(f, "Narrow the query or raise --max-calls to {required}.")
                }
            }
            Self::Incomplete => f.write_str("Resolve all call counts before submitting reads."),
            Self::InventoryChanged => f.write_str("Read targets exceed the planned inventory. Recalculate the budget."),
        }
    }
}

impl std::error::Error for PlanError {}

fn call_unit(count: usize) -> &'static str {
    if count == 1 { "call" } else { "calls" }
}

#[derive(Clone, Copy, Default)]
pub(super) struct Sizes {
    pub(super) brokers: Option<usize>,
    pub(super) objects: Option<usize>,
    pub(super) clients: Option<usize>,
}

impl Sizes {
    fn count(self, unit: Unit) -> Result<Option<usize>, PlanError> {
        match unit {
            Unit::Cluster => Ok(Some(1)),
            Unit::Broker => Ok(self.brokers),
            Unit::Client => Ok(self.clients),
            Unit::BrokerObject => self
                .brokers
                .zip(self.objects)
                .map(|(b, o)| b.checked_mul(o).ok_or(PlanError::Overflow))
                .transpose(),
        }
    }

    fn formula(self, unit: Unit) -> String {
        match (unit, self.brokers, self.objects) {
            (Unit::BrokerObject, Some(1), None) => "O".into(),
            (Unit::BrokerObject, Some(b), None) => format!("{b}*O"),
            (Unit::BrokerObject, None, Some(1)) => "B".into(),
            (Unit::BrokerObject, None, Some(o)) => format!("B*{o}"),
            _ => unit.label().into(),
        }
    }
}

pub(super) struct Plan {
    kind: Kind,
    condition: Option<StrictExpression>,
    reads: BTreeSet<Read>,
    max_calls: usize,
}

impl Plan {
    /// A bound group needs no inventory, only the columns in its condition. A
    /// watch (or a predicate without columns) still observes its current lag.
    pub(super) fn for_group_observation(condition: Option<&str>, max_calls: usize) -> Result<Self, PlanError> {
        let mut plan = Self::compile(Kind::Groups, condition, max_calls)?;
        let configured = |name: &&str| plan.references(name);
        if !["topics", "consume_enabled"].iter().any(configured) {
            plan.reads.remove(&Read::GroupConfig);
        }
        if condition.is_none() || plan.reads.is_empty() {
            plan.reads = BTreeSet::from([Read::GroupLag]);
        }
        // A connection query alone cannot distinguish a missing group from
        // an idle one. Check membership before interpreting an empty reply.
        if plan.needs(Read::GroupConnections) {
            plan.reads.insert(Read::GroupConfig);
        }
        Ok(plan)
    }

    pub(super) fn references(&self, name: &str) -> bool {
        self.condition
            .as_ref()
            .is_some_and(|expr| expr.columns().contains(name))
    }

    pub(super) fn needs(&self, read: Read) -> bool {
        self.reads.contains(&read)
    }

    pub(super) fn match_record(&self, record: &Record) -> Result<StrictMatch, Error> {
        match &self.condition {
            None => Ok(StrictMatch::Match),
            Some(expr) => expr
                .evaluate(|name| record.fields.get(name)?.value())
                .map_err(|_| Error::Plan(PlanError::Evaluation)),
        }
    }

    pub(super) fn pending(&self, record: &Record) -> Result<bool, Error> {
        Ok(self.match_record(record)? == StrictMatch::Unknown)
    }

    pub(super) fn any_pending(&self, rows: &[Record]) -> Result<bool, Error> {
        for row in rows {
            if self.pending(row)? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Re-check after inventory and before issuing a per-object read.
    pub(super) fn check_inventory(&self, brokers: usize, objects: usize) -> Result<(), Error> {
        self.preflight(Sizes {
            brokers: Some(brokers),
            objects: Some(objects),
            clients: None,
        })?;
        Ok(())
    }

    /// An offline expression can leave some counts symbolic. While executing,
    /// each newly sized batch also has to fit the remaining call budget.
    pub(super) fn prepare(&mut self, brokers: Option<usize>, budget: usize) -> Result<(), Error> {
        self.max_calls = budget;
        let schedule = self.preflight(Sizes {
            brokers,
            ..Sizes::default()
        })?;
        self.reads = schedule.steps.into_iter().map(|(read, _)| read).collect();
        Ok(())
    }

    pub(super) fn compile(kind: Kind, condition: Option<&str>, max_calls: usize) -> Result<Self, PlanError> {
        let condition = condition
            .map(compile_strict)
            .transpose()
            .map_err(PlanError::Condition)?;
        let mut reads = BTreeSet::from_iter(kind.inventory().iter().copied());
        if let Some(expr) = &condition {
            for name in expr.columns() {
                let Some(column) = kind.columns().iter().find(|column| column.name == name) else {
                    // Suggest only a catalog entry. Never echo a user-supplied identifier or literal.
                    let normalized = name.to_ascii_lowercase();
                    let closest = kind
                        .columns()
                        .iter()
                        .min_by_key(|column| strsim::levenshtein(column.name, &normalized));
                    return Err(PlanError::Column(closest.map_or("", |c| c.name)));
                };
                reads.extend(column.reads);
            }
        }
        Ok(Self {
            kind,
            condition,
            reads,
            max_calls,
        })
    }

    pub(super) fn decide(&self, row: &Row) -> Result<StrictMatch, PlanError> {
        match &self.condition {
            None => Ok(StrictMatch::Match),
            Some(expr) => expr
                .evaluate(|name| row.values.get(name).cloned())
                .map_err(|_| PlanError::Evaluation),
        }
    }

    // Reserve an entire upper bound, including both samples, before the first
    // call. An offline estimate can contain variables. They never authorize I/O.
    fn preflight(&self, sizes: Sizes) -> Result<Schedule, PlanError> {
        if sizes.brokers == Some(0) {
            return Err(PlanError::NoBrokers);
        }
        let mut schedule = Schedule {
            sizes,
            ..Schedule::default()
        };
        // A target has at least one Broker. Reject even a partially sized
        // plan if its known work alone already exceeds the budget.
        let minimum = Sizes {
            brokers: Some(sizes.brokers.unwrap_or(1)),
            ..sizes
        };
        let mut required = 0usize;
        let candidates = if self.kind == Kind::Brokers {
            sizes.brokers
        } else {
            sizes.objects
        };
        let undecided = self.decide(&Row::default())? == StrictMatch::Unknown && candidates != Some(0);
        let inventory = self.kind.inventory();
        for &read in &self.reads {
            if !undecided && !inventory.contains(&read) {
                continue;
            }
            schedule.push(read, sizes.count(read.unit())?)?;
            required = required
                .checked_add(minimum.count(read.unit())?.unwrap_or(0))
                .ok_or(PlanError::Overflow)?;
        }
        if required > self.max_calls {
            return Err(PlanError::Budget {
                required,
                limit: self.max_calls,
                symbolic: schedule.symbolic(),
            });
        }
        Ok(schedule)
    }

    pub(super) fn explain(&self, sizes: Sizes) -> Result<String, PlanError> {
        let schedule = self.schedule(sizes, None)?;
        Ok(schedule.describe(self.max_calls))
    }

    // With no observer, keep all candidate targets in the estimate. A bound
    // observer supplies current evidence after each batch. Reads only shrink:
    // the original per-source reservations still cap every dispatch.
    pub(super) fn schedule(&self, sizes: Sizes, observer: Option<&mut dyn Observer>) -> Result<Schedule, PlanError> {
        let upper = self.preflight(sizes)?;
        let Some(observer) = observer else { return Ok(upper) };
        if upper.symbolic() {
            return Err(PlanError::Incomplete);
        }
        let mut issued = Schedule::default();
        for (read, limit) in upper.steps {
            let limit = limit.ok_or(PlanError::Incomplete)?;
            if read.after_filter() {
                let targets = self.targets(read, sizes, observer.rows())?;
                if targets.len() > limit {
                    return Err(PlanError::InventoryChanged);
                }
                issued.push(read, Some(targets.len()))?;
                for target in targets {
                    observer.read(read, target)?;
                }
            } else {
                issued.push(read, Some(limit))?;
                for index in 0..limit {
                    let target = if read.unit() == Unit::Cluster {
                        Target::Cluster
                    } else {
                        Target::Broker(index)
                    };
                    observer.read(read, target)?;
                }
            }
        }
        Ok(issued)
    }

    fn targets(&self, read: Read, sizes: Sizes, rows: &[Row]) -> Result<BTreeSet<Target>, PlanError> {
        let mut targets = BTreeSet::new();
        for (index, row) in rows.iter().enumerate() {
            // NoMatch rejects the row. Match already answers the predicate,
            // even if an unused branch refers to an expensive column.
            if self.decide(row)? != StrictMatch::Unknown {
                continue;
            }
            match read.unit() {
                Unit::Cluster => {
                    targets.insert(Target::Cluster);
                }
                Unit::Broker if read == Read::QueueConnections => {
                    // Queue queries cover a single group. Its connections can
                    // be visible on any master, even one with no surviving queue.
                    targets.extend((0..sizes.brokers.ok_or(PlanError::Incomplete)?).map(Target::Broker));
                    break;
                }
                Unit::Broker => {
                    if row.broker >= sizes.brokers.ok_or(PlanError::Incomplete)? {
                        return Err(PlanError::InventoryChanged);
                    }
                    targets.insert(Target::Broker(row.broker));
                }
                Unit::BrokerObject => {
                    if index >= sizes.objects.ok_or(PlanError::Incomplete)? {
                        return Err(PlanError::InventoryChanged);
                    }
                    for broker in 0..sizes.brokers.ok_or(PlanError::Incomplete)? {
                        targets.insert(Target::Object { object: index, broker });
                    }
                }
                Unit::Client => {
                    for &client in &row.clients {
                        if client >= sizes.clients.ok_or(PlanError::Incomplete)? {
                            return Err(PlanError::InventoryChanged);
                        }
                        targets.insert(Target::Client(client));
                    }
                }
            }
        }
        Ok(targets)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Target {
    Cluster,
    Broker(usize),
    Object { object: usize, broker: usize },
    Client(usize),
}

// Indices refer to the same pinned inventory throughout a query. A client
// index identifies a (group, client ID) pair and can cover many queue rows.
#[derive(Default)]
pub(super) struct Row {
    pub(super) broker: usize,
    pub(super) clients: Vec<usize>,
    pub(super) values: BTreeMap<&'static str, Value>,
}

/// One invocation represents one attempted request. A failed observation
/// leaves a column absent. Only confirmed nulls insert Value::Null.
pub(super) trait Observer {
    fn rows(&self) -> &[Row];
    fn read(&mut self, read: Read, target: Target) -> Result<(), PlanError>;
}

#[derive(Default)]
pub(super) struct Schedule {
    sizes: Sizes,
    steps: Vec<(Read, Option<usize>)>,
    known: usize,
}

impl Schedule {
    fn push(&mut self, read: Read, count: Option<usize>) -> Result<(), PlanError> {
        if let Some(count) = count {
            self.known = self.known.checked_add(count).ok_or(PlanError::Overflow)?;
        }
        self.steps.push((read, count));
        Ok(())
    }

    fn symbolic(&self) -> bool {
        self.steps.iter().any(|(_, count)| count.is_none())
    }

    fn describe(&self, budget: usize) -> String {
        let mut text = String::from("CALLS    READ METHOD\n");
        let mut total = Vec::new();
        if self.known > 0 || !self.symbolic() {
            total.push(self.known.to_string());
        }
        let mut filtered = false;
        for &(read, count) in &self.steps {
            if read.after_filter() && !filtered {
                text.push_str("After filtering, only if still needed\n");
                filtered = true;
            }
            let cost = match count {
                Some(n) => n.to_string(),
                None => {
                    let term = self.sizes.formula(read.unit());
                    total.push(term.clone());
                    term
                }
            };
            let _ = writeln!(text, "{cost:<8} {}", read.method());
        }
        let noun = if self.symbolic() {
            "calls"
        } else {
            call_unit(self.known)
        };
        let total = total.join(" + ");
        let _ = writeln!(text, "Upper bound: {total} {noun}  |  Budget: {budget} (--max-calls)");
        if self.symbolic() {
            let _ = writeln!(text, "{UNITS}.");
            text.push_str("Supply missing counts with --broker-count, --object-count or --client-count.\n");
        }
        text
    }
}
