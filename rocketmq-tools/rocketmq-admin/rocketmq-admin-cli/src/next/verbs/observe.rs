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

//! A bound, reusable read for the polling loop. Keep nonmatching rows so the
//! operator can see the last observation even if the condition times out.

#[cfg(test)]
mod tests;

use std::collections::BTreeSet;

use rocketmq_filter::filter::{StrictExpression, StrictMatch, compile_strict};

use super::{get, groups};
use crate::next::address::{Address, Object};
use crate::next::filter::{Plan, PlanError};
use crate::next::reads::{Error, Reads, Scope};
use crate::next::render::Report;

pub(in crate::next) struct Observation<'a> {
    address: &'a Address,
    projection: Projection,
}

enum Projection {
    Group(Plan),
    Detail(Option<StrictExpression>),
}

impl<'a> Observation<'a> {
    pub(in crate::next) fn new(address: &'a Address, until: Option<&str>, max_calls: usize) -> Result<Self, Error> {
        get::validate(address, None)?;
        if max_calls == 0 {
            return Err(Error::Budget);
        }
        let projection = match (address.object(), address.facet()) {
            (Object::Group(_), None) => {
                let plan = Plan::for_group_observation(until, max_calls)
                    .map_err(|error| condition_error(Error::Plan(error)))?;
                plan.check_inventory(1, 1).map_err(condition_error)?;
                Projection::Group(plan)
            }
            (object, _) => Projection::Detail(until.map(|sql| detail_condition(object, sql)).transpose()?),
        };
        Ok(Self { address, projection })
    }

    pub(in crate::next) async fn sample(
        &self,
        reads: &mut dyn Reads,
        scope: &mut Scope,
    ) -> Result<(Report, StrictMatch), Error> {
        let mut report = match (self.address.object(), &self.projection) {
            (Object::Group(group), Projection::Group(plan)) => groups::observe(reads, scope, group, plan)
                .await
                .map_err(condition_error)?,
            _ => get::select(reads, scope, self.address, None, self.detail_fields()).await?,
        };
        self.project(&mut report);
        report.truncated |= scope.truncated;
        let decision = self.decision(&report)?;
        if decision == StrictMatch::Unknown && !report.has_unknown() {
            report.unknown("No conclusive observation for this address");
        }
        Ok((report, decision))
    }

    fn detail_fields(&self) -> Option<&BTreeSet<String>> {
        match &self.projection {
            Projection::Detail(Some(expr)) if !expr.columns().is_empty() => Some(expr.columns()),
            _ => None,
        }
    }

    fn project(&self, report: &mut Report) {
        if let Some(fields) = self.detail_fields() {
            for row in &mut report.rows {
                row.retain_fields(|name| fields.contains(name));
            }
        }
    }

    /// A single address can have one row per Broker or owner. A partial
    /// observation cannot start a hold or establish a definite timeout.
    fn decision(&self, report: &Report) -> Result<StrictMatch, Error> {
        if report.rows.is_empty() || report.has_unknown() {
            return Ok(StrictMatch::Unknown);
        }
        let mut outcome = StrictMatch::Match;
        for row in &report.rows {
            let decision = match &self.projection {
                Projection::Group(plan) => plan.match_record(row).map_err(condition_error)?,
                Projection::Detail(Some(expr)) => expr
                    .evaluate(|name| row.fields.get(name)?.value())
                    .map_err(|_| Error::Usage("Invalid SQL92 operation in --until."))?,
                Projection::Detail(None) => StrictMatch::Match,
            };
            match decision {
                StrictMatch::Match => {}
                StrictMatch::NoMatch => outcome = StrictMatch::NoMatch,
                StrictMatch::Unknown => return Ok(StrictMatch::Unknown),
            }
        }
        Ok(outcome)
    }
}

fn condition_error(error: Error) -> Error {
    match error {
        Error::Plan(PlanError::Column(_)) => {
            Error::Usage("Unknown --until column. See 'rocketmq-rs ls groups --columns'.")
        }
        Error::Plan(PlanError::Condition(_) | PlanError::Evaluation) => {
            Error::Usage("Invalid SQL92 condition in --until.")
        }
        error => error,
    }
}

// Only the scalar fields actually emitted by get can be used in SQL92. In
// particular, a queue address alone has offsets but no consumer group lag.
fn detail_condition(object: &Object, sql: &str) -> Result<StrictExpression, Error> {
    let fields: &[&str] = match object {
        Object::Group(_) => &[
            "configured",
            "consume_enabled",
            "consume_from_min",
            "broadcast",
            "orderly",
            "timeout_minutes",
            "retry_max_times",
            "retry_queues",
            "broker_id",
            "slow_consumer_broker_id",
            "notify_consumer_ids_changed",
            "group_sys_flag",
        ],
        Object::Topic(_) => &[
            "configured",
            "read_queues",
            "write_queues",
            "perm",
            "type",
            "order",
            "messages",
        ],
        Object::Queue(_) => &["min_offset", "max_offset", "messages", "updated_at"],
        Object::Broker { .. } => &["disk", "version", "role"],
        Object::Client(_) => &["group", "online", "queues", "version"],
        Object::Message(_) => &["topic", "queue_id", "offset", "stored_at", "size"],
        _ => return Err(Error::Usage("Use an address supported by get.")),
    };
    let expression = compile_strict(sql).map_err(|_| Error::Usage("Invalid SQL92 condition in --until."))?;
    if expression.columns().iter().any(|name| !fields.contains(&name.as_str())) {
        return Err(Error::Usage("Use scalar fields from get for this address in --until."));
    }
    Ok(expression)
}
