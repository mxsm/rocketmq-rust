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

//! Turn the shared rule decisions into one report. Ranking and grouping
//! change how a fact is displayed, never the predicate that produced it.

mod advice;
mod gaps;
#[cfg(test)]
mod tests;

use std::collections::BTreeSet;
use std::fmt::Write;

use rocketmq_admin_core::core::diagnosis::{
    Advice, CONCENTRATION_RATIO, Comparison, Condition, Finding, RuleOutcome, RuleValue, share,
};
use serde::Serialize;

use self::advice::Next;
use crate::next::address::{Address, Object};
use crate::next::diagnosis::{self, Diagnosis, LagTotals, TopicDiagnosis};
use crate::next::reads::{Error, Reads, Scope};
use crate::next::render::{Report, printable};

pub(in crate::next) struct Request<'a> {
    group: &'a str,
    topic: Option<&'a str>,
    all: bool,
    fail_on_cause: bool,
}

impl<'a> Request<'a> {
    pub(in crate::next) fn new(
        address: &'a Address,
        topic: Option<&'a str>,
        all: bool,
        fail_on_cause: bool,
    ) -> Result<Self, Error> {
        let (Object::Group(group), None) = (address.object(), address.facet()) else {
            return Err(Error::Usage("Use why group/<name> with an optional --topic NAME."));
        };
        if topic.is_some_and(|name| !diagnosis::valid_topic(name)) {
            return Err(Error::Usage("Use a valid RocketMQ topic name with --topic."));
        }
        Ok(Self {
            group,
            topic,
            all,
            fail_on_cause,
        })
    }

    pub(in crate::next) async fn run(&self, reads: &mut dyn Reads, scope: &mut Scope) -> Result<Report, Error> {
        let result = diagnosis::collect(reads, scope, self.group, self.topic).await?;
        Ok(report(self.group, result, self.all, self.fail_on_cause))
    }
}

#[derive(Serialize)]
struct Conclusion {
    rule: &'static str,
    reason: String,
    evidence: Vec<&'static str>,
    #[serde(skip)]
    display: Option<String>,
}

impl Conclusion {
    fn new(rule: &'static str, finding: &Finding, lag: Option<&LagTotals>) -> Self {
        // Keep the JSON reasoning identical to the shared finding. Show
        // counts and a finer-grained comparison in the terminal.
        let display = lag.and_then(|lag| {
            let (label, part) = match &finding.advice {
                Advice::CompareBroker { broker } => (broker.as_str(), lag.top_broker),
                Advice::InspectQueues { max_queue_lag } => ("Largest queue", *max_queue_lag),
                _ => return None,
            };
            Some(format!(
                "{label} holds {part} of {} messages ({}, threshold >= {}).",
                lag.total,
                display(RuleValue::Share(share(part, lag.total))),
                display(RuleValue::Share(CONCENTRATION_RATIO))
            ))
        });
        Self {
            display,
            rule,
            reason: finding.reasoning.clone(),
            evidence: finding.evidence_refs.clone(),
        }
    }

    fn text(&self) -> String {
        printable(self.display.as_deref().unwrap_or(&self.reason))
    }
}

#[derive(Serialize)]
struct Cause {
    topic: Option<String>,
    #[serde(flatten)]
    finding: Conclusion,
    explains: Vec<Conclusion>,
}

#[derive(Serialize)]
struct Exclusion {
    topic: Option<String>,
    rule: &'static str,
    metric: &'static str,
    #[serde(serialize_with = "value")]
    actual: RuleValue,
    condition: &'static str,
    #[serde(serialize_with = "value")]
    threshold: RuleValue,
    unit: &'static str,
}

fn value<S: serde::Serializer>(value: &RuleValue, serializer: S) -> Result<S::Ok, S::Error> {
    match value {
        RuleValue::Count(n) | RuleValue::Millis(n) => serializer.serialize_u64(*n),
        RuleValue::Messages(n) => serializer.serialize_i64(*n),
        RuleValue::Share(n) | RuleValue::Rate(n) => serializer.serialize_f64(*n),
        RuleValue::Flag(flag) => serializer.serialize_bool(*flag),
    }
}

fn display(value: RuleValue) -> String {
    match value {
        RuleValue::Count(n) => n.to_string(),
        RuleValue::Messages(n) => format!("{n} messages"),
        RuleValue::Millis(n) => format!("{n} ms"),
        RuleValue::Share(n) => {
            let pct = n * 100.0;
            // A rounded exclusion must not appear to meet its threshold.
            for boundary in [0.0, CONCENTRATION_RATIO * 100.0, 100.0] {
                if pct != boundary && (pct - boundary).abs() <= 0.05 {
                    return format!("{pct}%");
                }
            }
            format!("{pct:.1}%")
        }
        RuleValue::Rate(n) => format!("{n} messages/s"),
        RuleValue::Flag(flag) => flag.to_string(),
    }
}

impl Exclusion {
    fn new(topic: &Option<String>, rule: &'static str, test: Comparison) -> Self {
        let condition = match test.condition {
            Condition::Equal => "==",
            Condition::AtLeast => ">=",
            Condition::AtMost => "<=",
            Condition::Below => "<",
        };
        let unit = match test.actual {
            RuleValue::Count(_) => "count",
            RuleValue::Messages(_) => "messages",
            RuleValue::Millis(_) => "ms",
            RuleValue::Share(_) => "share",
            RuleValue::Rate(_) => "messages/s",
            RuleValue::Flag(_) => "flag",
        };
        Self {
            topic: topic.clone(),
            rule,
            metric: test.metric,
            actual: test.actual,
            threshold: test.threshold,
            condition,
            unit,
        }
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(in crate::next) struct Explanation {
    group: String,
    topics: Vec<String>,
    skipped: Vec<String>,
    causes: Vec<Cause>,
    ruled_out: Vec<Exclusion>,
    ruled_out_total: usize,
    possible_auto_disable: BTreeSet<String>,
    #[serde(skip)]
    pub(in crate::next) fail: bool,
    #[serde(skip)]
    pub(in crate::next) next_reason: &'static str,
}

pub(in crate::next) fn report(group: &str, result: Diagnosis, all: bool, fail_on_cause: bool) -> Report {
    let mut output = Report::default();
    let mut next = gaps::selection(&mut output, &result, group);
    let mut follow_cause = None;
    let mut causes = vec![];
    let mut ruled_out = vec![];
    for topic in &result.topics {
        let gap = gaps::topic(&mut output, topic, group);
        next = next.or(gap);
        let findings = ranked(topic);
        for &(id, finding) in &findings {
            if topic.explains.iter().any(|&(_, symptom)| symptom == id) {
                continue;
            }
            follow_cause.get_or_insert_with(|| Next::for_cause(group, topic.topic.as_deref(), &finding.advice));
            let explains = topic
                .explains
                .iter()
                .filter(|&&(cause, _)| cause == id)
                .filter_map(|&(_, symptom)| {
                    findings
                        .iter()
                        .find(|&&(rule, _)| rule == symptom)
                        .map(|&(_, found)| Conclusion::new(symptom, found, topic.lag.as_ref()))
                })
                .collect();
            causes.push(Cause {
                topic: topic.topic.clone(),
                finding: Conclusion::new(id, finding, topic.lag.as_ref()),
                explains,
            });
        }
        for rule in &topic.rules {
            if let RuleOutcome::RuledOut(comparison) = rule.outcome {
                ruled_out.push(Exclusion::new(&topic.topic, rule.rule_id, comparison));
            }
        }
    }
    let next = next.or(follow_cause).unwrap_or_else(|| Next::queues(group));
    output.next(next.args);
    let ruled_out_total = ruled_out.len();
    if !all {
        ruled_out.truncate(2);
    }
    output.diagnosis = Some(Box::new(Explanation {
        group: group.to_owned(),
        topics: result.topics.into_iter().filter_map(|t| t.topic).collect(),
        skipped: result.skipped,
        fail: fail_on_cause && !causes.is_empty(),
        causes,
        ruled_out,
        ruled_out_total,
        possible_auto_disable: result.auto_disabled,
        next_reason: next.reason,
    }));
    output
}

// The collector orders topics by lag. Keep MCP's stable confidence order within each topic.
fn ranked(topic: &TopicDiagnosis) -> Vec<(&'static str, &Finding)> {
    let mut findings = topic
        .rules
        .iter()
        .filter_map(|rule| match &rule.outcome {
            RuleOutcome::Holds(finding) => Some((rule.rule_id, finding)),
            RuleOutcome::Unknown(_) | RuleOutcome::RuledOut(_) | RuleOutcome::NotApplicable => None,
        })
        .collect::<Vec<_>>();
    findings.sort_by(|(_, a), (_, b)| b.confidence.total_cmp(&a.confidence));
    findings
}

impl Explanation {
    pub(in crate::next) fn write_table(&self, out: &mut String) {
        let _ = write!(
            out,
            "Group {}  Topics {}",
            self.group,
            if self.topics.is_empty() {
                "(none observed)".into()
            } else {
                self.topics.join(", ")
            }
        );
        if !self.skipped.is_empty() {
            let _ = write!(out, "  Skipped {}", self.skipped.join(", "));
        }
        out.push('\n');
        let scope = |topic: &Option<String>| match topic {
            Some(name) if self.topics.len() > 1 => format!(" [{name}]"),
            _ => String::new(),
        };
        if self.causes.is_empty() {
            out.push_str("CAUSE      none established\n");
        }
        for cause in &self.causes {
            let _ = writeln!(
                out,
                "CAUSE      {}{}\n           {}",
                cause.finding.rule,
                scope(&cause.topic),
                cause.finding.text()
            );
            for symptom in &cause.explains {
                let _ = writeln!(out, "  explains {}  {}", symptom.rule, symptom.text());
            }
        }
        if !self.possible_auto_disable.is_empty() {
            let _ = writeln!(
                out,
                "{} may have disabled consumption automatically (disableConsumeIfConsumerReadSlowly is on).",
                self.possible_auto_disable
                    .iter()
                    .cloned()
                    .collect::<Vec<_>>()
                    .join(", ")
            );
        }
        let _ = write!(out, "RULED OUT  {}", self.ruled_out_total);
        if self.ruled_out_total > self.ruled_out.len() {
            out.push_str(" (use --all for all exclusions)");
        }
        out.push('\n');
        for row in &self.ruled_out {
            let _ = writeln!(
                out,
                "           {}{}  {} = {}, threshold {} {}",
                row.rule,
                scope(&row.topic),
                row.metric,
                display(row.actual),
                row.condition,
                display(row.threshold)
            );
        }
    }
}
