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
mod broker;
mod cluster;
mod delivery;
mod gaps;
mod health;

pub(in crate::next) use health::{masters, moved};
#[cfg(test)]
mod tests;

use std::collections::BTreeSet;
use std::fmt::Write;

use rocketmq_admin_core::core::broker::is_logical_broker_name;
use rocketmq_admin_core::core::diagnosis::{
    Advice, CONCENTRATION_RATIO, Comparison, Condition, Finding, RuleOutcome, RuleValue, share,
};
use rocketmq_admin_core::named_context::NamedContext;
use serde::Serialize;

use self::advice::Next;
use crate::next::address::{Address, Message, Object};
use crate::next::diagnosis::{self, Diagnosis, LagTotals, TopicDiagnosis};
use crate::next::reads::{Error, Reads, Scope};
use crate::next::render::{Report, printable};

#[derive(Clone, Copy)]
enum Target<'a> {
    Group { group: &'a str, topic: Option<&'a str> },
    Broker(&'a str),
    Cluster(&'a str),
    Message { selector: &'a Message, group: &'a str },
}

pub(in crate::next) struct Request<'a> {
    target: Target<'a>,
    all: bool,
    fail_on_cause: bool,
}

impl<'a> Request<'a> {
    pub(in crate::next) fn new(
        address: &'a Address,
        topic: Option<&'a str>,
        group: Option<&'a str>,
        all: bool,
        fail_on_cause: bool,
    ) -> Result<Self, Error> {
        if group.is_some() && !matches!(address.object(), Object::Message(_)) {
            return Err(Error::Usage("Use --group only with why msg/<ID>."));
        }
        let target = match (address.object(), address.facet()) {
            (Object::Message(selector), None) if topic.is_none() => {
                let group = group
                    .filter(|value| rocketmq_protocol::protocol::subscription::subscription_group_config::validate_subscription_group_name(value).is_ok())
                    .ok_or(Error::Usage("Use a valid consumer group name with why msg/<ID> --group NAME."))?;
                super::get::message::validate(selector)?;
                Target::Message { selector, group }
            }
            (Object::Group(group), None) => {
                if topic.is_some_and(|name| !diagnosis::valid_topic(name)) {
                    return Err(Error::Usage("Use a valid RocketMQ topic name with --topic."));
                }
                Target::Group { group, topic }
            }
            (Object::Cluster(name), None)
                if topic.is_none()
                    && rocketmq_admin_core::core::consumer_observation::QueueSampleRequest::valid_identifier(name) =>
            {
                Target::Cluster(name)
            }
            (Object::Broker { name, id: None }, None) if topic.is_none() && is_logical_broker_name(name) => {
                Target::Broker(name)
            }
            _ => {
                return Err(Error::Usage(
                    "Use why group/<name>, why broker/<name>, why cluster/<name> or why msg/<ID> --group NAME.",
                ));
            }
        };
        Ok(Self {
            target,
            all,
            fail_on_cause,
        })
    }

    pub(in crate::next) fn message_group(&self) -> Option<&str> {
        match self.target {
            Target::Message { group, .. } => Some(group),
            Target::Broker(_) | Target::Cluster(_) | Target::Group { .. } => None,
        }
    }

    pub(in crate::next) fn health(&self) -> bool {
        matches!(self.target, Target::Broker(_) | Target::Cluster(_))
    }

    pub(in crate::next) async fn run(&self, reads: &mut dyn Reads, scope: &mut Scope) -> Result<Report, Error> {
        match self.target {
            Target::Group { group, topic } => {
                let result = diagnosis::collect(reads, scope, group, topic).await?;
                Ok(report(group, result, self.all, self.fail_on_cause))
            }
            Target::Message { selector, group } => delivery::run(reads, scope, selector, group, self).await,
            Target::Broker(name) => broker::run(reads, scope, name, self).await,
            Target::Cluster(name) => {
                if name != scope.cluster {
                    return Err(Error::Usage("The cluster address does not match the selected cluster."));
                }
                cluster::run(reads, scope, self).await
            }
        }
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
        RuleValue::Bytes(n) | RuleValue::Messages(n) => serializer.serialize_i64(*n),
        RuleValue::Share(n) | RuleValue::Rate(n) => serializer.serialize_f64(*n),
        RuleValue::Flag(flag) => serializer.serialize_bool(*flag),
    }
}

fn display(value: RuleValue) -> String {
    match value {
        RuleValue::Count(n) => n.to_string(),
        RuleValue::Bytes(n) => format!("{n} bytes"),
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
            RuleValue::Bytes(_) => "bytes",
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
#[serde(untagged)]
enum Subject {
    Group {
        group: String,
        topics: Vec<String>,
        skipped: Vec<String>,
        #[serde(rename = "possibleAutoDisable")]
        possible_auto_disable: BTreeSet<String>,
        #[serde(skip)]
        disabled: BTreeSet<String>,
    },
    Broker {
        broker: String,
    },
    Cluster {
        cluster: String,
    },
    Message {
        group: String,
        message: Option<delivery::Location>,
    },
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(in crate::next) struct Explanation {
    #[serde(flatten)]
    subject: Subject,
    causes: Vec<Cause>,
    ruled_out: Vec<Exclusion>,
    ruled_out_total: usize,
    /// Rules that found nothing on the pinned masters, and would also need the
    /// replicas. The context does not authorize reading them.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    replicas_not_checked: Vec<&'static str>,
    #[serde(skip)]
    pub(in crate::next) fail: bool,
    #[serde(skip)]
    pub(in crate::next) next_reason: &'static str,
}

pub(in crate::next) fn report(group: &str, result: Diagnosis, all: bool, fail_on_cause: bool) -> Report {
    let mut output = Report::default();
    let mut next = gaps::selection(&mut output, &result, group);
    let mut follow_cause = None;
    let mut disabled = BTreeSet::new();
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
            follow_cause.get_or_insert_with(|| {
                if let Advice::EnableConsumption { brokers } = &finding.advice {
                    disabled.extend(brokers.iter().cloned());
                }
                Next::for_cause(group, topic.topic.as_deref(), &finding.advice)
            });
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
    let subject = Subject::Group {
        group: group.to_owned(),
        topics: result.topics.into_iter().filter_map(|t| t.topic).collect(),
        skipped: result.skipped,
        possible_auto_disable: result.auto_disabled,
        disabled,
    };
    explain(output, subject, causes, ruled_out, next, all, fail_on_cause)
}

fn explain(
    mut output: Report,
    subject: Subject,
    causes: Vec<Cause>,
    mut ruled_out: Vec<Exclusion>,
    next: Next,
    all: bool,
    fail_on_cause: bool,
) -> Report {
    output.next(next.args);
    let ruled_out_total = ruled_out.len();
    if !all {
        ruled_out.truncate(2);
    }
    output.diagnosis = Some(Box::new(Explanation {
        subject,
        fail: fail_on_cause && !causes.is_empty(),
        causes,
        ruled_out,
        ruled_out_total,
        replicas_not_checked: Vec::new(),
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
    // Only replace the leading cause's advice when the same group was
    // previously enabled on the affected Brokers in a usable recording.
    pub(in crate::next) fn comparison(&mut self, context: &NamedContext, started: i64) -> Option<Vec<String>> {
        let Subject::Group { group, disabled, .. } = &self.subject else {
            return None;
        };
        if disabled.is_empty() {
            return None;
        }
        let from = crate::next::recording::incident_baseline(context, group, disabled, started)?;
        self.next_reason = "Compare against the recorded group before consumption was disabled.";
        Some(vec!["diff".into(), format!("group/{group}"), "--from".into(), from])
    }

    pub(in crate::next) fn write_table(&self, out: &mut String) {
        let multiple = match &self.subject {
            Subject::Group {
                group, topics, skipped, ..
            } => {
                let seen = if topics.is_empty() {
                    "(none observed)".into()
                } else {
                    topics.join(", ")
                };
                let _ = write!(out, "Group {group}  Topics {seen}");
                if !skipped.is_empty() {
                    let _ = write!(out, "  Skipped {}", skipped.join(", "));
                }
                topics.len() > 1
            }
            Subject::Message { group, message } => {
                let _ = write!(out, "Group {}  Message ", printable(group));
                if let Some(location) = message {
                    let _ = write!(out, "{location}");
                } else {
                    out.push_str("(not located)");
                }
                false
            }
            Subject::Cluster { cluster } => {
                let _ = write!(out, "Cluster {}", printable(cluster));
                false
            }
            Subject::Broker { broker } => {
                let _ = write!(out, "Broker {}", printable(broker));
                false
            }
        };
        out.push('\n');
        let scope = |topic: &Option<String>| match topic {
            Some(name) if multiple => format!(" [{name}]"),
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
        if let Subject::Group {
            possible_auto_disable, ..
        } = &self.subject
            && !possible_auto_disable.is_empty()
        {
            let _ = writeln!(
                out,
                "{} may have disabled consumption automatically (disableConsumeIfConsumerReadSlowly is on).",
                possible_auto_disable.iter().cloned().collect::<Vec<_>>().join(", ")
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
        if !self.replicas_not_checked.is_empty() {
            let _ = writeln!(
                out,
                "REPLICAS   not checked, this context reads only its pinned masters\n           {}",
                self.replicas_not_checked.join(", ")
            );
        }
    }
}
