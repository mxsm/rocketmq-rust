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

//! Retain logical source names and classified failures. The raw error,
//! endpoint and credential material never enter a rule explanation.

use std::collections::BTreeSet;
use std::fmt::Write;

use rocketmq_admin_core::core::diagnosis::{
    BrokerCoverage, EvidenceSource, GapReason, MissingEvidence, MissingTarget, RuleOutcome,
};

use super::{Diagnosis, Next, Report, TopicDiagnosis};

pub(super) fn reason(gap: GapReason) -> &'static str {
    match gap {
        GapReason::Timeout => "timed out",
        GapReason::Unreachable => "did not return a usable reply",
        GapReason::PermissionDenied => "permission denied",
        GapReason::ObjectMissing(Some(MissingTarget::Topic)) => "topic missing",
        GapReason::ObjectMissing(Some(MissingTarget::ConsumerGroup)) => "group missing",
        GapReason::ObjectMissing(None) => "no object observed",
        GapReason::NotSupported => "operation unsupported",
    }
}

pub(super) fn coverage(observed: &BrokerCoverage) -> String {
    coverage_text(observed, "Brokers answered")
}

pub(super) fn coverage_text(observed: &BrokerCoverage, label: &str) -> String {
    let expected = observed.expected.map_or_else(|| "?".into(), |n| n.to_string());
    let mut text = format!("{}/{expected} {label}", observed.answered);
    for (name, gap) in observed.unanswered() {
        let _ = write!(text, ", {name} ({})", reason(*gap));
    }
    text
}

fn retry(observed: &BrokerCoverage) -> Option<Next> {
    observed.unanswered().keys().find_map(|name| Next::broker(name))
}

pub(super) fn selection(out: &mut Report, result: &Diagnosis, group: &str) -> Option<Next> {
    let mut next = None;
    if let Some(progress) = &result.selection
        && !progress.is_complete()
    {
        out.unresolved("topic_selection", coverage(progress));
        next = Some(retry(progress).unwrap_or_else(|| Next::queues(group)));
    }
    for name in &result.protection_unknown {
        let failure = result
            .topics
            .first()
            .and_then(|t| t.coverage.get(&EvidenceSource::BrokerSummary))
            .and_then(|coverage| coverage.unanswered().get(name))
            .map_or("setting unavailable", |&gap| reason(gap));
        out.unresolved("disableConsumeIfConsumerReadSlowly", format!("{name} ({failure})"));
        next = next.or_else(|| Next::broker(name));
    }
    next
}

fn missing(item: &MissingEvidence) -> (EvidenceSource, String) {
    match item {
        MissingEvidence::Read(gap) => (gap.source, reason(gap.reason).into()),
        MissingEvidence::Coverage {
            source,
            coverage: observed,
        } => (*source, coverage(observed)),
        MissingEvidence::Measurement { source, metric } => (*source, format!("could not measure {metric}")),
    }
}

pub(super) fn topic(out: &mut Report, diagnosis: &TopicDiagnosis, group: &str) -> Option<Next> {
    let topic = diagnosis.topic.as_deref();
    let prefix = topic.map_or_else(String::new, |name| format!("[{name}] "));
    let mut sources = BTreeSet::new();
    for rule in &diagnosis.rules {
        if let RuleOutcome::Unknown(items) = &rule.outcome {
            let details = items
                .iter()
                .map(|item| {
                    let (source, why) = missing(item);
                    sources.insert(source);
                    format!("{} {why}", source.id())
                })
                .collect::<Vec<_>>();
            out.unresolved(rule.rule_id, format!("{prefix}{}", details.join(", ")));
        }
    }

    // Positive findings can survive incomplete evidence. Preserve an
    // independent read failure even when no rule depended on it.
    for gap in &diagnosis.gaps {
        if gap.source != EvidenceSource::BrokerSummary && sources.insert(gap.source) {
            out.unresolved(gap.source.id(), format!("{prefix}{}", reason(gap.reason)));
        }
    }
    for (source, observed) in &diagnosis.coverage {
        if *source != EvidenceSource::BrokerSummary && !observed.is_complete() && sources.insert(*source) {
            out.unresolved(source.id(), format!("{prefix}{}", coverage(observed)));
        }
    }
    sources
        .iter()
        .filter_map(|src| diagnosis.coverage.get(src))
        .find_map(retry)
        .or_else(|| sources.first().map(|&src| Next::for_source(group, topic, src)))
}
