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

//! A finding can explain another finding only with the required evidence.
//! Rule IDs identify the findings. Structured advice retains complete Broker
//! lists even when the text of a finding abbreviates them.

use std::collections::BTreeSet;

use rocketmq_admin_core::core::diagnosis::{Advice, ConsumerLagSummary, RuleAssessment, RuleOutcome};

#[cfg(test)]
mod tests;

#[derive(Clone, Copy)]
enum Support {
    Unconditional,
    ConcentratedBroker,
    DelayedQueue,
    PositiveLag,
}

const DISABLED: &str = "consumption_disabled";
const DENIED: &str = "read_permission_missing";
const OFFLINE: &str = "no_online_consumer";
const UNATTENDED: &str = "consumer_missing_on_broker";
const CONCENTRATED: &str = "lag_concentrated_on_broker";
const DELAY: &str = "consume_delay";
const LOW_RATE: &str = "consume_throughput_low";

// One entry per directed edge, in reporting order. Independent configuration
// findings and growing retry or dead-letter queues always remain causes.
const RELATIONS: &[(&str, &str, Support)] = &[
    (DISABLED, CONCENTRATED, Support::ConcentratedBroker),
    (DISABLED, DELAY, Support::DelayedQueue),
    (DISABLED, LOW_RATE, Support::PositiveLag),
    (DENIED, CONCENTRATED, Support::ConcentratedBroker),
    (DENIED, DELAY, Support::DelayedQueue),
    (DENIED, LOW_RATE, Support::PositiveLag),
    (OFFLINE, UNATTENDED, Support::Unconditional),
    (OFFLINE, CONCENTRATED, Support::Unconditional),
    (OFFLINE, "lag_concentrated_on_queue", Support::Unconditional),
    (OFFLINE, DELAY, Support::Unconditional),
    (OFFLINE, LOW_RATE, Support::Unconditional),
    (OFFLINE, "pop_inflight_high", Support::Unconditional),
    (UNATTENDED, CONCENTRATED, Support::ConcentratedBroker),
];

/// Return (cause, symptom) pairs for this Topic. The collector identifies
/// delayed Brokers before the lag summary limits its list of worst queues.
pub(super) fn explain(
    rules: &[RuleAssessment],
    lag: Option<&ConsumerLagSummary>,
    delayed: &BTreeSet<String>,
) -> Vec<(&'static str, &'static str)> {
    let fired = |id: &str| {
        rules
            .iter()
            .filter(|rule| rule.rule_id == id)
            .find_map(|rule| match &rule.outcome {
                RuleOutcome::Holds(finding) => Some(&finding.advice),
                RuleOutcome::NotApplicable | RuleOutcome::Unknown(_) | RuleOutcome::RuledOut(_) => None,
            })
    };
    let lagging = lag
        .into_iter()
        .flat_map(|summary| &summary.queues.brokers)
        .filter(|broker| broker.lag > 0)
        .map(|broker| broker.broker_name.as_str())
        .collect::<BTreeSet<_>>();

    let mut explanations = Vec::new();
    for &(cause, symptom, support) in RELATIONS {
        let (Some(source), Some(effect)) = (fired(cause), fired(symptom)) else {
            continue;
        };
        let brokers = affected_brokers(source);
        let supported = match support {
            Support::Unconditional => true,
            Support::ConcentratedBroker => {
                matches!(effect, Advice::CompareBroker { broker } if brokers.contains(broker))
            }
            Support::DelayedQueue => brokers.iter().any(|broker| delayed.contains(broker)),
            Support::PositiveLag => brokers.iter().any(|broker| lagging.contains(broker.as_str())),
        };
        if supported {
            explanations.push((cause, symptom));
        }
    }
    explanations
}

fn affected_brokers(advice: &Advice) -> &[String] {
    match advice {
        Advice::EnableConsumption { brokers }
        | Advice::RestoreReadPermission { brokers }
        | Advice::CheckBrokerConnections { brokers } => brokers,
        Advice::StartConsumers
        | Advice::ScaleConsumers { .. }
        | Advice::CompareBroker { .. }
        | Advice::InspectQueues { .. }
        | Advice::CompareOffsets
        | Advice::CheckAcknowledgements
        | Advice::InspectRetries
        | Advice::InspectDeadLetters => &[],
    }
}
