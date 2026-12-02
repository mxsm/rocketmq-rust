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
use crate::investigation_replay::comparison::{Comparison, FrozenTrial, ModelTreatment};

const KEY: &str = "56e26fe88efc03e650b60e3c5276612e698f3612e4568b5fc2376744932ea766";

fn trial(case: &InvestigationReplayCase, treatment: ModelTreatment) -> FrozenTrial {
    let pair = replay_pair(case).unwrap();
    FrozenTrial {
        schema_version: "rocketmq-sre.investigation-model-trial.v1".to_owned(),
        case_digest: pair.case_digest,
        rules_observation_digest: pair.multi_pack.observation_digest,
        provenance: ReplayProvenance::SyntheticFixture {
            fixture_ref: "fault-matrix".to_owned(),
        },
        treatment,
    }
}

fn freeze_fixture(case: &mut InvestigationReplayCase) {
    case.collected_at_by_evidence = case
        .reads
        .iter()
        .flat_map(|read| &read.outcomes)
        .filter_map(|outcome| match outcome {
            ScriptedReadBehavior::SavedEvidence { snapshot } => Some((snapshot.evidence_id, case.as_of)),
            _ => None,
        })
        .collect();
}

#[test]
fn observed_before_cutoff_but_collected_later_is_rejected_and_legacy_pairs_still_load() {
    let mut c = case();
    let id = *c.collected_at_by_evidence.keys().next().unwrap();
    let observed = c.as_of;
    for available in [Some(observed + chrono::Duration::seconds(1)), None] {
        if let Some(time) = available {
            c.collected_at_by_evidence.insert(id, time);
        } else {
            c.collected_at_by_evidence.remove(&id);
        }
        let treatment = trial(&c, ModelTreatment::InvokedFailure);
        assert!(matches!(
            Comparison::run(&c, &treatment, KEY),
            Err(InvestigationReplayRejection::InvalidCase)
        ));
    }
    c.collected_at_by_evidence.clear();
    let legacy_json = serde_json::to_value(c).unwrap();
    assert!(legacy_json.get("collected_at_by_evidence").is_none());
    let legacy = serde_json::from_value(legacy_json).unwrap();
    assert!(replay_pair(&legacy).is_ok());
}

#[test]
fn future_observations_remain_unavailable_even_when_frozen_digests_match() {
    let mut c = case();
    if let ScriptedReadBehavior::SavedEvidence { snapshot } = &mut c.reads[0].outcomes[0] {
        snapshot.observed_at = c.as_of + chrono::Duration::seconds(1);
    }
    let trial = trial(&c, ModelTreatment::InvokedFailure);
    assert!(matches!(
        Comparison::run(&c, &trial, KEY),
        Err(InvestigationReplayRejection::InvalidCase)
    ));
}

#[test]
fn blind_comparison_keeps_distinct_failure_accounting_and_real_abstention() {
    let mut missing = case();
    missing.reads[1].outcomes = vec![ScriptedReadBehavior::RetryableUnavailable {}];
    for (mut c, treatment, invokes) in [
        (fixtures::broker_case(), ModelTreatment::NoEligibleProvider, 0),
        (counter_case(), ModelTreatment::InvokedFailure, 1),
        (missing, ModelTreatment::OutcomeUnknown, 1),
    ] {
        freeze_fixture(&mut c);
        let trial = trial(&c, treatment);
        let report = Comparison::run(&c, &trial, KEY).unwrap();
        let scored = serde_json::to_value(report.adjudicate(vec![]).unwrap()).unwrap();
        let on = &scored["arms"][2]["replay"];
        assert_eq!(on["model_invocations"], invokes);
        assert_eq!(scored["counts"]["unadjudicated"], 3);
        let off = &scored["arms"][1]["replay"];
        assert_eq!(off["model_callbacks"], 0);
        assert_eq!(on["observation"]["conclusion"], off["observation"]["conclusion"]);
        if matches!(trial.treatment, ModelTreatment::OutcomeUnknown) {
            assert_eq!(on["reserved"]["model_calls"], 1);
            assert_eq!(on["known_reported_cost"]["model_calls"], 0);
        }
    }
}
