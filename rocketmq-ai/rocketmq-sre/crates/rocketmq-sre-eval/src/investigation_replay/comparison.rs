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

//! Blind three-arm comparison over one incident-time case. The coordinator keeps the
//! review key and scored report private. Reviewers see the same shape in every arm.

use std::collections::{BTreeMap, BTreeSet};

use rocketmq_sre_contracts::*;
use serde::{Deserialize, Serialize};

use super::adjudication::validate_verdict;
use super::validation::text;
use super::*;

const COMPARISON_SCHEMA: &str = "rocketmq-sre.investigation-model-trial.v1";

#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(super) enum ModelTreatment {
    RecordedSuccess {
        response: CitedModelAnswer,
        output_bytes: u64,
    },
    NoEligibleProvider,
    InvokedFailure,
    OutcomeUnknown,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct FrozenTrial {
    pub schema_version: String,
    pub case_digest: String,
    pub rules_observation_digest: String,
    pub provenance: ReplayProvenance,
    pub treatment: ModelTreatment,
}

#[derive(Clone, Copy, Serialize)]
#[serde(rename_all = "snake_case")]
enum Condition {
    SinglePackRules,
    MultiPackRules,
    MultiPackModel,
}

#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct BlindAnswer {
    review_id: String,
    summary: String,
    cited_evidence_ids: Vec<EvidenceId>,
    conclusion: Option<HypothesisAssessmentConclusion>,
    findings: Vec<InvestigationRunFinding>,
    stop_reason: Option<InvestigationStopReason>,
}

#[derive(Serialize)]
pub(super) struct ReviewPacket<'a> {
    schema_version: &'static str,
    case_id: &'a str,
    scope: &'a InvestigationRunScope,
    as_of: chrono::DateTime<chrono::Utc>,
    answers: Vec<&'a BlindAnswer>,
}

#[derive(Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum BlindVerdict {
    Correct,
    Wrong,
    WrongStrongConclusion,
    ReasonableInconclusive,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ReviewDecision {
    pub answer: BlindAnswer,
    pub verdict: BlindVerdict,
    pub rationale: String,
    pub provenance: AdjudicationProvenance,
}

#[derive(Serialize)]
struct ScoredArm {
    condition: Condition,
    answer: BlindAnswer,
    replay: InvestigationReplayArm,
    adjudication: Option<ReviewDecision>,
}

#[derive(Default, Serialize)]
struct VerdictCounts {
    correct: usize,
    wrong: usize,
    wrong_strong_conclusion: usize,
    reasonable_inconclusive: usize,
}

#[derive(Default, Serialize)]
struct ReviewCounts {
    unadjudicated: usize,
    synthetic: VerdictCounts,
    externally_supplied: VerdictCounts,
}

#[derive(Serialize)]
pub(super) struct Comparison {
    schema_version: &'static str,
    case_id: String,
    case_digest: String,
    trial_digest: String,
    case_provenance: ReplayProvenance,
    model_provenance: ReplayProvenance,
    counts: ReviewCounts,
    arms: Vec<ScoredArm>,
}

impl Comparison {
    pub(super) fn run(
        case: &InvestigationReplayCase,
        trial: &FrozenTrial,
        key: &str,
    ) -> Result<Self, InvestigationReplayRejection> {
        use InvestigationReplayRejection::InvalidCase;
        let source = match &trial.provenance {
            ReplayProvenance::SyntheticFixture { fixture_ref } => fixture_ref,
            ReplayProvenance::RedactedCapture { source_ref } => source_ref,
        };
        if key.len() != 64
            || !key.bytes().all(|b| b.is_ascii_hexdigit())
            || trial.schema_version != COMPARISON_SCHEMA
            || !text(source, 512)
            || case.model != ReplayModel::Disabled
            || !available_by_cutoff(case)
        {
            return Err(InvalidCase);
        }
        let pair = replay_pair(case)?;
        if pair.case_digest != trial.case_digest || pair.multi_pack.observation_digest != trial.rules_observation_digest
        {
            return Err(InvalidCase);
        }
        let trial_digest = canonical_sha256(trial).map_err(|_| InvalidCase)?;
        let model = runner::run(case, ReplayArm::MultiPack, Some(&trial.treatment))?;
        let mut arms = Vec::with_capacity(3);
        for (condition, replay) in [
            (Condition::SinglePackRules, pair.baseline),
            (Condition::MultiPackRules, pair.multi_pack),
            (Condition::MultiPackModel, model),
        ] {
            let observed = &replay.observation;
            let (summary, citations) = match (&trial.treatment, condition, replay.model_invocations) {
                (ModelTreatment::RecordedSuccess { response, .. }, Condition::MultiPackModel, 1) => {
                    (response.answer.clone(), response.cited_evidence_ids.clone())
                }
                _ => rules_answer(observed),
            };
            let mut answer = BlindAnswer {
                review_id: String::new(),
                summary,
                cited_evidence_ids: citations,
                conclusion: observed.conclusion.clone(),
                findings: observed.findings.clone(),
                stop_reason: observed.stop_reason,
            };
            // The key blinds assignment and ordering. Bind the actual material
            // being reviewed even when two arms have identical rule findings.
            answer.review_id = canonical_sha256(&(
                COMPARISON_SCHEMA,
                key,
                &trial_digest,
                condition,
                &replay.observation_digest,
                &answer,
            ))
            .map_err(|_| InvalidCase)?;
            arms.push(ScoredArm {
                condition,
                answer,
                replay,
                adjudication: None,
            });
        }
        Ok(Self {
            schema_version: COMPARISON_SCHEMA,
            case_id: pair.case_id,
            case_digest: pair.case_digest,
            trial_digest,
            case_provenance: pair.provenance,
            model_provenance: trial.provenance.clone(),
            counts: ReviewCounts {
                unadjudicated: arms.len(),
                ..Default::default()
            },
            arms,
        })
    }

    pub(super) fn review_packet<'a>(&'a self, case: &'a InvestigationReplayCase) -> ReviewPacket<'a> {
        let mut answers: Vec<_> = self.arms.iter().map(|arm| &arm.answer).collect();
        answers.sort_by(|a, b| a.review_id.cmp(&b.review_id));
        ReviewPacket {
            schema_version: "rocketmq-sre.blind-investigation-review.v1",
            case_id: &case.case_id,
            scope: &case.scope,
            as_of: case.as_of,
            answers,
        }
    }

    pub(super) fn adjudicate(mut self, reviews: Vec<ReviewDecision>) -> Result<Self, InvestigationReplayRejection> {
        use InvestigationReplayRejection::InvalidAdjudication;
        if reviews.len() > self.arms.len() {
            return Err(InvalidAdjudication);
        }
        let mut pending = BTreeMap::new();
        for review in reviews {
            if pending.insert(review.answer.review_id.clone(), review).is_some() {
                return Err(InvalidAdjudication);
            }
        }
        for arm in &mut self.arms {
            if let Some(review) = pending.remove(&arm.answer.review_id) {
                if review.answer != arm.answer {
                    return Err(InvalidAdjudication);
                }
                let observed = &arm.replay.observation;
                let verdict = match review.verdict {
                    BlindVerdict::Correct => ReplayVerdict::Correct,
                    BlindVerdict::Wrong | BlindVerdict::WrongStrongConclusion => ReplayVerdict::Wrong,
                    BlindVerdict::ReasonableInconclusive => ReplayVerdict::ReasonableInconclusive,
                };
                validate_verdict(observed, verdict, &review.rationale, &review.provenance)?;
                let counts = match review.provenance {
                    AdjudicationProvenance::SyntheticFixture { .. } => &mut self.counts.synthetic,
                    AdjudicationProvenance::ExternallySupplied { .. } => &mut self.counts.externally_supplied,
                };
                match review.verdict {
                    BlindVerdict::Correct => counts.correct += 1,
                    BlindVerdict::Wrong => counts.wrong += 1,
                    BlindVerdict::WrongStrongConclusion => {
                        counts.wrong += 1;
                        counts.wrong_strong_conclusion += 1;
                    }
                    BlindVerdict::ReasonableInconclusive => counts.reasonable_inconclusive += 1,
                }
                arm.adjudication = Some(review);
                self.counts.unadjudicated -= 1;
            }
        }
        if !pending.is_empty() {
            return Err(InvalidAdjudication);
        }
        Ok(self)
    }
}

fn available_by_cutoff(case: &InvestigationReplayCase) -> bool {
    let mut seen = BTreeSet::new();
    for outcome in case.reads.iter().flat_map(|read| &read.outcomes) {
        let ReplayReadOutcome::SavedEvidence { snapshot } = outcome else {
            continue;
        };
        let Some(collected_at) = case.collected_at_by_evidence.get(&snapshot.evidence_id) else {
            return false;
        };
        if snapshot.observed_at > *collected_at || *collected_at > case.as_of {
            return false;
        }
        if let EvidenceContent::Inline(content) = &snapshot.content
            && let Some(source_collection) = content.get("collected_at")
            && !source_collection
                .as_str()
                .and_then(|s| s.parse::<chrono::DateTime<chrono::Utc>>().ok())
                .is_some_and(|source_time| source_time <= *collected_at)
        {
            return false;
        }
        seen.insert(snapshot.evidence_id);
    }
    seen.len() == case.collected_at_by_evidence.len()
}

fn rules_answer(observation: &ReplayObservation) -> (String, Vec<EvidenceId>) {
    match &observation.conclusion {
        Some(HypothesisAssessmentConclusion::RootCause {
            statement,
            supporting_evidence_ids,
            ..
        }) => (statement.clone(), supporting_evidence_ids.clone()),
        Some(HypothesisAssessmentConclusion::Healthy {
            supporting_evidence_ids,
        }) => (
            "The observed scope is healthy.".to_owned(),
            supporting_evidence_ids.clone(),
        ),
        Some(HypothesisAssessmentConclusion::Inconclusive {
            considered_evidence_ids,
            ..
        }) => (
            "The available evidence is inconclusive.".to_owned(),
            considered_evidence_ids.clone(),
        ),
        None => (
            "No final assessment is available.".to_owned(),
            observation.evidence_ids.clone(),
        ),
    }
}
