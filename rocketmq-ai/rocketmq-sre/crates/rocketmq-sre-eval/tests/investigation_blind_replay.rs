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

use std::{fs, path::Path, process::Command};

use serde_json::{Value, json};

const CASE: &str = "../../tests/replay/investigation/store-pressure.case.json";
const TRIAL: &str = "../../tests/replay/investigation/store-pressure.trial.json";

fn compare(trial: &Path, key: &Path, reviews: Option<&Path>, output: &Path) -> bool {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_investigation-replay"));
    cmd.current_dir(env!("CARGO_MANIFEST_DIR"))
        .args(["--case", CASE, "--trial"])
        .arg(trial)
        .arg("--review-key")
        .arg(key)
        .arg("--output")
        .arg(output);
    if let Some(reviews) = reviews {
        cmd.arg("--reviews").arg(reviews);
    }
    cmd.output().unwrap().status.success()
}

fn write(path: &Path, value: &Value) {
    fs::write(path, serde_json::to_vec(value).unwrap()).unwrap();
}

fn read(path: &Path) -> Value {
    serde_json::from_slice(&fs::read(path).unwrap()).unwrap()
}

#[test]
fn freezes_conditions_blinds_answers_and_scores_only_exact_reviewed_outputs() {
    let temp = tempfile::tempdir().unwrap();
    let key = temp.path().join("key");
    let packet = temp.path().join("packet");
    let decisions = temp.path().join("decisions");
    let scores = temp.path().join("scores");
    let trial = Path::new(TRIAL);
    write(&key, &json!("a".repeat(64)));
    assert!(compare(trial, &key, None, &packet));
    let visible = read(&packet);
    let answers = visible["answers"].as_array().unwrap();
    assert_eq!(answers.len(), 3);
    assert!(
        answers
            .windows(2)
            .all(|pair| pair[0]["review_id"].as_str() < pair[1]["review_id"].as_str())
    );
    let encoded = visible.to_string();
    for hidden in [
        "single_pack_rules",
        "multi_pack_model",
        "model_invocations",
        "trial_digest",
        "input_fingerprint",
        "output_bytes",
        "storage\":\"inline",
    ] {
        assert!(!encoded.contains(hidden), "{hidden}");
    }
    let explanation = answers
        .iter()
        .find(|a| a["summary"].as_str().unwrap().contains("successive samples"))
        .unwrap();
    assert_eq!(explanation["cited_evidence_ids"].as_array().unwrap().len(), 1);
    let review = json!({
        "answer": explanation, "verdict":"correct","rationale":"Synthetic fixture citation matches the pressure observation.",
        "provenance":{"kind":"synthetic_fixture","fixture_ref":"store-pressure"}
    });
    write(&decisions, &json!([review]));
    assert!(compare(trial, &key, Some(&decisions), &scores));
    let scored = read(&scores);
    assert_eq!(scored["counts"]["unadjudicated"], 2);
    assert_eq!(scored["counts"]["synthetic"]["correct"], 1);
    assert_eq!(scored["counts"]["externally_supplied"]["correct"], 0);
    let on = &scored["arms"][2];
    let off = &scored["arms"][1];
    assert_eq!(on["condition"], "multi_pack_model");
    assert_eq!(on["replay"]["model_invocations"], 1);
    assert_eq!(on["replay"]["known_reported_cost"]["model_calls"], 1);
    assert_eq!(
        on["replay"]["known_reported_cost"]["output_bytes"].as_u64().unwrap(),
        off["replay"]["known_reported_cost"]["output_bytes"].as_u64().unwrap() + 509
    );
    assert_eq!(off["replay"]["model_invocations"], 0);
    assert_eq!(on["replay"]["observation"], off["replay"]["observation"]);
    assert_eq!(on["replay"]["read_observations"], off["replay"]["read_observations"]);
    assert_eq!(on["replay"]["snapshot"]["budget"], off["replay"]["snapshot"]["budget"]);
    assert_eq!(on["adjudication"]["verdict"], "correct");
    assert!(off["adjudication"].is_null());
    let mut independently_scored = review.clone();
    independently_scored["verdict"] = json!("wrong_strong_conclusion");
    independently_scored["provenance"] = json!({
        "kind":"externally_supplied", "adjudicator_ref":"fixture-reviewer", "source_ref":"test-only-reference"
    });
    let separate = temp.path().join("separate-score");
    write(&decisions, &json!([independently_scored]));
    assert!(compare(trial, &key, Some(&decisions), &separate));
    let scoped = read(&separate);
    assert_eq!(scoped["counts"]["externally_supplied"]["wrong"], 1);
    assert_eq!(scoped["counts"]["externally_supplied"]["wrong_strong_conclusion"], 1);
    assert_eq!(scoped["counts"]["synthetic"]["wrong"], 0);
    let rejected = temp.path().join("rejected");
    let mut edited = review.clone();
    edited["answer"]["summary"] = json!("changed after review");
    for invalid in [json!([edited]), json!([review, review])] {
        write(&decisions, &invalid);
        assert!(!compare(trial, &key, Some(&decisions), &rejected));
        assert!(!rejected.exists());
    }
    let mut abstention = review.clone();
    abstention["verdict"] = json!("reasonable_inconclusive");
    write(&decisions, &json!([abstention]));
    assert!(!compare(trial, &key, Some(&decisions), &rejected));
    write(&decisions, &json!([review]));
    write(&key, &json!("b".repeat(64)));
    assert!(!compare(trial, &key, Some(&decisions), &rejected));
}

#[test]
fn rejects_changed_baseline_foreign_citations_and_sensitive_or_oversized_captures() {
    let temp = tempfile::tempdir().unwrap();
    let key = temp.path().join("key");
    let trial = temp.path().join("trial");
    let out = temp.path().join("output");
    write(&key, &json!("a".repeat(64)));
    let original = read(&Path::new(env!("CARGO_MANIFEST_DIR")).join(TRIAL));
    for (pointer, invalid) in [
        ("/case_digest", json!("different case")),
        ("/rules_observation_digest", json!("different saved rules")),
        (
            "/treatment/response/cited_evidence_ids",
            json!(["00000000-0000-4000-8000-000000000001"]),
        ),
        ("/treatment/response/answer", json!("token=synthetic-marker")),
        ("/treatment/output_bytes", json!(65537)),
        ("/treatment/output_bytes", json!(1)),
    ] {
        let mut changed = original.clone();
        *changed.pointer_mut(pointer).unwrap() = invalid;
        write(&trial, &changed);
        assert!(!compare(&trial, &key, None, &out), "{pointer}");
        assert!(!out.exists());
    }
}
