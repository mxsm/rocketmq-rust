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

//! Use real receipts and persistent peer state across separate CLI processes.

use super::*;

impl Cluster {
    async fn changed() -> (Self, String) {
        let mut cluster = Self::new().await;
        let digest = cluster.preview().await;
        let data = cluster.apply(&digest, 0, ["verified", "verified"]).await;
        cluster.expect_retries([3, 5]);
        (cluster, data["operationId"].as_str().unwrap().to_owned())
    }

    fn expect_retries(&mut self, targets: [i32; 2]) {
        for (peer, expected) in [self.a.get_mut(), self.b.get_mut()].into_iter().zip(targets) {
            peer.expected_retries = expected;
            peer.fault = Fault::None;
            peer.sent = false;
            peer.read_back = false;
        }
    }

    async fn undo(&self, id: &str, digest: Option<&str>, code: i32) -> Value {
        self.command(&["undo", &format!("op/{id}")], digest, code).await["data"].take()
    }

    fn journal_size(&self) -> usize {
        fs::read_dir(self.log())
            .unwrap()
            .filter(|entry| entry.as_ref().unwrap().file_name().to_str().unwrap().ends_with(".json"))
            .count()
    }
}

#[tokio::test]
async fn preview_stays_read_only_when_the_apply_budget_is_too_small() {
    let (cluster, id) = Cluster::changed().await;
    for (budget, available) in [("5", false), ("27", false), ("28", true)] {
        let preview = cluster
            .command(&["undo", &format!("op/{id}"), "--max-calls", budget], None, 0)
            .await;
        assert_eq!(preview["data"]["applyAvailable"], available, "{preview}");
        assert_eq!(preview["next"], json!([]));
    }
    assert_eq!(cluster.journal_size(), 2);
}

#[tokio::test]
async fn restores_distinct_values_using_fresh_versions_and_can_undo_the_undo() {
    let (mut cluster, id) = Cluster::changed().await;
    let preview = cluster.undo(&id[..4], None, 0).await;
    for (broker, before) in [("broker-a", 3), ("broker-b", 5)] {
        assert_eq!(
            preview["comparisons"][broker]["retry-max-times"],
            json!({"before":before, "after":8, "current":8, "decision":"restore"})
        );
    }
    assert_eq!(cluster.journal_size(), 2);

    // A different field changed on A. Changes to other groups advanced B's table.
    cluster.a.get_mut().queues = 6;
    cluster.a.get_mut().version += 1;
    cluster.b.get_mut().version += 7;
    let applied = cluster.undo(&id, Some(preview["digest"].as_str().unwrap()), 0).await;
    assert_eq!(applied["changed"], json!(["broker-a", "broker-b"]));
    assert!(cluster.a.borrow().read_back && cluster.b.borrow().read_back);
    assert_eq!((cluster.a.borrow().retries, cluster.b.borrow().retries), (3, 5));
    let inverse = applied["operationId"].as_str().unwrap();
    assert_ne!(inverse, id);
    assert_eq!(cluster.journal_size(), 4);

    cluster.expect_retries([8, 8]);
    let preview = cluster.undo(inverse, None, 0).await;
    cluster
        .undo(inverse, Some(preview["digest"].as_str().unwrap()), 0)
        .await;
    assert_eq!((cluster.a.borrow().retries, cluster.b.borrow().retries), (8, 8));
    assert!(cluster.a.borrow().read_back && cluster.b.borrow().read_back);
    assert_eq!(cluster.journal_size(), 6);
}

#[tokio::test]
async fn one_drifted_field_blocks_the_entire_undo_and_reports_all_three_values() {
    let (mut cluster, id) = Cluster::changed().await;
    let preview = cluster.undo(&id, None, 0).await;
    cluster.b.get_mut().retries = 12;
    cluster.b.get_mut().version += 1;
    let conflict = cluster.undo(&id, None, 0).await;
    assert_eq!(conflict["blocked"], true);
    assert_eq!(
        conflict["comparisons"]["broker-b"]["retry-max-times"],
        json!({"before":5, "after":8, "current":12, "decision":"conflict"})
    );
    cluster.undo(&id, Some(preview["digest"].as_str().unwrap()), 64).await;
    // Both the blocked preview and the next one list just A as a write.
    // Clearing B's conflict does not authorize using the blocked digest.
    cluster.b.get_mut().retries = 5;
    cluster.b.get_mut().version += 1;
    let eligible = cluster.undo(&id, None, 0).await;
    assert_eq!(eligible["blocked"], false);
    assert_ne!(eligible["digest"], conflict["digest"]);
    cluster.undo(&id, Some(conflict["digest"].as_str().unwrap()), 64).await;
    assert!(!cluster.a.borrow().sent && !cluster.b.borrow().sent);
    assert_eq!(cluster.journal_size(), 2);
}

#[tokio::test]
async fn a_smaller_write_set_after_review_requires_a_fresh_digest_before_any_intent() {
    let (mut cluster, id) = Cluster::changed().await;
    let preview = cluster.undo(&id, None, 0).await;
    // B restores itself after returning the original value to the apply-time preview.
    cluster.b.get_mut().fault = Fault::RestoreAfterRead;
    cluster.undo(&id, Some(preview["digest"].as_str().unwrap()), 64).await;
    assert_eq!((cluster.a.borrow().retries, cluster.b.borrow().retries), (8, 5));
    assert!(!cluster.a.borrow().sent && !cluster.b.borrow().sent);
    assert_eq!(cluster.journal_size(), 2);
}

#[tokio::test]
async fn an_already_restored_broker_is_skipped_and_the_other_is_verified() {
    let (mut cluster, id) = Cluster::changed().await;
    cluster.a.get_mut().retries = 3;
    cluster.a.get_mut().version += 1;
    let preview = cluster.undo(&id, None, 0).await;
    assert_eq!(
        preview["comparisons"]["broker-a"]["retry-max-times"]["decision"],
        "skip"
    );
    let applied = cluster.undo(&id, Some(preview["digest"].as_str().unwrap()), 0).await;
    assert_eq!(applied["changed"], json!(["broker-b"]));
    assert!(!cluster.a.borrow().sent && cluster.b.borrow().read_back);
    let nothing_left = cluster.undo(&id, None, 0).await;
    assert_eq!(nothing_left["applyAvailable"], false);
    assert_eq!(nothing_left["brokers"], json!({}));
    assert_eq!(cluster.journal_size(), 4);
}

#[tokio::test]
async fn partial_undo_never_claims_a_failed_write_even_if_its_target_now_matches() {
    let mut cluster = Cluster::new().await;
    cluster.b.get_mut().fault = Fault::Conflict;
    let digest = cluster.preview().await;
    let data = cluster.apply(&digest, 70, ["verified", "failed"]).await;
    cluster.expect_retries([3, 5]);
    cluster.b.get_mut().retries = 8;
    cluster.b.get_mut().version += 1;
    let id = data["operationId"].as_str().unwrap();
    let preview = cluster.undo(id, None, 0).await;
    assert!(preview["brokers"].get("broker-b").is_none());
    let applied = cluster.undo(id, Some(preview["digest"].as_str().unwrap()), 0).await;
    assert_eq!(applied["changed"], json!(["broker-a"]));
    assert_eq!((cluster.a.borrow().retries, cluster.b.borrow().retries), (3, 8));
    assert!(cluster.a.borrow().read_back && !cluster.b.borrow().sent);
}

#[tokio::test]
async fn a_missing_receipt_cannot_authorize_undo_even_with_a_reviewed_digest() {
    let (cluster, id) = Cluster::changed().await;
    let preview = cluster.undo(&id, None, 0).await;
    fs::remove_file(cluster.log().join(format!("{id}.result.json"))).unwrap();
    cluster.undo(&id, Some(preview["digest"].as_str().unwrap()), 70).await;
    assert!(!cluster.a.borrow().sent && !cluster.b.borrow().sent);
    assert_eq!(cluster.journal_size(), 1);
}
