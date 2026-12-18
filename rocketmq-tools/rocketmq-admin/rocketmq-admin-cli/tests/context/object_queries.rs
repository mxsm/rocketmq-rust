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

//! Round-trip every address through the executable, including identifiers with shell punctuation.

#[path = "object_queries/cluster.rs"]
mod cluster;

use cluster::{CLIENT, Case, Cluster, Run, SECOND_COMMIT};
use serde_json::{Value, json};

#[tokio::test]
async fn every_listed_address_can_be_read_back_without_its_list_scope() {
    let cluster = Cluster::new(Case::Healthy).await;
    for (list, expected) in [
        (&["ls", "topics"][..], &["topic/Orders"][..]),
        (&["ls", "groups"], &["group/fresh", "group/orders"]),
        (
            &["ls", "queues", "--on", "group/orders"],
            &["queue/Orders@broker-a:0", "queue/Orders@broker-b:0"],
        ),
        (&["ls", "clients", "--on", "group/orders"], &["client/host@orders#7"]),
        (&["ls", "brokers"], &["broker/broker-a", "broker/broker-b"]),
    ] {
        let listed = cluster.run(list, 0).await;
        let mut addresses = listed
            .rows()
            .iter()
            .map(|row| row["address"].as_str().unwrap())
            .collect::<Vec<_>>();
        addresses.sort_unstable();
        assert_eq!(addresses, expected, "{list:?}");
        for address in addresses {
            let fetched = cluster.run(&["get", address], 0).await;
            assert_eq!(fetched.row(address)["address"], address);
            assert_eq!(fetched.rows().len(), 1, "matching values should coalesce for {address}");
        }
        if list[1] == "groups" {
            assert!(listed.discovery.is_empty());
            assert_eq!(listed.calls, vec![vec![201]; 2]);
            let next = listed.result["next"]
                .as_array()
                .unwrap()
                .iter()
                .map(|v| v.as_str().unwrap())
                .collect::<Vec<_>>();
            assert_eq!(next.first(), Some(&"rocketmq-rs"));
            assert!(next.contains(&"--context") && next.contains(&"--context-file"));
            let followed = cluster.run(&next[1..], 0).await;
            assert!(!followed.rows().is_empty());
        }
    }
}

#[tokio::test]
async fn differing_topic_configuration_identifies_both_brokers() {
    let run = Cluster::new(Case::Different)
        .await
        .run(&["get", "topic/Orders"], 0)
        .await;
    assert_eq!(run.rows().len(), 2);
    for (broker, count) in [("broker-a", 1), ("broker-b", 2)] {
        let row = run.rows().iter().find(|row| row["broker"] == broker).unwrap();
        assert_eq!(row["fields"]["read_queues"], count);
        assert_eq!(row["different"], true);
    }
}

#[tokio::test]
async fn refs_join_subscribers_distinct_clients_commits_and_topics() {
    let cluster = Cluster::new(Case::Healthy).await;
    let topic = cluster.run(&["refs", "topic/Orders"], 0).await;
    assert_eq!(
        topic.discovery,
        [224],
        "share one scoped inventory for the topic and its groups"
    );
    let group = &topic.row("group/orders")["fields"];
    assert_eq!(
        group["clients"], 1,
        "a client connected to two Brokers only counts once"
    );
    assert_eq!(group["online"], true);
    assert_eq!(group["last_commit"], SECOND_COMMIT);
    assert_eq!(group["last_commit_source"], "committed_message_store_timestamp");
    let dlq = cluster.run(&["refs", "topic/%DLQ%orders"], 0).await;
    assert_eq!(dlq.discovery, [224]);
    let refs = cluster.run(&["refs", "group/orders"], 0).await;
    for address in [
        "client/host@orders#7",
        "topic/Orders",
        "topic/%RETRY%orders",
        "topic/%DLQ%orders",
    ] {
        assert!(refs.row(address)["fields"]["relation"].is_string(), "{address}");
    }
}

#[tokio::test]
async fn a_missing_group_never_triggers_a_creating_config_read() {
    let cluster = Cluster::new(Case::Healthy).await;
    for verb in ["get", "refs"] {
        let missing = cluster.run(&[verb, "group/missing"], 66).await;
        assert!(missing.discovery.is_empty());
        assert_eq!(missing.calls, vec![vec![201]; 2]);
    }
    // A newly provisioned group can predate its first retry topic.
    let fresh = cluster.run(&["get", "group/fresh/config"], 0).await;
    assert_eq!(fresh.row("group/fresh")["fields"]["retry_max_times"], 7);
    assert_eq!(fresh.row("group/fresh")["fields"]["consume_enabled"], false);
    assert_eq!(fresh.calls, vec![vec![201]; 2]);
    let configured = cluster
        .run(&["ls", "groups", "--where", "consume_enabled = FALSE"], 0)
        .await;
    assert_eq!(configured.rows().len(), 1);
    assert_eq!(configured.row("group/fresh")["fields"]["consume_enabled"], false);
    assert_eq!(configured.calls, vec![vec![201]; 2]);
    let unavailable = Cluster::new(Case::Down).await.run(&["get", "group/missing"], 70).await;
    assert!(
        unavailable.result["error"]
            .as_str()
            .is_some_and(|s| s.contains("Incomplete"))
    );
    let one = Cluster::new(Case::GroupOnlyOnA)
        .await
        .run(&["get", "group/orders"], 0)
        .await;
    assert!(one.discovery.is_empty());
    assert_eq!(one.calls, vec![vec![201]; 2]);
    assert!(one.rows().iter().all(|r| r["different"] == true));
}

#[tokio::test]
async fn a_confirmed_empty_queue_has_no_last_message_timestamp() {
    let address = "queue/Orders@broker-a:0";
    let run = Cluster::new(Case::EmptyQueue).await.run(&["get", address], 0).await;
    let row = run.row(address);
    assert_eq!(row["fields"]["messages"], 0);
    assert_eq!(row["fields"].get("updated_at"), Some(&Value::Null));
    assert!(row.get("unknown").is_none());
}

#[tokio::test]
async fn filters_reuse_topic_configuration_and_only_probe_undecided_brokers() {
    let cluster = Cluster::new(Case::Healthy).await;
    let topics = cluster
        .run(
            &["ls", "topics", "--where", "queues = 1 AND perm = 6 AND groups = 1"],
            0,
        )
        .await;
    assert_eq!(topics.row("topic/Orders")["fields"]["groups"], 1);
    assert_eq!(topics.discovery, [224]);
    assert_eq!(topics.calls, vec![vec![21, 300]; 2]);
    let brokers = cluster
        .run(&["ls", "brokers", "--where", "disk > 0.8 OR in_sync = FALSE"], 0)
        .await;
    assert_eq!(brokers.rows().len(), 2);
    assert_eq!(brokers.calls, [vec![28, 907], vec![28]]);
}

#[tokio::test]
async fn a_500_group_lag_query_fits_exactly_eleven_calls_on_ten_brokers() {
    let cluster = Cluster::new(Case::ManyGroups).await;
    let mut args = ["ls", "groups", "--where", "lag > 10000", "--max-calls", "10"];
    let blocked = cluster.run(&args, 64).await;
    assert!(blocked.discovery.is_empty() && blocked.calls.iter().all(Vec::is_empty));
    args[5] = "11";
    let complete = cluster.run(&args, 0).await;
    assert_eq!(complete.discovery, [224]);
    assert_eq!(complete.calls, vec![vec![317]; 10]);
    assert_eq!(complete.rows().len(), 500);
    for row in complete.rows() {
        assert_eq!(row["fields"]["lag"], 120_010);
    }
}

#[tokio::test]
async fn a_decisive_cheap_filter_skips_client_queries_and_shared_reads_are_charged_once() {
    let cluster = Cluster::new(Case::Healthy).await;
    let filtered = cluster
        .run(&["ls", "groups", "--where", "lag < 10 AND clients > 0"], 0)
        .await;
    assert!(filtered.rows().is_empty());
    assert_eq!(filtered.result["data"]["unmatched"], 1);
    assert_eq!(filtered.calls, vec![vec![317]; 2]);
    let queues = cluster
        .run(
            &[
                "ls",
                "queues",
                "--on",
                "group/orders",
                "--where",
                "lag > 0 AND owner IS NOT NULL",
            ],
            0,
        )
        .await;
    assert_eq!(queues.rows().len(), 2);
    for row in queues.rows() {
        assert_eq!(row["fields"]["owner"], CLIENT);
        assert_eq!(row["fields"]["lag"], 12_001);
    }
    assert_eq!(queues.calls.iter().flatten().filter(|&&code| code == 307).count(), 1);
}

fn assert_unknown(run: &Run, address: &str, field: &str) {
    let row = run.row(address);
    assert_eq!(row["fields"].get(field), Some(&Value::Null), "{row}");
    assert!(row["unknown"].as_array().unwrap().contains(&json!(field)));
    assert!(!run.result["unknown"].as_array().unwrap().is_empty());
}

#[tokio::test]
async fn a_stopped_broker_cannot_turn_unknown_values_into_empty_or_zero() {
    let cluster = Cluster::new(Case::Down).await;
    // A alone passes the threshold. The total is still unobserved.
    let groups = cluster.run(&["ls", "groups", "--where", "lag > 10000"], 70).await;
    assert_unknown(&groups, "group/orders", "lag");
    let brokers = cluster.run(&["ls", "brokers", "--where", "disk > 0"], 70).await;
    assert_unknown(&brokers, "broker/broker-b", "disk");
    assert_eq!(brokers.row("broker/broker-a")["fields"]["disk"], 0.7);
    let queues = cluster
        .run(&["ls", "queues", "--on", "group/orders", "--where", "lag > 0"], 70)
        .await;
    assert_eq!(queues.rows().len(), 1);
    assert_eq!(queues.row("queue/Orders@broker-a:0")["fields"]["lag"], 12_001);
    assert!(queues.result["unknown"].to_string().contains("broker-b"));
    let refs = cluster.run(&["refs", "topic/Orders"], 70).await;
    assert_unknown(&refs, "group/orders", "clients");
    assert_unknown(&refs, "group/orders", "last_commit");
    assert_eq!(refs.row("group/orders")["fields"]["online"], true);
}

#[tokio::test]
async fn logical_and_physical_message_addresses_return_only_the_same_metadata() {
    let cluster = Cluster::new(Case::Healthy).await;
    let logical = "msg/Orders@broker-a:0#5";
    let physical = format!("msg/{}", cluster.physical_id());
    for (address, calls) in [(logical, &[321, 33][..]), (physical.as_str(), &[33])] {
        let output = cluster.run(&["get", address], 0).await;
        let fields = &output.row(logical)["fields"];
        assert_eq!(fields["topic"], "Orders");
        assert_eq!(fields["queue_id"], 0);
        assert_eq!(fields["offset"], 5);
        assert_eq!(fields["stored_at"], SECOND_COMMIT);
        assert_eq!(output.calls[0], calls);
        assert!(output.calls[1].is_empty());
    }
}
