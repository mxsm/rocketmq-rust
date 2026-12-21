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

use cluster::Outcome::{Complete, Failed, Invalid, NotFound, Partial};
use cluster::{CLIENT, Case, Cluster, Outcome, Run, SECOND_COMMIT};
use serde_json::{Value, json};

async fn read_back(cluster: &Cluster, run: &Run) {
    for row in run.rows() {
        let address = row["address"].as_str().unwrap();
        let fetched = cluster.run(&["get", address], Complete).await;
        assert_eq!(fetched.row(address)["address"], address);
        assert_eq!(fetched.rows().len(), 1, "matching values should coalesce for {address}");
        if !fetched.result["next"].as_array().unwrap().is_empty() {
            follow_next(cluster, &fetched).await;
        }
    }
}

async fn follow_next(cluster: &Cluster, run: &Run) {
    let hints = run.result["next"].as_array().unwrap();
    assert!(!hints.is_empty());
    for hint in hints {
        let argv = hint["argv"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_str().unwrap())
            .collect::<Vec<_>>();
        let followed = cluster.run(&argv[1..], Complete).await;
        if run.result["operation"] == "ls" {
            assert_eq!(argv[1], "get");
            assert_eq!(run.row(argv[2])["address"], argv[2]);
        }
        if argv[1] == "get" {
            assert_eq!(followed.row(argv[2])["address"], argv[2]);
        }
    }
}

async fn check_allow_unknown(cluster: &Cluster, args: &[&str], expected: Outcome) -> Run {
    let strict = cluster.run(args, expected).await;
    let mut args = args.to_vec();
    args.push("--allow-unknown");
    let allowed = cluster.run(&args, expected).await;
    for key in ["status", "coverage", "unknown", "data", "error", "failures"] {
        assert_eq!(strict.result[key], allowed.result[key], "{args:?} {key}");
    }
    strict
}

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
        let listed = cluster.run(list, Complete).await;
        let mut addresses = listed
            .rows()
            .iter()
            .map(|row| row["address"].as_str().unwrap())
            .collect::<Vec<_>>();
        addresses.sort_unstable();
        assert_eq!(addresses, expected, "{list:?}");
        read_back(&cluster, &listed).await;
        follow_next(&cluster, &listed).await;
        if list[1] == "groups" {
            assert!(listed.discovery.is_empty());
            assert_eq!(listed.calls, vec![vec![201]; 2]);
        }
    }
}

#[tokio::test]
async fn differing_topic_configuration_identifies_both_brokers() {
    let run = Cluster::new(Case::Different)
        .await
        .run(&["get", "topic/Orders"], Complete)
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
    let topic = cluster.run(&["refs", "topic/Orders"], Complete).await;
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
    let dlq = cluster.run(&["refs", "topic/%DLQ%orders"], Complete).await;
    assert_eq!(dlq.discovery, [224]);
    let refs = cluster.run(&["refs", "group/orders"], Complete).await;
    for address in [
        "client/host@orders#7",
        "topic/Orders",
        "topic/%RETRY%orders",
        "topic/%DLQ%orders",
    ] {
        assert!(refs.row(address)["fields"]["relation"].is_string(), "{address}");
    }
    for result in [&topic, &refs, &dlq] {
        read_back(&cluster, result).await;
        follow_next(&cluster, result).await;
    }
}

#[tokio::test]
async fn a_missing_group_never_triggers_a_creating_config_read() {
    let cluster = Cluster::new(Case::Healthy).await;
    for verb in ["get", "refs"] {
        let missing = check_allow_unknown(&cluster, &[verb, "group/missing"], NotFound).await;
        assert!(missing.discovery.is_empty());
        assert_eq!(missing.calls, vec![vec![201]; 2]);
    }
    // A newly provisioned group can predate its first retry topic.
    let fresh = cluster.run(&["get", "group/fresh/config"], Complete).await;
    assert_eq!(fresh.row("group/fresh")["fields"]["retry_max_times"], 7);
    assert_eq!(fresh.row("group/fresh")["fields"]["consume_enabled"], false);
    assert_eq!(fresh.calls, vec![vec![201]; 2]);
    let configured = cluster
        .run(&["ls", "groups", "--where", "consume_enabled = FALSE"], Complete)
        .await;
    assert_eq!(configured.rows().len(), 1);
    assert_eq!(configured.row("group/fresh")["fields"]["consume_enabled"], false);
    assert_eq!(configured.calls, vec![vec![201]; 2]);
    let unavailable = check_allow_unknown(&Cluster::new(Case::Down).await, &["get", "group/missing"], Failed).await;
    assert!(
        unavailable.result["error"]
            .as_str()
            .is_some_and(|s| s.contains("Incomplete"))
    );
    let one = Cluster::new(Case::GroupOnlyOnA)
        .await
        .run(&["get", "group/orders"], Complete)
        .await;
    assert!(one.discovery.is_empty());
    assert_eq!(one.calls, vec![vec![201]; 2]);
    assert!(one.rows().iter().all(|r| r["different"] == true));
}

#[tokio::test]
async fn a_filter_sees_configured_groups_without_a_retry_topic_or_offsets() {
    let cluster = Cluster::new(Case::Healthy).await;
    // "fresh" has neither. Its lag is a confirmed NULL, not an unread value.
    for condition in ["lag IS NULL", "lag IS NULL AND consume_enabled = FALSE"] {
        let idle = cluster.run(&["ls", "groups", "--where", condition], Complete).await;
        assert_eq!(idle.rows().len(), 1, "{condition}");
        assert_eq!(idle.row("group/fresh")["fields"]["lag"], Value::Null);
        assert_eq!(idle.result["data"]["unmatched"], 1);
    }
    let lagging = cluster.run(&["ls", "groups", "--where", "lag >= 0"], Complete).await;
    assert_eq!(lagging.rows().len(), 1);
    assert_eq!(lagging.row("group/orders")["fields"]["lag"], 24_002);
    // With one master down, only the answer from the other is known.
    let partial = check_allow_unknown(
        &Cluster::new(Case::Down).await,
        &["ls", "groups", "--where", "lag IS NULL"],
        Partial,
    )
    .await;
    assert_unknown(partial.row("group/fresh"), "lag");
}

#[tokio::test]
async fn a_confirmed_empty_queue_has_no_last_message_timestamp() {
    let address = "queue/Orders@broker-a:0";
    let run = Cluster::new(Case::EmptyQueue)
        .await
        .run(&["get", address], Complete)
        .await;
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
            Complete,
        )
        .await;
    assert_eq!(topics.row("topic/Orders")["fields"]["groups"], 1);
    assert_eq!(topics.discovery, [224]);
    assert_eq!(topics.calls, vec![vec![21, 300]; 2]);
    let brokers = cluster
        .run(&["ls", "brokers", "--where", "disk > 0.8 OR in_sync = FALSE"], Complete)
        .await;
    assert_eq!(brokers.rows().len(), 2);
    assert_eq!(brokers.calls, [vec![28, 907], vec![28]]);
}

#[tokio::test]
async fn a_500_group_lag_query_fits_exactly_twenty_calls_on_ten_brokers() {
    let cluster = Cluster::new(Case::ManyGroups).await;
    let mut args = ["ls", "groups", "--where", "lag > 10000", "--max-calls", "19"];
    let blocked = check_allow_unknown(&cluster, &args, Invalid).await;
    assert!(blocked.discovery.is_empty() && blocked.calls.iter().all(Vec::is_empty));
    args[5] = "20";
    let complete = cluster.run(&args, Complete).await;
    assert!(complete.discovery.is_empty());
    assert_eq!(complete.calls, vec![vec![201, 317]; 10]);
    assert_eq!(complete.rows().len(), 500);
    for row in complete.rows() {
        assert_eq!(row["fields"]["lag"], 120_010);
    }
}

#[tokio::test]
async fn a_decisive_cheap_filter_skips_client_queries_and_shared_reads_are_charged_once() {
    let cluster = Cluster::new(Case::Healthy).await;
    let filtered = cluster
        .run(&["ls", "groups", "--where", "lag < 10 AND clients > 0"], Complete)
        .await;
    assert!(filtered.rows().is_empty());
    assert_eq!(filtered.result["data"]["unmatched"], 2);
    assert_eq!(filtered.calls, vec![vec![201, 317]; 2]);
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
            Complete,
        )
        .await;
    assert_eq!(queues.rows().len(), 2);
    for row in queues.rows() {
        assert_eq!(row["fields"]["owner"], CLIENT);
        assert_eq!(row["fields"]["lag"], 12_001);
    }
    assert_eq!(queues.calls.iter().flatten().filter(|&&code| code == 307).count(), 1);
}

fn assert_unknown(row: &Value, field: &str) {
    assert_eq!(row["fields"].get(field), Some(&Value::Null), "{row}");
    assert!(row["unknown"].as_array().unwrap().contains(&json!(field)));
}

#[tokio::test]
async fn accepting_a_partial_table_changes_only_the_exit_code() {
    let cluster = Cluster::new(Case::Down).await;
    let mut args = vec!["ls", "groups", "--where", "lag > 10000", "--output=table"];
    let (default, ..) = cluster.invoke(&args, 70).await;
    assert!(
        default.contains("UNKNOWN") && default.contains("group/orders"),
        "{default}"
    );
    args.push("--allow-unknown");
    let (accepted, ..) = cluster.invoke(&args, 0).await;
    assert_eq!(accepted, default);
}

#[tokio::test]
async fn a_stopped_broker_cannot_turn_unknown_values_into_empty_or_zero() {
    let cluster = Cluster::new(Case::Down).await;
    // A NameServer inventory confirms registration, not availability.
    let inventory = cluster.run(&["ls", "brokers"], Complete).await;
    assert_eq!(inventory.discovery, [106]);
    assert!(inventory.calls.iter().all(Vec::is_empty));
    assert_eq!(inventory.row("broker/broker-b")["fields"], json!({}));
    let topics = cluster.run(&["ls", "topics"], Complete).await;
    assert_eq!(topics.discovery, [224]);
    assert!(topics.calls.iter().all(Vec::is_empty));

    let listed = check_allow_unknown(&cluster, &["ls", "groups"], Partial).await;
    assert_eq!(listed.rows().len(), 2);
    assert_eq!(listed.calls, [vec![201]]);

    // A alone passes the threshold. The total is still unobserved.
    let groups = check_allow_unknown(&cluster, &["ls", "groups", "--where", "lag > 10000"], Partial).await;
    assert_unknown(groups.row("group/orders"), "lag");
    assert_eq!(groups.result["data"]["matched"], 0);
    assert_eq!(groups.result["data"]["unmatched"], 0);
    let brokers = check_allow_unknown(&cluster, &["ls", "brokers", "--where", "disk > 0"], Partial).await;
    assert_unknown(brokers.row("broker/broker-b"), "disk");
    assert_eq!(brokers.row("broker/broker-a")["fields"]["disk"], 0.7);
    let topics = check_allow_unknown(&cluster, &["ls", "topics", "--where", "groups > 0"], Partial).await;
    assert_unknown(topics.row("topic/Orders"), "groups");

    let queues = check_allow_unknown(
        &cluster,
        &["ls", "queues", "--on", "group/orders", "--where", "lag > 0"],
        Partial,
    )
    .await;
    assert_eq!(queues.rows().len(), 1);
    assert_eq!(queues.row("queue/Orders@broker-a:0")["fields"]["lag"], 12_001);
    assert!(queues.result["unknown"].to_string().contains("broker-b"));
    let clients = check_allow_unknown(&cluster, &["ls", "clients", "--on", "group/orders"], Partial).await;
    assert_eq!(
        clients.row("client/host@orders#7")["fields"]["brokers"],
        json!(["broker-a"])
    );
}

#[tokio::test]
async fn a_broker_without_a_master_is_listed_as_unknown_beside_the_others() {
    let cluster = Cluster::new(Case::NoMaster).await;
    let listed = check_allow_unknown(&cluster, &["ls", "brokers"], Partial).await;
    assert_eq!(listed.discovery, [106]);
    assert_eq!(listed.rows().len(), 2);
    assert!(listed.calls.iter().all(Vec::is_empty));
    let unknown = json!({"subject":"broker/broker-b","reason":"No master is registered"});
    assert_eq!(listed.result["unknown"], json!([unknown]));
    assert_eq!(listed.result["data"]["matched"], 1);
    follow_next(&cluster, &listed).await;

    // Its replica is listening. The context never authorized that address.
    let filtered = check_allow_unknown(
        &cluster,
        &["ls", "brokers", "--where", "disk > 0 AND in_sync = FALSE"],
        Partial,
    )
    .await;
    assert_eq!(filtered.calls, [vec![28, 907], vec![]]);
    assert_eq!(filtered.row("broker/broker-a")["fields"]["disk"], 0.7);
    for field in ["disk", "in_sync"] {
        assert_unknown(filtered.row("broker/broker-b"), field);
    }
    assert_eq!(filtered.result["unknown"], json!([unknown]));
}

#[tokio::test]
async fn get_preserves_known_fields_and_distinguishes_a_failed_message_read() {
    let cluster = Cluster::new(Case::Down).await;
    for address in ["topic/Orders", "group/orders"] {
        let run = check_allow_unknown(&cluster, &["get", address], Partial).await;
        let broker = |name: &str| run.rows().iter().find(|row| row["broker"] == name).unwrap();
        assert_eq!(broker("broker-a")["fields"]["configured"], true);
        assert_unknown(broker("broker-b"), "configured");
    }
    for (address, field) in [("broker/broker-b", "disk"), ("queue/Orders@broker-b:0", "messages")] {
        let run = check_allow_unknown(&cluster, &["get", address], Partial).await;
        assert_unknown(run.row(address), field);
    }
    let client = check_allow_unknown(&cluster, &["get", "client/host@orders#7"], Partial).await;
    assert_eq!(client.row("client/host@orders#7")["fields"]["online"], true);
    check_allow_unknown(&cluster, &["get", "msg/Orders@broker-b:0#5"], Failed).await;
}

#[tokio::test]
async fn refs_preserves_positive_evidence_but_not_incomplete_totals() {
    let cluster = Cluster::new(Case::Down).await;
    let refs = check_allow_unknown(&cluster, &["refs", "topic/Orders"], Partial).await;
    assert_unknown(refs.row("group/orders"), "clients");
    assert_unknown(refs.row("group/orders"), "last_commit");
    assert_eq!(refs.row("group/orders")["fields"]["online"], true);
    let group = check_allow_unknown(&cluster, &["refs", "group/orders"], Partial).await;
    assert_eq!(group.row("client/host@orders#7")["fields"]["online"], true);
    assert_eq!(group.row("topic/Orders")["fields"]["relation"], "subscription");
}

#[tokio::test]
async fn logical_and_physical_message_addresses_return_only_the_same_metadata() {
    let cluster = Cluster::new(Case::Healthy).await;
    let logical = "msg/Orders@broker-a:0#5";
    let physical = format!("msg/{}", cluster.physical_id());
    for (address, calls) in [(logical, &[321, 33][..]), (physical.as_str(), &[33])] {
        let output = cluster.run(&["get", address], Complete).await;
        let fields = &output.row(logical)["fields"];
        assert_eq!(fields["topic"], "Orders");
        assert_eq!(fields["queue_id"], 0);
        assert_eq!(fields["offset"], 5);
        assert_eq!(fields["stored_at"], SECOND_COMMIT);
        assert_eq!(output.calls[0], calls);
        assert!(output.calls[1].is_empty());
        follow_next(&cluster, &output).await;
    }
}
