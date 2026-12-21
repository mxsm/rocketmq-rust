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

use std::fs::{self, OpenOptions};
use std::io::{Seek, SeekFrom, Write};
use std::net::TcpListener;
use std::path::PathBuf;

use rocketmq_admin_core::core::client_connection::{
    MAX_CLIENT_CONNECTION_ROWS, PinnedConsumerConnections, QueryConsumerConnectionsRequest,
};
use rocketmq_admin_core::core::consumer::GroupConfigSummary;
use rocketmq_admin_core::core::consumer_observation::{MAX_CONSUMER_PROGRESS_ROWS, QueryConsumerProgressRequest};
use rocketmq_admin_core::core::query::AdminQueryResult;
use serde_json::json;
use uuid::Uuid;

use super::*;
use crate::commands::snapshot::file::PrivateDir;
use crate::next::plan::wire::registered;
use crate::next::recording::file::{Header, Sample, Writer};
use crate::next::recording::time::At;

const T: i64 = 1_800_000_000_000;

struct Flight {
    path: PathBuf,
    context: NamedContext,
    header: Header,
}

impl Drop for Flight {
    fn drop(&mut self) {
        if self.path.exists() {
            fs::remove_dir_all(&self.path).unwrap();
        }
    }
}

impl Flight {
    fn new() -> Self {
        let [ns, a, b] = std::array::from_fn(|_| TcpListener::bind("127.0.0.1:0").unwrap());
        let addr_a = a.local_addr().unwrap().to_string();
        let addr_b = b.local_addr().unwrap().to_string();
        Self {
            path: std::env::temp_dir().join(format!("incident-{}", Uuid::new_v4())),
            context: registered(&ns, &addr_a, &addr_b),
            header: Header {
                format: "v1".into(),
                cli_version: env!("CARGO_PKG_VERSION").into(),
                environment: Some("prod".into()),
                cluster: "East".into(),
                masters: [("broker-a".into(), addr_a), ("broker-b".into(), addr_b)].into(),
                interval_ms: 10_000,
                targets: vec!["prod:group/orders".into()],
                message_group: None,
            },
        }
    }

    fn writer(&self) -> Writer {
        Writer::open(&self.path, self.header.clone(), 7_200_000, 1 << 20).unwrap()
    }

    fn hint(&self) -> Option<String> {
        source(
            &self.path,
            &self.context,
            "orders",
            &["broker-b".into()].into(),
            T + 900_000,
        )
    }

    fn sample(&self, t: i64, enabled: bool) -> Sample {
        let pins = &self.header.masters;
        let settings = |consume_enabled| GroupConfigSummary {
            consume_enabled,
            topics: Some(["Orders".into()].into()),
            ..GroupConfigSummary::default()
        };
        let tables = json!({"broker-a":{"orders":settings(true)},"broker-b":{"orders":settings(enabled)}});
        let progress = QueryConsumerProgressRequest::try_new("East", "orders", MAX_CONSUMER_PROGRESS_ROWS).unwrap();
        let connections =
            QueryConsumerConnectionsRequest::try_new("East", "orders", MAX_CLIENT_CONNECTION_ROWS).unwrap();
        let queues = ["broker-a", "broker-b"].map(|broker| {
            json!({
                "broker_name":broker,"topic":"Orders","queue_id":0,"consumer_offset":1,"broker_offset":1,
                "pull_offset":1,"lag":0,"inflight":0,"last_timestamp":t
            })
        });
        let lag = json!({"consumer_group":"orders","state":"observed","topic_count":1,"queue_count":2,
            "total_lag":0,"max_queue_lag":0,"total_inflight":0,"consume_tps":0.0,"queues":queues,"truncated":false});
        let links = PinnedConsumerConnections::default();
        Sample {
            t,
            rpc_calls: 6,
            skipped: 0,
            calls: vec![
                json!({"t":t+1,"q":"get_all_subscription_group","req":{"masters":pins},
                    "verb":"get","target":0,"ms":1,"ok":AdminQueryResult::complete(tables)}),
                json!({"t":t+2,"q":"query_pinned_consumer_progress","req":{"request":progress,"masters":pins},
                    "verb":"ls","kind":"queues","target":0,"ms":1,"ok":AdminQueryResult::complete(lag)}),
                json!({"t":t+3,"q":"query_consumer_connections_pinned","req":{"request":connections,"masters":pins},
                    "verb":"refs","target":0,"ms":1,"ok":AdminQueryResult::complete(links)}),
            ],
        }
    }
}

#[test]
fn ignore_samples_at_or_after_the_start_of_diagnosis() {
    let f = Flight::new();
    let mut writer = f.writer();
    let affected = ["broker-b".into()].into();
    writer.append(f.sample(T, true)).unwrap();
    let early = source(&f.path, &f.context, "orders", &affected, T + 4).unwrap();
    writer.append(f.sample(T + 10_000, true)).unwrap();
    assert_eq!(
        source(&f.path, &f.context, "orders", &affected, T + 10_003),
        Some(early)
    );
    assert!(source(&f.path, &f.context, "orders", &affected, T + 3).is_none());
}

#[test]
fn choose_the_last_complete_enabled_round_and_replay_its_actual_cutoff() {
    let f = Flight::new();
    assert!(f.hint().is_none());
    assert!(!f.path.exists());
    let mut writer = f.writer();
    writer.append(f.sample(T, true)).unwrap();
    assert_eq!(f.hint().unwrap(), "flight.rmqrec@2027-01-15T08:00:00.003Z");
    writer.append(f.sample(T + 10_000, true)).unwrap();
    writer.append(f.sample(T + 600_000, false)).unwrap();
    let hint = f.hint().unwrap();
    assert_eq!(hint, "flight.rmqrec@2027-01-15T08:00:10.003Z");

    let mut archive = Archive::open(&f.path).unwrap();
    let (_, mut reads) = archive.at(&At::parse(&hint).unwrap().time).unwrap();
    reads.select(Some(0), Verb::Get);
    let mut scope = reads.scope(DEFAULT_MAX_CALLS).unwrap();
    let rows = group::observe(&mut reads, &mut scope, "orders", false)
        .now_or_never()
        .unwrap()
        .unwrap();
    reads.finish(Ok(())).unwrap();
    assert!(reads.single_round());
    assert_eq!(scope.now_millis, T + 10_000);
    assert_eq!(rows[1].fields["consume_enabled"], Cell::Bool(true));
}

#[test]
fn never_mix_rounds_or_guess_at_missing_or_partial_evidence() {
    let f = Flight::new();
    let mut writer = f.writer();
    let mut sample = f.sample(T, true);
    sample.calls.pop();
    writer.append(sample).unwrap();
    writer.append(f.sample(T + 10_000, false)).unwrap();
    let mut sample = f.sample(T + 20_000, true);
    sample.calls[0]["ok"]["partial"] = json!(true);
    writer.append(sample).unwrap();
    let mut sample = f.sample(T + 30_000, true);
    sample.calls[1]["ok"]["data"]["truncated"] = json!(true);
    writer.append(sample).unwrap();
    assert!(f.hint().is_none());
}

#[test]
fn require_direct_enabled_evidence_on_each_affected_broker() {
    let mut f = Flight::new();
    f.header.targets.push("prod:group/other".into());
    let mut writer = f.writer();
    let mut sample = f.sample(T, true);
    sample.calls[0]["target"] = json!(1);
    writer.append(sample).unwrap();
    assert!(f.hint().is_none());

    let mut sample = f.sample(T + 10_000, true);
    sample.calls[0]["ok"]["data"]["broker-a"]["orders"]["consume_enabled"] = json!(false);
    writer.append(sample).unwrap();
    assert!(f.hint().is_some());
    for affected in [
        BTreeSet::new(),
        ["broker-c".into()].into(),
        ["broker-a".into(), "broker-b".into()].into(),
    ] {
        assert!(source(&f.path, &f.context, "orders", &affected, T + 20_000).is_none());
    }
}

#[test]
fn reject_unregistered_or_mismatched_recordings_and_ambiguous_clocks() {
    for alter in [
        |h: &mut Header| {
            h.environment = None;
            h.targets = vec!["group/orders".into()];
        },
        |h: &mut Header| {
            h.environment = Some("other".into());
            h.targets = vec!["group/orders".into()];
        },
        |h: &mut Header| h.cluster = "West".into(),
        |h: &mut Header| h.targets = vec!["prod:group/orders/config".into()],
        |h: &mut Header| h.targets = vec!["prod:group/other".into()],
        |h: &mut Header| {
            h.masters.insert("broker-b".into(), "localhost:1".into());
        },
    ] {
        let mut f = Flight::new();
        alter(&mut f.header);
        f.writer().append(f.sample(T, true)).unwrap();
        assert!(f.hint().is_none());
    }
    let f = Flight::new();
    let mut writer = f.writer();
    writer.append(f.sample(T, true)).unwrap();
    assert!(source(&f.path, &f.context, "orders", &["broker-b".into()].into(), T + 1).is_none());
    writer.append(f.sample(T + 3, false)).unwrap();
    assert!(f.hint().is_none());
}

#[test]
fn rounds_recorded_with_other_masters_are_not_a_baseline() {
    let mut f = Flight::new();
    f.writer().append(f.sample(T, true)).unwrap();
    let pins = f.header.masters.clone();
    f.header.masters.insert("broker-b".into(), "localhost:1".into());
    f.writer().append(f.sample(T + 10_000, true)).unwrap();
    assert_eq!(f.hint().unwrap(), "flight.rmqrec@2027-01-15T08:00:00.003Z");
    f.header.masters = pins;
    f.writer().append(f.sample(T + 20_000, true)).unwrap();
    assert_eq!(f.hint().unwrap(), "flight.rmqrec@2027-01-15T08:00:20.003Z");
}

#[test]
fn incomplete_tail_is_invisible_but_corruption_and_oversize_suppress_advice() {
    let f = Flight::new();
    f.writer().append(f.sample(T, true)).unwrap();
    let path = f.path.join("20270115T080000.000Z.jsonl");
    let mut file = OpenOptions::new().write(true).open(&path).unwrap();
    let end = file.seek(SeekFrom::End(0)).unwrap();
    file.write_all(b"{").unwrap();
    assert!(f.hint().is_some());
    // A tail without a committed newline is otherwise safe to ignore.
    file.set_len(MAX_BYTES + 1).unwrap();
    assert!(f.hint().is_none());
    file.set_len(end + 1).unwrap();
    writeln!(file).unwrap();
    assert!(f.hint().is_none());
}

#[test]
fn implicit_listing_is_bounded_and_does_not_restrict_explicit_replay() {
    let f = Flight::new();
    f.writer().append(f.sample(T, true)).unwrap();
    let dir = PrivateDir::open(&f.path).unwrap();
    for i in 0..MAX_ENTRIES {
        dir.create_file(format!("other-{i}").as_ref()).unwrap();
    }
    assert!(f.hint().is_none());
    Archive::open(&f.path).unwrap();
}

#[cfg(unix)]
#[test]
fn ignore_symbolic_links_to_otherwise_matching_recordings() {
    use std::os::unix::fs::PermissionsExt;

    let f = Flight::new();
    f.writer().append(f.sample(T, true)).unwrap();
    let link = f.path.with_extension("link");
    std::os::unix::fs::symlink(&f.path, &link).unwrap();
    let hint = source(&link, &f.context, "orders", &["broker-b".into()].into(), T + 10_000);
    fs::remove_file(link).unwrap();
    assert!(hint.is_none());
    let segment = f.path.join("20270115T080000.000Z.jsonl");
    fs::set_permissions(&segment, fs::Permissions::from_mode(0o644)).unwrap();
    assert!(f.hint().is_none());
}
