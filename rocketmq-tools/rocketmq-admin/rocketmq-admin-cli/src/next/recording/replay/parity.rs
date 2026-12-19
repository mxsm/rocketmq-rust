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

use std::fs;

use serde_json::Value;
use tokio::time::Instant;
use uuid::Uuid;

use super::RecordedReads;
use crate::next::Address;
use crate::next::columns::Kind;
use crate::next::diagnosis::loopback::with_group;
use crate::next::filter::{DEFAULT_MAX_CALLS, Plan};
use crate::next::reads::{Error, Reads, Scope};
use crate::next::recording::file::{Header, Sample, Writer, read_segment};
use crate::next::recording::{Recording, Verb};
use crate::next::render::{Cell, Identity};
use crate::next::verbs::{get, ls, refs, why};

const TARGET: &str = "group/order-service";
// Like a group capture, but keep each live result to compare after shutdown.
const QUERIES: [(Verb, Option<&str>); 7] = [
    (Verb::Get, None),
    (Verb::Ls(Kind::Groups), None),
    (Verb::Ls(Kind::Groups), Some("lag > 0")),
    (Verb::Ls(Kind::Queues), Some("growth > 0")),
    (Verb::Ls(Kind::Clients), None),
    (Verb::Refs, None),
    (Verb::Why, None),
];

#[derive(Debug, PartialEq)]
struct Output {
    table: String,
    evidence: Vec<u8>,
    exit: i32,
    calls: usize,
}

async fn run(reads: &mut dyn Reads, scope: &mut Scope, verb: Verb, filter: Option<&str>) -> Result<Output, Error> {
    let target: Address = TARGET.parse().unwrap();
    let before = scope.remaining;
    let mut report = match verb {
        Verb::Get => get::run(reads, scope, &target, None).await?,
        Verb::Ls(kind) => {
            let mut plan = Plan::compile(kind, filter, before)?;
            plan.prepare(Some(scope.masters.len()), before)?;
            let group = matches!(kind, Kind::Queues | Kind::Clients).then_some("order-service");
            ls::run(reads, scope, kind, &plan, group).await?
        }
        Verb::Refs => refs::run(reads, scope, &target).await?,
        Verb::Why => {
            why::Request::new(&target, None, None, false, false)?
                .run(reads, scope)
                .await?
        }
    };
    if matches!(verb, Verb::Ls(Kind::Queues)) {
        // The second sample grows by one, then the diagnosis sees the old lag.
        assert_eq!(report.rows.len(), 1);
        assert_eq!(report.rows[0].address, "queue/OrderCreated@broker-b:0");
        assert_eq!(report.rows[0].fields["growth"], Cell::Integer(1));
    }
    report.finish(Some(vec!["--context".into(), "east".into()]))?;
    let identity = Identity {
        context: Some("east".into()),
        cluster: scope.cluster.clone(),
        registered: true,
    };
    Ok(Output {
        table: report.table(&identity),
        evidence: serde_json::to_vec(&(&report.rows, &report.diagnosis)).unwrap(),
        exit: report.exit_code(false),
        calls: before - scope.remaining,
    })
}

fn persist(header: Header, sample: Sample) -> Vec<u8> {
    let dir = std::env::temp_dir().join(format!("rmq-parity-{}", Uuid::new_v4()));
    let mut writer = Writer::open(&dir, header, 120_000, 1 << 20).unwrap();
    writer.append(sample).unwrap();
    drop(writer);
    let path = fs::read_dir(&dir)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| path.extension().is_some_and(|ext| ext == "jsonl"))
        .unwrap();
    let bytes = fs::read(path).unwrap();
    fs::remove_dir_all(dir).unwrap();
    bytes
}

#[tokio::test]
async fn one_private_round_replays_live_tables_evidence_and_exit_codes_after_disconnect() {
    let mut live = Vec::new();
    let mut captured = None;
    with_group(async |session, scope| {
        let mut recording = Recording::new(session);
        for (verb, filter) in QUERIES {
            recording.select(0, verb);
            live.push(run(&mut recording, scope, verb, filter).await.unwrap());
        }
        let header = Header {
            format: "v1".into(),
            cli_version: env!("CARGO_PKG_VERSION").into(),
            environment: Some("east".into()),
            cluster: scope.cluster.clone(),
            interval_ms: 60_000,
            targets: vec![TARGET.into()],
            message_group: None,
            masters: scope.masters.clone(),
        };
        let mut calls: Vec<Value> = recording
            .finish()
            .unwrap()
            .into_iter()
            .map(|call| serde_json::to_value(call).unwrap())
            .collect();
        // Put the RPC timestamps on the fixture's clock without changing their spacing.
        let shift = scope.now_millis - calls[0]["t"].as_i64().unwrap();
        for call in &mut calls {
            call["t"] = (call["t"].as_i64().unwrap() + shift).into();
        }
        let sample = Sample {
            t: scope.now_millis,
            rpc_calls: DEFAULT_MAX_CALLS - scope.remaining,
            skipped: 0,
            calls,
        };
        captured = Some((header, sample));
    })
    .await;

    // The loopback servers and session are gone. Replay at a later instant,
    // retaining the observation time used for the live diagnosis.
    let (header, sample) = captured.unwrap();
    let observed = sample.t;
    let at = observed + 30_000;
    let bytes = persist(header, sample);
    tokio::time::pause();
    let start = Instant::now();
    for ((verb, filter), expected) in QUERIES.into_iter().zip(live) {
        let mut loaded = None;
        read_segment(bytes.as_slice(), |header, sample| {
            let mut replay = RecordedReads::new(header.clone(), at);
            replay.include(sample)?;
            loaded = Some(replay);
            Ok(())
        })
        .unwrap();
        let mut replay = loaded.unwrap();
        if matches!(verb, Verb::Ls(Kind::Queues)) {
            replay.select_growth(Some(0));
        } else {
            replay.select(Some(0), verb);
        }
        let mut scope = replay.scope(DEFAULT_MAX_CALLS).unwrap();
        assert_eq!(scope.now_millis, observed);
        let result = run(&mut replay, &mut scope, verb, filter).await;
        assert_eq!(replay.finish(result).unwrap(), expected);
    }
    assert_eq!(Instant::now(), start, "replay must not wait for a second growth sample");
}
