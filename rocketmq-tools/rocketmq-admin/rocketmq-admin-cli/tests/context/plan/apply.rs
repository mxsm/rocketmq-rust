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

//! Interactive reset against the same two signed peers as the read-only command.
//! Make changes at the confirmation boundary or during an individual RPC.

use std::cell::Cell;
use std::fs::File;
use std::io::{Read, Write};
use std::path::PathBuf;

use rocketmq_model::common::message::message_queue::MessageQueue;
use rocketmq_protocol::protocol::admin::consume_stats::ConsumeStats;
use rocketmq_protocol::protocol::admin::offset_wrapper::OffsetWrapper;
use rustix::fs::{OFlags, fcntl_setfl};
use rustix::process::{Pid, Signal, kill_process};
use tokio::process::Command;

use super::*;

#[path = "../../support/confirmation.rs"]
mod confirmation;

const SET: &[&str] = &[
    "set",
    "group/invoice-worker",
    "offset=2026-12-12T10:00:00+08:00",
    "--topic",
    "InvoiceIssued",
    "--context",
    "east-test",
];

#[derive(Clone, Copy, PartialEq, Debug)]
enum Fault {
    None,
    Unchanged,
    Pending,
    Legacy(Case),
    Drift,
    Replaced,
    Inconsistent,
    RouteChanged,
    FailedPreflight,
    Conflict,
    LostReply,
    ReadOnce,
    ReadAlways,
    Online,
    DivergentPending,
    Joined,
    Interrupt,
}

struct Cluster {
    fixture: Fixture,
    listeners: [TcpListener; 3],
    fault: Fault,
    undo: Option<String>,
    approved: Cell<bool>,
    pid: Cell<Option<Pid>>,
    sent: [Cell<bool>; 2],
    verification: [Cell<u32>; 2],
    rebuilt: [Cell<bool>; 2],
}

impl Drop for Cluster {
    fn drop(&mut self) {
        let _ = fs::remove_file(self.fixture.home.join(FILE));
        let _ = fs::remove_dir_all(self.log());
    }
}

impl Cluster {
    async fn new(fault: Fault) -> Self {
        let bind = || TcpListener::bind("127.0.0.1:0");
        let listeners = [bind().await.unwrap(), bind().await.unwrap(), bind().await.unwrap()];
        let [ns, a, b] = listeners.each_ref().map(|l| l.local_addr().unwrap().to_string());
        let config = settings(&ns, &a, &b).replace("Orders", "InvoiceIssued") + REFERENCES;
        Self {
            fixture: Fixture::new(&config),
            listeners,
            fault,
            undo: None,
            approved: Cell::new(false),
            pid: Cell::new(None),
            sent: Default::default(),
            verification: Default::default(),
            rebuilt: Default::default(),
        }
    }

    fn log(&self) -> PathBuf {
        self.fixture.file.parent().unwrap().join("ops")
    }

    fn command(&self, legacy: bool) -> Command {
        let mut cmd = if legacy {
            let mut cmd = Command::from(self.fixture.command(ARGS));
            cmd.arg(TIME);
            cmd
        } else {
            let mut cmd = Command::new(env!("CARGO_BIN_EXE_rocketmq-rs"));
            if let Some(id) = &self.undo {
                cmd.arg("undo").arg(format!("op/{id}"));
            } else {
                cmd.args(SET);
            }
            cmd.env("HOME", &self.fixture.home)
                .env("USERPROFILE", &self.fixture.home)
                .env_remove("ROCKETMQ_ADMIN_CEILING")
                .env_remove("ROCKETMQ_ACL_ACCESS_KEY")
                .env_remove("ROCKETMQ_ACL_SECRET_KEY")
                .env_remove("ROCKETMQ_ACL_SECURITY_TOKEN")
                .env_remove("rocketmq.serialize.type")
                .env_remove("ROCKETMQ_SERIALIZE_TYPE");
            cmd
        };
        cmd.arg("--output=json")
            .current_dir(&self.fixture.home)
            .env("DOCTOR_TEST_ACCESS", "access-secret-marker")
            .env("DOCTOR_TEST_SECRET", "acl-secret-marker")
            .env("DOCTOR_TEST_TOKEN", "token-secret-marker")
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        cmd
    }

    fn respond(&self, req: &RemotingCommand, i: usize) -> Option<RemotingCommand> {
        let a = i == 0;
        let restoring = self.undo.is_some();
        if restoring && req.code() == 203 {
            assert_eq!(req.ext_field("consumerGroup"), Some("invoice-worker"));
            self.rebuilt[i].set(true);
            if !a && (self.fault == Fault::Online || (self.fault == Fault::Joined && self.approved.get())) {
                let body = json!({"connectionSet":[{"clientId":"worker@east","clientAddr":"loopback","language":"RUST",
                    "version":rocketmq_model::version::CURRENT_VERSION.ordinal() as i32}], "subscriptionTable":{}});
                return Some(reply(0).set_body(serde_json::to_vec(&body).unwrap()));
            }
            return Some(reply(206));
        }
        let before = match (a, restoring) {
            (true, false) => 11800,
            (true, true) => 11200,
            (false, _) => 3240,
        };
        let target = match (i, self.fault) {
            (0, _) if restoring => 11800,
            (0, Fault::Unchanged) => before,
            (0, _) => 11200,
            // Also give B a real change when testing that dispatch stops after A.
            (_, Fault::Conflict | Fault::LostReply | Fault::ReadAlways | Fault::Interrupt) => 3000,
            _ => before,
        };
        let current = if self.sent[i].get() {
            target
        } else if a && self.approved.get() && self.fault == Fault::Drift {
            11820
        } else {
            before
        };
        assert_eq!(req.ext_field("topic"), Some("InvoiceIssued"));
        let result = match req.code() {
            14 => {
                if req.ext_field("offsetPlanProbe").is_none() {
                    assert!(restoring && !self.sent[i].get());
                    assert_eq!(req.ext_field("setZeroIfNotFound"), Some("false"));
                    let mut reply = reply(0);
                    let effective = if a && self.fault == Fault::DivergentPending {
                        current - 1
                    } else {
                        current
                    };
                    reply.add_ext_field("offset", effective.to_string());
                    return Some(reply);
                }
                assert!(a || !self.sent[0].get(), "B must not receive a verification read");
                if self.sent[i].get() {
                    let reads = &self.verification[i];
                    reads.set(reads.get() + 1);
                    if self.fault == Fault::ReadAlways || (self.fault == Fault::ReadOnce && reads.get() == 1) {
                        return Some(reply(1));
                    }
                }
                let pending = restoring || self.sent[i].get() || self.fault == Fault::Pending;
                let (case, n) = if let Fault::Legacy(case) = self.fault {
                    (case, 1)
                } else if pending {
                    (Case::Pending, 1)
                } else if self.approved.get() && self.fault == Fault::Replaced {
                    (Case::Replacement, 3)
                } else {
                    (Case::Preview, 1)
                };
                let mut res = broker(case, req, n, a);
                res.add_ext_field("offset", current.to_string());
                res
            }
            29 => {
                assert!(!restoring, "undo needs exact positions, never a time search");
                let mut res = broker(Case::Preview, req, 2, a);
                res.add_ext_field("offset", target.to_string());
                res
            }
            208 => {
                assert!(!restoring, "undo needs an authoritative queue proof");
                assert_eq!(req.ext_field("consumerGroup"), Some("invoice-worker"));
                self.rebuilt[i].set(true);
                if !a && self.fault == Fault::FailedPreflight {
                    return Some(reply(1));
                }
                let mut row = OffsetWrapper::new();
                row.set_broker_offset(if a { 12098 } else { 3838 });
                row.set_consumer_offset(if a && self.fault == Fault::Inconsistent {
                    11820
                } else {
                    current
                });
                row.set_pull_offset(current);
                let name = if a { "broker-a" } else { "broker-b" };
                let mut stats = ConsumeStats::new();
                stats
                    .offset_table
                    .insert(MessageQueue::from_parts("InvoiceIssued", name, 0), row);
                reply(0).set_body(stats.encode_java_compatible().unwrap())
            }
            338 => {
                assert!(self.approved.get());
                assert_eq!(self.rebuilt.each_ref().map(Cell::get), [true, true]);
                assert!(a, "no test permits a write to B");
                assert!(!self.sent[i].replace(true), "resending this write is unsafe");
                assert_eq!(req.ext_field("consumerGroup"), Some("invoice-worker"));
                assert_eq!(req.ext_field("queueId"), Some("0"));
                let (expected, new) = if restoring {
                    ("11200", "11800")
                } else {
                    ("11800", "11200")
                };
                assert_eq!(req.ext_field("expectedOffset"), Some(expected));
                assert_eq!(req.ext_field("newOffset"), Some(new));
                assert!(
                    fs::read_dir(self.log()).unwrap().any(|f| {
                        let name = f.unwrap().file_name();
                        name.to_str()
                            .unwrap()
                            .strip_suffix(".plan.json")
                            .is_some_and(|id| !self.log().join(format!("{id}.result.json")).exists())
                    }),
                    "the intent must be durable before the first CAS"
                );
                let mut res = match self.fault {
                    Fault::LostReply => return None,
                    Fault::Conflict => reply(29),
                    Fault::Interrupt => {
                        kill_process(self.pid.get().unwrap(), Signal::INT).unwrap();
                        reply(0)
                    }
                    _ => reply(0),
                };
                res.add_ext_field("offset", if self.fault == Fault::Conflict { "11820" } else { new });
                res
            }
            other => panic!("unexpected Broker request {other}"),
        };
        Some(result)
    }

    async fn drive<T>(&self, task: impl Future<Output = T>) -> T {
        let [ns, a, b] = &self.listeners;
        let (mut names, mut first, mut second) = (vec![], vec![], vec![]);
        tokio::select! {
            result = tokio::time::timeout(Duration::from_secs(20), task) => result.unwrap(),
            _ = serve_frames(ns, &mut names, 32, |req, n| {
                let (case, count) = if self.approved.get() && self.fault == Fault::RouteChanged {
                    (Case::RouteChange, 4)
                } else {
                    (Case::Preview, n)
                };
                Some(discovery(case, req, count, a, b))
            }) => unreachable!(),
            _ = serve_frames(a, &mut first, 32, |req, _| self.respond(req, 0)) => unreachable!(),
            _ = serve_frames(b, &mut second, 32, |req, _| self.respond(req, 1)) => unreachable!(),
        }
    }

    async fn preview(&self, legacy: bool, save: bool) -> Value {
        let mut cmd = self.command(legacy);
        if save {
            cmd.args(["--save", FILE]);
        }
        let doc = machine(self.drive(cmd.output()).await.unwrap(), 0);
        assert!(!self.log().exists());
        assert!(!self.sent.iter().any(Cell::get));
        doc["data"].clone()
    }

    async fn apply(&self, answer: Answer, reviewed: bool, exit: i32) -> Value {
        self.approved.set(false);
        for ready in &self.rebuilt {
            ready.set(false);
        }
        let mut cmd = self.command(false);
        cmd.arg("--apply");
        if reviewed {
            cmd.args(["--review", FILE]);
        }
        let (mut input, stdin) = confirmation::terminal();
        let (reader, stderr) = confirmation::terminal();
        if answer == Answer::NoPrompt {
            input.write_all(b"\n").unwrap();
        }
        let child = cmd.stdin(stdin).stderr(stderr).spawn().unwrap();
        let pid = Pid::from_raw(child.id().unwrap() as i32).unwrap();
        self.pid.set(Some(pid));
        let output = self
            .drive(async {
                let mut wait = std::pin::pin!(child.wait_with_output());
                if answer != Answer::NoPrompt {
                    let phrase = tokio::select! {
                        output = &mut wait => panic!("expected a confirmation prompt, got {:?}", output.unwrap()),
                        phrase = prompt(reader.try_clone().unwrap()) => phrase,
                    };
                    match answer {
                        Answer::Interrupt => kill_process(pid, Signal::INT).unwrap(),
                        Answer::Confirm | Answer::ChangedReview => {
                            if answer == Answer::ChangedReview {
                                fs::write(self.fixture.home.join(FILE), "changed").unwrap();
                            }
                            self.approved.set(true);
                            writeln!(input, "{phrase}").unwrap();
                        }
                        Answer::WrongDigest => {
                            let mut wrong = phrase;
                            let last = wrong.pop().unwrap();
                            wrong.push(if last == '0' { '1' } else { '0' });
                            writeln!(input, "{wrong}").unwrap();
                        }
                        Answer::NoPrompt => unreachable!(),
                    }
                }
                wait.await.unwrap()
            })
            .await;
        machine(output, exit)["data"].clone()
    }
}

#[derive(PartialEq)]
enum Answer {
    NoPrompt,
    ChangedReview,
    WrongDigest,
    Interrupt,
    Confirm,
}

async fn prompt(mut reader: File) -> String {
    fcntl_setfl(&reader, OFlags::NONBLOCK).unwrap();
    // Read just the available PTY bytes while the same runtime serves both Brokers.
    let mut readiness = tokio::time::interval(Duration::from_millis(5));
    let challenge = regex::Regex::new("Type (invoice-worker [0-9a-f]{6}) to apply").unwrap();
    let mut bytes = Vec::new();
    loop {
        let mut chunk = [0; 1024];
        let len = match reader.read(&mut chunk) {
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                readiness.tick().await;
                continue;
            }
            result => result.unwrap(),
        };
        assert!(len > 0 && bytes.len() < 64 * 1024);
        bytes.extend_from_slice(&chunk[..len]);
        let text = String::from_utf8_lossy(&bytes);
        assert!(!text.contains("secret-marker") && !text.contains("127.0.0.1"));
        if let Some(capture) = challenge.captures(&text) {
            return capture[1].to_owned();
        }
    }
}

#[tokio::test]
async fn preview_matches_plan_offset_and_a_tampered_review_blocks_every_write() {
    let cluster = Cluster::new(Fault::None).await;
    let legacy = cluster.preview(true, false).await;
    let preview = cluster.preview(false, false).await;
    assert_eq!(preview["preview"], legacy);
    let saved = cluster.preview(true, true).await;
    assert!(saved["savedReview"].is_object());
    let path = cluster.fixture.home.join(FILE);
    let original = fs::read_to_string(&path).unwrap();
    cluster.apply(Answer::ChangedReview, true, 70).await;
    let changed = original.replace("11800", "11820");
    assert!(changed.contains("11820"));
    fs::write(path, changed).unwrap();
    cluster.apply(Answer::NoPrompt, true, 70).await;
    assert!(!cluster.sent.iter().any(Cell::get));
}

#[tokio::test]
async fn redirected_input_is_not_consumed_and_script_flags_do_not_bypass_confirmation() {
    let cluster = Cluster::new(Fault::None).await;
    for extra in [&[][..], &["--expect", "7c14e2"], &["--yes"]] {
        let (mut reader, mut writer) = std::io::pipe().unwrap();
        writer.write_all(b"invoice-worker 7c14e2\n").unwrap();
        let (_tty, stderr) = confirmation::terminal();
        let mut cmd = cluster.command(false);
        cmd.arg("--apply")
            .args(extra)
            .stdin(reader.try_clone().unwrap())
            .stderr(stderr);
        let output = tokio::time::timeout(Duration::from_secs(10), cmd.spawn().unwrap().wait_with_output())
            .await
            .unwrap()
            .unwrap();
        verify(output, 64);
        drop(writer);
        let mut remaining = String::new();
        reader.read_to_string(&mut remaining).unwrap();
        assert_eq!(remaining, "invoice-worker 7c14e2\n");
    }
    for extra in [&["--expect", "7c14e2"][..], &["--yes"]] {
        let mut cmd = cluster.command(false);
        cmd.arg("--apply").args(extra);
        let (status, _) = cluster.drive(confirmation::run_in_terminal(cmd, b"\n")).await;
        assert_eq!(status.code(), Some(64));
    }
    assert!(!cluster.log().exists());
}

#[tokio::test]
async fn a_single_legacy_broker_blocks_dispatch_and_suggests_help_only_for_unsupported_resets() {
    for (fault, blocker) in [
        (Fault::Legacy(Case::Old), "missing_proof"),
        (Fault::Legacy(Case::Unsupported), "unsupported_conditional"),
        (Fault::Pending, "pending_reset"),
    ] {
        let cluster = Cluster::new(fault).await;
        let data = cluster.apply(Answer::NoPrompt, false, 70).await;
        assert_eq!(data["preview"]["queues"][0]["blocker"], blocker);
        assert_eq!(data["applyAvailable"], false);
        assert_eq!(data["blocked"], true);
        if fault == Fault::Pending {
            assert!(data.get("legacyCommand").is_none());
        } else {
            assert_eq!(data["legacyCommand"], "resetOffsetByTime");
            assert!(data["preview"]["queues"][1]["blocker"].is_null());
        }
        assert!(!cluster.log().exists());
        assert!(!cluster.sent.iter().any(Cell::get));
    }
}

#[tokio::test]
async fn failed_evidence_and_drift_before_dispatch_stop_the_entire_batch() {
    for (fault, answer) in [
        (Fault::Pending, Answer::NoPrompt),
        (Fault::FailedPreflight, Answer::NoPrompt),
        (Fault::Inconsistent, Answer::NoPrompt),
        (Fault::Drift, Answer::Confirm),
        (Fault::Replaced, Answer::Confirm),
        (Fault::RouteChanged, Answer::Confirm),
    ] {
        let cluster = Cluster::new(fault).await;
        cluster.apply(answer, false, 70).await;
        if fault == Fault::FailedPreflight {
            assert!(cluster.rebuilt[1].get());
        }
        assert!(!cluster.sent.iter().any(Cell::get));
    }
}

#[tokio::test]
async fn empty_eof_wrong_phrase_and_ctrl_c_cancel_without_writes_or_review_loss() {
    let cluster = Cluster::new(Fault::None).await;
    cluster.preview(true, true).await;
    let path = cluster.fixture.home.join(FILE);
    let saved = fs::read(&path).unwrap();
    for input in [
        b"\n".as_slice(),
        b"\x04",
        b"invoice-worker\n",
        b"another-worker 7c14e2\n",
    ] {
        let mut cmd = cluster.command(false);
        cmd.args(["--apply", "--review", FILE]);
        let (status, stderr) = cluster.drive(confirmation::run_in_terminal(cmd, input)).await;
        assert_eq!(status.code(), Some(130), "{stderr}");
        assert!(stderr.contains("Type invoice-worker "));
        assert!(!stderr.contains("secret-marker"));
    }
    cluster.apply(Answer::WrongDigest, true, 130).await;
    cluster.apply(Answer::Interrupt, true, 130).await;
    assert_eq!(fs::read(path).unwrap(), saved);
    assert!(!cluster.sent.iter().any(Cell::get));
}

#[tokio::test]
async fn approved_queues_are_checked_once_and_unchanged_queues_are_skipped() {
    let cluster = Cluster::new(Fault::Unchanged).await;
    let result = cluster.apply(Answer::NoPrompt, false, 0).await;
    assert!(result["operationId"].is_null() && !cluster.log().exists());
    assert!(
        result["queues"]
            .as_array()
            .unwrap()
            .iter()
            .all(|r| r["status"] == "unchanged")
    );
    assert!(!cluster.sent.iter().any(Cell::get));
    for (fault, reads) in [(Fault::None, 1), (Fault::ReadOnce, 2)] {
        let cluster = Cluster::new(fault).await;
        cluster.preview(true, true).await;
        let result = cluster.apply(Answer::Confirm, true, 0).await;
        let rows = &result["queues"];
        assert_eq!(rows[0]["status"], "verified");
        assert_eq!(result["receiptSaved"], true);
        assert_eq!(rows[0]["applied"], true);
        assert_eq!(rows[0]["observedOffset"], "11200");
        assert_eq!(rows[1]["status"], "unchanged");
        assert_eq!(rows[1]["applied"], false);
        assert_eq!(cluster.verification.each_ref().map(Cell::get), [reads, 0]);
        let id = result["operationId"].as_str().unwrap();
        assert!(cluster.log().join(format!("{id}.result.json")).exists());
    }
}

#[tokio::test]
async fn conflict_lost_response_and_failed_readback_leave_the_rest_unsent() {
    for (fault, exit, status, applied) in [
        (Fault::Conflict, 70, "conflict", json!(false)),
        (Fault::LostReply, 75, "unknown", Value::Null),
        (Fault::ReadAlways, 70, "unverified", json!(true)),
    ] {
        let cluster = Cluster::new(fault).await;
        let data = cluster.apply(Answer::Confirm, false, exit).await;
        let rows = &data["queues"];
        assert_eq!(rows[0]["status"], status, "{fault:?} {data}");
        assert_eq!(rows[0].get("applied"), Some(&applied));
        assert_eq!(rows[1]["status"], "not_sent");
        assert_eq!(rows[1]["applied"], false);
        assert_eq!(cluster.sent.each_ref().map(Cell::get), [true, false]);
        if fault == Fault::LostReply {
            assert_eq!(cluster.verification[0].get(), 1);
            assert_eq!(rows[0]["observedOffset"], "11200");
        }
        if fault == Fault::ReadAlways {
            assert_eq!(cluster.verification[0].get(), 2);
        }
        if fault == Fault::Conflict {
            assert_eq!(rows[0]["observedOffset"], "11820");
            assert_eq!(cluster.verification[0].get(), 0);
        }
    }
}

#[tokio::test]
async fn interrupt_preserves_one_verified_queue_for_undo_once_clients_are_offline() {
    let mut cluster = Cluster::new(Fault::Interrupt).await;
    let result = cluster.apply(Answer::Confirm, false, 130).await;
    assert_eq!(result["queues"][0]["status"], "verified");
    assert_eq!(result["queues"][1]["status"], "not_sent");
    assert_eq!(cluster.sent.each_ref().map(Cell::get), [true, false]);
    cluster.undo = Some(result["operationId"].as_str().unwrap().to_owned());
    cluster.sent[0].set(false);
    // A pending marker must agree with the committed table position.
    cluster.fault = Fault::DivergentPending;
    cluster.apply(Answer::NoPrompt, false, 70).await;
    assert!(!cluster.sent.iter().any(Cell::get));
    // B was not changed. A live client on B still precludes a safe undo on A.
    for (fault, answer) in [(Fault::Online, Answer::NoPrompt), (Fault::Joined, Answer::Confirm)] {
        cluster.fault = fault;
        cluster.apply(answer, false, 70).await;
        assert!(cluster.rebuilt[1].get());
        assert!(!cluster.sent.iter().any(Cell::get));
    }
    cluster.fault = Fault::None;
    let preview = machine(cluster.drive(cluster.command(false).output()).await.unwrap(), 0);
    let effects = preview["data"]["consequences"].as_array().unwrap();
    assert_eq!(effects.len(), 1);
    assert_eq!(
        effects[0],
        json!({"broker":"broker-a", "queueId":0, "effect":"skip", "from":"11200", "to":"11800"})
    );
    let restored = cluster.apply(Answer::Confirm, false, 0).await;
    let rows = restored["queues"].as_array().unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["status"], "verified");
    assert_eq!(rows[0]["expectedOffset"], "11200");
    assert_eq!(rows[0]["observedOffset"], "11800");
    assert_eq!(cluster.sent.each_ref().map(Cell::get), [true, false]);
}
