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

//! Shared write-ahead boundary for mutation commands. The only
//! executable code supplied by the caller runs after durable publication.

use std::future::Future;

use rocketmq_runtime::blocking::BlockingExecutor;
use uuid::Uuid;

use super::*;
use crate::next::plan::Plan;

#[derive(clap::Args, Default)]
pub(in crate::next) struct Annotation {
    /// Short, non-sensitive change note or ticket reference.
    #[arg(long, value_name = "TEXT", value_parser = note)]
    note: Option<String>,
}

fn note(text: &str) -> Result<String, &'static str> {
    let text = text.trim();
    if safe_note(text) {
        Ok(text.to_owned())
    } else {
        Err("Use a brief non-sensitive note without credentials, payloads or assignments.")
    }
}

// Notes are intentionally plain labels. Avoid arbitrary blobs, control
// characters, key/value syntax and credential-shaped text. The CLI never
// copies an argument, error, payload or environment variable into a note.
pub(super) fn safe_note(text: &str) -> bool {
    if text.is_empty()
        || text.trim() != text
        || text.chars().count() > 160
        || !text.chars().all(|c| c.is_alphanumeric() || " -_.,#()".contains(c))
        || text.split(' ').any(|word| word.chars().count() > 32)
    {
        return false;
    }
    let normalized: String = text
        .chars()
        .filter(|c| c.is_alphanumeric())
        .flat_map(char::to_lowercase)
        .collect();
    !normalized.is_empty()
        && ![
            "password",
            "passwd",
            "passphrase",
            "pwd",
            "tls",
            "ssl",
            "secret",
            "token",
            "credential",
            "accesskey",
            "privatekey",
            "apikey",
            "authorization",
            "bearer",
            "certificate",
            "keystore",
            "truststore",
            "acl",
            "payload",
            "body",
            "密码",
            "口令",
            "密钥",
            "秘钥",
            "令牌",
            "凭据",
            "正文",
            "消息体",
        ]
        .iter()
        .any(|word| normalized.contains(word))
}

pub(super) fn begin(storage: &Storage, intent: &mut Intent, mut random: impl FnMut() -> u32) -> Result<String, Error> {
    for _ in 0..16 {
        intent.id = format!("{:08x}", random());
        let bytes = serde_json::to_vec(intent).map_err(|_| Error::Corrupt)?;
        match storage.publish(&intent.id, Kind::Plan, &bytes) {
            Ok(()) => return Ok(checksum(&bytes)),
            Err(Error::Conflict) => continue,
            Err(other) => return Err(other),
        }
    }
    Err(Error::Conflict)
}

/// Preserve the operation ID and observed outcomes even if receipt
/// publication fails after a successful write.
#[derive(Debug, Eq, PartialEq)]
pub(in crate::next) struct Recorded<T> {
    pub(in crate::next) id: String,
    pub(in crate::next) prefix: String,
    pub(in crate::next) output: T,
    pub(in crate::next) saved: bool,
}

enum Evidence {
    Brokers(Results),
    Queues(Vec<OffsetResetTargetReport>),
    LogLevel(Outcome, Option<u64>),
}

impl Annotation {
    pub(in crate::next) fn has_note(&self) -> bool {
        self.note.is_some()
    }

    /// The caller returns one result for every selected Broker, including
    /// errors and skipped Brokers. No untrusted diagnostic is serializable.
    /// Cancellation after publication leaves a recoverable intent on disk.
    pub(in crate::next) async fn record<F, T>(
        &self,
        lane: &BlockingExecutor,
        contexts_file: &Path,
        plan: &Plan,
        effect: impl FnOnce(String) -> F,
    ) -> Result<Recorded<T>, Error>
    where
        F: Future<Output = (Results, T)>,
    {
        let saved = RecordedPlan::capture(plan).ok_or(Error::Corrupt)?;
        self.publish(lane, contexts_file, saved, |id| async move {
            let (brokers, output) = effect(id).await;
            (Evidence::Brokers(brokers), output)
        })
        .await
    }

    /// Require one ordered receipt per reviewed queue. No broker-level
    /// summary can authorize the restoration of an individual offset.
    pub(in crate::next) async fn record_offsets<F, T>(
        &self,
        lane: &BlockingExecutor,
        contexts_file: &Path,
        plan: RecordedPlan,
        effect: impl FnOnce(String) -> F,
    ) -> Result<Recorded<T>, Error>
    where
        F: Future<Output = (Vec<OffsetResetTargetReport>, T)>,
    {
        if plan.offset_action().is_none() || !plan.valid() {
            return Err(Error::Corrupt);
        }
        self.publish(lane, contexts_file, plan, |id| async move {
            let (queues, output) = effect(id).await;
            (Evidence::Queues(queues), output)
        })
        .await
    }

    /// Preserve only the outcome and the exact expiry read back from the
    /// Broker. The caller's operation holder and response stay in memory.
    pub(in crate::next) async fn record_log_level<F, T>(
        &self,
        lane: &BlockingExecutor,
        contexts_file: &Path,
        plan: RecordedPlan,
        effect: impl FnOnce(String) -> F,
    ) -> Result<Recorded<T>, Error>
    where
        F: Future<Output = (Outcome, Option<u64>, T)>,
    {
        if plan.log_level_action().is_none() || !plan.valid() {
            return Err(Error::Corrupt);
        }
        self.publish(lane, contexts_file, plan, |id| async move {
            let (outcome, expiry, output) = effect(id).await;
            (Evidence::LogLevel(outcome, expiry), output)
        })
        .await
    }

    async fn publish<F, T>(
        &self,
        lane: &BlockingExecutor,
        contexts_file: &Path,
        plan: RecordedPlan,
        effect: impl FnOnce(String) -> F,
    ) -> Result<Recorded<T>, Error>
    where
        F: Future<Output = (Evidence, T)>,
    {
        let mut intent = Intent {
            version: 1,
            id: String::new(),
            started: Utc::now(),
            note: self.note.clone(),
            plan,
        };
        let file = contexts_file.to_path_buf();
        let (storage, intent, intent_sha256) = lane
            .spawn_io("admin-op-intent", move || {
                let storage = Storage::open(&file, Access::Record)?;
                let hash = begin(&storage, &mut intent, || Uuid::new_v4().as_fields().0)?;
                Ok::<_, Error>((storage, intent, hash))
            })
            .await
            .map_err(|_| Error::Storage)??;
        let id = intent.id;
        let (evidence, output) = effect(id.clone()).await;
        let finished = Utc::now();
        let (brokers, queues, log_level) = match evidence {
            Evidence::Brokers(brokers) => (brokers, Vec::new(), None),
            Evidence::Queues(queues) => {
                let brokers = offsets::summarize(&intent.plan, &queues).ok_or(Error::Incomplete)?;
                (brokers, queues, None)
            }
            Evidence::LogLevel(outcome, expiry) => {
                let action = intent.plan.log_level_action().ok_or(Error::Incomplete)?;
                let proof = LogLevelReceipt::new(&intent_sha256, finished, outcome, expiry).ok_or(Error::Incomplete)?;
                let result = BrokerResult { outcome, version: None };
                (
                    Results::from([(action.broker.clone(), result)]),
                    Vec::new(),
                    Some(proof),
                )
            }
        };
        if !brokers.keys().eq(intent.plan.review.brokers.keys()) {
            return Err(Error::Incomplete);
        }
        let receipt = Receipt {
            version: 1,
            id: id.clone(),
            intent_sha256,
            finished,
            brokers,
            queues,
            log_level,
        };
        let publication = lane
            .spawn_io("admin-op-result", move || {
                let bytes = serde_json::to_vec(&receipt).map_err(|_| Error::Corrupt)?;
                storage.publish(&receipt.id, Kind::Result, &bytes)?;
                // Other writers can publish while this command is in flight.
                // Abbreviate only the display label, after publishing.
                let short = storage.ids().ok().and_then(|ids| {
                    let index = ids.binary_search(&receipt.id).ok()?;
                    Some(prefix(&ids, index).to_owned())
                });
                Ok::<_, Error>(short)
            })
            .await;
        let saved = matches!(publication, Ok(Ok(_)));
        let prefix = publication
            .ok()
            .and_then(Result::ok)
            .flatten()
            .unwrap_or_else(|| id.clone());
        Ok(Recorded {
            id,
            prefix,
            output,
            saved,
        })
    }
}
