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

//! Keep one session-bound plan from write preflight through dispatch.
//! Cancellation is sampled between writes, never by dropping a sent RPC.
use super::{prompt, *};
use crate::rocketmq_cli::interrupt;
use futures::FutureExt;
use rocketmq_admin_core::core::supervised_mutation::{
    OffsetResetPlan, OffsetResetPreviewRow, OffsetRestoreRequest, OffsetRestoreTarget,
};
use rocketmq_admin_core::mutation_client_adapter::{MutationAdminBuilder, MutationAdminSession};

const DRIFT: Error =
    Error::Unavailable("The pinned route or a queue changed during preflight. Review a fresh offset plan.");

pub(super) struct Execution {
    pub(super) rows: Vec<OffsetResetTargetReport>,
    pub(super) code: i32,
    pub(super) stopped: Option<&'static str>,
}

impl Execution {
    pub(super) fn pending(rows: &[OffsetResetPreviewRow]) -> Self {
        Self {
            rows: rows
                .iter()
                .map(|r| OffsetResetTargetReport {
                    broker_name: r.broker_name.clone(),
                    queue_id: r.queue_id,
                    expected_offset: r.current_offset,
                    planned_offset: r.planned_offset,
                    observed_offset: (!r.changed).then_some(r.current_offset),
                    changed: r.changed,
                    applied: Some(false),
                    failure: None,
                    retryable: false,
                })
                .collect(),
            code: 0,
            stopped: None,
        }
    }

    fn fail(mut self, code: i32, reason: &'static str) -> Self {
        self.code = code;
        self.stopped = Some(reason);
        self
    }

    fn finish(self) -> Self {
        for row in &self.rows {
            match offsets::state(row) {
                Some(State::Verified | State::Unchanged) => continue,
                Some(State::Conflict) => {
                    return self.fail(
                        70,
                        "The Broker refused a conditional offset write. Check committed positions.",
                    );
                }
                Some(State::Unverified) => {
                    return self.fail(
                        70,
                        "An acknowledged write could not be verified. Check the queue with read-only requests.",
                    );
                }
                Some(State::Unknown) => {
                    return self.fail(
                        75,
                        "Write response lost. Read current offsets before any new plan. Do not resend.",
                    );
                }
                Some(State::NotSent) => {
                    return self.fail(130, "Interrupted. Review completed queues before continuing.");
                }
                None => return self.fail(70, "An offset reply was inconsistent. Check current positions."),
            }
        }
        self
    }
}

impl Command<'_> {
    pub(super) async fn apply(
        &self,
        client: Arc<ClientRuntime>,
        builder: MutationAdminBuilder,
        reader: &mut ReadAdminSession,
        file: &Path,
        preview: Preview,
        fixture: Option<rehearsal::Seed<'_>>,
    ) -> Result<Outcome, Error> {
        let check = preview.check.as_ref().map_err(|s| Error::Unavailable(s))?;
        let action = check.action()?;
        // Both read sessions, discovery, one timestamp lookup (or table
        // proof) per queue, up to two stats reads per Broker, and one CAS
        // plus at most two verification reads per change.
        let stats = if action.source.is_none() {
            2 * check.masters.len()
        } else {
            0
        };
        let prepare = 2 + action.rows.len() + stats;
        let changed = action.rows.iter().filter(|row| row.changed).count();
        let remaining = fixture
            .as_ref()
            .map_or(self.options.limit, |seed| seed.remaining())
            .checked_sub(check.calls + prepare + 3 * changed)
            .filter(|n| *n >= check.calls)
            .ok_or(Error::Budget)?;
        let mut session = Box::pin(builder.build_and_start())
            .await
            .map_err(|_| Error::Unavailable("Cannot start the pinned offset write session."))?;
        let outcome = async {
            let plan = self.rebuild(&mut session, check).await?;
            let digest = check.short().to_owned();
            let cancel = interrupt().shared();
            match (self.target, fixture) {
                (Target::Registered(_), None) => {
                    let display = self.table(&preview)?;
                    let approved = tokio::select! {
                        biased;
                        _ = cancel.clone() => false,
                        result = prompt::confirm(&client,check,display) => result?,
                    };
                    if !approved {
                        return Ok(Outcome::Cancelled(digest));
                    }
                }
                (Target::Lab(lab), Some(seed)) => seed.verify(lab, file, action)?,
                _ => return Err(DRIFT),
            }
            if check.expired() {
                return Err(DRIFT);
            }
            let refreshed = tokio::select! {
                biased;
                _ = cancel.clone() => return Ok(Outcome::Cancelled(digest)),
                result = self.observe(reader,remaining) => result?,
            };
            let current = refreshed.check.map_err(Error::Unavailable)?;
            if current.record.digest() != check.record.digest()
                || current.action()? != action
                || !self.still_private(&client, file, check).await?
                || check.expired()
            {
                return Err(DRIFT);
            }
            let pending = Execution::pending(&action.rows);
            let issued = check.issued;
            let expires = check.expires;
            let lane = client.service_context().storage_io();
            let recorded = self
                .options
                .annotation
                .record_offsets(lane, file, current.record, |_| async {
                    let result = if !(issued..expires).contains(&Utc::now().timestamp_millis()) {
                        pending.fail(70, "The approved plan expired before dispatch.")
                    } else {
                        match session
                            .execute_offset_reset_until(&plan, || cancel.clone().now_or_never().is_some())
                            .await
                        {
                            Ok(report) => Execution {
                                rows: report.targets,
                                code: 0,
                                stopped: None,
                            }
                            .finish(),
                            Err(_) => pending.fail(70, "The session refused the offset plan before dispatch."),
                        }
                    };
                    (result.rows.clone(), result)
                })
                .await?;
            Ok(Outcome::Executed(digest, recorded))
        }
        .await;
        Box::pin(session.shutdown()).await;
        outcome
    }

    async fn still_private(&self, client: &ClientRuntime, file: &Path, check: &Check) -> Result<bool, Error> {
        let name = self.context().name().to_owned();
        let path = file.to_path_buf();
        let review = match &self.intent {
            Intent::Rewind { review: Some(r), .. } => Some((r.path.clone(), r.bytes.clone())),
            _ => None,
        };
        let saved = client
            .service_context()
            .storage_io()
            .spawn_io("admin-offset-recheck", move || {
                if let Some((path, bytes)) = review
                    && private_file::read(&path, OffsetPlan::MAX_REVIEW_BYTES).ok().as_ref() != Some(&bytes)
                {
                    return None;
                }
                NamedContext::load(&name, Some(&path)).ok()
            })
            .await
            .map_err(|_| DRIFT)?;
        Ok(saved.is_some_and(|c| check.record.matches(&c)))
    }

    async fn rebuild(&self, session: &mut MutationAdminSession, check: &Check) -> Result<OffsetResetPlan, Error> {
        let action = check.action()?;
        let pins = self.context().request();
        let counts = check
            .masters
            .iter()
            .map(|(name, master)| (name.clone(), master.queues))
            .collect();
        let mut plan = match &self.intent {
            Intent::Rewind { plan, .. } => session.preview_offset_reset_pinned(plan.request(), pins, &counts).await,
            Intent::Restore { .. } => {
                let request = OffsetRestoreRequest {
                    cluster: self.context().request().cluster().to_owned(),
                    topic: self.topic.clone(),
                    consumer_group: self.group.clone(),
                    targets: action
                        .rows
                        .iter()
                        .map(|row| OffsetRestoreTarget {
                            broker_name: row.broker_name.clone(),
                            queue_id: row.queue_id,
                            expected_offset: row.current_offset,
                            target_offset: row.planned_offset,
                        })
                        .collect(),
                };
                session.preview_offset_restore(&request, pins, &counts).await
            }
        }
        .map_err(|_| DRIFT)?;
        if !plan.failures().is_empty() || plan.rows() != action.rows {
            return Err(DRIFT);
        }
        for name in check.record.review.brokers.keys() {
            let address = self.context().request().master_address(name).ok_or(DRIFT)?;
            let master = check.masters.get(name).ok_or(DRIFT)?;
            if !plan.bind_master(name, address, master.queues, &master.fingerprint) {
                return Err(DRIFT);
            }
        }
        Ok(plan)
    }
}
