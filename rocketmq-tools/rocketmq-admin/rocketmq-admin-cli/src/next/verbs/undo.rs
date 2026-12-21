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

//! Re-read a verified change on its own pins and authorize only its inverse.
//! The source receipt is evidence, never a reusable preflight token.

mod drain;
mod output;

use std::collections::BTreeMap;
use std::io::{self, IsTerminal};
use std::path::Path;
use std::sync::Arc;

use rocketmq_admin_core::core::config_state::ConditionalObject;
use rocketmq_admin_core::named_context::NamedContext;
use rocketmq_admin_core::read_client_adapter::{ClientRuntime, ReadAdminSession};
use rocketmq_runtime::RuntimeConfig;
use serde::Serialize;

use super::{change, set};
use crate::next::Address;
use crate::next::address::Object;
use crate::next::ops::{self, writer::Recorded};
use crate::next::plan::{
    Plan,
    restore::{Baseline, Decision, Inverse},
};
use crate::next::query::context_error;
use crate::next::reads::{Error, Scope};
use crate::next::render::Format;
use crate::rocketmq_cli::{with_change_client, with_preview_client};

#[derive(clap::Args)]
#[command(
    after_help = "Only verified field changes can be restored. The default is a read-only preview.
A conflict on any changed field stops the whole undo. Check the three values.
If added queues have unread messages, pause producers and preview --step 1.
Reduce the advertised write queue count, wait for consumers, then preview --step 3.
For offsets, stop the group and review which messages will replay or be skipped.
Offset writes require --apply and GROUP DIGEST at a terminal. No --expect.
For other changes, confirm the object name or use --apply --expect DIGEST in scripts.

  rocketmq-rs undo op/7e91
  rocketmq-rs undo op/7e91 --apply --expect <DIGEST>"
)]
pub(in crate::next) struct Undo {
    /// ID or unambiguous prefix from the local operation log.
    #[arg(value_name = "op/ID")]
    address: Address,
    /// Restore write queues (1) or verify drain and finish (3).
    #[arg(long, value_name="1|3",value_parser = step)]
    step: Option<u8>,
    #[command(flatten)]
    options: change::Options,
}

fn step(text: &str) -> Result<u8, &'static str> {
    match text {
        "1" => Ok(1),
        "3" => Ok(3),
        _ => Err("Use 1 or 3. Step 2 waits for consumers and needs no write."),
    }
}

#[derive(Serialize)]
struct Window {
    start: u32,
    end: u32,
    unread: Option<u64>,
}

struct Review<'a> {
    baseline: &'a Baseline,
    inverse: Inverse,
    step: Option<u8>,
    queues: BTreeMap<String, Window>,
    probe_cost: usize,
}

impl Review<'_> {
    fn decision(&self, decision: Decision) -> bool {
        self.inverse
            .comparisons
            .values()
            .any(|row| row.values().any(|v| v.decision == decision))
    }

    fn unknown(&self) -> bool {
        self.decision(Decision::Unknown) || self.queues.values().any(|q| q.unread.is_none())
    }

    fn require_clear(&self) -> Result<(), Error> {
        if let Some(reason) = self.blocker() {
            return Err(if self.unknown() {
                Error::Unavailable(reason)
            } else if self.decision(Decision::Conflict) {
                Error::UndoConflict(self.refusal(reason))
            } else {
                Error::Usage(reason)
            });
        }
        Ok(())
    }

    fn blocker(&self) -> Option<&'static str> {
        let inverse = &self.inverse;
        if self.unknown() {
            return Some("Cannot verify the original fields or queue progress on every affected Broker.");
        }
        if self.decision(Decision::Conflict) {
            return Some("A changed field has a third value. Resolve the conflict before undo.");
        }
        if self.queues.is_empty() {
            return self
                .step
                .map(|_| "A step applies only when restoring an increased read queue count.");
        }
        if !inverse.stop_writes {
            return Some(
                "Restoring these fields would leave writes above the read limit. Review a new set plan for safe queue counts.",
            );
        }
        match self.step {
            Some(1) if inverse.plan.review.brokers.is_empty() => {
                Some("No write queues need to be reduced. Review step 3.")
            }
            Some(1) => None,
            Some(3) if !inverse.writes_stopped => Some("First reduce the write queue count with --step 1."),
            _ if self.queues.values().any(|q| q.unread.is_some_and(|n| n > 0)) => {
                Some("Unread messages remain. Stop writes and wait for all groups to drain.")
            }
            None if inverse.need_step_three => Some("Write queues already restored. Review --step 3 to finish."),
            _ => None,
        }
    }

    async fn check_drain(&self, reader: &mut ReadAdminSession, scope: &mut Scope, name: &str) -> bool {
        if self.step == Some(1) {
            return true;
        }
        let Some(range) = self.inverse.ranges.get(name) else {
            return true;
        };
        let ConditionalObject::Topic(topic) = &self.baseline.request.object else {
            return false;
        };
        let one = BTreeMap::from([(name.to_owned(), range.clone())]);
        Box::pin(drain::inspect(reader, scope, topic, &one))
            .await
            .is_ok_and(|rows| rows.get(name) == Some(&Some(0)))
    }
}

impl Undo {
    pub(in crate::next) fn output(&self) -> Format {
        self.options.output
    }

    pub(in crate::next) fn run(&self, runtime: RuntimeConfig) -> Result<i32, Error> {
        let options = &self.options;
        options.validate()?;
        let Object::Operation(input) = self.address.object() else {
            return Err(Error::Usage("Use undo op/ID."));
        };
        if self.address.environment().is_some() || self.address.has_facet() {
            return Err(Error::Usage("Use a local op/ID without an environment or facet."));
        }
        let file = ops::context_path(options.context_file.as_deref())?;
        let (id, saved, receipts, queues) = ops::for_undo(runtime.clone(), file.clone(), input.clone())?;
        if let Some(action) = saved.offset_action() {
            if self.step.is_some() {
                return Err(Error::Usage("Offset undo does not take --step."));
            }
            let target = format!("{}:group/{}", saved.review.environment, action.group)
                .parse::<Address>()
                .map_err(|_| Error::InventoryChanged)?;
            let context = options.context(&target)?;
            if !saved.matches(&context) {
                return Err(Error::InventoryChanged);
            }
            return super::offset::Options {
                apply: options.apply,
                expect: options.expect.is_some(),
                limit: options.max_calls,
                annotation: &options.annotation,
                file: Some(&file),
                format: self.output(),
            }
            .restore(runtime, context, action, id, queues);
        }
        let baseline = Baseline::new(id, saved, receipts)?;
        let context = options.context(baseline.address())?;
        let budget = baseline.budget(&context, options.max_calls, options.apply)?;
        let mut scope = change::pinned_scope(&context, budget);
        let preview = with_preview_client(runtime.clone(), |client| async {
            let (mut reader, _) = Box::pin(context.open(client)).await.map_err(context_error)?;
            let result = self.review(&baseline, &context, &mut reader, &mut scope).await;
            Box::pin(reader.shutdown()).await;
            result
        })
        .map_err(|_| Error::Unavailable("The read runtime did not complete cleanly."))??;
        if !options.apply {
            let funded = baseline.budget(&context, options.max_calls, true).is_ok_and(|budget| {
                let probes = if self.step == Some(1) {
                    2
                } else {
                    2 + preview.queues.len()
                };
                budget >= preview.probe_cost.saturating_mul(probes)
            });
            return Ok(preview.render(options, funded));
        }
        let plan = &preview.inverse.plan;
        preview.require_clear()?;
        let expected = options.expect.as_deref().unwrap_or_else(|| plan.digest().short());
        plan.digest().check_prefix(expected)?;
        if plan.review.brokers.is_empty() {
            return Ok(preview.render(options, true));
        }
        let name = match baseline.address().object() {
            Object::Topic(n) | Object::Group(n) | Object::Broker { name: n, .. } => n,
            _ => return Err(Error::Usage("Unexpected undo target.")),
        };
        if io::stdin().is_terminal() && !set::confirm(&preview, name) {
            return set::output::cancelled(self.output(), plan);
        }
        let (result, clean) = with_change_client(runtime, |client| {
            self.execute(client, &context, &file, &preview, expected, &mut scope)
        })
        .map_err(|_| Error::Unavailable("The change runtime could not start."))?;
        Ok(set::output::render(
            self.output(),
            plan,
            result?,
            clean,
            options.context_file.is_some(),
            preview.recovery_hint(options),
        ))
    }

    async fn review<'a>(
        &self,
        baseline: &'a Baseline,
        context: &NamedContext,
        reader: &mut ReadAdminSession,
        scope: &mut Scope,
    ) -> Result<Review<'a>, Error> {
        let observed = Plan::refresh(reader, context, &baseline.request, self.options.max_calls).await?;
        let inverse = observed.inverse(baseline, self.step)?;
        let mut queues = BTreeMap::new();
        let budget = scope.remaining;
        if let ConditionalObject::Topic(topic) = &baseline.request.object {
            let rows = Box::pin(drain::inspect(reader, scope, topic, &inverse.ranges)).await?;
            for (name, range) in &inverse.ranges {
                queues.insert(
                    name.clone(),
                    Window {
                        start: range.start,
                        end: range.end,
                        unread: rows.get(name).copied().flatten(),
                    },
                );
            }
        }
        let mut review = Review {
            baseline,
            inverse,
            step: self.step,
            queues,
            probe_cost: budget - scope.remaining,
        };
        if let Some(reason) = review.blocker() {
            review.inverse.block(reason, &review.queues)?;
        }
        Ok(review)
    }

    async fn execute(
        &self,
        client: Arc<ClientRuntime>,
        context: &NamedContext,
        file: &Path,
        approved: &Review<'_>,
        expected: &str,
        scope: &mut Scope,
    ) -> Result<Recorded<set::apply::Execution>, Error> {
        let (mut reader, credentials) = Box::pin(context.open(client.clone())).await.map_err(context_error)?;
        let result = async {
            let fresh = self.review(approved.baseline, context, &mut reader, scope).await?;
            fresh.require_clear()?;
            let plan = &fresh.inverse.plan;
            plan.verify(approved.inverse.plan.digest(), expected)?;
            if self.step != Some(1) {
                scope.ensure(fresh.probe_cost.saturating_mul(fresh.queues.len()))?;
            }
            let write = set::apply::Write {
                client,
                context,
                request: &fresh.baseline.request,
                credentials,
                file,
                annotation: &self.options.annotation,
            };
            write
                .execute(&mut reader, plan, async |session, name| {
                    fresh.check_drain(session, scope, name).await
                })
                .await
        }
        .await;
        Box::pin(reader.shutdown()).await;
        result
    }
}
