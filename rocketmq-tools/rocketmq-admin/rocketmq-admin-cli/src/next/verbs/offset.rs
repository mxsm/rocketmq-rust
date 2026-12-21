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

//! Consumer offset resets require a fresh read-only review. Only a private
//! lab session can substitute synthetic evidence for terminal confirmation.
//! Both paths send only the sealed, freshly rebuilt plan.
mod apply;
mod output;
mod prompt;
mod rehearsal;
mod review;

use std::collections::BTreeMap;
use std::io::{self, IsTerminal};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use chrono::Utc;
use rocketmq_admin_core::core::supervised_mutation::OffsetResetTargetReport;
use rocketmq_admin_core::diagnostics::{OffsetPlan, PlanOutput};
use rocketmq_admin_core::named_context::NamedContext;
use rocketmq_admin_core::private_file;
use rocketmq_admin_core::read_client_adapter::{ClientRuntime, ReadAdminSession};
use rocketmq_runtime::RuntimeConfig;

use super::change;
use crate::next::ops::offsets::{self, State};
use crate::next::ops::{
    self,
    writer::{Annotation, Recorded},
};
use crate::next::plan::{OffsetAction, RecordedPlan};
use crate::next::query::context_error;
use crate::next::reads::Error;
use crate::next::render::Format;
use crate::rocketmq_cli::{with_change_client, with_preview_client};

pub(super) struct Options<'a> {
    pub(super) apply: bool,
    pub(super) expect: bool,
    pub(super) limit: usize,
    pub(super) annotation: &'a Annotation,
    pub(super) file: Option<&'a Path>,
    pub(super) format: Format,
}

struct ReviewFile {
    path: PathBuf,
    bytes: String,
}

impl ReviewFile {
    fn open(path: &Path) -> Result<Self, Error> {
        let invalid = |_| Error::Unavailable("Cannot read a private offset review.");
        let path = std::path::absolute(path).map_err(invalid)?;
        let bytes = private_file::read(&path, OffsetPlan::MAX_REVIEW_BYTES).map_err(invalid)?;
        Ok(Self { path, bytes })
    }
}

enum Intent {
    Rewind {
        plan: OffsetPlan,
        review: Option<ReviewFile>,
    },
    Restore {
        source: String,
        identity: String,
        verified: Vec<OffsetResetTargetReport>,
    },
}

#[derive(Clone, Copy)]
enum Target<'a> {
    Registered(&'a NamedContext),
    Lab(&'a super::lab::Session),
}

struct Command<'a> {
    options: Options<'a>,
    target: Target<'a>,
    group: String,
    topic: String,
    intent: Intent,
}

struct Master {
    queues: u32,
    fingerprint: String,
}

struct Check {
    record: RecordedPlan,
    masters: BTreeMap<String, Master>,
    issued: i64,
    expires: i64,
    calls: usize,
}

struct Preview {
    plan: Option<PlanOutput>,
    check: Result<Check, &'static str>,
}

enum Outcome {
    Preview(Box<Preview>),
    Cancelled(String),
    Unchanged(String, apply::Execution),
    Executed(String, Recorded<apply::Execution>),
}

fn rewind(context: &NamedContext, group: &str, topic: &str, instant: &str) -> Result<OffsetPlan, Error> {
    OffsetPlan::try_new(context.request().cluster(), group, topic, instant)
        .map_err(|_| Error::Usage("Use a business group, Topic and RFC 3339 timestamp with a known time zone and at most millisecond precision."))
}

pub(super) fn validate_rehearsal(context: &NamedContext, group: &str, topic: &str, instant: &str) -> Result<(), Error> {
    rehearsal::plan(context, group, topic, instant).map(drop)
}

pub(super) fn rehearse(
    runtime: RuntimeConfig,
    lab: &super::lab::Session,
    options: Options<'_>,
    group: &str,
    topic: &str,
    instant: &str,
) -> Result<serde_json::Value, Error> {
    let plan = rehearsal::plan(lab.context(), group, topic, instant)?;
    rehearsal::validate(lab, &options)?;
    let command = Command {
        options,
        target: Target::Lab(lab),
        group: group.into(),
        topic: topic.into(),
        intent: Intent::Rewind { plan, review: None },
    };
    let (outcome, clean) = with_change_client(runtime, |client| command.session(client, Some(lab.file().to_owned())))
        .map_err(|_| Error::Unavailable("Could not start the lab offset session."))?;
    rehearsal::result(outcome?, clean)
}

impl<'a> Options<'a> {
    pub(super) fn validate(&self) -> Result<(), Error> {
        if self.expect || self.apply && !(io::stdin().is_terminal() && io::stderr().is_terminal()) {
            return Err(Error::Usage(
                "Offsets require an interactive terminal and the exact GROUP DIGEST. Do not use --expect.",
            ));
        }
        if !self.apply && self.annotation.has_note() {
            return Err(Error::Usage("Use --note only with --apply."));
        }
        if self.limit < 4 {
            return Err(Error::Budget);
        }
        Ok(())
    }

    pub(super) fn reset(
        self,
        runtime: RuntimeConfig,
        context: NamedContext,
        group: &str,
        topic: &str,
        instant: &str,
        file: Option<&Path>,
    ) -> Result<i32, Error> {
        let plan = rewind(&context, group, topic, instant)?;
        let review = file.map(ReviewFile::open).transpose()?;
        Command {
            options: self,
            target: Target::Registered(&context),
            group: group.into(),
            topic: topic.into(),
            intent: Intent::Rewind { plan, review },
        }
        .run(runtime)
    }

    pub(super) fn restore(
        self,
        runtime: RuntimeConfig,
        context: NamedContext,
        action: &OffsetAction,
        source: String,
        receipts: Vec<OffsetResetTargetReport>,
    ) -> Result<i32, Error> {
        self.validate()?;
        // A lost response cannot establish which operator moved the offset,
        // even if a later observation happens to match the target.
        let verified: Vec<_> = receipts
            .into_iter()
            .filter(|r| offsets::state(r) == Some(State::Verified))
            .collect();
        if verified.is_empty() {
            return Err(Error::Usage(
                "This operation has no verified offset changes to restore.",
            ));
        }
        Command {
            options: self,
            target: Target::Registered(&context),
            group: action.group.clone(),
            topic: action.topic.clone(),
            intent: Intent::Restore {
                source,
                identity: action.identity.clone(),
                verified,
            },
        }
        .run(runtime)
    }
}

impl Command<'_> {
    fn context(&self) -> &NamedContext {
        match self.target {
            Target::Registered(context) => context,
            Target::Lab(lab) => lab.context(),
        }
    }

    fn source(&self) -> Option<&str> {
        match &self.intent {
            Intent::Rewind { .. } => None,
            Intent::Restore { source, .. } => Some(source),
        }
    }

    fn run(&self, runtime: RuntimeConfig) -> Result<i32, Error> {
        let failed = |_| Error::Unavailable("The offset session did not complete cleanly.");
        let (outcome, clean) = if self.options.apply {
            let file = ops::write_path(self.context(), self.options.file)?;
            with_change_client(runtime, |client| self.session(client, Some(file))).map_err(failed)?
        } else {
            (
                with_preview_client(runtime, |client| self.session(client, None)).map_err(failed)?,
                true,
            )
        };
        self.render(outcome?, clean)
    }

    async fn session(&self, client: Arc<ClientRuntime>, file: Option<PathBuf>) -> Result<Outcome, Error> {
        let (mut reader, credentials) = Box::pin(self.context().open(client.clone()))
            .await
            .map_err(context_error)?;
        let result = async {
            let fixture = match self.target {
                Target::Registered(_) => None,
                Target::Lab(lab) => {
                    let seed = rehearsal::seed(lab, &mut reader, &self.group, &self.topic, self.options.limit);
                    Some(Box::pin(seed).await?)
                }
            };
            let limit = fixture.as_ref().map_or(self.options.limit, |seed| seed.remaining());
            let preview = self.observe(&mut reader, limit).await?;
            if let (Some(file), Ok(check)) = (file, &preview.check) {
                if check.action()?.rows.iter().all(|row| !row.changed) {
                    return Ok(Outcome::Unchanged(
                        check.short().to_owned(),
                        apply::Execution::pending(&check.action()?.rows),
                    ));
                }
                let builder = change::builder(client.clone(), self.context(), credentials);
                return Box::pin(self.apply(client, builder, &mut reader, &file, preview, fixture)).await;
            }
            Ok(Outcome::Preview(Box::new(preview)))
        }
        .await;
        Box::pin(reader.shutdown()).await;
        result
    }
}

impl Check {
    fn action(&self) -> Result<&OffsetAction, Error> {
        self.record.offset_action().ok_or(Error::InventoryChanged)
    }

    fn short(&self) -> &str {
        // RecordedPlan validates the full lower-case hex digest.
        &self.record.digest()[..6]
    }

    fn expired(&self) -> bool {
        let now = Utc::now().timestamp_millis();
        now < self.issued || now >= self.expires
    }
}
