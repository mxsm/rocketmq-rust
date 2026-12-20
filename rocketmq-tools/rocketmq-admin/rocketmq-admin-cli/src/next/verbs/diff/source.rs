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

//! Select two independent read sources. Pin a shared file only once, and
//! bound memory while locating changes between its complete observations.

use std::sync::Arc;

use rocketmq_admin_core::read_client_adapter::ClientRuntime;
use rocketmq_runtime::ChildServiceContext;

use super::{Address, Comparison, Diff, Error, Fields, Identity, Observation, ResultSet, TargetOptions};
use crate::next::query::{open_session, resolve_scope};
use crate::next::recording::Verb;
use crate::next::recording::file::archive::Archive;
use crate::next::recording::replay::RecordedReads;
use crate::next::recording::time::At;
use crate::next::target::Target;

const STORAGE: Error = Error::Unavailable("Recording storage unavailable.");

pub(super) enum Source<'a> {
    Live,
    Named(&'a str),
    Recording(At),
}

impl<'a> Source<'a> {
    pub(super) fn parse(input: &'a str) -> Result<Self, Error> {
        if input == "live" {
            return Ok(Self::Live);
        }
        if let Some(name) = input.strip_prefix("context:").or_else(|| input.strip_suffix(':')) {
            if format!("{name}:")
                .parse::<Address>()
                .ok()
                .as_ref()
                .and_then(Address::environment)
                != Some(name)
            {
                return Err(Error::Usage("Use context:NAME or NAME: for a named comparison source."));
            }
            return Ok(Self::Named(name));
        }
        At::parse(input).map(Self::Recording)
    }

    pub(super) fn resolve(self, options: &TargetOptions, selector: Option<&Address>) -> Result<Input, Error> {
        let target = match self {
            Self::Recording(at) => return Ok(Input::Recording(at)),
            Self::Live => options.live(selector),
            Self::Named(name) => {
                if selector
                    .and_then(Address::environment)
                    .is_some_and(|prefix| prefix != name)
                {
                    return Err(Error::Usage("The destination and address prefix must agree."));
                }
                options.named_source(name)
            }
        }
        .map_err(Error::Target)?;
        Ok(Input::Live(Box::new(target)))
    }
}

pub(super) enum Input {
    Live(Box<Target>),
    Recording(At),
}

impl Input {
    pub(super) fn same_recording(&self, other: &Self) -> bool {
        let (Self::Recording(a), Self::Recording(b)) = (self, other) else {
            return false;
        };
        a.path == b.path
            || std::path::absolute(&a.path).is_ok_and(|p| std::path::absolute(&b.path).is_ok_and(|q| p == q))
    }
}

struct Reader<'a> {
    plan: &'a Diff,
    service: &'a ChildServiceContext,
    client: Option<&'a Arc<ClientRuntime>>,
    remaining: usize,
}

impl Reader<'_> {
    async fn live(&mut self, target: &Target) -> Result<Observation, Error> {
        if self.remaining == 0 {
            return Err(Error::Budget);
        }
        let client = self.client.ok_or(super::RUNTIME)?;
        let mut session = Box::pin(open_session(Arc::clone(client), target)).await?;
        let result = Box::pin(async {
            let (identity, mut scope) =
                resolve_scope(&mut session, target, &self.plan.target, self.remaining, false).await?;
            let fields = self.plan.observe(&mut session, &mut scope).await?;
            self.remaining = scope.remaining;
            Ok(Observation {
                identity,
                masters: scope.masters,
                single_round: true,
                recorded: false,
                time: scope.now_millis,
                fields,
                truncated: scope.truncated,
            })
        })
        .await;
        Box::pin(session.shutdown()).await;
        result
    }

    async fn read(
        &mut self,
        input: Input,
        pinned: Option<Archive>,
        prefix: Option<&str>,
    ) -> Result<(Observation, Option<Archive>), Error> {
        let time = match input {
            Input::Live(target) => return self.live(&target).await.map(|point| (point, None)),
            Input::Recording(time) => time,
        };
        let (archive, reads) = self
            .service
            .storage_io()
            .spawn_io("admin-diff-read", move || {
                let mut archive = match pinned {
                    Some(file) => file,
                    None => Archive::open(&time.path)?,
                };
                let (_, reads) = archive.at(&time.time)?;
                Ok::<_, Error>((archive, reads))
            })
            .await
            .map_err(|_| STORAGE)??;
        if prefix.is_some_and(|name| Some(name) != archive.header.environment.as_deref()) {
            return Err(Error::Usage(
                "The address prefix does not match the recorded environment.",
            ));
        }
        let (point, remaining) = self.replay(&archive, reads, self.remaining).await?;
        self.remaining = remaining;
        Ok((point, Some(archive)))
    }

    async fn replay(
        &self,
        archive: &Archive,
        mut reads: RecordedReads,
        budget: usize,
    ) -> Result<(Observation, usize), Error> {
        reads.select(archive.target(&self.plan.address)?, Verb::Get);
        let mut scope = reads.scope(budget)?;
        let observed = self.plan.observe(&mut reads, &mut scope).await;
        let fields = reads.finish(observed)?;
        let identity = Identity {
            context: archive.header.environment.clone(),
            registered: archive.header.environment.is_some(),
            cluster: scope.cluster,
        };
        Ok((
            Observation {
                identity,
                masters: scope.masters,
                single_round: reads.single_round(),
                recorded: true,
                time: scope.now_millis,
                fields,
                truncated: scope.truncated,
            },
            scope.remaining,
        ))
    }

    async fn locate(
        &self,
        mut file: Archive,
        from: &Observation,
        to: &Observation,
        changes: &mut Comparison,
    ) -> Result<(), Error> {
        if !changes.pending() || from.time >= to.time || !from.single_round || !to.single_round {
            return Ok(());
        }
        let mut prior = None;
        let mut previous = from.time;
        let max_age = file.header.interval_ms.saturating_mul(2);
        for index in file.between(from.time, to.time) {
            // Only the two selected endpoints consume the query budget.
            // Each intermediate projection reads one local round, never RPCs.
            let (archive, reads) = self
                .service
                .storage_io()
                .spawn_io("admin-diff-sample", move || {
                    let entry = file.round(index)?;
                    Ok::<_, Error>((file, entry))
                })
                .await
                .map_err(|_| STORAGE)??;
            file = archive;
            let (time, fields) = match self.replay(&file, reads, self.plan.max_calls).await {
                Ok((point, _)) => (point.time, point.fields),
                // Do not silently carry a known value across a gap.
                Err(Error::Unavailable(_) | Error::NotRecorded(_)) => (file.round_start(index)?, Fields::default()),
                Err(error) => return Err(error),
            };
            if previous.abs_diff(time) <= max_age {
                changes.step((previous, prior.as_ref().unwrap_or(&from.fields)), (time, &fields))?;
            }
            if !changes.pending() {
                return Ok(());
            }
            prior = Some(fields);
            previous = time;
        }
        if previous.abs_diff(to.time) > max_age {
            return Ok(());
        }
        changes.step(
            (previous, prior.as_ref().unwrap_or(&from.fields)),
            (to.time, &to.fields),
        )
    }
}

pub(super) async fn compare(
    plan: &Diff,
    service: &ChildServiceContext,
    client: Option<&Arc<ClientRuntime>>,
    from: Input,
    to: Input,
) -> Result<ResultSet, Error> {
    let mut reader = Reader {
        plan,
        service,
        client,
        remaining: plan.max_calls,
    };
    let same = from.same_recording(&to);
    let (left, mut history) = reader.read(from, None, None).await?;
    let shared = if same { history.take() } else { None };
    let (right, file) = reader.read(to, shared, plan.address.environment()).await?;
    // Two absent sides say nothing about an object, and are often a typo.
    if let (Some(reason), Some(_)) = (left.fields.absence(), right.fields.absence()) {
        return Err(Error::Missing(reason));
    }
    let mut changes = Comparison::new(&left.fields, &right.fields);
    if same && let Some(archive) = file {
        let (earlier, later) = if left.time <= right.time {
            (&left, &right)
        } else {
            (&right, &left)
        };
        reader.locate(archive, earlier, later, &mut changes).await?;
    } else if !right.recorded
        && let Some(archive) = history
        && left.same_cluster(&right)
    {
        reader.locate(archive, &left, &right, &mut changes).await?;
    }
    Ok(ResultSet { left, right, changes })
}
