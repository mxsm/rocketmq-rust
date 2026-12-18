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

//! A recording is a complete alternative to live target resolution. Even
//! suggested follow-up reads stay pinned to the original search cutoff.

use chrono::{DateTime, SecondsFormat, Utc};
use rocketmq_runtime::RuntimeConfig;

use super::{Address, Error, Identity, Options, Verb, observe, render};
use crate::next::columns::{Kind, Read};
use crate::next::recording::Verb as RecordedVerb;
use crate::next::recording::file::Header;
use crate::next::recording::file::archive::Archive;
use crate::next::recording::replay::RecordedReads;
use crate::next::recording::time::At;
use crate::next::target::hint_option;
use crate::rocketmq_cli::with_local_runtime;

const RUNTIME: Error = Error::Unavailable("The offline recording runtime is unavailable.");
const CLOCK: Error = Error::Unavailable("Invalid recording time.");

fn target(header: &Header, selector: Option<&Address>) -> Result<Option<usize>, Error> {
    let Some(address) = selector else { return Ok(None) };
    if address
        .environment()
        .is_some_and(|name| Some(name) != header.environment.as_deref())
    {
        return Err(Error::Usage(
            "The address prefix does not match the recorded environment.",
        ));
    }
    // A second view of a recorded object can reuse a captured method. Never
    // infer missing reads from the target name alone.
    let mut fallback = None;
    for (index, text) in header.targets.iter().enumerate() {
        let recorded = text
            .parse::<Address>()
            .map_err(|_| Error::Unavailable("Invalid recording target."))?;
        if recorded.object() == address.object() {
            if recorded.facet() == address.facet() {
                return Ok(Some(index));
            }
            fallback.get_or_insert(index);
        }
    }
    Ok(fallback)
}

fn select(
    verb: &mut Verb<'_>,
    reads: &mut RecordedReads,
    index: Option<usize>,
    brokers: usize,
    budget: usize,
) -> Result<(), Error> {
    match verb {
        Verb::Ls { kind, plan, .. } => {
            plan.prepare(Some(brokers), budget)?;
            if *kind == Kind::Queues && plan.needs(Read::QueueGrowth) {
                reads.select_growth(index);
            } else {
                reads.select(index, RecordedVerb::Ls(*kind));
            }
        }
        Verb::Get(..) => reads.select(index, RecordedVerb::Get),
        Verb::Refs(_) => reads.select(index, RecordedVerb::Refs),
        Verb::Why(_) => reads.select(index, RecordedVerb::Why),
    }
    Ok(())
}

pub(super) fn run(
    input: &str,
    selector: Option<&Address>,
    options: &Options,
    mut verb: Verb<'_>,
    operation: &str,
    runtime: RuntimeConfig,
) -> Result<i32, Error> {
    let At { path, time } = At::parse(input)?;
    let file = path.clone();
    let (identity, mut report, observed, cutoff) = with_local_runtime(runtime, |service| async move {
        let (header, cutoff, mut reads) = service
            .storage_io()
            .spawn_io("admin-record-replay", move || {
                let mut archive = Archive::open(&file)?;
                let (cutoff, reads) = archive.at(&time)?;
                Ok::<_, Error>((archive.header, cutoff, reads))
            })
            .await
            .map_err(|_| RUNTIME)??;
        let index = target(&header, selector)?;
        select(&mut verb, &mut reads, index, header.masters.len(), options.max_calls)?;
        let mut scope = reads.scope(options.max_calls)?;
        let result = observe(&verb, &mut reads, &mut scope).await;
        let report = reads.finish(result)?;
        let identity = Identity {
            registered: header.environment.is_some(),
            context: header.environment,
            cluster: header.cluster,
        };
        Ok::<_, Error>((identity, report, scope.now_millis, cutoff))
    })
    .map_err(|_| RUNTIME)??;
    let at = DateTime::<Utc>::from_timestamp_millis(observed).ok_or(CLOCK)?;
    let bound = DateTime::<Utc>::from_timestamp_millis(cutoff)
        .ok_or(CLOCK)?
        .to_rfc3339_opts(SecondsFormat::Millis, true);
    let next = path.to_str().and_then(|path| {
        let mut args = Vec::new();
        hint_option(&mut args, "--at", &format!("{path}@{bound}"))?;
        Some(args)
    });
    report.finish(next)?;
    Ok(render::recorded(
        operation,
        options.output,
        &identity,
        report,
        options.allow_unknown,
        at,
    ))
}
