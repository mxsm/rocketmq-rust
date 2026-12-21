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

//! One foreground recording loop. Each round borrows the live session,
//! shares one call budget, and drops all reports before the next tick.

use std::future::Future;
use std::time::Duration;

use tokio::time::{Instant, sleep_until};

use crate::next::address::{Address, Object};
use crate::next::columns::Kind;
use crate::next::filter::Plan;
use crate::next::reads::{Error, Reads, Scope};
use crate::next::recording::{Call, Recording, Verb};
use crate::next::render::Report;
use crate::next::verbs::{get, ls, refs, why};

/// Resolve the entire set against one context before starting any reads.
pub(in crate::next) fn validate<'a>(targets: &'a [Address], group: Option<&str>) -> Result<&'a Address, Error> {
    if group.is_some()
        && !targets
            .iter()
            .any(|address| matches!(address.object(), Object::Message(_)))
    {
        return Err(Error::Usage("Use --group with at least one message recording target."));
    }
    let mut selector = targets.first().ok_or(Error::Usage("Specify a recording target."))?;
    for address in targets {
        if !matches!(address.object(), Object::Cluster(_)) {
            get::validate(address, None)?;
        }
        if matches!(address.object(), Object::Cluster(_))
            || (!address.has_facet() && matches!(address.object(), Object::Broker { id: None, .. }))
        {
            why::Request::new(address, None, None, false, false)?;
        } else if matches!(address.object(), Object::Message(_)) && group.is_some() {
            why::Request::new(address, None, group, false, false)?;
        }
        if let Some(name) = address.environment() {
            if selector.environment().is_some_and(|current| current != name) {
                return Err(Error::Usage("Recording targets must select the same context."));
            }
            selector = address;
        }
    }
    Ok(selector)
}

pub(in crate::next) async fn capture(
    session: &mut dyn Reads,
    scope: &mut Scope,
    targets: &[Address],
    group: Option<&str>,
) -> Result<Vec<Call>, Error> {
    validate(targets, group)?;
    let mut reads = Recording::new(session);
    for (index, address) in targets.iter().enumerate() {
        // A cluster is a health target with no object-level get.
        if !matches!(address.object(), Object::Cluster(_)) {
            reads.select(index, Verb::Get);
            discard(get::run(&mut reads, scope, address, None).await)?;
        }
        match address.object() {
            Object::Group(group) => {
                // Exercise the ordinary list planner, including the two
                // progress observations needed for a growth comparison. A
                // filtered group listing also records what a plain one reads.
                list(&mut reads, scope, index, Kind::Groups, None, Some("lag > 0")).await?;
                list(&mut reads, scope, index, Kind::Queues, Some(group), Some("growth > 0")).await?;
                list(&mut reads, scope, index, Kind::Clients, Some(group), None).await?;
            }
            Object::Topic(_) => list(&mut reads, scope, index, Kind::Topics, None, Some("queues > 0")).await?,
            Object::Broker { .. } | Object::Cluster(_) => {
                list(
                    &mut reads,
                    scope,
                    index,
                    Kind::Brokers,
                    None,
                    Some("disk IS NULL OR in_sync IS NULL"),
                )
                .await?;
            }
            // Listing clients and queues requires a group. Never guess one.
            Object::Client(_) | Object::Queue(_) | Object::Message(_) => {}
            _ => return Err(Error::Usage("Unsupported recording target.")),
        }
        if address.has_facet() {
            continue;
        }
        if matches!(address.object(), Object::Group(_) | Object::Topic(_)) {
            reads.select(index, Verb::Refs);
            discard(refs::run(&mut reads, scope, address).await)?;
        }
        let message_group = match address.object() {
            Object::Group(_) | Object::Broker { id: None, .. } | Object::Cluster(_) => None,
            Object::Message(_) if group.is_some() => group,
            _ => continue,
        };
        reads.select(index, Verb::Why);
        let request = why::Request::new(address, None, message_group, false, false)?;
        discard(request.run(&mut reads, scope).await)?;
    }
    reads.finish()
}

async fn list<R: Reads + ?Sized>(
    reads: &mut Recording<'_, R>,
    scope: &mut Scope,
    index: usize,
    kind: Kind,
    group: Option<&str>,
    filter: Option<&str>,
) -> Result<(), Error> {
    reads.select(index, Verb::Ls(kind));
    let mut plan = Plan::compile(kind, filter, scope.remaining)?;
    plan.prepare(Some(scope.masters.len()), scope.remaining)?;
    discard(ls::run(reads, scope, kind, &plan, group).await)
}

// A failed read is evidence, and so is an inventory that no longer matches
// the pins. Retain it and let the remaining verbs collect independent
// evidence. Invalid plans and exhausted budgets still stop us.
fn discard(result: Result<Report, Error>) -> Result<(), Error> {
    match result {
        Ok(_) | Err(Error::Unavailable(_) | Error::Missing(_) | Error::InventoryChanged) => Ok(()),
        Err(error) => Err(error),
    }
}

const INVALID_INTERVAL: Error = Error::Usage("Use a positive, representable recording interval.");

/// First tick at or after completion, anchored to the original cadence.
fn advance(due: Instant, every: Duration) -> Result<(Instant, u64), Error> {
    let late = Instant::now().saturating_duration_since(due);
    let missed = late.as_nanos().div_ceil(every.as_nanos());
    let missed = u32::try_from(missed).map_err(|_| INVALID_INTERVAL)?;
    let delta = every.checked_mul(missed).ok_or(INVALID_INTERVAL)?;
    Ok((due.checked_add(delta).ok_or(INVALID_INTERVAL)?, u64::from(missed)))
}

pub(in crate::next) async fn drive<T>(
    every: Duration,
    stop: impl Future<Output = ()>,
    mut read: impl AsyncFnMut() -> Result<T, Error>,
    mut emit: impl AsyncFnMut(T, u64) -> Result<(), Error>,
) -> Result<(), Error> {
    if every.is_zero() {
        return Err(INVALID_INTERVAL);
    }
    let mut stop = std::pin::pin!(stop);
    let mut tick = Instant::now();
    let mut skipped = 0;
    loop {
        let next = tick.checked_add(every).ok_or(INVALID_INTERVAL)?;
        let sample = tokio::select! {
            biased;
            _ = &mut stop => return Ok(()),
            result = async { sleep_until(tick).await; read().await } => result?,
        };
        let (due, missed) = advance(next, every)?;
        // Finish emitting a completed round even on an interrupt. A slow
        // sink is also back pressure and must never cause a burst of reads.
        emit(sample, skipped + missed).await?;
        (tick, skipped) = advance(due, every)?;
    }
}
