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

//! Preserve the distinction between an empty answer, an incomplete batch
//! and a read that failed altogether. Never retain remote error text.

use std::collections::BTreeMap;

use rocketmq_admin_core::core::diagnosis::{BrokerCoverage, EvidenceGap, EvidenceSource, GapReason};
use rocketmq_admin_core::core::query::{
    AdminQueryFailureCode, AdminQueryResult, MAX_ADMIN_SOURCE_FAILURES, SOURCE_FAILURE_OVERFLOW_WARNING,
};
use rocketmq_admin_core::core::{AdminError, AdminResult};

type Masters = BTreeMap<String, String>;

pub(in crate::next) fn reason(error: &AdminError) -> GapReason {
    match error.http_status().as_u16() {
        401 | 403 => GapReason::PermissionDenied,
        408 | 504 => GapReason::Timeout,
        404 => GapReason::ObjectMissing(None),
        501 => GapReason::NotSupported,
        _ => GapReason::Unreachable,
    }
}

fn cause(code: AdminQueryFailureCode) -> GapReason {
    match code {
        AdminQueryFailureCode::PermissionDenied => GapReason::PermissionDenied,
        AdminQueryFailureCode::Timeout => GapReason::Timeout,
        AdminQueryFailureCode::NotFound => GapReason::ObjectMissing(None),
        AdminQueryFailureCode::SourceUnavailable
        | AdminQueryFailureCode::InvalidResponse
        | AdminQueryFailureCode::RateLimited => GapReason::Unreachable,
    }
}

pub(super) fn failed(masters: &Masters, reason: GapReason) -> BrokerCoverage {
    BrokerCoverage::new(
        Some(masters.len()),
        0,
        masters.keys().map(|name| (name.as_str(), reason)),
    )
}

/// A table keyed by source is authoritative even if the public failure list was capped.
pub(super) fn keyed<T>(masters: &Masters, read: &AdminQueryResult<BTreeMap<String, T>>) -> BrokerCoverage {
    let absent = masters
        .keys()
        .filter(|name| !read.data.contains_key(*name))
        .map(|name| {
            let reason = read
                .source_failures
                .iter()
                .find(|f| f.logical_target() == name)
                .map_or(GapReason::Unreachable, |f| cause(f.code()));
            (name.as_str(), reason)
        })
        .collect::<Vec<_>>();
    let answered = masters.len() - absent.len();
    let consistent = answered == read.data.len() && (!read.partial || !absent.is_empty());
    BrokerCoverage::new(consistent.then_some(masters.len()), answered, absent)
}

/// Aggregate responses omit the names of Brokers with empty replies.
/// Bound each batch by the failure-list limit, so a truncated list cannot
/// silently turn an unresponsive master into a successful empty read.
pub(super) fn batches(masters: &Masters) -> impl Iterator<Item = Masters> + '_ {
    let mut entries = masters.iter();
    std::iter::from_fn(move || {
        let batch: Masters = entries
            .by_ref()
            .take(MAX_ADMIN_SOURCE_FAILURES)
            .map(|(name, endpoint)| (name.clone(), endpoint.clone()))
            .collect();
        (!batch.is_empty()).then_some(batch)
    })
}

#[derive(Default)]
pub(super) struct Aggregate {
    expected: usize,
    missing: BTreeMap<String, GapReason>,
    incomplete: bool,
}

impl Aggregate {
    pub(super) fn note<T>(&mut self, pins: &Masters, response: AdminResult<AdminQueryResult<T>>) -> Option<T> {
        self.expected += pins.len();
        match response {
            Ok(read) => {
                self.incomplete |= (read.partial && read.source_failures.is_empty())
                    || read.warnings.iter().any(|s| s == SOURCE_FAILURE_OVERFLOW_WARNING);
                for failure in &read.source_failures {
                    if pins.contains_key(failure.logical_target()) {
                        self.missing
                            .insert(failure.logical_target().to_owned(), cause(failure.code()));
                    } else {
                        self.incomplete = true;
                    }
                }
                Some(read.data)
            }
            Err(error) => {
                let reason = reason(&error);
                self.missing.extend(pins.keys().map(|name| (name.clone(), reason)));
                None
            }
        }
    }

    pub(super) fn finish(self, truncated: bool) -> BrokerCoverage {
        BrokerCoverage::new(
            (!truncated && !self.incomplete).then_some(self.expected),
            self.expected - self.missing.len(),
            self.missing.iter().map(|(name, reason)| (name.as_str(), *reason)),
        )
    }
}

pub(super) struct Observation<T> {
    pub(super) result: Result<T, EvidenceGap>,
    pub(super) coverage: BrokerCoverage,
}

impl<T> Observation<T> {
    pub(super) fn borrowed(&self) -> Result<&T, EvidenceGap> {
        self.result.as_ref().map_err(|gap| *gap)
    }
}

pub(super) fn batch<T>(
    masters: &Masters,
    source: EvidenceSource,
    response: AdminResult<AdminQueryResult<BTreeMap<String, T>>>,
) -> Observation<BTreeMap<String, T>> {
    match response {
        Ok(mut read) => {
            let coverage = keyed(masters, &read);
            read.data.retain(|name, _| masters.contains_key(name));
            Observation {
                result: Ok(read.data),
                coverage,
            }
        }
        Err(error) => {
            let reason = reason(&error);
            Observation {
                result: Err(EvidenceGap { source, reason }),
                coverage: failed(masters, reason),
            }
        }
    }
}
