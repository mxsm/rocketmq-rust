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

//! A v1 segment is a header followed by counted rounds. A newline commits
//! one JSON value. A round is visible only when all of its calls are present.
//! All file operations here run on the caller's storage I/O lane.

pub(in crate::next) mod archive;
pub(in crate::next) mod pack;
#[cfg(test)]
mod tests;
mod writer;

use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Read};

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::Value;

pub(in crate::next) use self::writer::Writer;
use super::privacy::scrub;
use crate::next::reads::Error;

const INVALID: Error = Error::Unavailable("Invalid or unsupported recording segment.");
const IO_ERROR: Error = Error::Unavailable("Cannot access the private recording. Check permissions and disk space.");
const LINE_LIMIT: usize = 64 * 1024 * 1024;
const ROUND_LIMIT: usize = 256 * 1024 * 1024;

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub(in crate::next) struct Header {
    pub(in crate::next) format: String,
    pub(in crate::next) cli_version: String,
    pub(in crate::next) environment: Option<String>,
    pub(in crate::next) cluster: String,
    pub(in crate::next) interval_ms: u64,
    pub(in crate::next) targets: Vec<String>,
    /// Only message delivery has a second selector. Earlier files with
    /// message targets recorded metadata alone.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(in crate::next) message_group: Option<String>,
    pub(in crate::next) masters: BTreeMap<String, String>,
}

impl Header {
    fn validate(&self) -> Result<(), Error> {
        if self.format != "v1"
            || self.interval_ms == 0
            || self.cluster.is_empty()
            || self.targets.is_empty()
            || self.message_group.as_deref().is_some_and(|group| {
                rocketmq_protocol::protocol::subscription::subscription_group_config::validate_subscription_group_name(
                    group,
                )
                .is_err()
                    || !self.targets.iter().any(|target| {
                        target.parse::<crate::next::Address>().is_ok_and(|address| {
                            !address.has_facet() && matches!(address.object(), crate::next::address::Object::Message(_))
                        })
                    })
            })
            || self.masters.is_empty()
        {
            return Err(INVALID);
        }
        Ok(())
    }

    /// Whether `next` continues this recording. Each segment keeps its own
    /// pins, because a master can move before the operator restarts the
    /// recorder. Without a named context, a cluster name alone does not
    /// identify a cluster, so at least one master has to stay the same.
    fn continued_by(&self, next: &Self) -> bool {
        self.environment == next.environment
            && self.cluster == next.cluster
            && self.targets == next.targets
            && self.message_group == next.message_group
            && self.interval_ms == next.interval_ms
            && (self.environment.is_some()
                || self
                    .masters
                    .iter()
                    .any(|(name, pin)| next.masters.get(name) == Some(pin)))
    }
}

#[derive(Serialize, Deserialize)]
struct Round {
    t: i64,
    calls: usize,
    rpc_calls: usize,
    skipped: u64,
}

pub(in crate::next) struct Sample {
    /// Observation clock used by all verbs, independent of RPC start times.
    pub(in crate::next) t: i64,
    pub(in crate::next) rpc_calls: usize,
    pub(in crate::next) skipped: u64,
    pub(in crate::next) calls: Vec<Value>,
}

fn encode_line(bytes: &mut Vec<u8>, value: &impl Serialize) -> Result<(), Error> {
    let start = bytes.len();
    serde_json::to_writer(&mut *bytes, value).map_err(|_| INVALID)?;
    bytes.push(b'\n');
    if bytes.len() - start > LINE_LIMIT || bytes.len() > ROUND_LIMIT {
        return Err(Error::Unavailable("Recording sample exceeds the encoding limit."));
    }
    Ok(())
}

impl Sample {
    fn encode(mut self) -> Result<Vec<u8>, Error> {
        let mut bytes = Vec::new();
        let marker = Round {
            t: self.t,
            calls: self.calls.len(),
            rpc_calls: self.rpc_calls,
            skipped: self.skipped,
        };
        encode_line(&mut bytes, &marker)?;
        for call in &mut self.calls {
            scrub(call)?;
            encode_line(&mut bytes, call)?;
        }
        Ok(bytes)
    }
}

// Read only through the delimiter. Even an incomplete final UTF-8 codepoint
// is safe to ignore. A malformed *terminated* record is always an error.
fn line<T: DeserializeOwned>(reader: &mut impl BufRead, remaining: &mut usize) -> Result<Option<T>, Error> {
    let mut bytes = Vec::new();
    let cap = LINE_LIMIT.min(*remaining);
    reader
        .take((cap + 1) as u64)
        .read_until(b'\n', &mut bytes)
        .map_err(|_| IO_ERROR)?;
    if bytes.len() > cap {
        return Err(INVALID);
    }
    *remaining -= bytes.len();
    if !bytes.ends_with(b"\n") {
        return Ok(None);
    }
    serde_json::from_slice(&bytes).map(Some).map_err(|_| INVALID)
}

/// Stream complete observations to the caller. An interrupted first header
/// contains no usable observations and does not identify a deletable file.
pub(super) fn read_segment(
    source: impl Read,
    mut visit: impl FnMut(&Header, Sample) -> Result<(), Error>,
) -> Result<Option<Header>, Error> {
    scan(source, |header, sample, _, _| visit(header, sample))
}

fn scan(
    source: impl Read,
    mut visit: impl FnMut(&Header, Sample, u64, u64) -> Result<(), Error>,
) -> Result<Option<Header>, Error> {
    let mut reader = BufReader::new(source);
    let mut limit = LINE_LIMIT;
    let Some(header) = line::<Header>(&mut reader, &mut limit)? else {
        return Ok(None);
    };
    header.validate()?;
    let mut last = None;
    let mut offset = (LINE_LIMIT - limit) as u64;
    while let Some((sample, size)) = read_round(&mut reader, &header)? {
        if last.is_some_and(|time| sample.t < time) {
            return Err(INVALID);
        }
        last = Some(sample.t);
        visit(&header, sample, offset, size)?;
        offset = offset.checked_add(size).ok_or(INVALID)?;
    }
    Ok(Some(header))
}

fn read_round(reader: &mut impl BufRead, header: &Header) -> Result<Option<(Sample, u64)>, Error> {
    let mut limit = ROUND_LIMIT;
    let Some(round) = line::<Round>(reader, &mut limit)? else {
        return Ok(None);
    };
    // Never reserve an untrusted number of entries.
    let mut calls = Vec::new();
    for _ in 0..round.calls {
        let Some(call) = line::<Value>(reader, &mut limit)? else {
            return Ok(None);
        };
        if !call["q"].is_string()
            || !call["req"].is_object()
            || !call["t"].is_i64()
            || !call["ms"].is_u64()
            || call.get("ok").is_some() == call.get("err").is_some()
            || call["target"].as_u64().is_none_or(|i| i >= header.targets.len() as u64)
        {
            return Err(INVALID);
        }
        calls.push(call);
    }
    let sample = Sample {
        t: round.t,
        calls,
        rpc_calls: round.rpc_calls,
        skipped: round.skipped,
    };
    Ok(Some((sample, (ROUND_LIMIT - limit) as u64)))
}
