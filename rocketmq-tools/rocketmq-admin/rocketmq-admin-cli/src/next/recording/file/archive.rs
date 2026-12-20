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

//! Pin private files and index complete round boundaries on the storage
//! lane. Selecting an instant rereads only the byte ranges in its window.
//! New appends cannot change which samples were visible when the file opened.

mod incident;
#[cfg(test)]
mod tests;

use std::fs::File;
use std::io::{BufReader, Read, Seek, SeekFrom};
use std::path::Path;

use rocketmq_admin_core::core::broker::is_valid_remoting_endpoint;
use rocketmq_admin_core::core::consumer_observation::QueueSampleRequest;

use super::writer::segment_start;
use super::{Error, Header, INVALID, IO_ERROR, Sample, read_round, scan};
use crate::commands::snapshot::file::{PrivateDir, open_private_stream};
use crate::next::Address;
use crate::next::recording::replay::RecordedReads;
use crate::next::recording::time::Moment;

pub(in crate::next) use incident::incident_baseline;

const EMPTY: Error = Error::Unavailable("not recorded: no complete sample");

#[derive(PartialEq)]
enum Source {
    FileOrDirectory,
    Directory,
    IncidentHint,
}

fn validate_identity(header: &Header) -> Result<(), Error> {
    if !QueueSampleRequest::valid_identifier(&header.cluster)
        || header.environment.as_deref().is_some_and(|name| {
            format!("{name}:")
                .parse::<Address>()
                .ok()
                .as_ref()
                .and_then(Address::environment)
                != Some(name)
        })
        || header.masters.iter().any(|(name, endpoint)| {
            !QueueSampleRequest::valid_identifier(name) || !is_valid_remoting_endpoint(endpoint)
        })
    {
        return Err(INVALID);
    }
    for target in &header.targets {
        let address = target.parse::<Address>().map_err(|_| INVALID)?;
        if address
            .environment()
            .is_some_and(|name| Some(name) != header.environment.as_deref())
        {
            return Err(INVALID);
        }
    }
    Ok(())
}

/// The masters belong to a segment. They can differ after a restart.
struct Segment {
    file: File,
    header: Header,
}

struct Frame {
    segment: usize,
    offset: u64,
    size: u64,
    start: i64,
    last: i64,
}

fn last_read(sample: &Sample) -> i64 {
    sample
        .calls
        .iter()
        .filter_map(|row| row["t"].as_i64())
        .max()
        .unwrap_or(sample.t)
        .max(sample.t)
}

pub(in crate::next) struct Archive {
    /// The first segment's header. Every segment shares its context, cluster,
    /// targets and interval, but not its masters. See `segment_header`.
    pub(in crate::next) header: Header,
    segments: Vec<Segment>,
    frames: Vec<Frame>,
}

impl Archive {
    pub(in crate::next) fn open(path: &Path) -> Result<Self, Error> {
        Self::open_source(path, Source::FileOrDirectory)
    }

    pub(super) fn directory(path: &Path) -> Result<Self, Error> {
        Self::open_source(path, Source::Directory)
    }

    fn open_source(path: &Path, mode: Source) -> Result<Self, Error> {
        let mut segments: Vec<Segment> = Vec::new();
        let mut frames: Vec<Frame> = Vec::new();
        let mut remaining = incident::MAX_BYTES;
        let mut add = |source: File, expected: Option<i64>| -> Result<(), Error> {
            let size = source.metadata().map_err(|_| IO_ERROR)?.len();
            if mode == Source::IncidentHint {
                remaining = remaining.checked_sub(size).ok_or(INVALID)?;
            }
            let mut start = expected;
            let found = scan((&source).take(size), |_, sample, offset, size| {
                if start.take().is_some_and(|stamp| stamp != sample.t)
                    || frames.last().is_some_and(|f| f.start > sample.t)
                    || (mode == Source::IncidentHint && frames.len() == incident::MAX_ROUNDS)
                {
                    return Err(INVALID);
                }
                frames.push(Frame {
                    segment: segments.len(),
                    offset,
                    size,
                    start: sample.t,
                    last: last_read(&sample),
                });
                Ok(())
            })?;
            if let Some(header) = found {
                validate_identity(&header)?;
                if segments.last().is_some_and(|prior| !prior.header.continued_by(&header)) {
                    return Err(Error::Unavailable("Incompatible recording segments."));
                }
                segments.push(Segment { file: source, header });
            }
            Ok(())
        };
        match PrivateDir::open(path) {
            Ok(dir) => {
                let mut names = if mode == Source::IncidentHint {
                    dir.names_up_to(incident::MAX_ENTRIES)
                } else {
                    dir.names()
                }
                .map_err(|_| IO_ERROR)?;
                names.sort();
                for name in names {
                    if let Some(t) = segment_start(&name) {
                        add(dir.open_file(&name).map_err(|_| IO_ERROR)?, Some(t))?;
                    }
                }
            }
            Err(_) if mode != Source::FileOrDirectory => return Err(IO_ERROR),
            Err(_) => add(open_private_stream(path).map_err(|_| IO_ERROR)?, None)?,
        }
        if frames.is_empty() {
            return Err(EMPTY);
        }
        Ok(Self {
            header: segments.first().ok_or(EMPTY)?.header.clone(),
            segments,
            frames,
        })
    }

    pub(in crate::next) fn target(&self, address: &Address) -> Result<Option<usize>, Error> {
        // A second view of a recorded object can reuse a captured method. Never
        // infer missing reads from the target name alone.
        let mut fallback = None;
        for (index, text) in self.header.targets.iter().enumerate() {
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

    /// Indices of whole rounds strictly between the selected observations.
    /// The endpoints may have been cut off partway through a round.
    pub(in crate::next) fn between(&self, start: i64, end: i64) -> std::ops::Range<usize> {
        let first = self.frames.partition_point(|f| f.start <= start);
        let last = self.frames.partition_point(|f| f.start < end);
        first..last
    }

    pub(in crate::next) fn round_start(&self, index: usize) -> Result<i64, Error> {
        self.frames.get(index).map(|frame| frame.start).ok_or(INVALID)
    }

    /// The header, and so the masters, that this round was recorded with.
    pub(super) fn segment_header(&self, index: usize) -> Result<&Header, Error> {
        let frame = self.frames.get(index).ok_or(INVALID)?;
        self.segments
            .get(frame.segment)
            .map(|segment| &segment.header)
            .ok_or(INVALID)
    }

    pub(in crate::next) fn round(&mut self, index: usize) -> Result<RecordedReads, Error> {
        let last = self.frames.get(index).ok_or(INVALID)?.last;
        let mut reads = RecordedReads::new(self.segment_header(index)?.clone(), last);
        reads.include(self.sample(index)?)?;
        Ok(reads)
    }

    /// Cuts are inclusive and use the round clock. A slow RPC cannot split a round.
    pub(super) fn range(&self, from: Option<Moment>, to: Option<Moment>) -> Result<std::ops::Range<usize>, Error> {
        let first = self.frames.first().ok_or(EMPTY)?.start;
        let last = self.frames.last().ok_or(EMPTY)?.last;
        let resolve = |value: Moment| value.resolve(first, last);
        let from = from.map(resolve).transpose()?;
        let to = to.map(resolve).transpose()?;
        if matches!((from, to), (Some(a), Some(b)) if a > b) {
            return Err(Error::Usage("Use --from at or before --to."));
        }
        let start = self.frames.partition_point(|f| from.is_some_and(|t| f.start < t));
        let end = self.frames.partition_point(|f| to.is_none_or(|t| f.start <= t));
        if start >= end {
            return Err(EMPTY);
        }
        Ok(start..end)
    }

    pub(super) fn sample(&mut self, index: usize) -> Result<Sample, Error> {
        let frame = self.frames.get(index).ok_or(INVALID)?;
        let Segment { file, header } = self.segments.get_mut(frame.segment).ok_or(INVALID)?;
        file.seek(SeekFrom::Start(frame.offset)).map_err(|_| IO_ERROR)?;
        let mut reader = BufReader::new(file.take(frame.size));
        let (sample, size) = read_round(&mut reader, header)?.ok_or(INVALID)?;
        if size != frame.size || sample.t != frame.start || last_read(&sample) != frame.last {
            return Err(INVALID);
        }
        Ok(sample)
    }

    pub(in crate::next) fn at(&mut self, time: &Moment) -> Result<(i64, RecordedReads), Error> {
        let first = self.frames.first().ok_or(EMPTY)?.start;
        let last = self.frames.last().ok_or(EMPTY)?.last;
        let cutoff = time.resolve(first, last)?;
        let age = self.header.interval_ms.saturating_mul(2);
        let mut recent = Vec::new();
        for (i, frame) in self.frames.iter().enumerate() {
            if frame.start > cutoff {
                break;
            }
            if frame.last >= cutoff || cutoff.abs_diff(frame.last) <= age {
                recent.push(i);
            }
        }
        // One answer comes from one set of masters. After a restart with new
        // pins, the earlier rounds describe different endpoints.
        let header = match recent.last() {
            Some(&latest) => self.segment_header(latest)?.clone(),
            None => self.header.clone(),
        };
        let mut reads = RecordedReads::new(header, cutoff);
        for i in recent {
            if self.segment_header(i)?.masters == reads.header.masters {
                reads.include(self.sample(i)?)?;
            }
        }
        Ok((cutoff, reads))
    }
}
