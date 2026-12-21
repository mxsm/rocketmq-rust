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

//! One active file and a small index of the completed private segments.

use std::collections::VecDeque;
use std::ffi::OsString;
use std::fs::File;
use std::io::Write;
use std::path::Path;

use chrono::{DateTime, NaiveDateTime, Utc};

use super::{Error, Header, INVALID, IO_ERROR, Sample, encode_line, read_segment};
use crate::commands::snapshot::file::PrivateDir;

const TEN_MINUTES: u64 = 600_000;
const NAME: &str = "%Y%m%dT%H%M%S%.3fZ.jsonl";
const OTHER_SERIES: Error =
    Error::Usage("Choose a different directory for this recording target, interval or cluster.");

fn segment_name(t: i64) -> Result<OsString, Error> {
    let time = DateTime::<Utc>::from_timestamp_millis(t).ok_or(INVALID)?;
    Ok(time.format(NAME).to_string().into())
}

pub(super) fn segment_start(name: &std::ffi::OsStr) -> Option<i64> {
    let start = NaiveDateTime::parse_from_str(name.to_str()?, NAME)
        .ok()?
        .and_utc()
        .timestamp_millis();
    (segment_name(start).ok()? == name).then_some(start)
}

struct Segment {
    name: OsString,
    first: i64,
    last: i64,
    size: u64,
}

pub(in crate::next) struct Writer {
    dir: PrivateDir,
    header: Vec<u8>,
    segments: VecDeque<Segment>,
    bytes: u64,
    max_bytes: u64,
    keep_ms: u64,
    // Close a live segment before dropping the writer lock.
    active: Option<File>,
    _lock: File,
}

impl Writer {
    pub(in crate::next) fn open(path: &Path, header: Header, keep_ms: u64, max_bytes: u64) -> Result<Self, Error> {
        header.validate()?;
        if keep_ms == 0 || max_bytes == 0 {
            return Err(Error::Usage("Use a positive retention duration and size."));
        }
        let dir = PrivateDir::create(path).map_err(|_| IO_ERROR)?;
        let lock = dir
            .lock_writer()
            .map_err(|_| Error::Unavailable("Cannot acquire the recording directory lock."))?;
        let mut names = dir.names().map_err(|_| IO_ERROR)?;
        names.sort();
        let mut segments = VecDeque::new();
        let mut previous: Option<Header> = None;
        let mut bytes = 0_u64;
        for name in names {
            // Only fully identified v1 files for this same observation are
            // eligible for retention. Never delete an unrelated directory entry.
            let Some(first) = segment_start(&name) else { continue };
            let file = dir.open_file(&name).map_err(|_| IO_ERROR)?;
            let size = file.metadata().map_err(|_| IO_ERROR)?.len();
            let mut last = None;
            let Some(found) = read_segment(file, |_, sample| {
                if last.is_none() && sample.t != first {
                    return Err(INVALID);
                }
                last = Some(sample.t);
                Ok(())
            })?
            else {
                continue;
            };
            if previous.is_some_and(|segment| !segment.continued_by(&found)) {
                return Err(OTHER_SERIES);
            }
            previous = Some(found);
            bytes = bytes.checked_add(size).ok_or(INVALID)?;
            segments.push_back(Segment {
                name,
                first,
                last: last.unwrap_or(first),
                size,
            });
        }
        if previous.is_some_and(|segment| !segment.continued_by(&header)) {
            return Err(OTHER_SERIES);
        }
        let mut encoded = Vec::new();
        encode_line(&mut encoded, &header)?;
        Ok(Self {
            dir,
            header: encoded,
            segments,
            bytes,
            max_bytes,
            keep_ms,
            active: None,
            _lock: lock,
        })
    }

    /// Start a new segment on every process restart. Never append after a
    /// potentially torn line. Return the exact bytes written for estimation.
    pub(in crate::next) fn append(&mut self, sample: Sample) -> Result<u64, Error> {
        let t = sample.t;
        let payload = sample.encode()?;
        let size = payload.len() as u64;
        let full = size.checked_add(self.header.len() as u64).ok_or(INVALID)?;
        if full > self.max_bytes {
            return Err(Error::Unavailable("One recording sample exceeds --max-size."));
        }
        if self.segments.back().is_some_and(|s| t < s.last) {
            return Err(Error::Unavailable("The recording clock moved backwards."));
        }
        let rotate = self.active.is_none()
            || self
                .segments
                .back()
                .is_none_or(|s| t.abs_diff(s.first) >= TEN_MINUTES.min(self.keep_ms) || s.size > self.max_bytes - size);
        let written = if rotate {
            let name = segment_name(t)?;
            let mut file = self.dir.create_file(&name).map_err(|_| IO_ERROR)?;
            if file
                .write_all(&self.header)
                .and_then(|()| write_round(&mut file, &payload))
                .is_err()
            {
                drop(file);
                let _ = self.dir.remove_file(&name);
                return Err(IO_ERROR);
            }
            self.active = Some(file);
            self.segments.push_back(Segment {
                name,
                first: t,
                last: t,
                size: full,
            });
            full
        } else {
            write_round(self.active.as_mut().ok_or(INVALID)?, &payload).map_err(|_| IO_ERROR)?;
            let active = self.segments.back_mut().ok_or(INVALID)?;
            active.last = t;
            active.size += size;
            size
        };
        self.bytes = self.bytes.checked_add(written).ok_or(INVALID)?;
        // Publish and sync the new round before dropping any old evidence.
        while self.segments.len() > 1 {
            let oldest = self.segments.front().ok_or(INVALID)?;
            if self.bytes <= self.max_bytes && t.abs_diff(oldest.last) <= self.keep_ms {
                break;
            }
            self.dir.remove_file(&oldest.name).map_err(|_| IO_ERROR)?;
            self.bytes -= oldest.size;
            self.segments.pop_front();
        }
        Ok(written)
    }

    pub(in crate::next) fn header_bytes(&self) -> u64 {
        self.header.len() as u64
    }
}

fn write_round(file: &mut File, bytes: &[u8]) -> std::io::Result<()> {
    file.write_all(bytes)?;
    file.sync_data()
}
