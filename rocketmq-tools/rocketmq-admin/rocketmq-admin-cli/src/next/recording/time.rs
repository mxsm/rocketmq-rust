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

//! Interpret a replay selector against the recording's time range, without
//! consulting the current wall clock or reading a local cluster context.

#[cfg(test)]
mod tests;

use std::path::PathBuf;

use chrono::{DateTime, Local, MappedLocalTime, NaiveDateTime, NaiveTime, TimeZone, Timelike};

use crate::next::reads::Error;

const INVALID: Error =
    Error::Usage("Use HH:MM, HH:MM:SS, a timestamp with an offset, or a relative time such as -10m.");
const NEED_DATE: Error =
    Error::Usage("The local time is ambiguous or does not exist. Specify a full date and time with an offset.");
const INVALID_RANGE: Error = Error::Unavailable("Invalid recording time range.");

#[derive(Clone, Debug)]
pub(in crate::next) struct At {
    pub(in crate::next) path: PathBuf,
    pub(in crate::next) time: Moment,
}

impl At {
    pub(in crate::next) fn parse(input: &str) -> Result<Self, Error> {
        let (path, time) = match input.rsplit_once('@') {
            Some((path, text)) if !text.contains(['/', '\\']) => (path, Moment::parse(text)?),
            _ => (input, Moment::Latest),
        };
        if path.trim().is_empty() || path.contains('\0') {
            return Err(Error::Usage("Specify a recording path before the optional time."));
        }
        Ok(Self {
            path: path.into(),
            time,
        })
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(in crate::next) enum Moment {
    Latest,
    Relative(i64),
    Absolute(i64),
    Local(NaiveTime),
}

impl Moment {
    pub(in crate::next) fn parse(text: &str) -> Result<Self, Error> {
        if let Some(offset) = text.strip_prefix('-') {
            let (digits, scale) = match offset.as_bytes().last() {
                Some(b's') => (&offset[..offset.len() - 1], 1_000),
                Some(b'm') => (&offset[..offset.len() - 1], 60_000),
                Some(b'h') => (&offset[..offset.len() - 1], 3_600_000),
                _ => return Err(INVALID),
            };
            return digits
                .parse::<i64>()
                .ok()
                .filter(|n| *n > 0 && digits.bytes().all(|b| b.is_ascii_digit()))
                .and_then(|n| n.checked_mul(scale))
                .map(Self::Relative)
                .ok_or(INVALID);
        }
        if matches!(text.len(), 5 | 8) && text.bytes().all(|b| b.is_ascii_digit() || b == b':') {
            let format = if text.len() == 5 { "%H:%M" } else { "%H:%M:%S" };
            let time = NaiveTime::parse_from_str(text, format).map_err(|_| INVALID)?;
            if time.nanosecond() >= 1_000_000_000 {
                return Err(INVALID);
            }
            return Ok(Self::Local(time));
        }
        let at = DateTime::parse_from_rfc3339(text)
            .or_else(|_| DateTime::parse_from_str(text, "%Y-%m-%d %H:%M:%S%.f %:z"))
            .map_err(|_| INVALID)?;
        Ok(Self::Absolute(at.timestamp_millis()))
    }

    pub(in crate::next) fn resolve(&self, first: i64, last: i64) -> Result<i64, Error> {
        if first > last {
            return Err(INVALID_RANGE);
        }
        match *self {
            Self::Latest => Ok(last),
            Self::Relative(offset) => last.checked_sub(offset).ok_or(INVALID),
            Self::Absolute(at) => Ok(at),
            Self::Local(time) => wall_time(local(first)?, local(last)?, time, |value| {
                Local.from_local_datetime(value).map(|at| at.timestamp_millis())
            }),
        }
    }
}

fn local(millis: i64) -> Result<NaiveDateTime, Error> {
    let at = Local.timestamp_millis_opt(millis).single().ok_or(INVALID_RANGE)?;
    at.naive_utc().checked_add_offset(*at.offset()).ok_or(INVALID_RANGE)
}

// Bound the possible dates using the two endpoints, even for a long or
// corrupt recording. A time after the final observation is resolved on
// the last day and still goes through the ordinary replay freshness check.
fn wall_time(
    first: NaiveDateTime,
    last: NaiveDateTime,
    time: NaiveTime,
    map: impl FnOnce(&NaiveDateTime) -> MappedLocalTime<i64>,
) -> Result<i64, Error> {
    let earliest = if first.time() > time {
        first.date().succ_opt().ok_or(INVALID_RANGE)?
    } else {
        first.date()
    };
    let latest = if last.time() < time {
        last.date().pred_opt().ok_or(INVALID_RANGE)?
    } else {
        last.date()
    };
    if earliest < latest {
        return Err(NEED_DATE);
    }
    let day = if earliest == latest { earliest } else { last.date() };
    map(&day.and_time(time)).single().ok_or(NEED_DATE)
}
