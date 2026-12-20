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

//! Pack pinned, complete rounds. Memory is proportional to the index,
//! distinct names and one round, independent of the total payload size.

mod redact;

use std::io::Write;
use std::ops::Range;
use std::path::Path;

use chrono::{DateTime, SecondsFormat, Utc};

use self::redact::{Names, Pass};
use super::archive::Archive;
use super::{Error, Header, INVALID, encode_line, scrub};
use crate::commands::snapshot::file::write_private_stream;
use crate::next::recording::time::Moment;

const OUTPUT: Error =
    Error::Unavailable("Cannot create a private pack. Use a new file and check permissions and disk space.");

/// A pack has one header. Rounds that contacted other masters need another file.
fn single_header(archive: &Archive, rounds: Range<usize>) -> Result<Header, Error> {
    let header = archive.segment_header(rounds.start)?;
    let time = |index: usize| {
        DateTime::<Utc>::from_timestamp_millis(archive.round_start(index)?)
            .map(|t| t.to_rfc3339_opts(SecondsFormat::Millis, true))
            .ok_or(INVALID)
    };
    for index in rounds.start + 1..rounds.end {
        if archive.segment_header(index)?.masters != header.masters {
            return Err(Error::Repinned {
                before: time(index - 1)?,
                after: time(index)?,
            });
        }
    }
    Ok(header.clone())
}

pub(in crate::next) fn run(
    source: &Path,
    output: &Path,
    from: Option<Moment>,
    to: Option<Moment>,
    redact: bool,
) -> Result<String, Error> {
    let mut archive = Archive::directory(source)?;
    let selected = archive.range(from, to)?;
    let mut header = single_header(&archive, selected.clone())?;
    let mut summary = format!("Packed {} complete rounds.\n", selected.len());
    let mapping = if redact {
        // Discover identities across all selected rounds before assigning
        // aliases. A new name on the second pass invalidates the pack.
        let mut names = Names::default();
        let mut discover = Pass::Collect(&mut names);
        discover.header(&mut header)?;
        for i in selected.clone() {
            for mut call in archive.sample(i)?.calls {
                scrub(&mut call)?;
                discover.call(&mut call)?;
            }
        }
        let aliases = names.seal()?;
        Pass::Apply(&aliases).header(&mut header)?;
        summary.push_str("Redacted targets:\n");
        for target in &header.targets {
            summary.push_str(target);
            summary.push('\n');
        }
        if let Some(group) = &header.message_group {
            summary.push_str(&format!("Message delivery group: --group {group}\n"));
        }
        Some((aliases, names.scanner()?))
    } else {
        None
    };
    write_private_stream(
        output,
        |file| {
            let mut bytes = Vec::new();
            encode_line(&mut bytes, &header)?;
            file.write_all(&bytes).map_err(|_| OUTPUT)?;
            for index in selected {
                let mut sample = archive.sample(index)?;
                if let Some((aliases, _)) = &mapping {
                    for call in &mut sample.calls {
                        scrub(call)?;
                        Pass::Apply(aliases).call(call)?;
                    }
                }
                // Re-project through the typed v1 contract before writing.
                file.write_all(&sample.encode()?).map_err(|_| OUTPUT)?;
            }
            Ok(())
        },
        |file| match &mapping {
            Some((_, scan)) => scan.check(file),
            None => Ok(()),
        },
        |_| OUTPUT,
    )?;
    Ok(summary)
}
