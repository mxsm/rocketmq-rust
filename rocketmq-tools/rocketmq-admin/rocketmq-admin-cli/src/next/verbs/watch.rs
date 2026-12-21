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

//! A watch emits observations only. A JSON wait writes exactly once, after shutdown.

use std::fmt::Write as _;
use std::io::{self, IsTerminal};
use std::time::Duration;

use rocketmq_admin_core::read_client_adapter::ClientRuntime;
use rocketmq_filter::filter::StrictMatch;
use serde::Serialize;

use super::wait::{End, Frame};
use crate::next::reads::Error;
use crate::next::render::{self, Format, Record};
use crate::next::target::write_result;
use crate::rocketmq_cli::write_local_output;

pub(super) struct Output {
    format: Format,
    hold: Option<Duration>,
    terminal: bool,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Data<'a> {
    rows: &'a [Record],
    sample: u64,
    elapsed_ms: u128,
    #[serde(skip_serializing_if = "Option::is_none")]
    condition: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    held_ms: Option<u128>,
}

#[cfg(unix)]
fn is_pipe() -> bool {
    use rustix::fs::{FileType, fstat};
    fstat(io::stdout()).is_ok_and(|s| FileType::from_raw_mode(s.st_mode) == FileType::Fifo)
}

#[cfg(unix)]
async fn writable() -> bool {
    use rustix::event::{PollFd, PollFlags, Timespec, poll};

    let stdout = io::stdout();
    let mut fds = [PollFd::new(&stdout, PollFlags::OUT)];
    loop {
        match poll(&mut fds, Some(&Timespec::default())) {
            Ok(0) => tokio::time::sleep(Duration::from_millis(25)).await,
            Ok(_) => return fds[0].revents() == PollFlags::OUT,
            Err(rustix::io::Errno::INTR) => continue,
            Err(_) => return false,
        }
    }
}

async fn write(client: &ClientRuntime, bytes: Vec<u8>) -> bool {
    matches!(
        client
            .service_context()
            .storage_io()
            .spawn_io("admin-poll-output", move || write_local_output(&bytes))
            .await,
        Ok(Ok(()))
    )
}

impl Output {
    pub(super) fn new(format: Format, hold: Option<Duration>) -> Self {
        Self {
            format,
            hold,
            terminal: io::stdout().is_terminal(),
        }
    }

    pub(super) async fn update(&self, client: &ClientRuntime, frame: &Frame) -> bool {
        if self.hold.is_some() && (!self.terminal || matches!(self.format, Format::Json)) {
            return true;
        }
        let text = if self.hold.is_none() && (!self.terminal || matches!(self.format, Format::Json)) {
            let end = if frame.reading.condition == StrictMatch::Unknown {
                End::Unknown
            } else {
                End::Met
            };
            let Ok(line) = self.json(frame, end) else { return false };
            line
        } else {
            self.table(frame, None)
        };
        // Backpressure must not strand the blocking worker when a pipe is full.
        // Never change the descriptor flags inherited from the invoking shell.
        #[cfg(unix)]
        if is_pipe() {
            // POSIX guarantees at least 512 bytes per atomic pipe write.
            for chunk in text.as_bytes().chunks(512) {
                if !writable().await || !write(client, chunk.to_vec()).await {
                    return false;
                }
            }
            return true;
        }
        write(client, text.into_bytes()).await
    }

    pub(super) fn finish(&self, frame: &Frame, end: End) -> Result<i32, Error> {
        if self.hold.is_none() || end == End::Closed {
            return Ok(end.code());
        }
        let text = match self.format {
            Format::Json => self.json(frame, end)?,
            Format::Table => self.table(frame, Some(end)),
        };
        Ok(write_result(&text, end.code()))
    }

    fn json(&self, frame: &Frame, end: End) -> Result<String, Error> {
        let status = match end {
            End::Met => "complete",
            End::Timeout => "timeout",
            End::Unknown => "partial",
            End::Cancelled => "cancelled",
            End::Closed => return Err(Error::Unavailable("The output pipe closed.")),
        };
        let data = Data {
            rows: &frame.reading.report.rows,
            sample: frame.sample,
            elapsed_ms: frame.elapsed.as_millis(),
            condition: self.hold.map(|_| match frame.reading.condition {
                StrictMatch::Match => "true",
                StrictMatch::NoMatch => "false",
                StrictMatch::Unknown => "unknown",
            }),
            held_ms: self.hold.map(|_| frame.held.as_millis()),
        };
        render::poll(
            if self.hold.is_some() { "wait" } else { "watch" },
            status,
            end.code(),
            frame.reading.identity.as_ref(),
            &frame.reading.report,
            data,
        )
    }

    fn table(&self, frame: &Frame, end: Option<End>) -> String {
        let mut text = String::new();
        if self.hold.is_none() && self.terminal {
            text.push_str("\x1b[2J\x1b[H");
        }
        let _ = write!(
            text,
            "Sample {}  after {:.1}s",
            frame.sample,
            frame.elapsed.as_secs_f64()
        );
        if let Some(hold) = self.hold {
            match frame.reading.condition {
                StrictMatch::Match => {
                    let _ = write!(text, "  holding {:.1}s / {}s", frame.held.as_secs_f64(), hold.as_secs());
                }
                StrictMatch::NoMatch => text.push_str("  not met"),
                StrictMatch::Unknown => text.push_str("  UNKNOWN"),
            }
        }
        text.push('\n');
        if let Some(identity) = &frame.reading.identity {
            text.push_str(&frame.reading.report.table(identity));
        } else {
            text.push_str("UNKNOWN  No cluster observation available.\n");
        }
        if let Some(end) = end {
            let label = match end {
                End::Met => "MET",
                End::Timeout => "TIMEOUT",
                End::Unknown => "UNKNOWN at timeout",
                End::Cancelled => "CANCELLED",
                End::Closed => "CLOSED",
            };
            let _ = writeln!(text, "{label} after {:.1}s", frame.elapsed.as_secs_f64());
        }
        text
    }
}
