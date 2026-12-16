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

//! One bounded line on a real terminal. Do not strand a blocking read_line
//! worker when a signal, host cancellation or the inspection deadline wins.
use std::io;
use std::time::Duration;

use super::CandidateOutput;
use crate::commands::task;
use crate::rocketmq_cli::write_local_output;
use rocketmq_admin_core::read_client_adapter::{ClientRuntime, inspect::Choice};

pub(super) async fn choose(runtime: &ClientRuntime, candidates: Vec<CandidateOutput>, since: u64) -> Choice {
    let count = candidates.len();
    let lane = runtime.service_context().storage_io();
    let shown = lane
        .spawn_io("admin-inspect-picker", move || {
            let prompt = task::picker(candidates, since);
            write_local_output(prompt.as_bytes()).is_ok()
        })
        .await;
    match shown {
        Ok(true) => {}
        Ok(false) => return Choice::OutputClosed,
        Err(_) => return Choice::InputFailed,
    }
    let mut line = Vec::with_capacity(2);
    loop {
        let input = match lane.spawn_io("admin-inspect-input", available).await {
            Ok(Ok(input)) => input,
            _ => return Choice::InputFailed,
        };
        if let Some(pick) = selection(&mut line, &input, count) {
            return pick;
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
}

fn selection(line: &mut Vec<u8>, input: &[u8], count: usize) -> Option<Choice> {
    for &ch in input {
        match ch {
            3 | 4 | 26 | 27 => return Some(Choice::Cancelled),
            8 | 127 => {
                line.pop();
            }
            b'\r' | b'\n' => {
                let number = line.iter().fold(0, |n, d| n * 10 + usize::from(d - b'0'));
                return Some(if (1..=count).contains(&number) {
                    Choice::Select(number)
                } else {
                    Choice::Invalid
                });
            }
            b'0'..=b'9' if line.len() < 2 => line.push(ch),
            _ => return Some(Choice::Invalid),
        }
    }
    None
}

#[cfg(unix)]
fn available() -> io::Result<Vec<u8>> {
    use rustix::event::{PollFd, PollFlags, Timespec, poll};
    let stdin = io::stdin();
    let mut fds = [PollFd::new(&stdin, PollFlags::IN)];
    if poll(&mut fds, Some(&Timespec::default()))? == 0 {
        return Ok(Vec::new());
    }
    let mut input = [0u8; 4];
    let n = rustix::io::read(&stdin, &mut input[..])?;
    Ok(if n == 0 { vec![4] } else { input[..n].to_vec() })
}

#[cfg(windows)]
fn available() -> io::Result<Vec<u8>> {
    use std::os::windows::io::AsRawHandle;
    use windows_sys::Win32::System::Console::{
        GetNumberOfConsoleInputEvents, INPUT_RECORD, KEY_EVENT, ReadConsoleInputW,
    };
    let stdin = io::stdin();
    let handle = stdin.as_raw_handle();
    let mut count = 0;
    // SAFETY: stdin owns this console handle for both calls. count is a
    // writable DWORD, and the picker is the sole terminal reader.
    if unsafe { GetNumberOfConsoleInputEvents(handle, &mut count) } == 0 {
        return Err(io::Error::last_os_error());
    }
    let mut input = Vec::new();
    for _ in 0..count.min(32) {
        let mut record = INPUT_RECORD::default();
        let mut read = 0;
        // SAFETY: one INPUT_RECORD and one DWORD are writable for this
        // synchronous call. We consume only events already queued.
        if unsafe { ReadConsoleInputW(handle, &mut record, 1, &mut read) } == 0 {
            return Err(io::Error::last_os_error());
        }
        if read == 0 || u32::from(record.EventType) != KEY_EVENT {
            continue;
        }
        // SAFETY: KEY_EVENT identifies the active union field, and the W
        // variant fills the UnicodeChar member of a key event.
        let (key, ch) = unsafe { (record.Event.KeyEvent, record.Event.KeyEvent.uChar.UnicodeChar) };
        if key.bKeyDown == 0 || ch == 0 {
            continue;
        }
        let byte = u8::try_from(ch).unwrap_or(255);
        input.extend(std::iter::repeat_n(byte, usize::from(key.wRepeatCount.min(3))));
        if matches!(byte, b'\r' | b'\n' | 3 | 4 | 26 | 27) {
            break;
        }
    }
    Ok(input)
}

#[cfg(not(any(unix, windows)))]
fn available() -> io::Result<Vec<u8>> {
    Err(io::ErrorKind::Unsupported.into())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn current_list_only_no_implicit_first_choice() {
        for (s, expected) in [
            ("1\n", Choice::Select(1)),
            ("2\r", Choice::Select(2)),
            ("\n", Choice::Invalid),
            ("0\n", Choice::Invalid),
            ("3\n", Choice::Invalid),
            ("129", Choice::Invalid),
            ("\x04", Choice::Cancelled),
            ("\x1a", Choice::Cancelled),
            ("id", Choice::Invalid),
        ] {
            assert_eq!(selection(&mut Vec::new(), s.as_bytes(), 2), Some(expected));
        }
        let mut line = Vec::new();
        assert_eq!(selection(&mut line, b"3", 32), None);
        assert_eq!(selection(&mut line, b"2\n", 32), Some(Choice::Select(32)));
    }
}
