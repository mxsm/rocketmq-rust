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

//! Read only pending terminal input so cancellation never leaves a blocked reader.
use std::io;

#[cfg(unix)]
pub(crate) fn available() -> io::Result<Vec<u8>> {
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
pub(crate) fn available() -> io::Result<Vec<u8>> {
    use std::os::windows::io::AsRawHandle;
    use windows_sys::Win32::System::Console::{
        GetNumberOfConsoleInputEvents, INPUT_RECORD, KEY_EVENT, ReadConsoleInputW,
    };
    let stdin = io::stdin();
    let handle = stdin.as_raw_handle();
    let mut count = 0;
    // SAFETY: stdin owns this console handle for both calls. count is a
    // writable DWORD, and this prompt is the sole terminal reader.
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
pub(crate) fn available() -> io::Result<Vec<u8>> {
    Err(io::ErrorKind::Unsupported.into())
}
