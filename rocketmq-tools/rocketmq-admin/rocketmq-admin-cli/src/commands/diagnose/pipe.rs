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

//! Observe a disconnected reader without writing a probe into a JSON stream.

#[cfg(unix)]
pub(super) fn is_closed() -> bool {
    use rustix::event::{PollFd, PollFlags, Timespec, poll};

    let stdout = std::io::stdout();
    let mut fds = [PollFd::new(&stdout, PollFlags::empty())];
    poll(&mut fds, Some(&Timespec::default())).is_ok()
        && fds[0]
            .revents()
            .intersects(PollFlags::HUP | PollFlags::ERR | PollFlags::NVAL)
}

#[cfg(windows)]
pub(super) fn is_closed() -> bool {
    use std::os::windows::io::AsRawHandle;

    use windows_sys::Wdk::Storage::FileSystem::{
        FILE_PIPE_CLOSING_STATE, FILE_PIPE_DISCONNECTED_STATE, FILE_PIPE_LOCAL_INFORMATION, FilePipeLocalInformation,
        NtQueryInformationFile,
    };
    use windows_sys::Win32::Storage::FileSystem::{FILE_TYPE_PIPE, GetFileType};
    use windows_sys::Win32::System::IO::IO_STATUS_BLOCK;

    let stdout = std::io::stdout();
    let handle = stdout.as_raw_handle();
    // SAFETY: stdout owns the handle for this call. We never close or modify it.
    if unsafe { GetFileType(handle) } != FILE_TYPE_PIPE {
        return false;
    }
    // Unlike PeekNamedPipe, the local-information query works on the write end.
    // Unsupported handles still get a fallible write at the normal output boundary.
    let mut info = FILE_PIPE_LOCAL_INFORMATION::default();
    let mut status = IO_STATUS_BLOCK::default();
    // SAFETY: this synchronous pipe metadata query borrows the live stdout
    // handle and two disjoint writable structures for the duration of the
    // call. The output size and class match FILE_PIPE_LOCAL_INFORMATION.
    let result = unsafe {
        NtQueryInformationFile(
            handle,
            &mut status,
            std::ptr::from_mut(&mut info).cast(),
            std::mem::size_of_val(&info) as u32,
            FilePipeLocalInformation,
        )
    };
    result == 0
        && matches!(
            info.NamedPipeState,
            FILE_PIPE_CLOSING_STATE | FILE_PIPE_DISCONNECTED_STATE
        )
}

#[cfg(not(any(unix, windows)))]
pub(super) fn is_closed() -> bool {
    false
}
