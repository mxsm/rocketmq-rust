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

//! Drive the real interactive CLI without depending on the test runner's terminal.

use std::fs::File;
use std::io::{Read, Write};
use std::os::fd::OwnedFd;
use std::process::{ExitStatus, Stdio};
use std::time::Duration;

use rustix::fs::{Mode, OFlags, open};
use rustix::io::{FdFlags, fcntl_setfd, ioctl_fionread};
use rustix::pty::{OpenptFlags, grantpt, openpt, ptsname, unlockpt};
use tokio::process::Command;

pub(crate) fn terminal() -> (File, OwnedFd) {
    let master = openpt(OpenptFlags::RDWR | OpenptFlags::NOCTTY).unwrap();
    fcntl_setfd(&master, FdFlags::CLOEXEC).unwrap();
    grantpt(&master).unwrap();
    unlockpt(&master).unwrap();
    let name = ptsname(&master, Vec::new()).unwrap();
    let slave = open(name, OFlags::RDWR | OFlags::NOCTTY | OFlags::CLOEXEC, Mode::empty()).unwrap();
    (master.into(), slave)
}

pub async fn run_in_terminal(mut command: Command, input: &[u8]) -> (ExitStatus, String) {
    // Separate terminals keep the line discipline's echo out of the captured
    // diagnostics. Queue a single short answer, leaving stdin open for -y.
    let (mut writer, stdin) = terminal();
    let (mut reader, stderr) = terminal();
    writer.write_all(input).unwrap();
    let mut child = command
        .stdin(stdin)
        .stderr(stderr)
        .stdout(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let status = match tokio::time::timeout(Duration::from_secs(15), child.wait()).await {
        Ok(status) => status.unwrap(),
        Err(_) => {
            child.kill().await.unwrap();
            panic!("CLI did not finish in a terminal");
        }
    };
    // The command retains the slave handle. Read only the bytes written by
    // the exited child instead of waiting for an EOF on the terminal.
    let mut bytes = vec![0; ioctl_fionread(&reader).unwrap() as usize];
    reader.read_exact(&mut bytes).unwrap();
    (status, String::from_utf8(bytes).unwrap())
}
