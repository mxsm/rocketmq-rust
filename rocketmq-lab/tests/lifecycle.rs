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

//! Exercise the private protocol over a real child pipe with no shared user state.
use std::fs::{self, File, TryLockError};
use std::io::Write;
use std::net::{Ipv4Addr, TcpStream};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::thread::sleep;
use std::time::{Duration, Instant};

use serde::Deserialize;
use tempfile::TempDir;

const MARK: &[u8] = b"rocketmq-lab-v1";
const START: &[u8] = b"{\"version\":1,\"signed\":false,\"broker\":null}\n";

struct Slot {
    lease: File,
    root: TempDir,
}

impl Slot {
    fn new() -> Self {
        let root = tempfile::tempdir().unwrap();
        let marker = root.path().join(".lease");
        #[cfg(not(windows))]
        let mut lease = File::create_new(marker).unwrap();
        #[cfg(windows)]
        let mut lease = rocketmq_admin_core::private_file::windows::create_private_stream(&marker).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(root.path(), fs::Permissions::from_mode(0o700)).unwrap();
            lease.set_permissions(fs::Permissions::from_mode(0o600)).unwrap();
        }
        lease.try_lock().unwrap();
        lease.write_all(MARK).unwrap();
        Self { lease, root }
    }

    fn worker(&self) -> Command {
        let root = self.root.path();
        let mut command = Command::new(env!("CARGO_BIN_EXE_rocketmq-lab"));
        command
            .arg("--worker")
            .current_dir(root)
            .env_clear()
            .env("ROCKETMQ_SECURITY_PROFILE", "development-insecure-loopback")
            .stdout(Stdio::null())
            .stdin(Stdio::piped());
        for key in ["HOME", "ROCKETMQ_HOME", "USERPROFILE", "TMPDIR", "TEMP", "TMP"] {
            command.env(key, root);
        }
        #[cfg(windows)]
        if let Some(system) = std::env::var_os("SystemRoot") {
            command.env("SystemRoot", system);
        }
        command
    }
}

struct Worker(Child);

impl Worker {
    fn stop(&mut self) -> ExitStatus {
        drop(self.0.stdin.take());
        let deadline = Instant::now() + Duration::from_secs(3);
        loop {
            if let Some(status) = self.0.try_wait().unwrap() {
                return status;
            }
            assert!(Instant::now() < deadline, "worker outlived its pipe");
            sleep(Duration::from_millis(10));
        }
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Ready {
    version: u8,
    nameserver: u16,
    broker: u16,
    ha: u16,
}

#[test]
fn real_worker_binds_loopback_and_dies_on_pipe_eof() {
    let slot = Slot::new();
    let mut worker = Worker(slot.worker().spawn().unwrap());
    worker.0.stdin.as_mut().unwrap().write_all(START).unwrap();
    let root = slot.root.path();
    let path = root.join("ready.json");
    let deadline = Instant::now() + Duration::from_secs(10);
    while !path.exists() {
        assert!(worker.0.try_wait().unwrap().is_none(), "worker exited before readiness");
        assert!(Instant::now() < deadline, "worker did not become ready");
        sleep(Duration::from_millis(10));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        for file in [&path, &root.join(".worker")] {
            assert_eq!(file.metadata().unwrap().permissions().mode() & 0o077, 0);
        }
    }
    let ready: Ready = serde_json::from_slice(&fs::read(path).unwrap()).unwrap();
    assert_eq!(ready.version, 1);
    assert!(!root.join(".ready.tmp").exists() && !root.join("plain_acl.yml").exists());
    let lock = File::open(root.join(".worker")).unwrap();
    assert!(matches!(lock.try_lock(), Err(TryLockError::WouldBlock)));
    let ports = [ready.nameserver, ready.broker, ready.broker - 2, ready.ha];
    let connect = |port| TcpStream::connect_timeout(&(Ipv4Addr::LOCALHOST, port).into(), Duration::from_millis(500));
    for port in ports {
        assert!(connect(port).is_ok(), "expected a loopback listener on port {port}");
        // A wildcard socket also accepts connections at 127.0.0.1. On Linux,
        // it prevents a second bind to another address on the loopback subnet.
        #[cfg(target_os = "linux")]
        assert!(
            std::net::TcpListener::bind((Ipv4Addr::new(127, 0, 0, 2), port)).is_ok(),
            "port {port} also covers another loopback address"
        );
    }
    assert!(worker.stop().success());
    lock.try_lock().unwrap();
    for port in ports {
        assert!(connect(port).is_err(), "listener survived the worker on port {port}");
    }
}

#[test]
fn no_session_claim_without_a_live_lease_or_on_reused_data() {
    for reused in [true, false] {
        let slot = Slot::new();
        if reused {
            fs::create_dir(slot.root.path().join("store")).unwrap();
        } else {
            slot.lease.unlock().unwrap();
        }
        let mut worker = Worker(slot.worker().spawn().unwrap());
        assert!(!worker.stop().success());
        assert!(!slot.root.path().join(".worker").exists());
        assert!(!slot.root.path().join("ready.json").exists());
    }
}

#[test]
fn signed_worker_rejects_invalid_local_material_before_creating_a_store() {
    let slot = Slot::new();
    let mut worker = Worker(
        slot.worker()
            .env("ROCKETMQ_LAB_ACCESS_KEY", "lab\ninvalid")
            .env("ROCKETMQ_LAB_SECRET_KEY", "0".repeat(64))
            .spawn()
            .unwrap(),
    );
    worker
        .0
        .stdin
        .as_mut()
        .unwrap()
        .write_all(b"{\"version\":1,\"signed\":true,\"broker\":null}\n")
        .unwrap();
    assert!(!worker.stop().success());
    for name in ["store", "plain_acl.yml", "ready.json"] {
        assert!(!slot.root.path().join(name).exists());
    }
}
