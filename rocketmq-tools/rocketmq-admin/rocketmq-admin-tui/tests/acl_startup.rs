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

use std::io::Read;
use std::process::Command;
use std::process::Stdio;

#[test]
fn incomplete_acl_is_rejected_before_entering_the_terminal_without_echoing_values() {
    let keys = [
        "ROCKETMQ_ACL_ACCESS_KEY",
        "ROCKETMQ_ACL_SECRET_KEY",
        "ROCKETMQ_ACL_SECURITY_TOKEN",
    ];
    for supplied in keys {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_rocketmq-admin-tui"));
        for name in keys {
            cmd.env_remove(name);
        }
        let mut child = cmd
            .env(supplied, "acl-startup-canary")
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        // A regressed binary may enter the alternate screen and wait for
        // input forever. Its first byte is already a failure.
        let bytes = child.stdout.take().unwrap().read(&mut [0]).unwrap();
        if bytes != 0 {
            let _ = child.kill();
        }
        let output = child.wait_with_output().unwrap();
        assert_eq!(bytes, 0, "unexpected terminal output");
        assert!(!output.status.success());
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(error.contains("ROCKETMQ_ACL_ACCESS_KEY") && error.contains("ROCKETMQ_ACL_SECRET_KEY"));
        assert!(!error.contains("acl-startup-canary"));
    }
}
