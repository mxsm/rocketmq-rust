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

//! Run the real entrypoint with isolated profile and credential variables.
#![cfg(any(unix, windows))]

use std::fs;
use std::io::Write;
use std::net::TcpListener;
use std::path::PathBuf;
use std::process::{Output, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use rocketmq_protocol::protocol::{EncodedFrame, RemotingCommand};
use serde_json::json;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::process::Command;
use tokio::time::timeout;

const REFERENCES: &str = r#"
[contexts.east.credentials]
access_key_env = "TUI_CTX_ACCESS"
secret_key_env = "TUI_CTX_SECRET"
security_token_env = "TUI_CTX_TOKEN"
"#;

struct Fixture {
    home: PathBuf,
    path: PathBuf,
    nameserver: TcpListener,
    broker: TcpListener,
}

impl Fixture {
    fn new(signed: bool, tls: &str) -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let home = std::env::temp_dir().join(format!(
            "tui-path-marker-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&home).unwrap();
        let path = home.join(".config/rocketmq/contexts.toml");
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        let nameserver = TcpListener::bind("127.0.0.1:0").unwrap();
        let broker = TcpListener::bind("127.0.0.1:0").unwrap();
        nameserver.set_nonblocking(true).unwrap();
        broker.set_nonblocking(true).unwrap();
        let config = format!(
            r#"[contexts.east]
nameserver = "{}"
expected_cluster = "East"
expected_masters = {{ master = "{}" }}
route_topic = "Orders"
tls = "{tls}"
{}"#,
            nameserver.local_addr().unwrap(),
            broker.local_addr().unwrap(),
            if signed { REFERENCES } else { "" }
        );
        #[cfg(windows)]
        let mut file = rocketmq_admin_core::private_file::windows::create_private(&path).unwrap();
        #[cfg(unix)]
        let mut file = {
            use std::os::unix::fs::OpenOptionsExt;
            fs::OpenOptions::new()
                .create_new(true)
                .write(true)
                .mode(0o600)
                .open(&path)
                .unwrap()
        };
        file.write_all(config.as_bytes()).unwrap();
        Self {
            home,
            path,
            nameserver,
            broker,
        }
    }

    fn command(&self) -> Command {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_rocketmq-admin-tui"));
        cmd.kill_on_drop(true)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .env("HOME", &self.home)
            .env("USERPROFILE", &self.home)
            .env_remove("rocketmq.serialize.type")
            .env_remove("ROCKETMQ_SERIALIZE_TYPE")
            .env("ROCKETMQ_ACL_ACCESS_KEY", "legacy-access-marker")
            .env("ROCKETMQ_ACL_SECRET_KEY", "legacy-secret-marker")
            .env("ROCKETMQ_ACL_SECURITY_TOKEN", "legacy-token-marker")
            .env("TUI_CTX_ACCESS", "selected-access-marker")
            .env("TUI_CTX_SECRET", "selected-secret-marker")
            .env("TUI_CTX_TOKEN", "selected-token-marker");
        cmd
    }

    fn assert_idle(&self) {
        for listener in [&self.nameserver, &self.broker] {
            assert_eq!(listener.accept().unwrap_err().kind(), std::io::ErrorKind::WouldBlock);
        }
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.home);
    }
}

fn rejected(output: Output, hint: &str) {
    assert!(!output.status.success());
    assert!(output.stdout.is_empty(), "entered the terminal before validation");
    let message = String::from_utf8(output.stderr).unwrap();
    assert!(!message.contains("marker") && !message.contains("TUI_CTX_") && !message.contains("127.0.0.1"));
    assert!(message.contains(hint), "missing expected startup diagnostic for {hint}");
}

async fn local_rejection(cmd: &mut Command, hint: &str) {
    rejected(
        timeout(Duration::from_secs(12), cmd.output()).await.unwrap().unwrap(),
        hint,
    );
}

#[tokio::test]
async fn invalid_selections_fail_locally_without_falling_back_or_echoing_inputs() {
    let fixture = Fixture::new(true, "disabled");
    for args in [
        &["--context", "unknown-marker"][..],
        &["--context=east", "--context=other-marker"],
        &["--context", "east", "--context-file", "relative-marker"],
        &["--context", "east", "--context-file"],
        &["--context", "east", "--bogus-marker"],
        &["--context="],
    ] {
        let hint = if args.contains(&"unknown-marker") {
            "Unknown context"
        } else {
            "--context"
        };
        local_rejection(fixture.command().args(args), hint).await;
    }
    local_rejection(
        fixture.command().arg("--context-file").arg(&fixture.path),
        "requires --context",
    )
    .await;
    for key in ["TUI_CTX_ACCESS", "TUI_CTX_SECRET", "TUI_CTX_TOKEN"] {
        local_rejection(
            fixture.command().arg("--context=east").env_remove(key),
            "credential referenced",
        )
        .await;
    }
    fixture.assert_idle();
}

#[cfg(not(feature = "agent-control"))]
#[tokio::test]
async fn agent_session_requires_the_feature_before_context_loading() {
    let fixture = Fixture::new(false, "disabled");
    for args in [
        &["--agent-session"][..],
        &["--agent-session", "demo-marker"],
        &["--context=unknown-marker", "--agent-session=demo-marker"],
    ] {
        local_rejection(fixture.command().args(args), "--features agent-control").await;
    }
    fixture.assert_idle();
}

#[cfg(feature = "agent-control")]
#[tokio::test]
async fn agent_session_requires_a_named_context_and_one_valid_alias_before_discovery() {
    let fixture = Fixture::new(false, "disabled");
    local_rejection(
        fixture.command().arg("--agent-session=demo-marker"),
        "requires --context",
    )
    .await;
    for args in [
        &["--agent-session"][..],
        &["--agent-session="],
        &["--agent-session", "../marker"],
        &["--agent-session=demo-marker", "--agent-session", "other-marker"],
    ] {
        local_rejection(fixture.command().arg("--context=east").args(args), "--agent-session").await;
    }
    local_rejection(
        fixture
            .command()
            .args(["--agent-session=demo-marker", "--context=unknown-marker"]),
        "Unknown context",
    )
    .await;
    fixture.assert_idle();
}

#[tokio::test]
async fn required_tls_checks_capability_and_credentials_before_connection() {
    let tls = Fixture::new(true, "required");
    local_rejection(
        tls.command().args(["--context", "east"]).env_remove("TUI_CTX_SECRET"),
        if cfg!(feature = "tls") {
            "credential referenced"
        } else {
            "requires verified TLS"
        },
    )
    .await;
    tls.assert_idle();
}

#[tokio::test]
#[cfg(feature = "tls")]
async fn required_tls_never_sends_a_plaintext_discovery_to_a_rejecting_peer() {
    let fixture = Fixture::new(true, "required");
    let server = tokio::net::TcpListener::from_std(fixture.nameserver.try_clone().unwrap()).unwrap();
    let mut cmd = fixture.command();
    cmd.args(["--context", "east"]);
    let child = cmd.spawn().unwrap();
    let output = timeout(Duration::from_secs(12), async {
        let (mut stream, _) = server.accept().await.unwrap();
        let mut prefix = [0; 6];
        stream.read_exact(&mut prefix).await.unwrap();
        assert!(
            matches!(prefix, [0x16, 0x03, _, _, _, 0x01]),
            "expected TLS ClientHello"
        );
        drop(stream);
        child.wait_with_output().await.unwrap()
    })
    .await
    .unwrap();
    assert!(!output.status.success());
    assert!(output.stdout.is_empty());
    assert!(!String::from_utf8(output.stderr).unwrap().contains("marker"));
    fixture.assert_idle();
}

#[tokio::test]
async fn non_private_files_are_rejected_before_connection() {
    let fixture = Fixture::new(false, "disabled");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&fixture.path, fs::Permissions::from_mode(0o644)).unwrap();
    }
    #[cfg(windows)]
    assert!(Command::new("icacls.exe")
        .arg(&fixture.path)
        .args(["/grant", "*S-1-1-0:R"])
        .output()
        .await
        .unwrap()
        .status
        .success());
    local_rejection(fixture.command().args(["--context", "east"]), "owner-only").await;
    fixture.assert_idle();
}

#[tokio::test]
async fn discovery_uses_only_selected_credentials_and_stops_before_route_or_broker_reads() {
    for (signed, cluster, code, hint) in [
        (false, "Elsewhere", 0, "expected cluster"),
        (true, "East", 0, "master identities"),
        (true, "East", 16, "Permission denied"),
    ] {
        let fixture = Fixture::new(signed, "disabled");
        let server = tokio::net::TcpListener::from_std(fixture.nameserver.try_clone().unwrap()).unwrap();
        let mut cmd = fixture.command();
        cmd.args(["--context", "east", "--context-file"])
            .arg(&fixture.path)
            .env("HOME", fixture.home.join("absent"))
            .env("USERPROFILE", fixture.home.join("absent"));
        let child = cmd.spawn().unwrap();
        let output = timeout(Duration::from_secs(15), async {
            let (mut peer, _) = server.accept().await.unwrap();
            let mut input = Default::default();
            let request = loop {
                assert_ne!(peer.read_buf(&mut input).await.unwrap(), 0);
                if let Some(request) = RemotingCommand::decode_with_max_frame_bytes(&mut input, 64 * 1024).unwrap() {
                    break request;
                }
            };
            assert_eq!(request.code(), 106);
            let field = |name: &str| request.ext_fields()?.get(name).map(|v| v.as_str());
            assert_eq!(field("Signature").is_some(), signed);
            assert_eq!(field("AccessKey"), signed.then_some("selected-access-marker"));
            assert_eq!(field("SecurityToken"), signed.then_some("selected-token-marker"));
            let body = json!({
                "clusterAddrTable": { (cluster): ["master"] },
                "brokerAddrTable": {"master": {"cluster": cluster, "brokerName": "master",
                     "brokerAddrs": {"0": fixture.nameserver.local_addr().unwrap().to_string()}, "enableActingMaster": false}}
            });
            let reply = RemotingCommand::create_response_command_with_code(code)
                .set_opaque(request.opaque()).set_remark("backend-marker")
                .set_body(serde_json::to_vec(&body).unwrap());
            peer.write_all(&EncodedFrame::from_command(reply).unwrap().into_bytes()).await.unwrap();
            let output = child.wait_with_output().await.unwrap();
            assert!(input.is_empty());
            assert_eq!(peer.read(&mut [0u8]).await.unwrap(), 0);
            output
        }).await.unwrap();
        rejected(output, hint);
        fixture.assert_idle();
    }
}
