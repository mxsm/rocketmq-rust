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

// With all workspace features enabled, the client shutdown future exceeds rustc's default query depth.
#![recursion_limit = "256"]

use std::fs;
use std::path::PathBuf;
use std::process::{Command, Output};
use std::sync::atomic::{AtomicUsize, Ordering};

#[path = "context/inspect.rs"]
mod inspect;
#[path = "context/lag.rs"]
mod lag;
#[path = "context/log_level.rs"]
mod log_level;
#[path = "context/loopback.rs"]
mod loopback;
#[path = "context/object_queries.rs"]
mod object_queries;
#[path = "context/plan.rs"]
mod plan;
#[path = "context/poll.rs"]
mod poll;
#[path = "context/query_cost.rs"]
mod query_cost;
#[path = "context/record.rs"]
mod record;
#[path = "context/snapshot.rs"]
mod snapshot;
#[path = "context/target.rs"]
mod target;
#[path = "context/watch.rs"]
mod watch;
#[path = "context/why.rs"]
mod why;

const REFERENCES: &str = r#"
[contexts.east-test.credentials]
access_key_env = "DOCTOR_TEST_ACCESS"
secret_key_env = "DOCTOR_TEST_SECRET"
security_token_env = "DOCTOR_TEST_TOKEN"
"#;

fn settings(ns: &str, a: &str, b: &str) -> String {
    format!(
        r#"[contexts.east-test]
expected_cluster = "EastTestCluster"
nameserver = "{ns}"
route_topic = "Orders"
tls = "disabled"
expected_masters = {{ broker-a = "{a}", broker-b = "{b}" }}
"#
    )
}

fn example() -> String {
    settings(
        "ns-a.example.test:9876",
        "broker-a.example.test:10911",
        "broker-b.example.test:10911",
    )
}

struct Fixture {
    home: PathBuf,
    file: PathBuf,
}

impl Fixture {
    fn new(contents: &str) -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let home = std::env::temp_dir().join(format!(
            "admin context {} {} 环境",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&home).unwrap();
        let file = home.join(".config/rocketmq/contexts.toml");
        fs::create_dir_all(file.parent().unwrap()).unwrap();
        fs::write(&file, contents).unwrap();
        let fixture = Self { home, file };
        fixture.private();
        fixture
    }

    #[cfg(unix)]
    fn private(&self) {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&self.file, fs::Permissions::from_mode(0o600)).unwrap();
    }

    #[cfg(windows)]
    fn private(&self) {
        let output = Command::new("whoami.exe")
            .args(["/user", "/fo", "csv", "/nh"])
            .output()
            .unwrap();
        assert!(output.status.success());
        let text = String::from_utf8_lossy(&output.stdout);
        let sid = text.trim().rsplit(',').next().unwrap().trim_matches('"');
        assert!(sid.starts_with("S-1-"));
        self.permissions(&["/inheritance:r", "/grant:r", &format!("*{sid}:F")]);
    }

    #[cfg(windows)]
    fn permissions(&self, args: &[&str]) {
        let output = Command::new("icacls.exe").arg(&self.file).args(args).output().unwrap();
        assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    }

    fn command(&self, args: &[&str]) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_rocketmq-admin-cli"));
        command
            .args(args)
            .env("USERPROFILE", &self.home)
            .env("HOME", &self.home)
            .env_remove("rocketmq.serialize.type")
            .env_remove("ROCKETMQ_SERIALIZE_TYPE")
            .env("ROCKETMQ_ACL_ACCESS_KEY", "legacy-secret-marker")
            .env_remove("ROCKETMQ_ACL_SECRET_KEY")
            .env_remove("DOCTOR_TEST_ACCESS")
            .env_remove("DOCTOR_TEST_SECRET")
            .env_remove("DOCTOR_TEST_TOKEN");
        command
    }

    fn show(&self) -> Command {
        let mut command = self.command(&["context", "show", "--context", "east-test"]);
        command.env("rocketmq.serialize.type", "broken-remote");
        command
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.file);
        let _ = fs::remove_dir(self.home.join(".config/rocketmq"));
        let _ = fs::remove_dir(self.home.join(".config"));
        let _ = fs::remove_dir(&self.home);
    }
}

fn verify(output: Output, code: i32) -> String {
    let stdout = String::from_utf8(output.stdout).unwrap();
    let stderr = String::from_utf8(output.stderr).unwrap();
    for forbidden in ["secret-marker", "DOCTOR_TEST_", "broken-remote", "panicked"] {
        assert!(!stdout.contains(forbidden) && !stderr.contains(forbidden));
    }
    assert_eq!(output.status.code(), Some(code), "{stdout}\n{stderr}");
    stdout
}

#[test]
fn context_and_doctor_are_explicit_local_help_paths() {
    for args in [&["context", "show", "--help"][..], &["doctor", "--help"]] {
        let output = Command::new(env!("CARGO_BIN_EXE_rocketmq-admin-cli"))
            .args(args)
            .env("rocketmq.serialize.type", "invalid")
            .env("ROCKETMQ_ACL_ACCESS_KEY", "secret-marker")
            .env_remove("ROCKETMQ_ACL_SECRET_KEY")
            .output()
            .unwrap();
        assert!(output.status.success(), "{args:?}");
        assert!(String::from_utf8_lossy(&output.stdout).contains("--context"));
    }
}

#[test]
fn show_is_local_and_reports_configured_references_without_fetching_values() {
    let file = Fixture::new(&(example().replace("disabled", "required") + REFERENCES));
    let text = verify(file.show().output().unwrap(), 0);
    for expected in [
        "east-test",
        "EastTestCluster",
        "ns-a.example.test:9876",
        "contexts.toml",
        "Required",
        "not checked",
        "No network access",
    ] {
        assert!(text.contains(expected), "{text}");
    }
    let explicit = verify(file.show().arg("--context-file").arg(&file.file).output().unwrap(), 0);
    assert!(explicit.contains("Explicit --context-file"));
}

#[test]
fn doctor_requires_its_own_credentials_and_does_not_fall_back_to_legacy_acl() {
    let file = Fixture::new(&(example() + REFERENCES));
    for value in [None, Some(" ")] {
        let mut command = file.command(&["doctor", "--context", "east-test", "--verbose"]);
        command
            .env("ROCKETMQ_ACL_SECRET_KEY", "legacy-secret-marker")
            .env("DOCTOR_TEST_ACCESS", "access-secret-marker")
            .env("DOCTOR_TEST_SECRET", "auth-secret-marker");
        if let Some(value) = value {
            command.env("DOCTOR_TEST_TOKEN", value);
        }
        let text = verify(command.output().unwrap(), 64);
        assert!(text.contains("missing, blank") && text.contains("0 of 4 attempted"));
    }
}

#[cfg(not(feature = "tls"))]
#[test]
fn mandatory_tls_never_falls_back_to_plaintext() {
    let file = Fixture::new(&example().replace("disabled", "required"));
    let text = verify(
        file.command(&["doctor", "--context", "east-test"]).output().unwrap(),
        64,
    );
    assert!(text.contains("--features tls") && text.contains("0 of 4 attempted"));
}

#[test]
fn reject_invalid_files_names_address_overrides_and_raw_credentials() {
    let file = Fixture::new(&example());
    for args in [
        &["context", "show"][..],
        &["doctor", "--context", "secret-marker"],
        &["-n", "secret-marker", "doctor", "--context", "east-test"],
        &["doctor", "--context", "east-test", "-n", "secret-marker"],
        &[
            "context",
            "show",
            "--context",
            "east-test",
            "--namesrvAddr",
            "secret-marker",
        ],
        &[
            "context",
            "show",
            "--context",
            "east-test",
            "--context",
            "secret-marker",
        ],
    ] {
        assert!(verify(file.command(args).arg("--verbose").output().unwrap(), 64).is_empty());
    }
    for text in [
        example() + &example(),
        example() + &example().replace("east-test", "EAST-TEST"),
        example().replace("EastTestCluster", "secret-marker\\n"),
        example().replace("disabled", "optional"),
        example().replace("ns-a.example.test:9876", "ns-a.example.test:9876;secret-marker"),
        example().replace("broker-a.example.test", "broker-b.example.test"),
        example() + "secret_key = 'secret-marker'",
        example() + &REFERENCES.replace("DOCTOR_TEST_SECRET", "secret-marker"),
        example() + &REFERENCES.replace("DOCTOR_TEST_SECRET", "DOCTOR_TEST_ACCESS"),
        example() + "[contexts.east-test.credentials]\naccess_key_env = 'DOCTOR_TEST_ACCESS'",
        example() + &" ".repeat(65536),
    ] {
        fs::write(&file.file, text).unwrap();
        assert!(verify(file.show().arg("--verbose").output().unwrap(), 64).is_empty());
    }
}

#[test]
fn reject_nonprivate_configuration() {
    let file = Fixture::new(&example());
    #[cfg(windows)]
    file.permissions(&["/grant", "*S-1-1-0:R"]);
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&file.file, fs::Permissions::from_mode(0o644)).unwrap();
    }
    assert!(verify(file.show().output().unwrap(), 64).is_empty());
}

#[cfg(unix)]
#[test]
fn reject_symbolic_link_to_a_private_configuration() {
    let fixture = Fixture::new(&example());
    let link = fixture.home.join("link.toml");
    std::os::unix::fs::symlink(&fixture.file, &link).unwrap();
    let output = fixture.show().arg("--context-file").arg(&link).output().unwrap();
    fs::remove_file(link).unwrap();
    assert!(verify(output, 64).is_empty());
}

fn machine(output: Output, code: i32) -> serde_json::Value {
    assert!(output.stderr.is_empty(), "{output:?}");
    let text = verify(output, code);
    for forbidden in ["127.0.0.1", "example.test", "contexts.toml", ".config", "\u{1b}"] {
        assert!(!text.contains(forbidden));
    }
    let value: serde_json::Value = serde_json::from_str(&text).unwrap();
    assert_eq!(value["exitCode"], code);
    assert_eq!(value["schema"], "rocketmq.admin/v1");
    value
}

#[test]
fn a_global_address_cannot_override_a_named_context_in_json_mode() {
    let file = Fixture::new("secret-marker = 1");
    for args in [
        &["--namesrvAddr=secret-marker", "doctor", "--context", "east-test"][..],
        &["context", "show", "--context", "east-test", "-n", "secret-marker"],
    ] {
        let value = machine(file.command(args).arg("--output=json").output().unwrap(), 64);
        assert_eq!(value["failures"][0]["stage"], "options");
        assert!(value["data"].is_null());
    }
}

#[test]
fn json_context_and_preflight_failures_do_not_expose_input() {
    let file = Fixture::new(&(example() + REFERENCES));
    let local = machine(
        file.show()
            .arg("--context-file")
            .arg(&file.file)
            .arg("--output=json")
            .output()
            .unwrap(),
        0,
    );
    assert_eq!(local["operation"], "context.show");
    assert_eq!(local["scope"]["context"], "east-test");
    assert_eq!(local["data"]["source"], "explicit");
    assert_eq!(local["data"]["environmentReferencesConfigured"], true);
    assert!(local["coverage"]["observedSources"].is_null());
    let args = ["doctor", "--context", "east-test", "--output=json", "--verbose"];
    let missing = machine(file.command(&args).output().unwrap(), 64);
    assert_eq!(missing["failures"][0]["stage"], "credentials");
    assert_eq!(missing["data"]["attempted"], 0);
    let runtime = machine(
        file.command(&args)
            .env("rocketmq.serialize.type", "broken-remote")
            .output()
            .unwrap(),
        64,
    );
    assert_eq!(runtime["failures"][0]["stage"], "remoting");
    fs::write(&file.file, "secret-marker = \"secret-marker\"").unwrap();
    for mut command in [file.show(), file.command(&args[..3])] {
        let invalid = machine(command.arg("--output=json").output().unwrap(), 64);
        assert_eq!(invalid["failures"][0]["stage"], "context");
        assert!(invalid["data"].is_null());
        assert!(invalid["coverage"]["expectedSources"].is_null());
    }
}

#[test]
fn why_explains_skipped_reads_and_write_access_on_a_narrow_terminal() {
    let file = Fixture::new(&(example() + REFERENCES));
    let show = verify(file.show().env("COLUMNS", "48").arg("--why").output().unwrap(), 0);
    assert!(show.contains("Why") && show.contains("skipped"));
    let doctor = verify(
        file.command(&["doctor", "--context", "east-test", "--why"])
            .env("COLUMNS", "48")
            .output()
            .unwrap(),
        64,
    );
    assert!(doctor.contains("Skipped") && doctor.contains("Write access") && doctor.contains("NOT TESTED"));
    assert!(
        show.lines()
            .chain(doctor.lines())
            .all(|line| line.chars().count() <= 48)
    );
}
