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

//! Own the child and its pipe on the CLI's top-level blocking thread.
//! Only typed settings and fresh, disposable signing material cross this boundary.

use std::env;
use std::io::{self, Write};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use rocketmq_admin_core::core::security::AdminCredentials;
use rocketmq_admin_core::core::supervised_mutation::BrokerMutationConfigState;
use rocketmq_admin_core::named_context::NamedContext;
use rocketmq_admin_core::private_file;
use serde::Deserialize;
use serde_json::json;
use uuid::Uuid;
use zeroize::Zeroizing;

use super::Error;
use super::storage::Slot;

const START: &str = "The local rocketmq-lab worker could not start. Check its version and available loopback ports.";
const INSTALL: &str = "Install the matching rocketmq-lab executable beside rocketmq-rs.";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Ready {
    version: u8,
    nameserver: u16,
    broker: u16,
    ha: u16,
}

impl Ready {
    fn context(&self, slot: &Slot, route: &str) -> Result<(NamedContext, PathBuf), Error> {
        let Self {
            version,
            nameserver,
            broker,
            ha,
        } = *self;
        if version != 1
            || broker <= 1026
            || ha <= 1024
            || nameserver <= 1024
            || ha == 10912
            || ha == nameserver
            || [broker, broker - 2].iter().any(|p| [ha, nameserver].contains(p))
        {
            return Err(Error::Unavailable(START));
        }
        // No hostname, endpoint, context name or credential reference comes from the source.
        let text = format!(
            r#"[contexts.lab]
expected_cluster = "LabCluster"
nameserver = "127.0.0.1:{nameserver}"
route_topic = "{route}"
tls = "disabled"
expected_masters = {{ lab-broker = "127.0.0.1:{broker}" }}
"#
        );
        let path = slot.publish(text.as_bytes()).map_err(|_| Error::Unavailable(START))?;
        let context = NamedContext::load("lab", Some(&path)).map_err(|_| Error::Unavailable(START))?;
        Ok((context, path))
    }
}

pub(super) struct Worker {
    child: Child,
    slot: Slot,
}

impl Worker {
    pub(super) fn start(
        config: Option<BrokerMutationConfigState>,
        signed: bool,
    ) -> Result<(Self, NamedContext, PathBuf, Option<AdminCredentials>), Error> {
        let exe = env::current_exe()
            .map_err(|_| Error::Unavailable(INSTALL))?
            .with_file_name(format!("rocketmq-lab{}", env::consts::EXE_SUFFIX));
        if !exe.is_file() {
            return Err(Error::Unavailable(INSTALL));
        }
        let slot = Slot::allocate()?;
        let mut command = Command::new(exe);
        command
            .arg("--worker")
            .current_dir(&slot.root)
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .env_clear()
            .env("HOME", &slot.root)
            .env("USERPROFILE", &slot.root)
            .env("ROCKETMQ_HOME", &slot.root)
            .env("TMPDIR", &slot.root)
            .env("TMP", &slot.root)
            .env("TEMP", &slot.root)
            .env("ROCKETMQ_SECURITY_PROFILE", "development-insecure-loopback");
        #[cfg(windows)]
        if let Some(root) = env::var_os("SystemRoot") {
            command.env("SystemRoot", root);
        }
        #[cfg(unix)]
        {
            use std::os::unix::process::CommandExt;
            command.process_group(0);
        }
        let credentials = if signed {
            let access = Zeroizing::new(format!("lab{}", Uuid::new_v4().simple()));
            let secret = Zeroizing::new(format!("{}{}", Uuid::new_v4().simple(), Uuid::new_v4().simple()));
            command
                .env("ROCKETMQ_LAB_ACCESS_KEY", access.as_str())
                .env("ROCKETMQ_LAB_SECRET_KEY", secret.as_str());
            Some(
                AdminCredentials::try_new(access.as_str(), secret.as_str(), None)
                    .map_err(|_| Error::Unavailable(START))?,
            )
        } else {
            None
        };
        let broker = config.map(|c| {
            json!({
                "auto_create_topic_enable":c.auto_create_topic_enable,
                "auto_create_subscription_group":c.auto_create_subscription_group,
                "broker_permission":c.broker_permission,
                "default_topic_queue_nums":c.default_topic_queue_nums,
                "message_index_enable":c.message_index_enable,
                "trace_topic_enable":c.trace_topic_enable
            })
        });
        let settings = json!({"version":1,"signed":signed,"broker":broker});
        let child = command.spawn().map_err(|_| Error::Unavailable(INSTALL))?;
        drop(command);
        let mut worker = Self { child, slot };
        writeln!(
            worker.child.stdin.as_mut().ok_or(Error::Unavailable(START))?,
            "{settings}"
        )
        .map_err(|_| Error::Unavailable(START))?;
        let ready = worker.ready()?;
        let route = if config.is_some_and(|c| !c.auto_create_topic_enable) {
            "LabCluster"
        } else {
            "TBW102"
        };
        let (context, file) = ready.context(&worker.slot, route)?;
        Ok((worker, context, file, credentials))
    }

    fn ready(&mut self) -> Result<Ready, Error> {
        let until = Instant::now() + Duration::from_secs(10);
        let path = self.slot.root.join("ready.json");
        loop {
            if self.stopped()? || Instant::now() >= until {
                return Err(Error::Unavailable(START));
            }
            match private_file::read(&path, 512) {
                Ok(text) => return serde_json::from_str(&text).map_err(|_| Error::Unavailable(START)),
                Err(error) if error.kind() == io::ErrorKind::NotFound => std::thread::sleep(Duration::from_millis(5)),
                Err(_) => return Err(Error::Unavailable(START)),
            }
        }
    }

    pub(super) fn announce(&self) -> Result<(), Error> {
        self.slot
            .announce()
            .map_err(|_| Error::Unavailable("Could not publish the private lab context."))
    }

    pub(super) fn stopped(&mut self) -> Result<bool, Error> {
        self.child
            .try_wait()
            .map(|r| r.is_some())
            .map_err(|_| Error::Unavailable("Cannot observe the local worker."))
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        // First close the lifetime pipe. A forced parent exit also closes it.
        drop(self.child.stdin.take());
        let end = Instant::now() + Duration::from_secs(8);
        loop {
            match self.child.try_wait() {
                Ok(Some(_)) => break,
                Ok(None) if Instant::now() < end => std::thread::sleep(Duration::from_millis(5)),
                _ => {
                    let _ = self.child.kill();
                    if self.child.wait().is_err() {
                        return;
                    }
                    break;
                }
            }
        }
        let _ = self.slot.discard();
    }
}
