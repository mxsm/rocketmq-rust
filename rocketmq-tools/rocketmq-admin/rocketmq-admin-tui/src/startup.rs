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

//! Resolve a single source of credentials before entering terminal mode.
use std::ffi::{OsStr, OsString};
use std::path::PathBuf;
use std::sync::Arc;

use rocketmq_admin_core::core::security::AdminCredentials;
use rocketmq_admin_core::named_context::{ContextLoadError, ContextOpenError, NamedContext};
use rocketmq_admin_core::read_client_adapter::{ClientRuntime, DoctorStatus};
use rocketmq_runtime::TaskKind;
use tokio::sync::oneshot;

use crate::admin_facade::TuiAdminFacade;

#[cfg(not(feature = "agent-control"))]
pub(crate) const USAGE: &str = "Usage: rocketmq-admin-tui [--context NAME [--context-file ABSOLUTE_PATH]]";
#[cfg(feature = "agent-control")]
pub(crate) const USAGE: &str =
    "Usage: rocketmq-admin-tui [--context NAME [--context-file ABSOLUTE_PATH] [--agent-session ALIAS [--agent-proposal-trial]]]";

#[derive(Debug)]
pub(crate) enum StartupError {
    Usage,
    MissingContext(&'static str),
    #[cfg(not(feature = "agent-control"))]
    AgentUnavailable,
    #[cfg(feature = "agent-control")]
    InvalidAlias,
    RelativePath,
    Acl(Option<&'static str>),
    File(ContextLoadError),
    TlsRequired,
    Session(ContextOpenError),
    VerificationStopped,
    ClusterMismatch,
    MasterMismatch,
    Denied,
    Timeout,
    Unavailable,
    Unverified,
}

impl std::fmt::Display for StartupError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Usage => USAGE,
            Self::MissingContext(option) => return write!(f, "{option} requires --context NAME."),
            #[cfg(not(feature = "agent-control"))]
            Self::AgentUnavailable => "--agent-session requires a TUI built with --features agent-control.",
            #[cfg(feature = "agent-control")]
            Self::InvalidAlias => "--agent-session requires 1-64 ASCII letters, digits, dots, dashes or underscores. \
                                   Start with a letter or digit.",
            Self::RelativePath => "--context-file requires an absolute path.",
            Self::Acl(Some("acl")) => "ROCKETMQ_ACL_ACCESS_KEY and ROCKETMQ_ACL_SECRET_KEY must be supplied together. ROCKETMQ_ACL_SECURITY_TOKEN is optional.",
            Self::Acl(Some(name)) => return write!(f, "{name} must contain valid Unicode"),
            Self::Acl(None) => "Invalid ACL credentials",
            Self::File(error) => return error.fmt(f),
            Self::TlsRequired => "The selected context requires verified TLS. Rebuild the TUI with --features tls.",
            Self::Session(error) => return error.fmt(f),
            Self::VerificationStopped => "Context verification stopped.",
            Self::ClusterMismatch => "The NameServer did not report the expected cluster.",
            Self::MasterMismatch => "The discovered master identities or addresses do not match the selected context.",
            Self::Denied => "Permission denied while checking the selected cluster.",
            Self::Timeout => "The context NameServer check timed out.",
            Self::Unavailable => "Could not read the selected cluster from the NameServer.",
            Self::Unverified => "Could not verify the selected cluster identity.",
        })
    }
}

impl std::error::Error for StartupError {}

type StartupResult<T> = Result<T, StartupError>;

pub(crate) enum Startup {
    Environment(Option<AdminCredentials>),
    Named {
        target: NamedContext,
        #[cfg(feature = "agent-control")]
        agent_session: Option<String>,
        #[cfg(feature = "agent-control")]
        proposal_trial: bool,
    },
}

impl Startup {
    /// File I/O runs on the startup thread, before a runtime or terminal exists.
    pub(crate) fn load(mut args: impl Iterator<Item = OsString>) -> StartupResult<Option<Self>> {
        let Some(first) = args.next() else {
            let credentials = AdminCredentials::from_environment().map_err(|error| StartupError::Acl(error.field()))?;
            return Ok(Some(Self::Environment(credentials)));
        };
        if first == "--help" || first == "-h" {
            if args.next().is_some() {
                return Err(StartupError::Usage);
            }
            return Ok(None);
        }
        let selected = selection(std::iter::once(first).chain(args))?;
        let target = NamedContext::load(&selected.name, selected.file.as_deref()).map_err(StartupError::File)?;
        if target.requires_tls() && !cfg!(feature = "tls") {
            return Err(StartupError::TlsRequired);
        }
        Ok(Some(Self::Named {
            target,
            #[cfg(feature = "agent-control")]
            agent_session: selected.agent_session,
            #[cfg(feature = "agent-control")]
            proposal_trial: selected.proposal_trial,
        }))
    }

    #[cfg(feature = "agent-control")]
    pub(crate) fn agent_session(&self) -> Option<&str> {
        match self {
            Self::Environment(_) => None,
            Self::Named { agent_session, .. } => agent_session.as_deref(),
        }
    }

    #[cfg(feature = "agent-control")]
    pub(crate) fn proposal_trial(&self) -> bool {
        matches!(
            self,
            Self::Named {
                proposal_trial: true,
                ..
            }
        )
    }

    pub(crate) async fn connect(self, runtime: Arc<ClientRuntime>) -> StartupResult<TuiAdminFacade> {
        let target = match self {
            Self::Environment(credentials) => return Ok(TuiAdminFacade::new(runtime).with_credentials(credentials)),
            Self::Named { target, .. } => target,
        };
        // Keep the deep SDK call graph on the runtime's larger worker stack.
        // The parent client owns the task and drains it even on startup failure.
        let (send, result) = oneshot::channel();
        let client = runtime.clone();
        runtime
            .service_context()
            .task_group()
            .spawn("admin-context-identity", TaskKind::Worker, async move {
                let _ = send.send(verify(target, client).await);
            })
            .map_err(|_| StartupError::VerificationStopped)?;
        result.await.map_err(|_| StartupError::VerificationStopped)?
    }
}

fn split_option(arg: &OsStr) -> StartupResult<(&str, Option<&OsStr>)> {
    // Only the option name needs to be Unicode. Keep paths byte-for-byte
    // equivalent between --context-file=PATH and --context-file PATH.
    #[cfg(unix)]
    {
        use std::os::unix::ffi::OsStrExt;
        let mut parts = arg.as_bytes().splitn(2, |&b| b == b'=');
        let key = std::str::from_utf8(parts.next().ok_or(StartupError::Usage)?).map_err(|_| StartupError::Usage)?;
        Ok((key, parts.next().map(OsStr::from_bytes)))
    }
    #[cfg(not(unix))]
    {
        let flag = arg.to_str().ok_or(StartupError::Usage)?;
        Ok(match flag.split_once('=') {
            Some((key, value)) => (key, Some(OsStr::new(value))),
            None => (flag, None),
        })
    }
}

struct Selection {
    name: String,
    file: Option<PathBuf>,
    #[cfg(feature = "agent-control")]
    agent_session: Option<String>,
    #[cfg(feature = "agent-control")]
    proposal_trial: bool,
}

fn selection(mut args: impl Iterator<Item = OsString>) -> StartupResult<Selection> {
    let mut name = None;
    let mut file = None;
    #[cfg(feature = "agent-control")]
    let mut agent_session = None;
    #[cfg(feature = "agent-control")]
    let mut proposal_trial = false;
    while let Some(arg) = args.next() {
        let (key, inline) = split_option(&arg)?;
        #[cfg(not(feature = "agent-control"))]
        if matches!(key, "--agent-session" | "--agent-proposal-trial") {
            return Err(StartupError::AgentUnavailable);
        }
        #[cfg(feature = "agent-control")]
        if key == "--agent-proposal-trial" {
            if inline.is_some() || proposal_trial {
                return Err(StartupError::Usage);
            }
            proposal_trial = true;
            continue;
        }
        let value = inline
            .map(OsStr::to_owned)
            .or_else(|| args.next())
            .filter(|value| !value.is_empty())
            .ok_or(StartupError::Usage)?;
        match key {
            "--context" if name.is_none() => {
                let value = value.into_string().map_err(|_| StartupError::Usage)?;
                if value.starts_with('-') || value.trim().is_empty() {
                    return Err(StartupError::Usage);
                }
                name = Some(value);
            }
            "--context-file" if file.is_none() => {
                let path = PathBuf::from(value);
                if !path.is_absolute() {
                    return Err(StartupError::RelativePath);
                }
                file = Some(path);
            }
            #[cfg(feature = "agent-control")]
            "--agent-session" if agent_session.is_none() => {
                let alias = value.into_string().map_err(|_| StartupError::InvalidAlias)?;
                if !rocketmq_tui_transport::valid_alias(&alias) {
                    return Err(StartupError::InvalidAlias);
                }
                agent_session = Some(alias);
            }
            _ => return Err(StartupError::Usage),
        }
    }
    #[cfg(feature = "agent-control")]
    if proposal_trial && agent_session.is_none() {
        return Err(StartupError::Usage);
    }
    #[cfg(feature = "agent-control")]
    if agent_session.is_some() && name.is_none() {
        return Err(StartupError::MissingContext("--agent-session"));
    }
    Ok(Selection {
        name: name.ok_or(StartupError::MissingContext("--context-file"))?,
        file,
        #[cfg(feature = "agent-control")]
        agent_session,
        #[cfg(feature = "agent-control")]
        proposal_trial,
    })
}

async fn verify(target: NamedContext, runtime: Arc<ClientRuntime>) -> StartupResult<TuiAdminFacade> {
    let (mut session, credentials) = target.open(runtime.clone()).await.map_err(StartupError::Session)?;
    let result = session.check_context_identity(target.request()).await;
    session.shutdown().await;
    match result.map_err(|_| StartupError::Unverified)? {
        DoctorStatus::Passed => Ok(TuiAdminFacade::new(runtime).with_verified_context(&target, credentials)),
        DoctorStatus::ClusterMismatch => Err(StartupError::ClusterMismatch),
        DoctorStatus::MasterMissing | DoctorStatus::UnexpectedMaster | DoctorStatus::Duplicate => {
            Err(StartupError::MasterMismatch)
        }
        DoctorStatus::Denied => Err(StartupError::Denied),
        DoctorStatus::Timeout | DoctorStatus::DeadlineSkipped => Err(StartupError::Timeout),
        DoctorStatus::Unavailable => Err(StartupError::Unavailable),
        DoctorStatus::NotChecked
        | DoctorStatus::Interrupted
        | DoctorStatus::InvalidEvidence
        | DoctorStatus::RouteMissing
        | DoctorStatus::RouteMismatch
        | DoctorStatus::BudgetExhausted => Err(StartupError::Unverified),
    }
}

#[cfg(all(test, unix))]
#[test]
fn context_file_preserves_non_unicode_paths_in_both_argument_forms() {
    use std::os::unix::ffi::OsStringExt;

    let path = OsString::from_vec(b"/private/\xff.toml".to_vec());
    let mut joined = OsString::from("--context-file=");
    joined.push(&path);
    for args in [
        vec![OsString::from("--context=east"), joined],
        vec![OsString::from("--context=east"), "--context-file".into(), path.clone()],
    ] {
        let selected = selection(args.into_iter()).unwrap();
        assert_eq!(selected.name, "east");
        assert_eq!(selected.file.as_deref(), Some(std::path::Path::new(&path)));
    }
}

#[cfg(all(test, feature = "agent-control"))]
#[test]
fn agent_session_is_opt_in_and_independent_of_the_context_name() {
    assert_eq!(Startup::Environment(None).agent_session(), None);
    let select = |args: &[&str]| selection(args.iter().copied().map(OsString::from)).unwrap();
    assert_eq!(select(&["--context=east"]).agent_session, None);
    for args in [
        &["--context=east", "--agent-session", "demo-2"][..],
        &["--agent-session=demo-2", "--context", "east"],
    ] {
        let selected = select(args);
        assert_eq!(selected.name, "east");
        assert_eq!(selected.agent_session.as_deref(), Some("demo-2"));
    }
}

#[test]
fn proposal_trial_requires_one_bare_flag_and_an_enabled_session() {
    let parse = |text: &str| selection(text.split_ascii_whitespace().map(OsString::from));
    for args in [
        "--context east --agent-proposal-trial",
        "--context east --agent-session demo --agent-proposal-trial=false",
        "--agent-proposal-trial --context east --agent-session demo --agent-proposal-trial",
    ] {
        assert!(parse(args).is_err());
    }
    let trial = parse("--agent-proposal-trial --context east --agent-session demo");
    #[cfg(not(feature = "agent-control"))]
    assert!(matches!(trial, Err(StartupError::AgentUnavailable)));
    #[cfg(feature = "agent-control")]
    {
        assert!(trial.unwrap().proposal_trial);
        assert!(!parse("--context east --agent-session demo").unwrap().proposal_trial);
    }
}
