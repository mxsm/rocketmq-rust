// Copyright 2023 The RocketMQ Rust Authors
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

//! Shared process boundary for the two Admin CLI executables.

use std::ffi::{OsStr, OsString};
use std::io::Write;

use clap::error::{ContextKind, ContextValue, ErrorKind};
use rocketmq_error::Error as CanonicalError;
use rocketmq_error::ErrorContext;
use rocketmq_error::Result as CanonicalResult;
use rocketmq_error::fields;
use rocketmq_error::{CliExitCode, CliVerbosity};
use rocketmq_runtime::RuntimeConfig;

use crate::rocketmq_cli::{RocketMQCli, flat, render_cli_error};

mod preview;

const CLI_RUNTIME_STACK_SIZE: usize = 16 * 1024 * 1024;

enum Entry {
    Admin,
    Preview,
}

enum Refusal {
    InvalidReplay,
    InvalidCeiling,
    Denied,
}

impl Refusal {
    fn render(self, args: &[OsString]) -> i32 {
        let (code, reason) = match self {
            Self::InvalidReplay => (CliExitCode::USAGE, "Use --at only with get, ls, refs, why or diff."),
            Self::InvalidCeiling => (CliExitCode::USAGE, "ROCKETMQ_ADMIN_CEILING must be read when set."),
            Self::Denied => (
                CliExitCode::PERMISSION,
                "ROCKETMQ_ADMIN_CEILING=read only permits rocketmq-rs read commands.",
            ),
        };
        if is_preview(args) {
            // Completion stdout contains only candidates, even on a configuration error.
            if args.get(1).is_some_and(|arg| arg == "__complete") {
                return code.as_i32();
            }
            if crate::next::wants_json(&args[1..]) {
                return crate::next::denied(code.as_i32(), reason);
            }
        }
        let _ = writeln!(std::io::stderr().lock(), "ERROR  {reason}");
        code.as_i32()
    }
}

fn is_preview(args: &[OsString]) -> bool {
    args.first()
        .is_some_and(|program| flat::invoked_as(program, "rocketmq-rs"))
}

pub(crate) fn requests_flag(arguments: &[OsString], flag: &str) -> bool {
    arguments.iter().any(|arg| {
        arg.as_encoded_bytes()
            .strip_prefix(flag.as_bytes())
            .is_some_and(|suffix| suffix.is_empty() || suffix.starts_with(b"="))
    })
}

fn read_command(arguments: &[OsString]) -> bool {
    let Some(first) = arguments.first() else {
        return true; // The bare preview prints help.
    };
    if is_release_version(arguments) {
        return true;
    }
    match first.to_str() {
        Some("ls" | "get" | "refs" | "why" | "diff" | "wait" | "record" | "tail" | "--show-target") => true,
        // Both lab forms start services and seed a local Broker. Keep only
        // the exact help request and ordinary set previews under the ceiling.
        Some("lab") => arguments.len() == 2 && (arguments[1] == "--help" || arguments[1] == "-h"),
        // Refuse execution requests before parsing, in any argument position.
        Some("set") => !requests_flag(arguments, "--apply") && !requests_flag(arguments, "--rehearse"),
        Some("new" | "rm" | "undo") => !requests_flag(arguments, "--apply"),
        Some("run") => {
            !requests_flag(arguments, "--apply")
                && matches!(
                    arguments.get(1).and_then(|arg| arg.to_str()),
                    Some(
                        "clean-cq"
                            | "clean-topics"
                            | "clean-log"
                            | "switch-timer"
                            | "reset-flush-offset"
                            | "lite-dispatch"
                            | "send"
                            | "deliver"
                            | "send-check"
                            | "clean-metadata"
                            | "elect"
                            | "--help"
                            | "-h"
                    )
                )
        }
        Some("watch") => !forwarded_task("watch", arguments.get(1).and_then(|arg| arg.to_str())),
        Some("catalog" | "completion" | "__complete" | "--generate-completion") => true,
        Some("-h" | "--help" | "help") => arguments.len() == 1,
        Some(arg) => arg.starts_with("--generate-completion="),
        None => false,
    }
}

pub(crate) fn forwarded_task(verb: &str, subcommand: Option<&str>) -> bool {
    matches!(
        verb,
        "diagnose" | "inspect" | "plan" | "snapshot" | "find" | "explain" | "context" | "doctor"
    ) || (verb == "watch" && subcommand == Some("lag"))
}

impl Entry {
    // Choose the read-only dispatcher before compatibility rewriting, Clap or runtime
    // setup. A new verb must opt in here. Display-only catalog tags confer no access.
    fn select(args: &mut Vec<OsString>, ceiling: Option<&OsStr>) -> Result<Self, Refusal> {
        let Some(level) = ceiling else {
            // Do not forward a recording selector (or a private path) through
            // compatibility rewriting, even to a command that accepts trailing values.
            if is_preview(args)
                && !matches!(
                    args.get(1).and_then(|v| v.to_str()),
                    Some("get" | "ls" | "refs" | "why" | "diff")
                )
                && args
                    .iter()
                    .skip(1)
                    .any(|arg| arg == "--at" || arg.as_encoded_bytes().starts_with(b"--at="))
            {
                return Err(Refusal::InvalidReplay);
            }
            return Ok(Self::unrestricted(args));
        };
        if level != "read" {
            return Err(Refusal::InvalidCeiling);
        }
        if is_preview(args) && read_command(&args[1..]) {
            return Ok(Self::Preview);
        }
        Err(Refusal::Denied)
    }

    // Rewrite argv before version handling, Clap and diagnostics. In particular
    // the explicit flat prefix becomes argv[0], so argument positions still match.
    fn unrestricted(args: &mut Vec<OsString>) -> Self {
        if !is_preview(args) {
            return Self::Admin;
        }
        match (
            args.get(1).and_then(|s| s.to_str()),
            args.get(2).and_then(|s| s.to_str()),
        ) {
            (Some("mqadmin-rs"), _) => {
                args.remove(0);
            }
            (Some(verb), subcommand) if forwarded_task(verb, subcommand) => {
                args[0] = "rocketmq-admin-cli".into();
            }
            _ => return Self::Preview,
        }
        Self::Admin
    }
}

fn is_release_version(arguments: &[OsString]) -> bool {
    let version = OsStr::new("--version");
    let verbose = OsStr::new("--verbose");
    (arguments.len() == 1 && arguments[0].as_os_str() == version)
        || (arguments.len() == 2
            && arguments.iter().any(|argument| argument.as_os_str() == version)
            && arguments.iter().any(|argument| argument.as_os_str() == verbose))
}

fn print_release_version_if_requested(component: &str, arguments: &[OsString]) -> bool {
    if !is_release_version(arguments) {
        return false;
    }
    println!("{component}");
    println!("version={}", env!("CARGO_PKG_VERSION"));
    if arguments.len() == 2 {
        println!(
            "artifact_id={}",
            option_env!("ROCKETMQ_RELEASE_ARTIFACT_ID").unwrap_or("development")
        );
        println!(
            "requested_features={}",
            option_env!("ROCKETMQ_RELEASE_REQUESTED_FEATURES").unwrap_or("default")
        );
        println!(
            "effective_features={}",
            option_env!("ROCKETMQ_RELEASE_EFFECTIVE_FEATURES").unwrap_or("default")
        );
    }
    true
}

/// Runs the selected CLI on its dedicated stack and exits on failure.
/// Intended for executable entry points only.
pub fn main() {
    let mut args: Vec<_> = std::env::args_os().collect();
    let ceiling = std::env::var_os("ROCKETMQ_ADMIN_CEILING");
    let entry = Entry::select(&mut args, ceiling.as_deref())
        .unwrap_or_else(|refusal| std::process::exit(refusal.render(&args)));
    let component = match entry {
        Entry::Admin => "rocketmq-admin-cli",
        Entry::Preview => "rocketmq-rs",
    };
    if print_release_version_if_requested(component, args.get(1..).unwrap_or_default()) {
        return;
    }
    let verbosity = verbosity_requested(&args);
    let handle = match std::thread::Builder::new()
        .name("rocketmq-admin-cli-main".to_string())
        .stack_size(CLI_RUNTIME_STACK_SIZE)
        .spawn(move || match entry {
            Entry::Admin => run_cli_main_thread(&args, verbosity),
            Entry::Preview => Ok(preview::run(&args[1..])),
        }) {
        Ok(handle) => handle,
        Err(error) => {
            let error = internal_error("spawn_admin_cli_thread", error);
            std::process::exit(render_cli_error(&error, verbosity));
        }
    };

    let exit_code = match handle.join() {
        Ok(Ok(exit_code)) => exit_code,
        Ok(Err(error)) => render_cli_error(&error, verbosity),
        Err(_) => {
            let error = internal_error(
                "join_admin_cli_thread",
                std::io::Error::other("main thread terminated unexpectedly"),
            );
            render_cli_error(&error, verbosity)
        }
    };
    if exit_code != 0 {
        std::process::exit(exit_code);
    }
}

fn verbosity_requested(args: &[OsString]) -> CliVerbosity {
    if args.iter().any(|argument| argument == "--verbose") {
        CliVerbosity::Verbose
    } else {
        CliVerbosity::Default
    }
}

fn run_cli_main_thread(args: &[OsString], verbosity: CliVerbosity) -> CanonicalResult<i32> {
    let cli = match RocketMQCli::parse_args(args.iter().cloned()) {
        Ok(cli) => cli,
        Err(error)
            if matches!(
                error.kind(),
                clap::error::ErrorKind::DisplayHelp
                    | clap::error::ErrorKind::DisplayVersion
                    | clap::error::ErrorKind::DisplayHelpOnMissingArgumentOrSubcommand
            ) =>
        {
            print!("{error}");
            return Ok(0);
        }
        Err(error) => return Ok(render_argument_error(&error, verbosity, args)),
    };
    cli.run(admin_cli_runtime_config())
}

fn render_argument_error(error: &clap::Error, verbosity: CliVerbosity, args: &[OsString]) -> i32 {
    let invalid = CanonicalError::new(&rocketmq_error::CORE_ARGUMENT_INVALID)
        .with_context(ErrorContext::new().with_secret_presence(fields::MESSAGE_PRESENT));
    if error.kind() == ErrorKind::InvalidSubcommand
        && let Some(guidance) = flat::unavailable(args)
    {
        let _ = writeln!(std::io::stderr().lock(), "{guidance}");
        return invalid.projection().cli().exit_code.as_i32();
    }
    let Some(hint) = argument_hint(error, args) else {
        return render_cli_error(&invalid, verbosity);
    };
    let _ = writeln!(std::io::stderr().lock(), "ERROR {}: {hint}", invalid.code());
    invalid.projection().cli().exit_code.as_i32()
}

// Never render the clap error, its usage, or rejected values. InvalidArg is a
// definition only for specific kinds. For unknown arguments it contains input.
fn argument_hint(error: &clap::Error, args: &[OsString]) -> Option<String> {
    let text = |key| match error.get(key) {
        Some(ContextValue::String(value)) => Some(value.as_str()),
        _ => None,
    };
    let (kind, token, suggestion) = match error.kind() {
        ErrorKind::InvalidValue | ErrorKind::ValueValidation => {
            let name = text(ContextKind::InvalidArg)?.split_ascii_whitespace().next()?;
            return Some(match error.get(ContextKind::ValidValue) {
                Some(ContextValue::Strings(values)) if !values.is_empty() => {
                    format!("{name} must be one of {}", values.join(", "))
                }
                _ => format!("invalid value for {name}"),
            });
        }
        ErrorKind::UnknownArgument => {
            let token = text(ContextKind::InvalidArg)?;
            let kind = if token.starts_with('-') {
                "unknown option"
            } else {
                "unexpected argument"
            };
            (kind, token, text(ContextKind::SuggestedArg))
        }
        ErrorKind::InvalidSubcommand => {
            let suggestion = match error.get(ContextKind::SuggestedSubcommand) {
                Some(ContextValue::Strings(names)) => names.last().map(String::as_str),
                _ => None,
            };
            ("unknown subcommand", text(ContextKind::InvalidSubcommand)?, suggestion)
        }
        _ => return None,
    };

    // Locate the token in the original argv, before Java alias expansion.
    // Clap strips attached values from both --name=value and -Xvalue, and
    // reports only the first unrecognized letter of a short-option cluster.
    let mut hint = kind.to_owned();
    let short = token
        .strip_prefix('-')
        .filter(|s| !s.starts_with('-') && s.chars().count() == 1);
    let mut cluster = None;
    let index = args.iter().skip(1).enumerate().find_map(|(index, arg)| {
        let arg = arg.to_string_lossy();
        if arg == token
            || (token == "--brokerName" && arg == "-bn")
            || (token.starts_with("--") && arg.split_once('=').is_some_and(|(name, _)| name == token))
            || (short.is_some() && arg.starts_with(token))
        {
            return Some(index);
        }
        if let Some(letter) = short
            && arg.starts_with('-')
            && !arg.starts_with("--")
            && arg.contains(letter)
        {
            cluster.get_or_insert(index);
        }
        None
    });
    if let Some(index) = index.or(cluster) {
        hint.push_str(&format!(" at argument {}", index + 1));
    }
    if let Some(name) = suggestion {
        hint.push_str(&format!(". Did you mean {name}?"));
    }
    Some(hint)
}

fn admin_cli_runtime_config() -> RuntimeConfig {
    let mut config = RuntimeConfig::server_default("rocketmq-admin-cli");
    config.thread_stack_size = Some(CLI_RUNTIME_STACK_SIZE);
    config
}

fn internal_error(operation: &'static str, source: impl std::error::Error + Send + Sync + 'static) -> CanonicalError {
    CanonicalError::caused_by(&rocketmq_error::CORE_INTERNAL_FAILURE, source).with_context(
        ErrorContext::new()
            .with_text(fields::OPERATION_DIAGNOSTIC, operation)
            .with_secret_presence(fields::SOURCE_PRESENT),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn read_ceiling_cannot_select_an_admin_session_or_rewrite_arguments() {
        for (program, command) in [
            ("rocketmq-admin-cli", "ls"),
            ("mqadmin-rs", "topicList"),
            ("mqadmin", "topicList"),
            (r"C:\tools\MQADMIN-RS.EXE", "find"),
            ("rocketmq-rs", "mqadmin-rs"),
            ("rocketmq-rs", "diagnose"),
            ("rocketmq-rs", "watch"),
            ("rocketmq-rs", "future-verb"),
        ] {
            let original = vec![OsString::from(program), command.into(), "lag".into()];
            let mut args = original.clone();
            assert!(matches!(
                Entry::select(&mut args, Some(OsStr::new("read"))),
                Err(Refusal::Denied)
            ));
            assert_eq!(args, original);
        }
        for command in [
            "ls",
            "get",
            "refs",
            "why",
            "diff",
            "wait",
            "watch",
            "record",
            "tail",
            "--show-target",
            "catalog",
            "completion",
            "--generate-completion",
            "--generate-completion=bash",
            "__complete",
        ] {
            let mut args = vec![OsString::from("rocketmq-rs"), command.into()];
            assert!(matches!(
                Entry::select(&mut args, Some(OsStr::new("read"))),
                Ok(Entry::Preview)
            ));
        }
    }

    #[test]
    fn tail_and_pack_select_preview_and_reject_replay() {
        for original in [
            &["rocketmq-rs", "tail", "topic/Orders"][..],
            &[
                "rocketmq-rs",
                "record",
                "pack",
                "flight.rmqrec",
                "-o",
                "incident.rmqrec",
            ],
        ] {
            let mut args = original.iter().map(OsString::from).collect();
            for ceiling in [None, Some(OsStr::new("read"))] {
                assert!(matches!(Entry::select(&mut args, ceiling), Ok(Entry::Preview)));
                assert_eq!(args, original);
            }
            args.push("--at=flight.rmqrec".into());
            assert!(matches!(Entry::select(&mut args, None), Err(Refusal::InvalidReplay)));
        }
    }

    #[test]
    fn diff_accepts_a_right_recording_without_admin_rewriting() {
        for ceiling in [None, Some(OsStr::new("read"))] {
            let original = [
                "rocketmq-rs",
                "diff",
                "group/orders",
                "--from",
                "flight.rmqrec@-10m",
                "--at=flight.rmqrec",
            ];
            let mut args = original.into_iter().map(OsString::from).collect();
            assert!(matches!(Entry::select(&mut args, ceiling), Ok(Entry::Preview)));
            assert_eq!(args, original);
        }
    }

    #[test]
    fn only_watch_lag_selects_the_legacy_task() {
        for address in ["group/lag", "prod:group/lag", "--help", "--context"] {
            for ceiling in [None, Some(OsStr::new("read"))] {
                let mut args = vec![OsString::from("rocketmq-rs"), "watch".into(), address.into()];
                assert!(matches!(Entry::select(&mut args, ceiling), Ok(Entry::Preview)));
                assert_eq!(args, ["rocketmq-rs", "watch", address]);
            }
        }
        let mut args = vec![OsString::from("rocketmq-rs"), "watch".into(), "lag".into()];
        assert!(matches!(Entry::select(&mut args, None), Ok(Entry::Admin)));
        assert_eq!(args, ["rocketmq-admin-cli", "watch", "lag"]);
    }

    #[test]
    fn only_the_exact_preview_basename_selects_new_syntax() {
        for program in ["rocketmq-rs", "/opt/bin/rocketmq-rs", r"C:\tools\RocketMQ-RS.EXE"] {
            let mut args = vec![OsString::from(program), "consumerProgress".into()];
            assert!(matches!(Entry::select(&mut args, None), Ok(Entry::Preview)));
        }
        for program in [
            "rocketmq-admin-cli",
            "rocketmq-rs-helper",
            "rocketmq-rs.exe.bak",
            "mqadmin-rs",
        ] {
            let mut args = vec![OsString::from(program), "mqadmin-rs".into()];
            assert!(matches!(Entry::select(&mut args, None), Ok(Entry::Admin)));
            assert_eq!(args, [program, "mqadmin-rs"]);
        }
    }
}
