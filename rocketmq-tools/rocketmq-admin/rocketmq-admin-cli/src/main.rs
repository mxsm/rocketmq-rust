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

#![recursion_limit = "256"]

use std::io::Write;

use clap::error::{ContextKind, ContextValue, ErrorKind};
use rocketmq_admin_cli::rocketmq_cli::RocketMQCli;
use rocketmq_admin_cli::rocketmq_cli::render_cli_error;
use rocketmq_error::CliVerbosity;
use rocketmq_error::Error as CanonicalError;
use rocketmq_error::ErrorContext;
use rocketmq_error::Result as CanonicalResult;
use rocketmq_error::fields;
use rocketmq_runtime::RuntimeConfig;

const CLI_RUNTIME_STACK_SIZE: usize = 16 * 1024 * 1024;

fn print_release_version_if_requested(component: &str) -> bool {
    let arguments: Vec<_> = std::env::args_os().skip(1).collect();
    let version = std::ffi::OsStr::new("--version");
    let verbose = std::ffi::OsStr::new("--verbose");
    let requested = (arguments.len() == 1 && arguments[0].as_os_str() == version)
        || (arguments.len() == 2
            && arguments.iter().any(|argument| argument.as_os_str() == version)
            && arguments.iter().any(|argument| argument.as_os_str() == verbose));
    if !requested {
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

fn main() {
    if print_release_version_if_requested("rocketmq-admin-cli") {
        return;
    }
    let verbosity = verbosity_requested();
    let handle = match std::thread::Builder::new()
        .name("rocketmq-admin-cli-main".to_string())
        .stack_size(CLI_RUNTIME_STACK_SIZE)
        .spawn(move || run_cli_main_thread(verbosity))
    {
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

fn verbosity_requested() -> CliVerbosity {
    if std::env::args_os().any(|argument| argument == "--verbose") {
        CliVerbosity::Verbose
    } else {
        CliVerbosity::Default
    }
}

fn run_cli_main_thread(verbosity: CliVerbosity) -> CanonicalResult<i32> {
    let cli = match RocketMQCli::try_parse_from_java_compatible_args() {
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
        Err(error) => return Ok(render_argument_error(&error, verbosity)),
    };
    cli.run(admin_cli_runtime_config())
}

fn render_argument_error(error: &clap::Error, verbosity: CliVerbosity) -> i32 {
    let invalid = CanonicalError::new(&rocketmq_error::CORE_ARGUMENT_INVALID)
        .with_context(ErrorContext::new().with_secret_presence(fields::MESSAGE_PRESENT));
    if error.kind() == ErrorKind::InvalidSubcommand
        && let Some(guidance) = RocketMQCli::unavailable_java_command()
    {
        let _ = writeln!(std::io::stderr().lock(), "{guidance}");
        return invalid.projection().cli().exit_code.as_i32();
    }
    let Some(hint) = argument_hint(error) else {
        return render_cli_error(&invalid, verbosity);
    };
    let _ = writeln!(std::io::stderr().lock(), "ERROR {}: {hint}", invalid.code());
    invalid.projection().cli().exit_code.as_i32()
}

// Never render the clap error, its usage, or rejected values. InvalidArg is a
// definition only for specific kinds. For unknown arguments it contains input.
fn argument_hint(error: &clap::Error) -> Option<String> {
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
    let index = std::env::args_os().skip(1).enumerate().find_map(|(index, arg)| {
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
