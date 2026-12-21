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

use std::ffi::OsString;
use std::io::Write;
use std::sync::Arc;

use clap::CommandFactory;
use clap::Parser;
use clap_complete::generate;
use clap_complete::shells::Bash;
use clap_complete::shells::Fish;
use clap_complete::shells::Zsh;
use rocketmq_admin_core::client_adapter::ClientRuntime;
use rocketmq_admin_core::core::security::AdminCredentials;
use rocketmq_error::CliErrorView;
use rocketmq_error::CliVerbosity;
use rocketmq_error::Error as CanonicalError;
use rocketmq_error::Result as CanonicalResult;

use crate::commands::CommandExecute;
use crate::commands::Commands;
use crate::commands::Dispatch;

pub(crate) mod flat;
mod powershell;
mod process;
pub(crate) use process::{interrupt, with_change_client, with_local_runtime, with_preview_client};

#[derive(Parser)]
#[command(name = "rocketmq-admin-cli")]
#[command(about = "Rocketmq Rust admin commands", long_about = None, author="mxsm")]
pub struct RocketMQCli {
    /// Default NameServer list for cluster commands. Separate addresses with semicolons.
    #[arg(short = 'n', long = "namesrvAddr", global = true, value_parser = clap::builder::NonEmptyStringValueParser::new())]
    namesrv_addr: Option<String>,

    #[arg(long, global = true, help = "Include controlled diagnostic fields in error output")]
    verbose: bool,

    #[arg(
        long = "generate-completion",
        value_name = "SHELL",
        help = "Generate shell completion script (bash, zsh, fish, powershell)"
    )]
    completion: Option<String>,

    #[command(subcommand)]
    commands: Option<Commands>,
}

impl RocketMQCli {
    /// Parses process arguments after translating Java-compatible aliases.
    ///
    /// # Errors
    ///
    /// Returns Clap's structured parse error for invalid arguments and display
    /// outcomes such as help or version output.
    pub fn try_parse_from_java_compatible_args() -> Result<Self, clap::Error> {
        Self::parse_args(std::env::args_os())
    }

    pub(crate) fn parse_args(args: impl IntoIterator<Item = OsString>) -> Result<Self, clap::Error> {
        Self::try_parse_from(normalize_java_compatible_args(args))
    }

    fn verbosity(&self) -> CliVerbosity {
        if self.verbose {
            CliVerbosity::Verbose
        } else {
            CliVerbosity::Default
        }
    }

    fn dispatch(&self) -> CanonicalResult<Dispatch<'_>> {
        // Tasks use local data or a named context with pinned endpoints.
        // Preserve their output format and reject conflicting global options
        // before loading the context or opening a client.
        if (self.completion.is_some() || self.namesrv_addr.is_some())
            && let Some(task) = self.commands.as_ref().and_then(Commands::task)
        {
            return Ok(Dispatch::Task(task.conflicting_options()));
        }
        if let Some(shell) = &self.completion {
            generate_completion(shell)?;
            return Ok(Dispatch::Complete);
        }
        self.commands
            .as_ref()
            .ok_or_else(|| crate::errors::argument_invalid("missing command"))?
            .dispatch()
    }

    /// Runs a parsed invocation using a caller-owned client runtime.
    pub async fn handle(&self, client_runtime: Arc<ClientRuntime>) -> i32 {
        let result = match self.dispatch() {
            Err(error) => Err(error),
            Ok(Dispatch::Complete) => Ok(()),
            Ok(Dispatch::Blocking(job)) => crate::commands::run_blocking(&client_runtime, job).await,
            Ok(Dispatch::File(file)) => file.await,
            Ok(Dispatch::Task(task)) => {
                let options = task.options;
                return task
                    .embedded(client_runtime.clone())
                    .await
                    .finish_embedded(&client_runtime, options, self.verbosity())
                    .await;
            }
            Ok(Dispatch::Remote(commands)) => {
                let runtime = match &self.namesrv_addr {
                    Some(addr) => client_runtime.with_default_namesrv_addr(addr.clone()),
                    None => client_runtime,
                };
                execute_remote(commands, runtime).await
            }
        };
        self.exit_code(result)
    }

    fn exit_code(&self, result: CanonicalResult<()>) -> i32 {
        match result {
            Ok(()) => 0,
            Err(error) => render_cli_error(&error, self.verbosity()),
        }
    }
}

fn generate_completion(shell: &str) -> CanonicalResult<()> {
    let mut cmd = RocketMQCli::command();
    let bin_name = "rocketmq-admin-cli";
    // Several clap_complete generators panic on writer errors. Render the
    // static command tree in memory and send it through our fallible boundary.
    let mut script = Vec::new();
    match shell.to_ascii_lowercase().as_str() {
        "bash" => {
            generate(Bash, &mut cmd, bin_name, &mut script);
            // clap_complete 4.6.12 encodes '-' as '__' in state transitions
            // but as '__subcmd__' in the binary prefix of nested case labels.
            // Keep the separator encoding within commands like release-checkpoint.
            script = String::from_utf8(script)
                .map_err(|error| crate::errors::serialization_failed_by("bash", error))?
                .replace(
                    "rocketmq__subcmd__admin__subcmd__cli__subcmd__",
                    "rocketmq__admin__cli__subcmd__",
                )
                .into_bytes();
        }
        "zsh" => generate(Zsh, &mut cmd, bin_name, &mut script),
        "fish" => generate(Fish, &mut cmd, bin_name, &mut script),
        "powershell" => powershell::generate(&mut cmd, &mut script)
            .map_err(|error| crate::errors::io_failed_by("generate_powershell_completion", error))?,
        _ => return Err(crate::errors::argument_invalid("unsupported completion shell")),
    }
    write_local_output(&script)
}

pub(crate) fn write_local_output(bytes: &[u8]) -> CanonicalResult<()> {
    let mut stdout = std::io::stdout().lock();
    stdout
        .write_all(bytes)
        .and_then(|()| stdout.flush())
        .map_err(|error| crate::errors::io_failed_by("write_admin_cli_output", error))
}

async fn execute_remote(commands: &Commands, runtime: Arc<ClientRuntime>) -> CanonicalResult<()> {
    let credentials = AdminCredentials::from_environment().map_err(|error| error.into_error())?;
    commands.execute(credentials, runtime).await
}

/// Writes the single canonical CLI projection and returns its process exit code.
pub fn render_cli_error(error: &CanonicalError, verbosity: CliVerbosity) -> i32 {
    let output = CliErrorView::from_error(error).output(verbosity);
    let diagnostic = crate::commands::group_state::diagnostic(error);
    let _ = writeln!(
        std::io::stderr().lock(),
        "{}",
        diagnostic.as_deref().unwrap_or(output.stderr())
    );
    output.exit_code().as_i32()
}

// Older native lookups used -c for a small fixed set of character sets.
// Never reinterpret a write's scope, an explicit --cluster or the Java entry.
fn preserve_native_message_charset(options: &mut [OsString]) {
    // Accept attached values on the original short options. Be conservative
    // about grouped flags (e.g. -ys) since they can enable delivery.
    if options.iter().filter_map(|arg| arg.to_str()).any(|arg| {
        // An LMQ needs -c for parent selection even for a topic named ASCII.
        let topic = arg
            .strip_prefix("--topic=")
            .or_else(|| arg.strip_prefix("-t"))
            .unwrap_or(arg);
        if rocketmq_model::common::mix_all::is_lmq(Some(topic.trim_start_matches('=').trim())) {
            return true;
        }
        if let Some(long) = arg.strip_prefix("--") {
            return !matches!(
                long.split('=').next(),
                Some("topic" | "printBody" | "messageId" | "msgId" | "timeout" | "namesrvAddr" | "yes" | "verbose")
            );
        }
        arg.starts_with('-')
            && arg != "-y"
            && !matches!(arg.as_bytes().get(1), Some(b'c' | b't' | b'p' | b'i' | b'T' | b'n'))
    }) {
        return;
    }
    for i in 0..options.len() {
        let Some(suffix) = options[i].to_str().and_then(|arg| arg.strip_prefix("-c")) else {
            continue;
        };
        let value = if suffix.is_empty() {
            options.get(i + 1).and_then(|value| value.to_str())
        } else {
            Some(suffix.trim_start_matches('='))
        };
        if let Some(label) = value
            && ["UTF-8", "UTF8", "ASCII", "ISO-8859-1", "latin1", "latin-1"]
                .iter()
                .any(|name| name.eq_ignore_ascii_case(label))
        {
            options[i] = if suffix.is_empty() {
                "--charset".into()
            } else {
                format!("--charset={label}").into()
            };
        }
    }
}

fn normalize_java_compatible_args<I>(args: I) -> Vec<OsString>
where
    I: IntoIterator<Item = OsString>,
{
    let mut args: Vec<_> = args
        .into_iter()
        .map(|arg| {
            if arg == "-bn" {
                OsString::from("--brokerName")
            } else {
                arg
            }
        })
        .collect();

    let native = flat::command_index(&args).is_none();
    flat::expand(&mut args);

    let Some(group) = flat::operand_index(&args, 1) else {
        return args;
    };
    let Some(index) = flat::operand_index(&args, group + 1) else {
        return args;
    };
    if args[group] != "message" {
        return args;
    }
    if native && args[index] == "queryMsgById" {
        preserve_native_message_charset(&mut args[index + 1..]);
    }

    // Clap needs an equals sign for optional values to keep grouped short flags such as -pdf.
    // Accept the Java command's space-separated boolean values at the process boundary.
    if args[index] == "printMsgByQueue" {
        let mut options = args.split_off(index + 1).into_iter().peekable();
        while let Some(mut option) = options.next() {
            if matches!(
                option.to_str(),
                Some("-p" | "--print" | "-d" | "--printBody" | "-f" | "--calculate")
            ) && let Some(value) = options.next_if(|value| value == "true" || value == "false")
            {
                option.push("=");
                option.push(value);
            }
            args.push(option);
        }
    }
    args
}

#[cfg(test)]
mod tests {
    use super::RocketMQCli;
    use super::normalize_java_compatible_args;
    use clap::CommandFactory;
    use clap::Parser;
    use rocketmq_error::CliExitCode;
    use std::ffi::OsString;

    #[test]
    fn native_charset_shorthand_never_changes_java_or_delivery_scope() {
        let args = |name: &str, options: &[&str]| {
            normalize_java_compatible_args(
                [name, "message", "queryMsgById", "-t", "Orders"]
                    .into_iter()
                    .chain(options.iter().copied())
                    .map(OsString::from),
            )
        };
        assert_eq!(args("rocketmq-admin-cli", &["-c", "ASCII"])[5], "--charset");
        assert_eq!(args("rocketmq-admin-cli", &["-clatin1"])[5], "--charset=latin1");
        assert_eq!(args("mqadmin-rs", &["-c", "ASCII"])[5], "-c");
        for prefix in [
            ["-n", "127.0.0.1:9876", "message"],
            ["message", "--namesrvAddr", "127.0.0.1:9876"],
        ] {
            let normalized = normalize_java_compatible_args(
                std::iter::once("rocketmq-admin-cli")
                    .chain(prefix)
                    .chain(["queryMsgById", "-c", "ASCII"])
                    .map(OsString::from),
            );
            assert_eq!(normalized[5], "--charset");
        }

        for attached in [
            "-iAC11000100002A9F0000000000000001",
            "-tOrders",
            "-pfalse",
            "-T1000",
            "-n127.0.0.1:9876",
        ] {
            assert_eq!(args("rocketmq-admin-cli", &["-c", "ASCII", attached])[5], "--charset");
        }
        assert_eq!(args("rocketmq-admin-cli", &["-c", "ASCII", "-ystrue"])[5], "-c");
        assert_eq!(args("rocketmq-admin-cli", &["-c", "ASCII", "-s", "true"])[5], "-c");
        assert_eq!(
            args("rocketmq-admin-cli", &["-c", "ASCII", "-g", "orders", "-d", "client"])[5],
            "-c"
        );
        assert_eq!(args("rocketmq-admin-cli", &["-c", "ASCII", "-f", "UTF-8"])[5], "-c");
        assert_eq!(args("rocketmq-admin-cli", &["--cluster", "ASCII"])[5], "--cluster");
    }

    #[test]
    fn normalizes_java_multi_character_short_broker_name_option() {
        let args = normalize_java_compatible_args([
            OsString::from("rocketmq-admin-cli"),
            OsString::from("controller"),
            OsString::from("electMaster"),
            OsString::from("-bn"),
            OsString::from("broker-a"),
        ]);

        assert_eq!(args[3], OsString::from("--brokerName"));
    }

    #[test]
    fn global_nameserver_preserves_java_print_by_queue_boolean_values() {
        for prefix in [
            &["-n", "localhost:9876", "message"][..],
            &["message", "--namesrvAddr", "localhost:9876"],
            &["--namesrvAddr=localhost:9876", "--verbose", "message"],
            &["message", "-nlocalhost:9876"],
        ] {
            let args = std::iter::once("rocketmq-admin-cli")
                .chain(prefix.iter().copied())
                .chain([
                    "printMsgByQueue",
                    "-t",
                    "orders",
                    "-a",
                    "broker-a",
                    "-i",
                    "0",
                    "-p",
                    "false",
                    "-d",
                    "true",
                ])
                .map(OsString::from);
            let matches = RocketMQCli::command()
                .try_get_matches_from(normalize_java_compatible_args(args))
                .unwrap();
            let options = matches
                .subcommand_matches("message")
                .unwrap()
                .subcommand_matches("printMsgByQueue")
                .unwrap();
            assert_eq!(options.get_one::<String>("namesrv_addr").unwrap(), "localhost:9876");
            assert!(!options.get_flag("print_msg"));
            assert!(options.get_flag("print_body"));
        }
    }

    #[test]
    fn parses_print_by_queue_output_options() {
        let parse = |options: &[&str]| {
            let args = [
                "rocketmq-admin-cli",
                "message",
                "--verbose",
                "printMsgByQueue",
                "-t",
                "orders",
                "-a",
                "broker-a",
                "-i",
                "0",
            ]
            .into_iter()
            .chain(options.iter().copied())
            .map(OsString::from);
            let matches = RocketMQCli::command().try_get_matches_from(normalize_java_compatible_args(args))?;
            let options = matches
                .subcommand_matches("message")
                .unwrap()
                .subcommand_matches("printMsgByQueue")
                .unwrap();
            Ok::<_, clap::Error>((
                options.get_flag("print_msg"),
                options.get_flag("print_body"),
                options.get_flag("calculate_by_tag"),
            ))
        };

        assert_eq!(parse(&[]).unwrap(), (false, false, false));
        assert_eq!(parse(&["-pdf"]).unwrap(), (true, true, true));
        assert_eq!(parse(&["-p", "-d", "-f"]).unwrap(), (true, true, true));
        assert_eq!(
            parse(&["--print", "true", "--printBody", "false", "--calculate", "true"]).unwrap(),
            (true, false, true)
        );
        assert_eq!(
            parse(&["-p", "false", "-d=true", "-f", "false"]).unwrap(),
            (false, true, false)
        );
        assert_eq!(parse(&["-pd", "--calculate=false"]).unwrap(), (true, true, false));
        assert!(parse(&["--printBody", "invalid"]).is_err());
    }

    #[test]
    fn parses_global_verbose_in_any_argument_position() {
        let before = RocketMQCli::try_parse_from(["rocketmq-admin-cli", "--verbose", "--generate-completion", "bash"]);
        let after = RocketMQCli::try_parse_from(["rocketmq-admin-cli", "--generate-completion", "bash", "--verbose"]);

        assert!(before.expect("verbose before subcommand").verbose);
        assert!(after.expect("verbose after subcommand").verbose);
    }

    #[test]
    fn synchronous_local_paths_finish_before_runtime_validation() {
        for args in [
            &["find", "lag"][..],
            &["explain", "message", "queryMsgByUniqueKey", "--flags=-g,-d"],
            &["message", "dumpCompactionLog"],
            &["message", "decodeMessageId", "-i", "7F0000010000D8260BF075769D36C348"],
            &["broker", "cleanExpiredCQ", "--dryRun", "-b", "broker.invalid:10911"],
        ] {
            let cli = RocketMQCli::try_parse_from(std::iter::once("cli").chain(args.iter().copied())).unwrap();
            let invalid = rocketmq_runtime::RuntimeConfig {
                worker_threads: 0,
                ..Default::default()
            };
            assert_eq!(cli.run(invalid).unwrap(), 0);
        }
    }

    #[tokio::test]
    async fn task_results_use_embedded_runtime_without_taking_ownership() {
        let runtime = crate::commands::test_client_runtime();
        for (args, code) in [
            (&["cli", "find", "lag", "--output=json"][..], 0),
            (
                &[
                    "cli",
                    "watch",
                    "lag",
                    "--context",
                    "east-test",
                    "--context-file",
                    "relative",
                    "--group",
                    "billing",
                    "--topic",
                    "Orders",
                    "--output=ndjson",
                ],
                64,
            ),
            (&["cli", "explain", "topic", "unknown", "--output=json"], 64),
            (
                &[
                    "cli",
                    "diagnose",
                    "lag",
                    "--context",
                    "east-test",
                    "--group",
                    "orders",
                    "--topic",
                    "Orders",
                    "--context-file",
                    "relative",
                    "--output=json",
                ],
                64,
            ),
            (
                &[
                    "cli",
                    "context",
                    "show",
                    "--context",
                    "missing",
                    "--context-file",
                    "relative",
                    "--output=json",
                ],
                64,
            ),
        ] {
            let cli = RocketMQCli::try_parse_from(args).unwrap();
            assert_eq!(cli.handle(runtime.clone()).await, code);
        }
        assert!(runtime.shutdown().await.is_healthy());
    }

    #[tokio::test]
    async fn embedded_handle_runs_local_file_work_on_the_owned_blocking_lane() {
        let cli = RocketMQCli::try_parse_from(["cli", "message", "dumpCompactionLog"]).unwrap();
        let runtime = crate::commands::test_client_runtime();
        assert_eq!(cli.handle(runtime.clone()).await, 0);
        assert!(runtime.shutdown().await.is_healthy());
    }

    #[tokio::test]
    async fn handle_returns_usage_exit_for_missing_command() {
        let cli = RocketMQCli::try_parse_from(["rocketmq-admin-cli"]).unwrap();

        assert_eq!(
            cli.handle(crate::commands::test_client_runtime()).await,
            CliExitCode::USAGE.as_i32()
        );
    }

    #[tokio::test]
    async fn handle_returns_usage_exit_for_unsupported_completion_shell() {
        let cli = RocketMQCli::try_parse_from(["rocketmq-admin-cli", "--generate-completion", "tcsh"]).unwrap();

        assert_eq!(
            cli.handle(crate::commands::test_client_runtime()).await,
            CliExitCode::USAGE.as_i32()
        );
    }
}
