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

//! Translate the command path only. Option values can look like command names.
use std::collections::HashMap;
use std::ffi::OsString;

use clap::CommandFactory;

use super::RocketMQCli;
use crate::commands::domain_commands;

pub(super) fn command_index(args: &[OsString]) -> Option<usize> {
    // Also recognize a Windows invocation in arguments supplied on Unix.
    let executable = args
        .first()?
        .as_encoded_bytes()
        .rsplit(|b| matches!(b, b'/' | b'\\'))
        .next()?;
    if !["mqadmin-rs", "mqadmin", "mqadmin-rs.exe", "mqadmin.exe"]
        .iter()
        .any(|name| executable.eq_ignore_ascii_case(name.as_bytes()))
    {
        return None;
    }
    let index = operand_index(args, 1)?;
    if args[index] == "help" {
        args.get(index + 1).map(|_| index + 1)
    } else {
        Some(index)
    }
}

/// Find a path component after skipping global options, including an address value.
pub(super) fn operand_index(args: &[OsString], start: usize) -> Option<usize> {
    let mut arguments = args.iter().enumerate().skip(start);
    while let Some((index, arg)) = arguments.next() {
        match arg.to_str()? {
            "--verbose" => continue,
            "-n" | "--namesrvAddr" => {
                arguments.next()?;
            }
            value if value.starts_with("--namesrvAddr=") || value.starts_with("-n") => continue,
            value if value.starts_with('-') => return None,
            _ => return Some(index),
        }
    }
    None
}

pub(super) fn expand(args: &mut Vec<OsString>) {
    let Some(index) = command_index(args) else {
        return;
    };
    let Some(name) = args[index].to_str() else {
        return;
    };
    let root = RocketMQCli::command();
    let commands: HashMap<_, _> = domain_commands(&root)
        .map(|(domain, leaf)| {
            (
                leaf.get_name().to_ascii_lowercase(),
                (domain.get_name(), leaf.get_name()),
            )
        })
        .collect();
    let Some(&(domain, command)) = commands.get(&name.to_ascii_lowercase()) else {
        return;
    };

    // A name such as "consumer" is both a domain and a leaf. An explicit
    // path wins only if its next token is a child of that same domain.
    if let Some(child) = args.get(index + 1).and_then(|arg| arg.to_str())
        && let Some(&(parent, leaf)) = commands.get(&child.to_ascii_lowercase())
        && parent.eq_ignore_ascii_case(name)
    {
        args[index] = parent.into();
        args[index + 1] = leaf.into();
        return;
    }
    args[index] = command.into();
    args.insert(index, domain.into());
}

impl RocketMQCli {
    /// Returns fixed guidance for an unavailable flat command in the current
    /// invocation. No rejected argument or option value is echoed.
    pub fn unavailable_java_command() -> Option<String> {
        let args: Vec<_> = std::env::args_os().collect();
        let command = args[command_index(&args)?].to_str()?;
        let name = if command.eq_ignore_ascii_case("addBroker") {
            "addBroker"
        } else if command.eq_ignore_ascii_case("removeBroker") {
            "removeBroker"
        } else {
            return None;
        };
        Some(format!(
            "NOT AVAILABLE  {name} needs BrokerContainer, which RocketMQ-Rust does not include.\n\
             Instead        run each Broker as its own process"
        ))
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use super::*;
    use crate::rocketmq_cli::normalize_java_compatible_args;

    #[test]
    fn domain_commands_are_unambiguous_after_case_folding() {
        let root = RocketMQCli::command();
        let mut seen = HashSet::new();
        for (_, leaf) in domain_commands(&root) {
            assert!(
                seen.insert(leaf.get_name().to_ascii_lowercase()),
                "duplicate: {}",
                leaf.get_name()
            );
        }
        assert_eq!(seen.len(), 102);
    }

    #[test]
    fn flat_path_uses_the_existing_java_option_rewrites() {
        let args = normalize_java_compatible_args(
            [
                r"C:\Tools\MqAdMiN.ExE",
                "PrInTmSgByQuEuE",
                "-p",
                "false",
                "-d",
                "true",
                "-t",
                "consumer",
            ]
            .map(OsString::from),
        );
        assert_eq!(
            args[1..],
            ["message", "printMsgByQueue", "-p=false", "-d=true", "-t", "consumer"]
        );
        let args =
            normalize_java_compatible_args(["/opt/mqadmin-rs", "ELECTMASTER", "-bn", "topicList"].map(OsString::from));
        assert_eq!(args[1..], ["controller", "electMaster", "--brokerName", "topicList"]);
    }

    #[test]
    fn only_the_command_position_is_eligible_for_expansion() {
        for options in [
            &["-n", "producer"][..],
            &["--namesrvAddr", "clusterList"],
            &["--namesrvAddr=removeBroker"],
            &["-nconsumer"],
        ] {
            let mut args: Vec<_> = ["mqadmin-rs", "--verbose"]
                .iter()
                .chain(options)
                .copied()
                .map(OsString::from)
                .collect();
            let prefix = args.clone();
            args.extend(["help", "TOPICLIST"].map(OsString::from));
            expand(&mut args);
            assert_eq!(args[..prefix.len()], prefix);
            assert_eq!(args[prefix.len()..], ["help", "topic", "topicList"]);
        }
        for argv in [
            ["mqadmin-rs", "--generate-completion", "topicList"],
            ["mqadmin-rs", "--", "topicList"],
            ["mqadmin-rs", "--unknown", "topicList"],
            ["mqadmin-rs", "plan", "offset"],
            ["mqadmin-rs", "lag", "--help"],
            ["mqadmin-rs.exe.bak", "topicList", "--help"],
        ] {
            let mut args = argv.map(OsString::from).to_vec();
            expand(&mut args);
            assert_eq!(args, argv);
        }
    }
}
