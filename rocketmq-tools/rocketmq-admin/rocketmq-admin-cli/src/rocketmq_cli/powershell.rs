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

//! Static native completion. Clap's PowerShell generator does not complete
//! option values. Embed only names and finite choices, never shell commands.
use std::io;
use std::io::Write;

use clap::Arg;
use clap::Command;

use crate::commands::option_names;

pub(super) fn generate(root: &mut Command, out: &mut impl Write) -> io::Result<()> {
    root.build();
    out.write_all(br#"Register-ArgumentCompleter -Native -CommandName 'rocketmq-admin-cli','rocketmq-admin-cli.exe' -ScriptBlock {
    param($wordToComplete, $commandAst, $cursorPosition)
    $previous = ''
    $path = ''
    $prefix = ''
    $inPath = $true
    $skipAddress = $false
    foreach ($token in ($commandAst.CommandElements | Select-Object -Skip 1)) {
        if ($token.Extent.EndOffset -gt ($cursorPosition - $wordToComplete.Length)) { break }
        $previous = $token.Extent.Text
        if ($skipAddress) { $skipAddress = $false; continue }
        if ($previous -cin '-n','--namesrvAddr') { $skipAddress = $true; continue }
        if ($previous -cmatch '^(--namesrvAddr=|-n.)') { continue }
        if ($previous -ceq '--verbose') { continue }
        if ($previous.StartsWith('-') -or $path -cin 'find','explain') { $inPath = $false }
        if ($inPath) { $path = "$path $previous".Trim() }
    }
    if ($wordToComplete -cmatch '^(--?[A-Za-z][A-Za-z0-9-]*)=(.*)$') {
        $previous = $Matches[1]
        $prefix = "$previous="
        $wordToComplete = $Matches[2]
    }
    $choices = switch -CaseSensitive ($path) {
"#)?;
    write_scope(root, "", out)?;
    out.write_all(
        br#"    }
    foreach ($choice in $choices) {
        if ($choice.StartsWith($wordToComplete, [StringComparison]::Ordinal)) {
            [System.Management.Automation.CompletionResult]::new("$prefix$choice", $choice, 'ParameterValue', $choice)
        }
    }
}
"#,
    )
}

fn write_scope(command: &Command, path: &str, out: &mut impl Write) -> io::Result<()> {
    let mut choices = Vec::new();
    let mut subcommands = Vec::new();
    for child in command
        .get_subcommands()
        .filter(|cmd| cmd.get_name() != "help" && !cmd.is_hide_set())
    {
        for name in std::iter::once(child.get_name()).chain(child.get_all_aliases()) {
            choices.push(name.to_owned());
            subcommands.push((child, format!("{path} {name}").trim().to_owned()));
        }
    }
    writeln!(out, "        {} {{", quote(path))?;
    let mut freeform = Vec::new();
    for arg in command.get_arguments().filter(|arg| !arg.is_hide_set()) {
        let names = option_names(arg);
        if names.is_empty() {
            continue;
        }
        choices.extend(names.iter().cloned());
        if !arg.get_action().takes_values() {
            continue;
        }
        let values = values(path, arg);
        if !values.is_empty() {
            writeln!(
                out,
                "            if ($previous -cin @({})) {{ @({}); break }}",
                list(&names),
                list(&values)
            )?;
        } else if arg.get_num_args().is_some_and(|range| range.min_values() > 0) {
            freeform.extend(names);
        }
    }
    if !freeform.is_empty() {
        writeln!(
            out,
            "            if ($previous -cin @({})) {{ break }}",
            list(&freeform)
        )?;
    }
    writeln!(out, "            @({})\n        }}", list(&choices))?;
    for (child, name) in subcommands {
        write_scope(child, &name, out)?;
    }
    Ok(())
}

fn values(path: &str, arg: &Arg) -> Vec<String> {
    // Custom parsers do not expose their finite choices to Clap.
    let custom: &[&str] = match (path, arg.get_long()) {
        ("", Some("generate-completion")) => &["bash", "zsh", "fish", "powershell"],
        ("message queryMsgById", Some("charset" | "bodyFormat")) => &["UTF-8", "ASCII", "ISO-8859-1", "GBK"],
        ("consumer setConsumeMode", Some("mode")) => &["PULL", "POP"],
        ("message printMsg" | "message printMessage" | "message printMsgByQueue", Some("charsetName")) => {
            &["UTF-8", "GBK", "ISO-8859-1", "ASCII"]
        }
        _ => {
            return arg
                .get_possible_values()
                .iter()
                .filter(|value| !value.is_hide_set())
                .map(|value| value.get_name().to_owned())
                .collect();
        }
    };
    custom.iter().map(|value| (*value).to_owned()).collect()
}

fn quote(value: &str) -> String {
    format!("'{}'", value.replace('\'', "''"))
}

fn list(values: &[String]) -> String {
    values.iter().map(|item| quote(item)).collect::<Vec<_>>().join(",")
}
