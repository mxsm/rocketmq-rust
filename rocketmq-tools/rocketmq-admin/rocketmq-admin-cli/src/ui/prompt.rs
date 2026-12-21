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

use std::io::{self, IsTerminal, Write};
use std::time::Duration;

use dialoguer::Confirm;
use dialoguer::Input;
use dialoguer::Select;
use dialoguer::theme::ColorfulTheme;
use rocketmq_admin_core::client_adapter::ClientRuntime;
use rocketmq_error::Result as CanonicalResult;

pub fn confirm(message: &str) -> bool {
    Confirm::with_theme(&ColorfulTheme::default())
        .with_prompt(message)
        .default(false)
        .interact()
        .unwrap_or(false)
}

pub fn confirm_default_yes(message: &str) -> bool {
    Confirm::with_theme(&ColorfulTheme::default())
        .with_prompt(message)
        .default(true)
        .interact()
        .unwrap_or(true)
}

pub fn input(message: &str) -> Option<String> {
    Input::with_theme(&ColorfulTheme::default())
        .with_prompt(message)
        .interact_text()
        .ok()
}

pub fn input_with_default(message: &str, default: &str) -> String {
    Input::with_theme(&ColorfulTheme::default())
        .with_prompt(message)
        .default(default.to_string())
        .interact_text()
        .unwrap_or_else(|_| default.to_string())
}

pub fn select(message: &str, items: &[String]) -> Option<usize> {
    if items.is_empty() {
        return None;
    }

    Select::with_theme(&ColorfulTheme::default())
        .with_prompt(message)
        .items(items)
        .interact()
        .ok()
}

pub fn dangerous_operation_message(operation: &str, target: &str) -> String {
    format!("[WARNING] This will {operation} {target}. This action cannot be undone. Continue?")
}

pub fn confirm_dangerous_operation(operation: &str, target: &str) -> bool {
    confirm(&dangerous_operation_message(operation, target))
}

fn needs_confirmation(yes: bool, stdin_terminal: bool, stderr_terminal: bool) -> bool {
    !yes && stdin_terminal && stderr_terminal
}

// Reject an invalid answer, but drain the rest of its line so a suffix
// cannot become the next command in the invoking shell.
#[derive(Default)]
struct Answer {
    letters: Vec<u8>,
    rejected: bool,
}

impl Answer {
    fn push(&mut self, input: &[u8]) -> Option<bool> {
        for &byte in input {
            match byte {
                3 | 4 | 26 | 27 => return Some(false),
                b'\r' | b'\n' => {
                    return Some(
                        !self.rejected
                            && (self.letters.eq_ignore_ascii_case(b"y") || self.letters.eq_ignore_ascii_case(b"yes")),
                    );
                }
                _ if self.rejected => {}
                8 | 127 => {
                    self.letters.pop();
                }
                b'a'..=b'z' | b'A'..=b'Z' if self.letters.len() < 3 => self.letters.push(byte),
                _ => self.rejected = true,
            }
        }
        None
    }
}

/// Commands without CommonArgs opt in to the same explicit confirmation bypass.
#[derive(Debug, Clone, clap::Args)]
pub(crate) struct ConfirmationArgs {
    #[arg(
        short = 'y',
        long = "yes",
        help = "Skip confirmation prompts for dangerous operations"
    )]
    pub(crate) yes: bool,
}

/// Render only the selected identifier in an interactive question. Quote
/// ambiguous labels and escape terminal control sequences and line breaks.
pub(crate) fn prompt_label(value: &str) -> String {
    if !value.is_empty()
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"-_.%+@:/[]".contains(&byte))
    {
        value.to_owned()
    } else {
        format!("{value:?}")
    }
}

pub(crate) fn broker_scope(broker: Option<&str>, cluster: Option<&str>) -> String {
    match (broker, cluster) {
        (Some(address), _) => format!("Broker {}", prompt_label(address)),
        (None, Some(cluster)) => format!("every Broker of {}", prompt_label(cluster)),
        (None, None) => "all discovered Brokers".to_owned(),
    }
}

/// Ask only when the operator can see and answer the question. Declining
/// finishes the command before the service is called.
pub(crate) async fn confirm_or_proceed(
    runtime: &ClientRuntime,
    action: &'static str,
    target: String,
    yes: bool,
) -> CanonicalResult<bool> {
    confirm_with_warning(runtime, String::new(), format!("{action} {target}?"), yes).await
}

/// Show update warnings even with `-y`. Never consume piped input or wait for an unseen prompt.
pub(crate) async fn confirm_with_warning(
    runtime: &ClientRuntime,
    warning: String,
    question: String,
    yes: bool,
) -> CanonicalResult<bool> {
    let ask = needs_confirmation(yes, io::stdin().is_terminal(), io::stderr().is_terminal());
    let lane = runtime.service_context().storage_io();
    let cancel = runtime.service_context().task_group().cancellation_token();
    if !ask && warning.is_empty() {
        return Ok(!cancel.is_cancelled());
    }
    let shown = lane
        .spawn_io("admin-confirm-output", move || {
            let mut stderr = io::stderr().lock();
            stderr.write_all(warning.as_bytes())?;
            if ask {
                write!(stderr, "{question} [y/N] ")?;
            }
            stderr.flush()
        })
        .await
        .map_err(crate::runtime_error)?;
    if !ask {
        // A closed diagnostic pipe must not change legacy script behavior.
        return Ok(!cancel.is_cancelled());
    }
    shown.map_err(|error| crate::errors::io_failed_by("show_confirmation", error))?;
    let mut line = Answer::default();
    loop {
        let input = lane
            .spawn_io("admin-confirm-input", super::terminal::available)
            .await
            .map_err(crate::runtime_error)?
            .map_err(|error| crate::errors::io_failed_by("read_confirmation", error))?;
        if let Some(confirmed) = line.push(&input) {
            return Ok(confirmed && !cancel.is_cancelled());
        }
        if !input.is_empty() && !cancel.is_cancelled() {
            continue;
        }
        tokio::select! {
            _ = cancel.cancelled() => return Ok(false),
            _ = tokio::time::sleep(Duration::from_millis(30)) => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn terminal_labels_cannot_inject_questions_or_change_the_display() {
        assert_eq!(prompt_label("User:alice"), "User:alice");
        assert_eq!(prompt_label("two words"), r#""two words""#);
        let label = prompt_label("orders\r\n\x1b[2J\u{202e}suffix");
        assert!(!label.contains(['\r', '\n', '\x1b', '\u{202e}']));
        assert!(label.starts_with("\"orders") && label.ends_with("suffix\""));
    }

    #[test]
    fn only_ask_when_both_streams_are_terminals_without_yes() {
        assert!(needs_confirmation(false, true, true));
        assert!(!needs_confirmation(true, true, true));
        assert!(!needs_confirmation(false, false, true));
        assert!(!needs_confirmation(false, true, false));
        assert!(!needs_confirmation(false, false, false));
    }

    #[test]
    fn only_an_explicit_affirmative_line_permits_a_write() {
        for input in [b"Y\n".as_slice(), b"yes\r", b"Yes\n"] {
            assert_eq!(Answer::default().push(input), Some(true));
        }
        for input in [b"\n".as_slice(), b"no\n", b"yesterday\n", b"y\x04", b"\x03", b"\x1b"] {
            assert_eq!(Answer::default().push(input), Some(false));
        }
        let mut line = Answer::default();
        assert_eq!(line.push(b"y"), None);
        assert_eq!(line.push(b"es\n"), Some(true));
    }

    #[test]
    fn a_rejected_answer_is_consumed_through_the_end_of_the_line() {
        let mut line = Answer::default();
        for chunk in [b"no  ".as_slice(), b"help", b"\x08\x08\x08\x08yes"] {
            assert_eq!(line.push(chunk), None);
        }
        assert_eq!(line.push(b"\n"), Some(false));
    }

    #[test]
    fn formats_dangerous_operation_messages() {
        let message = dangerous_operation_message("delete", "topic 'Test'");
        assert_eq!(
            message,
            "[WARNING] This will delete topic 'Test'. This action cannot be undone. Continue?"
        );
    }

    #[test]
    fn empty_selection_returns_none() {
        assert_eq!(select("Choose", &[]), None);
    }
}
