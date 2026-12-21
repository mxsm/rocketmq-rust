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

//! One bounded line on a real terminal. Do not strand a blocking read_line
//! worker when a signal, host cancellation or the inspection deadline wins.
use crate::ui::terminal::available;
use std::time::Duration;

use super::CandidateOutput;
use crate::commands::task;
use crate::rocketmq_cli::write_local_output;
use rocketmq_admin_core::read_client_adapter::{ClientRuntime, inspect::Choice};

pub(super) async fn choose(runtime: &ClientRuntime, candidates: Vec<CandidateOutput>, since: u64) -> Choice {
    let count = candidates.len();
    let lane = runtime.service_context().storage_io();
    let shown = lane
        .spawn_io("admin-inspect-picker", move || {
            let prompt = task::picker(candidates, since);
            write_local_output(prompt.as_bytes()).is_ok()
        })
        .await;
    match shown {
        Ok(true) => {}
        Ok(false) => return Choice::OutputClosed,
        Err(_) => return Choice::InputFailed,
    }
    let mut line = Vec::with_capacity(2);
    loop {
        let input = match lane.spawn_io("admin-inspect-input", available).await {
            Ok(Ok(input)) => input,
            _ => return Choice::InputFailed,
        };
        if let Some(pick) = selection(&mut line, &input, count) {
            return pick;
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
}

fn selection(line: &mut Vec<u8>, input: &[u8], count: usize) -> Option<Choice> {
    for &ch in input {
        match ch {
            3 | 4 | 26 | 27 => return Some(Choice::Cancelled),
            8 | 127 => {
                line.pop();
            }
            b'\r' | b'\n' => {
                let number = line.iter().fold(0, |n, d| n * 10 + usize::from(d - b'0'));
                return Some(if (1..=count).contains(&number) {
                    Choice::Select(number)
                } else {
                    Choice::Invalid
                });
            }
            b'0'..=b'9' if line.len() < 2 => line.push(ch),
            _ => return Some(Choice::Invalid),
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn current_list_only_no_implicit_first_choice() {
        for (s, expected) in [
            ("1\n", Choice::Select(1)),
            ("2\r", Choice::Select(2)),
            ("\n", Choice::Invalid),
            ("0\n", Choice::Invalid),
            ("3\n", Choice::Invalid),
            ("129", Choice::Invalid),
            ("\x04", Choice::Cancelled),
            ("\x1a", Choice::Cancelled),
            ("id", Choice::Invalid),
        ] {
            assert_eq!(selection(&mut Vec::new(), s.as_bytes(), 2), Some(expected));
        }
        let mut line = Vec::new();
        assert_eq!(selection(&mut line, b"3", 32), None);
        assert_eq!(selection(&mut line, b"2\n", 32), Some(Choice::Select(32)));
    }
}
