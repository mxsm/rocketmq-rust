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

//! Poll the terminal without leaving a blocking stdin worker behind on
//! expiry, interrupt or EOF. The approval never accepts redirected input.
use std::io::{self, Write};
use std::time::Duration;

use crate::next::reads::Error;
use crate::ui::terminal::available;
use rocketmq_admin_core::read_client_adapter::ClientRuntime;

use super::Check;

pub(super) async fn confirm(client: &ClientRuntime, check: &Check, display: String) -> Result<bool, Error> {
    let phrase = format!("{} {}", check.action()?.group, check.short());
    let prompt = format!("{display}Type {phrase} to apply: ");
    let lane = client.service_context().storage_io();
    let shown = lane
        .spawn_io("admin-offset-challenge", move || {
            let mut terminal = io::stderr().lock();
            terminal
                .write_all(prompt.as_bytes())
                .and_then(|()| terminal.flush())
                .is_ok()
        })
        .await;
    if !matches!(shown, Ok(true)) {
        return Ok(false);
    }
    let mut line = Vec::with_capacity(phrase.len());
    loop {
        if check.expired() {
            return Err(Error::Unavailable(
                "The offset plan expired before approval. Preview again.",
            ));
        }
        let bytes = match lane.spawn_io("admin-offset-approval", available).await {
            Ok(Ok(bytes)) => bytes,
            _ => return Ok(false),
        };
        if bytes.is_empty() {
            tokio::time::sleep(Duration::from_millis(25)).await;
        } else if let Some(decision) = response(&mut line, &bytes, phrase.as_bytes()) {
            return Ok(decision);
        }
    }
}

fn response(line: &mut Vec<u8>, bytes: &[u8], phrase: &[u8]) -> Option<bool> {
    for &byte in bytes {
        match byte {
            3 | 4 | 26 | 27 => return Some(false),
            b'\r' | b'\n' => return Some(line == phrase),
            8 | 127 => {
                line.pop();
            }
            b' '..=b'~' if line.len() < phrase.len() => line.push(byte),
            _ => return Some(false),
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exact_group_and_digest_must_be_terminated() {
        let challenge = b"invoice-worker 7c14e2";
        for text in [
            "\n",
            "\x03",
            "\x04",
            "\x1a",
            "invoice-worker\n",
            "invoice-worker 7C14E2\n",
            " invoice-worker 7c14e2\n",
            "invoice-worker 7c14e2 \n",
            "invoice-worker 7c14e2\x04",
        ] {
            assert_eq!(response(&mut vec![], text.as_bytes(), challenge), Some(false));
        }
        let mut line = Vec::new();
        for bytes in challenge.chunks(4) {
            assert_eq!(response(&mut line, bytes, challenge), None);
        }
        assert_eq!(response(&mut line, b"\r", challenge), Some(true));
    }
}
