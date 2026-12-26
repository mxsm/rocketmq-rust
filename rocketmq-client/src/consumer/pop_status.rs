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

use std::fmt::Display;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum PopStatus {
    /// Founded
    #[default]
    Found,
    /// No new message. This status maps to the integer value `1`.
    NoNewMsg,
    /// Polling pool is full, do not try again immediately
    PollingFull,
    /// The POP or Lite POP response code was `PollingTimeout` or `PullNotFound`.
    PollingNotFound,
}

impl Display for PopStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            PopStatus::Found => write!(f, "FOUND"),
            PopStatus::NoNewMsg => write!(f, "NO_NEW_MSG"),
            PopStatus::PollingFull => write!(f, "POLLING_FULL"),
            PopStatus::PollingNotFound => write!(f, "POLLING_NOT_FOUND"),
        }
    }
}

impl From<PopStatus> for i32 {
    fn from(status: PopStatus) -> i32 {
        match status {
            PopStatus::Found => 0,
            PopStatus::NoNewMsg => 1,
            PopStatus::PollingFull => 2,
            PopStatus::PollingNotFound => 3,
        }
    }
}

impl From<i32> for PopStatus {
    fn from(status: i32) -> Self {
        match status {
            0 => PopStatus::Found,
            1 => PopStatus::NoNewMsg,
            2 => PopStatus::PollingFull,
            3 => PopStatus::PollingNotFound,
            _ => PopStatus::Found,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pop_status_codes_and_display_names() {
        for (status, code, name) in [
            (PopStatus::Found, 0, "FOUND"),
            (PopStatus::NoNewMsg, 1, "NO_NEW_MSG"),
            (PopStatus::PollingFull, 2, "POLLING_FULL"),
            (PopStatus::PollingNotFound, 3, "POLLING_NOT_FOUND"),
        ] {
            assert_eq!(i32::from(status), code);
            assert_eq!(PopStatus::from(code), status);
            assert_eq!(status.to_string(), name);
        }
    }

    #[test]
    fn pop_status_from_i32_default() {
        assert_eq!(PopStatus::from(999), PopStatus::Found);
    }
}
