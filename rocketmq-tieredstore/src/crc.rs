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

//! Check the stored body, including compression or inner-batch framing, as
//! written to the CommitLog. Never decompress or unpack before verification.

use rocketmq_model::utils::crc32_utils::crc32;
use rocketmq_protocol::message::frame::{parse_frame, FrameError};

#[cfg(test)]
std::thread_local! {
    pub(crate) static CHECKS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

pub(crate) fn verify(record: &[u8]) -> Result<(), FrameError> {
    #[cfg(test)]
    CHECKS.set(CHECKS.get() + 1);
    let (layout, meta) = parse_frame(record)?;
    for (section, name) in [(&layout.topic, "topic"), (&layout.properties, "properties")] {
        std::str::from_utf8(&record[section.clone()]).map_err(|_| FrameError::InvalidUtf8(name))?;
    }
    let body = &record[layout.body];
    // Match CommitLogRecordBodyMode::ReadAndVerify for empty bodies.
    if !body.is_empty() && crc32(body) != meta.body_crc {
        return Err(FrameError::CrcMismatch);
    }
    Ok(())
}
