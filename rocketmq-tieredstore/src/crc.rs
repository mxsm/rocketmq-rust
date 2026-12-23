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

use bytes::Bytes;
use rocketmq_model::utils::crc32_utils::crc32;
use rocketmq_protocol::message::frame::{FrameError, FrameView};

#[cfg(test)]
std::thread_local! {
    pub(crate) static CHECKS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

pub(crate) fn verify(bytes: &Bytes) -> Result<(), FrameError> {
    #[cfg(test)]
    CHECKS.set(CHECKS.get() + 1);
    let frame = FrameView::parse(bytes)?;
    let body = frame.body();
    // Match CommitLogRecordBodyMode::ReadAndVerify for empty bodies.
    if !body.is_empty() && crc32(body) != frame.meta().body_crc {
        return Err(FrameError::CrcMismatch);
    }
    Ok(())
}
