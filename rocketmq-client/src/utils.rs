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

use tokio::sync::Semaphore;

use crate::ClientError;

pub mod message_util;

pub(crate) fn timestamp_to_java_long(operation: &'static str, timestamp: u64) -> crate::ClientResult<i64> {
    i64::try_from(timestamp)
        .map_err(|_| ClientError::illegal_argument(format!("{operation} timestamp exceeds Java long range")))
}

pub(crate) fn java_long_to_u64_field(
    operation: &'static str,
    field: &'static str,
    value: i64,
) -> crate::ClientResult<u64> {
    u64::try_from(value).map_err(|_| {
        ClientError::illegal_argument(format!(
            "{operation} {field} is negative and cannot be represented as Rust u64"
        ))
    })
}

pub(crate) fn resize_available_permits(semaphore: &Semaphore, old_total: usize, new_total: usize) {
    let available = semaphore.available_permits();
    let in_flight = old_total.saturating_sub(available);
    let target_available = new_total.saturating_sub(in_flight);

    match target_available.cmp(&available) {
        std::cmp::Ordering::Greater => semaphore.add_permits(target_available - available),
        std::cmp::Ordering::Less => {
            let _ = semaphore.forget_permits(available - target_available);
        }
        std::cmp::Ordering::Equal => {}
    }
}
