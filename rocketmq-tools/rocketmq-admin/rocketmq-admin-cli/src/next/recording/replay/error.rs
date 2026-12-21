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

//! Rebuild the failure class and catalog policy without recording private detail.

use rocketmq_admin_core::core::AdminError;
use rocketmq_error::{CLIENT_LIFECYCLE_NOT_STARTED, Error, descriptor_by_code};

pub(super) fn restore(code: &str, promoted: bool) -> Option<AdminError> {
    let descriptor = descriptor_by_code(code)?;
    // The read session's own closed check and a promoted client error share
    // a descriptor. Only the former means that the admin session was closed.
    if descriptor.code() == CLIENT_LIFECYCLE_NOT_STARTED.code() {
        if !promoted {
            return Some(AdminError::session_closed());
        }
    } else if promoted {
        return None;
    }
    Some(AdminError::from_error("replay", Error::new(descriptor)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn read_errors_keep_their_code_and_failure_class_without_private_details() {
        for original in [
            AdminError::invalid_argument("topic", "private-marker"),
            AdminError::consumer_group_not_found("private-marker"),
            AdminError::operation_failed("query", "private-marker"),
            AdminError::session_closed(),
        ] {
            let replay = restore(original.code().as_str(), false).unwrap();
            assert_eq!(replay.code(), original.code());
            assert_eq!(replay.failure(), original.failure());
            assert!(!format!("{replay:?} {replay}").contains("private-marker"));
        }
    }

    #[test]
    fn only_the_shared_lifecycle_code_needs_a_promotion_marker() {
        for descriptor in rocketmq_error::ALL_DESCRIPTORS {
            let original = AdminError::from_error("query", Error::new(descriptor));
            let promoted = descriptor.code() == CLIENT_LIFECYCLE_NOT_STARTED.code();
            let code = original.code().as_str();
            let replay = restore(code, promoted).unwrap();
            assert_eq!(replay.code(), original.code());
            assert_eq!(replay.failure(), original.failure());
            assert_eq!(replay.is_retryable(), original.is_retryable());
            if promoted {
                assert!(!replay.is_session_closed());
                assert!(restore(code, false).unwrap().is_session_closed());
            } else {
                assert!(restore(code, true).is_none());
            }
        }
        assert!(restore("not.a.registered.failure", false).is_none());
    }
}
