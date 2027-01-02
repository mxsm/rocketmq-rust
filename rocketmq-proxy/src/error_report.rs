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

//! The error types that the log reports of the Proxy recognize.

use rocketmq_error::register_error_recognizer;
use rocketmq_error::ErrorRecognizer;

/// Registers the error types of the Proxy and its libraries for the [`ErrorReport`](rocketmq_error::ErrorReport)s of
/// this process.
///
/// A service calls it once, before it logs. Further calls have no effect.
pub fn register_error_recognizers() {
    let recognizers: [ErrorRecognizer; 6] = [
        rocketmq_proxy_core::recognize_error,
        rocketmq_runtime::recognize_error,
        rocketmq_transport::api::recognize_error,
        rocketmq_security_api::recognize_error,
        rocketmq_auth::recognize_error,
        rocketmq_observability::recognize_error,
    ];
    recognizers.into_iter().for_each(register_error_recognizer);
    #[cfg(feature = "cluster-mode")]
    register_error_recognizer(rocketmq_proxy_cluster::recognize_error);
    #[cfg(feature = "local-mode")]
    rocketmq_proxy_local::register_error_recognizers();
}
