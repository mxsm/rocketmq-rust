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

#![recursion_limit = "256"]

pub mod commands;
pub mod entry;
pub(crate) mod errors;
pub mod formatters;
mod next;
use rocketmq_admin_core::private_file;
pub mod rocketmq_cli;
pub mod ui;
pub mod validators;

pub(crate) fn runtime_error(error: impl std::error::Error + Send + Sync + 'static) -> rocketmq_error::Error {
    errors::service_failed_by("admin_cli_runtime", error)
}
