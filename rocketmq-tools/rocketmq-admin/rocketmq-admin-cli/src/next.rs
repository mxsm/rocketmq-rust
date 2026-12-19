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

mod address;
mod catalog;
mod columns;
mod completion;
mod diagnosis;
mod filter;
mod list_plan;
// The private preview engine lands before its consumers (operation log and
// set). Keep the compilation boundary intact without exposing a write verb.
#[cfg_attr(
    not(test),
    expect(dead_code, reason = "read-only plan engine precedes the operation log and set")
)]
mod plan;
mod query;
mod reads;
mod recording;
mod render;
mod target;
mod verbs;

pub(crate) use address::Address;
pub(crate) use completion::complete;
pub(crate) use query::query;
pub(crate) use render::{denied, wants_json};
pub(crate) use target::show_target;
