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

//! Read verbs return typed observations without writing to either output stream.
mod brokers;
pub(super) mod change;
mod clients;
pub(super) mod diff;
pub(super) mod get;
mod groups;
pub(super) mod lab;
pub(super) mod ls;
pub(super) mod new;
pub(super) mod observe;
mod offset;
mod queues;
pub(super) mod record;
pub(super) mod refs;
pub(super) mod rm;
pub(super) mod run;
pub(super) mod set;
pub(super) mod tail;
mod topics;
pub(super) mod undo;
pub(super) mod wait;
pub(super) mod watch;
pub(super) mod why;
