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

mod cleaned_up_payloads;
mod failure_switches;
mod java_file_format;
mod native_engine;
mod overdue_timers;
#[cfg(feature = "rocksdb_store")]
mod rocksdb_store;
mod slot_drain_batches;
mod support;
mod timer_engine_conformance;
mod timer_index_conformance;
