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
#![warn(rust_2018_idioms)]
#![warn(clippy::all)]

//! Embedded Broker-backed local adapter for RocketMQ Proxy Core ports.

mod command_control;
mod config;
mod execution;
mod local;
mod message;
mod service;

pub use config::LocalConfig;
pub use local::local_components_from_config_with_service_context;
pub use local::LocalBrokerCommandGateway;
pub use local::LocalBrokerRemotingAdapter;
pub use rocketmq_broker::register_error_recognizers;
pub use service::LocalServiceManager;
