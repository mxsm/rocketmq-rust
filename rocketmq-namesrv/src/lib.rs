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

//! RocketMQ NameServer implementation.
//!
//! This crate provides broker registration and liveness tracking, topic route metadata,
//! zone-aware route filtering, KV configuration, and shutdown and observability support.
//! The main entry points are [`NamesrvConfig`], [`bootstrap`], [`RouteInfoManager`],
//! [`KVConfigManager`], and [`parse_command_and_config_file`].
//!
//! TLS support is enabled by default with `tls`. Optional features include
//! `embedded-controller` and the `observability`, `otel-*`, and `otlp-*` integrations.

#![recursion_limit = "512"]

pub use self::config::NamesrvConfig;
pub use self::error_report::register_error_recognizers;
pub use self::kvconfig::kvconfig_mananger::KVConfigManager;
pub use self::namesrv_config_parse::parse_command_and_config_file;
pub use self::namesrv_error::NameServerResult;
pub use self::route::route_info_manager::RouteInfoManager;

pub mod bootstrap;
pub mod config;
mod error_report;
mod kvconfig;
mod namesrv_config_parse;
mod namesrv_error;
pub mod processor;
pub mod route;
mod route_info;
pub mod security;

pub(crate) fn runtime_error(error: rocketmq_runtime::RuntimeError) -> rocketmq_error::SharedError {
    let descriptor = error.descriptor();
    let context = error.context().clone();
    namesrv_error::shared(rocketmq_error::Error::caused_by(descriptor, error).with_context(context))
}
