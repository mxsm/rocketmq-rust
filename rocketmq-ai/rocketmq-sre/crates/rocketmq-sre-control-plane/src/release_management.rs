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

mod adapters;
mod api;
mod descriptors;
mod github_actions;
mod model;
mod notifications;
mod repository;
mod secret_provider;
mod service;

#[cfg(test)]
mod repository_tests;

pub(crate) use adapters::IntegrationOutboxWorker;
pub(crate) use api::routes;
pub(crate) use github_actions::{
    GithubSources, provider_routes as github_provider_routes, read_routes as github_read_routes,
};
pub(crate) use service::ReleaseManagementService;
