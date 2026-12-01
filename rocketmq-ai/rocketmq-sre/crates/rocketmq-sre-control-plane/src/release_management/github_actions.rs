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

mod history;
mod ingest;
mod source;

use axum::Router;
use axum::extract::DefaultBodyLimit;
use axum::routing::{get, post};

use crate::api::AppState;
pub(crate) use source::GithubSources;

/// This exact provider path authenticates the original bytes with GitHub's HMAC.
/// The public SRE reads retain normal bearer authentication and read auditing.
pub(crate) fn provider_routes() -> Router<AppState> {
    Router::new().route(
        "/integrations/github-actions/{source_id}/webhook",
        post(ingest::receive).layer(DefaultBodyLimit::max(256 * 1024)),
    )
}

pub(crate) fn read_routes() -> Router<AppState> {
    Router::new().route(
        "/v1/integrations/github-actions/observations",
        get(history::observations),
    )
}
