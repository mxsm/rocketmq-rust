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

//! Rules-only qualification of the explicitly pinned legacy fixture baseline.
//! New active pack versions require their own evidence and are not covered by
//! an older version's synthetic scenarios.

mod fixture;
mod live;
mod model;

pub use model::DiagnosticQualificationManifest;
pub use model::DiagnosticQualificationReport;
pub(crate) use model::DiagnosticQualificationSource;
pub use model::LiveQualificationConfig;
pub use model::QualificationScenario;

use std::path::Path;

/// Builds the pinned qualification-baseline manifest from the compiled registry.
///
/// # Errors
///
/// Returns an opaque evaluation failure when the registry or fixtures are invalid.
pub fn generated_manifest() -> Result<crate::EvalCompletion<DiagnosticQualificationManifest>, crate::EvalError> {
    match fixture::generated_manifest() {
        Ok(manifest) => Ok(crate::EvalCompletion::Completed(manifest)),
        Err(failure) => failure.into_boundary(),
    }
}

/// Loads and validates the committed diagnostic qualification manifest.
///
/// # Errors
///
/// Returns an opaque evaluation failure when the manifest cannot be loaded or validated.
pub fn load_committed_manifest(
    path: &Path,
) -> Result<crate::EvalCompletion<DiagnosticQualificationManifest>, crate::EvalError> {
    match fixture::load_committed_manifest(path) {
        Ok(manifest) => Ok(crate::EvalCompletion::Completed(manifest)),
        Err(failure) => failure.into_boundary(),
    }
}

/// Writes the generated diagnostic qualification manifest.
///
/// # Errors
///
/// Returns an opaque evaluation failure when generation, encoding, or writing fails.
pub fn write_generated_manifest(path: &Path) -> Result<crate::EvalCompletion<()>, crate::EvalError> {
    match fixture::write_generated_manifest(path) {
        Ok(()) => Ok(crate::EvalCompletion::Completed(())),
        Err(failure) => failure.into_boundary(),
    }
}

/// Runs the live qualification suite against the configured endpoints.
///
/// # Errors
///
/// Returns an opaque evaluation failure when setup, requests, queries, or assertions fail.
pub async fn run_live_qualification(
    config: &LiveQualificationConfig,
) -> Result<crate::EvalCompletion<DiagnosticQualificationReport>, crate::EvalError> {
    match live::run_live_qualification(config).await {
        Ok(report) => Ok(crate::EvalCompletion::Completed(report)),
        Err(failure) => failure.into_boundary(),
    }
}
