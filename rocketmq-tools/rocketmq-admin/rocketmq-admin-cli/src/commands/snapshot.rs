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

//! Handoff only. Snapshot operations have no client, context or credential path.
pub(crate) mod file;
pub(super) use file::Destination;
pub(super) use publish::{Failure as SaveFailure, guarded_save};
mod publish;
mod report;
mod validate;
mod wire;

use std::path::{Path, PathBuf};
use std::sync::Arc;

use clap::Subcommand;
use rocketmq_admin_core::core::consumer_observation::QueueSample;
use rocketmq_admin_core::read_client_adapter::SnapshotMapping;
use zeroize::Zeroizing;

use super::task::{Operation, Report, Status, TaskOutput};
use validate::Evidence;
use wire::Window;

#[derive(Clone, Subcommand)]
pub enum SnapshotCommands {
    /// Compare the latest observations of two compatible files offline. No rates.
    Diff {
        before: PathBuf,
        after: PathBuf,
        #[command(flatten)]
        output: TaskOutput,
    },
    /// Recompute the two observations in one handoff offline. No cluster access.
    Replay {
        case: PathBuf,
        #[command(flatten)]
        output: TaskOutput,
    },
}

impl SnapshotCommands {
    pub(super) fn options(&self) -> (Operation, TaskOutput) {
        match self {
            Self::Diff { output, .. } => (Operation::SnapshotDiff, *output),
            Self::Replay { output, .. } => (Operation::SnapshotReplay, *output),
        }
    }

    pub(super) fn run(&self) -> Report {
        let result = match self {
            Self::Diff { before, after, .. } => read(before).and_then(|before| report::diff(before, read(after)?)),
            Self::Replay { case, .. } => read(case).map(report::replay),
        };
        result.unwrap_or_else(|(status, stage)| Report::failure(self.options().0, status, stage))
    }
}

type Problem = (Status, &'static str);

fn read(path: &Path) -> Result<Evidence, Problem> {
    let invalid = (Status::Invalid, "snapshot_format");
    let bytes = file::load(path).map_err(|error| match error.kind() {
        std::io::ErrorKind::InvalidData | std::io::ErrorKind::InvalidInput => invalid,
        _ => (Status::Failed, "snapshot_read"),
    })?;
    wire::decode(&bytes).and_then(Window::restore).ok_or(invalid)
}

pub(super) const KEY_ENV: &str = "ROCKETMQ_ADMIN_SNAPSHOT_KEY";

pub(super) struct Save {
    pub mapping: SnapshotMapping,
    dest: Arc<file::Destination>,
}

impl Save {
    pub(super) fn prepare(path: &Path) -> Result<Self, Problem> {
        let error = (Status::Invalid, "snapshot_key");
        let text = Zeroizing::new(std::env::var(KEY_ENV).map_err(|_| error)?);
        if text.len() != 64 || !text.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(error);
        }
        let mut key = Zeroizing::new([0; 32]);
        for (i, byte) in key.iter_mut().enumerate() {
            *byte = u8::from_str_radix(&text[2 * i..2 * i + 2], 16).map_err(|_| error)?;
        }
        let mapping = SnapshotMapping::try_new(&key).map_err(|_| error)?;
        let dest = file::Destination::prepare(path).map_err(|_| (Status::Failed, "snapshot_save"))?;
        Ok(Self {
            mapping,
            dest: Arc::new(dest),
        })
    }

    pub(super) fn stage(
        &self,
        first: &QueueSample,
        latest: &QueueSample,
        routes: [Option<String>; 2],
    ) -> Option<Box<Pending>> {
        if !first.queues.iter().chain(&latest.queues).any(|q| q.lag().is_some()) {
            return None;
        }
        Some(Box::new(Pending {
            dest: self.dest.clone(),
            window: Window::redact(&self.mapping, first, latest, routes),
        }))
    }
}

pub(super) struct Pending {
    dest: Arc<file::Destination>,
    window: Window,
}
