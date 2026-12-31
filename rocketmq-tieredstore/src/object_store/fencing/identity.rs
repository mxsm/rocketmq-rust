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

use std::io::{Error, ErrorKind, Result};
use std::path::Path;

use super::WriterId;
use crate::object_store::Digest;
use crate::provider::posix_file_segment::replace_file;
use crate::service::layout_migration::sync_directory;

/// Enough for many starts that ended before every queue was acquired.
const MAX_FORMER: usize = 1000;

/// The writer of this process and those of earlier processes of the same store.
/// Every process has its own ID, so of two Brokers with copies of one store
/// directory only the one that acquired a queue last can publish to it.
#[derive(Clone, Debug)]
pub struct WriterIdentity {
    id: WriterId,
    former: Vec<Digest>,
}

impl From<WriterId> for WriterIdentity {
    fn from(id: WriterId) -> Self {
        Self { id, former: Vec::new() }
    }
}

impl WriterIdentity {
    /// Create an ID and add it to the file with the IDs of this store. Call this
    /// once per process, while it holds the lock of the store directory.
    ///
    /// # Errors
    /// Reports a damaged file and any failure to replace it durably.
    pub async fn open(path: &Path) -> Result<Self> {
        let directory = path.parent().ok_or(ErrorKind::InvalidInput)?;
        tokio::fs::create_dir_all(directory).await?;
        let former: Vec<Digest> = match tokio::fs::read(path).await {
            Ok(bytes) => serde_json::from_slice(&bytes)?,
            Err(error) if error.kind() == ErrorKind::NotFound => Vec::new(),
            Err(error) => return Err(error),
        };
        let id = WriterId::fresh();
        let mut all = former.clone();
        all.push(id.digest());
        all.drain(..all.len().saturating_sub(MAX_FORMER));
        let temporary = path.with_extension("tmp");
        let mut file = tokio::fs::File::create(&temporary).await?;
        tokio::io::AsyncWriteExt::write_all(&mut file, &serde_json::to_vec(&all)?).await?;
        file.sync_all().await?;
        drop(file);
        replace_file(&temporary, path)?;
        sync_directory(directory).await.map_err(Error::other)?;
        Ok(Self { id, former })
    }

    pub fn id(&self) -> WriterId {
        self.id
    }

    pub(super) fn was(&self, writer: Digest) -> bool {
        self.former.contains(&writer)
    }
}
