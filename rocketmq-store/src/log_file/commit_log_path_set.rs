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

//! CommitLog path normalization, recovery inventory, and allocation policy.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::fs;
use std::io;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;

use parking_lot::Mutex;

/// Utilization gap, in parts per million, within which roots count as equally used.
///
/// Free space is sampled one root at a time while this process and its
/// neighbours keep writing, so roots on one filesystem, or on similarly filled
/// disks, never report exactly the same ratio. Ranking them by that noise would
/// send consecutive segments to whichever root happened to sample lower;
/// treating them as tied lets allocation rotate between them instead.
const EQUAL_UTILIZATION_TOLERANCE_PPM: u128 = 10_000;

/// Store I/O boundary used by deterministic failure tests.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum StoreFaultPoint {
    CreateSegment,
    Preallocate,
    Append,
    Flush,
    Read,
    Truncate,
    Delete,
}

/// A per-Store fault source. Production uses [`NoopStoreFaultInjector`].
pub trait StoreFaultInjector: Send + Sync + std::fmt::Debug {
    fn should_fail(&self, point: StoreFaultPoint, root: &Path) -> bool;
}

#[derive(Debug, Default)]
struct NoopStoreFaultInjector;

impl StoreFaultInjector for NoopStoreFaultInjector {
    fn should_fail(&self, _point: StoreFaultPoint, _root: &Path) -> bool {
        false
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CommitLogSegmentOwner {
    pub(crate) offset: u64,
    pub(crate) root: PathBuf,
    pub(crate) path: PathBuf,
}

#[derive(Debug)]
struct CommitLogPathState {
    last_selected: Option<usize>,
    unhealthy: BTreeSet<PathBuf>,
    retired: BTreeSet<PathBuf>,
}

/// Validated CommitLog roots shared by recovery and allocation.
#[derive(Debug)]
pub(crate) struct CommitLogPathSet {
    roots: Vec<PathBuf>,
    writable: BTreeSet<PathBuf>,
    readonly: BTreeSet<PathBuf>,
    minimum_remaining_bytes: u64,
    state: Mutex<CommitLogPathState>,
    fault_injector: Arc<dyn StoreFaultInjector>,
}

impl CommitLogPathSet {
    pub(crate) fn try_new(
        writable: impl IntoIterator<Item = PathBuf>,
        readonly: impl IntoIterator<Item = PathBuf>,
        minimum_remaining_bytes: u64,
    ) -> io::Result<Self> {
        Self::try_new_with_fault_injector(
            writable,
            readonly,
            minimum_remaining_bytes,
            Arc::new(NoopStoreFaultInjector),
        )
    }

    pub(crate) fn try_new_with_fault_injector(
        writable: impl IntoIterator<Item = PathBuf>,
        readonly: impl IntoIterator<Item = PathBuf>,
        minimum_remaining_bytes: u64,
        fault_injector: Arc<dyn StoreFaultInjector>,
    ) -> io::Result<Self> {
        let mut writable_roots = BTreeSet::new();
        for root in writable {
            fs::create_dir_all(&root)?;
            writable_roots.insert(fs::canonicalize(root)?);
        }
        if writable_roots.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "CommitLog requires at least one writable root",
            ));
        }

        let mut readonly_roots = BTreeSet::new();
        for root in readonly {
            let canonical = fs::canonicalize(&root).map_err(|error| {
                io::Error::new(
                    error.kind(),
                    format!("read-only CommitLog root {} is unavailable: {error}", root.display()),
                )
            })?;
            readonly_roots.insert(canonical);
        }

        let writable_roots = writable_roots
            .difference(&readonly_roots)
            .cloned()
            .collect::<BTreeSet<_>>();
        if writable_roots.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "all configured CommitLog roots are read-only",
            ));
        }
        let mut roots = writable_roots.union(&readonly_roots).cloned().collect::<Vec<_>>();
        roots.sort();

        Ok(Self {
            roots,
            writable: writable_roots,
            readonly: readonly_roots,
            minimum_remaining_bytes,
            state: Mutex::new(CommitLogPathState {
                last_selected: None,
                unhealthy: BTreeSet::new(),
                retired: BTreeSet::new(),
            }),
            fault_injector,
        })
    }

    pub(crate) fn is_multipath(&self) -> bool {
        self.roots.len() > 1 || !self.readonly.is_empty()
    }

    pub(crate) fn roots(&self) -> &[PathBuf] {
        &self.roots
    }

    pub(crate) fn primary_writable_root(&self) -> &Path {
        self.writable.first().expect("validated writable CommitLog root")
    }

    pub(crate) fn scan_segments(&self, mapped_file_size: u64) -> io::Result<Vec<CommitLogSegmentOwner>> {
        let mut owners = BTreeMap::<u64, CommitLogSegmentOwner>::new();
        for root in &self.roots {
            let entries = fs::read_dir(root).map_err(|error| {
                io::Error::new(
                    error.kind(),
                    format!("failed to enumerate CommitLog root {}: {error}", root.display()),
                )
            })?;
            for entry in entries {
                let path = entry?.path();
                let metadata = fs::symlink_metadata(&path)?;
                if !metadata.file_type().is_file() {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("non-file entry blocks CommitLog recovery: {}", path.display()),
                    ));
                }
                let offset = parse_segment_offset(&path)?;
                let owner = CommitLogSegmentOwner {
                    offset,
                    root: root.clone(),
                    path: path.clone(),
                };
                if let Some(existing) = owners.insert(offset, owner) {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!(
                            "duplicate CommitLog segment owner for offset {offset}: {} and {}",
                            existing.path.display(),
                            path.display()
                        ),
                    ));
                }
            }
        }

        let owners = owners.into_values().collect::<Vec<_>>();
        if mapped_file_size == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "CommitLog mapped file size must be non-zero",
            ));
        }
        for pair in owners.windows(2) {
            let expected = pair[0]
                .offset
                .checked_add(mapped_file_size)
                .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "CommitLog segment offset overflow"))?;
            if pair[1].offset != expected {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "non-tail CommitLog gap or overlap: expected {expected}, found {}",
                        pair[1].offset
                    ),
                ));
            }
        }
        Ok(owners)
    }

    /// Returns the healthy writable roots that may receive a new segment, best first.
    ///
    /// Roots used within [`EQUAL_UTILIZATION_TOLERANCE_PPM`] of the least-used
    /// root come first, rotating from the root after the last selected one;
    /// the others follow in order of utilization.
    pub(crate) fn creation_candidates(&self, point: StoreFaultPoint) -> io::Result<Vec<PathBuf>> {
        let state = self.state.lock();
        let candidates = self
            .roots
            .iter()
            .enumerate()
            .filter(|(_, root)| {
                self.writable.contains(*root) && !state.retired.contains(*root) && !state.unhealthy.contains(*root)
            })
            .filter_map(|(index, root)| {
                if !root.is_dir() || self.fault_injector.should_fail(point, root) {
                    return None;
                }
                let stats = fs4::statvfs(root).ok()?;
                let total = stats.total_space();
                let available = stats.available_space();
                if total == 0 || available > total || available < self.minimum_remaining_bytes {
                    return None;
                }
                let used = total.saturating_sub(available);
                let ratio = (u128::from(used) * 1_000_000_u128) / u128::from(total);
                Some((ratio, index, root.clone()))
            })
            .collect::<Vec<_>>();
        if candidates.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::StorageFull,
                "no healthy writable CommitLog root has sufficient free space",
            ));
        }

        let start = state.last_selected.map_or(0, |last| (last + 1) % self.roots.len());
        Ok(order_candidates(candidates, start, self.roots.len()))
    }

    pub(crate) fn record_selected(&self, root: &Path) {
        if let Some(index) = self.roots.iter().position(|candidate| candidate == root) {
            self.state.lock().last_selected = Some(index);
        }
    }

    pub(crate) fn mark_unhealthy(&self, root: &Path) {
        self.state.lock().unhealthy.insert(root.to_path_buf());
    }

    pub(crate) fn retire(&self, root: &Path) -> io::Result<()> {
        let canonical = fs::canonicalize(root)?;
        if !self.roots.contains(&canonical) {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                format!("CommitLog root is not configured: {}", root.display()),
            ));
        }
        self.state.lock().retired.insert(canonical);
        Ok(())
    }

    pub(crate) fn should_fail(&self, point: StoreFaultPoint, path: &Path) -> bool {
        path.parent()
            .is_some_and(|root| self.fault_injector.should_fail(point, root))
    }
}

/// Orders `(utilization_ppm, root_index, root)` candidates for allocation.
///
/// Candidates within the equal-utilization tolerance of the least-used one
/// share rank zero and are ordered by rotation from `start`; the others are
/// ranked by utilization.
fn order_candidates(mut candidates: Vec<(u128, usize, PathBuf)>, start: usize, root_count: usize) -> Vec<PathBuf> {
    let least_used = candidates.iter().map(|(ratio, _, _)| *ratio).min().unwrap_or_default();
    candidates.sort_by_key(|(ratio, index, path)| {
        let rank = if *ratio <= least_used + EQUAL_UTILIZATION_TOLERANCE_PPM {
            0
        } else {
            *ratio
        };
        (rank, rotation_distance(*index, start, root_count), path.clone())
    });
    candidates.into_iter().map(|(_, _, root)| root).collect()
}

fn rotation_distance(index: usize, start: usize, len: usize) -> usize {
    if index >= start {
        index - start
    } else {
        len - start + index
    }
}

fn parse_segment_offset(path: &Path) -> io::Result<u64> {
    let name = path.file_name().and_then(|name| name.to_str()).ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("CommitLog segment has no UTF-8 file name: {}", path.display()),
        )
    })?;
    if name.len() != 20 || !name.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("unknown CommitLog segment entry: {}", path.display()),
        ));
    }
    name.parse::<u64>().map_err(|error| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("invalid CommitLog segment offset {}: {error}", path.display()),
        )
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn equal_utilization_tie_rotates_from_the_last_selected_root() {
        assert_eq!(rotation_distance(1, 1, 3), 0);
        assert_eq!(rotation_distance(2, 1, 3), 1);
        assert_eq!(rotation_distance(0, 1, 3), 2);
    }

    #[test]
    fn near_equal_utilization_rotates_instead_of_following_sampling_noise() {
        let first = PathBuf::from("a");
        let second = PathBuf::from("b");
        // Two roots on one filesystem, where `b` happened to sample lower.
        let noisy =
            || -> Vec<(u128, usize, PathBuf)> { vec![(500_003, 0, first.clone()), (500_000, 1, second.clone())] };
        assert_eq!(order_candidates(noisy(), 0, 2), vec![first.clone(), second.clone()]);
        assert_eq!(order_candidates(noisy(), 1, 2), vec![second.clone(), first.clone()]);

        // A clearly less-used root still comes first whatever the rotation says.
        let skewed = vec![(500_000, 0, first.clone()), (400_000, 1, second.clone())];
        assert_eq!(order_candidates(skewed, 0, 2), vec![second, first]);
    }

    #[test]
    fn duplicate_offsets_and_non_tail_gaps_fail_closed() {
        let temp = tempfile::tempdir().expect("tempdir");
        let first = temp.path().join("a");
        let second = temp.path().join("b");
        let paths = CommitLogPathSet::try_new([first.clone(), second.clone()], [], 0).expect("path set");
        fs::write(first.join("00000000000000000000"), [0_u8; 16]).expect("first segment");
        fs::write(second.join("00000000000000000000"), [0_u8; 16]).expect("duplicate segment");
        assert!(paths.scan_segments(16).is_err());

        fs::remove_file(second.join("00000000000000000000")).expect("remove duplicate");
        fs::write(second.join("00000000000000000032"), [0_u8; 16]).expect("gapped segment");
        assert!(paths.scan_segments(16).is_err());
    }
}
