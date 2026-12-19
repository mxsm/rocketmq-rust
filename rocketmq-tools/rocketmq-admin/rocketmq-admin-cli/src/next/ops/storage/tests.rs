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

use std::fs;
use std::path::PathBuf;

use super::{Access, Error, Kind, LIMIT, PrivateDir, Storage};

const ID: &str = "0123aeff";

struct Log {
    root: PathBuf,
}

impl Log {
    fn new() -> Self {
        let root = std::env::temp_dir().join(format!("ops-{}", uuid::Uuid::new_v4().simple()));
        fs::create_dir(&root).unwrap();
        Self { root }
    }
    fn open(&self, access: Access) -> Result<Storage, Error> {
        Storage::open(&self.root.join("contexts.toml"), access)
    }
}

impl Drop for Log {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.root).unwrap();
    }
}

#[test]
fn reads_do_not_create_the_log_and_only_canonical_ids_can_address_files() {
    let log = Log::new();
    let storage = log.open(Access::Inspect).unwrap();
    assert!(storage.ids().unwrap().is_empty());
    assert!(storage.read(ID, Kind::Plan).unwrap().is_none());
    log.open(Access::Clean).unwrap().remove(ID, Kind::Result).unwrap();
    assert!(
        Storage::open(&log.root.join("missing/contexts.toml"), Access::Inspect)
            .unwrap()
            .ids()
            .unwrap()
            .is_empty()
    );
    assert!(Storage::open(std::path::Path::new("contexts.toml"), Access::Inspect).is_err());
    for invalid in ["", "0", "a23456789", "ABCDEF01", "../12345", "/1234567", "12abxyz0"] {
        assert!(storage.publish(invalid, Kind::Plan, b"{}").is_err());
        assert!(storage.read(invalid, Kind::Result).is_err());
        assert!(storage.remove(invalid, Kind::Plan).is_err());
    }
    assert!(storage.publish(ID, Kind::Result, b"{}").is_err());
    assert_eq!(fs::read_dir(&log.root).unwrap().count(), 0);
}

#[test]
fn one_intent_and_one_result_are_exclusive_and_cleanup_cannot_race_publication() {
    let log = Log::new();
    let storage = log.open(Access::Record).unwrap();
    storage.publish(ID, Kind::Plan, b"1").unwrap();
    assert!(matches!(storage.publish(ID, Kind::Plan, b"2"), Err(Error::Conflict)));
    assert!(log.open(Access::Clean).is_err());
    let reader = log.open(Access::Inspect).unwrap();
    assert_eq!(reader.read(ID, Kind::Plan).unwrap().unwrap(), b"1");
    assert!(reader.read(ID, Kind::Result).unwrap().is_none());
    assert!(log.open(Access::Record).is_ok());
    storage.publish(ID, Kind::Result, b"3").unwrap();
    assert!(matches!(storage.publish(ID, Kind::Result, b"4"), Err(Error::Conflict)));
    assert_eq!(storage.read(ID, Kind::Result).unwrap().unwrap(), b"3");
    let dir = PrivateDir::open(&log.root.join("ops")).unwrap();
    assert_eq!(dir.names().unwrap().len(), 2);
    drop(storage);
    assert!(log.open(Access::Clean).is_err());
    drop(reader);
    let storage = log.open(Access::Clean).unwrap();
    assert!(log.open(Access::Inspect).is_err());
    assert!(log.open(Access::Record).is_err());
    assert!(storage.remove(ID, Kind::Plan).is_err());
    storage.remove(ID, Kind::Result).unwrap();
    storage.remove(ID, Kind::Plan).unwrap();
    assert!(dir.names().unwrap().is_empty());
}

#[test]
fn unrelated_files_are_ignored_and_an_orphan_result_reserves_its_id() {
    let log = Log::new();
    let storage = log.open(Access::Record).unwrap();
    let dir = PrivateDir::create(&log.root.join("ops")).unwrap();
    for name in ["000.plan.json", "0123aeff.result.json", ".rmq-a.tmp", "readme"] {
        dir.create_file(name.as_ref()).unwrap();
    }
    assert!(matches!(storage.publish(ID, Kind::Plan, b"1"), Err(Error::Conflict)));
    storage.publish("ff00aa00", Kind::Plan, b"1").unwrap();
    storage.publish("00000000", Kind::Plan, b"2").unwrap();
    assert_eq!(storage.ids().unwrap(), ["00000000", "ff00aa00"]);
}

#[test]
fn record_size_is_capped_for_both_write_and_read() {
    let log = Log::new();
    let storage = log.open(Access::Record).unwrap();
    let bytes = vec![b' '; LIMIT + 1];
    assert!(matches!(storage.publish(ID, Kind::Plan, &bytes), Err(Error::Corrupt)));
    storage.publish(ID, Kind::Plan, &bytes[..LIMIT]).unwrap();
    assert_eq!(storage.read(ID, Kind::Plan).unwrap().unwrap().len(), LIMIT);
    let dir = PrivateDir::open(&log.root.join("ops")).unwrap();
    dir.create_file(&Kind::Result.name(ID).unwrap())
        .unwrap()
        .set_len(bytes.len() as u64)
        .unwrap();
    assert!(matches!(storage.read(ID, Kind::Result), Err(Error::Corrupt)));
}

#[test]
#[cfg(unix)]
fn private_permissions_and_link_checks_also_protect_cleanup() {
    use std::os::unix::fs::{PermissionsExt, symlink};

    let log = Log::new();
    let storage = log.open(Access::Record).unwrap();
    storage.publish(ID, Kind::Plan, b"1").unwrap();
    let ops = log.root.join("ops");
    let plan = ops.join(Kind::Plan.name(ID).unwrap());
    let result = ops.join(Kind::Result.name(ID).unwrap());
    assert_eq!(fs::metadata(&ops).unwrap().permissions().mode() & 0o777, 0o700);
    assert_eq!(fs::metadata(&plan).unwrap().permissions().mode() & 0o777, 0o600);

    drop(storage);
    fs::set_permissions(&ops, fs::Permissions::from_mode(0o750)).unwrap();
    assert!(log.open(Access::Inspect).is_err());
    assert!(log.open(Access::Record).is_err());
    fs::set_permissions(&ops, fs::Permissions::from_mode(0o700)).unwrap();
    let storage = log.open(Access::Clean).unwrap();
    fs::set_permissions(&plan, fs::Permissions::from_mode(0o640)).unwrap();
    assert!(storage.read(ID, Kind::Plan).is_err());
    assert!(storage.remove(ID, Kind::Plan).is_err());
    fs::set_permissions(&plan, fs::Permissions::from_mode(0o600)).unwrap();
    fs::hard_link(&plan, &result).unwrap();
    assert!(storage.read(ID, Kind::Plan).is_err());
    assert!(storage.remove(ID, Kind::Result).is_err());
    fs::remove_file(&result).unwrap();
    symlink(&plan, &result).unwrap();
    assert!(storage.read(ID, Kind::Result).is_err());
    assert!(storage.remove(ID, Kind::Result).is_err());
    assert_eq!(fs::read(&plan).unwrap(), b"1");

    let moved = log.root.join("other");
    fs::rename(&ops, &moved).unwrap();
    symlink(&moved, &ops).unwrap();
    assert_eq!(storage.ids().unwrap(), [ID]);
    drop(storage);
    for access in [Access::Inspect, Access::Record, Access::Clean] {
        assert!(log.open(access).is_err());
    }
}
