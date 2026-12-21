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
use std::io::{Read, Write};

use super::{OsStr, PrivateDir};

#[test]
fn private_recordings_are_exclusive_and_can_only_address_a_single_child() {
    let root = std::env::temp_dir().join(format!("recording-test-{}", uuid::Uuid::new_v4().simple()));
    let dir = PrivateDir::create(&root).unwrap();
    assert!(PrivateDir::create(&root).is_ok());
    let name = OsStr::new("segment.jsonl");
    let path = root.join(name);
    let mut writer = dir.create_file(name).unwrap();
    writer.write_all(b"first\n").unwrap();
    assert_eq!(dir.open_file(name).unwrap().metadata().unwrap().len(), 6);
    writer.write_all(b"second\n").unwrap();
    drop(writer);
    assert!(dir.create_file(name).is_err());
    assert!(PrivateDir::open(&path).is_err());
    for invalid in [
        "",
        ".",
        "..",
        "a/b",
        "../parent",
        "./alias",
        "segment.jsonl/",
        "/absolute",
    ] {
        let invalid = OsStr::new(invalid);
        assert!(dir.create_file(invalid).is_err());
        assert!(dir.open_file(invalid).is_err());
        assert!(dir.remove_file(invalid).is_err());
    }
    #[cfg(windows)]
    for invalid in [
        r"..\escape",
        "aux.log",
        r"C:\drive",
        "record:stream",
        "NUL",
        "trailing.",
    ] {
        assert!(dir.create_file(OsStr::new(invalid)).is_err());
    }
    let reopened = PrivateDir::open(&root).unwrap();
    assert_eq!(reopened.names().unwrap(), [name]);
    assert_eq!(reopened.names().unwrap(), [name]);
    let mut bytes = String::new();
    dir.open_file(name).unwrap().read_to_string(&mut bytes).unwrap();
    assert_eq!(bytes, "first\nsecond\n");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(root.metadata().unwrap().permissions().mode() & 0o777, 0o700);
        assert_eq!(path.metadata().unwrap().permissions().mode() & 0o777, 0o600);
    }
    reopened.remove_file(name).unwrap();
    assert!(dir.names().unwrap().is_empty());
    drop((dir, reopened));
    fs::remove_dir(root).unwrap();
}

#[test]
fn a_recording_writer_excludes_other_writers_and_restarts_after_release() {
    let root = std::env::temp_dir().join(format!("recording-test-{}", uuid::Uuid::new_v4().simple()));
    let first = PrivateDir::create(&root).unwrap();
    let second = PrivateDir::open(&root).unwrap();
    for _ in 0..2 {
        let lock = first.lock_writer().unwrap();
        assert!(second.lock_writer().is_err());
        assert!(second.names().unwrap().is_empty());
        assert!(second.remove_file(OsStr::new(".record.lock")).is_err());
        drop(lock);
        second.lock_writer().unwrap();
    }
    drop((first, second));
    fs::remove_dir_all(root).unwrap();
}

#[test]
#[cfg(unix)]
fn private_recording_checks_apply_to_existing_directories_files_and_links() {
    use std::os::unix::fs::{PermissionsExt, symlink};
    let base = std::env::temp_dir().join(format!("recording-test-{}", uuid::Uuid::new_v4().simple()));
    fs::create_dir(&base).unwrap();
    let root = base.join("flight");
    let private = PrivateDir::create(&root).unwrap();
    let name = OsStr::new("sample");
    let path = root.join(name);
    private.create_file(name).unwrap().write_all(b"keep").unwrap();
    fs::set_permissions(&root, fs::Permissions::from_mode(0o750)).unwrap();
    assert!(PrivateDir::open(&root).is_err());
    assert!(PrivateDir::create(&root).is_err());
    fs::set_permissions(&root, fs::Permissions::from_mode(0o700)).unwrap();
    fs::set_permissions(&path, fs::Permissions::from_mode(0o640)).unwrap();
    assert!(private.open_file(name).is_err());
    assert!(private.remove_file(name).is_err());
    fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
    fs::hard_link(&path, root.join("other")).unwrap();
    assert!(private.open_file(name).is_err());
    assert!(private.remove_file(name).is_err());
    fs::remove_file(root.join("other")).unwrap();
    symlink(&path, root.join("link")).unwrap();
    symlink(&root, base.join("shortcut")).unwrap();
    assert!(PrivateDir::open(&base.join("shortcut")).is_err());
    assert!(PrivateDir::create(&base.join("shortcut/new")).is_err());
    let linked = OsStr::new("link");
    assert!(private.create_file(linked).is_err());
    assert!(private.open_file(linked).is_err());
    assert!(private.remove_file(linked).is_err());
    fs::create_dir(root.join("nested")).unwrap();
    assert!(private.open_file(OsStr::new("nested")).is_err());
    symlink(&path, root.join(".record.lock")).unwrap();
    assert!(private.lock_writer().is_err());
    // Replacing the path never retargets an already validated directory.
    fs::rename(&root, base.join("moved")).unwrap();
    fs::create_dir(&root).unwrap();
    private.create_file(OsStr::new("next")).unwrap();
    assert!(base.join("moved/next").is_file());
    assert!(!root.join("next").exists());
    assert_eq!(fs::read(base.join("moved/sample")).unwrap(), b"keep");
    fs::remove_dir_all(base).unwrap();
}
