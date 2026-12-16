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

use std::os::unix::fs::symlink;

use super::*;

fn scratch_directory() -> PathBuf {
    let root = directory(true).unwrap();
    assert_eq!(fs::symlink_metadata(&root).unwrap().mode() & 0o7777, 0o700);
    let dir = root.join(format!("{:x}", getrandom::u64().unwrap()));
    DirBuilder::new().mode(0o700).create(&dir).unwrap();
    dir
}

#[test]
fn private_directory_rejects_links_loose_modes_and_other_users() {
    let dir = scratch_directory();
    let link = dir.join("alias");
    symlink(&dir, &link).unwrap();
    assert!(private_directory(&link).is_err());
    fs::remove_file(link).unwrap();
    fs::set_permissions(&dir, Permissions::from_mode(0o755)).unwrap();
    assert!(private_directory(&dir).is_err());
    assert!(publish(&dir.join("record.json"), b"data").is_err());
    assert_eq!(
        require_user(!geteuid().as_raw()).unwrap_err().kind(),
        io::ErrorKind::PermissionDenied
    );
    fs::remove_dir(dir).unwrap();
}

#[test]
fn records_are_exclusive_private_and_cleaned_up_by_identity() {
    let dir = scratch_directory();
    let path = dir.join("record.json");
    let record = publish(&path, b"original").unwrap();
    assert_eq!(open_record(&path).unwrap().metadata().unwrap().mode() & 0o7777, 0o600);
    assert!(publish(&path, b"conflict").is_err());
    assert_eq!(fs::read(&path).unwrap(), b"original");
    let alias = dir.join("other.json");
    symlink(&path, &alias).unwrap();
    assert!(open_record(&alias).is_err());
    assert!(publish(&alias, b"replacement").is_err());
    fs::remove_file(&alias).unwrap();
    fs::hard_link(&path, &alias).unwrap();
    assert!(open_record(&alias).is_err());
    fs::remove_file(alias).unwrap();
    fs::set_permissions(&path, Permissions::from_mode(0o640)).unwrap();
    assert!(open_record(&path).is_err());
    fs::remove_file(&path).unwrap();
    fs::write(&path, b"replacement").unwrap();
    drop(record);
    assert_eq!(fs::read(&path).unwrap(), b"replacement");
    fs::remove_file(path).unwrap();
    fs::remove_dir(dir).unwrap();
}

#[tokio::test]
async fn a_socket_must_be_private_and_cannot_be_redirected_or_replaced() {
    let dir = scratch_directory();
    let id = SessionId::from_bytes([1; 16]);
    let alias = SessionId::from_bytes([2; 16]);
    let path = socket_path(&dir, &id);
    let link = socket_path(&dir, &alias);
    let listener = Listener::bind(&dir, &id).unwrap();
    assert_eq!(fs::symlink_metadata(&path).unwrap().mode() & 0o7777, 0o600);
    assert!(Listener::bind(&dir, &id).is_err());
    symlink(&path, &link).unwrap();
    assert_eq!(
        connect(&dir, &alias).await.unwrap_err().kind(),
        io::ErrorKind::PermissionDenied
    );
    fs::remove_file(link).unwrap();
    fs::set_permissions(&path, Permissions::from_mode(0o660)).unwrap();
    assert_eq!(
        connect(&dir, &id).await.unwrap_err().kind(),
        io::ErrorKind::PermissionDenied
    );
    fs::remove_file(&path).unwrap();
    let replacement = Listener::bind(&dir, &id).unwrap();
    drop(listener);
    assert!(fs::symlink_metadata(&path).unwrap().file_type().is_socket());
    drop(replacement);
    fs::remove_dir(dir).unwrap();
}
