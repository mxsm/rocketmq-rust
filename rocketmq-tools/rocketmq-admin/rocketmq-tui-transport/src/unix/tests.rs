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

#[tokio::test]
async fn abandoned_lease_retires_only_the_published_record_and_socket() -> io::Result<()> {
    for replace_socket in [false, true] {
        let dir = scratch_directory();
        let id = SessionId::from_bytes([7; 16]);
        let socket = socket_path(&dir, &id);
        let path = socket.with_extension("json");
        let lease = path.with_extension("lease");
        let listener = Listener::bind(&dir, &id)?;
        let record = listener.publish(&path, b"window")?;
        assert_eq!(fs::symlink_metadata(&lease)?.mode() & 0o7777, 0o600);
        check_publisher(&path, &open_record(&path)?)?;
        let replacement = if replace_socket {
            fs::remove_file(&socket)?;
            Some(Listener::bind(&dir, &id)?)
        } else {
            None
        };
        // Model the kernel releasing the publisher's lock without running
        // any destructors. The original files are still on disk.
        let concurrent = open_record(&path)?;
        record.file.unlock()?;
        assert_eq!(
            check_publisher(&path, &open_record(&path)?).unwrap_err().kind(),
            io::ErrorKind::NotFound
        );
        assert!(!path.try_exists()? && !lease.try_exists()?);
        assert_eq!(
            check_publisher(&path, &concurrent).unwrap_err().kind(),
            io::ErrorKind::NotFound
        );
        assert_eq!(socket.try_exists()?, replace_socket);
        drop((record, listener, replacement));
        fs::remove_dir(dir)?;
    }
    Ok(())
}

#[tokio::test]
async fn discovery_never_unlinks_a_regular_file_at_the_socket_path() -> io::Result<()> {
    let dir = scratch_directory();
    let id = SessionId::from_bytes([9; 16]);
    let socket = socket_path(&dir, &id);
    let path = socket.with_extension("json");
    let listener = Listener::bind(&dir, &id)?;
    let record = listener.publish(&path, b"window")?;
    fs::remove_file(&socket)?;
    fs::write(&socket, b"keep")?;
    // Model device/inode reuse after an unclean shutdown.
    let meta = fs::symlink_metadata(&socket)?;
    fs::set_permissions(&socket, Permissions::from_mode(0o600))?;
    let identity = [record._name.dev, record._name.ino, meta.dev(), meta.ino()];
    fs::write(path.with_extension("lease"), serde_json::to_vec(&identity)?)?;
    record.file.unlock()?;
    assert_eq!(
        check_publisher(&path, &open_record(&path)?).unwrap_err().kind(),
        io::ErrorKind::NotFound
    );
    assert_eq!(fs::read(&socket)?, b"keep");
    drop((record, listener));
    fs::remove_file(socket)?;
    fs::remove_dir(dir)?;
    Ok(())
}

#[tokio::test]
async fn an_unlocked_legacy_or_replaced_record_is_never_deleted() -> io::Result<()> {
    let dir = scratch_directory();
    let id = SessionId::from_bytes([8; 16]);
    let socket = socket_path(&dir, &id);
    let path = socket.with_extension("json");
    let listener = Listener::bind(&dir, &id)?;
    let original = publish(&path, b"legacy")?;
    original.file.unlock()?;
    check_publisher(&path, &open_record(&path)?)?;
    assert_eq!(fs::read(&path)?, b"legacy");
    drop(original);
    let record = listener.publish(&path, b"window")?;
    fs::remove_file(&path)?;
    let replacement = publish(&path, b"replacement")?;
    replacement.file.unlock()?;
    assert!(check_publisher(&path, &open_record(&path)?).is_err());
    assert_eq!(fs::read(&path)?, b"replacement");
    assert!(socket.try_exists()?);
    drop((record, listener, replacement));
    fs::remove_dir(dir)?;
    Ok(())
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
        check_endpoint(&dir, &alias).unwrap_err().kind(),
        io::ErrorKind::PermissionDenied
    );
    fs::remove_file(link).unwrap();
    fs::set_permissions(&path, Permissions::from_mode(0o660)).unwrap();
    assert_eq!(
        check_endpoint(&dir, &id).unwrap_err().kind(),
        io::ErrorKind::PermissionDenied
    );
    fs::remove_file(&path).unwrap();
    let replacement = Listener::bind(&dir, &id).unwrap();
    drop(listener);
    assert!(fs::symlink_metadata(&path).unwrap().file_type().is_socket());
    drop(replacement);
    fs::remove_dir(dir).unwrap();
}
