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

use std::fs::File;
use std::io;
use std::os::windows::fs::{MetadataExt, OpenOptionsExt};
use std::os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle};
use std::path::{Component, Path, Prefix};
use std::ptr::null_mut;

use windows_sys::Win32::Foundation::LocalFree;
use windows_sys::Win32::Security::Authorization::{GetSecurityInfo, SE_FILE_OBJECT};
use windows_sys::Win32::Security::{
    ACCESS_ALLOWED_ACE, ACE_HEADER, DACL_SECURITY_INFORMATION, EqualSid, GetAce, GetTokenInformation, IsValidAcl,
    IsValidSid, IsWellKnownSid, OWNER_SECURITY_INFORMATION, PSECURITY_DESCRIPTOR, PSID, SECURITY_MAX_SID_SIZE,
    TOKEN_QUERY, TOKEN_USER, TokenUser, WinBuiltinAdministratorsSid, WinLocalSystemSid,
};
use windows_sys::Win32::Storage::FileSystem::{
    FILE_ATTRIBUTE_REPARSE_POINT, FILE_FLAG_OPEN_REPARSE_POINT, FILE_SHARE_READ, FILE_TYPE_DISK, GetFileType,
};
use windows_sys::Win32::System::SystemServices::{ACCESS_ALLOWED_ACE_TYPE, ACCESS_DENIED_ACE_TYPE};
use windows_sys::Win32::System::Threading::{GetCurrentProcess, OpenProcessToken};

struct Descriptor(PSECURITY_DESCRIPTOR);

impl Drop for Descriptor {
    fn drop(&mut self) {
        // SAFETY: GetSecurityInfo transfers this single allocation to its caller.
        unsafe {
            LocalFree(self.0);
        }
    }
}

fn denied() -> io::Error {
    io::ErrorKind::PermissionDenied.into()
}

pub(super) fn open_private(path: &Path) -> io::Result<File> {
    // Reject UNC and device namespaces before attempting any I/O.
    if !matches!(path.components().next(), Some(Component::Prefix(prefix)) if matches!(prefix.kind(),Prefix::Disk(_)))
        || path
            .components()
            .any(|part| matches!(part, Component::Normal(name) if name.as_encoded_bytes().contains(&b':')))
    {
        return Err(denied());
    }
    let file = File::options()
        .read(true)
        .share_mode(FILE_SHARE_READ)
        .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT)
        .open(path)?;
    // SAFETY: file owns an open handle throughout this call.
    if unsafe { GetFileType(file.as_raw_handle()) } != FILE_TYPE_DISK
        || file.metadata()?.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0
    {
        return Err(denied());
    }
    let mut owner = null_mut();
    let mut acl = null_mut();
    let mut descriptor = null_mut();
    // SAFETY: all requested outputs have the declared pointer types. The
    // owner and DACL borrow the returned security descriptor.
    let status = unsafe {
        GetSecurityInfo(
            file.as_raw_handle(),
            SE_FILE_OBJECT,
            OWNER_SECURITY_INFORMATION | DACL_SECURITY_INFORMATION,
            &mut owner,
            null_mut(),
            &mut acl,
            null_mut(),
            &mut descriptor,
        )
    };
    if status != 0 || descriptor.is_null() {
        return Err(denied());
    }
    let _descriptor = Descriptor(descriptor);
    if owner.is_null() || acl.is_null() {
        return Err(denied());
    }
    // SAFETY: GetSecurityInfo returned owner and ACL in the live descriptor.
    if unsafe { IsValidSid(owner) == 0 || IsValidAcl(acl) == 0 || !current_owner(owner) } {
        return Err(denied());
    }
    // SAFETY: the DACL was validated and remains owned by _descriptor.
    for index in 0..u32::from(unsafe { (*acl).AceCount }) {
        let mut entry = null_mut();
        // SAFETY: index is bounded by the validated DACL and entry is an output.
        if unsafe { GetAce(acl, index, &mut entry) } == 0 || entry.is_null() {
            return Err(denied());
        }
        // SAFETY: GetAce returns a DWORD-aligned ACE with a common header.
        let header = unsafe { *entry.cast::<ACE_HEADER>() };
        match u32::from(header.AceType) {
            ACCESS_DENIED_ACE_TYPE => continue,
            ACCESS_ALLOWED_ACE_TYPE => {}
            _ => return Err(denied()),
        }
        // A SID has an eight-byte header and four bytes per subauthority.
        let offset = std::mem::offset_of!(ACCESS_ALLOWED_ACE, SidStart);
        let size = usize::from(header.AceSize);
        if size < offset + 8 {
            return Err(denied());
        }
        // SAFETY: the minimum SID header lies within this allow ACE.
        let sid = unsafe { entry.cast::<u8>().add(offset) };
        // SAFETY: byte 1 of the checked SID header is SubAuthorityCount.
        if offset + 8 + 4 * usize::from(unsafe { *sid.add(1) }) > size {
            return Err(denied());
        }
        let sid = sid.cast();
        // SAFETY: the complete SID fits in the ACE. Validate it before comparison.
        let trusted = unsafe {
            IsValidSid(sid) != 0
                && (EqualSid(sid, owner) != 0
                    || IsWellKnownSid(sid, WinLocalSystemSid) != 0
                    || IsWellKnownSid(sid, WinBuiltinAdministratorsSid) != 0)
        };
        if !trusted {
            return Err(denied());
        }
    }
    Ok(file)
}

/// # Safety
/// owner must point to a validated SID that stays alive throughout this call.
unsafe fn current_owner(owner: PSID) -> bool {
    let mut token = null_mut();
    // SAFETY: token is writable. The current process pseudo-handle is always live.
    if unsafe { OpenProcessToken(GetCurrentProcess(), TOKEN_QUERY, &mut token) } == 0 {
        return false;
    }
    // SAFETY: successful OpenProcessToken transferred ownership of this handle.
    let token = unsafe { OwnedHandle::from_raw_handle(token) };
    #[repr(C)]
    struct UserBuffer {
        user: TOKEN_USER,
        sid: [u8; SECURITY_MAX_SID_SIZE as usize],
    }
    let mut buffer = UserBuffer {
        user: TOKEN_USER::default(),
        sid: [0; SECURITY_MAX_SID_SIZE as usize],
    };
    let mut size = 0;
    // SAFETY: buffer is aligned for TOKEN_USER with room for a complete SID.
    // Both SIDs are borrowed only for the comparison before the buffer moves.
    unsafe {
        GetTokenInformation(
            token.as_raw_handle(),
            TokenUser,
            (&raw mut buffer).cast(),
            size_of::<UserBuffer>() as u32,
            &mut size,
        ) != 0
            && EqualSid(owner, buffer.user.User.Sid) != 0
    }
}
