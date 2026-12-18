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

use windows_sys::Win32::Foundation::{LocalFree, GENERIC_WRITE};
use windows_sys::Win32::Security::Authorization::{GetSecurityInfo, SE_FILE_OBJECT};
use windows_sys::Win32::Security::{
    EqualSid, GetAce, GetTokenInformation, IsValidAcl, IsValidSid, IsWellKnownSid, TokenUser,
    WinBuiltinAdministratorsSid, WinLocalSystemSid, ACCESS_ALLOWED_ACE, ACE_HEADER, DACL_SECURITY_INFORMATION,
    OWNER_SECURITY_INFORMATION, PSECURITY_DESCRIPTOR, PSID, SECURITY_ATTRIBUTES, SECURITY_MAX_SID_SIZE, TOKEN_QUERY,
    TOKEN_USER,
};
use windows_sys::Win32::Storage::FileSystem::{
    GetFileType, FILE_ATTRIBUTE_REPARSE_POINT, FILE_FLAG_OPEN_REPARSE_POINT, FILE_SHARE_READ, FILE_TYPE_DISK,
};
use windows_sys::Win32::System::SystemServices::{ACCESS_ALLOWED_ACE_TYPE, ACCESS_DENIED_ACE_TYPE};
use windows_sys::Win32::System::Threading::{GetCurrentProcess, OpenProcessToken};

struct Descriptor(PSECURITY_DESCRIPTOR);

impl Drop for Descriptor {
    fn drop(&mut self) {
        // SAFETY: The security APIs transfer one LocalAlloc allocation to their caller.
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
    let file = open_disk(path)?;
    verify_private(file)
}

/// Open a disk file without following its final reparse point. The snapshot
/// caller validates the directory separately. This does not check the DACL.
///
/// # Errors
/// Rejects open failures, reparse points and non-disk handles.
pub fn open_disk(path: &Path) -> io::Result<File> {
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
    Ok(file)
}

/// Verify the owner and DACL of an already opened file or directory.
/// The caller checks the handle type and rejects reparse points separately.
///
/// # Errors
/// Rejects inaccessible security descriptors, foreign owners and grants to
/// principals other than the current owner, SYSTEM and administrators.
pub fn verify_private(file: File) -> io::Result<File> {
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
    // SAFETY: owner is validated by the caller, sid is live inside the closure.
    with_user_sid(|sid| Ok(unsafe { EqualSid(owner, sid) } != 0)).unwrap_or(false)
}

fn with_user_sid<T>(f: impl FnOnce(PSID) -> io::Result<T>) -> io::Result<T> {
    let mut token = null_mut();
    // SAFETY: token is writable. The current process pseudo-handle is always live.
    if unsafe { OpenProcessToken(GetCurrentProcess(), TOKEN_QUERY, &mut token) } == 0 {
        return Err(denied());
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
    // The returned SID points inside this buffer, which stays in place until f returns.
    if unsafe {
        GetTokenInformation(
            token.as_raw_handle(),
            TokenUser,
            (&raw mut buffer).cast(),
            size_of::<UserBuffer>() as u32,
            &mut size,
        )
    } == 0
    {
        return Err(denied());
    }
    f(buffer.user.User.Sid)
}

/// Create with a protected DACL from the first open, even in a shared temp folder.
///
/// # Errors
/// Fails if the protected descriptor or exclusive new file cannot be created.
pub fn create_private(path: &Path) -> io::Result<File> {
    new_file(path, GENERIC_WRITE, 0)
}

/// Create a protected recording file that readers can open while it grows.
///
/// # Errors
/// Fails if the protected descriptor or exclusive new file cannot be created.
pub fn create_private_stream(path: &Path) -> io::Result<File> {
    use windows_sys::Win32::Storage::FileSystem::{FILE_READ_ATTRIBUTES, READ_CONTROL};

    // The writer verifies the file's link count and DACL on this same handle.
    new_file(
        path,
        GENERIC_WRITE | FILE_READ_ATTRIBUTES | READ_CONTROL,
        FILE_SHARE_READ,
    )
}

fn new_file(path: &Path, access: u32, share: u32) -> io::Result<File> {
    use windows_sys::Win32::Foundation::INVALID_HANDLE_VALUE;
    use windows_sys::Win32::Storage::FileSystem::{CreateFileW, CREATE_NEW, FILE_ATTRIBUTE_NORMAL};

    with_private_policy(path, |name, attributes| {
        // SAFETY: The path is NUL terminated and the descriptor remains live
        // through the synchronous, exclusive creation call.
        let handle = unsafe {
            CreateFileW(
                name.as_ptr(),
                access,
                share,
                attributes,
                CREATE_NEW,
                FILE_ATTRIBUTE_NORMAL,
                null_mut(),
            )
        };
        if handle == INVALID_HANDLE_VALUE {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: CreateFileW returned a new, exclusively owned disk handle.
        Ok(unsafe { File::from_raw_handle(handle) })
    })
}

/// Create a new directory with the same protected DACL as a private file.
///
/// # Errors
/// Rejects existing paths and any failure to create a protected directory.
pub fn create_private_directory(path: &Path) -> io::Result<()> {
    use windows_sys::Win32::Storage::FileSystem::CreateDirectoryW;

    with_private_policy(path, |name, attributes| {
        // SAFETY: The NUL-terminated name and the descriptor are valid for
        // this synchronous call.
        if unsafe { CreateDirectoryW(name.as_ptr(), attributes) } == 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    })
}

fn with_private_policy<T>(
    path: &Path,
    create: impl FnOnce(&[u16], &SECURITY_ATTRIBUTES) -> io::Result<T>,
) -> io::Result<T> {
    use std::os::windows::ffi::OsStrExt;
    use windows_sys::Win32::Security::Authorization::{
        ConvertSidToStringSidW, ConvertStringSecurityDescriptorToSecurityDescriptorW, SDDL_REVISION_1,
    };

    let sid = with_user_sid(|sid| {
        let mut output = null_mut();
        // SAFETY: sid is borrowed from the process token, output is writable.
        if unsafe { ConvertSidToStringSidW(sid, &mut output) } == 0 || output.is_null() {
            return Err(denied());
        }
        let _sid = Descriptor(output.cast());
        let mut length = 0;
        // SAFETY: output remains allocated until _sid is dropped. Its terminator is in bounds.
        while unsafe { *output.add(length) } != 0 {
            length += 1;
        }
        // SAFETY: the loop established that the first length code units are readable.
        String::from_utf16(unsafe { std::slice::from_raw_parts(output, length) }).map_err(|_| denied())
    })?;
    let policy: Vec<u16> = format!("D:P(A;;FA;;;{sid})(A;;FA;;;SY)(A;;FA;;;BA)")
        .encode_utf16()
        .chain([0])
        .collect();
    let mut descriptor = null_mut();
    // SAFETY: policy is NUL terminated and the descriptor output is writable.
    if unsafe {
        ConvertStringSecurityDescriptorToSecurityDescriptorW(
            policy.as_ptr(),
            SDDL_REVISION_1,
            &mut descriptor,
            null_mut(),
        )
    } == 0
        || descriptor.is_null()
    {
        return Err(denied());
    }
    let descriptor = Descriptor(descriptor);
    let attributes = SECURITY_ATTRIBUTES {
        nLength: size_of::<SECURITY_ATTRIBUTES>() as u32,
        lpSecurityDescriptor: descriptor.0,
        bInheritHandle: 0,
    };
    let mut name: Vec<u16> = path.as_os_str().encode_wide().collect();
    if name.contains(&0) {
        return Err(denied());
    }
    name.push(0);
    create(&name, &attributes)
}
