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

//! Create and check one explicit allow ACE for the process user. The OS checks
//! this DACL on open. Independently check each connected process before I/O.
use std::io;
use std::mem::offset_of;
use std::os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle};
use std::ptr::null_mut;

use windows_sys::Win32::Foundation::{LocalFree, HANDLE};
use windows_sys::Win32::Security::Authorization::{GetSecurityInfo, SE_FILE_OBJECT};
use windows_sys::Win32::Security::{
    AddAccessAllowedAce, CopySid, EqualSid, GetAce, GetLengthSid, GetSecurityDescriptorControl, GetTokenInformation,
    InitializeAcl, InitializeSecurityDescriptor, IsValidAcl, IsValidSid, SetSecurityDescriptorControl,
    SetSecurityDescriptorDacl, SetSecurityDescriptorOwner, TokenUser, ACCESS_ALLOWED_ACE, ACE_HEADER, ACL,
    ACL_REVISION, DACL_SECURITY_INFORMATION, OWNER_SECURITY_INFORMATION, PSID, SECURITY_ATTRIBUTES,
    SECURITY_DESCRIPTOR, SECURITY_MAX_SID_SIZE, SE_DACL_PROTECTED, TOKEN_QUERY,
};
use windows_sys::Win32::Storage::FileSystem::FILE_ALL_ACCESS;
use windows_sys::Win32::System::SystemServices::{
    ACCESS_ALLOWED_ACE_TYPE, SECURITY_DESCRIPTOR_REVISION, SE_TOKEN_USER,
};
use windows_sys::Win32::System::Threading::{
    GetCurrentProcess, OpenProcess, OpenProcessToken, PROCESS_QUERY_LIMITED_INFORMATION,
};

use super::denied;

/// A self-contained, DWORD-aligned SID with zeroed trailing bytes. TokenUser
/// itself contains a pointer into the query buffer and cannot be moved safely.
#[derive(PartialEq, Eq)]
#[repr(align(4))]
pub(super) struct User([u8; SECURITY_MAX_SID_SIZE as usize]);

impl User {
    pub(super) fn current() -> io::Result<Self> {
        // SAFETY: this process pseudo-handle is always valid and never closed.
        Self::query(unsafe { GetCurrentProcess() })
    }

    pub(super) fn check_peer(&self, pid: u32) -> io::Result<()> {
        // SAFETY: the OS validates the pipe's peer PID. No handle inheritance.
        let process = unsafe { OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, 0, pid) };
        if process.is_null() {
            return Err(denied());
        }
        // SAFETY: OpenProcess transferred one process handle to us.
        let process = unsafe { OwnedHandle::from_raw_handle(process) };
        if Self::query(process.as_raw_handle())? != *self {
            return Err(denied());
        }
        Ok(())
    }

    fn query(process: HANDLE) -> io::Result<Self> {
        let mut token = null_mut();
        // SAFETY: the caller keeps the process open, token is a writable output.
        if unsafe { OpenProcessToken(process, TOKEN_QUERY, &mut token) } == 0 {
            return Err(denied());
        }
        // SAFETY: a successful OpenProcessToken returns one owned handle.
        let token = unsafe { OwnedHandle::from_raw_handle(token) };
        let mut buffer = SE_TOKEN_USER::default();
        let mut length = 0;
        let mut user = User([0; SECURITY_MAX_SID_SIZE as usize]);
        // SAFETY: SE_TOKEN_USER has space and alignment for TOKEN_USER plus a
        // full SID. Only copy the valid query result while buffer is in place.
        if unsafe {
            GetTokenInformation(
                token.as_raw_handle(),
                TokenUser,
                (&raw mut buffer).cast(),
                size_of::<SE_TOKEN_USER>() as u32,
                &mut length,
            ) == 0
                || CopySid(
                    SECURITY_MAX_SID_SIZE,
                    user.0.as_mut_ptr().cast(),
                    buffer.Anonymous1.User.Sid,
                ) == 0
        } {
            return Err(denied());
        }
        Ok(user)
    }

    fn sid(&self) -> PSID {
        // Win32 spells SID input parameters as mutable pointers even for read-only APIs.
        self.0.as_ptr().cast_mut().cast()
    }

    /// All borrowed buffers stay in place until the synchronous creation call returns.
    pub(super) fn create<T>(&self, create: impl FnOnce(&mut SECURITY_ATTRIBUTES) -> io::Result<T>) -> io::Result<T> {
        const ACL_BYTES: usize = size_of::<ACL>() + size_of::<ACCESS_ALLOWED_ACE>() + SECURITY_MAX_SID_SIZE as usize;
        let mut storage = [0u32; ACL_BYTES.div_ceil(4)];
        let acl = storage.as_mut_ptr().cast();
        let mut descriptor = SECURITY_DESCRIPTOR::default();
        let sd = (&raw mut descriptor).cast();
        // SAFETY: the DWORD-aligned buffer can hold one full ACE. The descriptor
        // borrows that ACL and our SID until the creation callback returns.
        if unsafe {
            InitializeAcl(acl, ACL_BYTES as u32, ACL_REVISION) == 0
                || AddAccessAllowedAce(acl, ACL_REVISION, FILE_ALL_ACCESS, self.sid()) == 0
                || InitializeSecurityDescriptor(sd, SECURITY_DESCRIPTOR_REVISION) == 0
                || SetSecurityDescriptorOwner(sd, self.sid(), 0) == 0
                || SetSecurityDescriptorDacl(sd, 1, acl, 0) == 0
                || SetSecurityDescriptorControl(sd, SE_DACL_PROTECTED, SE_DACL_PROTECTED) == 0
        } {
            return Err(denied());
        }
        create(&mut SECURITY_ATTRIBUTES {
            nLength: size_of::<SECURITY_ATTRIBUTES>() as u32,
            lpSecurityDescriptor: sd,
            bInheritHandle: 0,
        })
    }

    pub(super) fn check_private(&self, object: &impl AsRawHandle) -> io::Result<()> {
        let mut owner = null_mut();
        let mut acl = null_mut();
        let mut sd = null_mut();
        // SAFETY: the object stays open and all requested outputs are writable.
        // The returned descriptor owns both owner and acl.
        let status = unsafe {
            GetSecurityInfo(
                object.as_raw_handle(),
                SE_FILE_OBJECT,
                OWNER_SECURITY_INFORMATION | DACL_SECURITY_INFORMATION,
                &mut owner,
                null_mut(),
                &mut acl,
                null_mut(),
                &mut sd,
            )
        };
        if status != 0 || sd.is_null() {
            return Err(denied());
        }
        let mut entry = null_mut();
        let mut control = 0;
        let mut revision = 0;
        // SAFETY: all pointers borrow the live descriptor. IsValidAcl and a
        // single entry are required before accessing ACE zero.
        let private = unsafe {
            !owner.is_null()
                && IsValidSid(owner) != 0
                && EqualSid(owner, self.sid()) != 0
                && GetSecurityDescriptorControl(sd, &mut control, &mut revision) != 0
                && control & SE_DACL_PROTECTED != 0
                && !acl.is_null()
                && IsValidAcl(acl) != 0
                && (*acl).AceCount == 1
                && GetAce(acl, 0, &mut entry) != 0
                && !entry.is_null()
                && self.only_user(entry.cast())
        };
        // SAFETY: GetSecurityInfo returned a single LocalAlloc allocation. No
        // pointers into it are accessed after this point.
        unsafe {
            LocalFree(sd);
        }
        private.then_some(()).ok_or_else(denied)
    }

    /// # Safety
    /// Entry must point to a live, DWORD-aligned ACE in a validated ACL.
    unsafe fn only_user(&self, entry: *const ACE_HEADER) -> bool {
        // SAFETY: all ACEs have a header and this user has a complete, valid SID.
        let (header, len) = unsafe { (*entry, GetLengthSid(self.sid()) as usize) };
        let offset = offset_of!(ACCESS_ALLOWED_ACE, SidStart);
        if u32::from(header.AceType) != ACCESS_ALLOWED_ACE_TYPE
            || header.AceFlags != 0
            || usize::from(header.AceSize) != offset + len
        {
            return false;
        }
        // SAFETY: the checked allow ACE contains the mask followed by exactly
        // len SID bytes. Compare their contents without trusting embedded sizes.
        unsafe {
            (*entry.cast::<ACCESS_ALLOWED_ACE>()).Mask == FILE_ALL_ACCESS
                && std::slice::from_raw_parts(entry.cast::<u8>().add(offset), len) == &self.0[..len]
        }
    }
}

#[test]
fn peer_check_compares_the_process_user_and_not_group_membership() {
    use windows_sys::Win32::Security::{CreateWellKnownSid, WinWorldSid};

    let pid = std::process::id();
    User::current().unwrap().check_peer(pid).unwrap();
    let mut group = User([0; SECURITY_MAX_SID_SIZE as usize]);
    let mut size = SECURITY_MAX_SID_SIZE;
    // SAFETY: the aligned output has room for the Everyone SID, which is
    // defined without a domain. The size parameter is initialized and writable.
    let ok = unsafe { CreateWellKnownSid(WinWorldSid, null_mut(), group.0.as_mut_ptr().cast(), &mut size) };
    assert_ne!(ok, 0);
    assert_eq!(
        group.check_peer(pid).unwrap_err().kind(),
        io::ErrorKind::PermissionDenied
    );
}
