use crate::ipc::crypto::{hex_encode, random_bytes};
use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};
use std::fs;
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

pub const ENDPOINT_FILE_NAME: &str = "endpoint.json";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EndpointMetadata {
    pub v: u32,
    pub daemon_generation: u64,
    pub pid: u32,
    pub owner_id: String,
    pub transport: String,
    pub endpoint_name: String,
    pub started_at_utc_ms: i64,
}

fn now_utc_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

pub const OPERATOR_ENDPOINT_FILE_NAME: &str = "operator-endpoint.json";

pub fn endpoint_path(state_dir: &Path) -> PathBuf {
    state_dir.join(ENDPOINT_FILE_NAME)
}

pub fn write_endpoint_metadata(state_dir: &Path, meta: &EndpointMetadata) -> Result<()> {
    write_endpoint_metadata_named(state_dir, ENDPOINT_FILE_NAME, meta)
}

pub fn write_endpoint_metadata_named(
    state_dir: &Path,
    file_name: &str,
    meta: &EndpointMetadata,
) -> Result<()> {
    let target = state_dir.join(file_name);
    let tmp = state_dir.join(format!(
        ".endpoint.{}.{}.tmp",
        std::process::id(),
        hex_encode(&random_bytes::<8>()?)
    ));
    let data = serde_json::to_vec_pretty(meta)?;
    write_owner_only_file(&tmp, &data, true)?;
    if let Err(err) = fs::rename(&tmp, &target) {
        let _ = fs::remove_file(&tmp);
        return Err(err).context("failed to publish endpoint metadata");
    }
    Ok(())
}

pub fn read_endpoint_metadata(state_dir: &Path) -> Result<EndpointMetadata> {
    read_endpoint_metadata_named(state_dir, ENDPOINT_FILE_NAME)
}

pub fn read_endpoint_metadata_named(state_dir: &Path, file_name: &str) -> Result<EndpointMetadata> {
    let path = state_dir.join(file_name);
    let bytes = read_verified_owner_only_file(&path)?;
    let meta: EndpointMetadata =
        serde_json::from_slice(&bytes).context("invalid endpoint metadata JSON")?;
    if meta.v != 1 {
        bail!("unsupported endpoint metadata version: {}", meta.v);
    }
    Ok(meta)
}

pub fn remove_endpoint_metadata(state_dir: &Path, daemon_generation: u64) {
    remove_endpoint_metadata_named(state_dir, ENDPOINT_FILE_NAME, daemon_generation);
}

pub fn remove_endpoint_metadata_named(state_dir: &Path, file_name: &str, daemon_generation: u64) {
    let path = state_dir.join(file_name);
    if let Ok(existing) = read_endpoint_metadata_named(state_dir, file_name)
        && existing.daemon_generation == daemon_generation
    {
        let _ = fs::remove_file(&path);
    }
}

pub fn current_owner_id() -> Result<String> {
    platform::current_owner_id()
}

pub fn validate_private_state_dir(path: &Path) -> Result<PathBuf> {
    if path.as_os_str().is_empty() {
        bail!("state directory path must not be empty");
    }
    platform::ensure_private_dir(path)
}

pub fn ensure_private_subdir(parent: &Path, name: &str) -> Result<PathBuf> {
    let sub = parent.join(name);
    platform::ensure_private_dir(&sub)
}

/// Atomically create a new owner-only regular file (rejects pre-existing path unless `replace` is true).
pub fn write_owner_only_file(path: &Path, bytes: &[u8], replace: bool) -> Result<()> {
    platform::write_owner_only_file(path, bytes, replace)
}

/// Verify the path is a regular file (not symlink/reparse point) owned by the current OS user,
/// with private access where enforced by the OS, before reading its contents.
pub fn read_verified_owner_only_file(path: &Path) -> Result<Vec<u8>> {
    platform::read_verified_owner_only_file(path)
}

pub struct LocalListener {
    inner: platform::PlatformListener,
    pub metadata: EndpointMetadata,
}

impl LocalListener {
    pub fn bind(state_dir: &Path, daemon_generation: u64) -> Result<Self> {
        Self::bind_named(
            state_dir,
            ENDPOINT_FILE_NAME,
            "daemon.sock",
            daemon_generation,
        )
    }

    pub fn bind_named(
        state_dir: &Path,
        endpoint_file: &str,
        unix_socket_name: &str,
        daemon_generation: u64,
    ) -> Result<Self> {
        let owner_id = current_owner_id()?;
        let (inner, transport, endpoint_name) =
            platform::PlatformListener::bind_inner(state_dir, unix_socket_name)?;
        let metadata = EndpointMetadata {
            v: 1,
            daemon_generation,
            pid: std::process::id(),
            owner_id,
            transport: transport.to_owned(),
            endpoint_name,
            started_at_utc_ms: now_utc_ms(),
        };
        if let Err(err) = write_endpoint_metadata_named(state_dir, endpoint_file, &metadata) {
            inner.signal_shutdown();
            return Err(err);
        }
        Ok(Self { inner, metadata })
    }

    pub fn accept(&self) -> io::Result<Option<LocalStream>> {
        self.inner.accept().map(|opt| opt.map(LocalStream))
    }

    pub fn signal_shutdown(&self) {
        self.inner.signal_shutdown();
    }
}

pub struct LocalStream(platform::PlatformStream);

impl LocalStream {
    pub fn connect(state_dir: &Path) -> Result<(Self, EndpointMetadata)> {
        Self::connect_named(state_dir, ENDPOINT_FILE_NAME)
    }

    pub fn connect_named(
        state_dir: &Path,
        endpoint_file: &str,
    ) -> Result<(Self, EndpointMetadata)> {
        let validated_dir = validate_private_state_dir(state_dir)?;
        let meta = read_endpoint_metadata_named(&validated_dir, endpoint_file)?;
        let my_owner = current_owner_id()?;
        if meta.owner_id != my_owner {
            bail!("endpoint metadata owner mismatch");
        }
        let stream = platform::PlatformStream::connect(&meta)?;
        Ok((Self(stream), meta))
    }

    pub fn split(self) -> (LocalReader, LocalWriter, IoShutdown) {
        let (r, w, s) = self.0.split();
        (LocalReader(r), LocalWriter(w), IoShutdown(s))
    }
}

pub struct LocalReader(platform::PlatformReader);

impl LocalReader {
    pub fn set_read_timeout(&mut self, timeout: Option<std::time::Duration>) -> io::Result<()> {
        self.0.set_read_timeout(timeout)
    }
}

impl Read for LocalReader {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        self.0.read(buf)
    }
}

pub struct LocalWriter(platform::PlatformWriter);

impl LocalWriter {
    pub fn set_write_timeout(&mut self, timeout: Option<std::time::Duration>) -> io::Result<()> {
        self.0.set_write_timeout(timeout)
    }
}

impl Write for LocalWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0.write(buf)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.0.flush()
    }
}

#[derive(Clone)]
pub struct IoShutdown(Arc<platform::ShutdownHandle>);

impl IoShutdown {
    pub fn trigger(&self) {
        self.0.trigger();
    }
}

#[cfg(windows)]
mod platform {
    use super::*;
    use crate::ipc::crypto::sha256_hex;
    use std::ffi::OsStr;
    use std::os::windows::ffi::OsStrExt;
    use std::ptr;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicBool, Ordering};
    use windows_sys::Win32::Foundation::{
        CloseHandle, ERROR_ACCESS_DENIED, ERROR_ALREADY_EXISTS, ERROR_BROKEN_PIPE,
        ERROR_FILE_EXISTS, ERROR_IO_PENDING, ERROR_MORE_DATA, ERROR_NO_DATA,
        ERROR_OPERATION_ABORTED, ERROR_PIPE_BUSY, ERROR_PIPE_CONNECTED, GetLastError, HANDLE,
        INVALID_HANDLE_VALUE, LocalFree, WAIT_OBJECT_0,
    };
    use windows_sys::Win32::Security::Authorization::{
        ConvertSidToStringSidW, ConvertStringSecurityDescriptorToSecurityDescriptorW,
        GetSecurityInfo, SE_FILE_OBJECT, SE_KERNEL_OBJECT, SetSecurityInfo,
    };
    use windows_sys::Win32::Security::{
        EqualSid, GetSecurityDescriptorOwner, GetTokenInformation, OWNER_SECURITY_INFORMATION,
        PSID, SECURITY_ATTRIBUTES, TOKEN_INFORMATION_CLASS, TOKEN_QUERY, TokenOwner, TokenUser,
    };
    use windows_sys::Win32::Storage::FileSystem::{
        BY_HANDLE_FILE_INFORMATION, CREATE_ALWAYS, CREATE_NEW, CreateDirectoryW, CreateFileW,
        FILE_ATTRIBUTE_DIRECTORY, FILE_ATTRIBUTE_NORMAL, FILE_ATTRIBUTE_REPARSE_POINT,
        FILE_FLAG_BACKUP_SEMANTICS, FILE_FLAG_FIRST_PIPE_INSTANCE, FILE_FLAG_OPEN_REPARSE_POINT,
        FILE_FLAG_OVERLAPPED, FILE_GENERIC_READ, FILE_GENERIC_WRITE, GetFileInformationByHandle,
        OPEN_EXISTING, ReadFile, SECURITY_IDENTIFICATION, SECURITY_SQOS_PRESENT, WriteFile,
    };
    use windows_sys::Win32::System::IO::{CancelIoEx, GetOverlappedResult, OVERLAPPED};
    use windows_sys::Win32::System::Pipes::{
        ConnectNamedPipe, CreateNamedPipeW, DisconnectNamedPipe, ImpersonateNamedPipeClient,
        PIPE_READMODE_BYTE, PIPE_REJECT_REMOTE_CLIENTS, PIPE_TYPE_BYTE, PIPE_WAIT,
    };
    use windows_sys::Win32::System::Threading::{
        CreateEventW, GetCurrentProcess, GetCurrentThread, OpenProcessToken, OpenThreadToken,
        ResetEvent, SetEvent, WaitForMultipleObjects,
    };

    const SDDL_REVISION_1: u32 = 1;
    const PIPE_ACCESS_DUPLEX: u32 = 0x0000_0003;
    const PIPE_UNLIMITED_INSTANCES: u32 = 255;
    const PIPE_BUF_BYTES: u32 = 65_536;
    const INFINITE: u32 = 0xFFFF_FFFF;
    const WAIT_TIMEOUT: u32 = 0x0000_0102;
    const GENERIC_READ_WRITE: u32 = FILE_GENERIC_READ | FILE_GENERIC_WRITE;

    struct OwnedHandle(HANDLE);

    // SAFETY: Windows kernel handles owned exclusively by `OwnedHandle` may be sent and shared
    // across threads as required for overlapped I/O and shutdown signaling.
    unsafe impl Send for OwnedHandle {}
    unsafe impl Sync for OwnedHandle {}

    impl OwnedHandle {
        fn raw(&self) -> HANDLE {
            self.0
        }
    }

    impl Drop for OwnedHandle {
        fn drop(&mut self) {
            if !self.0.is_null() && self.0 != INVALID_HANDLE_VALUE {
                // SAFETY: `self.0` is an exclusively owned valid Win32 handle.
                unsafe {
                    CloseHandle(self.0);
                }
            }
        }
    }

    struct LocalAllocGuard(*mut core::ffi::c_void);

    impl Drop for LocalAllocGuard {
        fn drop(&mut self) {
            if !self.0.is_null() {
                // SAFETY: Pointer was returned by a Win32 API documented to allocate via LocalAlloc.
                unsafe {
                    LocalFree(self.0);
                }
            }
        }
    }

    struct RevertGuard(bool);

    impl Drop for RevertGuard {
        fn drop(&mut self) {
            if self.0 {
                // SAFETY: Balances a successful `ImpersonateNamedPipeClient` on the current thread.
                unsafe {
                    let _ = windows_sys::Win32::Security::RevertToSelf();
                }
            }
        }
    }

    fn to_wide(s: &OsStr) -> Vec<u16> {
        s.encode_wide().chain(std::iter::once(0)).collect()
    }

    fn to_wide_str(s: &str) -> Vec<u16> {
        to_wide(OsStr::new(s))
    }

    fn create_event(manual_reset: bool) -> io::Result<OwnedHandle> {
        // SAFETY: Null security attributes and null name create a private anonymous event handle.
        let h = unsafe { CreateEventW(ptr::null(), manual_reset as i32, 0, ptr::null()) };
        if h.is_null() || h == INVALID_HANDLE_VALUE {
            return Err(io::Error::last_os_error());
        }
        Ok(OwnedHandle(h))
    }

    fn current_user_sid_bytes() -> Result<Vec<u8>> {
        let mut token: HANDLE = ptr::null_mut();
        // SAFETY: `GetCurrentProcess()` returns a pseudo-handle valid for the lifetime of the process.
        if unsafe { OpenProcessToken(GetCurrentProcess(), TOKEN_QUERY, &mut token) } == 0 {
            return Err(io::Error::last_os_error()).context("OpenProcessToken failed");
        }
        let token = OwnedHandle(token);
        token_user_sid_bytes(token.raw())
    }

    fn token_user_sid_bytes(token: HANDLE) -> Result<Vec<u8>> {
        token_sid_bytes(token, TokenUser)
    }

    /// The owner that new objects of this process get by default. For an elevated process it can
    /// be the Administrators group instead of the user.
    fn default_owner_sid_bytes() -> Result<Vec<u8>> {
        let mut token: HANDLE = ptr::null_mut();
        // SAFETY: `GetCurrentProcess()` returns a pseudo-handle valid for the lifetime of the process.
        if unsafe { OpenProcessToken(GetCurrentProcess(), TOKEN_QUERY, &mut token) } == 0 {
            return Err(io::Error::last_os_error()).context("OpenProcessToken failed");
        }
        let token = OwnedHandle(token);
        token_sid_bytes(token.raw(), TokenOwner)
    }

    /// `class` must be `TokenUser` or `TokenOwner`.
    fn token_sid_bytes(token: HANDLE, class: TOKEN_INFORMATION_CLASS) -> Result<Vec<u8>> {
        let mut needed: u32 = 0;
        // SAFETY: First call queries the required buffer size.
        unsafe {
            GetTokenInformation(token, class, ptr::null_mut(), 0, &mut needed);
        }
        if needed == 0 {
            return Err(io::Error::last_os_error())
                .context("GetTokenInformation size query failed");
        }
        let mut buf = vec![0u8; needed as usize];
        // SAFETY: `buf` has size `needed` and the call writes the structure of `class` plus trailing SID.
        if unsafe {
            GetTokenInformation(token, class, buf.as_mut_ptr().cast(), needed, &mut needed)
        } == 0
        {
            return Err(io::Error::last_os_error()).context("GetTokenInformation failed");
        }
        // SAFETY: Both structures start with the SID pointer; the buffer may be unaligned.
        let sid: PSID = unsafe { buf.as_ptr().cast::<PSID>().read_unaligned() };
        let sid_len = unsafe { windows_sys::Win32::Security::GetLengthSid(sid) };
        if sid_len == 0 {
            bail!("GetLengthSid returned 0");
        }
        let mut out = vec![0u8; sid_len as usize];
        // SAFETY: `out` has capacity `sid_len` returned by `GetLengthSid`.
        if unsafe { windows_sys::Win32::Security::CopySid(sid_len, out.as_mut_ptr().cast(), sid) }
            == 0
        {
            return Err(io::Error::last_os_error()).context("CopySid failed");
        }
        Ok(out)
    }

    fn sid_to_string(sid_bytes: &[u8]) -> Result<String> {
        let mut str_ptr: *mut u16 = ptr::null_mut();
        // SAFETY: `sid_bytes` contains a valid copied SID.
        if unsafe { ConvertSidToStringSidW(sid_bytes.as_ptr().cast_mut().cast(), &mut str_ptr) }
            == 0
        {
            return Err(io::Error::last_os_error()).context("ConvertSidToStringSidW failed");
        }
        let _guard = LocalAllocGuard(str_ptr.cast());
        let mut len = 0usize;
        // SAFETY: `ConvertSidToStringSidW` returns a NUL-terminated UTF-16 string.
        unsafe {
            while *str_ptr.add(len) != 0 {
                len += 1;
            }
            let slice = std::slice::from_raw_parts(str_ptr, len);
            Ok(String::from_utf16_lossy(slice))
        }
    }

    pub fn current_owner_id() -> Result<String> {
        let sid = current_user_sid_bytes()?;
        Ok(format!("win:{}", sid_to_string(&sid)?))
    }

    struct OwnerSecurityDesc {
        sd: *mut core::ffi::c_void,
    }

    impl OwnerSecurityDesc {
        /// The owner is explicit: an elevated process would otherwise own its files as
        /// `BUILTIN\Administrators`, and our own owner check would reject them.
        fn for_current_user(inheritable_dir: bool) -> Result<Self> {
            let sid = sid_to_string(&current_user_sid_bytes()?)?;
            let sddl = if inheritable_dir {
                format!("O:{sid}D:P(A;OICI;GA;;;{sid})")
            } else {
                format!("O:{sid}D:P(A;;GA;;;{sid})")
            };
            let wide = to_wide_str(&sddl);
            let mut sd: *mut core::ffi::c_void = ptr::null_mut();
            // SAFETY: `wide` is NUL-terminated valid SDDL; output `sd` is freed by `LocalFree` in Drop.
            if unsafe {
                ConvertStringSecurityDescriptorToSecurityDescriptorW(
                    wide.as_ptr(),
                    SDDL_REVISION_1,
                    &mut sd,
                    ptr::null_mut(),
                )
            } == 0
            {
                return Err(io::Error::last_os_error())
                    .context("ConvertStringSecurityDescriptorToSecurityDescriptorW failed");
            }
            Ok(Self { sd })
        }

        fn attrs(&self) -> SECURITY_ATTRIBUTES {
            SECURITY_ATTRIBUTES {
                nLength: std::mem::size_of::<SECURITY_ATTRIBUTES>() as u32,
                lpSecurityDescriptor: self.sd,
                bInheritHandle: 0,
            }
        }
    }

    impl Drop for OwnerSecurityDesc {
        fn drop(&mut self) {
            if !self.sd.is_null() {
                // SAFETY: `self.sd` was allocated by `ConvertStringSecurityDescriptorToSecurityDescriptorW`.
                unsafe {
                    LocalFree(self.sd);
                }
            }
        }
    }
    fn verify_handle_owner(handle: HANDLE, object_type: i32) -> Result<()> {
        if !handle_owner_is(handle, object_type, &current_user_sid_bytes()?)? {
            bail!("object owner SID does not match current user");
        }
        Ok(())
    }

    fn handle_owner_is(handle: HANDLE, object_type: i32, sid: &[u8]) -> Result<bool> {
        let mut owner_sid: PSID = ptr::null_mut();
        let mut sd: *mut core::ffi::c_void = ptr::null_mut();
        // SAFETY: Queries owner SID from a valid kernel/file handle; `sd` is freed by `LocalFree`.
        let status = unsafe {
            GetSecurityInfo(
                handle,
                object_type,
                OWNER_SECURITY_INFORMATION,
                &mut owner_sid,
                ptr::null_mut(),
                ptr::null_mut(),
                ptr::null_mut(),
                &mut sd,
            )
        };
        if status != 0 {
            bail!("GetSecurityInfo failed with error {status}");
        }
        let _guard = LocalAllocGuard(sd);
        if owner_sid.is_null() && !sd.is_null() {
            let mut defaulted = 0i32;
            // SAFETY: Fallback read of owner from the returned descriptor.
            unsafe {
                GetSecurityDescriptorOwner(sd, &mut owner_sid, &mut defaulted);
            }
        }
        if owner_sid.is_null() {
            bail!("object has no owner SID");
        }
        // SAFETY: Both pointers reference valid SIDs.
        Ok(unsafe { EqualSid(owner_sid, sid.as_ptr().cast_mut().cast()) } != 0)
    }

    /// A replaced file keeps its old owner, which can be the Administrators group.
    fn set_owner_to_current_user(handle: HANDLE) -> Result<()> {
        let sid = current_user_sid_bytes()?;
        // SAFETY: `handle` is open with WRITE_OWNER and `sid` is a valid copied SID.
        let status = unsafe {
            SetSecurityInfo(
                handle,
                SE_FILE_OBJECT,
                OWNER_SECURITY_INFORMATION,
                sid.as_ptr().cast_mut().cast(),
                ptr::null_mut(),
                ptr::null_mut(),
                ptr::null_mut(),
            )
        };
        if status != 0 {
            bail!("SetSecurityInfo failed with error {status}");
        }
        Ok(())
    }

    fn verify_client_impersonation(pipe_handle: HANDLE) -> io::Result<()> {
        let expected_sid = current_user_sid_bytes()
            .map_err(|e| io::Error::new(io::ErrorKind::PermissionDenied, e.to_string()))?;
        // SAFETY: Called on a connected named pipe handle; reverted immediately by `RevertGuard`.
        if unsafe { ImpersonateNamedPipeClient(pipe_handle) } == 0 {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                format!(
                    "ImpersonateNamedPipeClient failed: {}",
                    io::Error::last_os_error()
                ),
            ));
        }
        let _revert = RevertGuard(true);

        let mut token: HANDLE = ptr::null_mut();
        // SAFETY: Reads the impersonation token installed on the current thread.
        if unsafe { OpenThreadToken(GetCurrentThread(), TOKEN_QUERY, 1, &mut token) } == 0 {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                format!("OpenThreadToken failed: {}", io::Error::last_os_error()),
            ));
        }
        let token = OwnedHandle(token);
        let client_sid = token_user_sid_bytes(token.raw())
            .map_err(|e| io::Error::new(io::ErrorKind::PermissionDenied, e.to_string()))?;
        // SAFETY: Both SID buffers are valid copied SIDs.
        let equal = unsafe {
            EqualSid(
                client_sid.as_ptr().cast_mut().cast(),
                expected_sid.as_ptr().cast_mut().cast(),
            )
        } != 0;
        if !equal {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "IPC client SID does not match daemon owner",
            ));
        }
        Ok(())
    }

    fn check_not_reparse_and_type(handle: HANDLE, expect_dir: bool) -> Result<()> {
        let mut info: BY_HANDLE_FILE_INFORMATION = unsafe { std::mem::zeroed() };
        // SAFETY: `handle` is a valid file or directory handle.
        if unsafe { GetFileInformationByHandle(handle, &mut info) } == 0 {
            return Err(io::Error::last_os_error()).context("GetFileInformationByHandle failed");
        }
        if (info.dwFileAttributes & FILE_ATTRIBUTE_REPARSE_POINT) != 0 {
            bail!("path is a symlink or reparse point");
        }
        let is_dir = (info.dwFileAttributes & FILE_ATTRIBUTE_DIRECTORY) != 0;
        if expect_dir && !is_dir {
            bail!("path is not a directory");
        }
        if !expect_dir && is_dir {
            bail!("path is a directory, expected regular file");
        }
        Ok(())
    }

    /// Opens a real folder without following reparse points.
    fn open_dir(path: &Path, extra_access: u32) -> Result<OwnedHandle> {
        let wide = to_wide(path.as_os_str());
        // SAFETY: `wide` is NUL-terminated; the returned handle is checked and then owned.
        let h = unsafe {
            CreateFileW(
                wide.as_ptr(),
                0x0002_0000 | 0x0080 | extra_access, // READ_CONTROL | FILE_READ_ATTRIBUTES
                0x0000_0007,                         // share read/write/delete
                ptr::null(),
                OPEN_EXISTING,
                FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT,
                ptr::null_mut(),
            )
        };
        if h == INVALID_HANDLE_VALUE {
            return Err(io::Error::last_os_error())
                .with_context(|| format!("failed to inspect dir {}", path.display()));
        }
        let handle = OwnedHandle(h);
        check_not_reparse_and_type(handle.raw(), true)?;
        Ok(handle)
    }

    pub fn ensure_private_dir(path: &Path) -> Result<PathBuf> {
        let wide = to_wide(path.as_os_str());
        let sd = OwnerSecurityDesc::for_current_user(true)?;
        let sa = sd.attrs();
        // SAFETY: Creates directory with explicit owner-only inheritable DACL and non-inheritable handle.
        let created = unsafe { CreateDirectoryW(wide.as_ptr(), &sa) };
        if created == 0 {
            let err = unsafe { GetLastError() };
            if err != ERROR_ALREADY_EXISTS {
                return Err(io::Error::from_raw_os_error(err as i32))
                    .with_context(|| format!("failed to create private dir {}", path.display()));
            }
        }
        let handle = open_dir(path, 0)?;
        if !handle_owner_is(handle.raw(), SE_FILE_OBJECT, &current_user_sid_bytes()?)?
            && handle_owner_is(handle.raw(), SE_FILE_OBJECT, &default_owner_sid_bytes()?)?
        {
            // This user made the folder with administrator rights.
            let handle = open_dir(path, 0x0008_0000)?; // WRITE_OWNER
            if handle_owner_is(handle.raw(), SE_FILE_OBJECT, &default_owner_sid_bytes()?)? {
                set_owner_to_current_user(handle.raw())?;
            }
        }
        verify_handle_owner(handle.raw(), SE_FILE_OBJECT)?;
        Ok(fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf()))
    }

    pub fn write_owner_only_file(path: &Path, bytes: &[u8], replace: bool) -> Result<()> {
        let wide = to_wide(path.as_os_str());
        let sd = OwnerSecurityDesc::for_current_user(false)?;
        let sa = sd.attrs();
        let disposition = if replace { CREATE_ALWAYS } else { CREATE_NEW };
        // SAFETY: Creates a regular file with explicit owner-only DACL and `bInheritHandle = 0`.
        let h = unsafe {
            CreateFileW(
                wide.as_ptr(),
                FILE_GENERIC_WRITE | 0x0008_0000, // WRITE_OWNER
                0,
                &sa,
                disposition,
                FILE_ATTRIBUTE_NORMAL | FILE_FLAG_OPEN_REPARSE_POINT,
                ptr::null_mut(),
            )
        };
        if h == INVALID_HANDLE_VALUE {
            let err = unsafe { GetLastError() };
            if err == ERROR_FILE_EXISTS || err == ERROR_ALREADY_EXISTS {
                bail!("refusing to overwrite existing file {}", path.display());
            }
            return Err(io::Error::from_raw_os_error(err as i32))
                .with_context(|| format!("failed to create owner-only file {}", path.display()));
        }
        let handle = OwnedHandle(h);
        check_not_reparse_and_type(handle.raw(), false)?;
        if replace {
            set_owner_to_current_user(handle.raw())?;
        }
        let mut written_total = 0usize;
        while written_total < bytes.len() {
            let chunk_len = (bytes.len() - written_total).min(u32::MAX as usize) as u32;
            let mut written: u32 = 0;
            // SAFETY: Valid synchronous handle and valid slice for `chunk_len` bytes.
            let ok = unsafe {
                WriteFile(
                    handle.raw(),
                    bytes[written_total..].as_ptr(),
                    chunk_len,
                    &mut written,
                    ptr::null_mut(),
                )
            };
            if ok == 0 {
                return Err(io::Error::last_os_error()).context("WriteFile failed");
            }
            if written == 0 {
                bail!("WriteFile wrote 0 bytes");
            }
            written_total += written as usize;
        }
        Ok(())
    }

    pub fn read_verified_owner_only_file(path: &Path) -> Result<Vec<u8>> {
        let wide = to_wide(path.as_os_str());
        // SAFETY: Opens without following reparse points so links are rejected before reading.
        let h = unsafe {
            CreateFileW(
                wide.as_ptr(),
                FILE_GENERIC_READ | 0x0002_0000, // READ_CONTROL
                0x0000_0001,                     // FILE_SHARE_READ
                ptr::null(),
                OPEN_EXISTING,
                FILE_FLAG_OPEN_REPARSE_POINT,
                ptr::null_mut(),
            )
        };
        if h == INVALID_HANDLE_VALUE {
            return Err(io::Error::last_os_error())
                .with_context(|| format!("failed to open file {}", path.display()));
        }
        let handle = OwnedHandle(h);
        check_not_reparse_and_type(handle.raw(), false)?;
        verify_handle_owner(handle.raw(), SE_FILE_OBJECT)?;

        let mut out = Vec::new();
        let mut buf = [0u8; 4096];
        loop {
            let mut read: u32 = 0;
            // SAFETY: Valid synchronous handle and stack buffer.
            let ok = unsafe {
                ReadFile(
                    handle.raw(),
                    buf.as_mut_ptr(),
                    buf.len() as u32,
                    &mut read,
                    ptr::null_mut(),
                )
            };
            if ok == 0 {
                return Err(io::Error::last_os_error()).context("ReadFile failed");
            }
            if read == 0 {
                break;
            }
            out.extend_from_slice(&buf[..read as usize]);
            if out.len() > 256 * 1024 {
                bail!("verified file exceeds maximum size");
            }
        }
        Ok(out)
    }

    pub struct ShutdownHandle {
        event: OwnedHandle,
        triggered: AtomicBool,
    }

    impl ShutdownHandle {
        fn new() -> io::Result<Self> {
            Ok(Self {
                event: create_event(true)?,
                triggered: AtomicBool::new(false),
            })
        }

        pub fn trigger(&self) {
            self.triggered.store(true, Ordering::SeqCst);
            // SAFETY: `self.event` is a valid manual-reset event handle.
            unsafe {
                SetEvent(self.event.raw());
            }
        }

        fn is_triggered(&self) -> bool {
            self.triggered.load(Ordering::SeqCst)
        }
    }
    fn create_pipe_instance(pipe_name: &[u16], first: bool) -> io::Result<OwnedHandle> {
        let sd = OwnerSecurityDesc::for_current_user(false)
            .map_err(|e| io::Error::new(io::ErrorKind::PermissionDenied, e.to_string()))?;
        let sa = sd.attrs();
        let mut open_mode = PIPE_ACCESS_DUPLEX | FILE_FLAG_OVERLAPPED;
        if first {
            open_mode |= FILE_FLAG_FIRST_PIPE_INSTANCE;
        }
        let pipe_mode =
            PIPE_TYPE_BYTE | PIPE_READMODE_BYTE | PIPE_WAIT | PIPE_REJECT_REMOTE_CLIENTS;
        // SAFETY: `pipe_name` is NUL-terminated; `sa` has valid owner-only SD with `bInheritHandle = 0`.
        let h = unsafe {
            CreateNamedPipeW(
                pipe_name.as_ptr(),
                open_mode,
                pipe_mode,
                PIPE_UNLIMITED_INSTANCES,
                PIPE_BUF_BYTES,
                PIPE_BUF_BYTES,
                0,
                &sa,
            )
        };
        if h == INVALID_HANDLE_VALUE {
            return Err(io::Error::last_os_error());
        }
        Ok(OwnedHandle(h))
    }

    pub struct PlatformListener {
        pipe_name: Vec<u16>,
        next_instance: Mutex<Option<OwnedHandle>>,
        shutdown: Arc<ShutdownHandle>,
        accept_event: OwnedHandle,
    }

    impl PlatformListener {
        pub fn bind_inner(
            state_dir: &Path,
            _unix_socket_name: &str,
        ) -> Result<(Self, &'static str, String)> {
            let dir_hash = &sha256_hex(state_dir.to_string_lossy().as_bytes())[..12];
            let rand_hex =
                hex_encode(&random_bytes::<16>().context("failed to generate pipe suffix")?);
            let name = format!(r"\\.\pipe\batonloom-{dir_hash}-{rand_hex}");
            let pipe_name = to_wide_str(&name);
            let first = create_pipe_instance(&pipe_name, true)
                .with_context(|| format!("CreateNamedPipeW failed for {name}"))?;
            let shutdown = Arc::new(ShutdownHandle::new()?);
            let accept_event = create_event(true)?;
            Ok((
                Self {
                    pipe_name,
                    next_instance: Mutex::new(Some(first)),
                    shutdown,
                    accept_event,
                },
                "windows_named_pipe",
                name,
            ))
        }

        pub fn accept(&self) -> io::Result<Option<PlatformStream>> {
            if self.shutdown.is_triggered() {
                return Ok(None);
            }
            let handle = {
                let mut guard = self.next_instance.lock().unwrap();
                match guard.take() {
                    Some(h) => h,
                    None => create_pipe_instance(&self.pipe_name, false)?,
                }
            };
            // SAFETY: `self.accept_event` is a valid manual-reset event owned by `self`.
            unsafe {
                ResetEvent(self.accept_event.raw());
            }
            let mut ov: OVERLAPPED = unsafe { std::mem::zeroed() };
            ov.hEvent = self.accept_event.raw();
            // SAFETY: `handle` is an overlapped server pipe handle and `ov` stays live until completion.
            let ok = unsafe { ConnectNamedPipe(handle.raw(), &mut ov) };
            let connected = if ok != 0 {
                true
            } else {
                let err = unsafe { GetLastError() };
                if err == ERROR_PIPE_CONNECTED {
                    true
                } else if err == ERROR_IO_PENDING {
                    let handles = [self.accept_event.raw(), self.shutdown.event.raw()];
                    // SAFETY: Both event handles are valid for the duration of the wait.
                    let w = unsafe { WaitForMultipleObjects(2, handles.as_ptr(), 0, INFINITE) };
                    if w == WAIT_OBJECT_0 {
                        let mut transferred: u32 = 0;
                        // SAFETY: Wait confirmed completion of `ov`.
                        let res =
                            unsafe { GetOverlappedResult(handle.raw(), &ov, &mut transferred, 1) };
                        res != 0
                    } else {
                        unsafe {
                            CancelIoEx(handle.raw(), &ov);
                            let mut transferred: u32 = 0;
                            let _ = GetOverlappedResult(handle.raw(), &ov, &mut transferred, 1);
                        }
                        return Ok(None);
                    }
                } else if err == ERROR_OPERATION_ABORTED {
                    return Ok(None);
                } else {
                    return Err(io::Error::from_raw_os_error(err as i32));
                }
            };

            if !connected {
                return Ok(None);
            }

            if !self.shutdown.is_triggered()
                && let Ok(next) = create_pipe_instance(&self.pipe_name, false)
            {
                *self.next_instance.lock().unwrap() = Some(next);
            }

            if let Err(err) = verify_client_impersonation(handle.raw()) {
                // SAFETY: Rejects unverified client immediately before reading any frame.
                unsafe {
                    DisconnectNamedPipe(handle.raw());
                }
                return Err(err);
            }

            Ok(Some(PlatformStream::from_handle(handle, true)?))
        }

        pub fn signal_shutdown(&self) {
            self.shutdown.trigger();
            let _ = self.next_instance.lock().unwrap().take();
        }
    }

    struct PipeIo {
        handle: OwnedHandle,
        is_server: bool,
        shutdown: Arc<ShutdownHandle>,
    }

    impl Drop for PipeIo {
        fn drop(&mut self) {
            if self.is_server {
                // SAFETY: Disconnects server end of the named pipe before closing handle.
                unsafe {
                    DisconnectNamedPipe(self.handle.raw());
                }
            }
        }
    }

    pub struct PlatformStream {
        io: Arc<PipeIo>,
    }

    impl PlatformStream {
        fn from_handle(handle: OwnedHandle, is_server: bool) -> io::Result<Self> {
            Ok(Self {
                io: Arc::new(PipeIo {
                    handle,
                    is_server,
                    shutdown: Arc::new(ShutdownHandle::new()?),
                }),
            })
        }

        pub fn connect(meta: &EndpointMetadata) -> Result<Self> {
            if meta.transport != "windows_named_pipe" {
                bail!(
                    "unexpected transport in endpoint metadata: {}",
                    meta.transport
                );
            }
            if !meta.endpoint_name.starts_with(r"\\.\pipe\batonloom-") {
                bail!("refusing unsafe named pipe path");
            }
            let wide = to_wide_str(&meta.endpoint_name);
            let mut attempts = 0u32;
            let raw = loop {
                // SAFETY: Opens existing local named pipe with identification SQOS and overlapped I/O.
                let h = unsafe {
                    CreateFileW(
                        wide.as_ptr(),
                        GENERIC_READ_WRITE | 0x0002_0000, // READ_CONTROL
                        0,
                        ptr::null(),
                        OPEN_EXISTING,
                        FILE_FLAG_OVERLAPPED | SECURITY_SQOS_PRESENT | SECURITY_IDENTIFICATION,
                        ptr::null_mut(),
                    )
                };
                if h != INVALID_HANDLE_VALUE {
                    break h;
                }
                let err = unsafe { GetLastError() };
                if err == ERROR_PIPE_BUSY && attempts < 20 {
                    attempts += 1;
                    std::thread::sleep(std::time::Duration::from_millis(15));
                    continue;
                }
                if err == ERROR_ACCESS_DENIED {
                    bail!("permission denied connecting to local daemon pipe");
                }
                return Err(io::Error::from_raw_os_error(err as i32))
                    .context("failed to connect to local daemon pipe");
            };
            let handle = OwnedHandle(raw);
            // Verify server identity BEFORE returning the stream or sending any invite secret.
            verify_handle_owner(handle.raw(), SE_KERNEL_OBJECT)
                .context("failed to verify daemon named pipe server owner SID")?;
            Ok(Self::from_handle(handle, false)?)
        }

        pub fn split(self) -> (PlatformReader, PlatformWriter, Arc<ShutdownHandle>) {
            let shutdown = Arc::clone(&self.io.shutdown);
            (
                PlatformReader {
                    io: Arc::clone(&self.io),
                    event: create_event(true).expect("create read event"),
                    read_timeout: None,
                },
                PlatformWriter {
                    io: self.io,
                    event: create_event(true).expect("create write event"),
                    write_timeout: None,
                },
                shutdown,
            )
        }
    }

    pub struct PlatformReader {
        io: Arc<PipeIo>,
        event: OwnedHandle,
        read_timeout: Option<std::time::Duration>,
    }

    impl PlatformReader {
        pub fn set_read_timeout(&mut self, timeout: Option<std::time::Duration>) -> io::Result<()> {
            self.read_timeout = timeout;
            Ok(())
        }
    }

    impl Read for PlatformReader {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            if buf.is_empty() {
                return Ok(0);
            }
            if self.io.shutdown.is_triggered() {
                return Err(io::Error::new(
                    io::ErrorKind::ConnectionAborted,
                    "IPC stream shutdown",
                ));
            }
            let len = buf.len().min(u32::MAX as usize) as u32;
            unsafe {
                ResetEvent(self.event.raw());
            }
            let mut ov: OVERLAPPED = unsafe { std::mem::zeroed() };
            ov.hEvent = self.event.raw();
            let mut read: u32 = 0;
            // SAFETY: Overlapped read stays valid until `GetOverlappedResult` completes before return.
            let ok = unsafe {
                ReadFile(
                    self.io.handle.raw(),
                    buf.as_mut_ptr(),
                    len,
                    &mut read,
                    &mut ov,
                )
            };
            if ok != 0 {
                return Ok(read as usize);
            }
            let err = unsafe { GetLastError() };
            if err == ERROR_BROKEN_PIPE || err == ERROR_NO_DATA {
                return Ok(0);
            }
            if err == ERROR_MORE_DATA {
                return Ok(read as usize);
            }
            if err != ERROR_IO_PENDING {
                return Err(io::Error::from_raw_os_error(err as i32));
            }
            let handles = [self.event.raw(), self.io.shutdown.event.raw()];
            let wait_ms = self
                .read_timeout
                .map(|d| d.as_millis().min(u32::MAX as u128 - 1) as u32)
                .unwrap_or(INFINITE);
            let w = unsafe { WaitForMultipleObjects(2, handles.as_ptr(), 0, wait_ms) };
            if w == WAIT_OBJECT_0 {
                let mut transferred: u32 = 0;
                let res =
                    unsafe { GetOverlappedResult(self.io.handle.raw(), &ov, &mut transferred, 1) };
                if res != 0 {
                    Ok(transferred as usize)
                } else {
                    let gerr = unsafe { GetLastError() };
                    if gerr == ERROR_BROKEN_PIPE || gerr == ERROR_NO_DATA {
                        Ok(0)
                    } else if gerr == ERROR_MORE_DATA {
                        Ok(transferred as usize)
                    } else {
                        Err(io::Error::from_raw_os_error(gerr as i32))
                    }
                }
            } else if w == WAIT_TIMEOUT {
                let mut transferred: u32 = 0;
                // SAFETY: Cancel timed-out overlapped read and wait for kernel completion before
                // releasing `buf` / `ov`.
                let res = unsafe {
                    CancelIoEx(self.io.handle.raw(), &ov);
                    GetOverlappedResult(self.io.handle.raw(), &ov, &mut transferred, 1)
                };
                if res != 0 && transferred > 0 {
                    Ok(transferred as usize)
                } else {
                    Err(io::Error::new(
                        io::ErrorKind::TimedOut,
                        "IPC read timed out",
                    ))
                }
            } else {
                unsafe {
                    CancelIoEx(self.io.handle.raw(), &ov);
                    let mut transferred: u32 = 0;
                    let _ = GetOverlappedResult(self.io.handle.raw(), &ov, &mut transferred, 1);
                }
                Err(io::Error::new(
                    io::ErrorKind::ConnectionAborted,
                    "IPC stream shutdown",
                ))
            }
        }
    }

    pub struct PlatformWriter {
        io: Arc<PipeIo>,
        event: OwnedHandle,
        write_timeout: Option<std::time::Duration>,
    }

    impl PlatformWriter {
        pub fn set_write_timeout(
            &mut self,
            timeout: Option<std::time::Duration>,
        ) -> io::Result<()> {
            self.write_timeout = timeout;
            Ok(())
        }
    }

    impl Write for PlatformWriter {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            if buf.is_empty() {
                return Ok(0);
            }
            if self.io.shutdown.is_triggered() {
                return Err(io::Error::new(
                    io::ErrorKind::BrokenPipe,
                    "IPC stream shutdown",
                ));
            }
            let len = buf.len().min(u32::MAX as usize) as u32;
            unsafe {
                ResetEvent(self.event.raw());
            }
            let mut ov: OVERLAPPED = unsafe { std::mem::zeroed() };
            ov.hEvent = self.event.raw();
            let mut written: u32 = 0;
            // SAFETY: Overlapped write completes before return so `buf` remains valid throughout.
            let ok = unsafe {
                WriteFile(
                    self.io.handle.raw(),
                    buf.as_ptr(),
                    len,
                    &mut written,
                    &mut ov,
                )
            };
            if ok != 0 {
                return Ok(written as usize);
            }
            let err = unsafe { GetLastError() };
            if err != ERROR_IO_PENDING {
                return Err(io::Error::from_raw_os_error(err as i32));
            }
            let handles = [self.event.raw(), self.io.shutdown.event.raw()];
            let wait_ms = self
                .write_timeout
                .map(|d| d.as_millis().min(u32::MAX as u128 - 1) as u32)
                .unwrap_or(INFINITE);
            let w = unsafe { WaitForMultipleObjects(2, handles.as_ptr(), 0, wait_ms) };
            if w == WAIT_OBJECT_0 {
                let mut transferred: u32 = 0;
                let res =
                    unsafe { GetOverlappedResult(self.io.handle.raw(), &ov, &mut transferred, 1) };
                if res != 0 {
                    Ok(transferred as usize)
                } else {
                    Err(io::Error::last_os_error())
                }
            } else if w == WAIT_TIMEOUT {
                let mut transferred: u32 = 0;
                // SAFETY: Cancel timed-out overlapped write and wait for kernel completion.
                let res = unsafe {
                    CancelIoEx(self.io.handle.raw(), &ov);
                    GetOverlappedResult(self.io.handle.raw(), &ov, &mut transferred, 1)
                };
                if res != 0 && transferred > 0 {
                    Ok(transferred as usize)
                } else {
                    Err(io::Error::new(
                        io::ErrorKind::TimedOut,
                        "IPC write timed out",
                    ))
                }
            } else {
                unsafe {
                    CancelIoEx(self.io.handle.raw(), &ov);
                    let mut transferred: u32 = 0;
                    let _ = GetOverlappedResult(self.io.handle.raw(), &ov, &mut transferred, 1);
                }
                Err(io::Error::new(
                    io::ErrorKind::BrokenPipe,
                    "IPC stream shutdown",
                ))
            }
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    #[cfg(test)]
    mod tests {
        use super::*;
        use std::process::Command;

        fn new_dir(label: &str) -> PathBuf {
            let name = format!("batonloom-owner-{label}-{}", std::process::id());
            let dir = std::env::temp_dir().join(name);
            fs::create_dir(&dir).unwrap();
            dir
        }

        fn owned_by(dir: &Path, sid: &[u8]) -> bool {
            handle_owner_is(open_dir(dir, 0).unwrap().raw(), SE_FILE_OBJECT, sid).unwrap()
        }

        #[test]
        fn a_folder_of_the_default_owner_goes_to_the_user() {
            let dir = new_dir("default");
            assert!(owned_by(&dir, &default_owner_sid_bytes().unwrap()));
            ensure_private_dir(&dir).unwrap();
            assert!(owned_by(&dir, &current_user_sid_bytes().unwrap()));
            fs::remove_dir_all(&dir).unwrap();
        }

        #[test]
        fn a_folder_of_another_owner_is_refused_and_not_changed() {
            let user = current_user_sid_bytes().unwrap();
            let default = default_owner_sid_bytes().unwrap();
            // SYSTEM is always foreign, Administrators only when it is not the default owner.
            for (label, sid) in [("system", "*S-1-5-18"), ("admins", "*S-1-5-32-544")] {
                let dir = new_dir(label);
                let set = Command::new("icacls")
                    .arg(&dir)
                    .args(["/setowner", sid])
                    .output()
                    .unwrap();
                if !set.status.success() {
                    eprintln!("skipped {label}: setting this owner needs administrator rights");
                } else if label == "system" || !owned_by(&dir, &default) {
                    assert!(!owned_by(&dir, &user) && !owned_by(&dir, &default));
                    let err = ensure_private_dir(&dir).unwrap_err().to_string();
                    assert!(err.contains("owner SID does not match"), "{err}");
                    assert!(!owned_by(&dir, &user));
                }
                fs::remove_dir_all(&dir).unwrap();
            }
        }
    }
}
#[cfg(unix)]
mod platform {
    use super::*;
    use crate::ipc::crypto::sha256_hex;
    use std::os::unix::ffi::OsStrExt;
    use std::os::unix::fs::{
        DirBuilderExt, FileTypeExt, MetadataExt, OpenOptionsExt, PermissionsExt,
    };
    use std::os::unix::io::AsRawFd;
    use std::os::unix::net::{SocketAddr, UnixListener, UnixStream};
    use std::sync::atomic::{AtomicBool, Ordering};

    pub fn current_owner_id() -> Result<String> {
        // SAFETY: `geteuid` has no preconditions and always succeeds.
        Ok(format!("uid:{}", unsafe { libc::geteuid() }))
    }

    pub fn ensure_private_dir(path: &Path) -> Result<PathBuf> {
        match fs::DirBuilder::new().mode(0o700).create(path) {
            Err(e) if !path.exists() => {
                return Err(e)
                    .with_context(|| format!("failed to create private dir {}", path.display()));
            }
            _ => {}
        }
        let meta = fs::symlink_metadata(path)
            .with_context(|| format!("failed to stat dir {}", path.display()))?;
        if meta.file_type().is_symlink() || !meta.is_dir() {
            bail!("state path must be a real directory, not a symlink");
        }
        // SAFETY: `geteuid` always succeeds.
        let euid = unsafe { libc::geteuid() };
        if meta.uid() != euid {
            bail!("private directory owner UID does not match current user");
        }
        if (meta.mode() & 0o077) != 0 {
            bail!("private directory permissions must be owner-only (0700)");
        }
        Ok(fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf()))
    }

    pub fn write_owner_only_file(path: &Path, bytes: &[u8], replace: bool) -> Result<()> {
        let mut opts = fs::OpenOptions::new();
        opts.write(true).mode(0o600);
        if replace {
            opts.create(true).truncate(true);
        } else {
            opts.create_new(true);
        }
        opts.custom_flags(libc::O_NOFOLLOW);
        let mut file = opts
            .open(path)
            .with_context(|| format!("failed to open owner-only file {}", path.display()))?;
        file.write_all(bytes)?;
        file.flush()?;
        Ok(())
    }

    pub fn read_verified_owner_only_file(path: &Path) -> Result<Vec<u8>> {
        let mut file = fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW)
            .open(path)
            .with_context(|| format!("failed to open file {}", path.display()))?;
        let meta = file.metadata()?;
        if !meta.file_type().is_file() {
            bail!("path is not a regular file");
        }
        // SAFETY: `geteuid` always succeeds.
        let euid = unsafe { libc::geteuid() };
        if meta.uid() != euid {
            bail!("file owner UID does not match current user");
        }
        if (meta.mode() & 0o077) != 0 {
            bail!("file permissions must be owner-only (0600)");
        }
        let mut buf = Vec::new();
        file.read_to_end(&mut buf)?;
        Ok(buf)
    }

    #[cfg(target_os = "linux")]
    fn verify_peer_uid(stream: &UnixStream) -> io::Result<()> {
        let mut cred: libc::ucred = unsafe { std::mem::zeroed() };
        let mut len = std::mem::size_of::<libc::ucred>() as libc::socklen_t;
        // SAFETY: Queries `SO_PEERCRED` on a connected Unix domain socket.
        let rc = unsafe {
            libc::getsockopt(
                stream.as_raw_fd(),
                libc::SOL_SOCKET,
                libc::SO_PEERCRED,
                (&mut cred as *mut libc::ucred).cast(),
                &mut len,
            )
        };
        if rc != 0 {
            return Err(io::Error::last_os_error());
        }
        let euid = unsafe { libc::geteuid() };
        if cred.uid != euid {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "IPC peer UID does not match current user",
            ));
        }
        Ok(())
    }

    #[cfg(any(
        target_os = "macos",
        target_os = "freebsd",
        target_os = "openbsd",
        target_os = "netbsd"
    ))]
    fn verify_peer_uid(stream: &UnixStream) -> io::Result<()> {
        let mut uid: libc::uid_t = 0;
        let mut gid: libc::gid_t = 0;
        // SAFETY: Queries peer effective UID/GID on a connected Unix domain socket.
        let rc = unsafe { libc::getpeereid(stream.as_raw_fd(), &mut uid, &mut gid) };
        if rc != 0 {
            return Err(io::Error::last_os_error());
        }
        let euid = unsafe { libc::geteuid() };
        if uid != euid {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "IPC peer UID does not match current user",
            ));
        }
        Ok(())
    }

    pub struct ShutdownHandle {
        triggered: AtomicBool,
    }

    impl ShutdownHandle {
        pub fn trigger(&self) {
            self.triggered.store(true, Ordering::SeqCst);
        }
    }

    /// The system limits a socket path to about 100 bytes. For a longer state folder the socket
    /// goes to a private folder of the user in `/tmp`, and the endpoint file points there.
    fn socket_path(state_dir: &Path, name: &str) -> Result<PathBuf> {
        let sock = state_dir.join(name);
        if SocketAddr::from_pathname(&sock).is_ok() {
            return Ok(sock);
        }
        // SAFETY: `geteuid` has no preconditions and always succeeds.
        let euid = unsafe { libc::geteuid() };
        let dir = ensure_private_dir(Path::new(&format!("/tmp/batonloom-{euid}")))?;
        let state = fs::canonicalize(state_dir)?;
        let id = &sha256_hex(state.as_os_str().as_bytes())[..24];
        Ok(dir.join(format!("{id}-{name}")))
    }

    pub struct PlatformListener {
        listener: UnixListener,
        socket_path: PathBuf,
        shutdown: Arc<ShutdownHandle>,
    }

    impl PlatformListener {
        pub fn bind_inner(
            state_dir: &Path,
            unix_socket_name: &str,
        ) -> Result<(Self, &'static str, String)> {
            let sock = socket_path(state_dir, unix_socket_name)?;
            if sock.exists() {
                let meta = fs::symlink_metadata(&sock)?;
                let euid = unsafe { libc::geteuid() };
                if meta.uid() != euid || !meta.file_type().is_socket() {
                    bail!("refusing to remove unsafe existing socket path");
                }
                match UnixStream::connect(&sock) {
                    Ok(_) => bail!("live daemon socket already accepting connections"),
                    Err(e) if e.kind() == io::ErrorKind::ConnectionRefused => {
                        fs::remove_file(&sock)?;
                    }
                    Err(e) => return Err(e).context("cannot probe existing socket"),
                }
            }
            let listener = UnixListener::bind(&sock)
                .with_context(|| format!("failed to bind {}", sock.display()))?;
            fs::set_permissions(&sock, fs::Permissions::from_mode(0o600))?;
            listener.set_nonblocking(true)?;
            Ok((
                Self {
                    listener,
                    socket_path: sock.clone(),
                    shutdown: Arc::new(ShutdownHandle {
                        triggered: AtomicBool::new(false),
                    }),
                },
                "unix_domain_socket",
                sock.to_string_lossy().into_owned(),
            ))
        }

        pub fn accept(&self) -> io::Result<Option<PlatformStream>> {
            while !self.shutdown.triggered.load(Ordering::SeqCst) {
                match self.listener.accept() {
                    Ok((stream, _)) => {
                        stream.set_nonblocking(false)?;
                        verify_peer_uid(&stream)?;
                        return Ok(Some(PlatformStream { stream }));
                    }
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                        std::thread::sleep(std::time::Duration::from_millis(15));
                    }
                    Err(e) => return Err(e),
                }
            }
            Ok(None)
        }

        pub fn signal_shutdown(&self) {
            self.shutdown.trigger();
            let _ = fs::remove_file(&self.socket_path);
        }
    }

    pub struct PlatformStream {
        stream: UnixStream,
    }

    impl PlatformStream {
        pub fn connect(meta: &EndpointMetadata) -> Result<Self> {
            if meta.transport != "unix_domain_socket" {
                bail!(
                    "unexpected transport in endpoint metadata: {}",
                    meta.transport
                );
            }
            let sock = Path::new(&meta.endpoint_name);
            let s_meta = fs::symlink_metadata(sock)?;
            let euid = unsafe { libc::geteuid() };
            if s_meta.uid() != euid || (s_meta.mode() & 0o077) != 0 {
                bail!("refusing unsafe unix socket permissions or owner");
            }
            let stream = UnixStream::connect(sock)?;
            verify_peer_uid(&stream)?;
            Ok(Self { stream })
        }

        pub fn split(self) -> (PlatformReader, PlatformWriter, Arc<ShutdownHandle>) {
            let reader_stream = self.stream.try_clone().expect("clone unix stream");
            let shutdown = Arc::new(ShutdownHandle {
                triggered: AtomicBool::new(false),
            });
            (
                PlatformReader {
                    stream: reader_stream,
                },
                PlatformWriter {
                    stream: self.stream,
                },
                shutdown,
            )
        }
    }

    pub struct PlatformReader {
        stream: UnixStream,
    }

    impl PlatformReader {
        pub fn set_read_timeout(&mut self, timeout: Option<std::time::Duration>) -> io::Result<()> {
            self.stream.set_read_timeout(timeout)
        }
    }

    impl Read for PlatformReader {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            self.stream.read(buf)
        }
    }

    pub struct PlatformWriter {
        stream: UnixStream,
    }

    impl PlatformWriter {
        pub fn set_write_timeout(
            &mut self,
            timeout: Option<std::time::Duration>,
        ) -> io::Result<()> {
            self.stream.set_write_timeout(timeout)
        }
    }

    impl Write for PlatformWriter {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            self.stream.write(buf)
        }

        fn flush(&mut self) -> io::Result<()> {
            self.stream.flush()
        }
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        #[test]
        fn a_long_state_folder_still_gets_a_working_socket() {
            let root = std::env::temp_dir().join(format!("batonloom-sock-{}", std::process::id()));
            let state = root.join("x".repeat(120));
            fs::create_dir_all(&state).unwrap();
            let (first, _, name) = PlatformListener::bind_inner(&state, "daemon.sock").unwrap();
            assert!(!Path::new(&name).starts_with(&root));
            UnixStream::connect(&name).unwrap();
            assert!(PlatformListener::bind_inner(&state, "daemon.sock").is_err());

            drop(first);
            let (second, _, again) = PlatformListener::bind_inner(&state, "daemon.sock").unwrap();
            assert_eq!(name, again);
            second.signal_shutdown();
            assert!(!Path::new(&name).exists());
            fs::remove_dir_all(&root).unwrap();
        }
    }
}
