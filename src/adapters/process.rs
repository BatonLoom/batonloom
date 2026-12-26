use crate::adapters::error::{AdapterError, sanitize_for_diagnostics, sanitize_terminal_text};
use crate::adapters::manifest::{
    AdapterManifest, DriverKind, EventKind, InputMode, JsonPointer, OutputSpec, has_control_chars,
    is_shell_script_extension, parse_strict_json,
};
use crate::adapters::plan::{DriverLimits, LaunchPlan};
use serde::Serialize;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::io::{ErrorKind, Read, Write};
use std::path::PathBuf;
use std::process::{Child, Stdio};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{
    Arc, Mutex,
    mpsc::{self, Receiver, RecvTimeoutError, SyncSender},
};
use std::thread;
use std::time::{Duration, Instant};

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct TurnContext {
    pub instance_id: String,
    pub session_id: String,
    pub request_id: String,
    pub turn_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum TurnEvent {
    Delta {
        context: TurnContext,
        text: String,
    },
    /// One finished action of the CLI as a short line, for example `Ran cargo check`.
    Activity {
        context: TurnContext,
        text: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct TurnOutput {
    pub context: TurnContext,
    pub final_text: String,
    pub deltas: Vec<TurnEvent>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub native_session_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub confirmed_model: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub usage: Option<Value>,
    pub ignored_unknown_events: usize,
    #[serde(default)]
    pub ignored_unknown_fields: usize,
    pub stderr_tail: String,
    pub exit_code: i32,
    pub process_tree_confirmed: bool,
}

pub struct ProcessRunRequest {
    pub manifest: AdapterManifest,
    pub plan: LaunchPlan,
    /// Verified executable path supplied by a trusted caller (never auto-discovered from cwd).
    pub executable_path: PathBuf,
    pub working_dir: PathBuf,
    pub context: TurnContext,
    pub prompt_text: String,
    pub limits: DriverLimits,
    pub timeout: Duration,
    pub cancel: Arc<AtomicBool>,
}

#[cfg(windows)]
struct ProcessTreeHandle {
    job: windows_sys::Win32::Foundation::HANDLE,
    assigned: bool,
}

#[cfg(windows)]
// SAFETY: A Windows Job Object HANDLE is safe to move and close from another thread.
unsafe impl Send for ProcessTreeHandle {}

#[cfg(windows)]
impl ProcessTreeHandle {
    fn create_and_assign(child: &Child) -> Self {
        use std::os::windows::io::AsRawHandle;
        use windows_sys::Win32::System::JobObjects::{
            AssignProcessToJobObject, CreateJobObjectW, JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE,
            JOBOBJECT_EXTENDED_LIMIT_INFORMATION, JobObjectExtendedLimitInformation,
            SetInformationJobObject,
        };
        // SAFETY: Null security attributes and name create an anonymous local Job Object.
        let job = unsafe { CreateJobObjectW(std::ptr::null(), std::ptr::null()) };
        if job.is_null() {
            return Self {
                job: std::ptr::null_mut(),
                assigned: false,
            };
        }
        let mut info: JOBOBJECT_EXTENDED_LIMIT_INFORMATION = unsafe { std::mem::zeroed() };
        info.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
        let ok_info = unsafe {
            SetInformationJobObject(
                job,
                JobObjectExtendedLimitInformation,
                (&raw const info).cast(),
                std::mem::size_of::<JOBOBJECT_EXTENDED_LIMIT_INFORMATION>() as u32,
            )
        };
        let proc_handle = child.as_raw_handle() as windows_sys::Win32::Foundation::HANDLE;
        let ok_assign = if ok_info != 0 {
            unsafe { AssignProcessToJobObject(job, proc_handle) }
        } else {
            0
        };
        Self {
            job,
            assigned: ok_assign != 0,
        }
    }

    fn terminate_and_confirm(&self, timeout: Duration) -> bool {
        use windows_sys::Win32::System::JobObjects::{
            JOBOBJECT_BASIC_ACCOUNTING_INFORMATION, JobObjectBasicAccountingInformation,
            QueryInformationJobObject, TerminateJobObject,
        };
        if !self.assigned || self.job.is_null() {
            return false;
        }
        unsafe {
            let _ = TerminateJobObject(self.job, 1);
        }
        let deadline = Instant::now() + timeout;
        loop {
            let mut acct: JOBOBJECT_BASIC_ACCOUNTING_INFORMATION = unsafe { std::mem::zeroed() };
            let ok = unsafe {
                QueryInformationJobObject(
                    self.job,
                    JobObjectBasicAccountingInformation,
                    (&raw mut acct).cast(),
                    std::mem::size_of::<JOBOBJECT_BASIC_ACCOUNTING_INFORMATION>() as u32,
                    std::ptr::null_mut(),
                )
            };
            if ok != 0 && acct.ActiveProcesses == 0 {
                return true;
            }
            if Instant::now() >= deadline {
                return false;
            }
            thread::sleep(Duration::from_millis(10));
        }
    }

    fn check_tree_empty(&self) -> bool {
        use windows_sys::Win32::System::JobObjects::{
            JOBOBJECT_BASIC_ACCOUNTING_INFORMATION, JobObjectBasicAccountingInformation,
            QueryInformationJobObject,
        };
        if !self.assigned || self.job.is_null() {
            return false;
        }
        let mut acct: JOBOBJECT_BASIC_ACCOUNTING_INFORMATION = unsafe { std::mem::zeroed() };
        let ok = unsafe {
            QueryInformationJobObject(
                self.job,
                JobObjectBasicAccountingInformation,
                (&raw mut acct).cast(),
                std::mem::size_of::<JOBOBJECT_BASIC_ACCOUNTING_INFORMATION>() as u32,
                std::ptr::null_mut(),
            )
        };
        ok != 0 && acct.ActiveProcesses == 0
    }
}

#[cfg(windows)]
impl Drop for ProcessTreeHandle {
    fn drop(&mut self) {
        if !self.job.is_null() {
            unsafe {
                let _ = windows_sys::Win32::Foundation::CloseHandle(self.job);
            }
        }
    }
}

#[cfg(unix)]
struct ProcessTreeHandle {
    pgid: i32,
}

#[cfg(unix)]
impl ProcessTreeHandle {
    fn create_and_assign(child: &Child) -> Self {
        Self {
            pgid: child.id() as i32,
        }
    }

    /// Sends SIGKILL to the entire process group.
    /// SAFETY: Caller MUST invoke this only while the group leader has NOT yet been reaped,
    /// so the OS cannot have reused `pgid` for an unrelated process group.
    fn signal_group_kill(&self) {
        if self.pgid > 0 {
            unsafe {
                let _ = libc::kill(-self.pgid, libc::SIGKILL);
            }
        }
    }

    /// Checks whether the leader has exited WITHOUT reaping it (keeps PGID pinned).
    fn leader_exited_no_reap(&self) -> std::io::Result<bool> {
        if self.pgid <= 0 {
            return Ok(false);
        }
        let mut info: libc::siginfo_t = unsafe { std::mem::zeroed() };
        let rc = unsafe {
            libc::waitid(
                libc::P_PID,
                self.pgid as libc::id_t,
                &mut info,
                libc::WEXITED | libc::WNOHANG | libc::WNOWAIT,
            )
        };
        if rc != 0 {
            let err = std::io::Error::last_os_error();
            if err.raw_os_error() == Some(libc::ECHILD) {
                return Ok(true);
            }
            return Err(err);
        }
        // POSIX: when WNOHANG returns 0 with no child changed state, si_pid is 0.
        Ok(unsafe { info.si_pid() } != 0)
    }

    /// Bounded poll confirming no process remains in `-pgid` (never sends SIGKILL).
    fn wait_group_empty(&self, timeout: Duration) -> bool {
        if self.pgid <= 0 {
            return false;
        }
        let deadline = Instant::now() + timeout;
        loop {
            let rc = unsafe { libc::kill(-self.pgid, 0) };
            if rc != 0 && std::io::Error::last_os_error().raw_os_error() == Some(libc::ESRCH) {
                return true;
            }
            if Instant::now() >= deadline {
                return false;
            }
            thread::sleep(Duration::from_millis(10));
        }
    }

    fn check_tree_empty(&self) -> bool {
        if self.pgid <= 0 {
            return false;
        }
        let rc = unsafe { libc::kill(-self.pgid, 0) };
        rc != 0 && std::io::Error::last_os_error().raw_os_error() == Some(libc::ESRCH)
    }
}

#[cfg(not(any(windows, unix)))]
struct ProcessTreeHandle;

#[cfg(not(any(windows, unix)))]
impl ProcessTreeHandle {
    fn create_and_assign(_child: &Child) -> Self {
        Self
    }
    fn terminate_and_confirm(&self, _timeout: Duration) -> bool {
        false
    }
    fn check_tree_empty(&self) -> bool {
        false
    }
}

/// Ensures no child process (or descendant in its job/process group) is left running on exit/panic.
///
/// Limitation: A descendant that explicitly detaches via `setsid()` (Unix) or breaks away from a
/// Job Object where allowed (Windows) escapes this handle and is reported via
/// `process_tree_confirmed: false` when tree emptiness cannot be verified.
pub(crate) fn recv_io_with_deadline<T>(
    rx: &Receiver<T>,
    deadline: Instant,
    cancel: Option<&AtomicBool>,
) -> Option<T> {
    loop {
        if cancel.is_some_and(|c| c.load(Ordering::SeqCst)) {
            return rx.try_recv().ok();
        }
        let now = Instant::now();
        if now >= deadline {
            return rx.try_recv().ok();
        }
        let wait = (deadline - now).min(Duration::from_millis(20));
        match rx.recv_timeout(wait) {
            Ok(val) => return Some(val),
            Err(RecvTimeoutError::Timeout) => continue,
            Err(RecvTimeoutError::Disconnected) => return None,
        }
    }
}

pub(crate) fn drain_io_after_kill<A, B, C>(
    stdout_rx: &Receiver<A>,
    stderr_rx: &Receiver<B>,
    stdin_rx: &Receiver<C>,
) {
    let drain_deadline = Instant::now() + Duration::from_millis(500);
    let _ = recv_io_with_deadline(stdout_rx, drain_deadline, None);
    let _ = recv_io_with_deadline(stderr_rx, drain_deadline, None);
    let _ = recv_io_with_deadline(stdin_rx, drain_deadline, None);
}
pub(crate) struct ChildReapGuard {
    pub(crate) child: Option<Child>,
    tree: Option<ProcessTreeHandle>,
    pub(crate) confirmed: bool,
}

impl ChildReapGuard {
    pub(crate) fn new(child: Child) -> Self {
        let tree = ProcessTreeHandle::create_and_assign(&child);
        Self {
            child: Some(child),
            tree: Some(tree),
            confirmed: false,
        }
    }

    fn reap_child_bounded(
        child: &mut Child,
        timeout: Duration,
    ) -> Option<std::process::ExitStatus> {
        let deadline = Instant::now() + timeout;
        loop {
            match child.try_wait() {
                Ok(Some(status)) => return Some(status),
                Ok(None) if Instant::now() < deadline => {
                    thread::sleep(Duration::from_millis(5));
                }
                _ => return None,
            }
        }
    }

    pub(crate) fn try_wait(&mut self) -> std::io::Result<Option<std::process::ExitStatus>> {
        let Some(child) = self.child.as_mut() else {
            return Ok(None);
        };
        #[cfg(unix)]
        {
            if let Some(ref tree) = self.tree
                && tree.leader_exited_no_reap()?
            {
                // Leader is still a zombie (PGID pinned). Kill any remaining group descendants
                // BEFORE reaping the leader so PGID reuse can never kill an unrelated group.
                if !tree.check_tree_empty() {
                    tree.signal_group_kill();
                }
                let status = Self::reap_child_bounded(child, Duration::from_millis(2_000));
                self.confirmed = tree.wait_group_empty(Duration::from_millis(2_000));
                return Ok(status);
            }
            Ok(None)
        }
        #[cfg(not(unix))]
        {
            let res = child.try_wait()?;
            if res.is_some() {
                self.confirmed = if let Some(ref tree) = self.tree {
                    if tree.check_tree_empty() {
                        true
                    } else {
                        tree.terminate_and_confirm(Duration::from_millis(2_000))
                    }
                } else {
                    false
                };
            }
            Ok(res)
        }
    }

    pub(crate) fn kill_and_wait(&mut self) -> bool {
        #[cfg(unix)]
        {
            // Order matters on Unix: SIGKILL `-pgid` BEFORE reaping leader -> reap leader ->
            // bounded ESRCH poll (never SIGKILL after reap because PGID may be reused).
            if let Some(ref tree) = self.tree {
                tree.signal_group_kill();
            }
            if let Some(mut child) = self.child.take() {
                let _ = child.kill();
                let _ = Self::reap_child_bounded(&mut child, Duration::from_millis(2_000));
            }
            let tree_ok = self
                .tree
                .as_ref()
                .is_some_and(|t| t.wait_group_empty(Duration::from_millis(2_000)));
            self.confirmed = tree_ok;
            tree_ok
        }
        #[cfg(not(unix))]
        {
            let tree_ok = if let Some(ref tree) = self.tree {
                tree.terminate_and_confirm(Duration::from_millis(2_000))
            } else {
                false
            };
            if let Some(mut child) = self.child.take() {
                let _ = child.kill();
                let _ = Self::reap_child_bounded(&mut child, Duration::from_millis(2_000));
            }
            self.confirmed = tree_ok;
            tree_ok
        }
    }
}

impl Drop for ChildReapGuard {
    fn drop(&mut self) {
        if self.child.is_some() {
            let _ = self.kill_and_wait();
        }
    }
}

struct JsonlState {
    deltas: Vec<TurnEvent>,
    final_text: Option<String>,
    native_session_id: Option<String>,
    saw_error_event: bool,
    error_message: Option<String>,
    ignored_unknown_events: usize,
}

impl JsonlState {
    fn new() -> Self {
        Self {
            deltas: Vec::new(),
            final_text: None,
            native_session_id: None,
            saw_error_event: false,
            error_message: None,
            ignored_unknown_events: 0,
        }
    }
}

/// Single generic process driver for all `driver: "process"` manifests.
/// Contains zero brand-specific checks; drives any compatible executable via pipes and argv.
pub struct ProcessDriver;

impl ProcessDriver {
    pub fn execute(req: ProcessRunRequest) -> Result<TurnOutput, AdapterError> {
        Self::execute_inner(req, None, None)
    }

    /// Executes a turn while recording spawn attempts into `spawns` for deterministic testing.
    pub fn execute_with_spawn_counter(
        req: ProcessRunRequest,
        spawns: &AtomicUsize,
    ) -> Result<TurnOutput, AdapterError> {
        Self::execute_inner(req, None, Some(spawns))
    }

    /// Executes a turn while forwarding `EventKind::Delta` events immediately over a bounded channel.
    /// Final output text is still taken exclusively from `EventKind::Result`.
    pub fn execute_streaming(
        req: ProcessRunRequest,
        delta_tx: Option<SyncSender<TurnEvent>>,
        spawns: Option<&AtomicUsize>,
    ) -> Result<TurnOutput, AdapterError> {
        Self::execute_inner(req, delta_tx, spawns)
    }

    fn execute_inner(
        req: ProcessRunRequest,
        delta_tx: Option<SyncSender<TurnEvent>>,
        spawns: Option<&AtomicUsize>,
    ) -> Result<TurnOutput, AdapterError> {
        // A-R1: Check cancellation before launching any child process or sending input.
        if req.cancel.load(Ordering::SeqCst) {
            return Err(AdapterError::cancelled(
                "turn cancelled before process launch",
            ));
        }

        if req.manifest.driver != DriverKind::Process || req.plan.driver != DriverKind::Process {
            return Err(AdapterError::unsupported_capability(
                Some("driver"),
                "ProcessDriver only supports driver 'process'",
            ));
        }
        if req.plan.id != req.manifest.id {
            return Err(AdapterError::invalid_manifest(
                "/id",
                "launch plan id does not match manifest id",
            ));
        }
        let exe_str = req.executable_path.to_string_lossy();
        if is_shell_script_extension(&exe_str) {
            return Err(AdapterError::unsupported_capability(
                Some("program"),
                "shell wrapper scripts (.bat/.cmd) are forbidden",
            ));
        }
        if !req.executable_path.is_file() {
            return Err(AdapterError::program_not_found(
                "executable file does not exist",
            ));
        }

        let input_mode = req.manifest.input.ok_or_else(|| {
            AdapterError::invalid_manifest("/input", "missing input mode for process driver")
        })?;
        let output_spec = req.manifest.output.clone().ok_or_else(|| {
            AdapterError::invalid_manifest("/output", "missing output spec for process driver")
        })?;

        let stdin_payload = match input_mode {
            InputMode::StdinText => req.prompt_text.as_bytes().to_vec(),
            InputMode::StdinJsonl => {
                let mut line = serde_json::to_string(&json!({
                    "request_id": req.context.request_id,
                    "text": req.prompt_text,
                }))
                .map_err(|_| AdapterError::io_error("failed to encode stdin_jsonl payload"))?;
                line.push('\n');
                line.into_bytes()
            }
        };

        let mut cmd = crate::background_command(&req.executable_path);
        cmd.args(&req.plan.args)
            .current_dir(&req.working_dir)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .env_clear();

        // Keep only the minimal OS environment required for launching child binaries.
        #[cfg(windows)]
        {
            for key in ["SYSTEMROOT", "WINDIR", "TEMP", "TMP"] {
                if let Ok(val) = std::env::var(key) {
                    cmd.env(key, val);
                }
            }
        }
        #[cfg(unix)]
        {
            use std::os::unix::process::CommandExt;
            cmd.process_group(0);
            for key in ["PATH", "TMPDIR"] {
                if let Ok(val) = std::env::var(key) {
                    cmd.env(key, val);
                }
            }
        }

        // Re-check cancellation immediately before spawning the child process.
        if req.cancel.load(Ordering::SeqCst) {
            return Err(AdapterError::cancelled(
                "turn cancelled before process launch",
            ));
        }
        if let Some(counter) = spawns {
            counter.fetch_add(1, Ordering::SeqCst);
        }

        let mut child = cmd.spawn().map_err(|e| {
            if e.kind() == ErrorKind::NotFound {
                AdapterError::program_not_found("failed to spawn executable: not found")
            } else {
                AdapterError::io_error(format!("failed to spawn executable: {}", e.kind()))
            }
        })?;

        let child_stdin = child.stdin.take();
        let child_stdout = child.stdout.take();
        let child_stderr = child.stderr.take();
        let mut guard = ChildReapGuard::new(child);

        let may_have_sent = Arc::new(AtomicBool::new(false));
        let abort_limit = Arc::new(AtomicBool::new(false));
        let abort_protocol_flag = Arc::new(AtomicBool::new(false));
        let abort_protocol = Arc::new(Mutex::new(None::<AdapterError>));
        let stdout_bytes_read = Arc::new(AtomicUsize::new(0));

        // 1. Writer thread: guards input transition with cancel, propagates write/flush errors.
        let may_sent_writer = Arc::clone(&may_have_sent);
        let cancel_writer = Arc::clone(&req.cancel);
        let (stdin_tx, stdin_rx) = mpsc::sync_channel::<Result<(), AdapterError>>(1);
        let _stdin_handle = thread::spawn(move || {
            let res = (|| -> Result<(), AdapterError> {
                let Some(mut stdin) = child_stdin else {
                    return Err(AdapterError::io_error("child stdin pipe is unavailable"));
                };
                if cancel_writer.load(Ordering::SeqCst) {
                    return Err(AdapterError::cancelled(
                        "turn cancelled before writing input",
                    ));
                }
                may_sent_writer.store(true, Ordering::SeqCst);
                if let Err(e) = stdin.write_all(&stdin_payload) {
                    return Err(AdapterError::io_error(format!(
                        "failed to write process stdin: {}",
                        e.kind()
                    ))
                    .with_uncertain_outcome());
                }
                if let Err(e) = stdin.flush() {
                    return Err(AdapterError::io_error(format!(
                        "failed to flush process stdin: {}",
                        e.kind()
                    ))
                    .with_uncertain_outcome());
                }
                drop(stdin);
                Ok(())
            })();
            let _ = stdin_tx.try_send(res);
        });

        // 2. Stderr reader thread: drains continuously into a bounded rolling tail, propagating I/O errors.
        let max_stderr = req.limits.max_stderr_tail_bytes;
        let (stderr_tx, stderr_rx) = mpsc::sync_channel::<Result<Vec<u8>, AdapterError>>(1);
        let _stderr_handle = thread::spawn(move || {
            let res = (|| -> Result<Vec<u8>, AdapterError> {
                let mut tail = Vec::new();
                let Some(mut stderr) = child_stderr else {
                    return Err(AdapterError::io_error("child stderr pipe is unavailable"));
                };
                let mut buf = [0u8; 4096];
                loop {
                    match stderr.read(&mut buf) {
                        Ok(0) => break,
                        Ok(n) => {
                            if max_stderr == 0 {
                                continue;
                            }
                            if n >= max_stderr {
                                tail.clear();
                                tail.extend_from_slice(&buf[n - max_stderr..n]);
                            } else {
                                let overflow = (tail.len() + n).saturating_sub(max_stderr);
                                if overflow > 0 {
                                    tail.drain(0..overflow);
                                }
                                tail.extend_from_slice(&buf[..n]);
                            }
                        }
                        Err(e) if e.kind() == ErrorKind::Interrupted => continue,
                        Err(e) => {
                            return Err(AdapterError::io_error(format!(
                                "failed to read process stderr: {}",
                                e.kind()
                            )));
                        }
                    }
                }
                Ok(tail)
            })();
            let _ = stderr_tx.try_send(res);
        });

        // 3. Stdout reader thread: enforces line & total byte limits BEFORE newline scanning,
        //    signals fatal protocol errors immediately, and propagates I/O errors.
        let limits = req.limits;
        let ctx_for_stdout = req.context.clone();
        let abort_limit_out = Arc::clone(&abort_limit);
        let abort_proto_flag_out = Arc::clone(&abort_protocol_flag);
        let abort_proto_out = Arc::clone(&abort_protocol);
        let bytes_counter_out = Arc::clone(&stdout_bytes_read);
        let (stdout_tx, stdout_rx) =
            mpsc::sync_channel::<Result<(Vec<u8>, Option<JsonlState>), AdapterError>>(1);
        let _stdout_handle = thread::spawn(move || {
            let res = (|| -> Result<(Vec<u8>, Option<JsonlState>), AdapterError> {
                let Some(mut stdout) = child_stdout else {
                    return Err(AdapterError::io_error("child stdout pipe is unavailable"));
                };
                let mut buf = [0u8; 4096];
                match output_spec {
                    OutputSpec::Text => {
                        let mut all = Vec::new();
                        loop {
                            match stdout.read(&mut buf) {
                                Ok(0) => break,
                                Ok(n) => {
                                    let total =
                                        bytes_counter_out.fetch_add(n, Ordering::SeqCst) + n;
                                    if total > limits.max_stdout_bytes {
                                        abort_limit_out.store(true, Ordering::SeqCst);
                                        break;
                                    }
                                    all.extend_from_slice(&buf[..n]);
                                }
                                Err(e) if e.kind() == ErrorKind::Interrupted => continue,
                                Err(e) => {
                                    return Err(AdapterError::io_error(format!(
                                        "failed to read process stdout: {}",
                                        e.kind()
                                    )));
                                }
                            }
                        }
                        Ok((all, None))
                    }
                    OutputSpec::Jsonl {
                        event,
                        map,
                        text,
                        session,
                    } => {
                        let mut state = JsonlState::new();
                        let mut line_buf = Vec::new();
                        loop {
                            match stdout.read(&mut buf) {
                                Ok(0) => break,
                                Ok(n) => {
                                    let total =
                                        bytes_counter_out.fetch_add(n, Ordering::SeqCst) + n;
                                    if total > limits.max_stdout_bytes {
                                        abort_limit_out.store(true, Ordering::SeqCst);
                                        break;
                                    }
                                    for &byte in &buf[..n] {
                                        if byte == b'\n' {
                                            let line_slice = if line_buf.last() == Some(&b'\r') {
                                                &line_buf[..line_buf.len() - 1]
                                            } else {
                                                &line_buf[..]
                                            };
                                            if let Err(err) = process_jsonl_line(
                                                line_slice,
                                                &event,
                                                &map,
                                                &text,
                                                session.as_ref(),
                                                &ctx_for_stdout,
                                                &mut state,
                                                delta_tx.as_ref(),
                                            ) {
                                                *abort_proto_out.lock().expect("proto lock") =
                                                    Some(err);
                                                abort_proto_flag_out.store(true, Ordering::Release);
                                                return Ok((Vec::new(), Some(state)));
                                            }
                                            line_buf.clear();
                                        } else {
                                            line_buf.push(byte);
                                            // Enforce line limit strictly BEFORE waiting for newline.
                                            if line_buf.len() > limits.max_line_bytes {
                                                abort_limit_out.store(true, Ordering::SeqCst);
                                                return Ok((Vec::new(), Some(state)));
                                            }
                                        }
                                    }
                                }
                                Err(e) if e.kind() == ErrorKind::Interrupted => continue,
                                Err(e) => {
                                    return Err(AdapterError::io_error(format!(
                                        "failed to read process stdout: {}",
                                        e.kind()
                                    )));
                                }
                            }
                        }
                        // Final line without trailing LF is allowed at EOF.
                        if !line_buf.is_empty() && !abort_limit_out.load(Ordering::SeqCst) {
                            let line_slice = if line_buf.last() == Some(&b'\r') {
                                &line_buf[..line_buf.len() - 1]
                            } else {
                                &line_buf[..]
                            };
                            if let Err(err) = process_jsonl_line(
                                line_slice,
                                &event,
                                &map,
                                &text,
                                session.as_ref(),
                                &ctx_for_stdout,
                                &mut state,
                                delta_tx.as_ref(),
                            ) {
                                *abort_proto_out.lock().expect("proto lock") = Some(err);
                                abort_proto_flag_out.store(true, Ordering::Release);
                            }
                        }
                        Ok((Vec::new(), Some(state)))
                    }
                }
            })();
            let _ = stdout_tx.try_send(res);
        });

        // 4. Supervisor loop: wait for child exit, output limit, fatal protocol error, cancel, or timeout.
        let deadline = Instant::now() + req.timeout;
        let exit_status = loop {
            if abort_limit.load(Ordering::SeqCst) {
                let tree_ok = guard.kill_and_wait();
                drain_io_after_kill(&stdout_rx, &stderr_rx, &stdin_rx);
                let mut err =
                    AdapterError::output_limit("process output exceeded configured limit")
                        .with_process_tree_confirmed(tree_ok);
                if may_have_sent.load(Ordering::SeqCst) {
                    err = err.with_uncertain_outcome();
                }
                return Err(err);
            }
            // A-R3: Reap living worker immediately on fatal protocol error instead of waiting for timeout.
            if abort_protocol_flag.load(Ordering::Acquire) {
                let tree_ok = guard.kill_and_wait();
                drain_io_after_kill(&stdout_rx, &stderr_rx, &stdin_rx);
                let mut err = abort_protocol
                    .lock()
                    .expect("proto lock")
                    .take()
                    .unwrap_or_else(|| {
                        AdapterError::protocol_error(
                            Some("output"),
                            "fatal protocol error in JSONL stream",
                        )
                    })
                    .with_process_tree_confirmed(tree_ok);
                if may_have_sent.load(Ordering::SeqCst) {
                    err = err.with_uncertain_outcome();
                }
                return Err(err);
            }
            if req.cancel.load(Ordering::SeqCst) {
                let tree_ok = guard.kill_and_wait();
                drain_io_after_kill(&stdout_rx, &stderr_rx, &stdin_rx);
                let mut err = AdapterError::cancelled("turn cancelled by caller")
                    .with_process_tree_confirmed(tree_ok);
                if may_have_sent.load(Ordering::SeqCst) {
                    err = err.with_uncertain_outcome();
                }
                return Err(err);
            }
            if Instant::now() >= deadline {
                let tree_ok = guard.kill_and_wait();
                drain_io_after_kill(&stdout_rx, &stderr_rx, &stdin_rx);
                let mut err = AdapterError::timeout("process turn timed out")
                    .with_process_tree_confirmed(tree_ok);
                if may_have_sent.load(Ordering::SeqCst) {
                    err = err.with_uncertain_outcome();
                }
                return Err(err);
            }
            match guard.try_wait() {
                Ok(Some(status)) => {
                    guard.child = None;
                    break status;
                }
                Ok(None) => thread::sleep(Duration::from_millis(5)),
                Err(e) => {
                    let tree_ok = guard.kill_and_wait();
                    drain_io_after_kill(&stdout_rx, &stderr_rx, &stdin_rx);
                    let mut err = AdapterError::io_error(format!(
                        "failed while waiting for child process: {}",
                        e.kind()
                    ))
                    .with_process_tree_confirmed(tree_ok);
                    if may_have_sent.load(Ordering::SeqCst) {
                        err = err.with_uncertain_outcome();
                    }
                    return Err(err);
                }
            }
        };

        // Bounded I/O drain after leader exit: honors caller cancel and turn deadline so an
        // escaped descendant (e.g. via setsid) holding an inherited pipe cannot wedge completion.
        let drain_deadline = deadline.min(Instant::now() + Duration::from_millis(2_000));
        let stdout_res = recv_io_with_deadline(&stdout_rx, drain_deadline, Some(&req.cancel));
        let stderr_res = recv_io_with_deadline(&stderr_rx, drain_deadline, Some(&req.cancel));
        let stdin_res = recv_io_with_deadline(&stdin_rx, drain_deadline, Some(&req.cancel));

        // Preserve primary protocol/limit/process errors first.
        if abort_limit.load(Ordering::SeqCst) {
            return Err(
                AdapterError::output_limit("process output exceeded configured limit")
                    .with_process_tree_confirmed(guard.confirmed)
                    .with_uncertain_outcome(),
            );
        }
        if let Some(err) = abort_protocol.lock().expect("proto lock").take() {
            return Err(err
                .with_process_tree_confirmed(guard.confirmed)
                .with_uncertain_outcome());
        }

        let Some(stdout_inner) = stdout_res else {
            let mut err = if req.cancel.load(Ordering::SeqCst) {
                AdapterError::cancelled("turn cancelled while draining stdout")
            } else {
                AdapterError::timeout("stdout pipe remained open after leader exit")
            }
            .with_process_tree_confirmed(false);
            if may_have_sent.load(Ordering::SeqCst) {
                err = err.with_uncertain_outcome();
            }
            return Err(err);
        };
        let (raw_stdout, jsonl_opt) = stdout_inner.map_err(|e| {
            e.with_process_tree_confirmed(guard.confirmed)
                .with_uncertain_outcome()
        })?;

        let raw_stderr = match stderr_res {
            Some(inner) => inner.map_err(|e| {
                e.with_process_tree_confirmed(guard.confirmed)
                    .with_uncertain_outcome()
            })?,
            None => Vec::new(),
        };

        if let Some(inner) = stdin_res {
            inner.map_err(|err| {
                let err = err.with_process_tree_confirmed(guard.confirmed);
                if may_have_sent.load(Ordering::SeqCst) {
                    err.with_uncertain_outcome()
                } else {
                    err
                }
            })?;
        }

        let stderr_tail = sanitize_for_diagnostics(&String::from_utf8_lossy(&raw_stderr));
        let exit_code = exit_status.code().unwrap_or(-1);

        if let Some(state) = jsonl_opt {
            if state.saw_error_event {
                let msg = state
                    .error_message
                    .unwrap_or_else(|| "adapter reported error event".to_owned());
                return Err(AdapterError::process_failed(msg).with_uncertain_outcome());
            }
            if !exit_status.success() {
                return Err(AdapterError::process_failed(format!(
                    "process exited with non-zero status {exit_code}"
                ))
                .with_uncertain_outcome());
            }
            let final_text = state.final_text.ok_or_else(|| {
                AdapterError::protocol_error(
                    Some("output"),
                    "stdout reached EOF without a result event",
                )
                .with_uncertain_outcome()
            })?;
            return Ok(TurnOutput {
                context: req.context,
                final_text,
                deltas: state.deltas,
                native_session_id: state.native_session_id,
                confirmed_model: None,
                usage: None,
                ignored_unknown_events: state.ignored_unknown_events,
                ignored_unknown_fields: 0,
                stderr_tail,
                exit_code,
                process_tree_confirmed: guard.confirmed,
            });
        }

        // Plain `text` output format.
        if !exit_status.success() {
            return Err(AdapterError::process_failed(format!(
                "process exited with non-zero status {exit_code}"
            ))
            .with_uncertain_outcome());
        }
        let text_utf8 = std::str::from_utf8(&raw_stdout).map_err(|_| {
            AdapterError::protocol_error(Some("output"), "stdout is not valid UTF-8")
                .with_uncertain_outcome()
        })?;
        if text_utf8.is_empty() {
            return Err(
                AdapterError::protocol_error(Some("output"), "text output was empty")
                    .with_uncertain_outcome(),
            );
        }
        Ok(TurnOutput {
            context: req.context,
            final_text: sanitize_terminal_text(text_utf8),
            deltas: Vec::new(),
            native_session_id: None,
            confirmed_model: None,
            usage: None,
            ignored_unknown_events: 0,
            ignored_unknown_fields: 0,
            stderr_tail,
            exit_code,
            process_tree_confirmed: guard.confirmed,
        })
    }
}

#[allow(clippy::too_many_arguments)]
fn process_jsonl_line(
    line_bytes: &[u8],
    event_ptr: &JsonPointer,
    map: &BTreeMap<String, EventKind>,
    text_ptr: &JsonPointer,
    session_ptr: Option<&JsonPointer>,
    ctx: &TurnContext,
    state: &mut JsonlState,
    delta_tx: Option<&SyncSender<TurnEvent>>,
) -> Result<(), AdapterError> {
    if line_bytes.iter().all(|b| b.is_ascii_whitespace()) {
        return Ok(());
    }
    let line_str = std::str::from_utf8(line_bytes).map_err(|_| {
        AdapterError::protocol_error(Some("output"), "JSONL line is not valid UTF-8")
    })?;
    let val = parse_strict_json(line_str).map_err(|_| {
        AdapterError::protocol_error(Some("output"), "malformed JSON object in JSONL stream")
    })?;
    if !val.is_object() {
        return Err(AdapterError::protocol_error(
            Some("output"),
            "JSONL line must be a JSON object",
        ));
    }
    let event_name = event_ptr
        .resolve(&val)
        .and_then(Value::as_str)
        .ok_or_else(|| {
            AdapterError::protocol_error(
                Some(event_ptr.as_str()),
                "missing or non-string event type field",
            )
        })?;

    let Some(&kind) = map.get(event_name) else {
        state.ignored_unknown_events += 1;
        return Ok(());
    };

    match kind {
        EventKind::Delta => {
            if state.final_text.is_some() {
                return Err(AdapterError::protocol_error(
                    Some("output"),
                    "received delta event after final result",
                ));
            }
            let text = text_ptr
                .resolve(&val)
                .and_then(Value::as_str)
                .ok_or_else(|| {
                    AdapterError::protocol_error(
                        Some(text_ptr.as_str()),
                        "missing or non-string text field in delta event",
                    )
                })?;
            let ev = TurnEvent::Delta {
                context: ctx.clone(),
                text: sanitize_terminal_text(text),
            };
            if let Some(tx) = delta_tx {
                let _ = tx.try_send(ev.clone());
            }
            state.deltas.push(ev);
        }
        EventKind::Result => {
            if state.final_text.is_some() {
                return Err(AdapterError::protocol_error(
                    Some("output"),
                    "received duplicate result event in a single turn",
                ));
            }
            let text = text_ptr
                .resolve(&val)
                .and_then(Value::as_str)
                .ok_or_else(|| {
                    AdapterError::protocol_error(
                        Some(text_ptr.as_str()),
                        "missing or non-string text field in result event",
                    )
                })?;
            if let Some(sptr) = session_ptr {
                let sid = sptr.resolve(&val).and_then(Value::as_str).ok_or_else(|| {
                    AdapterError::protocol_error(
                        Some(sptr.as_str()),
                        "missing or non-string session id in result event",
                    )
                })?;
                if sid.is_empty() || has_control_chars(sid) {
                    return Err(AdapterError::protocol_error(
                        Some(sptr.as_str()),
                        "session id in result event must be non-empty without control characters",
                    ));
                }
                // Stored strictly as result data; does not authorize future resume automatically.
                state.native_session_id = Some(sid.to_owned());
            }
            state.final_text = Some(sanitize_terminal_text(text));
        }
        EventKind::Error => {
            let msg = text_ptr
                .resolve(&val)
                .and_then(Value::as_str)
                .map(sanitize_for_diagnostics)
                .unwrap_or_else(|| "adapter reported error event".to_owned());
            state.saw_error_event = true;
            state.error_message = Some(msg);
        }
    }
    Ok(())
}
