use crate::adapters::error::sanitize_terminal_text;
use crate::adapters::process::{ChildReapGuard, drain_io_after_kill, recv_io_with_deadline};
use crate::coordination::{CoordError, CoordErrorCode};
use crate::ipc::crypto::{hex_encode, random_bytes};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsString;
use std::fs;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc::{Receiver, channel};
use std::thread;
use std::time::{Duration, Instant};

pub const GIT_REF_NAMESPACE: &str = "refs/batonloom/snapshots";
const MIN_GIT_VERSION: (u64, u64, u64) = (2, 25, 0);
const GIT_OUTPUT_CAP: usize = 1024 * 1024;
const GIT_STDERR_TAIL: usize = 8 * 1024;
const GIT_COMMAND_TIMEOUT: Duration = Duration::from_secs(20);
const STABLE_READ_ATTEMPTS: usize = 3;
pub const DIFF_MAX_BYTES_LIMIT: usize = 192 * 1024;
pub const DIFF_DEFAULT_BYTES: usize = 64 * 1024;
pub const DIFF_MAX_FILES: usize = 200;
pub const MAX_CAPTURE_FILES: usize = 100_000;
pub const MAX_CAPTURE_FILE_BYTES: u64 = 128 * 1024 * 1024;
pub const MAX_CAPTURE_TOTAL_BYTES: u64 = 1024 * 1024 * 1024;
pub const MAX_EXCLUDED_REPORTED: usize = 500;
const GIT_STREAM_OUTPUT_CAP: usize = 16 * 1024 * 1024;

/// Test/diagnostic counter of spawned Git processes. Process startup dominates
/// capture cost on Windows, so the capture pipeline is measured against it.
static GIT_PROCESS_COUNT: AtomicUsize = AtomicUsize::new(0);

pub fn git_process_count() -> usize {
    GIT_PROCESS_COUNT.load(Ordering::SeqCst)
}

#[derive(Debug, Clone)]
pub struct GitTool {
    pub path: PathBuf,
    pub version: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExcludedPath {
    pub path: String,
    pub reason: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProjectGitInspection {
    pub is_git_worktree: bool,
    pub supported: bool,
    pub reason: String,
    pub repo_root: String,
    pub base_commit: String,
    pub base_tree: String,
    pub has_uncommitted_changes: bool,
    pub uncommitted_paths: Vec<String>,
    pub object_format: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorktreeIdentity {
    pub project_dir: String,
    pub worktree_dir: String,
    pub base_commit: String,
    pub base_tree: String,
    pub common_git_dir: String,
    pub worktree_git_dir: String,
    pub owner_token: String,
    pub initial_dirty: bool,
    pub initial_dirty_paths: Vec<String>,
    /// User system/global values of core.autocrlf, core.eol, core.symlinks and
    /// core.longpaths frozen at creation. BatonLoom suppresses system and
    /// global config in its own Git calls so hostile configuration cannot run;
    /// these four keys are the user's line-ending and platform semantics and
    /// are passed back with `-c` so BatonLoom and the agent's own Git agree
    /// about which files are changed. Keys set in repository-local config are
    /// never passed, so local config keeps its normal precedence.
    #[serde(default)]
    pub frozen_core_config: BTreeMap<String, String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CaptureResult {
    pub tree_oid: String,
    pub commit_oid: String,
    pub ref_name: String,
    pub file_count: usize,
    pub total_bytes: u64,
    pub excluded: Vec<ExcludedPath>,
    pub excluded_truncated: bool,
    pub modified_tracked_secrets: Vec<String>,
    pub uncovered_paths: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DiffFile {
    pub path: String,
    pub old_path: Option<String>,
    pub status: String,
    pub added_lines: Option<u64>,
    pub deleted_lines: Option<u64>,
    pub binary: bool,
    pub old_mode: Option<String>,
    pub new_mode: Option<String>,
}

#[derive(Debug, Clone)]
pub struct GitCommandOutcome {
    pub exit_code: i32,
    pub stdout: Vec<u8>,
    pub stderr_tail: Vec<u8>,
    pub stdout_truncated: bool,
    pub process_tree_confirmed: bool,
}

fn err_input(msg: impl Into<String>) -> CoordError {
    CoordError::invalid_input(msg)
}

fn err_conflict(msg: impl Into<String>) -> CoordError {
    CoordError::new(CoordErrorCode::Conflict, false, msg)
}

fn err_unavailable(msg: impl Into<String>) -> CoordError {
    CoordError::storage_unavailable(msg)
}

pub fn random_token() -> String {
    hex_encode(&random_bytes::<16>().unwrap_or([0u8; 16]))
}

/// Persistent random id of this BatonLoom state directory. It isolates the
/// snapshot ref namespace so two independent state directories sharing one
/// repository never enumerate or delete each other's objects.
pub fn installation_id(state_dir: &Path) -> Result<String, CoordError> {
    let path = state_dir.join("git-installation-id");
    if let Ok(existing) = fs::read_to_string(&path) {
        let trimmed = existing.trim();
        if trimmed.len() >= 16 && trimmed.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Ok(trimmed.to_owned());
        }
    }
    let id = random_token();
    let tmp = state_dir.join("git-installation-id.tmp");
    fs::write(&tmp, format!("{id}\n"))
        .and_then(|()| fs::rename(&tmp, &path))
        .map_err(|e| {
            err_unavailable(format!(
                "failed to persist the BatonLoom installation id in '{}': {e}",
                state_dir.display()
            ))
        })?;
    Ok(id)
}

pub fn ref_namespace(state_dir: &Path) -> Result<String, CoordError> {
    Ok(format!(
        "{GIT_REF_NAMESPACE}/{}",
        installation_id(state_dir)?
    ))
}

fn owner_record_path(state_dir: &Path, session_component: &str) -> PathBuf {
    state_dir
        .join("worktree-owners")
        .join(format!("{session_component}.owner.json"))
}

pub fn session_path_component(session_id: &str) -> String {
    session_id
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                c
            } else {
                '_'
            }
        })
        .collect()
}

pub fn discover_git() -> Result<GitTool, CoordError> {
    // Git resolution and the version probe cost one process each; they are
    // resolved once per daemon process because the installation cannot change
    // underneath a running daemon in any supported way.
    static CACHE: std::sync::OnceLock<Result<GitTool, String>> = std::sync::OnceLock::new();
    let cached = CACHE.get_or_init(|| discover_git_uncached().map_err(|e| e.message));
    cached.clone().map_err(err_input)
}

fn discover_git_uncached() -> Result<GitTool, CoordError> {
    let mut candidates = Vec::new();
    if let Some(path_var) = std::env::var_os("PATH") {
        for dir in std::env::split_paths(&path_var) {
            if !dir.is_absolute() {
                continue;
            }
            #[cfg(windows)]
            {
                candidates.push(dir.join("git.exe"));
                candidates.push(dir.join("git"));
            }
            #[cfg(not(windows))]
            {
                candidates.push(dir.join("git"));
            }
        }
    }
    #[cfg(windows)]
    {
        candidates.push(PathBuf::from(r"C:\Program Files\Git\cmd\git.exe"));
        candidates.push(PathBuf::from(r"C:\Program Files\Git\bin\git.exe"));
    }
    #[cfg(not(windows))]
    {
        candidates.push(PathBuf::from("/usr/bin/git"));
        candidates.push(PathBuf::from("/usr/local/bin/git"));
        candidates.push(PathBuf::from("/opt/homebrew/bin/git"));
    }
    for candidate in candidates {
        if !candidate.is_file() {
            continue;
        }
        let abs = strip_verbatim_prefix(&candidate.canonicalize().unwrap_or(candidate));
        if !abs.is_absolute() {
            continue;
        }
        let probe = run_git_command(
            &abs,
            &[OsString::from("--version")],
            None,
            None,
            Duration::from_secs(5),
            None,
            None,
        );
        let Ok(out) = probe else {
            continue;
        };
        let text = String::from_utf8_lossy(&out.stdout);
        let Some(version) = parse_git_version(&text) else {
            continue;
        };
        if version < MIN_GIT_VERSION {
            return Err(err_input(format!(
                "installed git at {} is too old ({}); git {}.{}.{} or newer is required for isolated worktrees",
                abs.display(),
                text.trim(),
                MIN_GIT_VERSION.0,
                MIN_GIT_VERSION.1,
                MIN_GIT_VERSION.2
            )));
        }
        return Ok(GitTool {
            path: abs,
            version: text.trim().to_owned(),
        });
    }
    Err(err_input(
        "installed git was not found as an executable absolute path; sessions without a separate copy can still run",
    ))
}

fn parse_git_version(text: &str) -> Option<(u64, u64, u64)> {
    let mut parts = text.split_whitespace();
    if parts.next()? != "git" || parts.next()? != "version" {
        return None;
    }
    let raw = parts.next()?;
    let mut nums = raw.split('.');
    let major = nums.next()?.parse().ok()?;
    let minor = nums.next().unwrap_or("0").parse().ok()?;
    let patch_part = nums.next().unwrap_or("0");
    let patch_digits: String = patch_part
        .chars()
        .take_while(|c| c.is_ascii_digit())
        .collect();
    let patch = patch_digits.parse().unwrap_or(0);
    Some((major, minor, patch))
}

fn null_device() -> &'static str {
    if cfg!(windows) { "NUL" } else { "/dev/null" }
}

thread_local! {
    static EXTRA_GIT_CONFIGS: std::cell::RefCell<Vec<(String, String)>> =
        const { std::cell::RefCell::new(Vec::new()) };
}

/// RAII guard installing extra `-c key=value` pairs for every Git invocation
/// made on the current thread. Used to pass the frozen user system/global
/// values of core.autocrlf/core.eol/core.symlinks/core.longpaths back after
/// the hostile-config suppression, so BatonLoom's Git agrees with the agent's
/// own Git about line endings, symlink support and long paths.
pub struct FrozenGitConfigGuard {
    count: usize,
}

impl FrozenGitConfigGuard {
    pub fn install(configs: &[(String, String)]) -> Self {
        EXTRA_GIT_CONFIGS.with(|c| {
            let mut c = c.borrow_mut();
            for pair in configs {
                c.push(pair.clone());
            }
        });
        Self {
            count: configs.len(),
        }
    }
}

impl Drop for FrozenGitConfigGuard {
    fn drop(&mut self) {
        EXTRA_GIT_CONFIGS.with(|c| {
            let mut c = c.borrow_mut();
            for _ in 0..self.count {
                let _ = c.pop();
            }
        });
    }
}

fn extra_git_config_args() -> Vec<OsString> {
    EXTRA_GIT_CONFIGS.with(|c| {
        let mut out = Vec::new();
        for (k, v) in c.borrow().iter() {
            out.push(OsString::from("-c"));
            out.push(OsString::from(format!("{k}={v}")));
        }
        out
    })
}

/// Keys read back from the user's own configuration despite suppression.
pub const PASSTHROUGH_CORE_KEYS: [&str; 4] = [
    "core.autocrlf",
    "core.eol",
    "core.symlinks",
    "core.longpaths",
];

fn valid_core_config_value(key: &str, value: &str) -> bool {
    let v = value.trim().to_ascii_lowercase();
    match key {
        "core.autocrlf" => matches!(v.as_str(), "true" | "false" | "input"),
        "core.eol" => matches!(v.as_str(), "lf" | "crlf" | "native"),
        "core.symlinks" | "core.longpaths" => matches!(v.as_str(), "true" | "false"),
        _ => false,
    }
}

/// Read the user's effective system+global values of the passthrough keys
/// with read-only `git config` invocations that intentionally do NOT use the
/// suppressed BatonLoom environment. Values are validated against fixed
/// allow-lists; anything missing, unreadable or invalid is simply absent.
/// Local repository configuration is never read here: it keeps its normal
/// precedence because keys present in local config are never passed with `-c`.
fn read_user_core_config(git: &GitTool) -> BTreeMap<String, String> {
    let mut out = BTreeMap::new();
    let mut merged: Vec<(String, String)> = Vec::new();
    for scope in ["--system", "--global"] {
        let probe = crate::background_command(&git.path)
            .env("GIT_NO_REPLACE_OBJECTS", "1")
            .env("GIT_GRAFT_FILE", null_device())
            .args(["config", "-z", scope, "--list"])
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .output();
        if let Ok(o) = probe
            && o.status.success()
        {
            merged.extend(parse_config_list(&o.stdout));
        }
    }
    // System first, global second: later entries win, matching Git precedence.
    for key in PASSTHROUGH_CORE_KEYS {
        if let Some((_, value)) = merged.iter().rev().find(|(k, _)| k == key)
            && valid_core_config_value(key, value)
        {
            out.insert(key.to_owned(), value.trim().to_ascii_lowercase());
        }
    }
    out
}

/// Resolve which passthrough configs apply to a BatonLoom Git invocation for
/// `identity`: frozen user values minus keys currently set in repository-local
/// or worktree config (which keep their normal precedence). `local_entries`
/// is the parsed `git config -z --list` output captured with the suppressed
/// environment, so any passthrough key in it comes from local/worktree scope.
pub fn effective_frozen_configs(
    identity: &WorktreeIdentity,
    local_entries: &[(String, String)],
) -> Vec<(String, String)> {
    let mut out = Vec::new();
    for key in PASSTHROUGH_CORE_KEYS {
        let locally_set = local_entries.iter().any(|(k, _)| k == key);
        if locally_set {
            continue;
        }
        if let Some(v) = identity.frozen_core_config.get(key) {
            out.push((key.to_owned(), v.clone()));
        }
    }
    out
}

fn base_git_args(state_dir: Option<&Path>) -> Vec<OsString> {
    let hooks = state_dir
        .map(|p| strip_verbatim_prefix(&p.join("empty-git-hooks")))
        .unwrap_or_else(|| PathBuf::from(null_device()));
    let _ = fs::create_dir_all(&hooks);
    let mut out = vec![
        OsString::from("-c"),
        OsString::from(format!("core.hooksPath={}", hooks.display())),
        OsString::from("-c"),
        OsString::from("core.commitGraph=false"),
        OsString::from("-c"),
        OsString::from("core.fsmonitor=false"),
        OsString::from("-c"),
        OsString::from("core.untrackedcache=false"),
        OsString::from("-c"),
        OsString::from("diff.external="),
        OsString::from("-c"),
        OsString::from("diff.noprefix=false"),
        OsString::from("-c"),
        OsString::from("commit.gpgsign=false"),
        OsString::from("-c"),
        OsString::from("tag.gpgsign=false"),
        OsString::from("-c"),
        OsString::from("credential.helper="),
        OsString::from("-c"),
        OsString::from("core.quotepath=false"),
        OsString::from("-c"),
        OsString::from("merge.renormalize=false"),
    ];
    out.push(OsString::from("-c"));
    out.push(OsString::from("pager.diff=false"));
    out.extend(extra_git_config_args());
    out
}

fn git_env(extra_index: Option<&Path>) -> Vec<(OsString, OsString)> {
    let mut env = vec![
        // Resolve the recorded commit and tree by object ID even when the
        // session creates refs/replace entries or installs legacy grafts.
        (
            OsString::from("GIT_NO_REPLACE_OBJECTS"),
            OsString::from("1"),
        ),
        (
            OsString::from("GIT_GRAFT_FILE"),
            OsString::from(null_device()),
        ),
        (OsString::from("GIT_NO_LAZY_FETCH"), OsString::from("1")),
        (OsString::from("GIT_CONFIG_NOSYSTEM"), OsString::from("1")),
        (
            OsString::from("GIT_CONFIG_GLOBAL"),
            OsString::from(null_device()),
        ),
        (OsString::from("GIT_TERMINAL_PROMPT"), OsString::from("0")),
        // Never take optional locks: read-only Git invocations must not rewrite the
        // user's index or other optional state.
        (OsString::from("GIT_OPTIONAL_LOCKS"), OsString::from("0")),
        (OsString::from("GIT_PAGER"), OsString::from("cat")),
        (OsString::from("PAGER"), OsString::from("cat")),
        (OsString::from("GIT_EDITOR"), OsString::from("true")),
        (OsString::from("EDITOR"), OsString::from("true")),
        (
            OsString::from("GIT_AUTHOR_NAME"),
            OsString::from("BatonLoom"),
        ),
        (
            OsString::from("GIT_AUTHOR_EMAIL"),
            OsString::from("batonloom@localhost.invalid"),
        ),
        (
            OsString::from("GIT_COMMITTER_NAME"),
            OsString::from("BatonLoom"),
        ),
        (
            OsString::from("GIT_COMMITTER_EMAIL"),
            OsString::from("batonloom@localhost.invalid"),
        ),
    ];
    #[cfg(windows)]
    {
        if let Some(v) = std::env::var_os("SystemRoot") {
            env.push((OsString::from("SystemRoot"), v));
        }
        if let Some(v) = std::env::var_os("PATH") {
            env.push((OsString::from("PATH"), v));
        }
    }
    #[cfg(not(windows))]
    {
        env.push((
            OsString::from("PATH"),
            OsString::from("/usr/bin:/bin:/usr/local/bin"),
        ));
        if let Some(v) = std::env::var_os("HOME") {
            env.push((OsString::from("HOME"), v));
        }
    }
    if let Some(index) = extra_index {
        env.push((
            OsString::from("GIT_INDEX_FILE"),
            strip_verbatim_prefix(index).as_os_str().to_os_string(),
        ));
    }
    env
}

struct CapturedPipe {
    bytes: Vec<u8>,
    truncated: bool,
}

fn capture_stdout_pipe(
    mut reader: impl Read + Send + 'static,
    cap: usize,
) -> Receiver<CapturedPipe> {
    let (tx, rx) = channel();
    thread::spawn(move || {
        let mut out = Vec::new();
        let mut truncated = false;
        let mut buf = [0u8; 8192];
        loop {
            match reader.read(&mut buf) {
                Ok(0) => break,
                Ok(n) => {
                    let room = cap.saturating_sub(out.len());
                    let keep = n.min(room);
                    if keep > 0 {
                        out.extend_from_slice(&buf[..keep]);
                    }
                    if n > keep {
                        truncated = true;
                    }
                }
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(_) => break,
            }
        }
        let _ = tx.send(CapturedPipe {
            bytes: out,
            truncated,
        });
    });
    rx
}

fn capture_stderr_pipe(mut reader: impl Read + Send + 'static, cap: usize) -> Receiver<Vec<u8>> {
    let (tx, rx) = channel();
    thread::spawn(move || {
        let mut out = Vec::new();
        let mut buf = [0u8; 8192];
        loop {
            match reader.read(&mut buf) {
                Ok(0) => break,
                Ok(n) => {
                    out.extend_from_slice(&buf[..n]);
                    if out.len() > cap {
                        let drop = out.len() - cap;
                        out.drain(..drop);
                    }
                }
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(_) => break,
            }
        }
        let _ = tx.send(out);
    });
    rx
}

fn write_stdin_pipe(
    mut writer: impl Write + Send + 'static,
    input: Option<Vec<u8>>,
) -> Receiver<()> {
    let (tx, rx) = channel();
    thread::spawn(move || {
        if let Some(bytes) = input {
            let _ = writer.write_all(&bytes);
        }
        drop(writer);
        let _ = tx.send(());
    });
    rx
}

#[allow(clippy::too_many_arguments)]
pub fn run_git_command_status(
    git: &Path,
    args: &[OsString],
    cwd: Option<&Path>,
    input: Option<Vec<u8>>,
    timeout: Duration,
    cancel: Option<&AtomicBool>,
    state_dir: Option<&Path>,
) -> Result<GitCommandOutcome, CoordError> {
    run_git_checked(
        git,
        args,
        cwd,
        input,
        timeout,
        cancel,
        state_dir,
        None,
        GIT_OUTPUT_CAP,
    )
}

/// The checked default runner: nonzero exit and truncated stdout are hard
/// errors naming Git's stderr tail, because every capture decision depends on
/// complete, successful output. Callers that legitimately need a nonzero
/// status (for example `git diff-files --quiet`) must call the explicitly
/// named `run_git_raw` opt-in instead.
#[allow(clippy::too_many_arguments)]
fn run_git_checked(
    git: &Path,
    args: &[OsString],
    cwd: Option<&Path>,
    input: Option<Vec<u8>>,
    timeout: Duration,
    cancel: Option<&AtomicBool>,
    state_dir: Option<&Path>,
    index_file: Option<&Path>,
    output_cap: usize,
) -> Result<GitCommandOutcome, CoordError> {
    let out = run_git_raw(
        git, args, cwd, input, timeout, cancel, state_dir, index_file, output_cap,
    )?;
    if out.exit_code != 0 {
        let tail = sanitize_terminal_text(&String::from_utf8_lossy(&out.stderr_tail));
        let argv0 = args
            .first()
            .map(|a| a.to_string_lossy().into_owned())
            .unwrap_or_else(|| "git".to_owned());
        return Err(err_unavailable(format!(
            "git {argv0} failed with status {}: {}",
            out.exit_code,
            tail.trim()
        )));
    }
    if out.stdout_truncated {
        let argv0 = args
            .first()
            .map(|a| a.to_string_lossy().into_owned())
            .unwrap_or_else(|| "git".to_owned());
        return Err(err_unavailable(format!(
            "git {argv0} output exceeded the bounded capture limit"
        )));
    }
    Ok(out)
}

#[allow(clippy::too_many_arguments)]
fn run_git_raw(
    git: &Path,
    args: &[OsString],
    cwd: Option<&Path>,
    input: Option<Vec<u8>>,
    timeout: Duration,
    cancel: Option<&AtomicBool>,
    state_dir: Option<&Path>,
    index_file: Option<&Path>,
    output_cap: usize,
) -> Result<GitCommandOutcome, CoordError> {
    if !git.is_absolute() {
        return Err(err_input("git executable path must be absolute"));
    }
    let mut cmd = crate::background_command(git);
    cmd.args(base_git_args(state_dir));
    cmd.args(args);
    if let Some(cwd) = cwd {
        cmd.current_dir(strip_verbatim_prefix(cwd));
    }
    cmd.stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .env_clear();
    for (k, v) in git_env(index_file) {
        cmd.env(k, v);
    }
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        cmd.process_group(0);
    }
    let mut child = cmd.spawn().map_err(|e| {
        err_unavailable(format!(
            "failed to start git at {} without a shell: {e}",
            git.display()
        ))
    })?;
    GIT_PROCESS_COUNT.fetch_add(1, Ordering::SeqCst);
    let stdout = child.stdout.take().expect("git stdout pipe");
    let stderr = child.stderr.take().expect("git stderr pipe");
    let stdin = child.stdin.take().expect("git stdin pipe");
    let stdout_rx = capture_stdout_pipe(stdout, output_cap);
    let stderr_rx = capture_stderr_pipe(stderr, GIT_STDERR_TAIL);
    let stdin_rx = write_stdin_pipe(stdin, input);
    let mut guard = ChildReapGuard::new(child);
    let deadline = Instant::now() + timeout;
    let status = loop {
        if cancel.is_some_and(|c| c.load(Ordering::SeqCst)) {
            guard.kill_and_wait();
            drain_io_after_kill(&stdout_rx, &stderr_rx, &stdin_rx);
            return Err(err_conflict("git operation cancelled"));
        }
        if Instant::now() >= deadline {
            guard.kill_and_wait();
            drain_io_after_kill(&stdout_rx, &stderr_rx, &stdin_rx);
            let tail = recv_io_with_deadline(
                &stderr_rx,
                Instant::now() + Duration::from_millis(100),
                None,
            )
            .map(|b| String::from_utf8_lossy(&b).trim().to_owned())
            .unwrap_or_default();
            return Err(err_unavailable(format!(
                "git operation timed out after {} ms and its process tree was stopped{}",
                timeout.as_millis(),
                if tail.is_empty() {
                    String::new()
                } else {
                    format!(": {}", sanitize_terminal_text(&tail))
                }
            )));
        }
        match guard.try_wait() {
            Ok(Some(st)) => break st,
            Ok(None) => thread::sleep(Duration::from_millis(5)),
            Err(e) => {
                guard.kill_and_wait();
                drain_io_after_kill(&stdout_rx, &stderr_rx, &stdin_rx);
                return Err(err_unavailable(format!(
                    "failed waiting for git process: {e}"
                )));
            }
        }
    };
    let io_deadline = Instant::now() + Duration::from_millis(700);
    let stdout_cap = recv_io_with_deadline(&stdout_rx, io_deadline, None).unwrap_or(CapturedPipe {
        bytes: Vec::new(),
        truncated: true,
    });
    let stderr_tail = recv_io_with_deadline(&stderr_rx, io_deadline, None).unwrap_or_default();
    let _ = recv_io_with_deadline(&stdin_rx, io_deadline, None);
    Ok(GitCommandOutcome {
        exit_code: status.code().unwrap_or(-1),
        stdout: stdout_cap.bytes,
        stderr_tail,
        stdout_truncated: stdout_cap.truncated,
        process_tree_confirmed: guard.confirmed,
    })
}

#[allow(clippy::too_many_arguments)]
pub fn run_git_command(
    git: &Path,
    args: &[OsString],
    cwd: Option<&Path>,
    input: Option<Vec<u8>>,
    timeout: Duration,
    cancel: Option<&AtomicBool>,
    state_dir: Option<&Path>,
) -> Result<GitCommandOutcome, CoordError> {
    let out = run_git_command_status(git, args, cwd, input, timeout, cancel, state_dir)?;
    if out.exit_code != 0 {
        let tail = sanitize_terminal_text(&String::from_utf8_lossy(&out.stderr_tail));
        return Err(err_unavailable(format!(
            "git exited with status {}: {}",
            out.exit_code,
            tail.trim()
        )));
    }
    Ok(out)
}

pub fn git_text(out: &GitCommandOutcome) -> Result<String, CoordError> {
    if out.stdout_truncated {
        return Err(err_unavailable(
            "git output exceeded the bounded capture limit",
        ));
    }
    Ok(String::from_utf8_lossy(&out.stdout).into_owned())
}

pub fn run_simple_git(
    git: &GitTool,
    args: &[&str],
    cwd: &Path,
    state_dir: Option<&Path>,
    cancel: Option<&AtomicBool>,
) -> Result<String, CoordError> {
    let argv: Vec<OsString> = args.iter().map(OsString::from).collect();
    let out = run_git_command(
        &git.path,
        &argv,
        Some(cwd),
        None,
        GIT_COMMAND_TIMEOUT,
        cancel,
        state_dir,
    )?;
    Ok(git_text(&out)?.trim_end().to_owned())
}

/// Convert a Windows verbatim path (`\\?\C:\...`, `\\?\UNC\server\share`)
/// into the plain form Git and process spawning accept. On other platforms and
/// for already-plain paths this is identity. Git for Windows rejects `\\?\`
/// prefixes ("could not create leading directories of '//?/C:...'"), while
/// `canonicalize()` returns exactly that form, so every canonicalized path is
/// normalized here before it is stored, passed to Git, or shown.
pub fn strip_verbatim_prefix_str(text: &str) -> String {
    if let Some(rest) = text.strip_prefix("\\\\?\\UNC\\") {
        return format!("\\\\{rest}");
    }
    if let Some(rest) = text.strip_prefix("\\\\?\\") {
        return rest.to_owned();
    }
    text.to_owned()
}

pub fn strip_verbatim_prefix(path: &Path) -> PathBuf {
    if !cfg!(windows) {
        return path.to_owned();
    }

    let raw = path.as_os_str().to_string_lossy();
    let stripped = strip_verbatim_prefix_str(&raw);
    if stripped == raw {
        path.to_path_buf()
    } else {
        PathBuf::from(stripped)
    }
}

fn same_recorded_path(resolved: &Path, recorded: &Path) -> bool {
    let resolved = strip_verbatim_prefix_str(&resolved.to_string_lossy());
    let recorded = strip_verbatim_prefix_str(&recorded.to_string_lossy());
    resolved == recorded
}

fn canonical_dir(path: &Path) -> Result<PathBuf, CoordError> {
    let canon = path
        .canonicalize()
        .map(|p| strip_verbatim_prefix(&p))
        .map_err(|e| {
            err_input(format!(
                "path '{}' cannot be canonicalized: {e}",
                path.display()
            ))
        })?;
    if !canon.is_dir() {
        return Err(err_input(format!(
            "path '{}' is not a directory",
            canon.display()
        )));
    }
    Ok(canon)
}

pub fn inspect_project_git(
    project_dir: &Path,
    state_dir: &Path,
) -> Result<ProjectGitInspection, CoordError> {
    let project = canonical_dir(project_dir)?;
    let unsupported = |reason: String| ProjectGitInspection {
        is_git_worktree: false,
        supported: false,
        reason,
        repo_root: project.to_string_lossy().into_owned(),
        base_commit: String::new(),
        base_tree: String::new(),
        has_uncommitted_changes: false,
        uncommitted_paths: Vec::new(),
        object_format: "unknown".to_owned(),
    };
    let git = match discover_git() {
        Ok(g) => g,
        Err(e) => return Ok(unsupported(e.message)),
    };
    let inside = match run_simple_git(
        &git,
        &["rev-parse", "--is-inside-work-tree"],
        &project,
        Some(state_dir),
        None,
    ) {
        Ok(v) => v,
        Err(_) => {
            return Ok(unsupported(
                "not a Git worktree; no isolation is available".to_owned(),
            ));
        }
    };
    if inside.trim() != "true" {
        return Ok(unsupported(
            "not a Git worktree; no isolation is available".to_owned(),
        ));
    }
    let root_raw = run_simple_git(
        &git,
        &["rev-parse", "--show-toplevel"],
        &project,
        Some(state_dir),
        None,
    )?;
    let root = canonical_dir(Path::new(&root_raw))?;
    if root != project {
        return Ok(unsupported(format!(
            "the trusted project folder '{}' is inside Git repository '{}'; grant the repository root to use isolation",
            project.display(),
            root.display()
        )));
    }
    let object_format = run_simple_git(
        &git,
        &["rev-parse", "--show-object-format"],
        &project,
        Some(state_dir),
        None,
    )
    .unwrap_or_else(|_| "unknown".to_owned());
    if object_format != "sha1" {
        return Ok(unsupported(format!(
            "unsupported Git object format '{object_format}'; isolated snapshots currently require sha1"
        )));
    }
    let base_commit = run_simple_git(&git, &["rev-parse", "--verify", "HEAD^{commit}"], &project, Some(state_dir), None)
        .map_err(|_| err_input("Git repository has no commit at HEAD; create a baseline commit before using an isolated worktree"))?;
    let base_tree = run_simple_git(
        &git,
        &["rev-parse", "--verify", "HEAD^{tree}"],
        &project,
        Some(state_dir),
        None,
    )?;
    let compat = check_repo_compatibility(&git, &project, &base_tree, state_dir)?;
    if let Some(reason) = compat {
        return Ok(unsupported(reason));
    }
    let user_config = read_user_core_config(&git);
    let local = read_config_entries(&git, &project, state_dir, None)?;
    let settings: Vec<_> = user_config
        .into_iter()
        .filter(|(key, _)| !local.iter().any(|(k, _)| k == key))
        .collect();
    let _guard = FrozenGitConfigGuard::install(&settings);
    let dirty = list_uncommitted_paths(&git, &project, state_dir)?;
    Ok(ProjectGitInspection {
        is_git_worktree: true,
        supported: true,
        reason: "git worktree isolation available".to_owned(),
        repo_root: project.to_string_lossy().into_owned(),
        base_commit,
        base_tree,
        has_uncommitted_changes: !dirty.is_empty(),
        uncommitted_paths: dirty.into_iter().take(50).collect(),
        object_format,
    })
}

fn list_uncommitted_paths(
    git: &GitTool,
    root: &Path,
    state_dir: &Path,
) -> Result<Vec<String>, CoordError> {
    let argv: Vec<OsString> = [
        "status",
        "--porcelain=v1",
        "-z",
        "--untracked-files=all",
        "--no-renames",
    ]
    .iter()
    .map(OsString::from)
    .collect();
    let out = run_git_command(
        &git.path,
        &argv,
        Some(root),
        None,
        GIT_COMMAND_TIMEOUT,
        None,
        Some(state_dir),
    )?;
    if out.stdout_truncated {
        return Err(err_unavailable(
            "git status output exceeded the bounded capture limit",
        ));
    }
    let mut paths = Vec::new();
    let mut iter = out
        .stdout
        .split(|b| *b == 0)
        .filter(|p| !p.is_empty())
        .peekable();
    while let Some(rec) = iter.next() {
        if rec.len() <= 3 {
            continue;
        }
        let path_bytes = &rec[3..];
        paths.push(String::from_utf8_lossy(path_bytes).into_owned());
        // Porcelain v1 rename/copy records carry a second NUL-separated path.
        if rec.first().is_some_and(|c| *c == b'R' || *c == b'C')
            || rec.get(1).is_some_and(|c| *c == b'R' || *c == b'C')
        {
            let _ = iter.next();
        }
    }
    Ok(paths)
}

fn attributes_text_has_filter(text: &str) -> bool {
    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let mut tokens = line.split_whitespace();
        let _pattern = tokens.next();
        for tok in tokens {
            if tok == "filter" || tok.starts_with("filter=") {
                if tok == "filter=" {
                    continue;
                }
                return true;
            }
        }
    }
    false
}

fn scan_attributes_bytes(label: &str, bytes: &[u8]) -> Option<String> {
    let text = String::from_utf8_lossy(bytes);
    if attributes_text_has_filter(&text) {
        Some(format!(
            "attributes in {label} request a content filter; isolated snapshots are refused because filtered content cannot be captured safely"
        ))
    } else {
        None
    }
}

/// Parse `git config -z --list` output into (key, value) pairs.
/// Includes (include.path / includeIf) are already expanded by Git.
fn parse_config_list(bytes: &[u8]) -> Vec<(String, String)> {
    let mut out = Vec::new();
    for entry in bytes.split(|b| *b == 0) {
        if entry.is_empty() {
            continue;
        }
        let text = String::from_utf8_lossy(entry);
        match text.split_once('\n') {
            Some((k, v)) => out.push((k.to_ascii_lowercase(), v.to_owned())),
            None => out.push((text.to_ascii_lowercase(), String::new())),
        }
    }
    out
}

/// Read the effective Git configuration in `cwd` and detect filter driver
/// commands. Any failure to read or parse the configuration refuses isolation:
/// the check must never fail open.
/// Read the effective Git configuration in `cwd` once. Any failure refuses
/// isolation or capture: the check must never fail open.
fn read_config_entries(
    git: &GitTool,
    cwd: &Path,
    state_dir: &Path,
    cancel: Option<&AtomicBool>,
) -> Result<Vec<(String, String)>, CoordError> {
    let argv: Vec<OsString> = ["config", "-z", "--list"]
        .iter()
        .map(OsString::from)
        .collect();
    let out = run_git_checked(
        &git.path,
        &argv,
        Some(cwd),
        None,
        GIT_COMMAND_TIMEOUT,
        cancel,
        Some(state_dir),
        None,
        GIT_STREAM_OUTPUT_CAP,
    )
    .map_err(|e| {
        err_unavailable(format!(
            "failed to read the repository Git configuration; refusing because the filter check cannot be trusted: {}",
            e.message
        ))
    })?;
    Ok(parse_config_list(&out.stdout))
}

fn filter_findings_in_entries(entries: &[(String, String)]) -> (Vec<String>, Option<String>) {
    let mut findings = Vec::new();
    let mut attributes_file = None;
    for (key, value) in entries {
        if key == "core.attributesfile" && !value.is_empty() {
            attributes_file = Some(value.clone());
        }
        if key.starts_with("filter.")
            && (key.ends_with(".clean") || key.ends_with(".smudge") || key.ends_with(".process"))
            && !value.trim().is_empty()
        {
            findings.push(key.clone());
        }
    }
    (findings, attributes_file)
}

fn check_attributes_file(path: &Path, label: &str) -> Option<String> {
    match fs::read(path) {
        Ok(bytes) => scan_attributes_bytes(label, &bytes),
        Err(_) => None,
    }
}

/// Scan every attributes source Git would honor for the worktree rooted at
/// `cwd`: the config-defined core.attributesFile, `<common gitdir>/info/attributes`,
/// and every `.gitattributes` file in the tree. `attrs_in_tree` supplies the
/// in-tree attribute file contents (label, bytes) gathered by the caller.
fn filter_safety_check(
    git: &GitTool,
    cwd: &Path,
    common_git_dir: Option<&Path>,
    attrs_in_tree: &[(String, Vec<u8>)],
    state_dir: &Path,
    cancel: Option<&AtomicBool>,
) -> Result<Option<String>, CoordError> {
    let entries = read_config_entries(git, cwd, state_dir, cancel)?;
    filter_safety_from_entries(&entries, cwd, common_git_dir, attrs_in_tree)
}

fn filter_safety_from_entries(
    entries: &[(String, String)],
    cwd: &Path,
    common_git_dir: Option<&Path>,
    attrs_in_tree: &[(String, Vec<u8>)],
) -> Result<Option<String>, CoordError> {
    let (filters, attributes_file) = filter_findings_in_entries(entries);
    if let Some(key) = filters.first() {
        return Ok(Some(format!(
            "repository configures clean/smudge/process filter '{key}'; isolated snapshots are refused because filtered content cannot be captured safely"
        )));
    }
    if let Some(af) = attributes_file {
        let path = if Path::new(&af).is_absolute() {
            PathBuf::from(&af)
        } else {
            cwd.join(&af)
        };
        if let Some(reason) = check_attributes_file(&path, "core.attributesFile") {
            return Ok(Some(reason));
        }
    }
    if let Some(common) = common_git_dir {
        let info_attrs = common.join("info").join("attributes");
        if let Some(reason) = check_attributes_file(&info_attrs, ".git/info/attributes") {
            return Ok(Some(reason));
        }
    }
    for (label, bytes) in attrs_in_tree {
        if let Some(reason) = scan_attributes_bytes(label, bytes) {
            return Ok(Some(reason));
        }
    }
    Ok(None)
}

fn resolve_common_git_dir(
    git: &GitTool,
    cwd: &Path,
    state_dir: &Path,
) -> Result<PathBuf, CoordError> {
    let raw = run_simple_git(
        git,
        &["rev-parse", "--git-common-dir"],
        cwd,
        Some(state_dir),
        None,
    )?;
    let trimmed = raw.trim();
    let path = if Path::new(trimmed).is_absolute() {
        PathBuf::from(trimmed)
    } else {
        cwd.join(trimmed)
    };
    path.canonicalize()
        .map(|p| strip_verbatim_prefix(&p))
        .map_err(|e| {
            err_unavailable(format!(
                "failed to canonicalize the repository common git dir '{trimmed}': {e}"
            ))
        })
}

fn git_attrs_pathspecs() -> Vec<OsString> {
    vec![
        OsString::from("--"),
        OsString::from(".gitattributes"),
        OsString::from(":(glob)**/.gitattributes"),
    ]
}

/// List `.gitattributes` blobs inside a tree object and read their contents.
fn attrs_files_in_tree_object(
    git: &GitTool,
    repo_cwd: &Path,
    tree: &str,
    state_dir: &Path,
) -> Result<Vec<(String, Vec<u8>)>, CoordError> {
    // ls-tree pathspecs do not support glob matching across directories, so
    // the full tree is listed within the streaming bound and filtered here.
    let argv: Vec<OsString> = vec![
        OsString::from("ls-tree"),
        OsString::from("-r"),
        OsString::from("-z"),
        OsString::from("--name-only"),
        OsString::from(tree),
    ];
    let out = run_git_checked(
        &git.path,
        &argv,
        Some(repo_cwd),
        None,
        GIT_COMMAND_TIMEOUT,
        None,
        Some(state_dir),
        None,
        GIT_STREAM_OUTPUT_CAP,
    )?;
    if out.stdout_truncated {
        return Err(err_unavailable(
            "gitattributes listing exceeded the bounded capture limit; refusing isolation because the filter check cannot be trusted",
        ));
    }
    let mut files = Vec::new();
    for path in split_nul(&out.stdout) {
        let rel = git_path(&path)?.to_owned();
        let base = rel.rsplit('/').next().unwrap_or(&rel);
        if base != ".gitattributes" {
            continue;
        }
        if files.len() >= 64 {
            return Err(err_unavailable(
                "more than 64 .gitattributes files; refusing isolation because the filter check cannot be trusted",
            ));
        }
        let show_argv: Vec<OsString> = vec![
            OsString::from("cat-file"),
            OsString::from("blob"),
            OsString::from(format!("{tree}:{rel}")),
        ];
        let content = run_git_checked(
            &git.path,
            &show_argv,
            Some(repo_cwd),
            None,
            GIT_COMMAND_TIMEOUT,
            None,
            Some(state_dir),
            None,
            GIT_STREAM_OUTPUT_CAP,
        )?;
        if content.stdout_truncated {
            return Err(err_unavailable(
                "a .gitattributes blob exceeded the bounded capture limit; refusing isolation because the filter check cannot be trusted",
            ));
        }
        files.push((rel, content.stdout));
    }
    Ok(files)
}

/// List `.gitattributes` files present in the checked-out worktree (tracked or
/// not, including inside ignored directories) and read their contents.
fn attrs_files_in_worktree(
    git: &GitTool,
    worktree: &Path,
    state_dir: &Path,
    cancel: Option<&AtomicBool>,
) -> Result<Vec<(String, Vec<u8>)>, CoordError> {
    let mut argv: Vec<OsString> = vec![
        OsString::from("ls-files"),
        OsString::from("-z"),
        OsString::from("--cached"),
        OsString::from("--others"),
    ];
    argv.extend(git_attrs_pathspecs());
    let out = run_git_checked(
        &git.path,
        &argv,
        Some(worktree),
        None,
        GIT_COMMAND_TIMEOUT,
        cancel,
        Some(state_dir),
        None,
        GIT_STREAM_OUTPUT_CAP,
    )?;
    if out.stdout_truncated {
        return Err(err_unavailable(
            "gitattributes listing exceeded the bounded capture limit; refusing capture because the filter check cannot be trusted",
        ));
    }
    let mut files = Vec::new();
    for path in split_nul(&out.stdout) {
        if files.len() >= 64 {
            return Err(err_unavailable(
                "more than 64 .gitattributes files in the worktree; refusing capture because the filter check cannot be trusted",
            ));
        }
        let rel = git_path(&path)?.to_owned();
        let base = rel.rsplit('/').next().unwrap_or(&rel);
        if base != ".gitattributes" {
            continue;
        }
        let mut abs = worktree.to_path_buf();
        let mut absent = false;
        for part in rel.split('/') {
            if part.is_empty()
                || part == "."
                || part == ".."
                || Path::new(part).components().count() != 1
                || Path::new(part).is_absolute()
            {
                return Err(err_input("invalid attribute path"));
            }
            abs.push(part);
            match fs::symlink_metadata(&abs) {
                Ok(md) if reparse_point(&md) => {
                    return Err(err_input(format!(
                        "refusing to read attributes through a link: {rel}"
                    )));
                }
                Ok(_) => {}
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                    absent = true;
                    break;
                }
                Err(e) => return Err(err_unavailable(format!("cannot inspect {rel}: {e}"))),
            }
        }
        if !absent {
            let data =
                fs::read(&abs).map_err(|e| err_unavailable(format!("cannot read {rel}: {e}")))?;
            files.push((rel, data));
        }
    }
    Ok(files)
}

fn check_repo_compatibility(
    git: &GitTool,
    root: &Path,
    base_tree: &str,
    state_dir: &Path,
) -> Result<Option<String>, CoordError> {
    let gitmodules = root.join(".gitmodules");
    if gitmodules.symlink_metadata().is_ok() {
        return Ok(Some(
            "repository contains .gitmodules/submodules; isolated snapshots are refused because submodule capture is not supported safely".to_owned(),
        ));
    }
    let entries = ls_tree_entries(git, root, base_tree, state_dir, None)?;
    if entries.values().any(|(mode, _, _)| mode == "160000") {
        return Ok(Some(
            "the base tree contains embedded repositories (gitlinks) without .gitmodules; isolated snapshots are refused because their content cannot be captured safely".to_owned(),
        ));
    }
    let common = Some(resolve_common_git_dir(git, root, state_dir)?);
    let attrs = attrs_files_in_tree_object(git, root, base_tree, state_dir)?;
    filter_safety_check(git, root, common.as_deref(), &attrs, state_dir, None)
}

fn secret_name_match(name: &str, final_component: bool) -> bool {
    if name == "credentials" {
        // "credentials" must match a file name, not every path under a
        // directory of that name.
        return final_component;
    }
    name == ".env"
        || name.starts_with(".env.")
        || name == ".netrc"
        || name == ".git-credentials"
        || name == "credentials.json"
        || name == ".credentials"
        || name == "id_rsa"
        || name == "id_dsa"
        || name == "id_ecdsa"
        || name == "id_ed25519"
        || name.ends_with(".pem")
        || name.ends_with(".key")
        || name.ends_with(".p12")
        || name.ends_with(".pfx")
}

pub fn is_secret_path(rel: &str) -> bool {
    let lower = rel.replace('\\', "/").to_ascii_lowercase();
    let parts: Vec<&str> = lower.split('/').filter(|p| !p.is_empty()).collect();
    let last_idx = parts.len().saturating_sub(1);
    parts
        .iter()
        .enumerate()
        .any(|(i, name)| secret_name_match(name, i == last_idx))
}

#[allow(clippy::chunks_exact_to_as_chunks)]
fn sha1_digest(data: &[u8]) -> [u8; 20] {
    // SHA-1 is used here only to construct Git-compatible object IDs, not as a security primitive.
    let mut h: [u32; 5] = [0x67452301, 0xEFCDAB89, 0x98BADCFE, 0x10325476, 0xC3D2E1F0];
    let bit_len = (data.len() as u64).wrapping_mul(8);
    let mut msg = Vec::with_capacity(data.len() + 72);
    msg.extend_from_slice(data);
    msg.push(0x80);
    while (msg.len() % 64) != 56 {
        msg.push(0);
    }
    msg.extend_from_slice(&bit_len.to_be_bytes());
    for block in msg.chunks_exact(64) {
        let mut w = [0u32; 80];
        for i in 0..16 {
            w[i] = u32::from_be_bytes([
                block[i * 4],
                block[i * 4 + 1],
                block[i * 4 + 2],
                block[i * 4 + 3],
            ]);
        }
        for i in 16..80 {
            w[i] = (w[i - 3] ^ w[i - 8] ^ w[i - 14] ^ w[i - 16]).rotate_left(1);
        }
        let (mut a, mut b, mut c, mut d, mut e) = (h[0], h[1], h[2], h[3], h[4]);
        for (i, wi) in w.iter().enumerate() {
            let (f, k) = match i {
                0..=19 => ((b & c) | ((!b) & d), 0x5A827999u32),
                20..=39 => (b ^ c ^ d, 0x6ED9EBA1u32),
                40..=59 => ((b & c) | (b & d) | (c & d), 0x8F1BBCDCu32),
                _ => (b ^ c ^ d, 0xCA62C1D6u32),
            };
            let temp = a
                .rotate_left(5)
                .wrapping_add(f)
                .wrapping_add(e)
                .wrapping_add(k)
                .wrapping_add(*wi);
            e = d;
            d = c;
            c = b.rotate_left(30);
            b = a;
            a = temp;
        }
        h[0] = h[0].wrapping_add(a);
        h[1] = h[1].wrapping_add(b);
        h[2] = h[2].wrapping_add(c);
        h[3] = h[3].wrapping_add(d);
        h[4] = h[4].wrapping_add(e);
    }
    let mut out = [0u8; 20];
    for (i, v) in h.iter().enumerate() {
        out[i * 4..i * 4 + 4].copy_from_slice(&v.to_be_bytes());
    }
    out
}

pub fn git_blob_oid(data: &[u8]) -> String {
    let mut framed = Vec::with_capacity(data.len() + 32);
    framed.extend_from_slice(format!("blob {}\0", data.len()).as_bytes());
    framed.extend_from_slice(data);
    hex_encode(&sha1_digest(&framed))
}

pub fn create_session_worktree(
    project_dir: &Path,
    state_dir: &Path,
    session_id: &str,
) -> Result<(WorktreeIdentity, ProjectGitInspection), CoordError> {
    let inspection = inspect_project_git(project_dir, state_dir)?;
    if !inspection.is_git_worktree || !inspection.supported {
        return Err(err_input(format!(
            "cannot create a separate Git worktree: {}",
            inspection.reason
        )));
    }
    let project = canonical_dir(project_dir)?;
    let root_dir = state_dir.join("worktrees");
    fs::create_dir_all(&root_dir).map_err(|e| {
        err_unavailable(format!(
            "failed to create BatonLoom worktree directory '{}': {e}",
            root_dir.display()
        ))
    })?;
    let root_canon = canonical_dir(&root_dir)?;
    if root_canon.starts_with(&project) || project.starts_with(&root_canon) {
        return Err(err_input(format!(
            "BatonLoom worktree directory '{}' must be outside the project folder '{}'",
            root_canon.display(),
            project.display()
        )));
    }
    let safe_session_component: String = session_id
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                c
            } else {
                '_'
            }
        })
        .collect();
    let target = root_canon.join(format!("session-{safe_session_component}"));
    if target.exists() || target.symlink_metadata().is_ok() {
        return Err(err_input(format!(
            "worktree path '{}' already exists",
            target.display()
        )));
    }
    let git = discover_git()?;
    // Freeze the user's system/global line-ending and platform semantics at
    // creation. Keys the repository sets locally are left to local config.
    let frozen_core_config = {
        let user_cfg = read_user_core_config(&git);
        let local_entries =
            read_config_entries(&git, &project, state_dir, None).unwrap_or_default();
        let mut out = BTreeMap::new();
        for key in PASSTHROUGH_CORE_KEYS {
            if local_entries.iter().any(|(k, _)| k == key) {
                continue;
            }
            if let Some(v) = user_cfg.get(key) {
                out.insert(key.to_owned(), v.clone());
            }
        }
        out
    };
    let frozen_vec: Vec<(String, String)> = frozen_core_config
        .iter()
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    let _creation_guard = FrozenGitConfigGuard::install(&frozen_vec);
    let argv: Vec<OsString> = vec![
        OsString::from("worktree"),
        OsString::from("add"),
        OsString::from("--detach"),
        target.as_os_str().to_os_string(),
        OsString::from(inspection.base_commit.clone()),
    ];
    let out = run_git_command(
        &git.path,
        &argv,
        Some(&project),
        None,
        GIT_COMMAND_TIMEOUT,
        None,
        Some(state_dir),
    )?;
    if out.stdout_truncated {
        return Err(err_unavailable(
            "git worktree add output exceeded the bounded capture limit",
        ));
    }
    let wt = canonical_dir(&target)?;
    if wt.starts_with(&project) {
        let _ = remove_created_worktree(&git, &project, &wt, state_dir);
        return Err(err_input(
            "created worktree is inside the project folder; refusing isolation",
        ));
    }
    let dotgit = wt.join(".git");
    let dotgit_text = fs::read_to_string(&dotgit).map_err(|e| {
        err_unavailable(format!(
            "failed to read worktree .git file '{}': {e}",
            dotgit.display()
        ))
    })?;
    let gitdir_raw = dotgit_text
        .trim()
        .strip_prefix("gitdir:")
        .ok_or_else(|| err_unavailable("created worktree .git file has an unexpected format"))?
        .trim();
    let gitdir = if Path::new(gitdir_raw).is_absolute() {
        PathBuf::from(gitdir_raw)
    } else {
        wt.join(gitdir_raw)
    };
    let gitdir = gitdir
        .canonicalize()
        .map(|p| strip_verbatim_prefix(&p))
        .map_err(|e| {
            err_unavailable(format!(
                "failed to canonicalize worktree gitdir '{}': {e}",
                gitdir_raw
            ))
        })?;
    let common_raw = fs::read_to_string(gitdir.join("commondir"))
        .map_err(|e| err_unavailable(format!("failed to read worktree commondir: {e}")))?;
    let common = if Path::new(common_raw.trim()).is_absolute() {
        PathBuf::from(common_raw.trim())
    } else {
        gitdir.join(common_raw.trim())
    };
    let common = common
        .canonicalize()
        .map(|p| strip_verbatim_prefix(&p))
        .map_err(|e| err_unavailable(format!("failed to canonicalize common gitdir: {e}")))?;
    // Ownership proof lives outside the agent-visible tree: inside the
    // worktree's private gitdir and in the daemon state directory. `git clean`
    // or file deletion inside the worktree cannot remove it.
    let owner_token = random_token();
    fs::write(
        gitdir.join("batonloom-owner"),
        format!("batonloom-worktree-v1:{owner_token}\n"),
    )
    .map_err(|e| err_unavailable(format!("failed to write worktree ownership marker: {e}")))?;
    let identity = WorktreeIdentity {
        project_dir: project.to_string_lossy().into_owned(),
        worktree_dir: wt.to_string_lossy().into_owned(),
        base_commit: inspection.base_commit.clone(),
        base_tree: inspection.base_tree.clone(),
        common_git_dir: common.to_string_lossy().into_owned(),
        worktree_git_dir: gitdir.to_string_lossy().into_owned(),
        owner_token,
        initial_dirty: inspection.has_uncommitted_changes,
        initial_dirty_paths: inspection.uncommitted_paths.clone(),
        frozen_core_config,
    };
    if let Err(e) = write_owner_record(state_dir, &identity) {
        let _ = remove_created_worktree(&discover_git()?, &project, &wt, state_dir);
        return Err(e);
    }
    // Defense in depth: re-run the filter check inside the created worktree
    // before considering it usable. The pre-creation check already scanned the
    // base tree the checkout came from.
    {
        let git = discover_git()?;
        let attrs = attrs_files_in_worktree(&git, &wt, state_dir, None)?;
        if let Some(reason) =
            filter_safety_check(&git, &wt, Some(&common), &attrs, state_dir, None)?
        {
            let _ = remove_created_worktree(&git, &project, &wt, state_dir);
            let _ = fs::remove_file(owner_record_path(
                state_dir,
                &session_path_component(&identity.owner_token),
            ));
            return Err(err_input(format!(
                "cannot create a separate Git worktree: {reason}"
            )));
        }
    }
    validate_worktree_identity(&identity, state_dir)?;
    Ok((identity, inspection))
}

fn write_owner_record(state_dir: &Path, identity: &WorktreeIdentity) -> Result<(), CoordError> {
    let component = session_path_component(&identity.owner_token);
    let path = owner_record_path(state_dir, &component);
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).map_err(|e| {
            err_unavailable(format!(
                "failed to create the ownership record directory: {e}"
            ))
        })?;
    }
    let body = json!({
        "identity": identity,
        "owner_token": identity.owner_token,
        "worktree_dir": identity.worktree_dir,
        "common_git_dir": identity.common_git_dir,
        "worktree_git_dir": identity.worktree_git_dir,
        "base_commit": identity.base_commit,
    });
    fs::write(&path, serde_json::to_vec(&body).unwrap_or_default())
        .map_err(|e| err_unavailable(format!("failed to write the ownership record: {e}")))
}

fn remove_created_worktree(
    git: &GitTool,
    project: &Path,
    worktree: &Path,
    state_dir: &Path,
) -> Result<(), CoordError> {
    let argv: Vec<OsString> = vec![
        OsString::from("worktree"),
        OsString::from("remove"),
        OsString::from("--force"),
        worktree.as_os_str().to_os_string(),
    ];
    let _ = run_git_command(
        &git.path,
        &argv,
        Some(project),
        None,
        GIT_COMMAND_TIMEOUT,
        None,
        Some(state_dir),
    )?;
    Ok(())
}

pub fn validate_worktree_identity(
    identity: &WorktreeIdentity,
    state_dir: &Path,
) -> Result<(), CoordError> {
    let project = canonical_dir(Path::new(&identity.project_dir))?;
    let recorded_wt = PathBuf::from(&identity.worktree_dir);
    let wt = canonical_dir(&recorded_wt).map_err(|e| {
        err_conflict(format!(
            "recorded worktree '{}' cannot be canonicalized; launch refused: {e}",
            identity.worktree_dir
        ))
    })?;
    if !same_recorded_path(&wt, &recorded_wt) {
        return Err(err_conflict(format!(
            "worktree path mismatch: recorded '{}', resolved '{}'",
            identity.worktree_dir,
            wt.display()
        )));
    }
    if wt.starts_with(&project) {
        return Err(err_conflict(
            "recorded worktree is inside the trusted project folder",
        ));
    }
    let dotgit_text = fs::read_to_string(wt.join(".git")).map_err(|e| {
        err_conflict(format!(
            "worktree .git file is missing or unreadable; launch refused: {e}"
        ))
    })?;
    let gitdir_raw = dotgit_text
        .trim()
        .strip_prefix("gitdir:")
        .ok_or_else(|| err_conflict("worktree .git file has an unexpected format"))?
        .trim();
    let gitdir = if Path::new(gitdir_raw).is_absolute() {
        PathBuf::from(gitdir_raw)
    } else {
        wt.join(gitdir_raw)
    };
    let gitdir = gitdir
        .canonicalize()
        .map(|p| strip_verbatim_prefix(&p))
        .map_err(|e| {
            err_conflict(format!(
                "worktree gitdir cannot be canonicalized; launch refused: {e}"
            ))
        })?;
    if gitdir.to_string_lossy() != identity.worktree_git_dir {
        return Err(err_conflict(format!(
            "worktree gitdir mismatch: recorded '{}', actual '{}'",
            identity.worktree_git_dir,
            gitdir.display()
        )));
    }
    let common_raw = fs::read_to_string(gitdir.join("commondir")).map_err(|e| {
        err_conflict(format!(
            "worktree commondir is missing or unreadable; launch refused: {e}"
        ))
    })?;
    let common = if Path::new(common_raw.trim()).is_absolute() {
        PathBuf::from(common_raw.trim())
    } else {
        gitdir.join(common_raw.trim())
    };
    let common = common
        .canonicalize()
        .map(|p| strip_verbatim_prefix(&p))
        .map_err(|e| {
            err_conflict(format!(
                "common gitdir cannot be canonicalized; launch refused: {e}"
            ))
        })?;
    if common.to_string_lossy() != identity.common_git_dir {
        return Err(err_conflict(format!(
            "repository common gitdir mismatch: recorded '{}', actual '{}'",
            identity.common_git_dir,
            common.display()
        )));
    }
    // Ownership proof: the token recorded in the database metadata must match
    // both the marker inside the worktree's private gitdir and the daemon
    // state record. Neither is visible inside the agent's tree, so `git clean`
    // or in-tree deletion cannot remove them; a replaced or tampered directory
    // fails here and no process is ever spawned.
    let marker = fs::read_to_string(gitdir.join("batonloom-owner")).map_err(|e| {
        err_conflict(format!(
            "worktree ownership marker is missing from its private gitdir; launch refused: {e}"
        ))
    })?;
    if marker != format!("batonloom-worktree-v1:{}\n", identity.owner_token) {
        return Err(err_conflict(
            "worktree ownership marker does not match the daemon record; launch refused",
        ));
    }
    let record_path = owner_record_path(state_dir, &session_path_component(&identity.owner_token));
    let record = fs::read_to_string(&record_path).map_err(|e| {
        err_conflict(format!(
            "daemon ownership record is missing or unreadable; launch refused: {e}"
        ))
    })?;
    let parsed: Value = serde_json::from_str(&record)
        .map_err(|_| err_conflict("daemon ownership record is corrupted; launch refused"))?;
    if parsed.get("owner_token").and_then(Value::as_str) != Some(identity.owner_token.as_str())
        || parsed.get("worktree_dir").and_then(Value::as_str)
            != Some(identity.worktree_dir.as_str())
    {
        return Err(err_conflict(
            "daemon ownership record does not match the session record; launch refused",
        ));
    }
    let git = discover_git()?;
    let argv: Vec<OsString> = ["worktree", "list", "--porcelain", "-z"]
        .iter()
        .map(OsString::from)
        .collect();
    let out = run_git_command(
        &git.path,
        &argv,
        Some(&project),
        None,
        GIT_COMMAND_TIMEOUT,
        None,
        Some(state_dir),
    )?;
    if out.stdout_truncated {
        return Err(err_unavailable(
            "git worktree list output exceeded the bounded capture limit",
        ));
    }
    let text = String::from_utf8_lossy(&out.stdout);
    let mut registered = false;
    for block in text.split("\0\0") {
        let mut wt_line = None;
        let mut detached = false;
        for line in block.split('\0').filter(|l| !l.is_empty()) {
            if let Some(v) = line.strip_prefix("worktree ") {
                wt_line = Some(v.to_owned());
            } else if line == "detached" {
                detached = true;
            }
        }
        if let Some(w) = wt_line {
            let wc = Path::new(&w)
                .canonicalize()
                .map(|p| strip_verbatim_prefix(&p))
                .unwrap_or_else(|_| PathBuf::from(&w));
            if wc == wt {
                let _ = detached;
                registered = true;
                break;
            }
        }
    }
    if !registered {
        return Err(err_conflict(
            "worktree is not registered in the recorded repository as the daemon-created copy; launch refused",
        ));
    }
    Ok(())
}

pub fn excluded_json(excluded: &[ExcludedPath]) -> Value {
    serde_json::to_value(excluded).unwrap_or(Value::Array(Vec::new()))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TreeBuildOutcome {
    pub tree_oid: String,
    pub file_count: usize,
    pub total_bytes: u64,
    pub excluded: Vec<ExcludedPath>,
    pub excluded_truncated: bool,
    pub modified_tracked_secrets: Vec<String>,
    /// Paths whose content is never covered by any snapshot: embedded Git
    /// repositories and, on Windows, junctions or links pointing outside the
    /// worktree. Their presence must block worktree removal.
    pub uncovered_paths: Vec<String>,
}

fn temp_index_path(state_dir: &Path) -> Result<PathBuf, CoordError> {
    let dir = state_dir.join("tmp-index");
    fs::create_dir_all(&dir).map_err(|e| {
        err_unavailable(format!(
            "failed to create the temporary index directory '{}': {e}",
            dir.display()
        ))
    })?;
    Ok(dir.join(format!("idx-{}-{}", std::process::id(), random_token())))
}

fn push_excluded(excluded: &mut Vec<ExcludedPath>, truncated: &mut bool, path: &str, reason: &str) {
    if excluded.len() < MAX_EXCLUDED_REPORTED {
        excluded.push(ExcludedPath {
            path: path.to_owned(),
            reason: reason.to_owned(),
        });
    } else {
        *truncated = true;
    }
}

fn worktree_abs(worktree: &Path, rel: &str) -> PathBuf {
    let mut out = worktree.to_path_buf();
    for part in rel.split('/') {
        if !part.is_empty() {
            out.push(part);
        }
    }
    out
}

/// `git ls-tree -r -z` of a tree object parsed into (path -> (mode, oid)).
fn ls_tree_entries(
    git: &GitTool,
    repo_cwd: &Path,
    tree: &str,
    state_dir: &Path,
    cancel: Option<&AtomicBool>,
) -> Result<BTreeMap<String, (String, String, u64)>, CoordError> {
    let argv: Vec<OsString> = vec![
        OsString::from("ls-tree"),
        OsString::from("-r"),
        OsString::from("-z"),
        OsString::from("--long"),
        OsString::from(tree),
    ];
    let out = run_git_checked(
        &git.path,
        &argv,
        Some(repo_cwd),
        None,
        GIT_COMMAND_TIMEOUT,
        cancel,
        Some(state_dir),
        None,
        GIT_STREAM_OUTPUT_CAP,
    )?;
    let mut map = BTreeMap::new();
    for rec in split_nul(&out.stdout) {
        let text = git_path(&rec)?;
        let (meta, path) = text
            .split_once('\t')
            .ok_or_else(|| err_input("invalid Git tree or index listing"))?;
        let mut fields = meta.split_whitespace();
        let mode = fields.next().unwrap_or("").to_owned();
        let _kind = fields.next();
        let oid = fields.next().unwrap_or("").to_owned();
        let size: u64 = fields.next().unwrap_or("0").parse().unwrap_or(0);
        if !path.is_empty() && !mode.is_empty() {
            map.insert(path.to_owned(), (mode, oid, size));
        }
    }
    Ok(map)
}

/// `git ls-files -s -z` of the index selected by GIT_INDEX_FILE.
fn ls_files_index_entries(
    git: &GitTool,
    worktree: &Path,
    index: &Path,
    state_dir: &Path,
    cancel: Option<&AtomicBool>,
) -> Result<BTreeMap<String, (String, String)>, CoordError> {
    let argv: Vec<OsString> = vec![
        OsString::from("ls-files"),
        OsString::from("-s"),
        OsString::from("-z"),
    ];
    let out = run_git_checked(
        &git.path,
        &argv,
        Some(worktree),
        None,
        GIT_COMMAND_TIMEOUT,
        cancel,
        Some(state_dir),
        Some(index),
        GIT_STREAM_OUTPUT_CAP,
    )?;
    if out.stdout_truncated {
        return Err(err_unavailable(
            "index listing exceeded the bounded capture limit",
        ));
    }
    let mut map = BTreeMap::new();
    for rec in split_nul(&out.stdout) {
        let text = git_path(&rec)?;
        let (meta, path) = text
            .split_once('\t')
            .ok_or_else(|| err_input("invalid Git tree or index listing"))?;
        let mut fields = meta.split_whitespace();
        let mode = fields.next().unwrap_or("").to_owned();
        let oid = fields.next().unwrap_or("").to_owned();
        if !path.is_empty() && !mode.is_empty() {
            map.insert(path.to_owned(), (mode, oid));
        }
    }
    Ok(map)
}

/// Capture worktree files through a fresh, private index.
fn build_current_tree(
    identity: &WorktreeIdentity,
    state_dir: &Path,
    cancel: Option<&AtomicBool>,
) -> Result<TreeBuildOutcome, CoordError> {
    let git = discover_git()?;
    let wt = PathBuf::from(&identity.worktree_dir);
    let common = PathBuf::from(&identity.common_git_dir);
    let is_cancelled = || cancel.is_some_and(|c| c.load(Ordering::SeqCst));
    // Re-check filter safety before running any command that could invoke a
    // filter: the agent can change config or attributes during a turn. A failed
    // or truncated check refuses capture. The configuration is read once and
    // shared by the filter check, the filemode probe and the frozen-config
    // resolution.
    let config_entries = read_config_entries(&git, &wt, state_dir, cancel)?;
    let attrs = attrs_files_in_worktree(&git, &wt, state_dir, cancel)?;
    if let Some(reason) = filter_safety_from_entries(&config_entries, &wt, Some(&common), &attrs)? {
        return Err(err_conflict(format!("capture refused: {reason}")));
    }
    let filemode_trusted = filemode_trusted_from_entries(&config_entries);
    let mut frozen = effective_frozen_configs(identity, &config_entries);
    // Ignore an agent's core.worktree redirection in config.worktree.
    frozen.push((
        "core.worktree".to_owned(),
        wt.to_string_lossy().into_owned(),
    ));
    let _frozen_guard = FrozenGitConfigGuard::install(&frozen);
    let mut last_err = None;
    for _attempt in 0..STABLE_READ_ATTEMPTS {
        if is_cancelled() {
            return Err(err_conflict("snapshot cancelled"));
        }
        match build_current_tree_attempt(&git, identity, &wt, filemode_trusted, state_dir, cancel) {
            Ok(outcome) => return Ok(outcome),
            Err(e) => {
                if e.code == crate::coordination::CoordErrorCode::InvalidInput
                    || e.code == crate::coordination::CoordErrorCode::Conflict
                {
                    return Err(e);
                }
                last_err = Some(e);
            }
        }
    }
    Err(last_err
        .unwrap_or_else(|| err_unavailable("snapshot capture failed without a specific reason")))
}

fn filemode_trusted_from_entries(entries: &[(String, String)]) -> bool {
    if cfg!(windows) {
        return false;
    }
    for (key, value) in entries {
        if key == "core.filemode" {
            return value.trim().eq_ignore_ascii_case("true");
        }
    }
    // Git defaults core.filemode to true on platforms that support it.
    true
}

// The agent's index is a source of tracking information only. In particular,
// neither its stat cache nor its flags establish that a file is unchanged.
#[derive(Default, PartialEq, Eq)]
struct Inventory {
    files: BTreeMap<String, (u64, std::time::SystemTime, bool, bool)>,
    skipped: BTreeMap<String, &'static str>,
}

pub(crate) fn reparse_point(md: &fs::Metadata) -> bool {
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        md.file_attributes() & 0x400 != 0
    }
    #[cfg(not(windows))]
    {
        md.is_symlink()
    }
}

fn scan_tree(
    wt: &Path,
    ignored: &BTreeSet<String>,
    gitlinks: &BTreeSet<String>,
    tracked: &BTreeSet<String>,
    generated: Option<&str>,
    cancel: Option<&AtomicBool>,
) -> Result<Inventory, CoordError> {
    let mut scan = Inventory::default();
    let mut pending = vec![String::new()];
    let mut seen = 0;
    while let Some(prefix) = pending.pop() {
        let dir = worktree_abs(wt, &prefix);
        if reparse_point(&fs::symlink_metadata(&dir).map_err(|e| {
            err_unavailable(format!("cannot inspect directory '{}': {e}", dir.display()))
        })?) {
            return Err(err_conflict(format!(
                "directory replaced with a link during capture: {prefix}"
            )));
        }
        let failure = |e: std::io::Error| {
            err_unavailable(format!(
                "cannot enumerate worktree directory '{}': {e}",
                dir.display()
            ))
        };
        let mut children = Vec::new();
        let mut nested = false;
        for entry in fs::read_dir(&dir).map_err(failure)? {
            if cancel.is_some_and(|c| c.load(Ordering::SeqCst)) {
                return Err(err_conflict("snapshot cancelled"));
            }
            let entry = entry.map_err(failure)?;
            let name = entry
                .file_name()
                .into_string()
                .map_err(|_| err_input("snapshot requires UTF-8 file names"))?;
            if name == ".git" || (cfg!(windows) && name.eq_ignore_ascii_case(".git")) {
                if !prefix.is_empty() {
                    nested = true;
                }
                continue;
            }
            seen += 1;
            if seen > MAX_CAPTURE_FILES {
                return Err(err_input("worktree exceeds the capture file-count limit"));
            }
            children.push((name, entry));
        }
        if nested {
            scan.skipped
                .insert(prefix, "embedded Git repository: content not captured");
            continue;
        }
        for (name, entry) in children {
            let rel = if prefix.is_empty() {
                name
            } else {
                format!("{prefix}/{name}")
            };
            if generated == Some(rel.as_str()) {
                continue;
            }
            let md = entry.metadata().map_err(failure)?;
            let link = reparse_point(&md);
            if cfg!(windows) && link {
                scan.skipped
                    .insert(rel, "Windows reparse point: content not captured");
            } else if gitlinks.contains(&rel) && md.is_dir() {
                scan.skipped
                    .insert(rel, "embedded Git repository: content not captured");
            } else if !md.is_dir() && !md.is_file() && !md.is_symlink() {
                scan.skipped
                    .insert(rel, "special filesystem entry: content not captured");
            } else if ignored.contains(&rel) && !tracked.contains(&rel) {
                scan.skipped.insert(rel, "ignored file or directory");
            } else if md.is_dir() && !link {
                pending.push(rel);
            } else if md.is_file() || md.is_symlink() {
                #[cfg(unix)]
                let executable = {
                    use std::os::unix::fs::PermissionsExt;
                    md.permissions().mode() & 0o100 != 0
                };
                #[cfg(not(unix))]
                let executable = false;
                scan.files.insert(
                    rel,
                    (md.len(), md.modified().map_err(failure)?, link, executable),
                );
            }
        }
    }
    Ok(scan)
}

fn git_path(bytes: &[u8]) -> Result<&str, CoordError> {
    std::str::from_utf8(bytes).map_err(|_| err_input("snapshot requires UTF-8 Git paths"))
}

// Windows can serialize file opens inside a single Git process. Send
// ordered partitions to a fixed number of workers. Each uses a fresh
// scratch index and the same validated conversion settings.
fn hash_inventory(
    git: &GitTool,
    wt: &Path,
    state_dir: &Path,
    paths: Vec<&String>,
    cancel: Option<&AtomicBool>,
) -> Result<Vec<String>, CoordError> {
    let mut cmd = extra_git_config_args();
    cmd.extend(["hash-object", "--stdin-paths"].map(OsString::from));
    let chunk_size = paths.len().div_ceil(4).max(1);
    let groups = thread::scope(|scope| {
        let mut jobs = Vec::new();
        for group in paths.chunks(chunk_size) {
            let args = &cmd;
            let scratch = temp_index_path(state_dir)?;
            let job = thread::Builder::new()
                .spawn_scoped(scope, move || {
                    let mut names = Vec::new();
                    for path in group {
                        names.extend_from_slice(path.as_bytes());
                        names.push(b'\n');
                    }
                    let out = run_git_checked(
                        &git.path,
                        args,
                        Some(wt),
                        Some(names),
                        GIT_COMMAND_TIMEOUT,
                        cancel,
                        Some(state_dir),
                        Some(&scratch),
                        GIT_STREAM_OUTPUT_CAP,
                    )?;
                    let text = git_text(&out)?;
                    let ids: Vec<_> = text.lines().map(str::to_owned).collect();
                    if ids.len() != group.len() || !ids.iter().all(|oid| hex_oid(oid)) {
                        return Err(err_unavailable(
                            "git hash-object returned an incomplete path group",
                        ));
                    }
                    Ok(ids)
                })
                .map_err(|e| err_unavailable(format!("cannot start Git hashing worker: {e}")))?;
            jobs.push(job);
        }
        jobs.into_iter()
            .map(|job| {
                job.join()
                    .map_err(|_| err_unavailable("git hash worker failed"))?
            })
            .collect::<Result<Vec<_>, CoordError>>()
    })?;
    Ok(groups.into_iter().flatten().collect())
}

struct BlobBatch {
    entries: Vec<u8>,
    blobs: Vec<u8>,
    bytes: u64,
}

// Creating thousands of loose objects separately can exceed the client
// deadline on Windows. Pack small edits in one bounded, blob-only stream.
// Git's hash is authoritative for path-specific conversions. If we cannot
// reproduce its bytes, let Git stage the file directly in the private index.
fn prepare_blob_batch(
    wt: &Path,
    missing: Vec<(&String, u64, &str)>,
    entries: Vec<u8>,
    bytes: u64,
    cancel: Option<&AtomicBool>,
) -> Result<Option<BlobBatch>, CoordError> {
    const MAX_BATCH_BYTES: u64 = 4 * 1024 * 1024;
    if bytes > MAX_BATCH_BYTES {
        return Ok(None);
    }
    let mut packed = BTreeSet::new();
    let distinct: Vec<_> = missing
        .into_iter()
        .filter(|(_, _, oid)| packed.insert(*oid))
        .collect();
    // Limit concurrent opens per session. The total memory budget is shared
    // across all chunks, and workers borrow only paths with known object ids.
    let workers = thread::available_parallelism()
        .map_or(2, usize::from)
        .clamp(2, 8);
    let chunk_size = distinct.len().div_ceil(workers).max(1);
    let parts = thread::scope(|scope| {
        let mut jobs = Vec::new();
        for group in distinct.chunks(chunk_size) {
            let job = thread::Builder::new()
                .spawn_scoped(scope, move || encode_blob_group(wt, group, cancel))
                .map_err(|e| err_unavailable(format!("cannot start snapshot reader: {e}")))?;
            jobs.push(job);
        }
        jobs.into_iter()
            .map(|job| {
                job.join()
                    .map_err(|_| err_unavailable("snapshot reader failed"))?
            })
            .collect::<Result<Option<Vec<_>>, CoordError>>()
    })?;
    let Some(parts) = parts else { return Ok(None) };
    let mut blobs = parts.concat();
    if !blobs.is_empty() {
        blobs.extend_from_slice(b"done\n");
    }
    Ok(Some(BlobBatch {
        entries,
        blobs,
        bytes,
    }))
}

fn encode_blob_group(
    wt: &Path,
    group: &[(&String, u64, &str)],
    cancel: Option<&AtomicBool>,
) -> Result<Option<Vec<u8>>, CoordError> {
    let mut blobs = Vec::new();
    for &(rel, size, oid) in group {
        if cancel.is_some_and(|c| c.load(Ordering::SeqCst)) {
            return Err(err_conflict("snapshot cancelled"));
        }
        let abs = worktree_abs(wt, rel);
        let failure = |e: std::io::Error| {
            err_unavailable(format!("git add failed while reading '{rel}': {e}"))
        };
        let md = abs.symlink_metadata().map_err(failure)?;
        if reparse_point(&md) || !md.is_file() {
            return Err(err_unavailable(
                "files changed while being captured; retrying git snapshot",
            ));
        }
        let mut data = Vec::with_capacity(size as usize + 1);
        let mut options = fs::OpenOptions::new();
        options.read(true);
        #[cfg(windows)]
        {
            use std::os::windows::fs::OpenOptionsExt;
            // FILE_FLAG_OPEN_REPARSE_POINT: never follow a link swapped in after the check.
            options.custom_flags(0x0020_0000);
        }
        options
            .open(&abs)
            .map_err(failure)?
            .take(size + 1)
            .read_to_end(&mut data)
            .map_err(failure)?;
        if data.len() as u64 != size {
            return Err(err_unavailable(
                "files changed while being captured; retrying git snapshot",
            ));
        }
        if git_blob_oid(&data) != oid {
            // The only conversion handled here is CRLF to LF, verified
            // against the object id that Git computed for this exact path.
            let mut pos = 0;
            for n in 0..data.len() {
                if data[n] != b'\r' || data.get(n + 1) != Some(&b'\n') {
                    data[pos] = data[n];
                    pos += 1;
                }
            }
            data.truncate(pos);
            if git_blob_oid(&data) != oid {
                return Ok(None);
            }
        }
        blobs.extend_from_slice(format!("blob\ndata {}\n", data.len()).as_bytes());
        blobs.extend_from_slice(&data);
        blobs.push(b'\n');
    }
    Ok(Some(blobs))
}

fn build_current_tree_attempt(
    git: &GitTool,
    identity: &WorktreeIdentity,
    wt: &Path,
    filemode_trusted: bool,
    state_dir: &Path,
    cancel: Option<&AtomicBool>,
) -> Result<TreeBuildOutcome, CoordError> {
    let list = |args: &[&str]| {
        let argv: Vec<_> = args.iter().map(OsString::from).collect();
        run_git_checked(
            &git.path,
            &argv,
            Some(wt),
            None,
            GIT_COMMAND_TIMEOUT,
            cancel,
            Some(state_dir),
            None,
            GIT_STREAM_OUTPUT_CAP,
        )
    };
    let base = ls_tree_entries(git, wt, &identity.base_tree, state_dir, cancel)?;
    // A base path remains in scope even if the agent drops it from the
    // index and then adds an ignore rule for it.
    let mut tracked: BTreeSet<_> = base.keys().cloned().collect();
    let mut sparse = BTreeSet::new();
    let mut gitlinks = BTreeSet::new();
    for record in split_nul(&list(&["ls-files", "-t", "-s", "-z"])?.stdout) {
        let (meta, path) = git_path(&record)?
            .split_once('\t')
            .ok_or_else(|| err_input("invalid Git index listing"))?;
        let mut fields = meta.split_whitespace();
        let tag = fields.next();
        if fields.next() == Some("160000") {
            gitlinks.insert(path.to_owned());
        }
        if tag == Some("S") {
            sparse.insert(path.to_owned());
        }
        tracked.insert(path.to_owned());
    }
    let mut ancestors = BTreeSet::new();
    for path in &tracked {
        for (offset, _) in path.match_indices('/') {
            ancestors.insert(path[..offset].to_owned());
        }
    }
    let mut ignored = BTreeSet::new();
    for record in split_nul(
        &list(&[
            "ls-files",
            "-z",
            "--others",
            "--ignored",
            "--exclude-standard",
            "--directory",
        ])?
        .stdout,
    ) {
        let rel = git_path(&record)?.trim_end_matches('/');
        if !ancestors.contains(rel) {
            ignored.insert(rel.to_owned());
        }
    }
    let generated = crate::sessions::team::is_generated_config(state_dir, &identity.worktree_dir)?
        .then_some(crate::sessions::team::CONFIG_REL_PATH);
    let scan = scan_tree(wt, &ignored, &gitlinks, &tracked, generated, cancel)?;
    let mut excluded = Vec::new();
    let mut excluded_truncated = false;
    let mut uncovered_paths = Vec::new();
    for (path, reason) in &scan.skipped {
        if !reason.starts_with("ignored") {
            uncovered_paths.push(path.clone());
        }
        push_excluded(&mut excluded, &mut excluded_truncated, path, reason);
    }
    let mut input = Vec::new();
    let mut frozen = BTreeMap::new();
    // An inaccessible subtree is neither evidence of a deletion nor a
    // source of new blobs. Keep the recorded entries for the whole prefix.
    for root in &uncovered_paths {
        if let Some((mode, oid, _)) = base.get(root) {
            frozen.insert(root.clone(), (mode.clone(), oid.clone()));
        }
        let prefix = format!("{root}/");
        for (path, (mode, oid, _)) in base.range(prefix.clone()..) {
            if !path.starts_with(&prefix) {
                break;
            }
            frozen.insert(path.clone(), (mode.clone(), oid.clone()));
        }
    }
    let mut secrets = BTreeSet::new();
    let mut total_bytes = 0u64;
    for (path, (size, _, _, _)) in &scan.files {
        if base.get(path).is_none_or(|(_, _, n)| n != size) {
            total_bytes = total_bytes.saturating_add(*size);
            if *size > MAX_CAPTURE_FILE_BYTES || total_bytes > MAX_CAPTURE_TOTAL_BYTES {
                return Err(err_input(format!(
                    "new or changed file '{path}' exceeds the per-file capture limit or the total snapshot limit"
                )));
            }
        }
        if is_secret_path(path) {
            secrets.insert(path.clone());
            if let Some((mode, oid, _)) = base.get(path) {
                frozen.insert(path.clone(), (mode.clone(), oid.clone()));
            }
        } else {
            input.extend_from_slice(path.as_bytes());
            input.push(0);
        }
    }
    // Only absent sparse paths may retain baseline content. Never import
    // staged blobs, which can be stale or contain a secret.
    for path in sparse {
        if scan.files.contains_key(&path) || gitlinks.contains(&path) || frozen.contains_key(&path)
        {
            continue;
        }
        if let Some((mode, oid, _)) = base.get(&path) {
            frozen.insert(path.clone(), (mode.clone(), oid.clone()));
        }
        push_excluded(
            &mut excluded,
            &mut excluded_truncated,
            &path,
            "absent skip-worktree entry: content not captured",
        );
        uncovered_paths.push(path);
    }
    let mut batch = None;
    // Hash every regular file, including files with a clean stat cache.
    // Git applies the worktree's clean conversions but consults no index
    // flags for hash-object. No content is written in this comparison.
    if secrets.is_empty()
        && frozen.is_empty()
        && scan.files.values().all(|(_, _, link, _)| !*link)
        && scan
            .files
            .keys()
            .all(|name| !name.starts_with('"') && !name.contains(['\r', '\n']))
    {
        let hashes = hash_inventory(git, wt, state_dir, scan.files.keys().collect(), cancel)?;
        let mut changed_bytes = 0u64;
        let mut same_tree = scan.files.len() == base.len();
        let mut info = Vec::new();
        let mut missing = Vec::new();
        for ((rel, (size, _, _, executable)), oid) in
            scan.files.iter().zip(hashes.iter().map(String::as_str))
        {
            let previous = base.get(rel);
            let trusted_exec = if filemode_trusted {
                *executable
            } else {
                previous.is_some_and(|(m, _, _)| m == "100755")
            };
            let mode = if trusted_exec { "100755" } else { "100644" };
            let same_blob = previous.is_some_and(|(_, b, _)| b == oid);
            if !same_blob {
                changed_bytes = changed_bytes.saturating_add(*size);
                if *size > MAX_CAPTURE_FILE_BYTES || changed_bytes > MAX_CAPTURE_TOTAL_BYTES {
                    return Err(err_input(format!(
                        "file '{rel}' exceeds the per-file capture limit or the total capture limit"
                    )));
                }
                missing.push((rel, *size, oid));
            }
            if !same_blob || previous.is_none_or(|(m, _, _)| m != mode) {
                same_tree = false;
            }
            info.extend_from_slice(format!("{mode} {oid}\t{rel}\0").as_bytes());
        }
        if same_tree {
            if scan_tree(wt, &ignored, &gitlinks, &tracked, generated, cancel)? != scan {
                return Err(err_unavailable(
                    "files changed while being captured; retrying git snapshot",
                ));
            }
            return Ok(TreeBuildOutcome {
                tree_oid: identity.base_tree.clone(),
                file_count: scan.files.len(),
                total_bytes: 0,
                excluded,
                excluded_truncated,
                modified_tracked_secrets: Vec::new(),
                uncovered_paths,
            });
        }
        batch = prepare_blob_batch(wt, missing, info, changed_bytes, cancel)?;
    }
    let index = temp_index_path(state_dir)?;
    let result = (|| {
        let run = |args: &[&str], data: Option<Vec<u8>>| {
            let argv: Vec<_> = args.iter().map(OsString::from).collect();
            run_git_checked(
                &git.path,
                &argv,
                Some(wt),
                data,
                GIT_COMMAND_TIMEOUT,
                cancel,
                Some(state_dir),
                Some(&index),
                GIT_STREAM_OUTPUT_CAP,
            )
        };
        if let Some(batch) = batch {
            // Length-framed blobs only. No agent-supplied paths, commands,
            // commits or refs are sent to fast-import.
            if !batch.blobs.is_empty() {
                run(&["fast-import", "--quiet", "--done"], Some(batch.blobs))?;
            }
            run(&["update-index", "-z", "--index-info"], Some(batch.entries))?;
            let output = run(&["write-tree"], None)?;
            let oid = git_text(&output)?.trim().to_owned();
            if !hex_oid(&oid) {
                return Err(err_unavailable(
                    "git write-tree returned an invalid tree id",
                ));
            }
            return Ok((oid, Vec::new(), batch.bytes));
        }
        // A new index has no cached timestamps, sparse bits or fsmonitor data.
        // update-index consumes exact NUL-delimited names, including ignored links.
        run(
            &[
                "-c",
                "core.ignoreCase=false",
                "-c",
                "core.sparseCheckout=false",
                "update-index",
                "--add",
                "-z",
                "--stdin",
            ],
            Some(input),
        )
        .map_err(|e| {
            err_unavailable(format!(
                "git add failed while populating the snapshot index: {}",
                e.message
            ))
        })?;
        let entries = ls_files_index_entries(git, wt, &index, state_dir, cancel)?;
        let mut expected = 0;
        let mut changed_bytes = 0u64;
        for (path, (_, _, link, _)) in &scan.files {
            if secrets.contains(path) {
                continue;
            }
            expected += 1;
            let Some((mode, oid)) = entries.get(path) else {
                return Err(err_unavailable(format!(
                    "git omitted '{path}' from the snapshot index"
                )));
            };
            if base.get(path).is_none_or(|(_, old, _)| old != oid) {
                let size = scan.files[path].0;
                changed_bytes = changed_bytes.saturating_add(size);
                if size > MAX_CAPTURE_FILE_BYTES || changed_bytes > MAX_CAPTURE_TOTAL_BYTES {
                    return Err(err_input(format!(
                        "file '{path}' exceeds the per-file capture limit or total capture limit"
                    )));
                }
            }
            if !matches!(mode.as_str(), "100644" | "100755" | "120000")
                || (*link && mode != "120000")
            {
                return Err(err_input(format!("unsupported Git mode for '{path}'")));
            }
            if !filemode_trusted
                && mode == "100644"
                && base.get(path).is_some_and(|(m, _, _)| m == "100755")
            {
                frozen.insert(path.clone(), ("100755".to_owned(), oid.clone()));
            }
        }
        if entries.len() != expected {
            return Err(err_unavailable(
                "git index does not match the worktree inventory",
            ));
        }
        if !frozen.is_empty() {
            let mut info = Vec::new();
            for (path, (mode, oid)) in &frozen {
                info.extend_from_slice(format!("{mode} {oid}\t{path}\0").as_bytes());
            }
            run(&["update-index", "-z", "--index-info"], Some(info))?;
        }
        let mut modified = Vec::new();
        if secrets.iter().any(|p| base.contains_key(p)) {
            let diff = run(
                &[
                    "diff",
                    "--no-ext-diff",
                    "--no-textconv",
                    "--no-renames",
                    "--name-only",
                    "-z",
                ],
                None,
            )?;
            for rec in split_nul(&diff.stdout) {
                let path = git_path(&rec)?;
                if secrets.contains(path) {
                    modified.push(path.to_owned());
                }
            }
        }
        let output = run(&["write-tree"], None)?;
        let oid = git_text(&output)?.trim().to_owned();
        if !hex_oid(&oid) {
            return Err(err_unavailable(
                "git write-tree returned an invalid tree id",
            ));
        }
        Ok((oid, modified, changed_bytes))
    })();
    let _ = fs::remove_file(&index);
    let _ = fs::remove_file(PathBuf::from(format!("{}.lock", index.display())));
    let (tree_oid, modified_tracked_secrets, total_bytes) = result?;
    if scan_tree(wt, &ignored, &gitlinks, &tracked, generated, cancel)? != scan {
        return Err(err_unavailable(
            "files changed while being captured; retrying git snapshot",
        ));
    }
    for rel in &secrets {
        let reason = if modified_tracked_secrets.contains(rel) {
            "tracked secret-like file, modified: content not captured"
        } else if base.contains_key(rel) {
            "tracked secret-like file: content not captured"
        } else {
            "untracked secret-like file: content not captured"
        };
        push_excluded(&mut excluded, &mut excluded_truncated, rel, reason);
    }
    Ok(TreeBuildOutcome {
        tree_oid,
        file_count: scan.files.len(),
        total_bytes,
        excluded,
        excluded_truncated,
        modified_tracked_secrets,
        uncovered_paths,
    })
}

pub fn capture_snapshot_objects(
    identity: &WorktreeIdentity,
    session_id: &str,
    seq: u64,
    state_dir: &Path,
    cancel: Option<&AtomicBool>,
) -> Result<CaptureResult, CoordError> {
    validate_worktree_identity(identity, state_dir)?;
    let build = build_current_tree(identity, state_dir, cancel)?;
    let git = discover_git()?;
    let wt = PathBuf::from(&identity.worktree_dir);
    let message = format!(
        "BatonLoom snapshot {session_id}/{seq}\n\nAutomated worktree snapshot; not part of the project history.\n"
    );
    let ct_argv: Vec<OsString> = vec![
        OsString::from("commit-tree"),
        OsString::from(build.tree_oid.clone()),
        OsString::from("-p"),
        OsString::from(identity.base_commit.clone()),
    ];
    let ct_out = run_git_checked(
        &git.path,
        &ct_argv,
        Some(&wt),
        Some(message.into_bytes()),
        GIT_COMMAND_TIMEOUT,
        cancel,
        Some(state_dir),
        None,
        GIT_STREAM_OUTPUT_CAP,
    )?;
    let commit_oid = git_text(&ct_out)?.trim().to_owned();
    if !hex_oid(&commit_oid) {
        return Err(err_unavailable(
            "git commit-tree returned an invalid commit id",
        ));
    }
    let safe_session: String = session_id
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' || c == '.' {
                c
            } else {
                '_'
            }
        })
        .collect();
    let ref_name = format!("{}/{safe_session}/{seq}", ref_namespace(state_dir)?);
    let ur_argv: Vec<OsString> = vec![
        OsString::from("update-ref"),
        OsString::from(ref_name.clone()),
        OsString::from(commit_oid.clone()),
    ];
    run_git_checked(
        &git.path,
        &ur_argv,
        Some(&wt),
        None,
        GIT_COMMAND_TIMEOUT,
        cancel,
        Some(state_dir),
        None,
        GIT_STREAM_OUTPUT_CAP,
    )?;
    // Publish nothing before the objects and the ref verifiably exist.
    let verify_argv: Vec<OsString> = vec![
        OsString::from("rev-parse"),
        OsString::from("--verify"),
        OsString::from(format!("{ref_name}^{{commit}}")),
    ];
    let verify_out = run_git_checked(
        &git.path,
        &verify_argv,
        Some(&wt),
        None,
        GIT_COMMAND_TIMEOUT,
        cancel,
        Some(state_dir),
        None,
        GIT_STREAM_OUTPUT_CAP,
    )?;
    if git_text(&verify_out)?.trim() != commit_oid {
        return Err(err_unavailable(
            "snapshot ref verification failed; the snapshot was not published",
        ));
    }
    Ok(CaptureResult {
        tree_oid: build.tree_oid,
        commit_oid,
        ref_name,
        file_count: build.file_count,
        total_bytes: build.total_bytes,
        excluded: build.excluded,
        excluded_truncated: build.excluded_truncated,
        modified_tracked_secrets: build.modified_tracked_secrets,
        uncovered_paths: build.uncovered_paths,
    })
}

/// Materialize the current worktree content as a tree object for unverified
/// diffs. No commit and no ref are ever created, so nothing is left behind in
/// the ref namespace; unchanged content writes nothing because Git object
/// writing deduplicates existing objects.
pub fn capture_unverified_tree(
    identity: &WorktreeIdentity,
    state_dir: &Path,
    cancel: Option<&AtomicBool>,
) -> Result<TreeBuildOutcome, CoordError> {
    validate_worktree_identity(identity, state_dir)?;
    build_current_tree(identity, state_dir, cancel)
}

/// Bring the files of a snapshot into another session's working copy. Both copies must start
/// from the same commit and the receiving one must be unchanged, so nothing is ever merged or
/// overwritten. Returns false when the copy already holds exactly this snapshot.
pub fn apply_snapshot_to_clean_worktree(
    identity: &WorktreeIdentity,
    snapshot_tree: &str,
    state_dir: &Path,
) -> Result<bool, CoordError> {
    validate_worktree_identity(identity, state_dir)?;
    let current = build_current_tree(identity, state_dir, None)?;
    if current.tree_oid == snapshot_tree && current.modified_tracked_secrets.is_empty() {
        return Ok(false);
    }
    if current.tree_oid != identity.base_tree || !current.modified_tracked_secrets.is_empty() {
        return Err(err_conflict(
            "the receiving session already has changes in its working copy; choose a session without changes",
        ));
    }
    let git = discover_git()?;
    let wt = PathBuf::from(&identity.worktree_dir);
    let config_entries = read_config_entries(&git, &wt, state_dir, None)?;
    let attrs = attrs_files_in_tree_object(&git, &wt, snapshot_tree, state_dir)?;
    let common = PathBuf::from(&identity.common_git_dir);
    if let Some(reason) = filter_safety_from_entries(&config_entries, &wt, Some(&common), &attrs)? {
        return Err(err_conflict(format!(
            "files were not transferred: {reason}"
        )));
    }
    // Ignored files are not part of the tree, so Git could overwrite them silently.
    let before = ls_tree_entries(&git, &wt, &identity.base_tree, state_dir, None)?;
    let after = ls_tree_entries(&git, &wt, snapshot_tree, state_dir, None)?;
    if let Some(path) = after
        .keys()
        .filter(|p| !before.contains_key(*p))
        .find(|p| worktree_abs(&wt, p).symlink_metadata().is_ok())
    {
        return Err(err_conflict(format!(
            "files were not transferred: '{}' already exists in the receiving working copy",
            lossy_path(path.as_bytes())
        )));
    }
    let mut frozen = effective_frozen_configs(identity, &config_entries);
    frozen.push((
        "core.worktree".to_owned(),
        wt.to_string_lossy().into_owned(),
    ));
    let _guard = FrozenGitConfigGuard::install(&frozen);
    let run = |args: &[&str]| {
        run_git_raw(
            &git.path,
            &args.iter().map(OsString::from).collect::<Vec<_>>(),
            Some(&wt),
            None,
            GIT_COMMAND_TIMEOUT,
            None,
            Some(state_dir),
            None,
            GIT_OUTPUT_CAP,
        )
    };
    // Exit status 1 only says that some file differs from the index; `read-tree` checks that.
    run(&["update-index", "-q", "--refresh"])?;
    let out = run(&["read-tree", "-m", "-u", &identity.base_tree, snapshot_tree])?;
    if out.exit_code != 0 {
        return Err(err_conflict(format!(
            "files were not transferred: {}",
            lossy_path(&out.stderr_tail).trim()
        )));
    }
    Ok(true)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorktreeChangeAnalysis {
    pub added: usize,
    pub modified: usize,
    pub deleted: usize,
    pub first_paths: Vec<String>,
    pub modified_tracked_secrets: Vec<String>,
    pub excluded: Vec<ExcludedPath>,
    pub excluded_truncated: bool,
    pub current_tree_oid: String,
    pub uncovered_paths: Vec<String>,
}

/// Compare the live worktree against a reference tree (latest verified
/// snapshot tree or the recorded base). Untracked secret-like and ignored
/// files are never part of coverage; modified tracked secrets are reported
/// separately because their content is intentionally absent from every tree.
pub fn analyze_worktree_changes(
    identity: &WorktreeIdentity,
    reference_tree: &str,
    state_dir: &Path,
    cancel: Option<&AtomicBool>,
) -> Result<WorktreeChangeAnalysis, CoordError> {
    // Validation must precede any Git invocation: if the agent deleted `.git`,
    // Git repository discovery could otherwise escape into a parent repository.
    validate_worktree_identity(identity, state_dir)?;
    let build = build_current_tree(identity, state_dir, cancel)?;
    let mut added = 0usize;
    let mut modified = 0usize;
    let mut deleted = 0usize;
    let mut first_paths: Vec<String> = Vec::new();
    if build.tree_oid != reference_tree {
        let git = discover_git()?;
        let argv: Vec<OsString> = vec![
            OsString::from(format!("--git-dir={}", identity.common_git_dir)),
            OsString::from("diff"),
            OsString::from("--name-status"),
            OsString::from("-z"),
            OsString::from("--no-renames"),
            OsString::from(reference_tree.to_owned()),
            OsString::from(build.tree_oid.clone()),
        ];
        let out = run_git_checked(
            &git.path,
            &argv,
            None,
            None,
            GIT_COMMAND_TIMEOUT,
            cancel,
            Some(state_dir),
            None,
            GIT_STREAM_OUTPUT_CAP,
        )?;
        if out.stdout_truncated {
            return Err(err_unavailable(
                "change analysis diff output exceeded the bounded capture limit",
            ));
        }
        let parts = split_nul(&out.stdout);
        let mut i = 0usize;
        while i + 1 < parts.len() {
            let status = String::from_utf8_lossy(&parts[i]).into_owned();
            let path = String::from_utf8_lossy(&parts[i + 1]).into_owned();
            i += 2;
            let letter = status.chars().next().unwrap_or('M');
            match letter {
                'A' => {
                    added += 1;
                    if first_paths.len() < 8 {
                        first_paths.push(format!("+{path}"));
                    }
                }
                'D' => {
                    deleted += 1;
                    if first_paths.len() < 8 {
                        first_paths.push(format!("-{path}"));
                    }
                }
                _ => {
                    modified += 1;
                    if first_paths.len() < 8 {
                        first_paths.push(format!("~{path}"));
                    }
                }
            }
        }
    }
    for rel in &build.modified_tracked_secrets {
        modified += 1;
        if first_paths.len() < 8 {
            first_paths.push(format!("~{rel} (content not captured)"));
        }
    }
    Ok(WorktreeChangeAnalysis {
        added,
        modified,
        deleted,
        first_paths,
        modified_tracked_secrets: build.modified_tracked_secrets,
        excluded: build.excluded,
        excluded_truncated: build.excluded_truncated,
        current_tree_oid: build.tree_oid,
        uncovered_paths: build.uncovered_paths,
    })
}

fn hex_oid(s: &str) -> bool {
    (s.len() == 40 || s.len() == 64) && s.bytes().all(|b| b.is_ascii_hexdigit())
}

fn split_nul(bytes: &[u8]) -> Vec<Vec<u8>> {
    bytes
        .split(|b| *b == 0)
        .filter(|p| !p.is_empty())
        .map(|p| p.to_vec())
        .collect()
}

fn lossy_path(bytes: &[u8]) -> String {
    sanitize_terminal_text(&String::from_utf8_lossy(bytes))
}

fn parse_raw_diff(bytes: &[u8]) -> Result<Vec<DiffFile>, CoordError> {
    let parts = split_nul(bytes);
    let mut out = Vec::new();
    let mut i = 0usize;
    while i < parts.len() {
        let header = String::from_utf8_lossy(&parts[i]).into_owned();
        if !header.starts_with(':') {
            return Err(err_unavailable(
                "git raw diff output had an unexpected format",
            ));
        }
        let mut fields = header[1..].split_whitespace();
        let old_mode = fields.next().unwrap_or("000000").to_owned();
        let new_mode = fields.next().unwrap_or("000000").to_owned();
        let _old_oid = fields.next().unwrap_or("");
        let _new_oid = fields.next().unwrap_or("");
        let status_raw = fields.next().unwrap_or("");
        let status_letter = status_raw.chars().next().unwrap_or('M');
        i += 1;
        let old_path = if i < parts.len() {
            lossy_path(&parts[i])
        } else {
            String::new()
        };
        i += 1;
        let mut path = old_path.clone();
        let mut rename_old = None;
        if matches!(status_letter, 'R' | 'C') {
            rename_old = Some(old_path);
            if i < parts.len() {
                path = lossy_path(&parts[i]);
                i += 1;
            }
        }
        let status = match status_letter {
            'A' => "added",
            'D' => "deleted",
            'R' => "renamed",
            'C' => "copied",
            'T' => "type_changed",
            'M' => "modified",
            other => {
                return Err(err_unavailable(format!(
                    "unsupported git diff status '{other}'"
                )));
            }
        }
        .to_owned();
        out.push(DiffFile {
            path,
            old_path: rename_old,
            status,
            added_lines: None,
            deleted_lines: None,
            binary: false,
            old_mode: Some(old_mode),
            new_mode: Some(new_mode),
        });
    }
    Ok(out)
}

fn parse_numstat_diff(bytes: &[u8], files: &mut [DiffFile]) -> Result<(), CoordError> {
    let parts = split_nul(bytes);
    type NumstatKey = (Option<String>, String);
    type NumstatVal = (Option<u64>, Option<u64>, bool);
    let mut by_key: BTreeMap<NumstatKey, NumstatVal> = BTreeMap::new();
    let mut i = 0usize;
    while i < parts.len() {
        let first = String::from_utf8_lossy(&parts[i]).into_owned();
        let cols: Vec<&str> = first.split('\t').collect();
        if cols.len() < 3 {
            i += 1;
            continue;
        }
        let added = cols[0].parse::<u64>().ok();
        let deleted = cols[1].parse::<u64>().ok();
        let binary = cols[0] == "-" || cols[1] == "-";
        let third = cols[2];
        let (old, new) = if third.is_empty() {
            // Renames are encoded as added<TAB>deleted<TAB><NUL>old<NUL>new<NUL>.
            let old = if i + 1 < parts.len() {
                lossy_path(&parts[i + 1])
            } else {
                String::new()
            };
            let new = if i + 2 < parts.len() {
                lossy_path(&parts[i + 2])
            } else {
                String::new()
            };
            i += 3;
            (Some(old), new)
        } else {
            let p = lossy_path(third.as_bytes());
            i += 1;
            (None, p)
        };
        by_key.insert((old, new), (added, deleted, binary));
    }
    for f in files.iter_mut() {
        let key = (f.old_path.clone(), f.path.clone());
        if let Some((a, d, b)) = by_key
            .get(&key)
            .or_else(|| by_key.get(&(None, f.path.clone())))
        {
            f.added_lines = *a;
            f.deleted_lines = *d;
            f.binary = *b;
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub fn git_diff_objects(
    common_git_dir: &Path,
    from_tree: &str,
    to_tree: &str,
    file_offset: usize,
    file_limit: usize,
    include_patch: bool,
    diff_offset_bytes: usize,
    diff_max_bytes: usize,
    state_dir: &Path,
) -> Result<Value, CoordError> {
    if !hex_oid(from_tree) || !hex_oid(to_tree) {
        return Err(err_input("diff endpoints must be exact Git object ids"));
    }
    let git = discover_git()?;
    let file_limit = file_limit.clamp(1, DIFF_MAX_FILES);
    let diff_max_bytes = diff_max_bytes.clamp(1, DIFF_MAX_BYTES_LIMIT);
    let base_args = || -> Vec<OsString> {
        vec![
            OsString::from(format!(
                "--git-dir={}",
                strip_verbatim_prefix(common_git_dir).display()
            )),
            OsString::from("diff"),
            OsString::from("--no-ext-diff"),
            OsString::from("--no-textconv"),
            OsString::from("--find-renames"),
        ]
    };
    let mut raw_args = base_args();
    raw_args.push(OsString::from("--raw"));
    raw_args.push(OsString::from("-z"));
    raw_args.push(OsString::from(from_tree));
    raw_args.push(OsString::from(to_tree));
    let raw_out = run_git_command(
        &git.path,
        &raw_args,
        None,
        None,
        GIT_COMMAND_TIMEOUT,
        None,
        Some(state_dir),
    )?;
    if raw_out.stdout_truncated {
        return Err(err_unavailable(
            "raw git diff output exceeded the bounded capture limit",
        ));
    }
    let mut files = parse_raw_diff(&raw_out.stdout)?;
    let mut num_args = base_args();
    num_args.push(OsString::from("--numstat"));
    num_args.push(OsString::from("-z"));
    num_args.push(OsString::from(from_tree));
    num_args.push(OsString::from(to_tree));
    let num_out = run_git_command(
        &git.path,
        &num_args,
        None,
        None,
        GIT_COMMAND_TIMEOUT,
        None,
        Some(state_dir),
    )?;
    if num_out.stdout_truncated {
        return Err(err_unavailable(
            "git numstat output exceeded the bounded capture limit",
        ));
    }
    parse_numstat_diff(&num_out.stdout, &mut files)?;
    let total_files = files.len();
    let page: Vec<DiffFile> = files
        .into_iter()
        .skip(file_offset)
        .take(file_limit)
        .collect();
    let next_file_offset = if file_offset + page.len() < total_files {
        Some(file_offset + page.len())
    } else {
        None
    };
    let mut patch_text = String::new();
    let mut patch_truncated = false;
    let mut patch_total_bytes = 0usize;
    let mut next_diff_offset = Value::Null;
    if include_patch {
        let mut patch_args = base_args();
        patch_args.push(OsString::from("--patch"));
        patch_args.push(OsString::from("-z"));
        patch_args.push(OsString::from(from_tree));
        patch_args.push(OsString::from(to_tree));
        let patch_out = run_git_command(
            &git.path,
            &patch_args,
            None,
            None,
            GIT_COMMAND_TIMEOUT,
            None,
            Some(state_dir),
        )?;
        let sanitized = sanitize_terminal_text(&String::from_utf8_lossy(&patch_out.stdout));
        patch_total_bytes = sanitized.len();
        if patch_out.stdout_truncated {
            patch_truncated = true;
        }
        let start = diff_offset_bytes.min(patch_total_bytes);
        let end = (start + diff_max_bytes).min(patch_total_bytes);
        let mut start_boundary = start;
        while start_boundary > 0 && !sanitized.is_char_boundary(start_boundary) {
            start_boundary -= 1;
        }
        let mut end_boundary = end;
        while end_boundary < patch_total_bytes && !sanitized.is_char_boundary(end_boundary) {
            end_boundary -= 1;
        }
        patch_text = sanitized[start_boundary..end_boundary].to_owned();
        if end_boundary < patch_total_bytes || patch_out.stdout_truncated {
            patch_truncated = true;
            if end_boundary < patch_total_bytes {
                next_diff_offset = json!(end_boundary);
            }
        }
    }
    let mut response = json!({
        "files": page,
        "total_files": total_files,
        "file_offset": file_offset,
        "file_limit": file_limit,
        "files_truncated": next_file_offset.is_some(),
        "next_file_offset": next_file_offset,
        "binary_note": "binary files are identified as binary; their bytes are not rendered",
        "terminal_control_sequences_stripped": true,
    });
    if include_patch {
        response.as_object_mut().expect("object").insert(
            "diff".to_owned(),
            json!({
                "text": patch_text,
                "offset_bytes": diff_offset_bytes,
                "max_bytes": diff_max_bytes,
                "total_bytes": patch_total_bytes,
                "truncated": patch_truncated,
                "next_offset_bytes": next_diff_offset,
            }),
        );
    }
    let encoded = serde_json::to_vec(&response).map_err(|e| err_unavailable(e.to_string()))?;
    if encoded.len() > crate::coordination::types::MAX_WIRE_FRAME_BYTES {
        return Err(CoordError::response_too_large(
            "diff response exceeded the operator frame limit; request fewer files or fewer diff bytes",
        ));
    }
    Ok(response)
}

pub fn remove_worktree_recorded(
    identity: &WorktreeIdentity,
    state_dir: &Path,
) -> Result<(), CoordError> {
    validate_worktree_identity(identity, state_dir)?;
    let git = discover_git()?;
    remove_created_worktree(
        &git,
        Path::new(&identity.project_dir),
        Path::new(&identity.worktree_dir),
        state_dir,
    )?;
    let path = Path::new(&identity.worktree_dir);
    if path.exists() || path.symlink_metadata().is_ok() {
        return Err(err_unavailable(format!(
            "git worktree remove left '{}' behind; refusing to delete anything else",
            path.display()
        )));
    }
    let _ = fs::remove_file(owner_record_path(
        state_dir,
        &session_path_component(&identity.owner_token),
    ));
    Ok(())
}

pub fn cleanup_orphan_worktrees(
    state_dir: &Path,
    recorded_worktrees: &BTreeSet<PathBuf>,
    live_session_components: &BTreeSet<String>,
    cancel: Option<&AtomicBool>,
) -> Result<OrphanCleanupReport, CoordError> {
    let mut report = OrphanCleanupReport::default();
    let root = state_dir.join("worktrees");
    if !root.exists() {
        return Ok(report);
    }
    let root = root
        .canonicalize()
        .map(|p| strip_verbatim_prefix(&p))
        .map_err(|e| {
            err_unavailable(format!(
                "failed to canonicalize BatonLoom worktree root: {e}"
            ))
        })?;
    let git = discover_git()?;
    let entries = fs::read_dir(&root)
        .map_err(|e| err_unavailable(format!("failed to list worktree root: {e}")))?;
    for entry in entries {
        if cancel.is_some_and(|c| c.load(Ordering::SeqCst)) {
            return Err(err_conflict("startup worktree cleanup cancelled"));
        }
        let entry =
            entry.map_err(|e| err_unavailable(format!("failed to list worktree root: {e}")))?;
        let name = entry.file_name().to_string_lossy().into_owned();
        if !name.starts_with("session-") {
            continue;
        }
        // Never auto-delete a directory whose session row exists in any form,
        // even if its metadata is corrupted and cannot be parsed.
        let component = name.trim_start_matches("session-").to_owned();
        if live_session_components.contains(&component) {
            continue;
        }
        let path = entry.path();
        if !matches!(entry.metadata(),Ok(md) if !reparse_point(&md)) {
            report.kept.push(format!(
                "{}: inaccessible directory or link",
                path.display()
            ));
            continue;
        }
        let Ok(canon) = path.canonicalize() else {
            report
                .kept
                .push(format!("{}: cannot be canonicalized", path.display()));
            continue;
        };
        let canon = strip_verbatim_prefix(&canon);
        if canon != path || !canon.starts_with(&root) || recorded_worktrees.contains(&canon) {
            continue;
        }
        let dotgit = canon.join(".git");
        if !dotgit.exists() {
            // A creation can crash before Git writes .git. Direct deletion is
            // acceptable only for a completely empty directory inside
            // BatonLoom's private worktrees root.
            let empty = fs::read_dir(&canon)
                .map(|mut it| it.next().is_none())
                .unwrap_or(false);
            if empty && fs::remove_dir(&canon).is_ok() {
                report.removed.push(canon.to_string_lossy().into_owned());
            } else if !empty {
                report.kept.push(format!(
                    "{}: no .git link but the directory is not empty; kept for manual inspection",
                    canon.display()
                ));
            }
            continue;
        }
        // Real orphan with a .git link: remove only if provably unchanged -
        // HEAD is still the recorded base commit and there is no modified,
        // untracked or ignored content. Anything else is agent work and is
        // kept and reported, never deleted.
        match orphan_provably_unchanged(&git, &canon, state_dir, cancel) {
            Ok(true) => {
                let remove_res = (|| -> Result<(), CoordError> {
                    let text = fs::read_to_string(&dotgit)
                        .map_err(|e| err_unavailable(format!("unreadable .git link: {e}")))?;
                    let raw_gitdir = text
                        .trim()
                        .strip_prefix("gitdir:")
                        .map(str::trim)
                        .ok_or_else(|| err_unavailable("malformed .git link".to_owned()))?;
                    let gitdir = if Path::new(raw_gitdir).is_absolute() {
                        PathBuf::from(raw_gitdir)
                    } else {
                        canon.join(raw_gitdir)
                    };
                    let common_raw = fs::read_to_string(gitdir.join("commondir"))
                        .map_err(|e| err_unavailable(format!("unreadable commondir: {e}")))?;
                    let common = if Path::new(common_raw.trim()).is_absolute() {
                        PathBuf::from(common_raw.trim())
                    } else {
                        gitdir.join(common_raw.trim())
                    };
                    let argv: Vec<OsString> = vec![
                        OsString::from(format!("--git-dir={}", strip_verbatim_prefix(&common).display())),
                        OsString::from("worktree"),
                        OsString::from("remove"),
                        OsString::from("--force"),
                        canon.as_os_str().to_os_string(),
                    ];
                    run_git_command(
                        &git.path,
                        &argv,
                        None,
                        None,
                        GIT_COMMAND_TIMEOUT,
                        cancel,
                        Some(state_dir),
                    )?;
                    Ok(())
                })();
                match remove_res {
                    Ok(()) => report.removed.push(canon.to_string_lossy().into_owned()),
                    Err(e) => report.kept.push(format!(
                        "{}: removal failed: {}",
                        canon.display(),
                        e.message
                    )),
                }
            }
            Ok(false) => report.kept.push(format!(
                "{}: content differs from the recorded base or the base is unverifiable; kept for manual inspection",
                canon.display()
            )),
            Err(e) => report.kept.push(format!(
                "{}: orphan verification failed: {}; kept for manual inspection",
                canon.display(),
                e.message
            )),
        }
    }
    Ok(report)
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct OrphanCleanupReport {
    pub removed: Vec<String>,
    pub kept: Vec<String>,
}

/// An orphaned worktree is provably unchanged only when its HEAD is exactly
/// the base commit recorded in a daemon ownership record for this directory
/// and Git reports no modified, untracked or ignored content.
fn orphan_provably_unchanged(
    git: &GitTool,
    canon: &Path,
    state_dir: &Path,
    cancel: Option<&AtomicBool>,
) -> Result<bool, CoordError> {
    let owners_dir = state_dir.join("worktree-owners");
    let mut recorded = None;
    for entry in fs::read_dir(&owners_dir)
        .map_err(|e| err_unavailable(format!("cannot check worktree ownership: {e}")))?
    {
        let entry = entry
            .map_err(|e| err_unavailable(format!("cannot enumerate worktree ownership: {e}")))?;
        let Ok(bytes) = fs::read(entry.path()) else {
            continue;
        };
        let Ok(parsed) = serde_json::from_slice::<Value>(&bytes) else {
            continue;
        };
        let Some(raw) = parsed.get("identity") else {
            continue;
        };
        let Ok(id) = serde_json::from_value::<WorktreeIdentity>(raw.clone()) else {
            continue;
        };
        if same_recorded_path(canon, Path::new(&id.worktree_dir)) {
            recorded = Some(id);
            break;
        }
    }
    let Some(identity) = recorded else {
        return Ok(false);
    };
    validate_worktree_identity(&identity, state_dir)?;
    let base = identity.base_commit.as_str();
    // A clean status alone can hide assume-unchanged or sparse edits.
    let build = build_current_tree(&identity, state_dir, cancel)?;
    if build.tree_oid != identity.base_tree
        || !build.modified_tracked_secrets.is_empty()
        || !build.uncovered_paths.is_empty()
        || !build.excluded.is_empty()
        || build.excluded_truncated
    {
        return Ok(false);
    }
    let _guard = FrozenGitConfigGuard::install(&effective_frozen_configs(
        &identity,
        &read_config_entries(git, canon, state_dir, cancel)?,
    ));
    let head_argv: Vec<OsString> = vec![
        OsString::from("rev-parse"),
        OsString::from("--verify"),
        OsString::from("HEAD^{commit}"),
    ];
    let head_out = run_git_checked(
        &git.path,
        &head_argv,
        Some(canon),
        None,
        GIT_COMMAND_TIMEOUT,
        cancel,
        Some(state_dir),
        None,
        GIT_STREAM_OUTPUT_CAP,
    )?;
    if git_text(&head_out)?.trim() != base {
        return Ok(false);
    }
    let status_argv: Vec<OsString> = [
        "status",
        "--porcelain=v1",
        "-z",
        "--untracked-files=all",
        "--no-renames",
        "--ignored=matching",
    ]
    .iter()
    .map(OsString::from)
    .collect();
    let status_out = run_git_checked(
        &git.path,
        &status_argv,
        Some(canon),
        None,
        GIT_COMMAND_TIMEOUT,
        cancel,
        Some(state_dir),
        None,
        GIT_STREAM_OUTPUT_CAP,
    )?;
    Ok(status_out.stdout.is_empty())
}

pub fn cleanup_orphan_snapshot_refs(
    common_git_dir: &Path,
    live_refs: &BTreeSet<String>,
    state_dir: &Path,
) -> Result<Vec<String>, CoordError> {
    let git = discover_git()?;
    // Only this state directory's own installation namespace is ever
    // enumerated or deleted; other BatonLoom installations sharing the
    // repository keep their snapshots.
    let pattern = format!("{}/", ref_namespace(state_dir)?);
    let argv: Vec<OsString> = vec![
        OsString::from(format!(
            "--git-dir={}",
            strip_verbatim_prefix(common_git_dir).display()
        )),
        OsString::from("for-each-ref"),
        OsString::from("--format=%(refname)"),
        OsString::from(&pattern),
    ];
    let out = run_git_command(
        &git.path,
        &argv,
        None,
        None,
        GIT_COMMAND_TIMEOUT,
        None,
        Some(state_dir),
    )?;
    let text = String::from_utf8_lossy(&out.stdout);
    let mut removed = Vec::new();
    for line in text.lines() {
        let refname = line.trim();
        if !refname.starts_with(&pattern) || live_refs.contains(refname) {
            continue;
        }
        let del_argv: Vec<OsString> = vec![
            OsString::from(format!(
                "--git-dir={}",
                strip_verbatim_prefix(common_git_dir).display()
            )),
            OsString::from("update-ref"),
            OsString::from("-d"),
            OsString::from(refname),
        ];
        run_git_command(
            &git.path,
            &del_argv,
            None,
            None,
            GIT_COMMAND_TIMEOUT,
            None,
            Some(state_dir),
        )?;
        removed.push(refname.to_owned());
    }
    Ok(removed)
}

pub fn isolation_metadata(identity: Option<&WorktreeIdentity>) -> Value {
    if let Some(id) = identity {
        json!({
            "mode": "git_worktree",
            "project_dir": id.project_dir,
            "worktree_dir": id.worktree_dir,
            "base_commit": id.base_commit,
            "base_tree": id.base_tree,
            "common_git_dir": id.common_git_dir,
            "worktree_git_dir": id.worktree_git_dir,
            "owner_token": id.owner_token,
            "initial_dirty": id.initial_dirty,
            "initial_dirty_paths": id.initial_dirty_paths,
            "frozen_core_config": id.frozen_core_config,
            "note": "A Git worktree is a separate folder, not a sandbox.",
        })
    } else {
        json!({
            "mode": "none",
            "project_dir": Value::Null,
            "worktree_dir": Value::Null,
            "base_commit": Value::Null,
            "base_tree": Value::Null,
            "note": "No isolated working copy; the agent runs in the trusted project folder.",
        })
    }
}

pub fn identity_from_metadata(metadata: &Value) -> Option<WorktreeIdentity> {
    let iso = metadata.get("isolation")?;
    if iso.get("mode").and_then(Value::as_str) != Some("git_worktree") {
        return None;
    }
    Some(WorktreeIdentity {
        project_dir: iso.get("project_dir")?.as_str()?.to_owned(),
        worktree_dir: iso.get("worktree_dir")?.as_str()?.to_owned(),
        base_commit: iso.get("base_commit")?.as_str()?.to_owned(),
        base_tree: iso.get("base_tree")?.as_str()?.to_owned(),
        common_git_dir: iso.get("common_git_dir")?.as_str()?.to_owned(),
        worktree_git_dir: iso.get("worktree_git_dir")?.as_str()?.to_owned(),
        owner_token: iso.get("owner_token")?.as_str()?.to_owned(),
        initial_dirty: iso
            .get("initial_dirty")
            .and_then(Value::as_bool)
            .unwrap_or(false),
        initial_dirty_paths: iso
            .get("initial_dirty_paths")
            .and_then(Value::as_array)
            .map(|arr| {
                arr.iter()
                    .filter_map(Value::as_str)
                    .map(str::to_owned)
                    .collect()
            })
            .unwrap_or_default(),
        frozen_core_config: iso
            .get("frozen_core_config")
            .and_then(Value::as_object)
            .map(|obj| {
                obj.iter()
                    .filter_map(|(k, v)| v.as_str().map(|vs| (k.clone(), vs.to_owned())))
                    .collect()
            })
            .unwrap_or_default(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalized_identity_comparison() {
        for (native, verbatim) in [
            (r"C:\repo", r"\\?\C:\repo"),
            (r"\\host\share\tree", r"\\?\UNC\host\share\tree"),
        ] {
            assert!(same_recorded_path(Path::new(verbatim), Path::new(native)));
            assert!(same_recorded_path(Path::new(native), Path::new(verbatim)));
        }
        assert!(!same_recorded_path(
            Path::new(r"\\?\C:\other"),
            Path::new(r"C:\repo")
        ));
    }
    #[test]
    fn verbatim_prefix_stripping() {
        assert_eq!(
            strip_verbatim_prefix_str("\\\\?\\C:\\Users\\x\\proj"),
            "C:\\Users\\x\\proj"
        );
        assert_eq!(
            strip_verbatim_prefix_str("\\\\?\\UNC\\server\\share\\proj"),
            "\\\\server\\share\\proj"
        );
        assert_eq!(strip_verbatim_prefix_str("C:\\Users\\x"), "C:\\Users\\x");
        assert_eq!(strip_verbatim_prefix_str("/home/x/proj"), "/home/x/proj");
        assert_eq!(strip_verbatim_prefix_str(""), "");
        // Edge: prefix-like text deeper in the path is untouched.
        assert_eq!(
            strip_verbatim_prefix_str("/home/x/\\\\?\\y"),
            "/home/x/\\\\?\\y"
        );
    }

    #[test]
    fn git_blob_oid_matches_git_sha1_object_format() {
        assert_eq!(
            git_blob_oid(b""),
            "e69de29bb2d1d6434b8b29ae775ad8c2e48c5391"
        );
        assert_eq!(
            git_blob_oid(b"abc"),
            "f2ba8f84ab5c1bce84a7b441cb1959cfc7093b7f"
        );
    }
}
