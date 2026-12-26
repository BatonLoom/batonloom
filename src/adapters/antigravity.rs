use crate::adapters::error::{AdapterError, sanitize_for_diagnostics, sanitize_terminal_text};
use crate::adapters::live::{
    ANTIGRAVITY_APPROVALS_CHOICES, APPROVALS_OPTION, LiveTurn, Observer, antigravity_is_live,
    require_live, run_antigravity,
};
use crate::adapters::manifest::{
    AdapterManifest, ArgEntry, DriverKind, InputMode, MANIFEST_VERSION_1, OptionSpec, ResumeSpec,
    has_control_chars, is_shell_script_extension, parse_strict_json,
};
use crate::adapters::plan::{
    DEFAULT_MAX_LINE_BYTES, DEFAULT_MAX_STDERR_TAIL_BYTES, DriverLimits, LaunchPlan,
    RequestedCapability, ResumeContext, SessionScope,
};
use crate::adapters::process::{
    ChildReapGuard, ProcessRunRequest, TurnContext, TurnEvent, TurnOutput, drain_io_after_kill,
    recv_io_with_deadline,
};
use crate::adapters::registry::AdapterCapabilities;
use crate::ipc::crypto::sha256_hex;
use serde::Serialize;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::fs;
use std::io::{ErrorKind, Read, Write};
use std::path::Path;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{
    Arc, Mutex,
    mpsc::{self, SyncSender},
};
use std::thread;
use std::time::{Duration, Instant};

pub const ANTIGRAVITY_ADAPTER_ID: &str = "antigravity";
pub const ANTIGRAVITY_ADAPTER_LABEL: &str = "Antigravity (agy)";
pub const ANTIGRAVITY_DEFAULT_TURN_TIMEOUT_SECS: u64 = 30 * 60; // 30 minutes
pub const ANTIGRAVITY_MIN_TURN_TIMEOUT_SECS: u64 = 60; // 1 minute
pub const ANTIGRAVITY_MAX_TURN_TIMEOUT_SECS: u64 = 4 * 60 * 60; // 4 hours
pub const ANTIGRAVITY_MAX_STDOUT_BYTES: usize = 64 * 1024 * 1024; // 64 MiB
pub const ANTIGRAVITY_TEMPORARY_ERROR_MESSAGE: &str =
    "Antigravity reported a temporary error and may be retrying";

pub const ANTIGRAVITY_EFFORT_CHOICES: &[&str] = &["none", "low", "medium", "high", "xhigh", "max"];
pub const ANTIGRAVITY_MODE_CHOICES: &[&str] = &["accept-edits", "auto", "plan"];
pub const ANTIGRAVITY_SANDBOX_CHOICES: &[&str] = &["on", "off"];

const MAX_MODEL_NAME_BYTES: usize = 128;
const MAX_USAGE_JSON_BYTES: usize = 8 * 1024;

/// Returns finite driver limits for Antigravity: 64 MiB total stdout per turn, 1 MiB per line,
/// and 64 KiB rolling stderr tail. Leaves `DriverLimits::default()` unchanged for other adapters.
pub fn antigravity_driver_limits() -> DriverLimits {
    DriverLimits {
        max_line_bytes: DEFAULT_MAX_LINE_BYTES,
        max_stdout_bytes: ANTIGRAVITY_MAX_STDOUT_BYTES,
        max_stderr_tail_bytes: DEFAULT_MAX_STDERR_TAIL_BYTES,
    }
}

/// Partial turn metadata observed from `init`, `step_update`, or `result` events.
/// Retained and persisted even when a turn ends in error, cancel, timeout, or restart.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct AntigravityTurnMeta {
    pub conversation_id: Option<String>,
    pub confirmed_model: Option<String>,
    pub usage: Option<Value>,
}

/// Live out-of-band notifications emitted by `AntigravityDriver` during stream parsing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AntigravityNotice {
    MetaUpdated(AntigravityTurnMeta),
    TemporaryError { message: String },
    TemporaryErrorCleared,
}

/// Built-in Windows environment allowlist needed for `agy` to locate the OS user profile and login
/// without inheriting daemon secrets, BatonLoom invites, or unrelated provider keys.
#[cfg(windows)]
const ANTIGRAVITY_ENV_ALLOWLIST_WINDOWS: &[&str] = &[
    "SYSTEMROOT",
    "WINDIR",
    "TEMP",
    "TMP",
    "USERPROFILE",
    "LOCALAPPDATA",
    "APPDATA",
    "HOMEDRIVE",
    "HOMEPATH",
    "PATH",
];

/// Built-in Unix environment allowlist (plus safe `XDG_*` variables) needed for `agy` to locate
/// the user profile and login without inheriting daemon secrets or BatonLoom invites.
#[cfg(unix)]
const ANTIGRAVITY_ENV_ALLOWLIST_UNIX: &[&str] = &["HOME", "USER", "PATH", "TMPDIR"];

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct AntigravityDiscovery {
    pub available: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub executable_path: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

/// Built-in descriptor for the `antigravity` driver: `agy acp`, or stream-json with `cli-rules`.
/// Does not alter format 1 user manifests.
pub fn builtin_antigravity_manifest() -> AdapterManifest {
    AdapterManifest {
        version: MANIFEST_VERSION_1,
        id: ANTIGRAVITY_ADAPTER_ID.to_owned(),
        label: ANTIGRAVITY_ADAPTER_LABEL.to_owned(),
        driver: DriverKind::Antigravity,
        program: "agy".to_owned(),
        args: vec![
            ArgEntry::Literal("--input-format".to_owned()),
            ArgEntry::Literal("stream-json".to_owned()),
            ArgEntry::Literal("--output-format".to_owned()),
            ArgEntry::Literal("stream-json".to_owned()),
        ],
        options: vec![
            OptionSpec {
                id: "model".to_owned(),
                label: "Model".to_owned(),
                choices: Vec::new(),
            },
            OptionSpec {
                id: "effort".to_owned(),
                label: "Reasoning".to_owned(),
                choices: ANTIGRAVITY_EFFORT_CHOICES
                    .iter()
                    .map(|s| (*s).to_owned())
                    .collect(),
            },
            OptionSpec {
                id: "mode".to_owned(),
                label: "Mode".to_owned(),
                choices: ANTIGRAVITY_MODE_CHOICES
                    .iter()
                    .map(|s| (*s).to_owned())
                    .collect(),
            },
            OptionSpec {
                id: "sandbox".to_owned(),
                label: "Sandbox".to_owned(),
                choices: ANTIGRAVITY_SANDBOX_CHOICES
                    .iter()
                    .map(|s| (*s).to_owned())
                    .collect(),
            },
            OptionSpec {
                id: APPROVALS_OPTION.to_owned(),
                label: "Approvals".to_owned(),
                choices: ANTIGRAVITY_APPROVALS_CHOICES
                    .iter()
                    .map(|s| (*s).to_owned())
                    .collect(),
            },
        ],
        input: Some(InputMode::StdinJsonl),
        output: None,
        resume: Some(ResumeSpec {
            flag: "--conversation".to_owned(),
        }),
        team_tools: Some(crate::adapters::manifest::TeamToolsMode::AgentsMcpConfig),
    }
}

/// Deterministic SHA-256 digest of the built-in Antigravity driver specification.
/// Bound to trust grants in the same way imported manifest digests are bound.
pub fn builtin_antigravity_digest() -> String {
    const CANONICAL_SPEC: &str = concat!(
        "batonloom-builtin-driver:antigravity:v2:",
        "protocol=acp|stream-json:",
        "options=model,effort(none|low|medium|high|xhigh|max),mode(accept-edits|auto|plan),sandbox(on|off),approvals(ask|deny|cli-rules):",
        "default_sandbox=on:default_approvals=ask:resume=--conversation"
    );
    sha256_hex(CANONICAL_SPEC.as_bytes())
}

pub fn validate_antigravity_turn_timeout_secs(secs: u64) -> Result<u64, AdapterError> {
    if !(ANTIGRAVITY_MIN_TURN_TIMEOUT_SECS..=ANTIGRAVITY_MAX_TURN_TIMEOUT_SECS).contains(&secs) {
        return Err(AdapterError::invalid_option(
            "turn_timeout_secs",
            format!(
                "turn_timeout_secs must be between {ANTIGRAVITY_MIN_TURN_TIMEOUT_SECS} (1 minute) and {ANTIGRAVITY_MAX_TURN_TIMEOUT_SECS} (4 hours)"
            ),
        ));
    }
    Ok(secs)
}

/// Pure filesystem PATH lookup. Never spawns the program and ignores relative PATH entries.
pub(super) fn discover_native_cli(
    path_var: Option<&std::ffi::OsStr>,
    program: &str,
    product: &str,
) -> AntigravityDiscovery {
    let Some(raw) = path_var else {
        return AntigravityDiscovery {
            available: false,
            executable_path: None,
            reason: Some(format!(
                "PATH environment variable is not set; '{program}' could not be located."
            )),
        };
    };

    let mut saw_script_wrapper = false;
    for dir in std::env::split_paths(raw) {
        if dir.as_os_str().is_empty() || !dir.is_absolute() {
            continue;
        }
        #[cfg(windows)]
        {
            let exe = dir.join(format!("{program}.exe"));
            if is_valid_native_executable(&exe) {
                let canon = fs::canonicalize(&exe).unwrap_or(exe);
                return AntigravityDiscovery {
                    available: true,
                    executable_path: Some(canon.to_string_lossy().into_owned()),
                    reason: None,
                };
            }
            if dir.join(format!("{program}.cmd")).is_file()
                || dir.join(format!("{program}.bat")).is_file()
            {
                saw_script_wrapper = true;
            }
        }
        #[cfg(unix)]
        {
            let exe = dir.join(program);
            if is_valid_native_executable(&exe) {
                let canon = fs::canonicalize(&exe).unwrap_or(exe);
                return AntigravityDiscovery {
                    available: true,
                    executable_path: Some(canon.to_string_lossy().into_owned()),
                    reason: None,
                };
            }
            if dir.join(format!("{program}.sh")).is_file() {
                saw_script_wrapper = true;
            }
        }
    }

    let reason = if saw_script_wrapper {
        format!(
            "Only a batch/script wrapper for '{program}' was found on PATH; BatonLoom forbids .bat/.cmd/.sh wrappers and requires a native executable."
        )
    } else {
        format!(
            "Program '{program}' was not found on PATH. Install {product} or configure its executable path in Setup."
        )
    };
    AntigravityDiscovery {
        available: false,
        executable_path: None,
        reason: Some(reason),
    }
}

pub(super) fn is_valid_native_executable(path: &Path) -> bool {
    let raw = path.to_string_lossy();
    if is_shell_script_extension(&raw) {
        return false;
    }
    let Ok(meta) = fs::metadata(path) else {
        return false;
    };
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        meta.is_file() && (meta.permissions().mode() & 0o111 != 0)
    }
    #[cfg(not(unix))]
    {
        meta.is_file()
    }
}

fn is_forbidden_dangerous_flag(s: &str) -> bool {
    let lower = s.to_ascii_lowercase();
    lower.contains("dangerously-skip-permissions")
        || lower.contains("dangerously_skip_permissions")
        || lower.contains("skip-permissions")
        || lower.contains("skip_permissions")
}

/// Pure, side-effect-free launch planner for the built-in `antigravity` driver.
/// Never passes `-p` or prompt text in argv, defaults to `--sandbox`, omits `--mode` by default,
/// and rejects `--dangerously-skip-permissions`.
pub fn plan_antigravity_launch(
    manifest: &AdapterManifest,
    selected: &BTreeMap<String, String>,
    resume: Option<(&ResumeContext, &SessionScope)>,
    requested_caps: &[RequestedCapability],
) -> Result<LaunchPlan, AdapterError> {
    let capabilities = AdapterCapabilities::from_manifest(manifest);

    for cap in requested_caps {
        match cap {
            RequestedCapability::AutoSend
            | RequestedCapability::SessionResume
            | RequestedCapability::StreamingDeltas => {}
            RequestedCapability::InteractiveTerminal => {
                return Err(AdapterError::unsupported_capability(
                    Some("driver"),
                    "interactive terminal mode is not supported by driver 'antigravity'",
                ));
            }
            RequestedCapability::Wake => {
                return Err(AdapterError::unsupported_capability(
                    Some("wake"),
                    "adapter drivers cannot grant wake capability",
                ));
            }
            RequestedCapability::WriteRights => {
                return Err(AdapterError::unsupported_capability(
                    Some("write_rights"),
                    "adapter drivers cannot grant file write rights",
                ));
            }
            RequestedCapability::LeaderAuthority => {
                return Err(AdapterError::unsupported_capability(
                    Some("leader_authority"),
                    "adapter drivers cannot grant leader authority",
                ));
            }
            RequestedCapability::ForeignSessionResume => {
                return Err(AdapterError::unsupported_capability(
                    Some("foreign_session_resume"),
                    "resuming a foreign session context is forbidden",
                ));
            }
        }
    }

    for (key, value) in selected {
        if is_forbidden_dangerous_flag(key) || is_forbidden_dangerous_flag(value) {
            return Err(AdapterError::unsupported_capability(
                Some(format!("option.{key}")),
                "--dangerously-skip-permissions is forbidden and not supported by BatonLoom",
            ));
        }
        if key == "native_session_id" || key == "conversation" || key == "conversation_id" {
            return Err(AdapterError::invalid_option(
                format!("option.{key}"),
                "conversation id cannot be passed as an option; use trusted resume context",
            ));
        }
        if value.is_empty() || has_control_chars(value) {
            return Err(AdapterError::invalid_option(
                format!("option.{key}"),
                "option value must be non-empty without control characters",
            ));
        }
        if value.starts_with('-') {
            return Err(AdapterError::invalid_option(
                format!("option.{key}"),
                "option value must not start with '-'",
            ));
        }
        match key.as_str() {
            "model" => {
                if value.len() > MAX_MODEL_NAME_BYTES {
                    return Err(AdapterError::invalid_option(
                        "option.model",
                        format!("model value exceeds maximum of {MAX_MODEL_NAME_BYTES} bytes"),
                    ));
                }
            }
            "effort" => {
                if !ANTIGRAVITY_EFFORT_CHOICES.contains(&value.as_str()) {
                    return Err(AdapterError::invalid_option(
                        "option.effort",
                        format!(
                            "value '{value}' is not allowed for effort (expected one of: {})",
                            ANTIGRAVITY_EFFORT_CHOICES.join(", ")
                        ),
                    ));
                }
            }
            "mode" => {
                if !ANTIGRAVITY_MODE_CHOICES.contains(&value.as_str()) {
                    return Err(AdapterError::invalid_option(
                        "option.mode",
                        format!(
                            "value '{value}' is not allowed for mode (expected one of: {})",
                            ANTIGRAVITY_MODE_CHOICES.join(", ")
                        ),
                    ));
                }
            }
            "sandbox" => {
                if !ANTIGRAVITY_SANDBOX_CHOICES.contains(&value.as_str()) {
                    return Err(AdapterError::invalid_option(
                        "option.sandbox",
                        "value is not allowed for sandbox (expected 'on' or 'off')",
                    ));
                }
            }
            APPROVALS_OPTION => {
                if !ANTIGRAVITY_APPROVALS_CHOICES.contains(&value.as_str()) {
                    return Err(AdapterError::invalid_option(
                        "option.approvals",
                        "value is not allowed for approvals (expected 'ask', 'deny', or 'cli-rules')",
                    ));
                }
            }
            _ => {
                return Err(AdapterError::invalid_option(
                    format!("option.{key}"),
                    format!("unknown option '{key}' for antigravity driver"),
                ));
            }
        }
    }

    let mut args = vec![
        "--input-format".to_owned(),
        "stream-json".to_owned(),
        "--output-format".to_owned(),
        "stream-json".to_owned(),
    ];

    if let Some(model) = selected.get("model") {
        args.push("--model".to_owned());
        args.push(model.clone());
    }
    if let Some(effort) = selected.get("effort") {
        args.push("--effort".to_owned());
        args.push(effort.clone());
    }
    // By default `mode` is NOT passed.
    if let Some(mode) = selected.get("mode") {
        args.push("--mode".to_owned());
        args.push(mode.clone());
    }
    // By default `sandbox` IS enabled (`--sandbox`) unless explicitly set to `off`.
    let sandbox_enabled = selected.get("sandbox").map(String::as_str) != Some("off");
    if sandbox_enabled {
        args.push("--sandbox".to_owned());
    }

    let live = antigravity_is_live(selected);
    if live {
        if let Some(effort) = selected.get("effort")
            && matches!(effort.as_str(), "none" | "max")
        {
            return Err(AdapterError::invalid_option(
                "option.effort",
                format!("effort '{effort}' is available only when approvals is 'cli-rules'"),
            ));
        }
        // Model, effort, and mode are set over the connection.
        args = vec!["acp".to_owned(), "--process-per-session".to_owned()];
        if sandbox_enabled {
            args.push("--sandbox".to_owned());
        }
    }

    let mut resume_applied = false;
    let mut resume_id = None;
    if let Some((ctx, scope)) = resume {
        if !ctx.authorized
            || ctx.adapter_id != manifest.id
            || ctx.project_id != scope.project_id
            || ctx.profile_id != scope.profile_id
            || ctx.session_id != scope.session_id
        {
            return Err(AdapterError::unsupported_capability(
                Some("resume"),
                "resume context is unauthorized or does not match session scope",
            ));
        }
        if ctx.native_session_id.is_empty()
            || has_control_chars(&ctx.native_session_id)
            || ctx.native_session_id.starts_with('-')
        {
            return Err(AdapterError::invalid_option(
                "resume.native_session_id",
                "conversation_id must be non-empty, without control characters or leading '-'",
            ));
        }
        if live {
            resume_id = Some(ctx.native_session_id.clone());
        } else {
            args.push("--conversation".to_owned());
            args.push(ctx.native_session_id.clone());
        }
        resume_applied = true;
    }

    Ok(LaunchPlan {
        version: manifest.version,
        id: manifest.id.clone(),
        label: manifest.label.clone(),
        driver: DriverKind::Antigravity,
        program: manifest.program.clone(),
        args,
        input: Some(InputMode::StdinJsonl),
        output_format: Some(if live { "acp" } else { "stream-json" }.to_owned()),
        selected_options: selected.clone(),
        resume_applied,
        resume_id,
        auto_send: true,
        capabilities,
        limits: antigravity_driver_limits(),
        notes: vec![
            "Built-in Antigravity plan built without launching agy or passing prompt text in argv."
                .to_owned(),
            match selected.get(APPROVALS_OPTION).map(String::as_str) {
                Some("cli-rules") => "Antigravity decides by itself what is allowed. It can write files anywhere without asking.",
                Some("deny") => "BatonLoom denies every action that Antigravity asks permission for.",
                _ => "Antigravity asks before actions that need permission. BatonLoom shows each request; no answer in 10 minutes means deny.",
            }
            .to_owned(),
            "Sandbox is enabled by default; --dangerously-skip-permissions is forbidden."
                .to_owned(),
        ],
        executed: false,
    })
}

/// Returns whether an environment variable name is allowed for the `antigravity` child process.
/// Never passes BatonLoom secrets/invites or unrelated credentials.
pub fn is_allowed_antigravity_env_key(key: &str) -> bool {
    if key.to_ascii_uppercase().starts_with("BATONLOOM_") {
        return false;
    }
    #[cfg(windows)]
    {
        ANTIGRAVITY_ENV_ALLOWLIST_WINDOWS
            .iter()
            .any(|allowed| allowed.eq_ignore_ascii_case(key))
    }
    #[cfg(unix)]
    {
        if ANTIGRAVITY_ENV_ALLOWLIST_UNIX.contains(&key) {
            return true;
        }
        key.starts_with("XDG_")
            && key.len() > 4
            && key
                .bytes()
                .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'_')
    }
    #[cfg(not(any(windows, unix)))]
    {
        let _ = key;
        false
    }
}

pub(super) fn apply_env(cmd: &mut Command, allowed: fn(&str) -> bool) {
    cmd.env_clear();
    // Iterate OS env without ever logging values; retain only the explicit allowlist.
    for (k_os, v_os) in std::env::vars_os() {
        let Some(k) = k_os.to_str() else {
            continue;
        };
        if allowed(k) {
            cmd.env(k_os, v_os);
        }
    }
}

#[derive(Debug)]
pub(super) struct StreamJsonState {
    pub(super) saw_result: bool,
    pub(super) result_status: Option<String>,
    pub(super) final_text: Option<String>,
    pub(super) result_error: Option<Value>,
    pub(super) init_conversation_id: Option<String>,
    pub(super) result_conversation_id: Option<String>,
    pub(super) confirmed_model: Option<String>,
    pub(super) usage: Option<Value>,
    pub(super) in_temporary_error: bool,
    pub(super) ignored_unknown_events: usize,
    pub(super) ignored_unknown_fields: usize,
}

impl StreamJsonState {
    pub(super) fn new() -> Self {
        Self {
            saw_result: false,
            result_status: None,
            final_text: None,
            result_error: None,
            init_conversation_id: None,
            result_conversation_id: None,
            confirmed_model: None,
            usage: None,
            in_temporary_error: false,
            ignored_unknown_events: 0,
            ignored_unknown_fields: 0,
        }
    }

    fn snapshot_meta(&self) -> AntigravityTurnMeta {
        AntigravityTurnMeta {
            conversation_id: self
                .result_conversation_id
                .clone()
                .or_else(|| self.init_conversation_id.clone()),
            confirmed_model: self.confirmed_model.clone(),
            usage: self.usage.clone(),
        }
    }
}

pub(super) fn publish_meta(
    state: &StreamJsonState,
    shared_meta: Option<&Arc<Mutex<AntigravityTurnMeta>>>,
    notice_tx: Option<&SyncSender<AntigravityNotice>>,
) {
    let snap = state.snapshot_meta();
    if let Some(m) = shared_meta {
        *m.lock().expect("agy shared meta") = snap.clone();
    }
    if let Some(tx) = notice_tx {
        let _ = tx.try_send(AntigravityNotice::MetaUpdated(snap));
    }
}

fn count_unknown_keys(obj: &serde_json::Map<String, Value>, known: &[&str]) -> usize {
    obj.keys().filter(|k| !known.contains(&k.as_str())).count()
}

pub(super) fn validate_conversation_id(raw: &str, field: &str) -> Result<String, AdapterError> {
    if raw.is_empty() || has_control_chars(raw) || raw.starts_with('-') {
        return Err(AdapterError::protocol_error(
            Some(field),
            "conversation_id must be non-empty, without control characters or leading '-'",
        ));
    }
    Ok(raw.to_owned())
}

fn parse_antigravity_stream_line(
    line_bytes: &[u8],
    ctx: &TurnContext,
    state: &mut StreamJsonState,
    delta_tx: Option<&SyncSender<TurnEvent>>,
    shared_meta: Option<&Arc<Mutex<AntigravityTurnMeta>>>,
    notice_tx: Option<&SyncSender<AntigravityNotice>>,
) -> Result<(), AdapterError> {
    if line_bytes.iter().all(|b| b.is_ascii_whitespace()) {
        return Ok(());
    }
    let line_str = std::str::from_utf8(line_bytes).map_err(|_| {
        AdapterError::protocol_error(Some("output"), "stream-json line is not valid UTF-8")
    })?;
    let val = parse_strict_json(line_str).map_err(|_| {
        AdapterError::protocol_error(
            Some("output"),
            "malformed JSON object in stream-json output",
        )
    })?;
    let Some(obj) = val.as_object() else {
        return Err(AdapterError::protocol_error(
            Some("output"),
            "stream-json line must be a JSON object",
        ));
    };
    let Some(event_name) = obj.get("event").and_then(Value::as_str) else {
        return Err(AdapterError::protocol_error(
            Some("/event"),
            "missing or non-string 'event' field in stream-json line",
        ));
    };

    match event_name {
        "init" => {
            const KNOWN_TOP: &[&str] = &["event", "conversation_id", "init"];
            state.ignored_unknown_fields += count_unknown_keys(obj, KNOWN_TOP);
            let mut meta_changed = false;
            if let Some(cid_val) = obj.get("conversation_id")
                && !cid_val.is_null()
            {
                let Some(cid) = cid_val.as_str() else {
                    return Err(AdapterError::protocol_error(
                        Some("/conversation_id"),
                        "init conversation_id must be a string",
                    ));
                };
                if !cid.is_empty() {
                    state.init_conversation_id =
                        Some(validate_conversation_id(cid, "/conversation_id")?);
                    meta_changed = true;
                }
            }
            match obj.get("init") {
                None | Some(Value::Null) => {}
                Some(Value::Object(init_obj)) => {
                    const KNOWN_INIT: &[&str] = &["model", "cwd", "tools", "permission_mode"];
                    state.ignored_unknown_fields += count_unknown_keys(init_obj, KNOWN_INIT);
                    if let Some(m) = init_obj.get("model").and_then(Value::as_str)
                        && !m.is_empty()
                        && !has_control_chars(m)
                    {
                        state.confirmed_model = Some(sanitize_for_diagnostics(m));
                        meta_changed = true;
                    }
                }
                Some(_) => {
                    return Err(AdapterError::protocol_error(
                        Some("/init"),
                        "init payload must be a JSON object",
                    ));
                }
            }
            if meta_changed {
                publish_meta(state, shared_meta, notice_tx);
            }
        }
        "step_update" => {
            if state.saw_result {
                return Err(AdapterError::protocol_error(
                    Some("output"),
                    "received step_update event after result",
                ));
            }
            const KNOWN_TOP: &[&str] = &["event", "step_update"];
            state.ignored_unknown_fields += count_unknown_keys(obj, KNOWN_TOP);
            match obj.get("step_update") {
                None | Some(Value::Null) => {}
                Some(Value::Object(su)) => {
                    const KNOWN_INNER: &[&str] = &[
                        "conversation_id",
                        "step_index",
                        "state",
                        "step_type",
                        "text_delta",
                        "duration_seconds",
                        "usage",
                    ];
                    state.ignored_unknown_fields += count_unknown_keys(su, KNOWN_INNER);

                    if state.init_conversation_id.is_none()
                        && let Some(cid_val) = su.get("conversation_id")
                        && !cid_val.is_null()
                    {
                        let Some(cid) = cid_val.as_str() else {
                            return Err(AdapterError::protocol_error(
                                Some("/step_update/conversation_id"),
                                "step_update.conversation_id must be a string",
                            ));
                        };
                        if !cid.is_empty() {
                            state.init_conversation_id = Some(validate_conversation_id(
                                cid,
                                "/step_update/conversation_id",
                            )?);
                            publish_meta(state, shared_meta, notice_tx);
                        }
                    }

                    let step_type = su.get("step_type").and_then(Value::as_str);
                    if step_type == Some("error_message") {
                        state.in_temporary_error = true;
                        if let Some(tx) = notice_tx {
                            let _ = tx.try_send(AntigravityNotice::TemporaryError {
                                message: ANTIGRAVITY_TEMPORARY_ERROR_MESSAGE.to_owned(),
                            });
                        }
                    } else if state.in_temporary_error {
                        state.in_temporary_error = false;
                        if let Some(tx) = notice_tx {
                            let _ = tx.try_send(AntigravityNotice::TemporaryErrorCleared);
                        }
                    }

                    match su.get("text_delta") {
                        None | Some(Value::Null) => {}
                        Some(Value::String(delta)) => {
                            let clean = sanitize_terminal_text(delta);
                            if !clean.is_empty() {
                                let ev = TurnEvent::Delta {
                                    context: ctx.clone(),
                                    text: clean,
                                };
                                if let Some(tx) = delta_tx {
                                    let _ = tx.try_send(ev);
                                }
                            }
                        }
                        Some(_) => {
                            return Err(AdapterError::protocol_error(
                                Some("/step_update/text_delta"),
                                "step_update.text_delta must be a string",
                            ));
                        }
                    }
                }
                Some(_) => {
                    return Err(AdapterError::protocol_error(
                        Some("/step_update"),
                        "step_update field must be an object",
                    ));
                }
            }
        }
        "result" => {
            if state.saw_result {
                return Err(AdapterError::protocol_error(
                    Some("output"),
                    "received duplicate result event in a single turn",
                ));
            }
            state.saw_result = true;
            if state.in_temporary_error {
                state.in_temporary_error = false;
                if let Some(tx) = notice_tx {
                    let _ = tx.try_send(AntigravityNotice::TemporaryErrorCleared);
                }
            }
            const KNOWN_TOP: &[&str] = &["event", "result"];
            state.ignored_unknown_fields += count_unknown_keys(obj, KNOWN_TOP);

            // Strictly require nested `result` object; flat format is a protocol error.
            let Some(res_obj) = obj.get("result").and_then(Value::as_object) else {
                return Err(AdapterError::protocol_error(
                    Some("/result"),
                    "missing or non-object 'result' payload in result event",
                ));
            };
            const KNOWN_RESULT: &[&str] = &[
                "conversation_id",
                "status",
                "response",
                "error",
                "usage",
                "duration_seconds",
                "num_turns",
                "model",
                "denied_actions",
            ];
            state.ignored_unknown_fields += count_unknown_keys(res_obj, KNOWN_RESULT);

            let Some(status) = res_obj.get("status").and_then(Value::as_str) else {
                return Err(AdapterError::protocol_error(
                    Some("/result/status"),
                    "missing or non-string status field in result object",
                ));
            };
            state.result_status = Some(status.to_owned());

            if let Some(cid_val) = res_obj.get("conversation_id")
                && !cid_val.is_null()
            {
                let Some(cid) = cid_val.as_str() else {
                    return Err(AdapterError::protocol_error(
                        Some("/result/conversation_id"),
                        "result.conversation_id must be a string",
                    ));
                };
                if !cid.is_empty() {
                    state.result_conversation_id =
                        Some(validate_conversation_id(cid, "/result/conversation_id")?);
                }
            }

            if let Some(m) = res_obj.get("model").and_then(Value::as_str)
                && !m.is_empty()
                && !has_control_chars(m)
            {
                state.confirmed_model = Some(sanitize_for_diagnostics(m));
            }

            if let Some(u) = res_obj.get("usage")
                && !u.is_null()
            {
                if let Some(u_obj) = u.as_object() {
                    let encoded = serde_json::to_vec(u_obj).map(|b| b.len()).unwrap_or(0);
                    if encoded <= MAX_USAGE_JSON_BYTES {
                        state.usage = Some(Value::Object(u_obj.clone()));
                    }
                } else {
                    return Err(AdapterError::protocol_error(
                        Some("/result/usage"),
                        "result.usage field must be a JSON object or null",
                    ));
                }
            }

            if let Some(err_val) = res_obj.get("error")
                && !err_val.is_null()
            {
                state.result_error = Some(err_val.clone());
            }

            if status == "SUCCESS" {
                let Some(resp) = res_obj.get("response").and_then(Value::as_str) else {
                    return Err(AdapterError::protocol_error(
                        Some("/result/response"),
                        "missing or non-string response field in SUCCESS result object",
                    ));
                };
                let mut text = sanitize_terminal_text(resp);
                if let Some(notice) = denied_actions_notice(res_obj.get("denied_actions")) {
                    if !text.is_empty() && !text.ends_with('\n') {
                        text.push('\n');
                    }
                    text.push_str(&notice);
                }
                state.final_text = Some(text);
            }

            // Publish metadata immediately regardless of result status so error/canceled/waiting
            // turns preserve conversation_id, confirmed_model, and usage.
            publish_meta(state, shared_meta, notice_tx);
        }
        _ => {
            state.ignored_unknown_events += 1;
        }
    }
    Ok(())
}

/// `agy` reports SUCCESS even when it denied its own tool calls, so the denial is added to the reply.
fn denied_actions_notice(denied: Option<&Value>) -> Option<String> {
    const MAX_LISTED: usize = 8;
    let denied = denied?.as_array().filter(|d| !d.is_empty())?;
    let mut names: Vec<String> = Vec::new();
    for item in denied {
        let name = item
            .get("action")
            .and_then(Value::as_str)
            .map(|a| sanitize_for_diagnostics(a).chars().take(64).collect())
            .unwrap_or_else(|| "unknown".to_owned());
        if !names.contains(&name) {
            names.push(name);
        }
    }
    let more = names.len().saturating_sub(MAX_LISTED);
    names.truncate(MAX_LISTED);
    let suffix = if more > 0 {
        format!(" and {more} more")
    } else {
        String::new()
    };
    Some(format!(
        "[BatonLoom] Antigravity denied actions that need permission: {}{suffix}. The work may be incomplete.",
        names.join(", ")
    ))
}

pub(super) fn extract_error_detail(error_val: Option<&Value>, stderr_tail: &str) -> String {
    let from_val = match error_val {
        Some(Value::String(s)) if !s.trim().is_empty() => Some(s.clone()),
        Some(Value::Object(map)) => {
            let code = map.get("code").and_then(Value::as_str);
            let msg = map
                .get("message")
                .or_else(|| map.get("detail"))
                .or_else(|| map.get("error"))
                .and_then(Value::as_str);
            match (code, msg) {
                (Some(c), Some(m)) => Some(format!("{c}: {m}")),
                (None, Some(m)) => Some(m.to_owned()),
                (Some(c), None) => Some(c.to_owned()),
                (None, None) => None,
            }
        }
        _ => None,
    };
    let raw = from_val
        .or_else(|| {
            if stderr_tail.trim().is_empty() {
                None
            } else {
                Some(stderr_tail.to_owned())
            }
        })
        .unwrap_or_else(|| "no error details provided".to_owned());
    let clean = sanitize_for_diagnostics(&raw);
    if clean.len() > 400 {
        let mut end = 400;
        while end > 0 && !clean.is_char_boundary(end) {
            end -= 1;
        }
        format!("{}...", &clean[..end])
    } else {
        clean
    }
}

pub(super) fn contains_standalone_code(haystack: &str, code: &str) -> bool {
    let mut start = 0;
    while let Some(rel) = haystack[start..].find(code) {
        let idx = start + rel;
        let end = idx + code.len();
        let prev_ok = haystack[..idx]
            .chars()
            .next_back()
            .is_none_or(|c| !c.is_ascii_digit());
        let next_ok = haystack[end..]
            .chars()
            .next()
            .is_none_or(|c| !c.is_ascii_digit());
        if prev_ok && next_ok {
            return true;
        }
        start = idx + code.len();
    }
    false
}

pub fn classify_antigravity_error(
    status: Option<&str>,
    error_val: Option<&Value>,
    stderr_tail: &str,
    exit_code: i32,
) -> AdapterError {
    let detail = extract_error_detail(error_val, stderr_tail);
    let combined = format!(
        "{} {} {}",
        status.unwrap_or(""),
        detail,
        sanitize_for_diagnostics(stderr_tail)
    )
    .to_ascii_lowercase();

    if status.is_some_and(|s| s.eq_ignore_ascii_case("CANCELED")) {
        return AdapterError::cancelled(format!("Antigravity canceled turn: {detail}"));
    }
    if status.is_some_and(|s| s.eq_ignore_ascii_case("INTERRUPTED")) {
        return AdapterError::cancelled(format!("Antigravity interrupted turn: {detail}"));
    }
    if status.is_some_and(|s| s.eq_ignore_ascii_case("WAITING")) {
        return AdapterError::process_failed(format!(
            "Antigravity turn is waiting for permission or user input, which cannot be answered in headless stream-json mode: {detail}"
        ));
    }
    if combined.contains("no capacity")
        || combined.contains("capacity")
        || combined.contains("unavailable")
        || contains_standalone_code(&combined, "503")
    {
        return AdapterError::process_failed(format!(
            "Antigravity model temporarily unavailable (no capacity / 503): {detail}"
        ));
    }
    if combined.contains("not logged in")
        || combined.contains("unauthenticated")
        || combined.contains("unauthorized")
        || combined.contains("sign in")
        || combined.contains("login required")
        || combined.contains("auth_required")
        || combined.contains("credentials")
        || contains_standalone_code(&combined, "401")
    {
        return AdapterError::process_failed(format!(
            "Antigravity is not logged in (authentication required): {detail}"
        ));
    }
    if combined.contains("rate limit")
        || combined.contains("rate_limit")
        || combined.contains("quota")
        || combined.contains("resource_exhausted")
        || combined.contains("too many requests")
        || combined.contains("limit exceeded")
        || contains_standalone_code(&combined, "429")
    {
        return AdapterError::process_failed(format!(
            "Antigravity rate limit or quota reached: {detail}"
        ));
    }
    if combined.contains("permission denied")
        || combined.contains("permission_denied")
        || combined.contains("forbidden")
        || combined.contains("approval denied")
        || combined.contains("not allowed")
        || contains_standalone_code(&combined, "403")
    {
        return AdapterError::process_failed(format!("Antigravity permission denied: {detail}"));
    }

    let status_label = status.unwrap_or("ERROR");
    AdapterError::process_failed(format!(
        "Antigravity failed (status={status_label}, exit={exit_code}): {detail}"
    ))
}

/// Formats a persisted `usage` JSON object concisely for TUI display without computing any cost.
/// Returns `"unknown"` when usage is absent or not an object.
pub fn format_usage_summary(usage: Option<&Value>) -> String {
    let Some(obj) = usage.and_then(Value::as_object) else {
        return "unknown".to_owned();
    };
    if obj.is_empty() {
        return "unknown".to_owned();
    }
    let mut parts = Vec::new();
    for (k, v) in obj {
        let val_s = match v {
            Value::Number(n) => n.to_string(),
            Value::String(s) => sanitize_for_diagnostics(s),
            Value::Bool(b) => b.to_string(),
            _ => continue,
        };
        parts.push(format!("{k}={val_s}"));
        if parts.len() >= 6 {
            break;
        }
    }
    if parts.is_empty() {
        "unknown".to_owned()
    } else {
        parts.join(" ")
    }
}

/// Built-in Antigravity (`agy`) headless stream-json process driver.
/// One process invocation per turn; inherits only the explicit OS profile allowlist;
/// enforces bounded I/O, turn timeout, and full process-tree termination on cancel/stop.
pub struct AntigravityDriver;

impl AntigravityDriver {
    pub fn execute_streaming(
        req: ProcessRunRequest,
        delta_tx: Option<SyncSender<TurnEvent>>,
        spawns: Option<&AtomicUsize>,
    ) -> Result<TurnOutput, AdapterError> {
        Self::execute_streaming_with_observer(req, delta_tx, None, None, spawns, None)
    }

    pub fn execute_streaming_with_observer(
        req: ProcessRunRequest,
        delta_tx: Option<SyncSender<TurnEvent>>,
        shared_meta: Option<Arc<Mutex<AntigravityTurnMeta>>>,
        notice_tx: Option<SyncSender<AntigravityNotice>>,
        spawns: Option<&AtomicUsize>,
        live: Option<&LiveTurn>,
    ) -> Result<TurnOutput, AdapterError> {
        if req.plan.args.iter().any(|a| is_forbidden_dangerous_flag(a)) {
            return Err(AdapterError::unsupported_capability(
                Some("args"),
                "--dangerously-skip-permissions is forbidden and not supported by BatonLoom",
            ));
        }
        if antigravity_is_live(&req.plan.selected_options) {
            let observer = Observer {
                delta_tx,
                meta: shared_meta,
                notice: notice_tx,
            };
            return run_antigravity(&ANTIGRAVITY_CLI, req, require_live(live)?, observer, spawns);
        }
        // Official agy stream-json stdin: one JSON line followed by EOF.
        let mut stdin_line = serde_json::to_string(&json!({
            "event": "user",
            "message": {
                "content": req.prompt_text,
            }
        }))
        .map_err(|_| AdapterError::io_error("failed to encode stream-json user message"))?;
        stdin_line.push('\n');
        let stdin_payload = stdin_line.into_bytes();

        run_stream_cli(
            &ANTIGRAVITY_CLI,
            req,
            stdin_payload,
            delta_tx,
            shared_meta,
            notice_tx,
            spawns,
        )
    }
}

/// What differs between headless CLIs that stream JSON lines and end with one result.
pub(super) struct StreamCli {
    pub driver: DriverKind,
    pub name: &'static str,
    pub env_allowed: fn(&str) -> bool,
    pub parse_line: LineParser,
    pub classify: fn(Option<&str>, Option<&Value>, &str, i32) -> AdapterError,
}

type LineParser = fn(
    &[u8],
    &TurnContext,
    &mut StreamJsonState,
    Option<&SyncSender<TurnEvent>>,
    Option<&Arc<Mutex<AntigravityTurnMeta>>>,
    Option<&SyncSender<AntigravityNotice>>,
) -> Result<(), AdapterError>;

const ANTIGRAVITY_CLI: StreamCli = StreamCli {
    driver: DriverKind::Antigravity,
    name: "agy",
    env_allowed: is_allowed_antigravity_env_key,
    parse_line: parse_antigravity_stream_line,
    classify: classify_antigravity_error,
};

/// Runs one CLI process for one turn: bounded streams, cancel, timeout, and tree cleanup.
pub(super) fn run_stream_cli(
    cli: &'static StreamCli,
    req: ProcessRunRequest,
    stdin_payload: Vec<u8>,
    delta_tx: Option<SyncSender<TurnEvent>>,
    shared_meta: Option<Arc<Mutex<AntigravityTurnMeta>>>,
    notice_tx: Option<SyncSender<AntigravityNotice>>,
    spawns: Option<&AtomicUsize>,
) -> Result<TurnOutput, AdapterError> {
    let name = cli.name;
    if req.cancel.load(Ordering::SeqCst) {
        return Err(AdapterError::cancelled(
            "turn cancelled before process launch",
        ));
    }

    if req.manifest.driver != cli.driver || req.plan.driver != cli.driver {
        return Err(AdapterError::unsupported_capability(
            Some("driver"),
            format!("this runner only supports driver '{}'", cli.driver.as_str()),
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

    let mut cmd = crate::background_command(&req.executable_path);
    cmd.args(&req.plan.args)
        .current_dir(&req.working_dir)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    apply_env(&mut cmd, cli.env_allowed);

    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        cmd.process_group(0);
    }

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
            AdapterError::program_not_found(format!("failed to spawn {name} executable: not found"))
        } else {
            AdapterError::io_error(format!("failed to spawn {name} executable: {}", e.kind()))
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

    // 1. Stdin writer: write single JSON line and close stdin (EOF).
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
                    "failed to write {name} stdin: {}",
                    e.kind()
                ))
                .with_uncertain_outcome());
            }
            if let Err(e) = stdin.flush() {
                return Err(AdapterError::io_error(format!(
                    "failed to flush {name} stdin: {}",
                    e.kind()
                ))
                .with_uncertain_outcome());
            }
            drop(stdin);
            Ok(())
        })();
        let _ = stdin_tx.try_send(res);
    });

    // 2. Stderr reader: bounded rolling diagnostic tail.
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
                            "failed to read {name} stderr: {}",
                            e.kind()
                        )));
                    }
                }
            }
            Ok(tail)
        })();
        let _ = stderr_tx.try_send(res);
    });

    // 3. Stdout stream-json reader: byte-buffered for arbitrary UTF-8 chunk splits.
    let limits = req.limits;
    let ctx_for_stdout = req.context.clone();
    let abort_limit_out = Arc::clone(&abort_limit);
    let abort_proto_flag_out = Arc::clone(&abort_protocol_flag);
    let abort_proto_out = Arc::clone(&abort_protocol);
    let bytes_counter_out = Arc::clone(&stdout_bytes_read);
    let meta_out = shared_meta.clone();
    let notice_out = notice_tx.clone();
    let (stdout_tx, stdout_rx) = mpsc::sync_channel::<Result<StreamJsonState, AdapterError>>(1);
    let _stdout_handle = thread::spawn(move || {
        let res = (|| -> Result<StreamJsonState, AdapterError> {
            let Some(mut stdout) = child_stdout else {
                return Err(AdapterError::io_error("child stdout pipe is unavailable"));
            };
            let mut state = StreamJsonState::new();
            let mut line_buf = Vec::new();
            let mut buf = [0u8; 4096];
            loop {
                match stdout.read(&mut buf) {
                    Ok(0) => break,
                    Ok(n) => {
                        let total = bytes_counter_out.fetch_add(n, Ordering::SeqCst) + n;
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
                                if let Err(err) = (cli.parse_line)(
                                    line_slice,
                                    &ctx_for_stdout,
                                    &mut state,
                                    delta_tx.as_ref(),
                                    meta_out.as_ref(),
                                    notice_out.as_ref(),
                                ) {
                                    *abort_proto_out.lock().expect("proto lock") = Some(err);
                                    abort_proto_flag_out.store(true, Ordering::Release);
                                    return Ok(state);
                                }
                                line_buf.clear();
                            } else {
                                line_buf.push(byte);
                                if line_buf.len() > limits.max_line_bytes {
                                    abort_limit_out.store(true, Ordering::SeqCst);
                                    return Ok(state);
                                }
                            }
                        }
                    }
                    Err(e) if e.kind() == ErrorKind::Interrupted => continue,
                    Err(e) => {
                        return Err(AdapterError::io_error(format!(
                            "failed to read {name} stdout: {}",
                            e.kind()
                        )));
                    }
                }
            }
            if !line_buf.is_empty() && !abort_limit_out.load(Ordering::SeqCst) {
                let line_slice = if line_buf.last() == Some(&b'\r') {
                    &line_buf[..line_buf.len() - 1]
                } else {
                    &line_buf[..]
                };
                if let Err(err) = (cli.parse_line)(
                    line_slice,
                    &ctx_for_stdout,
                    &mut state,
                    delta_tx.as_ref(),
                    meta_out.as_ref(),
                    notice_out.as_ref(),
                ) {
                    *abort_proto_out.lock().expect("proto lock") = Some(err);
                    abort_proto_flag_out.store(true, Ordering::Release);
                }
            }
            Ok(state)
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
                AdapterError::output_limit(format!("{name} output exceeded configured limit"))
                    .with_process_tree_confirmed(tree_ok);
            if may_have_sent.load(Ordering::SeqCst) {
                err = err.with_uncertain_outcome();
            }
            return Err(err);
        }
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
                        format!("fatal protocol error in {name} stream-json output"),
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
            let mut err = AdapterError::cancelled("turn cancelled by operator")
                .with_process_tree_confirmed(tree_ok);
            if may_have_sent.load(Ordering::SeqCst) {
                err = err.with_uncertain_outcome();
            }
            return Err(err);
        }
        if Instant::now() >= deadline {
            let tree_ok = guard.kill_and_wait();
            drain_io_after_kill(&stdout_rx, &stderr_rx, &stdin_rx);
            let mut err = AdapterError::timeout(format!("{name} turn exceeded configured timeout"))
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
                    "failed while waiting for {name} process: {}",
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

    let drain_deadline = deadline.min(Instant::now() + Duration::from_millis(2_000));
    let stdout_res = recv_io_with_deadline(&stdout_rx, drain_deadline, Some(&req.cancel));
    let stderr_res = recv_io_with_deadline(&stderr_rx, drain_deadline, Some(&req.cancel));
    let stdin_res = recv_io_with_deadline(&stdin_rx, drain_deadline, Some(&req.cancel));

    if abort_limit.load(Ordering::SeqCst) {
        return Err(
            AdapterError::output_limit(format!("{name} output exceeded configured limit"))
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
            AdapterError::cancelled(format!("turn cancelled while draining {name} stdout"))
        } else {
            AdapterError::timeout(format!(
                "{name} stdout pipe remained open after process exit"
            ))
        }
        .with_process_tree_confirmed(false);
        if may_have_sent.load(Ordering::SeqCst) {
            err = err.with_uncertain_outcome();
        }
        return Err(err);
    };
    let state = stdout_inner.map_err(|e| {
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

    if !state.saw_result {
        if !exit_status.success() {
            return Err((cli.classify)(None, None, &stderr_tail, exit_code)
                .with_process_tree_confirmed(guard.confirmed)
                .with_uncertain_outcome());
        }
        return Err(AdapterError::protocol_error(
            Some("output"),
            "stdout reached EOF without a result event",
        )
        .with_process_tree_confirmed(guard.confirmed)
        .with_uncertain_outcome());
    }

    if state.result_status.as_deref() != Some("SUCCESS") {
        let err = (cli.classify)(
            state.result_status.as_deref(),
            state.result_error.as_ref(),
            &stderr_tail,
            exit_code,
        )
        .with_process_tree_confirmed(guard.confirmed);
        return Err(err);
    }

    if !exit_status.success() {
        return Err(AdapterError::process_failed(format!(
            "{name} exited with non-zero status {exit_code} after SUCCESS result"
        ))
        .with_process_tree_confirmed(guard.confirmed)
        .with_uncertain_outcome());
    }

    let final_text = state.final_text.ok_or_else(|| {
        AdapterError::protocol_error(
            Some("/result/response"),
            "SUCCESS result did not include response text",
        )
        .with_process_tree_confirmed(guard.confirmed)
        .with_uncertain_outcome()
    })?;
    let native_session_id = state.result_conversation_id.or(state.init_conversation_id);

    Ok(TurnOutput {
        context: req.context,
        final_text,
        // Deltas are streamed live via delta_tx without retaining the full stream in RAM.
        deltas: Vec::new(),
        native_session_id,
        confirmed_model: state.confirmed_model,
        usage: state.usage,
        ignored_unknown_events: state.ignored_unknown_events,
        ignored_unknown_fields: state.ignored_unknown_fields,
        stderr_tail,
        exit_code,
        process_tree_confirmed: guard.confirmed,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::adapters::AdapterErrorCode;

    fn sample_ctx() -> TurnContext {
        TurnContext {
            instance_id: "inst-1".to_owned(),
            session_id: "sess-1".to_owned(),
            request_id: "req-1".to_owned(),
            turn_id: "turn-1".to_owned(),
        }
    }

    #[test]
    fn denied_actions_are_visible_in_a_success_reply() {
        let ctx = sample_ctx();
        for (response, expected_start) in [
            ("", "[BatonLoom]"),
            ("Partly done", "Partly done\n[BatonLoom]"),
        ] {
            let mut st = StreamJsonState::new();
            let line = json!({"event":"result","result":{"status":"SUCCESS","response":response,
                "denied_actions":[{"action":"mcp","display_name":"McpTool"},{"action":"mcp"}]}});
            parse_antigravity_stream_line(
                line.to_string().as_bytes(),
                &ctx,
                &mut st,
                None,
                None,
                None,
            )
            .unwrap();
            let text = st.final_text.unwrap();
            assert!(text.starts_with(expected_start), "{text}");
            assert!(text.contains("need permission: mcp. "), "{text}");
            assert_eq!(st.ignored_unknown_fields, 0);
        }
        assert_eq!(denied_actions_notice(Some(&json!([]))), None);
    }

    #[test]
    fn p201d_a_unit_plan_defaults_sandbox_on_omits_mode_and_rejects_dangerous_flag() {
        let manifest = builtin_antigravity_manifest();
        let empty = BTreeMap::from([("approvals".to_owned(), "cli-rules".to_owned())]);
        let plan = plan_antigravity_launch(&manifest, &empty, None, &[]).unwrap();
        assert_eq!(
            plan.args,
            vec![
                "--input-format",
                "stream-json",
                "--output-format",
                "stream-json",
                "--sandbox",
            ]
        );
        assert!(!plan.args.iter().any(|a| a == "-p" || a == "--mode"));

        let mut opts = empty.clone();
        opts.insert("model".to_owned(), "Gemini 3.1 Pro (High)".to_owned());
        opts.insert("effort".to_owned(), "xhigh".to_owned());
        opts.insert("mode".to_owned(), "plan".to_owned());
        opts.insert("sandbox".to_owned(), "off".to_owned());
        let plan2 = plan_antigravity_launch(&manifest, &opts, None, &[]).unwrap();
        assert_eq!(
            plan2.args,
            vec![
                "--input-format",
                "stream-json",
                "--output-format",
                "stream-json",
                "--model",
                "Gemini 3.1 Pro (High)",
                "--effort",
                "xhigh",
                "--mode",
                "plan",
            ]
        );

        let mut bad = BTreeMap::new();
        bad.insert("dangerously-skip-permissions".to_owned(), "true".to_owned());
        let err = plan_antigravity_launch(&manifest, &bad, None, &[]).unwrap_err();
        assert_eq!(err.code, AdapterErrorCode::UnsupportedCapability);
    }

    #[test]
    fn p201d_a_unit_stream_parser_counts_unknown_events_and_fields_and_rejects_duplicate_result() {
        let mut st = StreamJsonState::new();
        let ctx = sample_ctx();
        parse_antigravity_stream_line(
            br#"{"event":"init","conversation_id":"conv-42","init":{"model":"gemini-helium-low","cwd":"/home/user/project","tools":["run_command"],"permission_mode":"request-review","extra_init_key":1}}"#,
            &ctx,
            &mut st,
            None,
            None,
            None,
        )
        .unwrap();
        parse_antigravity_stream_line(
            br#"{"event":"telemetry_ping","foo":"bar"}"#,
            &ctx,
            &mut st,
            None,
            None,
            None,
        )
        .unwrap();
        parse_antigravity_stream_line(
            br#"{"event":"step_update","step_update":{"conversation_id":"conv-42","step_index":1,"state":"ACTIVE","step_type":"agent_response","text_delta":"Hel","extra_su":true}}"#,
            &ctx,
            &mut st,
            None,
            None,
            None,
        )
        .unwrap();
        parse_antigravity_stream_line(
            br#"{"event":"result","result":{"conversation_id":"conv-42","status":"SUCCESS","response":"Hello","duration_seconds":1.2,"num_turns":1,"usage":{"input_tokens":10,"output_tokens":5},"extra_res":99}}"#,
            &ctx,
            &mut st,
            None,
            None,
            None,
        )
        .unwrap();
        assert_eq!(st.ignored_unknown_events, 1);
        assert_eq!(st.ignored_unknown_fields, 3);
        assert_eq!(st.final_text.as_deref(), Some("Hello"));
        assert_eq!(st.result_conversation_id.as_deref(), Some("conv-42"));
        assert_eq!(st.confirmed_model.as_deref(), Some("gemini-helium-low"));
        assert!(st.usage.is_some());

        let dup = parse_antigravity_stream_line(
            br#"{"event":"result","result":{"conversation_id":"conv-42","status":"SUCCESS","response":"Second"}}"#,
            &ctx,
            &mut st,
            None,
            None,
            None,
        )
        .unwrap_err();
        assert_eq!(dup.code, AdapterErrorCode::ProtocolError);

        // Flat result format without nested `result` object must be rejected as protocol error.
        let mut flat_st = StreamJsonState::new();
        let flat_err = parse_antigravity_stream_line(
            br#"{"event":"result","conversation_id":"conv-42","status":"SUCCESS","response":"Flat"}"#,
            &ctx,
            &mut flat_st,
            None,
            None,
            None,
        )
        .unwrap_err();
        assert_eq!(flat_err.code, AdapterErrorCode::ProtocolError);
        assert_eq!(flat_err.field.as_deref(), Some("/result"));
    }

    #[test]
    fn p201d_a_unit_env_allowlist_blocks_daemon_secrets_and_invites() {
        assert!(!is_allowed_antigravity_env_key("BATONLOOM_OPERATOR_SECRET"));
        assert!(!is_allowed_antigravity_env_key("BATONLOOM_INVITE_TOKEN"));
        assert!(!is_allowed_antigravity_env_key("OPENAI_API_KEY"));
        assert!(!is_allowed_antigravity_env_key("RANDOM_SECRET"));
        assert!(is_allowed_antigravity_env_key("PATH"));
        #[cfg(windows)]
        {
            assert!(is_allowed_antigravity_env_key("USERPROFILE"));
            assert!(is_allowed_antigravity_env_key("LOCALAPPDATA"));
            assert!(is_allowed_antigravity_env_key("APPDATA"));
            assert!(is_allowed_antigravity_env_key("HOMEDRIVE"));
            assert!(is_allowed_antigravity_env_key("HOMEPATH"));
        }
        #[cfg(unix)]
        {
            assert!(is_allowed_antigravity_env_key("HOME"));
            assert!(is_allowed_antigravity_env_key("USER"));
            assert!(is_allowed_antigravity_env_key("XDG_CONFIG_HOME"));
            assert!(is_allowed_antigravity_env_key("XDG_DATA_HOME"));
        }
    }

    #[test]
    fn p201d_a_unit_error_classification_and_usage_formatting() {
        let auth = classify_antigravity_error(
            Some("ERROR"),
            Some(&json!("not logged in; run agy login")),
            "",
            1,
        );
        assert!(auth.message.contains("not logged in"));
        let limit = classify_antigravity_error(
            Some("ERROR"),
            Some(&json!({"code": "429", "message": "rate limit exceeded"})),
            "",
            1,
        );
        assert!(limit.message.contains("rate limit"));
        let perm = classify_antigravity_error(
            Some("ERROR"),
            Some(&json!("permission denied for workspace write")),
            "",
            1,
        );
        assert!(perm.message.contains("permission denied"));

        let cap = classify_antigravity_error(
            Some("ERROR"),
            Some(&json!("No capacity available for model (503 UNAVAILABLE)")),
            "",
            1,
        );
        assert!(cap.message.contains("temporarily unavailable"));
        assert!(!cap.message.contains("limit reached"));

        let waiting =
            classify_antigravity_error(Some("WAITING"), Some(&json!("needs approval")), "", 1);
        assert!(waiting.message.contains("waiting for permission"));

        let canceled =
            classify_antigravity_error(Some("CANCELED"), Some(&json!("user abort")), "", 1);
        assert_eq!(canceled.code, AdapterErrorCode::Cancelled);

        let interrupted =
            classify_antigravity_error(Some("INTERRUPTED"), Some(&json!("sigint")), "", 1);
        assert_eq!(interrupted.code, AdapterErrorCode::Cancelled);

        // Standalone code matching: digits embedded inside larger numbers must NOT match.
        let non_match = classify_antigravity_error(
            Some("ERROR"),
            Some(&json!(
                "request id 14290 failed in 5031ms (code 2401, ref 40399)"
            )),
            "",
            1,
        );
        assert!(non_match.message.contains("Antigravity failed"));
        assert!(!non_match.message.contains("rate limit"));
        assert!(!non_match.message.contains("temporarily unavailable"));
        assert!(!non_match.message.contains("not logged in"));
        assert!(!non_match.message.contains("permission denied"));

        assert_eq!(format_usage_summary(None), "unknown");
        let summary =
            format_usage_summary(Some(&json!({"input_tokens": 120, "output_tokens": 45})));
        assert!(summary.contains("input_tokens=120"));
        assert!(summary.contains("output_tokens=45"));
        assert!(!summary.contains('$'));
    }

    #[test]
    fn p201d_a_r1_unit_limits_and_standalone_code_matching() {
        let agy_lim = antigravity_driver_limits();
        assert_eq!(agy_lim.max_stdout_bytes, 64 * 1024 * 1024);
        assert_eq!(agy_lim.max_line_bytes, 1_048_576);
        assert_eq!(DriverLimits::default().max_stdout_bytes, 8 * 1024 * 1024);
        assert!(contains_standalone_code("http 503!", "503"));
        assert!(contains_standalone_code("429", "429"));
        assert!(!contains_standalone_code("5030", "503"));
        assert!(!contains_standalone_code("1503", "503"));
        assert!(!contains_standalone_code("v14290", "429"));
    }
}
