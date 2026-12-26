//! Built-in driver for Codex CLI (`codex exec --json`), one process per turn.

use crate::adapters::antigravity::{
    AntigravityNotice, AntigravityTurnMeta, StreamCli, StreamJsonState, antigravity_driver_limits,
    contains_standalone_code, extract_error_detail, is_allowed_antigravity_env_key, publish_meta,
    run_stream_cli, validate_conversation_id,
};
use crate::adapters::error::{AdapterError, sanitize_terminal_text};
use crate::adapters::live::{
    APPROVALS_OPTION, CODEX_APPROVALS_CHOICES, LiveTurn, Observer, codex_is_live, require_live,
    run_codex,
};
use crate::adapters::manifest::{
    AdapterManifest, ArgEntry, DriverKind, InputMode, MANIFEST_VERSION_1, OptionSpec, ResumeSpec,
    TeamToolsMode, has_control_chars, parse_strict_json,
};
use crate::adapters::plan::{LaunchPlan, RequestedCapability, ResumeContext, SessionScope};
use crate::adapters::process::{ProcessRunRequest, TurnContext, TurnEvent, TurnOutput};
use crate::adapters::registry::AdapterCapabilities;
use crate::ipc::crypto::sha256_hex;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::atomic::AtomicUsize;
use std::sync::{Arc, Mutex, mpsc::SyncSender};

pub const CODEX_ADAPTER_ID: &str = "codex";
pub const CODEX_ADAPTER_LABEL: &str = "Codex CLI";
pub const CODEX_EFFORT_CHOICES: &[&str] = &["low", "medium", "high", "xhigh"];
pub const CODEX_SANDBOX_CHOICES: &[&str] = &["read-only", "workspace-write"];
const DEFAULT_SANDBOX: &str = "read-only";
const MAX_MODEL_NAME_BYTES: usize = 128;
const MAX_USAGE_JSON_BYTES: usize = 8 * 1024;
/// Not secrets: where Codex keeps its login, and what it needs to start a shell.
const EXTRA_ENV: &[&str] = &[
    "CODEX_HOME",
    "COMSPEC",
    "LANG",
    "PATHEXT",
    "PROGRAMDATA",
    "PROGRAMFILES",
    "SHELL",
    "SYSTEMDRIVE",
];

const CODEX_CLI: StreamCli = StreamCli {
    driver: DriverKind::Codex,
    name: "codex",
    env_allowed: is_allowed_codex_env_key,
    parse_line: parse_codex_line,
    classify: classify_codex_error,
};

pub fn is_allowed_codex_env_key(key: &str) -> bool {
    is_allowed_antigravity_env_key(key)
        || EXTRA_ENV.iter().any(|allowed| {
            if cfg!(windows) {
                allowed.eq_ignore_ascii_case(key)
            } else {
                *allowed == key
            }
        })
}

pub fn builtin_codex_manifest() -> AdapterManifest {
    let option = |id: &str, label: &str, choices: &[&str]| OptionSpec {
        id: id.to_owned(),
        label: label.to_owned(),
        choices: choices.iter().map(|s| (*s).to_owned()).collect(),
    };
    AdapterManifest {
        version: MANIFEST_VERSION_1,
        id: CODEX_ADAPTER_ID.to_owned(),
        label: CODEX_ADAPTER_LABEL.to_owned(),
        driver: DriverKind::Codex,
        program: "codex".to_owned(),
        args: vec![
            ArgEntry::Literal("exec".to_owned()),
            ArgEntry::Literal("--json".to_owned()),
        ],
        options: vec![
            option("model", "Model", &[]),
            option("effort", "Reasoning", CODEX_EFFORT_CHOICES),
            option("sandbox", "Sandbox", CODEX_SANDBOX_CHOICES),
            option(APPROVALS_OPTION, "Approvals", CODEX_APPROVALS_CHOICES),
        ],
        input: Some(InputMode::StdinText),
        output: None,
        resume: Some(ResumeSpec {
            flag: "resume".to_owned(),
        }),
        team_tools: Some(TeamToolsMode::CodexConfigArgs),
    }
}

/// Bound to trust grants in the same way imported manifest digests are bound.
pub fn builtin_codex_digest() -> String {
    const CANONICAL_SPEC: &str = concat!(
        "batonloom-builtin-driver:codex:v3:protocol=app-server|exec-json:",
        "options=model,effort,sandbox(read-only|workspace-write):",
        "approvals(ask|deny):default_sandbox=read-only:default_approvals=ask:resume=resume"
    );
    sha256_hex(CANONICAL_SPEC.as_bytes())
}

/// Pure launch planner. The prompt goes through stdin, and access beyond the workspace
/// cannot be selected: the operator allows it per action, or it is denied.
pub fn plan_codex_launch(
    manifest: &AdapterManifest,
    selected: &BTreeMap<String, String>,
    resume: Option<(&ResumeContext, &SessionScope)>,
    requested_caps: &[RequestedCapability],
) -> Result<LaunchPlan, AdapterError> {
    if let Some(cap) = requested_caps.iter().find(|c| {
        !matches!(
            c,
            RequestedCapability::AutoSend
                | RequestedCapability::SessionResume
                | RequestedCapability::StreamingDeltas
        )
    }) {
        return Err(AdapterError::unsupported_capability(
            Some("capability"),
            format!("driver 'codex' cannot grant {cap:?}"),
        ));
    }
    for (key, value) in selected {
        let field = format!("option.{key}");
        let allowed: &[&str] = match key.as_str() {
            "model" => &[],
            // Levels differ between models and versions; Codex checks them.
            "effort" => &[],
            "sandbox" => CODEX_SANDBOX_CHOICES,
            APPROVALS_OPTION => CODEX_APPROVALS_CHOICES,
            _ => {
                return Err(AdapterError::invalid_option(
                    field,
                    format!("unknown option '{key}' for codex driver"),
                ));
            }
        };
        if value.is_empty()
            || has_control_chars(value)
            || value.starts_with('-')
            || value.len() > MAX_MODEL_NAME_BYTES
        {
            return Err(AdapterError::invalid_option(
                field,
                "option value must be 1-128 bytes without control characters or leading '-'",
            ));
        }
        if !allowed.is_empty() && !allowed.contains(&value.as_str()) {
            return Err(AdapterError::invalid_option(
                field,
                format!(
                    "value '{value}' is not allowed (expected one of: {})",
                    allowed.join(", ")
                ),
            ));
        }
    }

    let mut args: Vec<String> = ["exec", "--json", "-c", "approval_policy=\"never\"", "-s"]
        .map(str::to_owned)
        .to_vec();
    args.push(
        selected
            .get("sandbox")
            .cloned()
            .unwrap_or_else(|| DEFAULT_SANDBOX.to_owned()),
    );
    for (key, flag) in [("model", "-m"), ("effort", "--effort")] {
        if let Some(v) = selected.get(key) {
            args.push(flag.to_owned());
            args.push(v.clone());
        }
    }
    let asks = codex_is_live(selected);
    if asks {
        args = vec!["app-server".to_owned()];
    }
    let resume_applied = resume.is_some();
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
        let id = validate_conversation_id(&ctx.native_session_id, "resume.native_session_id")?;
        if asks {
            resume_id = Some(id);
        } else {
            args.push("resume".to_owned());
            args.push(id);
        }
    }
    if !asks {
        args.push("-".to_owned());
    }

    Ok(LaunchPlan {
        version: manifest.version,
        id: manifest.id.clone(),
        label: manifest.label.clone(),
        driver: DriverKind::Codex,
        program: manifest.program.clone(),
        args,
        input: Some(InputMode::StdinText),
        output_format: Some(if asks { "codex-app-server" } else { "codex-jsonl" }.to_owned()),
        selected_options: selected.clone(),
        resume_applied,
        resume_id,
        auto_send: true,
        capabilities: AdapterCapabilities::from_manifest(manifest),
        limits: antigravity_driver_limits(),
        notes: vec![
            if asks {
                "Codex asks before actions outside its sandbox. BatonLoom shows each request; no answer in 10 minutes means deny."
            } else {
                "Codex runs with approvals off: actions outside its sandbox fail instead of waiting."
            }
            .to_owned(),
            "The sandbox is read-only unless the profile selects workspace-write.".to_owned(),
        ],
        executed: false,
    })
}

/// Adds the team tools server for this process only. The arguments carry the path of the
/// single-use invite, never the secret, and no Codex settings file is changed.
pub fn add_team_server_args(args: &mut Vec<String>, server: &Value) {
    // JSON strings and string arrays are valid TOML values.
    let overrides = [
        ("command", server["command"].clone()),
        ("args", server["args"].clone()),
        ("required", json!(true)),
        // The operator already granted these tools
        // by linking the session, and the daemon authorizes every call.
        ("default_tools_approval_mode", json!("approve")),
    ];
    let extra = overrides
        .into_iter()
        .flat_map(|(key, v)| ["-c".to_owned(), format!("mcp_servers.batonloom.{key}={v}")]);
    let at = if args.first().is_some_and(|a| a == "exec") {
        2
    } else {
        0
    };
    args.splice(at..at, extra);
}

fn parse_codex_line(
    line: &[u8],
    ctx: &TurnContext,
    state: &mut StreamJsonState,
    delta_tx: Option<&SyncSender<TurnEvent>>,
    shared_meta: Option<&Arc<Mutex<AntigravityTurnMeta>>>,
    notice_tx: Option<&SyncSender<AntigravityNotice>>,
) -> Result<(), AdapterError> {
    if line.iter().all(u8::is_ascii_whitespace) {
        return Ok(());
    }
    let protocol = |msg: &str| AdapterError::protocol_error(Some("output"), msg.to_owned());
    let text = std::str::from_utf8(line).map_err(|_| protocol("codex event is not valid UTF-8"))?;
    let event = parse_strict_json(text).map_err(|_| protocol("malformed codex JSON event"))?;
    let Some(kind) = event.get("type").and_then(Value::as_str) else {
        return Err(protocol("codex event has no string 'type'"));
    };
    if state.saw_result && matches!(kind, "item.completed" | "turn.completed" | "turn.failed") {
        return Err(protocol("codex sent another turn event after the result"));
    }
    match kind {
        "thread.started" => {
            let id = event
                .get("thread_id")
                .and_then(Value::as_str)
                .ok_or_else(|| protocol("thread.started has no thread_id"))?;
            state.init_conversation_id = Some(validate_conversation_id(id, "/thread_id")?);
            publish_meta(state, shared_meta, notice_tx);
        }
        "item.completed" => {
            let item = &event["item"];
            if item["type"] == "agent_message"
                && let Some(message) = item["text"].as_str()
            {
                let message = sanitize_terminal_text(message);
                if let Some(tx) = delta_tx {
                    let _ = tx.try_send(TurnEvent::Delta {
                        text: format!("{message}\n"),
                        context: ctx.clone(),
                    });
                }
                // The last message is the answer; earlier ones are progress notes.
                state.final_text = Some(message);
            }
        }
        "turn.completed" => {
            state.saw_result = true;
            state.result_status = Some("SUCCESS".to_owned());
            state.usage = event
                .get("usage")
                .filter(|u| u.is_object() && u.to_string().len() <= MAX_USAGE_JSON_BYTES)
                .cloned();
            publish_meta(state, shared_meta, notice_tx);
        }
        "turn.failed" => {
            state.saw_result = true;
            state.result_status = Some("ERROR".to_owned());
            state.result_error = event.get("error").cloned();
        }
        // Not terminal: Codex also reports retries this way and ends with turn.failed.
        "error" => state.result_error = Some(event.clone()),
        "turn.started" | "item.started" | "item.updated" => {}
        _ => state.ignored_unknown_events += 1,
    }
    Ok(())
}

fn classify_codex_error(
    _status: Option<&str>,
    error: Option<&Value>,
    stderr_tail: &str,
    exit_code: i32,
) -> AdapterError {
    let detail = extract_error_detail(error, stderr_tail);
    let lower = detail.to_ascii_lowercase();
    let has = |needles: &[&str]| needles.iter().any(|n| lower.contains(n));
    let reason = if has(&["usage limit", "rate limit", "quota", "too many requests"])
        || contains_standalone_code(&lower, "429")
    {
        "Codex usage limit reached".to_owned()
    } else if has(&["not logged in", "unauthorized", "codex login", "sign in"])
        || contains_standalone_code(&lower, "401")
    {
        "Codex is not logged in".to_owned()
    } else {
        format!("Codex failed (exit={exit_code})")
    };
    AdapterError::process_failed(format!("{reason}: {detail}"))
}

pub struct CodexDriver;

impl CodexDriver {
    pub fn execute_streaming_with_observer(
        req: ProcessRunRequest,
        delta_tx: Option<SyncSender<TurnEvent>>,
        shared_meta: Option<Arc<Mutex<AntigravityTurnMeta>>>,
        notice_tx: Option<SyncSender<AntigravityNotice>>,
        spawns: Option<&AtomicUsize>,
        live: Option<&LiveTurn>,
    ) -> Result<TurnOutput, AdapterError> {
        if codex_is_live(&req.plan.selected_options) {
            let observer = Observer {
                delta_tx,
                meta: shared_meta,
                notice: notice_tx,
            };
            return run_codex(&CODEX_CLI, req, require_live(live)?, observer, spawns);
        }
        let stdin = req.prompt_text.clone().into_bytes();
        run_stream_cli(
            &CODEX_CLI,
            req,
            stdin,
            delta_tx,
            shared_meta,
            notice_tx,
            spawns,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn plan_is_bounded_and_resume_and_team_args_keep_codex_order() {
        let m = builtin_codex_manifest();
        let opts = |k: &str, v: &str| {
            BTreeMap::from([
                ("approvals".to_owned(), "deny".to_owned()),
                (k.to_owned(), v.to_owned()),
            ])
        };
        let deny = opts("approvals", "deny");
        let plan = plan_codex_launch(&m, &deny, None, &[]).unwrap();
        let base = [
            "exec",
            "--json",
            "-c",
            "approval_policy=\"never\"",
            "-s",
            "read-only",
        ];
        assert_eq!(plan.args[..6], base);
        assert_eq!(plan.args[6..], ["-"]);
        assert!(plan_codex_launch(&m, &opts("sandbox", "danger-full-access"), None, &[]).is_err());
        assert!(plan_codex_launch(&m, &opts("model", "--trust"), None, &[]).is_err());

        let ctx = ResumeContext {
            adapter_id: "codex".into(),
            project_id: "p".into(),
            profile_id: "f".into(),
            session_id: "s".into(),
            native_session_id: "thread-1".into(),
            authorized: true,
        };
        let mut scope = SessionScope {
            project_id: "p".into(),
            profile_id: "f".into(),
            session_id: "s".into(),
        };
        let mut plan = plan_codex_launch(&m, &deny, Some((&ctx, &scope)), &[]).unwrap();
        assert_eq!(plan.args[6..], ["resume", "thread-1", "-"]);
        add_team_server_args(
            &mut plan.args,
            &json!({ "command": "C:\\b l\\x.exe", "args": ["mcp", "--invite-file", "q\"x"] }),
        );
        assert_eq!(plan.args[..3], ["exec", "--json", "-c"]);
        assert_eq!(
            plan.args[3],
            "mcp_servers.batonloom.command=\"C:\\\\b l\\\\x.exe\""
        );
        assert_eq!(plan.args.last().unwrap(), "-");
        let mut ask = plan_codex_launch(&m, &BTreeMap::new(), Some((&ctx, &scope)), &[]).unwrap();
        assert_eq!(ask.args, ["app-server"]);
        assert_eq!(ask.resume_id.as_deref(), Some("thread-1"));
        add_team_server_args(&mut ask.args, &json!({ "command": "x", "args": [] }));
        assert_eq!(ask.args[1], "mcp_servers.batonloom.command=\"x\"");
        assert_eq!(ask.args.last().unwrap(), "app-server");
        scope.session_id = "other".into();
        assert!(plan_codex_launch(&m, &deny, Some((&ctx, &scope)), &[]).is_err());
    }
}
