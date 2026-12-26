use crate::adapters::error::AdapterError;
use crate::adapters::manifest::{
    AdapterManifest, ArgEntry, DriverKind, InputMode, has_control_chars,
};
use crate::adapters::registry::AdapterCapabilities;
use serde::Serialize;
use std::collections::BTreeMap;

pub const DEFAULT_MAX_LINE_BYTES: usize = 1_048_576; // 1 MiB
pub const DEFAULT_MAX_STDOUT_BYTES: usize = 8_388_608; // 8 MiB
pub const DEFAULT_MAX_STDERR_TAIL_BYTES: usize = 65_536; // 64 KiB

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct DriverLimits {
    pub max_line_bytes: usize,
    pub max_stdout_bytes: usize,
    pub max_stderr_tail_bytes: usize,
}

impl Default for DriverLimits {
    fn default() -> Self {
        Self {
            max_line_bytes: DEFAULT_MAX_LINE_BYTES,
            max_stdout_bytes: DEFAULT_MAX_STDOUT_BYTES,
            max_stderr_tail_bytes: DEFAULT_MAX_STDERR_TAIL_BYTES,
        }
    }
}

/// Trusted session scope owned by BatonLoom runtime (never supplied by CLI output or options).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionScope {
    pub project_id: String,
    pub profile_id: String,
    pub session_id: String,
}

/// Trusted resume authorization context issued only after verifying prior turn output
/// for the exact same adapter, project, profile, and session.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResumeContext {
    pub adapter_id: String,
    pub project_id: String,
    pub profile_id: String,
    pub session_id: String,
    pub native_session_id: String,
    pub authorized: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum RequestedCapability {
    AutoSend,
    SessionResume,
    StreamingDeltas,
    InteractiveTerminal,
    Wake,
    WriteRights,
    LeaderAuthority,
    ForeignSessionResume,
}

/// Pure, side-effect-free launch plan shared by CLI (`adapter plan`), future TUI, and process driver.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct LaunchPlan {
    pub version: i64,
    pub id: String,
    pub label: String,
    pub driver: DriverKind,
    pub program: String,
    pub args: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub input: Option<InputMode>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub output_format: Option<String>,
    pub selected_options: BTreeMap<String, String>,
    pub resume_applied: bool,
    /// Conversation to continue when it is not part of `args`.
    #[serde(skip)]
    pub resume_id: Option<String>,
    pub auto_send: bool,
    pub capabilities: AdapterCapabilities,
    pub limits: DriverLimits,
    pub notes: Vec<String>,
    pub executed: bool,
}

/// Builds a typed `LaunchPlan` without spawning processes, touching the filesystem,
/// or assembling shell strings.
pub fn plan_launch(
    manifest: &AdapterManifest,
    selected: &BTreeMap<String, String>,
    resume: Option<(&ResumeContext, &SessionScope)>,
    requested_caps: &[RequestedCapability],
) -> Result<LaunchPlan, AdapterError> {
    if manifest.driver == DriverKind::Codex {
        return crate::adapters::codex::plan_codex_launch(
            manifest,
            selected,
            resume,
            requested_caps,
        );
    }
    if manifest.driver == DriverKind::Antigravity {
        return crate::adapters::antigravity::plan_antigravity_launch(
            manifest,
            selected,
            resume,
            requested_caps,
        );
    }
    let capabilities = AdapterCapabilities::from_manifest(manifest);

    // Check explicit capability requests first (never allow policy escalation from config).
    for cap in requested_caps {
        match cap {
            RequestedCapability::AutoSend => {
                if !capabilities.declared.auto_send {
                    return Err(AdapterError::unsupported_capability(
                        Some("driver"),
                        "automatic send is not supported for this adapter",
                    ));
                }
            }
            RequestedCapability::SessionResume => {
                if !capabilities.declared.session_resume {
                    return Err(AdapterError::unsupported_capability(
                        Some("resume"),
                        "session resume is not declared by this adapter",
                    ));
                }
            }
            RequestedCapability::StreamingDeltas => {
                if !capabilities.declared.streaming_deltas {
                    return Err(AdapterError::unsupported_capability(
                        Some("output"),
                        "streaming deltas require jsonl output",
                    ));
                }
            }
            RequestedCapability::InteractiveTerminal => {
                if !capabilities.declared.interactive_terminal {
                    return Err(AdapterError::unsupported_capability(
                        Some("driver"),
                        "interactive terminal mode is only available for driver 'terminal'",
                    ));
                }
            }
            RequestedCapability::Wake => {
                return Err(AdapterError::unsupported_capability(
                    Some("wake"),
                    "adapter manifests cannot grant wake capability",
                ));
            }
            RequestedCapability::WriteRights => {
                return Err(AdapterError::unsupported_capability(
                    Some("write_rights"),
                    "adapter manifests cannot grant file write rights",
                ));
            }
            RequestedCapability::LeaderAuthority => {
                return Err(AdapterError::unsupported_capability(
                    Some("leader_authority"),
                    "adapter manifests cannot grant leader authority",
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

    // Validate selected options strictly against manifest declarations.
    let spec_map: BTreeMap<&str, &[String]> = manifest
        .options
        .iter()
        .map(|o| (o.id.as_str(), o.choices.as_slice()))
        .collect();

    for (key, value) in selected {
        if key == "native_session_id" {
            return Err(AdapterError::invalid_option(
                format!("option.{key}"),
                "native_session_id cannot be passed as a regular option; use trusted resume context",
            ));
        }
        let Some(choices) = spec_map.get(key.as_str()) else {
            return Err(AdapterError::invalid_option(
                format!("option.{key}"),
                format!("unknown option '{key}'"),
            ));
        };
        if value.is_empty() || has_control_chars(value) {
            return Err(AdapterError::invalid_option(
                format!("option.{key}"),
                "option value must be non-empty without control characters",
            ));
        }
        if value.starts_with('-') {
            return Err(AdapterError::invalid_option(
                format!("option.{key}"),
                "dynamic option value must not start with '-'",
            ));
        }
        if !choices.iter().any(|c| c == value) {
            return Err(AdapterError::invalid_option(
                format!("option.{key}"),
                format!("value is not allowed for option '{key}'"),
            ));
        }
    }

    // Build argv strictly in manifest order; omitted options contribute neither flag nor value.
    let mut args = Vec::new();
    for entry in &manifest.args {
        match entry {
            ArgEntry::Literal(s) => args.push(s.clone()),
            ArgEntry::OptionBinding { option, flag } => {
                if let Some(value) = selected.get(option) {
                    args.push(flag.clone());
                    args.push(value.clone());
                }
            }
        }
    }

    // Append resume flag + native ID only from an authorized, scope-matched trusted context.
    let mut resume_applied = false;
    if let Some((ctx, scope)) = resume {
        let Some(ref resume_spec) = manifest.resume else {
            return Err(AdapterError::unsupported_capability(
                Some("resume"),
                "adapter does not support session resume",
            ));
        };
        if manifest.driver != DriverKind::Process {
            return Err(AdapterError::unsupported_capability(
                Some("resume"),
                "session resume is not available for terminal adapters",
            ));
        }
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
                "native session id must be non-empty, without control characters or leading '-'",
            ));
        }
        args.push(resume_spec.flag.clone());
        args.push(ctx.native_session_id.clone());
        resume_applied = true;
    }

    let mut notes = Vec::new();
    if manifest.driver == DriverKind::Terminal {
        notes.push(
            "Terminal mode: automatic message sending is unavailable; P2-01A only plans the launch."
                .to_owned(),
        );
    } else {
        notes.push(
            "Plan built without launching the program or passing task text in argv.".to_owned(),
        );
    }

    Ok(LaunchPlan {
        version: manifest.version,
        id: manifest.id.clone(),
        label: manifest.label.clone(),
        driver: manifest.driver,
        program: manifest.program.clone(),
        args,
        input: manifest.input,
        output_format: manifest.output.as_ref().map(|o| o.format_name().to_owned()),
        selected_options: selected.clone(),
        resume_applied,
        resume_id: None,
        auto_send: capabilities.declared.auto_send,
        capabilities,
        limits: DriverLimits::default(),
        notes,
        executed: false,
    })
}

/// Parses `--set key=value` entries: splits on the FIRST `=`, rejects empty keys and duplicates.
pub fn parse_set_assignments(
    raw_items: &[String],
) -> Result<BTreeMap<String, String>, AdapterError> {
    let mut map = BTreeMap::new();
    for item in raw_items {
        let Some((key, value)) = item.split_once('=') else {
            return Err(AdapterError::invalid_option(
                "set",
                "expected KEY=VALUE format",
            ));
        };
        if key.is_empty() {
            return Err(AdapterError::invalid_option(
                "set",
                "option key before '=' must not be empty",
            ));
        }
        if map.contains_key(key) {
            return Err(AdapterError::invalid_option(
                format!("option.{key}"),
                format!("duplicate --set key '{key}'"),
            ));
        }
        map.insert(key.to_owned(), value.to_owned());
    }
    Ok(map)
}
