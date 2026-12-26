use serde::Serialize;
use std::fmt;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum AdapterErrorCode {
    InvalidManifest,
    UnsupportedVersion,
    InvalidOption,
    UnsupportedCapability,
    ProgramNotFound,
    ProtocolError,
    OutputLimit,
    Timeout,
    Cancelled,
    ProcessFailed,
    IoError,
}

impl AdapterErrorCode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::InvalidManifest => "invalid_manifest",
            Self::UnsupportedVersion => "unsupported_version",
            Self::InvalidOption => "invalid_option",
            Self::UnsupportedCapability => "unsupported_capability",
            Self::ProgramNotFound => "program_not_found",
            Self::ProtocolError => "protocol_error",
            Self::OutputLimit => "output_limit",
            Self::Timeout => "timeout",
            Self::Cancelled => "cancelled",
            Self::ProcessFailed => "process_failed",
            Self::IoError => "io_error",
        }
    }
}

/// Structured error returned by adapter validation, planning, and execution.
/// Messages must never dump raw config files, prompt contents, or secrets.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct AdapterError {
    pub code: AdapterErrorCode,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub field: Option<String>,
    pub message: String,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub uncertain_outcome: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub process_tree_confirmed: Option<bool>,
}

impl AdapterError {
    pub fn new(
        code: AdapterErrorCode,
        field: Option<impl Into<String>>,
        message: impl Into<String>,
    ) -> Self {
        Self {
            code,
            field: field.map(Into::into),
            message: sanitize_for_diagnostics(&message.into()),
            uncertain_outcome: false,
            process_tree_confirmed: None,
        }
    }

    pub fn with_uncertain_outcome(mut self) -> Self {
        self.uncertain_outcome = true;
        self
    }

    pub fn with_process_tree_confirmed(mut self, confirmed: bool) -> Self {
        self.process_tree_confirmed = Some(confirmed);
        self
    }

    pub fn invalid_manifest(field: impl Into<String>, message: impl Into<String>) -> Self {
        Self::new(AdapterErrorCode::InvalidManifest, Some(field), message)
    }

    pub fn unsupported_version(field: impl Into<String>, message: impl Into<String>) -> Self {
        Self::new(AdapterErrorCode::UnsupportedVersion, Some(field), message)
    }

    pub fn invalid_option(field: impl Into<String>, message: impl Into<String>) -> Self {
        Self::new(AdapterErrorCode::InvalidOption, Some(field), message)
    }

    pub fn unsupported_capability(
        field: Option<impl Into<String>>,
        message: impl Into<String>,
    ) -> Self {
        Self::new(AdapterErrorCode::UnsupportedCapability, field, message)
    }

    pub fn program_not_found(message: impl Into<String>) -> Self {
        Self::new(AdapterErrorCode::ProgramNotFound, Some("program"), message)
    }

    pub fn protocol_error(field: Option<impl Into<String>>, message: impl Into<String>) -> Self {
        Self::new(AdapterErrorCode::ProtocolError, field, message)
    }

    pub fn output_limit(message: impl Into<String>) -> Self {
        Self::new(AdapterErrorCode::OutputLimit, Option::<&str>::None, message)
    }

    pub fn timeout(message: impl Into<String>) -> Self {
        Self::new(AdapterErrorCode::Timeout, Option::<&str>::None, message)
    }

    pub fn cancelled(message: impl Into<String>) -> Self {
        Self::new(AdapterErrorCode::Cancelled, Option::<&str>::None, message)
    }

    pub fn process_failed(message: impl Into<String>) -> Self {
        Self::new(
            AdapterErrorCode::ProcessFailed,
            Option::<&str>::None,
            message,
        )
    }

    pub fn io_error(message: impl Into<String>) -> Self {
        Self::new(AdapterErrorCode::IoError, Option::<&str>::None, message)
    }

    /// Exit code contract for `adapter validate` / `adapter plan`:
    /// 2 for invalid input data, 1 for environment / IO errors.
    pub fn cli_exit_code(&self) -> i32 {
        match self.code {
            AdapterErrorCode::InvalidManifest
            | AdapterErrorCode::UnsupportedVersion
            | AdapterErrorCode::InvalidOption
            | AdapterErrorCode::UnsupportedCapability => 2,
            _ => 1,
        }
    }
}

impl fmt::Display for AdapterError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.code.as_str())?;
        if let Some(ref field) = self.field {
            write!(f, " ({field})")?;
        }
        write!(f, ": {}", self.message)?;
        if self.uncertain_outcome {
            write!(f, " [uncertain_outcome=true]")?;
        }
        Ok(())
    }
}

impl std::error::Error for AdapterError {}

/// Strips ANSI CSI/OSC escape sequences and C0/C1 control characters.
/// Keeps `\n` and `\t` for multiline model/tool output; collapses everything else unsafe.
pub fn sanitize_terminal_text(input: &str) -> String {
    strip_ansi_and_controls(input, true)
}

/// Single-line sanitizer for diagnostics, stderr tails, and error messages.
pub fn sanitize_for_diagnostics(input: &str) -> String {
    strip_ansi_and_controls(input, false)
}

fn strip_ansi_and_controls(input: &str, keep_multiline: bool) -> String {
    let mut out = String::with_capacity(input.len());
    let mut chars = input.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch == '\x1b' {
            match chars.peek().copied() {
                Some('[') => {
                    // CSI sequence: ESC [ ... final byte 0x40..=0x7E
                    let _ = chars.next();
                    for c in chars.by_ref() {
                        if ('@'..='~').contains(&c) {
                            break;
                        }
                    }
                }
                Some(']') => {
                    // OSC sequence: ESC ] ... BEL or ESC \
                    let _ = chars.next();
                    let mut prev_esc = false;
                    for c in chars.by_ref() {
                        if c == '\x07' || (prev_esc && c == '\\') {
                            break;
                        }
                        prev_esc = c == '\x1b';
                    }
                }
                Some(_) => {
                    // Single-character escape sequence.
                    let _ = chars.next();
                }
                None => {}
            }
            continue;
        }
        if keep_multiline && (ch == '\n' || ch == '\t') {
            out.push(ch);
            continue;
        }
        if ch.is_control() {
            if !keep_multiline && (ch == '\n' || ch == '\r' || ch == '\t') {
                out.push(' ');
            }
            continue;
        }
        out.push(ch);
    }
    out
}
