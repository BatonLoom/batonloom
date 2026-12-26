pub mod antigravity;
pub mod codex;
pub mod discovery;
pub mod error;
pub mod info;
pub mod live;
pub mod manifest;
pub mod plan;
pub mod process;
pub mod registry;
pub mod simulator;

pub use antigravity::{
    ANTIGRAVITY_ADAPTER_ID, ANTIGRAVITY_ADAPTER_LABEL, ANTIGRAVITY_DEFAULT_TURN_TIMEOUT_SECS,
    ANTIGRAVITY_EFFORT_CHOICES, ANTIGRAVITY_MAX_STDOUT_BYTES, ANTIGRAVITY_MAX_TURN_TIMEOUT_SECS,
    ANTIGRAVITY_MIN_TURN_TIMEOUT_SECS, ANTIGRAVITY_MODE_CHOICES, ANTIGRAVITY_SANDBOX_CHOICES,
    ANTIGRAVITY_TEMPORARY_ERROR_MESSAGE, AntigravityDiscovery, AntigravityDriver,
    AntigravityNotice, AntigravityTurnMeta, antigravity_driver_limits, builtin_antigravity_digest,
    builtin_antigravity_manifest, format_usage_summary, validate_antigravity_turn_timeout_secs,
};

pub use codex::{
    CODEX_ADAPTER_ID, CODEX_ADAPTER_LABEL, CodexDriver, builtin_codex_digest,
    builtin_codex_manifest,
};
pub use discovery::{discover_antigravity_executable, discover_codex_executable};
pub use error::{AdapterError, AdapterErrorCode, sanitize_for_diagnostics, sanitize_terminal_text};
pub use manifest::{
    AdapterManifest, ArgEntry, DriverKind, EventKind, InputMode, JsonPointer, MANIFEST_VERSION_1,
    MAX_ARGS, MAX_CHOICES, MAX_ID_BYTES, MAX_LABEL_BYTES, MAX_MANIFEST_BYTES, MAX_OPTIONS,
    OptionSpec, OutputSpec, RESERVED_DRIVER_IDS, ResumeSpec, load_manifest_from_path,
    parse_manifest_str,
};
pub use plan::{
    DEFAULT_MAX_LINE_BYTES, DEFAULT_MAX_STDERR_TAIL_BYTES, DEFAULT_MAX_STDOUT_BYTES, DriverLimits,
    LaunchPlan, RequestedCapability, ResumeContext, SessionScope, parse_set_assignments,
    plan_launch,
};
pub use process::{ProcessDriver, ProcessRunRequest, TurnContext, TurnEvent, TurnOutput};
pub use registry::{
    AdapterCapabilities, AdapterRegistry, CapabilityFlags, OptionDescriptor, OptionUiGroup,
    ValidationSummary,
};
pub use simulator::{AdapterMetrics, SimulatorAdapter, SimulatorReply};
