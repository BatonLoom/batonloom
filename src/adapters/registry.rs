use crate::adapters::error::AdapterError;
use crate::adapters::manifest::{
    AdapterManifest, DriverKind, OptionSpec, OutputSpec, RESERVED_DRIVER_IDS,
};
use serde::Serialize;
use std::collections::BTreeMap;

/// Capability flags for a single layer (declared by manifest vs confirmed by runtime probe).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct CapabilityFlags {
    pub spawn: bool,
    pub send_turn: bool,
    pub auto_send: bool,
    pub streaming_deltas: bool,
    pub session_resume: bool,
    pub interactive_terminal: bool,
    /// Policy-only rights: manifests can NEVER grant these.
    pub wake: bool,
    pub write_rights: bool,
    pub leader_authority: bool,
    pub foreign_session_resume: bool,
}

/// Strictly separates declared capabilities (from manifest) from confirmed runtime
/// capabilities (empty until verified by an explicit trusted probe in later P2 stages).
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct AdapterCapabilities {
    pub declared: CapabilityFlags,
    pub confirmed: CapabilityFlags,
    pub launch_consent: bool,
}

impl AdapterCapabilities {
    pub fn from_manifest(manifest: &AdapterManifest) -> Self {
        let declared = match manifest.driver {
            DriverKind::Process => CapabilityFlags {
                spawn: true,
                send_turn: true,
                auto_send: true,
                streaming_deltas: matches!(manifest.output, Some(OutputSpec::Jsonl { .. })),
                session_resume: manifest.resume.is_some(),
                interactive_terminal: false,
                wake: false,
                write_rights: false,
                leader_authority: false,
                foreign_session_resume: false,
            },
            DriverKind::Terminal => CapabilityFlags {
                spawn: true,
                send_turn: false,
                auto_send: false,
                streaming_deltas: false,
                session_resume: false,
                interactive_terminal: true,
                wake: false,
                write_rights: false,
                leader_authority: false,
                foreign_session_resume: false,
            },
            DriverKind::Antigravity | DriverKind::Codex => CapabilityFlags {
                spawn: true,
                send_turn: true,
                auto_send: true,
                streaming_deltas: true,
                session_resume: true,
                interactive_terminal: false,
                wake: false,
                write_rights: false,
                leader_authority: false,
                foreign_session_resume: false,
            },
        };
        Self {
            declared,
            // Syntax validation never proves runtime readiness or grants policy rights.
            confirmed: CapabilityFlags::default(),
            launch_consent: false,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum OptionUiGroup {
    Provider,
    Model,
    Effort,
    Extra,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct OptionDescriptor {
    pub id: String,
    pub label: String,
    pub group: OptionUiGroup,
    pub choices: Vec<String>,
}

impl From<&OptionSpec> for OptionDescriptor {
    fn from(spec: &OptionSpec) -> Self {
        let group = match spec.id.as_str() {
            "provider" => OptionUiGroup::Provider,
            "model" => OptionUiGroup::Model,
            "effort" => OptionUiGroup::Effort,
            _ => OptionUiGroup::Extra,
        };
        Self {
            id: spec.id.clone(),
            label: spec.label.clone(),
            group,
            choices: spec.choices.clone(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ValidationSummary {
    pub version: i64,
    pub id: String,
    pub label: String,
    pub driver: DriverKind,
    pub valid: bool,
    pub options: Vec<OptionDescriptor>,
    pub capabilities: AdapterCapabilities,
    pub notes: Vec<String>,
}

impl ValidationSummary {
    pub fn from_manifest(manifest: &AdapterManifest) -> Self {
        let mut notes =
            vec!["Syntax validation does not launch the program or grant permissions.".to_owned()];
        if manifest.driver == DriverKind::Terminal {
            notes.push("Automatic sending is unavailable for a terminal adapter.".to_owned());
        }
        Self {
            version: manifest.version,
            id: manifest.id.clone(),
            label: manifest.label.clone(),
            driver: manifest.driver,
            valid: true,
            options: manifest
                .options
                .iter()
                .map(OptionDescriptor::from)
                .collect(),
            capabilities: AdapterCapabilities::from_manifest(manifest),
            notes,
        }
    }
}

/// In-memory registry of validated adapter manifests.
/// Prevents ID collisions and protects built-in driver names.
#[derive(Debug, Clone, Default)]
pub struct AdapterRegistry {
    manifests: BTreeMap<String, AdapterManifest>,
}

impl AdapterRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register(&mut self, manifest: AdapterManifest) -> Result<(), AdapterError> {
        if RESERVED_DRIVER_IDS.contains(&manifest.id.as_str()) {
            return Err(AdapterError::invalid_manifest(
                "/id",
                "cannot override reserved built-in driver id",
            ));
        }
        if self.manifests.contains_key(&manifest.id) {
            return Err(AdapterError::invalid_manifest(
                "/id",
                format!("adapter id '{}' is already registered", manifest.id),
            ));
        }
        self.manifests.insert(manifest.id.clone(), manifest);
        Ok(())
    }

    pub fn get(&self, id: &str) -> Option<&AdapterManifest> {
        self.manifests.get(id)
    }

    pub fn list(&self) -> Vec<&AdapterManifest> {
        self.manifests.values().collect()
    }

    pub fn describe_options(&self, id: &str) -> Option<Vec<OptionDescriptor>> {
        self.manifests
            .get(id)
            .map(|m| m.options.iter().map(OptionDescriptor::from).collect())
    }

    pub fn capabilities(&self, id: &str) -> Option<AdapterCapabilities> {
        self.manifests
            .get(id)
            .map(AdapterCapabilities::from_manifest)
    }
}
