use crate::adapters::manifest::{is_shell_script_extension, parse_manifest_str};
use crate::adapters::{
    ANTIGRAVITY_ADAPTER_ID, ANTIGRAVITY_DEFAULT_TURN_TIMEOUT_SECS, AdapterManifest,
    CODEX_ADAPTER_ID, DriverKind, LaunchPlan, RESERVED_DRIVER_IDS, ResumeContext, SessionScope,
    builtin_antigravity_digest, builtin_antigravity_manifest, builtin_codex_digest,
    builtin_codex_manifest, plan_launch, validate_antigravity_turn_timeout_secs,
};
use crate::coordination::{CoordError, CoordErrorCode};
use crate::ipc::crypto::{
    StreamHashError, hex_encode, random_bytes, sha256_file_hex_cancellable, sha256_hex,
};
use crate::ipc::transport::{ensure_private_subdir, write_owner_only_file};
use crate::sessions::store::{self, ImportedAdapterRow, ProfileRow, TrustGrantRow};
use crate::storage::SqliteStore;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;

const FORBIDDEN_SHELL_NAMES: &[&str] = &[
    "cmd",
    "cmd.exe",
    "powershell",
    "powershell.exe",
    "pwsh",
    "pwsh.exe",
    "sh",
    "bash",
    "zsh",
    "dash",
    "fish",
    "ksh",
    "csh",
    "tcsh",
    "wsl",
    "wsl.exe",
];

const FORBIDDEN_SECRET_SUBSTRINGS: &[&str] = &[
    "api_key",
    "apikey",
    "secret",
    "token",
    "password",
    "passwd",
    "credential",
    "authorization",
    "bearer",
    "private_key",
];

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PermissionScope {
    ReadOnly,
    WorkspaceWrite,
}

impl PermissionScope {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::ReadOnly => "read_only",
            Self::WorkspaceWrite => "workspace_write",
        }
    }

    pub fn parse(s: &str) -> Result<Self, CoordError> {
        match s {
            "read_only" => Ok(Self::ReadOnly),
            "workspace_write" => Ok(Self::WorkspaceWrite),
            _ => Err(CoordError::new(
                CoordErrorCode::InvalidInput,
                false,
                format!("invalid permission_scope '{s}' (expected read_only or workspace_write)"),
            )),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ImportedAdapterRecord {
    pub adapter_id: String,
    pub label: String,
    pub driver: DriverKind,
    pub manifest_digest: String,
    pub source_label: String,
    pub manifest_copy_path: String,
    pub imported_at_utc_ms: i64,
    pub supports_resume: bool,
    pub options: Vec<crate::adapters::OptionDescriptor>,
}

impl ImportedAdapterRecord {
    pub fn from_row(row: &ImportedAdapterRow) -> Result<Self, CoordError> {
        let manifest = parse_manifest_str(&row.manifest_json).map_err(|e| {
            CoordError::new(
                CoordErrorCode::InvalidInput,
                false,
                format!("stored manifest invalid: {}", e.message),
            )
        })?;
        Ok(Self {
            adapter_id: row.adapter_id.clone(),
            label: manifest.label.clone(),
            driver: manifest.driver,
            manifest_digest: row.manifest_digest.clone(),
            source_label: row.source_label.clone(),
            manifest_copy_path: row.manifest_copy_path.clone(),
            imported_at_utc_ms: row.imported_at_utc_ms,
            supports_resume: manifest.resume.is_some(),
            options: manifest
                .options
                .iter()
                .map(crate::adapters::OptionDescriptor::from)
                .collect(),
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TrustGrantRecord {
    pub grant_id: String,
    pub adapter_id: String,
    pub manifest_digest: String,
    pub executable_path: String,
    pub executable_sha256: String,
    pub working_dir: String,
    pub permission_scope: String,
    pub granted_at_utc_ms: i64,
    pub revoked: bool,
}

impl From<TrustGrantRow> for TrustGrantRecord {
    fn from(r: TrustGrantRow) -> Self {
        Self {
            grant_id: r.grant_id,
            adapter_id: r.adapter_id,
            manifest_digest: r.manifest_digest,
            executable_path: r.executable_path,
            executable_sha256: r.executable_sha256,
            working_dir: r.working_dir,
            permission_scope: r.permission_scope,
            granted_at_utc_ms: r.granted_at_utc_ms,
            revoked: r.revoked,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProfileRecord {
    pub profile_id: String,
    pub version: u64,
    pub adapter_id: String,
    pub label: String,
    pub options: BTreeMap<String, String>,
    pub created_at_utc_ms: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_timeout_secs: Option<u64>,
}

impl ProfileRecord {
    pub fn from_row(row: ProfileRow) -> Result<Self, CoordError> {
        let options: BTreeMap<String, String> =
            serde_json::from_str(&row.options_json).map_err(|e| {
                CoordError::storage_unavailable(format!("invalid profile options JSON: {e}"))
            })?;
        Ok(Self {
            profile_id: row.profile_id,
            version: row.version,
            adapter_id: row.adapter_id,
            label: row.label,
            options,
            created_at_utc_ms: row.created_at_utc_ms,
            turn_timeout_secs: row.turn_timeout_secs,
        })
    }
}

pub struct ResolvedAdapter {
    pub adapter_id: String,
    pub manifest: AdapterManifest,
    pub manifest_digest: String,
    pub source_label: String,
    pub manifest_copy_path: Option<String>,
}

pub fn load_adapter_meta(
    store: &SqliteStore,
    adapter_id: &str,
) -> Result<ResolvedAdapter, CoordError> {
    resolve_adapter(store, adapter_id)
}

#[derive(Debug, Clone)]
pub struct HashedTrustBindings {
    pub canon_exe: PathBuf,
    pub exe_sha256: String,
    pub canon_wd: PathBuf,
    pub manifest_disk_digest: Option<String>,
}

pub fn read_trust_grant_for_verification(
    store: &SqliteStore,
    grant_id: &str,
    expected_adapter_id: &str,
    expected_scope: PermissionScope,
) -> Result<(TrustGrantRecord, ResolvedAdapter), CoordError> {
    let grant = store::get_trust_grant(store, grant_id)
        .map_err(|e| CoordError::storage_unavailable(e.to_string()))?
        .ok_or_else(|| CoordError::policy_denied("trust grant not found"))?;
    if grant.revoked {
        return Err(CoordError::policy_denied("trust grant has been revoked"));
    }
    if grant.adapter_id != expected_adapter_id {
        return Err(CoordError::policy_denied(
            "trust grant does not match adapter_id",
        ));
    }
    if grant.permission_scope != expected_scope.as_str() {
        return Err(CoordError::policy_denied(
            "trust grant permission_scope mismatch; new consent required",
        ));
    }
    let resolved = resolve_adapter(store, expected_adapter_id).map_err(|e| {
        if e.code == CoordErrorCode::NotFound {
            CoordError::policy_denied("adapter no longer exists")
        } else {
            e
        }
    })?;
    if resolved.manifest_digest != grant.manifest_digest {
        return Err(CoordError::policy_denied(
            "manifest digest changed after trust grant; new consent required",
        ));
    }
    Ok((grant.into(), resolved))
}

/// Programs of this size are read once and again only after the file changes.
const REUSE_DIGEST_FROM_BYTES: u64 = 16 * 1024 * 1024;

#[derive(Clone, PartialEq, Eq)]
struct FileStamp {
    len: u64,
    modified: std::time::SystemTime,
    changed: (i64, i64),
}

static PROGRAM_DIGESTS: Mutex<BTreeMap<PathBuf, (FileStamp, String)>> = Mutex::new(BTreeMap::new());

fn file_stamp(path: &Path) -> Option<FileStamp> {
    let meta = std::fs::metadata(path).ok()?;
    #[cfg(unix)]
    let changed = {
        use std::os::unix::fs::MetadataExt;
        (meta.ctime(), meta.ctime_nsec())
    };
    #[cfg(windows)]
    let changed = {
        use std::os::windows::fs::MetadataExt;
        (meta.creation_time() as i64, 0)
    };
    Some(FileStamp {
        len: meta.len(),
        modified: meta.modified().ok()?,
        changed,
    })
}

/// The next check of this program reads the whole file again.
pub fn forget_program_digest(executable_path: &Path) {
    if let Ok(path) = canonical_existing_file(executable_path) {
        PROGRAM_DIGESTS.lock().expect("digests").remove(&path);
    }
}

fn program_digest(
    path: &Path,
    cancel: Option<&AtomicBool>,
    on_chunk: Option<&dyn Fn(usize)>,
) -> Result<String, CoordError> {
    let before = file_stamp(path).filter(|s| s.len >= REUSE_DIGEST_FROM_BYTES);
    if let Some(stamp) = &before {
        let known = PROGRAM_DIGESTS.lock().expect("digests").get(path).cloned();
        if let Some((_, digest)) = known.filter(|(s, _)| s == stamp) {
            return Ok(digest);
        }
    }
    let digest = file_sha256_hex_with_cancel(path, cancel, on_chunk)?;
    if let Some(stamp) = before.filter(|s| file_stamp(path).as_ref() == Some(s)) {
        PROGRAM_DIGESTS
            .lock()
            .expect("digests")
            .insert(path.to_path_buf(), (stamp, digest.clone()));
    }
    Ok(digest)
}

/// Validates canonical paths and streams SHA-256 digests strictly OUTSIDE the DB thread.
pub fn hash_trust_bindings(
    executable_path: &Path,
    working_dir: &Path,
    manifest_copy_path: Option<&str>,
    cancel: Option<&AtomicBool>,
    on_chunk: Option<&dyn Fn(usize)>,
) -> Result<HashedTrustBindings, CoordError> {
    let canon_exe = canonical_existing_file(executable_path)?;
    if is_forbidden_executable(&canon_exe) {
        return Err(CoordError::policy_denied(
            "shell scripts and batch files (.bat/.cmd/.sh) are forbidden",
        ));
    }
    let canon_wd = canonical_existing_dir(working_dir)?;
    let manifest_disk_digest = match manifest_copy_path {
        Some(p) if !p.is_empty() => {
            let d = file_sha256_hex_with_cancel(Path::new(p), cancel, None).map_err(|e| {
                if e.code == CoordErrorCode::Conflict {
                    e
                } else {
                    CoordError::policy_denied("stored manifest copy is missing or unreadable")
                }
            })?;
            Some(d)
        }
        _ => None,
    };
    let exe_sha256 = program_digest(&canon_exe, cancel, on_chunk)?;
    Ok(HashedTrustBindings {
        canon_exe,
        exe_sha256,
        canon_wd,
        manifest_disk_digest,
    })
}

/// Re-checks adapter and manifest copy digests in a short DB write transaction after off-thread hashing.
pub fn finalize_grant_trust(
    store: &SqliteStore,
    adapter_id: &str,
    expected_manifest_digest: &str,
    permission_scope: PermissionScope,
    hashed: &HashedTrustBindings,
    now_utc_ms: i64,
) -> Result<TrustGrantRecord, CoordError> {
    let resolved = resolve_adapter(store, adapter_id)?;
    if resolved.manifest_digest != expected_manifest_digest {
        return Err(CoordError::policy_denied(
            "manifest digest mismatch; re-review the adapter definition before trusting",
        ));
    }
    if resolved.manifest_copy_path.is_some()
        && hashed.manifest_disk_digest.as_deref() != Some(resolved.manifest_digest.as_str())
    {
        return Err(CoordError::policy_denied(
            "stored manifest copy digest changed; refusing to grant trust",
        ));
    }
    let row = TrustGrantRow {
        grant_id: random_id("trust"),
        adapter_id: resolved.adapter_id,
        manifest_digest: resolved.manifest_digest,
        executable_path: hashed.canon_exe.to_string_lossy().into_owned(),
        executable_sha256: hashed.exe_sha256.clone(),
        working_dir: hashed.canon_wd.to_string_lossy().into_owned(),
        permission_scope: permission_scope.as_str().to_owned(),
        granted_at_utc_ms: now_utc_ms,
        revoked: false,
    };
    store::insert_trust_grant(store, &row)
        .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
    Ok(row.into())
}

/// Re-verifies every trust binding inside a short DB read/write transaction after off-thread hashing.
/// Catches revocations, binary updates, manifest edits, or scope/workdir changes that raced hashing.
pub fn finalize_verify_trust(
    store: &SqliteStore,
    grant_id: &str,
    expected_adapter_id: &str,
    expected_working_dir: &Path,
    expected_scope: PermissionScope,
    hashed: &HashedTrustBindings,
) -> Result<VerifiedLaunchTarget, CoordError> {
    let (grant, resolved) =
        read_trust_grant_for_verification(store, grant_id, expected_adapter_id, expected_scope)?;
    if resolved.manifest_copy_path.is_some()
        && hashed.manifest_disk_digest.as_deref() != Some(grant.manifest_digest.as_str())
    {
        return Err(CoordError::policy_denied(
            "manifest copy on disk changed after trust grant; new consent required",
        ));
    }
    if hashed.canon_exe.to_string_lossy() != grant.executable_path {
        return Err(CoordError::policy_denied(
            "executable path changed after trust grant; new consent required",
        ));
    }
    if hashed.exe_sha256 != grant.executable_sha256 {
        return Err(CoordError::policy_denied(
            "executable SHA-256 changed after trust grant (program may have been updated); new operator confirmation is required",
        ));
    }
    let canon_expected_wd = canonical_existing_dir(expected_working_dir).map_err(|e| {
        CoordError::policy_denied(format!("working_dir check failed: {}", e.message))
    })?;
    if hashed.canon_wd.to_string_lossy() != grant.working_dir
        || canon_expected_wd.to_string_lossy() != grant.working_dir
    {
        return Err(CoordError::policy_denied(
            "working_dir changed after trust grant; new consent required",
        ));
    }
    Ok(VerifiedLaunchTarget {
        grant,
        manifest: resolved.manifest,
        executable_path: hashed.canon_exe.clone(),
        working_dir: hashed.canon_wd.clone(),
        manifest_digest: resolved.manifest_digest,
    })
}

fn resolve_adapter(store: &SqliteStore, adapter_id: &str) -> Result<ResolvedAdapter, CoordError> {
    if adapter_id == ANTIGRAVITY_ADAPTER_ID {
        let manifest = builtin_antigravity_manifest();
        return Ok(ResolvedAdapter {
            adapter_id: manifest.id.clone(),
            manifest,
            manifest_digest: builtin_antigravity_digest(),
            source_label: "built-in".to_owned(),
            manifest_copy_path: None,
        });
    }
    if adapter_id == CODEX_ADAPTER_ID {
        let manifest = builtin_codex_manifest();
        return Ok(ResolvedAdapter {
            adapter_id: manifest.id.clone(),
            manifest,
            manifest_digest: builtin_codex_digest(),
            source_label: "built-in".to_owned(),
            manifest_copy_path: None,
        });
    }
    let imported = store::get_imported_adapter(store, adapter_id)
        .map_err(|e| CoordError::storage_unavailable(e.to_string()))?
        .ok_or_else(|| CoordError::not_found(format!("adapter '{adapter_id}' is not imported")))?;
    let db_digest = sha256_hex(imported.manifest_json.as_bytes());
    if db_digest != imported.manifest_digest {
        return Err(CoordError::policy_denied(
            "stored manifest digest mismatch; refusing to use adapter",
        ));
    }
    let manifest = parse_manifest_str(&imported.manifest_json)
        .map_err(|e| CoordError::policy_denied(format!("manifest invalid: {}", e.message)))?;
    let copy_path = if imported.manifest_copy_path.is_empty() {
        None
    } else {
        Some(imported.manifest_copy_path)
    };
    Ok(ResolvedAdapter {
        adapter_id: imported.adapter_id,
        manifest,
        manifest_digest: imported.manifest_digest,
        source_label: imported.source_label,
        manifest_copy_path: copy_path,
    })
}

fn resolve_profile_turn_timeout(
    driver: DriverKind,
    requested: Option<u64>,
    previous: Option<u64>,
) -> Result<Option<u64>, CoordError> {
    match driver {
        DriverKind::Antigravity | DriverKind::Codex => {
            let secs = requested
                .or(previous)
                .unwrap_or(ANTIGRAVITY_DEFAULT_TURN_TIMEOUT_SECS);
            validate_antigravity_turn_timeout_secs(secs)
                .map(Some)
                .map_err(|e| CoordError::new(CoordErrorCode::InvalidInput, false, e.message))
        }
        DriverKind::Process | DriverKind::Terminal => {
            if requested.is_some() {
                return Err(CoordError::new(
                    CoordErrorCode::InvalidInput,
                    false,
                    "custom turn_timeout_secs is only supported for built-in drivers",
                ));
            }
            Ok(None)
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifiedLaunchTarget {
    pub grant: TrustGrantRecord,
    pub manifest: AdapterManifest,
    pub executable_path: PathBuf,
    pub working_dir: PathBuf,
    pub manifest_digest: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct PlanPreview {
    pub adapter_id: String,
    pub adapter_label: String,
    pub driver: DriverKind,
    pub manifest_digest: String,
    pub manifest_source: String,
    pub executable_path: Option<String>,
    pub working_dir: Option<String>,
    pub permission_scope: String,
    pub trusted: bool,
    pub trust_message: String,
    pub supports_resume: bool,
    pub unsupported_reason: Option<String>,
    pub plan: LaunchPlan,
}

pub fn is_forbidden_executable(path: &Path) -> bool {
    let raw = path.to_string_lossy();
    if is_shell_script_extension(&raw) {
        return true;
    }
    let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
        return true;
    };
    let lower = name.to_ascii_lowercase();
    FORBIDDEN_SHELL_NAMES.contains(&lower.as_str())
}

pub fn is_secret_option_key(key: &str) -> bool {
    let lower = key.to_ascii_lowercase();
    FORBIDDEN_SECRET_SUBSTRINGS
        .iter()
        .any(|needle| lower.contains(needle))
}

fn validate_profile_id(id: &str) -> Result<(), CoordError> {
    if id.is_empty() || id.len() > 64 {
        return Err(CoordError::new(
            CoordErrorCode::InvalidInput,
            false,
            "profile_id must be 1..=64 ASCII characters",
        ));
    }
    let mut chars = id.chars();
    let first = chars.next().unwrap_or('\0');
    if !first.is_ascii_lowercase() {
        return Err(CoordError::new(
            CoordErrorCode::InvalidInput,
            false,
            "profile_id must start with a lowercase ASCII letter",
        ));
    }
    if !chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-' || c == '_') {
        return Err(CoordError::new(
            CoordErrorCode::InvalidInput,
            false,
            "profile_id may only contain [a-z0-9_-]",
        ));
    }
    Ok(())
}

fn normalize_options(
    raw: &BTreeMap<String, String>,
) -> Result<BTreeMap<String, String>, CoordError> {
    let mut out = BTreeMap::new();
    for (k, v) in raw {
        if is_secret_option_key(k) {
            return Err(CoordError::policy_denied(format!(
                "option '{k}' is forbidden in profiles (no keys or secrets allowed)"
            )));
        }
        // "CLI default" omits both key and flag.
        if v.is_empty() || v == "CLI default" {
            continue;
        }
        out.insert(k.clone(), v.clone());
    }
    Ok(out)
}

fn canonical_existing_file(path: &Path) -> Result<PathBuf, CoordError> {
    canonical_existing_file_with(path, |p| fs::canonicalize(p))
}

/// Validates that `path` is an existing regular non-forbidden file and resolves its canonical
/// path via `canonicalize_fn`. Distinguishes missing paths (`NotFound`) from existing paths whose
/// canonical form the OS cannot resolve (`PolicyDenied` with the OS reason and a drive-connection
/// hint). Never falls back to an uncanonicalized path.
pub fn canonical_existing_file_with<F>(
    path: &Path,
    canonicalize_fn: F,
) -> Result<PathBuf, CoordError>
where
    F: FnOnce(&Path) -> std::io::Result<PathBuf>,
{
    if !path.is_absolute() {
        return Err(CoordError::policy_denied(
            "executable_path must be an absolute path",
        ));
    }
    if is_forbidden_executable(path) {
        return Err(CoordError::policy_denied(
            "shell executables and .bat/.cmd scripts are forbidden",
        ));
    }
    let meta = fs::symlink_metadata(path).map_err(|e| {
        if e.kind() == std::io::ErrorKind::NotFound {
            CoordError::new(
                CoordErrorCode::NotFound,
                false,
                "executable_path does not exist",
            )
        } else {
            CoordError::policy_denied(format!(
                "cannot inspect executable_path ({e}); check the drive connection or volume mount"
            ))
        }
    })?;
    if !meta.file_type().is_file() {
        return Err(CoordError::policy_denied(
            "executable_path must be a regular file",
        ));
    }
    let canon = canonicalize_fn(path).map_err(|e| {
        CoordError::policy_denied(format!(
            "executable_path exists, but the OS could not resolve its canonical path ({e}); check the drive connection or volume mount"
        ))
    })?;
    if is_forbidden_executable(&canon) {
        return Err(CoordError::policy_denied(
            "canonical executable target is a forbidden shell or script",
        ));
    }
    Ok(canon)
}

fn canonical_existing_dir(path: &Path) -> Result<PathBuf, CoordError> {
    canonical_existing_dir_with(path, |p| fs::canonicalize(p))
}

/// Validates that `path` is an existing directory and resolves its canonical path via
/// `canonicalize_fn`. Distinguishes missing paths (`NotFound`) from existing paths whose canonical
/// form the OS cannot resolve (`PolicyDenied` with the OS reason and a drive-connection hint).
/// Never falls back to an uncanonicalized path.
pub fn canonical_existing_dir_with<F>(
    path: &Path,
    canonicalize_fn: F,
) -> Result<PathBuf, CoordError>
where
    F: FnOnce(&Path) -> std::io::Result<PathBuf>,
{
    if !path.is_absolute() {
        return Err(CoordError::policy_denied(
            "working_dir must be an absolute path",
        ));
    }
    let meta = fs::metadata(path).map_err(|e| {
        if e.kind() == std::io::ErrorKind::NotFound {
            CoordError::new(
                CoordErrorCode::NotFound,
                false,
                "working_dir does not exist",
            )
        } else {
            CoordError::policy_denied(format!(
                "cannot inspect working_dir ({e}); check the drive connection or volume mount"
            ))
        }
    })?;
    if !meta.is_dir() {
        return Err(CoordError::policy_denied(
            "working_dir must be an existing directory",
        ));
    }
    let canon = canonicalize_fn(path).map_err(|e| {
        CoordError::policy_denied(format!(
            "working_dir exists, but the OS could not resolve its canonical path ({e}); check the drive connection or volume mount"
        ))
    })?;
    if !canon.is_dir() {
        return Err(CoordError::policy_denied(
            "working_dir must be an existing directory",
        ));
    }
    Ok(canon)
}

pub fn file_sha256_hex_with_cancel(
    path: &Path,
    cancel: Option<&AtomicBool>,
    on_chunk: Option<&dyn Fn(usize)>,
) -> Result<String, CoordError> {
    sha256_file_hex_cancellable(path, cancel, on_chunk).map_err(|e| match e {
        StreamHashError::Cancelled => {
            CoordError::new(CoordErrorCode::Conflict, false, "hash cancelled")
        }
        StreamHashError::Io(io_err) => {
            CoordError::storage_unavailable(format!("failed to read file for digest: {io_err}"))
        }
    })
}

fn random_id(prefix: &str) -> String {
    let bytes = random_bytes::<8>().unwrap_or([0u8; 8]);
    format!("{prefix}-{}", hex_encode(&bytes))
}

/// Import an adapter manifest into private daemon storage (outside any project directory).
/// Rejects ID collisions, reserved built-in driver names, and invalid manifests.
pub fn import_adapter(
    store: &SqliteStore,
    state_dir: &Path,
    manifest_raw_json: &str,
    source_label: &str,
    now_utc_ms: i64,
) -> Result<ImportedAdapterRecord, CoordError> {
    let manifest = parse_manifest_str(manifest_raw_json).map_err(|e| {
        CoordError::new(
            CoordErrorCode::InvalidInput,
            false,
            format!("invalid adapter manifest: {}", e.message),
        )
    })?;
    if RESERVED_DRIVER_IDS.contains(&manifest.id.as_str()) {
        return Err(CoordError::policy_denied(
            "cannot override reserved built-in driver id",
        ));
    }
    let existing = store::get_imported_adapter(store, &manifest.id)
        .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
    if existing.is_some() {
        return Err(CoordError::new(
            CoordErrorCode::Conflict,
            false,
            format!(
                "adapter id '{}' is already imported; silent replacement is forbidden",
                manifest.id
            ),
        ));
    }

    let manifest_digest = sha256_hex(manifest_raw_json.as_bytes());
    let manifests_dir = ensure_private_subdir(state_dir, "manifests")
        .map_err(|e| CoordError::storage_unavailable(format!("manifest storage dir error: {e}")))?;
    let copy_path = manifests_dir.join(format!("{}.json", manifest.id));
    // SQLite already confirmed no imported_adapters row exists for `manifest.id`.
    // Remove/overwrite any orphan manifest file left behind by a prior crash or failed DB write
    // so an adapter ID can never be permanently bricked.
    if copy_path.exists() {
        let _ = fs::remove_file(&copy_path);
    }
    write_owner_only_file(&copy_path, manifest_raw_json.as_bytes(), true).map_err(|e| {
        CoordError::storage_unavailable(format!("failed to save manifest copy: {e}"))
    })?;

    let row = ImportedAdapterRow {
        adapter_id: manifest.id.clone(),
        manifest_digest,
        source_label: if source_label.trim().is_empty() {
            "imported".to_owned()
        } else {
            source_label.trim().to_owned()
        },
        manifest_copy_path: copy_path.to_string_lossy().into_owned(),
        manifest_json: manifest_raw_json.to_owned(),
        imported_at_utc_ms: now_utc_ms,
    };
    if let Err(err) = store::insert_imported_adapter(store, &row) {
        let _ = fs::remove_file(&copy_path);
        return Err(CoordError::storage_unavailable(format!(
            "failed to persist imported adapter: {err}"
        )));
    }
    ImportedAdapterRecord::from_row(&row)
}

/// Explicitly record operator trust bound to manifest digest, absolute executable path + SHA-256,
/// absolute working directory, and permission scope.
pub fn grant_trust(
    store: &SqliteStore,
    adapter_id: &str,
    manifest_digest: &str,
    executable_path: &Path,
    working_dir: &Path,
    permission_scope: PermissionScope,
    now_utc_ms: i64,
) -> Result<TrustGrantRecord, CoordError> {
    let resolved = resolve_adapter(store, adapter_id)?;
    if resolved.manifest_digest != manifest_digest {
        return Err(CoordError::policy_denied(
            "manifest digest mismatch; re-review the adapter definition before trusting",
        ));
    }
    let hashed = hash_trust_bindings(
        executable_path,
        working_dir,
        resolved.manifest_copy_path.as_deref(),
        None,
        None,
    )?;
    finalize_grant_trust(
        store,
        adapter_id,
        manifest_digest,
        permission_scope,
        &hashed,
        now_utc_ms,
    )
}

pub fn revoke_trust(store: &SqliteStore, grant_id: &str) -> Result<bool, CoordError> {
    store::set_trust_grant_revoked(store, grant_id, true)
        .map_err(|e| CoordError::storage_unavailable(e.to_string()))
}

/// Re-verify every trust binding before spawning any child process.
/// Any mismatch (manifest, executable path/bytes, working_dir, scope, revocation) rejects launch.
pub fn verify_trust_before_launch(
    store: &SqliteStore,
    grant_id: &str,
    expected_adapter_id: &str,
    expected_working_dir: &Path,
    expected_scope: PermissionScope,
) -> Result<VerifiedLaunchTarget, CoordError> {
    let (grant, resolved) =
        read_trust_grant_for_verification(store, grant_id, expected_adapter_id, expected_scope)?;
    let hashed = hash_trust_bindings(
        Path::new(&grant.executable_path),
        expected_working_dir,
        resolved.manifest_copy_path.as_deref(),
        None,
        None,
    )?;
    finalize_verify_trust(
        store,
        grant_id,
        expected_adapter_id,
        expected_working_dir,
        expected_scope,
        &hashed,
    )
}

/// Create version 1 of a keyless immutable profile bound to an imported or built-in adapter.
pub fn create_profile(
    store: &SqliteStore,
    profile_id: &str,
    adapter_id: &str,
    label: &str,
    raw_options: &BTreeMap<String, String>,
    now_utc_ms: i64,
) -> Result<ProfileRecord, CoordError> {
    create_profile_with_timeout(
        store,
        profile_id,
        adapter_id,
        label,
        raw_options,
        None,
        now_utc_ms,
    )
}

/// Create version 1 of a keyless immutable profile with an optional turn timeout limit.
pub fn create_profile_with_timeout(
    store: &SqliteStore,
    profile_id: &str,
    adapter_id: &str,
    label: &str,
    raw_options: &BTreeMap<String, String>,
    turn_timeout_secs: Option<u64>,
    now_utc_ms: i64,
) -> Result<ProfileRecord, CoordError> {
    validate_profile_id(profile_id)?;
    let existing = store::max_profile_version(store, profile_id)
        .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
    if existing.is_some() {
        return Err(CoordError::new(
            CoordErrorCode::Conflict,
            false,
            format!(
                "profile '{profile_id}' already exists; use update_profile to create a new version"
            ),
        ));
    }
    let resolved = resolve_adapter(store, adapter_id)?;
    let options = normalize_options(raw_options)?;
    let resolved_timeout =
        resolve_profile_turn_timeout(resolved.manifest.driver, turn_timeout_secs, None)?;
    // Validate strictly with existing plan_launch (zero spawns).
    let _ = plan_launch(&resolved.manifest, &options, None, &[]).map_err(|e| {
        CoordError::new(
            CoordErrorCode::InvalidInput,
            false,
            format!("invalid profile option: {}", e.message),
        )
    })?;
    let options_json = serde_json::to_string(&options)
        .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
    let row = ProfileRow {
        profile_id: profile_id.to_owned(),
        version: 1,
        adapter_id: adapter_id.to_owned(),
        label: if label.trim().is_empty() {
            profile_id.to_owned()
        } else {
            label.trim().to_owned()
        },
        options_json,
        created_at_utc_ms: now_utc_ms,
        turn_timeout_secs: resolved_timeout,
    };
    store::insert_profile(store, &row)
        .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
    ProfileRecord::from_row(row)
}

/// Create a new immutable version of an existing profile. Existing sessions stay pinned to their version.
pub fn update_profile(
    store: &SqliteStore,
    profile_id: &str,
    adapter_id: &str,
    label: &str,
    raw_options: &BTreeMap<String, String>,
    now_utc_ms: i64,
) -> Result<ProfileRecord, CoordError> {
    update_profile_with_timeout(
        store,
        profile_id,
        adapter_id,
        label,
        raw_options,
        None,
        now_utc_ms,
    )
}

/// Create a new immutable version of an existing profile with an optional turn timeout limit.
pub fn update_profile_with_timeout(
    store: &SqliteStore,
    profile_id: &str,
    adapter_id: &str,
    label: &str,
    raw_options: &BTreeMap<String, String>,
    turn_timeout_secs: Option<u64>,
    now_utc_ms: i64,
) -> Result<ProfileRecord, CoordError> {
    validate_profile_id(profile_id)?;
    let max_v = store::max_profile_version(store, profile_id)
        .map_err(|e| CoordError::storage_unavailable(e.to_string()))?
        .ok_or_else(|| CoordError::not_found(format!("profile '{profile_id}' does not exist")))?;
    let prev_timeout = store::get_profile(store, profile_id, max_v)
        .map_err(|e| CoordError::storage_unavailable(e.to_string()))?
        .and_then(|r| r.turn_timeout_secs);
    let resolved = resolve_adapter(store, adapter_id)?;
    let options = normalize_options(raw_options)?;
    let resolved_timeout =
        resolve_profile_turn_timeout(resolved.manifest.driver, turn_timeout_secs, prev_timeout)?;
    let _ = plan_launch(&resolved.manifest, &options, None, &[]).map_err(|e| {
        CoordError::new(
            CoordErrorCode::InvalidInput,
            false,
            format!("invalid profile option: {}", e.message),
        )
    })?;
    let options_json = serde_json::to_string(&options)
        .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
    let row = ProfileRow {
        profile_id: profile_id.to_owned(),
        version: max_v + 1,
        adapter_id: adapter_id.to_owned(),
        label: if label.trim().is_empty() {
            profile_id.to_owned()
        } else {
            label.trim().to_owned()
        },
        options_json,
        created_at_utc_ms: now_utc_ms,
        turn_timeout_secs: resolved_timeout,
    };
    store::insert_profile(store, &row)
        .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
    ProfileRecord::from_row(row)
}

/// A built-in driver must not get more access than the operator's trust grant covers.
pub fn check_option_scope(
    adapter_id: &str,
    options: &BTreeMap<String, String>,
    scope: PermissionScope,
) -> Result<(), CoordError> {
    if adapter_id == CODEX_ADAPTER_ID
        && scope == PermissionScope::ReadOnly
        && options.get("sandbox").is_some_and(|s| s != "read-only")
    {
        return Err(CoordError::policy_denied(
            "Codex sandbox 'workspace-write' needs a trust grant with the workspace_write scope",
        ));
    }
    Ok(())
}

/// Build a launch preview solely through `plan_launch` without spawning any program.
#[allow(clippy::too_many_arguments)]
pub fn preview_plan(
    store: &SqliteStore,
    adapter_id: &str,
    options: &BTreeMap<String, String>,
    working_dir: Option<&Path>,
    permission_scope: PermissionScope,
    trust_grant_id: Option<&str>,
    resume: Option<(&ResumeContext, &SessionScope)>,
) -> Result<PlanPreview, CoordError> {
    let pre = match (trust_grant_id, working_dir) {
        (Some(gid), Some(wd)) => {
            match verify_trust_before_launch(store, gid, adapter_id, wd, permission_scope) {
                Ok(verified) => Some(Ok(verified.executable_path.to_string_lossy().into_owned())),
                Err(err) => Some(Err(err.message)),
            }
        }
        _ => None,
    };
    finalize_preview_plan(
        store,
        adapter_id,
        options,
        working_dir,
        permission_scope,
        pre,
        resume,
    )
}

#[allow(clippy::too_many_arguments)]
pub fn finalize_preview_plan(
    store: &SqliteStore,
    adapter_id: &str,
    options: &BTreeMap<String, String>,
    working_dir: Option<&Path>,
    permission_scope: PermissionScope,
    trust_outcome: Option<Result<String, String>>,
    resume: Option<(&ResumeContext, &SessionScope)>,
) -> Result<PlanPreview, CoordError> {
    let resolved = resolve_adapter(store, adapter_id)?;
    let normalized = normalize_options(options)?;
    check_option_scope(adapter_id, &normalized, permission_scope)?;
    let plan = plan_launch(&resolved.manifest, &normalized, resume, &[]).map_err(|e| {
        CoordError::new(
            CoordErrorCode::InvalidInput,
            false,
            format!("plan error: {}", e.message),
        )
    })?;

    let (trusted, trust_message, exe_path) = match trust_outcome {
        Some(Ok(exe)) => (true, "verified".to_owned(), Some(exe)),
        Some(Err(msg)) => (false, msg, None),
        None => (
            false,
            "explicit trust grant required before launching".to_owned(),
            None,
        ),
    };

    let unsupported_reason = if resolved.manifest.driver == DriverKind::Terminal {
        Some(
            "PTY hosting is not available in P2-01C (deferred to P2-01C2); use Attach to connect via MCP."
                .to_owned(),
        )
    } else {
        None
    };

    Ok(PlanPreview {
        adapter_id: resolved.manifest.id,
        adapter_label: resolved.manifest.label,
        driver: resolved.manifest.driver,
        manifest_digest: resolved.manifest_digest,
        manifest_source: resolved.source_label,
        executable_path: exe_path,
        working_dir: working_dir.map(|p| p.to_string_lossy().into_owned()),
        permission_scope: permission_scope.as_str().to_owned(),
        trusted,
        trust_message,
        supports_resume: resolved.manifest.resume.is_some(),
        unsupported_reason,
        plan,
    })
}

/// Read a manifest JSON file from disk (bounded to 256 KiB) and import it via `import_adapter`.
pub fn import_adapter_from_path(
    store: &SqliteStore,
    state_dir: &Path,
    manifest_path: &Path,
    source_label: Option<&str>,
    now_utc_ms: i64,
) -> Result<ImportedAdapterRecord, CoordError> {
    let meta = fs::metadata(manifest_path).map_err(|e| {
        CoordError::new(
            CoordErrorCode::InvalidInput,
            false,
            format!(
                "cannot read manifest path '{}': {e}",
                manifest_path.display()
            ),
        )
    })?;
    if !meta.is_file() {
        return Err(CoordError::new(
            CoordErrorCode::InvalidInput,
            false,
            "manifest path must be a regular file",
        ));
    }
    if meta.len() > 256 * 1024 {
        return Err(CoordError::new(
            CoordErrorCode::InvalidInput,
            false,
            "manifest file exceeds 256 KiB limit",
        ));
    }
    let raw = fs::read_to_string(manifest_path).map_err(|e| {
        CoordError::new(
            CoordErrorCode::InvalidInput,
            false,
            format!("failed to read manifest file as UTF-8: {e}"),
        )
    })?;
    let fallback_label = manifest_path.to_string_lossy();
    let label = source_label
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(fallback_label.as_ref());
    import_adapter(store, state_dir, &raw, label, now_utc_ms)
}

#[derive(Debug, Clone, Serialize)]
pub struct TrustInspection {
    pub adapter_id: String,
    pub manifest_digest: String,
    pub executable_path: String,
    pub executable_sha256: String,
    pub working_dir: String,
    pub permission_scope: PermissionScope,
    pub driver: String,
    pub source_label: String,
}

/// Inspect and hash a candidate trust target inside the daemon without spawning any process.
pub fn inspect_trust_target(
    store: &SqliteStore,
    adapter_id: &str,
    executable_path: &Path,
    working_dir: &Path,
    permission_scope: PermissionScope,
) -> Result<TrustInspection, CoordError> {
    let resolved = resolve_adapter(store, adapter_id)?;
    let canon_exe = canonical_existing_file(executable_path)?;
    if is_forbidden_executable(&canon_exe) {
        return Err(CoordError::policy_denied(
            "shell scripts and batch files (.bat/.cmd/.sh) are forbidden",
        ));
    }
    let hashed = hash_trust_bindings(&canon_exe, working_dir, None, None, None)?;
    Ok(TrustInspection {
        adapter_id: resolved.adapter_id,
        manifest_digest: resolved.manifest_digest,
        executable_path: hashed.canon_exe.to_string_lossy().into_owned(),
        executable_sha256: hashed.exe_sha256,
        working_dir: hashed.canon_wd.to_string_lossy().into_owned(),
        permission_scope,
        driver: resolved.manifest.driver.as_str().to_owned(),
        source_label: resolved.source_label,
    })
}

#[cfg(test)]
mod digest_tests {
    use super::*;
    use std::cell::Cell;

    #[test]
    fn large_program_is_read_again_only_after_it_changes() {
        let dir = std::env::temp_dir().join(random_id("bl-digest"));
        fs::create_dir(&dir).unwrap();
        let path = dir.join("program");
        let write = |byte: u8| fs::write(&path, vec![byte; REUSE_DIGEST_FROM_BYTES as usize]);
        let reads = Cell::new(0);
        let digest = || {
            reads.set(0);
            program_digest(&path, None, Some(&|_| reads.set(reads.get() + 1))).unwrap()
        };
        write(1).unwrap();
        let first = digest();
        assert!(reads.get() > 0);
        assert_eq!(digest(), first);
        assert_eq!(reads.get(), 0, "the file did not change");
        std::thread::sleep(std::time::Duration::from_millis(50));
        write(2).unwrap();
        assert_ne!(digest(), first, "same size, new content");
        fs::remove_dir_all(&dir).unwrap();
    }
}
