use crate::storage::SqliteStore;
use anyhow::{Context, Result};
use rusqlite::{OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TurnState {
    Queued,
    Prepared,
    MayHaveBeenSent,
    Completed,
    Failed,
    Cancelled,
    Indeterminate,
}

impl TurnState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Queued => "queued",
            Self::Prepared => "prepared",
            Self::MayHaveBeenSent => "may_have_been_sent",
            Self::Completed => "completed",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
            Self::Indeterminate => "indeterminate",
        }
    }

    pub fn from_db(s: &str) -> Self {
        match s {
            "queued" => Self::Queued,
            "prepared" => Self::Prepared,
            "may_have_been_sent" => Self::MayHaveBeenSent,
            "completed" => Self::Completed,
            "failed" => Self::Failed,
            "cancelled" => Self::Cancelled,
            _ => Self::Indeterminate,
        }
    }

    pub fn is_terminal(self) -> bool {
        matches!(
            self,
            Self::Completed | Self::Failed | Self::Cancelled | Self::Indeterminate
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ImportedAdapterRow {
    pub adapter_id: String,
    pub manifest_digest: String,
    pub source_label: String,
    pub manifest_copy_path: String,
    pub manifest_json: String,
    pub imported_at_utc_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TrustGrantRow {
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

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProfileRow {
    pub profile_id: String,
    pub version: u64,
    pub adapter_id: String,
    pub label: String,
    pub options_json: String,
    pub created_at_utc_ms: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_timeout_secs: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ManagedSessionRecord {
    pub session_id: String,
    pub project_id: String,
    pub label: String,
    pub kind: String,
    pub adapter_id: Option<String>,
    pub profile_id: Option<String>,
    pub profile_version: Option<u64>,
    pub trust_grant_id: Option<String>,
    pub working_dir: Option<String>,
    pub requested_model: Option<String>,
    pub confirmed_model: Option<String>,
    pub native_session_id: Option<String>,
    pub status: String,
    pub metadata: Value,
    pub created_at_utc_ms: i64,
    pub updated_at_utc_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ManagedTurnRecord {
    pub turn_id: String,
    pub session_id: String,
    pub turn_seq: u64,
    pub instance_id: String,
    pub client_msg_id: String,
    pub payload_digest: String,
    pub prompt_text: String,
    pub state: TurnState,
    pub final_text: Option<String>,
    pub native_session_id: Option<String>,
    pub error_json: Option<String>,
    pub exit_code: Option<i32>,
    pub process_tree_confirmed: bool,
    pub created_at_utc_ms: i64,
    pub updated_at_utc_ms: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage_json: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorktreeSnapshotRecord {
    pub snapshot_id: String,
    pub session_id: String,
    pub turn_id: Option<String>,
    pub seq: u64,
    pub trigger: String,
    pub process_tree_confirmed: bool,
    pub base_commit: String,
    pub tree_oid: String,
    pub commit_oid: String,
    pub ref_name: String,
    pub file_count: i64,
    pub total_bytes: i64,
    pub excluded_truncated: bool,
    pub excluded_paths_json: String,
    pub created_at_utc_ms: i64,
}

fn map_worktree_snapshot(r: &rusqlite::Row<'_>) -> rusqlite::Result<WorktreeSnapshotRecord> {
    Ok(WorktreeSnapshotRecord {
        snapshot_id: r.get(0)?,
        session_id: r.get(1)?,
        turn_id: r.get(2)?,
        seq: r.get::<_, i64>(3)? as u64,
        trigger: r.get(4)?,
        process_tree_confirmed: r.get::<_, i64>(5)? != 0,
        base_commit: r.get(6)?,
        tree_oid: r.get(7)?,
        commit_oid: r.get(8)?,
        ref_name: r.get(9)?,
        file_count: r.get(10)?,
        total_bytes: r.get(11)?,
        excluded_truncated: r.get::<_, i64>(12)? != 0,
        excluded_paths_json: r.get(13)?,
        created_at_utc_ms: r.get(14)?,
    })
}

const WORKTREE_SNAPSHOT_COLS: &str = "snapshot_id, session_id, turn_id, seq, trigger, process_tree_confirmed, base_commit, tree_oid, commit_oid, ref_name, file_count, total_bytes, excluded_truncated, excluded_paths_json, created_at_utc_ms";

pub fn insert_worktree_snapshot_on_conn(
    conn: &rusqlite::Connection,
    row: &WorktreeSnapshotRecord,
) -> Result<()> {
    conn.execute(
        "INSERT INTO worktree_snapshots          (snapshot_id, session_id, turn_id, seq, trigger, process_tree_confirmed, base_commit, tree_oid, commit_oid, ref_name, file_count, total_bytes, excluded_truncated, excluded_paths_json, created_at_utc_ms)          VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15)",
        params![
            row.snapshot_id,
            row.session_id,
            row.turn_id,
            row.seq as i64,
            row.trigger,
            i64::from(row.process_tree_confirmed),
            row.base_commit,
            row.tree_oid,
            row.commit_oid,
            row.ref_name,
            row.file_count,
            row.total_bytes,
            row.excluded_truncated as i64,
            row.excluded_paths_json,
            row.created_at_utc_ms,
        ],
    )?;
    Ok(())
}

pub fn list_worktree_snapshots_on_conn(
    conn: &rusqlite::Connection,
    session_id: &str,
) -> Result<Vec<WorktreeSnapshotRecord>> {
    let sql = format!(
        "SELECT {WORKTREE_SNAPSHOT_COLS} FROM worktree_snapshots WHERE session_id = ?1 ORDER BY seq ASC"
    );
    let mut stmt = conn.prepare(&sql)?;
    let rows = stmt.query_map(params![session_id], map_worktree_snapshot)?;
    let mut out = Vec::new();
    for r in rows {
        out.push(r?);
    }
    Ok(out)
}

pub fn list_all_worktree_snapshots_on_conn(
    conn: &rusqlite::Connection,
) -> Result<Vec<WorktreeSnapshotRecord>> {
    let sql = format!(
        "SELECT {WORKTREE_SNAPSHOT_COLS} FROM worktree_snapshots ORDER BY session_id ASC, seq ASC"
    );
    let mut stmt = conn.prepare(&sql)?;
    let rows = stmt.query_map([], map_worktree_snapshot)?;
    let mut out = Vec::new();
    for r in rows {
        out.push(r?);
    }
    Ok(out)
}

pub fn get_worktree_snapshot_on_conn(
    conn: &rusqlite::Connection,
    snapshot_id: &str,
) -> Result<Option<WorktreeSnapshotRecord>> {
    let sql =
        format!("SELECT {WORKTREE_SNAPSHOT_COLS} FROM worktree_snapshots WHERE snapshot_id = ?1");
    conn.query_row(&sql, params![snapshot_id], map_worktree_snapshot)
        .optional()
        .map_err(Into::into)
}

pub fn latest_worktree_snapshot_on_conn(
    conn: &rusqlite::Connection,
    session_id: &str,
) -> Result<Option<WorktreeSnapshotRecord>> {
    let sql = format!(
        "SELECT {WORKTREE_SNAPSHOT_COLS} FROM worktree_snapshots WHERE session_id = ?1 ORDER BY seq DESC LIMIT 1"
    );
    conn.query_row(&sql, params![session_id], map_worktree_snapshot)
        .optional()
        .map_err(Into::into)
}

pub fn next_worktree_snapshot_seq_on_conn(
    conn: &rusqlite::Connection,
    session_id: &str,
) -> Result<u64> {
    let max_seq: Option<i64> = conn.query_row(
        "SELECT MAX(seq) FROM worktree_snapshots WHERE session_id = ?1",
        params![session_id],
        |r| r.get(0),
    )?;
    Ok(max_seq.unwrap_or(0) as u64 + 1)
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ManagedEventRecord {
    pub event_seq: u64,
    pub session_id: Option<String>,
    pub turn_id: Option<String>,
    pub kind: String,
    pub payload: Value,
    pub created_at_utc_ms: i64,
}

pub fn insert_imported_adapter(store: &SqliteStore, row: &ImportedAdapterRow) -> Result<()> {
    store.conn().execute(
        "INSERT INTO imported_adapters \
         (adapter_id, manifest_digest, source_label, manifest_copy_path, manifest_json, imported_at_utc_ms) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
        params![
            row.adapter_id,
            row.manifest_digest,
            row.source_label,
            row.manifest_copy_path,
            row.manifest_json,
            row.imported_at_utc_ms,
        ],
    )?;
    Ok(())
}

pub fn get_imported_adapter(
    store: &SqliteStore,
    adapter_id: &str,
) -> Result<Option<ImportedAdapterRow>> {
    store
        .conn()
        .query_row(
            "SELECT adapter_id, manifest_digest, source_label, manifest_copy_path, manifest_json, imported_at_utc_ms \
             FROM imported_adapters WHERE adapter_id = ?1",
            params![adapter_id],
            |r| {
                Ok(ImportedAdapterRow {
                    adapter_id: r.get(0)?,
                    manifest_digest: r.get(1)?,
                    source_label: r.get(2)?,
                    manifest_copy_path: r.get(3)?,
                    manifest_json: r.get(4)?,
                    imported_at_utc_ms: r.get(5)?,
                })
            },
        )
        .optional()
        .context("query imported_adapter")
}

pub fn list_imported_adapters(store: &SqliteStore) -> Result<Vec<ImportedAdapterRow>> {
    let mut stmt = store.conn().prepare(
        "SELECT adapter_id, manifest_digest, source_label, manifest_copy_path, manifest_json, imported_at_utc_ms \
         FROM imported_adapters ORDER BY adapter_id ASC",
    )?;
    let rows = stmt.query_map([], |r| {
        Ok(ImportedAdapterRow {
            adapter_id: r.get(0)?,
            manifest_digest: r.get(1)?,
            source_label: r.get(2)?,
            manifest_copy_path: r.get(3)?,
            manifest_json: r.get(4)?,
            imported_at_utc_ms: r.get(5)?,
        })
    })?;
    let mut out = Vec::new();
    for r in rows {
        out.push(r?);
    }
    Ok(out)
}

pub fn insert_trust_grant(store: &SqliteStore, row: &TrustGrantRow) -> Result<()> {
    store.conn().execute(
        "INSERT INTO adapter_trust_grants \
         (grant_id, adapter_id, manifest_digest, executable_path, executable_sha256, working_dir, permission_scope, granted_at_utc_ms, revoked) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
        params![
            row.grant_id,
            row.adapter_id,
            row.manifest_digest,
            row.executable_path,
            row.executable_sha256,
            row.working_dir,
            row.permission_scope,
            row.granted_at_utc_ms,
            i64::from(row.revoked),
        ],
    )?;
    Ok(())
}

pub fn get_trust_grant(store: &SqliteStore, grant_id: &str) -> Result<Option<TrustGrantRow>> {
    store
        .conn()
        .query_row(
            "SELECT grant_id, adapter_id, manifest_digest, executable_path, executable_sha256, working_dir, permission_scope, granted_at_utc_ms, revoked \
             FROM adapter_trust_grants WHERE grant_id = ?1",
            params![grant_id],
            |r| {
                Ok(TrustGrantRow {
                    grant_id: r.get(0)?,
                    adapter_id: r.get(1)?,
                    manifest_digest: r.get(2)?,
                    executable_path: r.get(3)?,
                    executable_sha256: r.get(4)?,
                    working_dir: r.get(5)?,
                    permission_scope: r.get(6)?,
                    granted_at_utc_ms: r.get(7)?,
                    revoked: r.get::<_, i64>(8)? != 0,
                })
            },
        )
        .optional()
        .context("query trust grant")
}

pub fn list_trust_grants(store: &SqliteStore) -> Result<Vec<TrustGrantRow>> {
    let mut stmt = store.conn().prepare(
        "SELECT grant_id, adapter_id, manifest_digest, executable_path, executable_sha256, working_dir, permission_scope, granted_at_utc_ms, revoked \
         FROM adapter_trust_grants ORDER BY granted_at_utc_ms ASC, grant_id ASC",
    )?;
    let rows = stmt.query_map([], |r| {
        Ok(TrustGrantRow {
            grant_id: r.get(0)?,
            adapter_id: r.get(1)?,
            manifest_digest: r.get(2)?,
            executable_path: r.get(3)?,
            executable_sha256: r.get(4)?,
            working_dir: r.get(5)?,
            permission_scope: r.get(6)?,
            granted_at_utc_ms: r.get(7)?,
            revoked: r.get::<_, i64>(8)? != 0,
        })
    })?;
    let mut out = Vec::new();
    for r in rows {
        out.push(r?);
    }
    Ok(out)
}

pub fn set_trust_grant_revoked(store: &SqliteStore, grant_id: &str, revoked: bool) -> Result<bool> {
    let changed = store.conn().execute(
        "UPDATE adapter_trust_grants SET revoked = ?1 WHERE grant_id = ?2",
        params![i64::from(revoked), grant_id],
    )?;
    Ok(changed > 0)
}

pub fn insert_profile(store: &SqliteStore, row: &ProfileRow) -> Result<()> {
    store.conn().execute(
        "INSERT INTO adapter_profiles \
         (profile_id, version, adapter_id, label, options_json, created_at_utc_ms, turn_timeout_secs) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
        params![
            row.profile_id,
            row.version as i64,
            row.adapter_id,
            row.label,
            row.options_json,
            row.created_at_utc_ms,
            row.turn_timeout_secs.map(|v| v as i64),
        ],
    )?;
    Ok(())
}

pub fn get_profile(
    store: &SqliteStore,
    profile_id: &str,
    version: u64,
) -> Result<Option<ProfileRow>> {
    store
        .conn()
        .query_row(
            "SELECT profile_id, version, adapter_id, label, options_json, created_at_utc_ms, turn_timeout_secs \
             FROM adapter_profiles WHERE profile_id = ?1 AND version = ?2",
            params![profile_id, version as i64],
            |r| {
                Ok(ProfileRow {
                    profile_id: r.get(0)?,
                    version: r.get::<_, i64>(1)? as u64,
                    adapter_id: r.get(2)?,
                    label: r.get(3)?,
                    options_json: r.get(4)?,
                    created_at_utc_ms: r.get(5)?,
                    turn_timeout_secs: r.get::<_, Option<i64>>(6)?.map(|v| v as u64),
                })
            },
        )
        .optional()
        .context("query profile")
}

pub fn max_profile_version(store: &SqliteStore, profile_id: &str) -> Result<Option<u64>> {
    store
        .conn()
        .query_row(
            "SELECT MAX(version) FROM adapter_profiles WHERE profile_id = ?1",
            params![profile_id],
            |r| r.get::<_, Option<i64>>(0),
        )
        .map(|opt| opt.map(|v| v as u64))
        .context("query max profile version")
}

pub fn list_profiles(store: &SqliteStore) -> Result<Vec<ProfileRow>> {
    let mut stmt = store.conn().prepare(
        "SELECT profile_id, version, adapter_id, label, options_json, created_at_utc_ms, turn_timeout_secs \
         FROM adapter_profiles ORDER BY profile_id ASC, version ASC",
    )?;
    let rows = stmt.query_map([], |r| {
        Ok(ProfileRow {
            profile_id: r.get(0)?,
            version: r.get::<_, i64>(1)? as u64,
            adapter_id: r.get(2)?,
            label: r.get(3)?,
            options_json: r.get(4)?,
            created_at_utc_ms: r.get(5)?,
            turn_timeout_secs: r.get::<_, Option<i64>>(6)?.map(|v| v as u64),
        })
    })?;
    let mut out = Vec::new();
    for r in rows {
        out.push(r?);
    }
    Ok(out)
}

pub fn upsert_managed_session(store: &SqliteStore, row: &ManagedSessionRecord) -> Result<()> {
    let json_str = serde_json::to_string(&row.metadata)?;
    store.conn().execute(
        "INSERT INTO managed_sessions \
         (session_id, project_id, label, kind, adapter_id, profile_id, profile_version, \
          trust_grant_id, working_dir, requested_model, confirmed_model, native_session_id, \
          status, json, created_at_utc_ms, updated_at_utc_ms) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16) \
         ON CONFLICT(session_id) DO UPDATE SET \
          label = excluded.label, \
          confirmed_model = excluded.confirmed_model, \
          native_session_id = excluded.native_session_id, \
          status = excluded.status, \
          json = excluded.json, \
          updated_at_utc_ms = excluded.updated_at_utc_ms",
        params![
            row.session_id,
            row.project_id,
            row.label,
            row.kind,
            row.adapter_id,
            row.profile_id,
            row.profile_version.map(|v| v as i64),
            row.trust_grant_id,
            row.working_dir,
            row.requested_model,
            row.confirmed_model,
            row.native_session_id,
            row.status,
            json_str,
            row.created_at_utc_ms,
            row.updated_at_utc_ms,
        ],
    )?;
    Ok(())
}

pub fn get_managed_session(
    store: &SqliteStore,
    session_id: &str,
) -> Result<Option<ManagedSessionRecord>> {
    store
        .conn()
        .query_row(
            "SELECT session_id, project_id, label, kind, adapter_id, profile_id, profile_version, \
                    trust_grant_id, working_dir, requested_model, confirmed_model, native_session_id, \
                    status, json, created_at_utc_ms, updated_at_utc_ms \
             FROM managed_sessions WHERE session_id = ?1",
            params![session_id],
            |r| {
                let raw_json: String = r.get(13)?;
                let metadata: Value = serde_json::from_str(&raw_json).unwrap_or(Value::Null);
                Ok(ManagedSessionRecord {
                    session_id: r.get(0)?,
                    project_id: r.get(1)?,
                    label: r.get(2)?,
                    kind: r.get(3)?,
                    adapter_id: r.get(4)?,
                    profile_id: r.get(5)?,
                    profile_version: r.get::<_, Option<i64>>(6)?.map(|v| v as u64),
                    trust_grant_id: r.get(7)?,
                    working_dir: r.get(8)?,
                    requested_model: r.get(9)?,
                    confirmed_model: r.get(10)?,
                    native_session_id: r.get(11)?,
                    status: r.get(12)?,
                    metadata,
                    created_at_utc_ms: r.get(14)?,
                    updated_at_utc_ms: r.get(15)?,
                })
            },
        )
        .optional()
        .context("query managed_session")
}

pub fn list_managed_sessions(store: &SqliteStore) -> Result<Vec<ManagedSessionRecord>> {
    let mut stmt = store.conn().prepare(
        "SELECT session_id, project_id, label, kind, adapter_id, profile_id, profile_version, \
                trust_grant_id, working_dir, requested_model, confirmed_model, native_session_id, \
                status, json, created_at_utc_ms, updated_at_utc_ms \
         FROM managed_sessions ORDER BY created_at_utc_ms ASC, session_id ASC",
    )?;
    let rows = stmt.query_map([], |r| {
        let raw_json: String = r.get(13)?;
        let metadata: Value = serde_json::from_str(&raw_json).unwrap_or(Value::Null);
        Ok(ManagedSessionRecord {
            session_id: r.get(0)?,
            project_id: r.get(1)?,
            label: r.get(2)?,
            kind: r.get(3)?,
            adapter_id: r.get(4)?,
            profile_id: r.get(5)?,
            profile_version: r.get::<_, Option<i64>>(6)?.map(|v| v as u64),
            trust_grant_id: r.get(7)?,
            working_dir: r.get(8)?,
            requested_model: r.get(9)?,
            confirmed_model: r.get(10)?,
            native_session_id: r.get(11)?,
            status: r.get(12)?,
            metadata,
            created_at_utc_ms: r.get(14)?,
            updated_at_utc_ms: r.get(15)?,
        })
    })?;
    let mut out = Vec::new();
    for r in rows {
        out.push(r?);
    }
    Ok(out)
}

pub fn insert_managed_turn(store: &SqliteStore, row: &ManagedTurnRecord) -> Result<()> {
    store.conn().execute(
        "INSERT INTO managed_turns \
         (turn_id, session_id, turn_seq, instance_id, client_msg_id, payload_digest, prompt_text, \
          state, final_text, native_session_id, error_json, exit_code, process_tree_confirmed, \
          created_at_utc_ms, updated_at_utc_ms, usage_json) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16)",
        params![
            row.turn_id,
            row.session_id,
            row.turn_seq as i64,
            row.instance_id,
            row.client_msg_id,
            row.payload_digest,
            row.prompt_text,
            row.state.as_str(),
            row.final_text,
            row.native_session_id,
            row.error_json,
            row.exit_code,
            i64::from(row.process_tree_confirmed),
            row.created_at_utc_ms,
            row.updated_at_utc_ms,
            row.usage_json,
        ],
    )?;
    Ok(())
}

pub fn update_managed_turn(store: &SqliteStore, row: &ManagedTurnRecord) -> Result<()> {
    store.conn().execute(
        "UPDATE managed_turns SET \
          state = ?1, final_text = ?2, native_session_id = ?3, error_json = ?4, \
          exit_code = ?5, process_tree_confirmed = ?6, updated_at_utc_ms = ?7, usage_json = ?8 \
         WHERE turn_id = ?9",
        params![
            row.state.as_str(),
            row.final_text,
            row.native_session_id,
            row.error_json,
            row.exit_code,
            i64::from(row.process_tree_confirmed),
            row.updated_at_utc_ms,
            row.usage_json,
            row.turn_id,
        ],
    )?;
    Ok(())
}

fn map_turn(r: &rusqlite::Row<'_>) -> rusqlite::Result<ManagedTurnRecord> {
    let state_s: String = r.get(7)?;
    Ok(ManagedTurnRecord {
        turn_id: r.get(0)?,
        session_id: r.get(1)?,
        turn_seq: r.get::<_, i64>(2)? as u64,
        instance_id: r.get(3)?,
        client_msg_id: r.get(4)?,
        payload_digest: r.get(5)?,
        prompt_text: r.get(6)?,
        state: TurnState::from_db(&state_s),
        final_text: r.get(8)?,
        native_session_id: r.get(9)?,
        error_json: r.get(10)?,
        exit_code: r.get(11)?,
        process_tree_confirmed: r.get::<_, i64>(12)? != 0,
        created_at_utc_ms: r.get(13)?,
        updated_at_utc_ms: r.get(14)?,
        usage_json: r.get(15)?,
    })
}

pub fn get_managed_turn(store: &SqliteStore, turn_id: &str) -> Result<Option<ManagedTurnRecord>> {
    store
        .conn()
        .query_row(
            "SELECT turn_id, session_id, turn_seq, instance_id, client_msg_id, payload_digest, prompt_text, \
                    state, final_text, native_session_id, error_json, exit_code, process_tree_confirmed, \
                    created_at_utc_ms, updated_at_utc_ms, usage_json \
             FROM managed_turns WHERE turn_id = ?1",
            params![turn_id],
            map_turn,
        )
        .optional()
        .context("query managed_turn")
}

pub fn get_managed_turn_by_client_msg(
    store: &SqliteStore,
    session_id: &str,
    client_msg_id: &str,
) -> Result<Option<ManagedTurnRecord>> {
    store
        .conn()
        .query_row(
            "SELECT turn_id, session_id, turn_seq, instance_id, client_msg_id, payload_digest, prompt_text, \
                    state, final_text, native_session_id, error_json, exit_code, process_tree_confirmed, \
                    created_at_utc_ms, updated_at_utc_ms, usage_json \
             FROM managed_turns WHERE session_id = ?1 AND client_msg_id = ?2",
            params![session_id, client_msg_id],
            map_turn,
        )
        .optional()
        .context("query managed_turn by client_msg_id")
}

pub fn next_turn_seq(store: &SqliteStore, session_id: &str) -> Result<u64> {
    let max_seq: Option<i64> = store.conn().query_row(
        "SELECT MAX(turn_seq) FROM managed_turns WHERE session_id = ?1",
        params![session_id],
        |r| r.get(0),
    )?;
    Ok(max_seq.unwrap_or(0) as u64 + 1)
}

pub fn list_turns_for_session(
    store: &SqliteStore,
    session_id: &str,
) -> Result<Vec<ManagedTurnRecord>> {
    let mut stmt = store.conn().prepare(
        "SELECT turn_id, session_id, turn_seq, instance_id, client_msg_id, payload_digest, prompt_text, \
                state, final_text, native_session_id, error_json, exit_code, process_tree_confirmed, \
                created_at_utc_ms, updated_at_utc_ms, usage_json \
         FROM managed_turns WHERE session_id = ?1 ORDER BY turn_seq ASC",
    )?;
    let rows = stmt.query_map(params![session_id], map_turn)?;
    let mut out = Vec::new();
    for r in rows {
        out.push(r?);
    }
    Ok(out)
}

pub fn list_all_turns(store: &SqliteStore) -> Result<Vec<ManagedTurnRecord>> {
    let mut stmt = store.conn().prepare(
        "SELECT turn_id, session_id, turn_seq, instance_id, client_msg_id, payload_digest, prompt_text, \
                state, final_text, native_session_id, error_json, exit_code, process_tree_confirmed, \
                created_at_utc_ms, updated_at_utc_ms, usage_json \
         FROM managed_turns ORDER BY session_id ASC, turn_seq ASC",
    )?;
    let rows = stmt.query_map([], map_turn)?;
    let mut out = Vec::new();
    for r in rows {
        out.push(r?);
    }
    Ok(out)
}

pub fn append_managed_event(
    store: &SqliteStore,
    session_id: Option<&str>,
    turn_id: Option<&str>,
    kind: &str,
    payload: &Value,
    created_at_utc_ms: i64,
) -> Result<ManagedEventRecord> {
    let payload_json = serde_json::to_string(payload)?;
    store.conn().execute(
        "INSERT INTO managed_events (session_id, turn_id, kind, payload_json, created_at_utc_ms) \
         VALUES (?1, ?2, ?3, ?4, ?5)",
        params![session_id, turn_id, kind, payload_json, created_at_utc_ms],
    )?;
    let event_seq = store.conn().last_insert_rowid() as u64;
    Ok(ManagedEventRecord {
        event_seq,
        session_id: session_id.map(str::to_owned),
        turn_id: turn_id.map(str::to_owned),
        kind: kind.to_owned(),
        payload: payload.clone(),
        created_at_utc_ms,
    })
}

pub fn list_managed_events_since(
    store: &SqliteStore,
    after_seq: u64,
    limit: usize,
) -> Result<Vec<ManagedEventRecord>> {
    let mut stmt = store.conn().prepare(
        "SELECT event_seq, session_id, turn_id, kind, payload_json, created_at_utc_ms \
         FROM managed_events WHERE event_seq > ?1 ORDER BY event_seq ASC LIMIT ?2",
    )?;
    let rows = stmt.query_map(params![after_seq as i64, limit as i64], |r| {
        let raw: String = r.get(4)?;
        let payload: Value = serde_json::from_str(&raw).unwrap_or(Value::Null);
        Ok(ManagedEventRecord {
            event_seq: r.get::<_, i64>(0)? as u64,
            session_id: r.get(1)?,
            turn_id: r.get(2)?,
            kind: r.get(3)?,
            payload,
            created_at_utc_ms: r.get(5)?,
        })
    })?;
    let mut out = Vec::new();
    for r in rows {
        out.push(r?);
    }
    Ok(out)
}

pub fn latest_managed_event_seq(store: &SqliteStore) -> Result<u64> {
    let max_seq: Option<i64> =
        store
            .conn()
            .query_row("SELECT MAX(event_seq) FROM managed_events", [], |r| {
                r.get(0)
            })?;
    Ok(max_seq.unwrap_or(0) as u64)
}

pub fn list_all_turns_on_conn(conn: &rusqlite::Connection) -> Result<Vec<ManagedTurnRecord>> {
    let mut stmt = conn.prepare(
        "SELECT turn_id, session_id, turn_seq, instance_id, client_msg_id, payload_digest, prompt_text, \
                state, final_text, native_session_id, error_json, exit_code, process_tree_confirmed, \
                created_at_utc_ms, updated_at_utc_ms, usage_json \
         FROM managed_turns ORDER BY session_id ASC, turn_seq ASC",
    )?;
    let rows = stmt.query_map([], map_turn)?;
    let mut out = Vec::new();
    for r in rows {
        out.push(r?);
    }
    Ok(out)
}

pub fn update_managed_turn_on_conn(
    conn: &rusqlite::Connection,
    row: &ManagedTurnRecord,
) -> Result<()> {
    conn.execute(
        "UPDATE managed_turns SET \
          state = ?1, final_text = ?2, native_session_id = ?3, error_json = ?4, \
          exit_code = ?5, process_tree_confirmed = ?6, updated_at_utc_ms = ?7, usage_json = ?8 \
         WHERE turn_id = ?9",
        params![
            row.state.as_str(),
            row.final_text,
            row.native_session_id,
            row.error_json,
            row.exit_code,
            i64::from(row.process_tree_confirmed),
            row.updated_at_utc_ms,
            row.usage_json,
            row.turn_id,
        ],
    )?;
    Ok(())
}

pub fn list_managed_sessions_on_conn(
    conn: &rusqlite::Connection,
) -> Result<Vec<ManagedSessionRecord>> {
    let mut stmt = conn.prepare(
        "SELECT session_id, project_id, label, kind, adapter_id, profile_id, profile_version, \
                trust_grant_id, working_dir, requested_model, confirmed_model, native_session_id, \
                status, json, created_at_utc_ms, updated_at_utc_ms \
         FROM managed_sessions ORDER BY created_at_utc_ms ASC, session_id ASC",
    )?;
    let rows = stmt.query_map([], |r| {
        let raw_json: String = r.get(13)?;
        let metadata: Value = serde_json::from_str(&raw_json).unwrap_or(Value::Null);
        Ok(ManagedSessionRecord {
            session_id: r.get(0)?,
            project_id: r.get(1)?,
            label: r.get(2)?,
            kind: r.get(3)?,
            adapter_id: r.get(4)?,
            profile_id: r.get(5)?,
            profile_version: r.get::<_, Option<i64>>(6)?.map(|v| v as u64),
            trust_grant_id: r.get(7)?,
            working_dir: r.get(8)?,
            requested_model: r.get(9)?,
            confirmed_model: r.get(10)?,
            native_session_id: r.get(11)?,
            status: r.get(12)?,
            metadata,
            created_at_utc_ms: r.get(14)?,
            updated_at_utc_ms: r.get(15)?,
        })
    })?;
    let mut out = Vec::new();
    for r in rows {
        out.push(r?);
    }
    Ok(out)
}

pub fn upsert_managed_session_on_conn(
    conn: &rusqlite::Connection,
    row: &ManagedSessionRecord,
) -> Result<()> {
    let json_str = serde_json::to_string(&row.metadata)?;
    conn.execute(
        "INSERT INTO managed_sessions \
         (session_id, project_id, label, kind, adapter_id, profile_id, profile_version, \
          trust_grant_id, working_dir, requested_model, confirmed_model, native_session_id, \
          status, json, created_at_utc_ms, updated_at_utc_ms) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16) \
         ON CONFLICT(session_id) DO UPDATE SET \
          label = excluded.label, \
          confirmed_model = excluded.confirmed_model, \
          native_session_id = excluded.native_session_id, \
          status = excluded.status, \
          json = excluded.json, \
          updated_at_utc_ms = excluded.updated_at_utc_ms",
        params![
            row.session_id,
            row.project_id,
            row.label,
            row.kind,
            row.adapter_id,
            row.profile_id,
            row.profile_version.map(|v| v as i64),
            row.trust_grant_id,
            row.working_dir,
            row.requested_model,
            row.confirmed_model,
            row.native_session_id,
            row.status,
            json_str,
            row.created_at_utc_ms,
            row.updated_at_utc_ms,
        ],
    )?;
    Ok(())
}

pub fn append_managed_event_on_conn(
    conn: &rusqlite::Connection,
    session_id: Option<&str>,
    turn_id: Option<&str>,
    kind: &str,
    payload: &Value,
    created_at_utc_ms: i64,
) -> Result<ManagedEventRecord> {
    let payload_json = serde_json::to_string(payload)?;
    conn.execute(
        "INSERT INTO managed_events (session_id, turn_id, kind, payload_json, created_at_utc_ms) \
         VALUES (?1, ?2, ?3, ?4, ?5)",
        params![session_id, turn_id, kind, payload_json, created_at_utc_ms],
    )?;
    let event_seq = conn.last_insert_rowid() as u64;
    Ok(ManagedEventRecord {
        event_seq,
        session_id: session_id.map(str::to_owned),
        turn_id: turn_id.map(str::to_owned),
        kind: kind.to_owned(),
        payload: payload.clone(),
        created_at_utc_ms,
    })
}

pub fn insert_managed_turn_on_conn(
    conn: &rusqlite::Connection,
    row: &ManagedTurnRecord,
) -> Result<()> {
    conn.execute(
        "INSERT INTO managed_turns \
         (turn_id, session_id, turn_seq, instance_id, client_msg_id, payload_digest, prompt_text, \
          state, final_text, native_session_id, error_json, exit_code, process_tree_confirmed, \
          created_at_utc_ms, updated_at_utc_ms, usage_json) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16)",
        params![
            row.turn_id,
            row.session_id,
            row.turn_seq as i64,
            row.instance_id,
            row.client_msg_id,
            row.payload_digest,
            row.prompt_text,
            row.state.as_str(),
            row.final_text,
            row.native_session_id,
            row.error_json,
            row.exit_code,
            i64::from(row.process_tree_confirmed),
            row.created_at_utc_ms,
            row.updated_at_utc_ms,
            row.usage_json,
        ],
    )?;
    Ok(())
}

pub fn get_managed_turn_on_conn(
    conn: &rusqlite::Connection,
    turn_id: &str,
) -> Result<Option<ManagedTurnRecord>> {
    conn.query_row(
        "SELECT turn_id, session_id, turn_seq, instance_id, client_msg_id, payload_digest, prompt_text, \
                state, final_text, native_session_id, error_json, exit_code, process_tree_confirmed, \
                created_at_utc_ms, updated_at_utc_ms, usage_json \
         FROM managed_turns WHERE turn_id = ?1",
        params![turn_id],
        map_turn,
    )
    .optional()
    .map_err(Into::into)
}

pub fn get_managed_turn_by_client_msg_on_conn(
    conn: &rusqlite::Connection,
    session_id: &str,
    client_msg_id: &str,
) -> Result<Option<ManagedTurnRecord>> {
    conn.query_row(
        "SELECT turn_id, session_id, turn_seq, instance_id, client_msg_id, payload_digest, prompt_text, \
                state, final_text, native_session_id, error_json, exit_code, process_tree_confirmed, \
                created_at_utc_ms, updated_at_utc_ms, usage_json \
         FROM managed_turns WHERE session_id = ?1 AND client_msg_id = ?2",
        params![session_id, client_msg_id],
        map_turn,
    )
    .optional()
    .map_err(Into::into)
}

pub fn get_managed_session_on_conn(
    conn: &rusqlite::Connection,
    session_id: &str,
) -> Result<Option<ManagedSessionRecord>> {
    conn.query_row(
        "SELECT session_id, project_id, label, kind, adapter_id, profile_id, profile_version, \
                trust_grant_id, working_dir, requested_model, confirmed_model, native_session_id, \
                status, json, created_at_utc_ms, updated_at_utc_ms \
         FROM managed_sessions WHERE session_id = ?1",
        params![session_id],
        |r| {
            let raw_json: String = r.get(13)?;
            let metadata: Value = serde_json::from_str(&raw_json).unwrap_or(Value::Null);
            Ok(ManagedSessionRecord {
                session_id: r.get(0)?,
                project_id: r.get(1)?,
                label: r.get(2)?,
                kind: r.get(3)?,
                adapter_id: r.get(4)?,
                profile_id: r.get(5)?,
                profile_version: r.get::<_, Option<i64>>(6)?.map(|v| v as u64),
                trust_grant_id: r.get(7)?,
                working_dir: r.get(8)?,
                requested_model: r.get(9)?,
                confirmed_model: r.get(10)?,
                native_session_id: r.get(11)?,
                status: r.get(12)?,
                metadata,
                created_at_utc_ms: r.get(14)?,
                updated_at_utc_ms: r.get(15)?,
            })
        },
    )
    .optional()
    .map_err(Into::into)
}

pub fn next_turn_seq_on_conn(conn: &rusqlite::Connection, session_id: &str) -> Result<u64> {
    let max_seq: Option<i64> = conn.query_row(
        "SELECT MAX(turn_seq) FROM managed_turns WHERE session_id = ?1",
        params![session_id],
        |r| r.get(0),
    )?;
    Ok(max_seq.unwrap_or(0) as u64 + 1)
}

pub fn count_queued_turns_on_conn(conn: &rusqlite::Connection, session_id: &str) -> Result<usize> {
    let count: i64 = conn.query_row(
        "SELECT COUNT(*) FROM managed_turns WHERE session_id = ?1 AND state IN ('queued', 'prepared')",
        params![session_id],
        |r| r.get(0),
    )?;
    Ok(count.max(0) as usize)
}

pub fn list_turns_for_session_on_conn(
    conn: &rusqlite::Connection,
    session_id: &str,
) -> Result<Vec<ManagedTurnRecord>> {
    let mut stmt = conn.prepare(
        "SELECT turn_id, session_id, turn_seq, instance_id, client_msg_id, payload_digest, prompt_text, \
                state, final_text, native_session_id, error_json, exit_code, process_tree_confirmed, \
                created_at_utc_ms, updated_at_utc_ms, usage_json \
         FROM managed_turns WHERE session_id = ?1 ORDER BY turn_seq ASC",
    )?;
    let rows = stmt.query_map(params![session_id], map_turn)?;
    let mut out = Vec::new();
    for r in rows {
        out.push(r?);
    }
    Ok(out)
}

pub fn next_queued_turn_for_session(
    store: &SqliteStore,
    session_id: &str,
) -> Result<Option<ManagedTurnRecord>> {
    store
        .conn()
        .query_row(
            "SELECT turn_id, session_id, turn_seq, instance_id, client_msg_id, payload_digest, prompt_text, \
                    state, final_text, native_session_id, error_json, exit_code, process_tree_confirmed, \
                    created_at_utc_ms, updated_at_utc_ms, usage_json \
             FROM managed_turns WHERE session_id = ?1 AND state = 'queued' \
             ORDER BY turn_seq ASC LIMIT 1",
            params![session_id],
            map_turn,
        )
        .optional()
        .map_err(Into::into)
}

/// Links one managed turn to the run participant whose team tools it was given.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TurnTeamAccessRecord {
    pub turn_id: String,
    pub managed_session_id: String,
    pub project_id: String,
    pub run_id: String,
    pub participant_id: String,
    pub instance_id: Option<String>,
    pub created_at_utc_ms: i64,
}

pub fn insert_turn_team_access_on_conn(
    conn: &rusqlite::Connection,
    row: &TurnTeamAccessRecord,
) -> Result<()> {
    conn.execute(
        "INSERT INTO turn_team_access (turn_id, managed_session_id, project_id, run_id, participant_id, instance_id, created_at_utc_ms) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
        params![
            row.turn_id,
            row.managed_session_id,
            row.project_id,
            row.run_id,
            row.participant_id,
            row.instance_id,
            row.created_at_utc_ms,
        ],
    )?;
    Ok(())
}

pub fn set_turn_team_instance_on_conn(
    conn: &rusqlite::Connection,
    turn_id: &str,
    instance_id: &str,
) -> Result<()> {
    conn.execute(
        "UPDATE turn_team_access SET instance_id = ?2 WHERE turn_id = ?1",
        params![turn_id, instance_id],
    )?;
    Ok(())
}

/// Turns that had team tools, newest first, with the task attempt claimed in each turn.
/// `managed_session_id` or `(run_id, task_id)` narrows the result.
pub fn list_task_turns_on_conn(
    conn: &rusqlite::Connection,
    managed_session_id: Option<&str>,
    run_task: Option<(&str, &str)>,
    offset: usize,
    limit: usize,
) -> Result<Vec<Value>> {
    let (run_id, task_id) = run_task.unzip();
    let mut stmt = conn.prepare(
        "SELECT a.turn_id, a.managed_session_id, a.project_id, a.run_id, a.participant_id,
                a.instance_id, a.created_at_utc_ms, b.task_id, b.attempt_id, b.epoch,
                t.state, json_extract(t.json, '$.goal'), at.status,
                (SELECT s.snapshot_id FROM worktree_snapshots s
                  WHERE s.session_id = a.managed_session_id AND s.turn_id = a.turn_id
                  ORDER BY s.seq DESC LIMIT 1)
         FROM turn_team_access a
         LEFT JOIN attempt_bindings b ON b.project_id = a.project_id AND b.run_id = a.run_id
              AND b.session_id = a.participant_id AND b.instance_id = a.instance_id
         LEFT JOIN tasks t ON t.task_id = b.task_id AND t.run_id = b.run_id
         LEFT JOIN attempts at ON at.attempt_id = b.attempt_id
         WHERE (?1 IS NULL OR a.managed_session_id = ?1)
           AND (?2 IS NULL OR (a.run_id = ?2 AND b.task_id = ?3))
         ORDER BY a.rowid DESC, b.created_at_utc_ms DESC, b.attempt_id DESC
         LIMIT ?4 OFFSET ?5",
    )?;
    let rows = stmt.query_map(
        params![
            managed_session_id,
            run_id,
            task_id,
            limit as i64,
            offset as i64
        ],
        |r| {
            let instance: Option<String> = r.get(5)?;
            Ok(serde_json::json!({
                "turn_id": r.get::<_, String>(0)?,
                "session_id": r.get::<_, String>(1)?,
                "project_id": r.get::<_, String>(2)?,
                "run_id": r.get::<_, String>(3)?,
                "participant_id": r.get::<_, String>(4)?,
                "tools_connected": instance.is_some(),
                "created_at_utc_ms": r.get::<_, i64>(6)?,
                "task_id": r.get::<_, Option<String>>(7)?,
                "attempt_id": r.get::<_, Option<String>>(8)?,
                "epoch": r.get::<_, Option<i64>>(9)?,
                // The column holds a JSON string.
                "task_state": r.get::<_, Option<String>>(10)?.map(|s| s.trim_matches('"').to_owned()),
                "task_goal": r.get::<_, Option<String>>(11)?,
                "attempt_status": r.get::<_, Option<String>>(12)?,
                "snapshot_id": r.get::<_, Option<String>>(13)?,
            }))
        },
    )?;
    Ok(rows.collect::<std::result::Result<Vec<_>, _>>()?)
}
