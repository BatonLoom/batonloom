use anyhow::{Context, Result, anyhow};
use batonloom_core::{
    ApplyDecision, ApplyOutcome, Attempt, CommandEnvelope, CoreEngine, CoreError, DomainEvent,
    EngineSnapshot, IdempotencyKey, IdempotencyRecord, LeasePolicy, Run, ServerTime, SessionId,
    SessionInfo, SnapshotRef, Task, TaskState,
};
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::fs::{File, OpenOptions};
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, TrySendError};
use std::sync::{Arc, Condvar, Mutex, OnceLock};
use std::thread;
use std::time::{Duration, Instant};

/// Computes the sidecar lock file path (`foo.db` -> `foo.db.lock`).
pub fn lock_path_for_db(db_path: &Path) -> PathBuf {
    let mut os = db_path.as_os_str().to_os_string();
    os.push(".lock");
    PathBuf::from(os)
}

fn in_process_locks() -> &'static Mutex<BTreeSet<PathBuf>> {
    static LOCKS: OnceLock<Mutex<BTreeSet<PathBuf>>> = OnceLock::new();
    LOCKS.get_or_init(|| Mutex::new(BTreeSet::new()))
}

fn normalize_lock_key(path: &Path) -> PathBuf {
    let abs = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()
            .map(|cwd| cwd.join(path))
            .unwrap_or_else(|_| path.to_path_buf())
    };
    let mut cleaned = PathBuf::new();
    for comp in abs.components() {
        match comp {
            Component::CurDir => {}
            Component::ParentDir => {
                cleaned.pop();
            }
            other => cleaned.push(other.as_os_str()),
        }
    }
    let resolved = std::fs::canonicalize(&cleaned).unwrap_or(cleaned);
    #[cfg(windows)]
    {
        PathBuf::from(resolved.to_string_lossy().to_lowercase())
    }
    #[cfg(not(windows))]
    {
        resolved
    }
}

/// Exclusive single-owner lock for a SQLite database file.
/// Backed by both an OS advisory lock (`File::try_lock`, auto-released by the OS on crash)
/// and an in-process normalized path set (handles absolute vs relative paths reliably).
/// The sidecar `.lock` file is intentionally not unlinked on drop to avoid Unix inode races.
pub struct DbExclusiveLock {
    lock_path: PathBuf,
    key: PathBuf,
    file: File,
}

impl std::fmt::Debug for DbExclusiveLock {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DbExclusiveLock")
            .field("lock_path", &self.lock_path)
            .finish()
    }
}

impl DbExclusiveLock {
    pub fn acquire(db_path: &Path) -> Result<Self> {
        let lock_path = lock_path_for_db(db_path);
        if let Some(parent) = lock_path.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent)
                .with_context(|| format!("failed to create db lock dir {:?}", parent))?;
        }
        let key = normalize_lock_key(&lock_path);
        let busy_msg = || {
            anyhow!(
                "The database is already in use by another BatonLoom instance: {}. \
                 Close the other instance or specify a separate --db.",
                db_path.display()
            )
        };

        {
            let mut set = in_process_locks()
                .lock()
                .expect("db lock registry poisoned");
            if set.contains(&key) {
                return Err(busy_msg());
            }
            set.insert(key.clone());
        }

        let open_res = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&lock_path);
        let file = match open_res {
            Ok(f) => f,
            Err(err) => {
                let mut set = in_process_locks()
                    .lock()
                    .expect("db lock registry poisoned");
                set.remove(&key);
                return Err(err)
                    .with_context(|| format!("failed to open lock file {:?}", lock_path));
            }
        };

        match file.try_lock() {
            Ok(()) => Ok(Self {
                lock_path,
                key,
                file,
            }),
            Err(std::fs::TryLockError::WouldBlock) => {
                let mut set = in_process_locks()
                    .lock()
                    .expect("db lock registry poisoned");
                set.remove(&key);
                Err(busy_msg())
            }
            Err(std::fs::TryLockError::Error(err)) => {
                let mut set = in_process_locks()
                    .lock()
                    .expect("db lock registry poisoned");
                set.remove(&key);
                Err(err).with_context(|| format!("failed to lock db file {:?}", lock_path))
            }
        }
    }

    /// Probes an existing sidecar lock file without creating a new file when unused.
    /// Useful before TTY checks so a competing `demo --db <locked>` fails with the lock error.
    pub fn check_available_if_exists(db_path: &Path) -> Result<()> {
        let lock_path = lock_path_for_db(db_path);
        let key = normalize_lock_key(&lock_path);
        if in_process_locks()
            .lock()
            .expect("db lock registry poisoned")
            .contains(&key)
        {
            return Err(anyhow!(
                "The database is already in use by another BatonLoom instance: {}. \
                 Close the other instance or specify a separate --db.",
                db_path.display()
            ));
        }
        if !lock_path.exists() {
            return Ok(());
        }
        let guard = Self::acquire(db_path)?;
        drop(guard);
        Ok(())
    }

    pub fn lock_path(&self) -> &Path {
        &self.lock_path
    }
}

impl Drop for DbExclusiveLock {
    fn drop(&mut self) {
        let _ = self.file.unlock();
        let mut set = in_process_locks()
            .lock()
            .expect("db lock registry poisoned");
        set.remove(&self.key);
    }
}
pub const SCHEMA_VERSION: i64 = 8;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DbMode {
    Demo,
    Live,
}

impl DbMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Demo => "demo",
            Self::Live => "live",
        }
    }
}
pub const DEFAULT_QUEUE_CAPACITY: usize = 64;
pub const DEFAULT_BUSY_TIMEOUT_MS: u64 = 5_000;
pub const ACTOR_BUSY_TIMEOUT_MS: u64 = 150;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoredChatMessage {
    pub id: i64,
    pub session_id: SessionId,
    pub author: String,
    pub is_user: bool,
    pub text: String,
    pub created_at_utc_ms: i64,
    pub chat_seq: i64,
    pub client_msg_id: String,
}

#[derive(Debug)]
pub enum StorageError {
    Core(CoreError),
    Db(anyhow::Error),
}

impl From<CoreError> for StorageError {
    fn from(value: CoreError) -> Self {
        Self::Core(value)
    }
}

impl From<anyhow::Error> for StorageError {
    fn from(value: anyhow::Error) -> Self {
        Self::Db(value)
    }
}

impl From<rusqlite::Error> for StorageError {
    fn from(value: rusqlite::Error) -> Self {
        Self::Db(anyhow::Error::from(value))
    }
}

impl std::fmt::Display for StorageError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Core(err) => write!(f, "{err}"),
            Self::Db(err) => write!(f, "{err}"),
        }
    }
}

impl std::error::Error for StorageError {}

/// Durable SQLite store storing schema version, engine entities, ordered events,
/// idempotency receipts, and per-session chat history.
pub struct SqliteStore {
    conn: Connection,
}

impl SqliteStore {
    pub fn open(path: &Path) -> Result<Self> {
        Self::open_with_mode(path, DEFAULT_BUSY_TIMEOUT_MS, DbMode::Demo)
    }

    pub fn open_with_busy_timeout(path: &Path, busy_timeout_ms: u64) -> Result<Self> {
        Self::open_with_mode(path, busy_timeout_ms, DbMode::Demo)
    }

    pub fn open_live(path: &Path) -> Result<Self> {
        Self::open_with_mode(path, DEFAULT_BUSY_TIMEOUT_MS, DbMode::Live)
    }

    pub fn open_live_with_busy_timeout(path: &Path, busy_timeout_ms: u64) -> Result<Self> {
        Self::open_with_mode(path, busy_timeout_ms, DbMode::Live)
    }

    pub fn open_with_mode(path: &Path, busy_timeout_ms: u64, mode: DbMode) -> Result<Self> {
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent)
                .with_context(|| format!("failed to create db parent dir {:?}", parent))?;
        }
        let conn = Connection::open(path)
            .with_context(|| format!("failed to open sqlite db {:?}", path))?;
        let store = Self { conn };
        store.configure_and_migrate(busy_timeout_ms, mode)?;
        Ok(store)
    }

    pub fn open_in_memory() -> Result<Self> {
        Self::open_in_memory_with_mode(DbMode::Demo)
    }

    pub fn open_live_in_memory() -> Result<Self> {
        Self::open_in_memory_with_mode(DbMode::Live)
    }

    pub fn open_in_memory_with_mode(mode: DbMode) -> Result<Self> {
        let conn = Connection::open_in_memory().context("failed to open in-memory sqlite db")?;
        let store = Self { conn };
        store.configure_and_migrate(DEFAULT_BUSY_TIMEOUT_MS, mode)?;
        Ok(store)
    }

    pub fn conn(&self) -> &Connection {
        &self.conn
    }

    pub fn conn_mut(&mut self) -> &mut Connection {
        &mut self.conn
    }

    pub fn begin_immediate_tx(&mut self) -> Result<rusqlite::Transaction<'_>> {
        Ok(self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?)
    }

    pub fn db_mode(&self) -> Result<DbMode> {
        let raw: String =
            self.conn
                .query_row("SELECT db_mode FROM schema_meta WHERE id = 1", [], |r| {
                    r.get(0)
                })?;
        match raw.as_str() {
            "demo" => Ok(DbMode::Demo),
            "live" => Ok(DbMode::Live),
            other => Err(anyhow!("unsupported database mode '{other}'")),
        }
    }

    pub fn set_busy_timeout_ms(&self, busy_timeout_ms: u64) -> Result<()> {
        self.conn
            .busy_timeout(Duration::from_millis(busy_timeout_ms))?;
        Ok(())
    }

    fn configure_and_migrate(&self, busy_timeout_ms: u64, expected_mode: DbMode) -> Result<()> {
        self.conn
            .busy_timeout(Duration::from_millis(busy_timeout_ms))?;
        self.conn.pragma_update(None, "journal_mode", "WAL")?;
        self.conn.pragma_update(None, "foreign_keys", "ON")?;
        self.conn.pragma_update(None, "synchronous", "FULL")?;

        let has_meta: bool = self.conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='schema_meta')",
            [],
            |r| r.get(0),
        )?;
        if has_meta {
            let mut has_db_mode_col = false;
            {
                let mut stmt = self.conn.prepare("PRAGMA table_info(schema_meta)")?;
                let rows = stmt.query_map([], |r| r.get::<_, String>(1))?;
                for row in rows {
                    if row?.as_str() == "db_mode" {
                        has_db_mode_col = true;
                        break;
                    }
                }
            }
            let existing_version: Option<i64> = self
                .conn
                .query_row("SELECT version FROM schema_meta WHERE id = 1", [], |r| {
                    r.get(0)
                })
                .optional()?;
            if let Some(v) = existing_version {
                if !(1..=SCHEMA_VERSION).contains(&v) {
                    return Err(anyhow!(
                        "unsupported sqlite schema version {v} (expected {SCHEMA_VERSION})"
                    ));
                }
                if has_db_mode_col {
                    let stored_mode: String = self.conn.query_row(
                        "SELECT db_mode FROM schema_meta WHERE id = 1",
                        [],
                        |r| r.get(0),
                    )?;
                    if stored_mode != expected_mode.as_str() {
                        return Err(anyhow!(
                            "database mode mismatch: stored='{stored_mode}', requested='{}'",
                            expected_mode.as_str()
                        ));
                    }
                } else if expected_mode == DbMode::Live {
                    return Err(anyhow!(
                        "database mode mismatch: legacy v{v} database is demo-only and cannot be opened as live"
                    ));
                }
            }
        }

        let tx = self.conn.unchecked_transaction()?;
        tx.execute_batch(
            "
            CREATE TABLE IF NOT EXISTS schema_meta (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                version INTEGER NOT NULL,
                db_mode TEXT NOT NULL DEFAULT 'demo'
            );
            CREATE TABLE IF NOT EXISTS runs (
                run_id TEXT PRIMARY KEY,
                json TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS sessions (
                session_id TEXT PRIMARY KEY,
                json TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS tasks (
                task_id TEXT PRIMARY KEY,
                run_id TEXT NOT NULL,
                state TEXT NOT NULL,
                revision INTEGER NOT NULL,
                epoch INTEGER NOT NULL,
                json TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS attempts (
                attempt_id TEXT PRIMARY KEY,
                task_id TEXT NOT NULL,
                epoch INTEGER NOT NULL,
                status TEXT NOT NULL,
                json TEXT NOT NULL,
                UNIQUE(task_id, epoch)
            );
            CREATE UNIQUE INDEX IF NOT EXISTS idx_attempts_one_accepted
                ON attempts(task_id) WHERE status = 'accepted';
            CREATE TABLE IF NOT EXISTS synthetic_snapshots (
                snapshot_id TEXT PRIMARY KEY,
                task_id TEXT NOT NULL,
                attempt_id TEXT NOT NULL,
                json TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS events (
                event_id TEXT PRIMARY KEY,
                run_id TEXT NOT NULL,
                seq INTEGER NOT NULL,
                json TEXT NOT NULL,
                UNIQUE(run_id, seq)
            );
            CREATE TABLE IF NOT EXISTS idempotency_keys (
                project_id TEXT NOT NULL,
                run_id TEXT NOT NULL,
                sender_session_id TEXT NOT NULL,
                request_id TEXT NOT NULL,
                json TEXT NOT NULL,
                PRIMARY KEY (project_id, run_id, sender_session_id, request_id)
            );
            CREATE TABLE IF NOT EXISTS chat_messages (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                session_id TEXT NOT NULL,
                author TEXT NOT NULL,
                is_user INTEGER NOT NULL,
                text TEXT NOT NULL,
                created_at_utc_ms INTEGER NOT NULL,
                chat_seq INTEGER,
                client_msg_id TEXT
            );
            CREATE INDEX IF NOT EXISTS idx_chat_messages_session
                ON chat_messages(session_id, id);
            CREATE TABLE IF NOT EXISTS run_memberships (
                project_id TEXT NOT NULL,
                run_id TEXT NOT NULL,
                session_id TEXT NOT NULL,
                role TEXT NOT NULL,
                edges_json TEXT NOT NULL,
                policy_version INTEGER NOT NULL,
                json TEXT NOT NULL,
                PRIMARY KEY (project_id, run_id, session_id)
            );
            CREATE TABLE IF NOT EXISTS pinned_intents (
                intent_id TEXT PRIMARY KEY,
                project_id TEXT NOT NULL,
                run_id TEXT NOT NULL,
                task_id TEXT NOT NULL,
                target_session_id TEXT NOT NULL,
                expected_revision INTEGER NOT NULL,
                leader_epoch INTEGER NOT NULL,
                state TEXT NOT NULL,
                offer_id TEXT,
                json TEXT NOT NULL
            );
            CREATE UNIQUE INDEX IF NOT EXISTS idx_intents_active_task
                ON pinned_intents(task_id) WHERE state IN ('pending', 'offered');
            CREATE TABLE IF NOT EXISTS directed_deliveries (
                project_id TEXT NOT NULL,
                run_id TEXT NOT NULL,
                recipient_session_id TEXT NOT NULL,
                delivery_seq INTEGER NOT NULL,
                event_id TEXT NOT NULL UNIQUE,
                state TEXT NOT NULL,
                json TEXT NOT NULL,
                PRIMARY KEY (project_id, run_id, recipient_session_id, delivery_seq)
            );
            CREATE TABLE IF NOT EXISTS stream_frontiers (
                project_id TEXT NOT NULL,
                run_id TEXT NOT NULL,
                recipient_session_id TEXT NOT NULL,
                next_seq INTEGER NOT NULL,
                acked_through INTEGER NOT NULL,
                json TEXT NOT NULL,
                PRIMARY KEY (project_id, run_id, recipient_session_id)
            );
            CREATE TABLE IF NOT EXISTS coordination_receipts (
                namespace TEXT NOT NULL,
                project_id TEXT NOT NULL,
                run_id TEXT NOT NULL,
                sender_id TEXT NOT NULL,
                request_id TEXT NOT NULL,
                payload_digest TEXT NOT NULL,
                response_json TEXT NOT NULL,
                recorded_at_utc_ms INTEGER NOT NULL,
                PRIMARY KEY (namespace, project_id, run_id, sender_id, request_id)
            );
            CREATE TABLE IF NOT EXISTS coordination_meta (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                json TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS imported_adapters (
                adapter_id TEXT PRIMARY KEY,
                manifest_digest TEXT NOT NULL,
                source_label TEXT NOT NULL,
                manifest_copy_path TEXT NOT NULL,
                manifest_json TEXT NOT NULL,
                imported_at_utc_ms INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS adapter_trust_grants (
                grant_id TEXT PRIMARY KEY,
                adapter_id TEXT NOT NULL,
                manifest_digest TEXT NOT NULL,
                executable_path TEXT NOT NULL,
                executable_sha256 TEXT NOT NULL,
                working_dir TEXT NOT NULL,
                permission_scope TEXT NOT NULL,
                granted_at_utc_ms INTEGER NOT NULL,
                revoked INTEGER NOT NULL DEFAULT 0
            );
            CREATE TABLE IF NOT EXISTS adapter_profiles (
                profile_id TEXT NOT NULL,
                version INTEGER NOT NULL,
                adapter_id TEXT NOT NULL,
                label TEXT NOT NULL,
                options_json TEXT NOT NULL,
                created_at_utc_ms INTEGER NOT NULL,
                turn_timeout_secs INTEGER,
                PRIMARY KEY (profile_id, version)
            );
            CREATE TABLE IF NOT EXISTS managed_sessions (
                session_id TEXT PRIMARY KEY,
                project_id TEXT NOT NULL,
                label TEXT NOT NULL,
                kind TEXT NOT NULL,
                adapter_id TEXT,
                profile_id TEXT,
                profile_version INTEGER,
                trust_grant_id TEXT,
                working_dir TEXT,
                requested_model TEXT,
                confirmed_model TEXT,
                native_session_id TEXT,
                status TEXT NOT NULL,
                json TEXT NOT NULL,
                created_at_utc_ms INTEGER NOT NULL,
                updated_at_utc_ms INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS managed_turns (
                turn_id TEXT PRIMARY KEY,
                session_id TEXT NOT NULL,
                turn_seq INTEGER NOT NULL,
                instance_id TEXT NOT NULL,
                client_msg_id TEXT NOT NULL,
                payload_digest TEXT NOT NULL,
                prompt_text TEXT NOT NULL,
                state TEXT NOT NULL,
                final_text TEXT,
                native_session_id TEXT,
                error_json TEXT,
                exit_code INTEGER,
                process_tree_confirmed INTEGER NOT NULL DEFAULT 1,
                created_at_utc_ms INTEGER NOT NULL,
                updated_at_utc_ms INTEGER NOT NULL,
                usage_json TEXT,
                UNIQUE(session_id, client_msg_id),
                UNIQUE(session_id, turn_seq)
            );
            CREATE TABLE IF NOT EXISTS managed_events (
                event_seq INTEGER PRIMARY KEY AUTOINCREMENT,
                session_id TEXT,
                turn_id TEXT,
                kind TEXT NOT NULL,
                payload_json TEXT NOT NULL,
                created_at_utc_ms INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS attempt_bindings (
                attempt_id TEXT PRIMARY KEY,
                project_id TEXT NOT NULL,
                run_id TEXT NOT NULL,
                task_id TEXT NOT NULL,
                session_id TEXT NOT NULL,
                instance_id TEXT NOT NULL,
                generation INTEGER NOT NULL,
                epoch INTEGER NOT NULL,
                created_at_utc_ms INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS task_checkpoints (
                checkpoint_id TEXT PRIMARY KEY,
                snapshot_id TEXT NOT NULL UNIQUE,
                project_id TEXT NOT NULL,
                run_id TEXT NOT NULL,
                task_id TEXT NOT NULL,
                attempt_id TEXT NOT NULL,
                session_id TEXT NOT NULL,
                epoch INTEGER NOT NULL,
                seq INTEGER NOT NULL,
                json TEXT NOT NULL,
                created_at_utc_ms INTEGER NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_task_checkpoints_task_seq
                ON task_checkpoints(task_id, seq);
            CREATE TABLE IF NOT EXISTS task_submissions (
                submission_id TEXT PRIMARY KEY,
                project_id TEXT NOT NULL,
                run_id TEXT NOT NULL,
                task_id TEXT NOT NULL,
                attempt_id TEXT NOT NULL UNIQUE,
                session_id TEXT NOT NULL,
                epoch INTEGER NOT NULL,
                checkpoint_id TEXT NOT NULL,
                snapshot_id TEXT NOT NULL,
                result_text TEXT NOT NULL,
                verdict TEXT,
                review_notes TEXT,
                reviewed_at_utc_ms INTEGER,
                json TEXT NOT NULL,
                created_at_utc_ms INTEGER NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_task_submissions_task
                ON task_submissions(task_id, created_at_utc_ms);
            CREATE TABLE IF NOT EXISTS worktree_snapshots (
                snapshot_id TEXT PRIMARY KEY,
                session_id TEXT NOT NULL,
                turn_id TEXT,
                seq INTEGER NOT NULL,
                trigger TEXT NOT NULL,
                process_tree_confirmed INTEGER NOT NULL,
                base_commit TEXT NOT NULL,
                tree_oid TEXT NOT NULL,
                commit_oid TEXT NOT NULL,
                ref_name TEXT NOT NULL,
                file_count INTEGER NOT NULL,
                total_bytes INTEGER NOT NULL,
                excluded_truncated INTEGER NOT NULL,
                excluded_paths_json TEXT NOT NULL,
                created_at_utc_ms INTEGER NOT NULL,
                UNIQUE(session_id, seq)
            );
            CREATE INDEX IF NOT EXISTS idx_worktree_snapshots_session
                ON worktree_snapshots(session_id, seq);
            CREATE TABLE IF NOT EXISTS turn_team_access (
                turn_id TEXT PRIMARY KEY,
                managed_session_id TEXT NOT NULL,
                project_id TEXT NOT NULL,
                run_id TEXT NOT NULL,
                participant_id TEXT NOT NULL,
                instance_id TEXT,
                created_at_utc_ms INTEGER NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_turn_team_access_instance
                ON turn_team_access(participant_id, instance_id);
            ",
        )?;

        self.ensure_db_mode_column_in_tx(&tx)?;
        self.ensure_chat_order_columns_and_indexes_in_tx(&tx)?;
        self.ensure_v6_columns_in_tx(&tx)?;

        let existing: Option<i64> = tx
            .query_row("SELECT version FROM schema_meta WHERE id = 1", [], |r| {
                r.get(0)
            })
            .optional()?;
        match existing {
            None => {
                tx.execute(
                    "INSERT INTO schema_meta (id, version, db_mode) VALUES (1, ?1, ?2)",
                    params![SCHEMA_VERSION, expected_mode.as_str()],
                )?;
            }
            Some(1) | Some(2) | Some(3) | Some(4) | Some(5) | Some(6) | Some(7) => {
                tx.execute(
                    "UPDATE schema_meta SET version = ?1 WHERE id = 1",
                    params![SCHEMA_VERSION],
                )?;
            }
            Some(v) if v == SCHEMA_VERSION => {}
            Some(v) => {
                return Err(anyhow!(
                    "unsupported sqlite schema version {v} (expected {SCHEMA_VERSION})"
                ));
            }
        }
        tx.commit()?;
        Ok(())
    }

    fn ensure_v6_columns_in_tx(&self, tx: &rusqlite::Transaction<'_>) -> Result<()> {
        let mut has_turn_timeout = false;
        {
            let mut stmt = tx.prepare("PRAGMA table_info(adapter_profiles)")?;
            let rows = stmt.query_map([], |r| r.get::<_, String>(1))?;
            for row in rows {
                if row?.as_str() == "turn_timeout_secs" {
                    has_turn_timeout = true;
                    break;
                }
            }
        }
        if !has_turn_timeout {
            tx.execute(
                "ALTER TABLE adapter_profiles ADD COLUMN turn_timeout_secs INTEGER",
                [],
            )?;
        }

        let mut has_usage_json = false;
        {
            let mut stmt = tx.prepare("PRAGMA table_info(managed_turns)")?;
            let rows = stmt.query_map([], |r| r.get::<_, String>(1))?;
            for row in rows {
                if row?.as_str() == "usage_json" {
                    has_usage_json = true;
                    break;
                }
            }
        }
        if !has_usage_json {
            tx.execute("ALTER TABLE managed_turns ADD COLUMN usage_json TEXT", [])?;
        }
        Ok(())
    }

    fn ensure_db_mode_column_in_tx(&self, tx: &rusqlite::Transaction<'_>) -> Result<()> {
        let mut has_db_mode = false;
        {
            let mut stmt = tx.prepare("PRAGMA table_info(schema_meta)")?;
            let rows = stmt.query_map([], |r| r.get::<_, String>(1))?;
            for row in rows {
                if row?.as_str() == "db_mode" {
                    has_db_mode = true;
                    break;
                }
            }
        }
        if !has_db_mode {
            tx.execute(
                "ALTER TABLE schema_meta ADD COLUMN db_mode TEXT NOT NULL DEFAULT 'demo'",
                [],
            )?;
        }
        Ok(())
    }

    fn ensure_chat_order_columns_and_indexes_in_tx(
        &self,
        tx: &rusqlite::Transaction<'_>,
    ) -> Result<()> {
        let mut has_chat_seq = false;
        let mut has_client_msg_id = false;
        {
            let mut stmt = tx.prepare("PRAGMA table_info(chat_messages)")?;
            let rows = stmt.query_map([], |r| r.get::<_, String>(1))?;
            for row in rows {
                match row?.as_str() {
                    "chat_seq" => has_chat_seq = true,
                    "client_msg_id" => has_client_msg_id = true,
                    _ => {}
                }
            }
        }
        if !has_chat_seq {
            tx.execute("ALTER TABLE chat_messages ADD COLUMN chat_seq INTEGER", [])?;
        }
        if !has_client_msg_id {
            tx.execute(
                "ALTER TABLE chat_messages ADD COLUMN client_msg_id TEXT",
                [],
            )?;
        }
        tx.execute_batch(
            "
            UPDATE chat_messages SET chat_seq = id WHERE chat_seq IS NULL;
            UPDATE chat_messages SET client_msg_id = 'legacy-' || id WHERE client_msg_id IS NULL;
            CREATE UNIQUE INDEX IF NOT EXISTS idx_chat_messages_client_id
                ON chat_messages(client_msg_id);
            CREATE UNIQUE INDEX IF NOT EXISTS idx_chat_messages_session_seq
                ON chat_messages(session_id, chat_seq);
            CREATE INDEX IF NOT EXISTS idx_chat_messages_seq
                ON chat_messages(chat_seq, id);
            ",
        )?;
        Ok(())
    }

    pub fn schema_version(&self) -> Result<i64> {
        let v: i64 =
            self.conn
                .query_row("SELECT version FROM schema_meta WHERE id = 1", [], |r| {
                    r.get(0)
                })?;
        Ok(v)
    }

    pub fn has_any_runs(&self) -> Result<bool> {
        let n: i64 = self
            .conn
            .query_row("SELECT COUNT(*) FROM runs", [], |r| r.get(0))?;
        Ok(n > 0)
    }

    /// Saves the complete current engine snapshot atomically.
    pub fn persist_snapshot(&mut self, snapshot: &EngineSnapshot) -> Result<()> {
        self.persist_snapshot_inner(snapshot, false)
    }

    /// Writes an engine snapshot inside the caller-supplied SQLite transaction
    /// so coordination state and core state commit atomically together.
    pub fn persist_snapshot_in_tx(
        tx: &rusqlite::Transaction<'_>,
        snapshot: &EngineSnapshot,
    ) -> Result<()> {
        for run in snapshot.runs.values() {
            tx.execute(
                "INSERT INTO runs (run_id, json) VALUES (?1, ?2)
                 ON CONFLICT(run_id) DO UPDATE SET json = excluded.json",
                params![run.id.as_str(), serde_json::to_string(run)?],
            )?;
        }
        for session in snapshot.sessions.values() {
            tx.execute(
                "INSERT INTO sessions (session_id, json) VALUES (?1, ?2)
                 ON CONFLICT(session_id) DO UPDATE SET json = excluded.json",
                params![session.id.as_str(), serde_json::to_string(session)?],
            )?;
        }
        for task in snapshot.tasks.values() {
            tx.execute(
                "INSERT INTO tasks (task_id, run_id, state, revision, epoch, json)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)
                 ON CONFLICT(task_id) DO UPDATE SET
                   run_id = excluded.run_id,
                   state = excluded.state,
                   revision = excluded.revision,
                   epoch = excluded.epoch,
                   json = excluded.json",
                params![
                    task.id.as_str(),
                    task.run_id.as_str(),
                    serde_json::to_string(&task.state)?,
                    task.revision as i64,
                    task.epoch as i64,
                    serde_json::to_string(task)?
                ],
            )?;
        }
        for att in snapshot.attempts.values() {
            let status_raw = match att.status {
                batonloom_core::AttemptStatus::Active => "active",
                batonloom_core::AttemptStatus::Submitted => "submitted",
                batonloom_core::AttemptStatus::Accepted => "accepted",
                batonloom_core::AttemptStatus::Rejected => "rejected",
                batonloom_core::AttemptStatus::Revoked => "revoked",
            };
            tx.execute(
                "INSERT INTO attempts (attempt_id, task_id, epoch, status, json)
                 VALUES (?1, ?2, ?3, ?4, ?5)
                 ON CONFLICT(attempt_id) DO UPDATE SET
                   status = excluded.status,
                   json = excluded.json",
                params![
                    att.id.as_str(),
                    att.task_id.as_str(),
                    att.epoch as i64,
                    status_raw,
                    serde_json::to_string(att)?
                ],
            )?;
        }
        for snap in snapshot.snapshots.values() {
            tx.execute(
                "INSERT INTO synthetic_snapshots (snapshot_id, task_id, attempt_id, json)
                 VALUES (?1, ?2, ?3, ?4)
                 ON CONFLICT(snapshot_id) DO NOTHING",
                params![
                    snap.id.as_str(),
                    snap.task_id.as_str(),
                    snap.attempt_id.as_str(),
                    serde_json::to_string(snap)?
                ],
            )?;
        }
        for ev in &snapshot.events {
            tx.execute(
                "INSERT INTO events (event_id, run_id, seq, json)
                 VALUES (?1, ?2, ?3, ?4)
                 ON CONFLICT(event_id) DO NOTHING",
                params![
                    ev.event_id.as_str(),
                    ev.run_id.as_str(),
                    ev.seq as i64,
                    serde_json::to_string(ev)?
                ],
            )?;
        }
        for rec in snapshot.idempotency.values() {
            tx.execute(
                "INSERT INTO idempotency_keys (project_id, run_id, sender_session_id, request_id, json)
                 VALUES (?1, ?2, ?3, ?4, ?5)
                 ON CONFLICT(project_id, run_id, sender_session_id, request_id) DO NOTHING",
                params![
                    rec.key.project_id.as_str(),
                    rec.key.run_id.as_str(),
                    rec.key.sender.as_str(),
                    rec.key.request_id.as_str(),
                    serde_json::to_string(rec)?
                ],
            )?;
        }

        Ok(())
    }

    fn persist_snapshot_inner(
        &mut self,
        snapshot: &EngineSnapshot,
        abort_before_commit: bool,
    ) -> Result<()> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        Self::persist_snapshot_in_tx(&tx, snapshot)?;
        if abort_before_commit {
            tx.rollback()?;
            return Err(anyhow!("simulated abort before commit"));
        }
        tx.commit()?;
        Ok(())
    }

    /// Runs a command against `engine` and commits atomically.
    /// Mandatory deadline-expiry transitions (`RejectedWithTransition`) are
    /// committed before returning the domain error; ordinary rejections never write.
    pub fn execute_command(
        &mut self,
        engine: &mut CoreEngine,
        envelope: CommandEnvelope,
        now: ServerTime,
    ) -> Result<ApplyOutcome, StorageError> {
        self.execute_command_inner(engine, envelope, now, false)
    }

    fn execute_command_inner(
        &mut self,
        engine: &mut CoreEngine,
        envelope: CommandEnvelope,
        now: ServerTime,
        abort_before_commit: bool,
    ) -> Result<ApplyOutcome, StorageError> {
        let mut candidate = engine.clone();
        match candidate.apply_decision(envelope, now) {
            ApplyDecision::Accepted(outcome) => {
                let snapshot = candidate.export_snapshot();
                self.persist_snapshot_inner(&snapshot, abort_before_commit)?;
                *engine = candidate;
                Ok(outcome)
            }
            ApplyDecision::RejectedWithTransition { error, .. } => {
                let snapshot = candidate.export_snapshot();
                self.persist_snapshot_inner(&snapshot, abort_before_commit)?;
                *engine = candidate;
                Err(StorageError::Core(error))
            }
            ApplyDecision::Rejected(error) => Err(StorageError::Core(error)),
        }
    }

    /// Reads the exact persisted engine snapshot WITHOUT revoking running leases.
    pub fn read_raw_snapshot(&self, policy: LeasePolicy) -> Result<EngineSnapshot> {
        let mut runs = BTreeMap::new();
        {
            let mut stmt = self.conn.prepare("SELECT json FROM runs")?;
            let rows = stmt.query_map([], |r| r.get::<_, String>(0))?;
            for row in rows {
                let run: Run = serde_json::from_str(&row?)?;
                runs.insert(run.id.clone(), run);
            }
        }
        let mut sessions = BTreeMap::new();
        {
            let mut stmt = self.conn.prepare("SELECT json FROM sessions")?;
            let rows = stmt.query_map([], |r| r.get::<_, String>(0))?;
            for row in rows {
                let session: SessionInfo = serde_json::from_str(&row?)?;
                sessions.insert(session.id.clone(), session);
            }
        }
        let mut tasks = BTreeMap::new();
        {
            let mut stmt = self.conn.prepare("SELECT json FROM tasks")?;
            let rows = stmt.query_map([], |r| r.get::<_, String>(0))?;
            for row in rows {
                let task: Task = serde_json::from_str(&row?)?;
                tasks.insert(task.id.clone(), task);
            }
        }
        let mut attempts = BTreeMap::new();
        {
            let mut stmt = self.conn.prepare("SELECT json FROM attempts")?;
            let rows = stmt.query_map([], |r| r.get::<_, String>(0))?;
            for row in rows {
                let att: Attempt = serde_json::from_str(&row?)?;
                attempts.insert(att.id.clone(), att);
            }
        }
        let mut snapshots = BTreeMap::new();
        {
            let mut stmt = self.conn.prepare("SELECT json FROM synthetic_snapshots")?;
            let rows = stmt.query_map([], |r| r.get::<_, String>(0))?;
            for row in rows {
                let snap: SnapshotRef = serde_json::from_str(&row?)?;
                snapshots.insert(snap.id.clone(), snap);
            }
        }
        let mut events = Vec::new();
        {
            let mut stmt = self
                .conn
                .prepare("SELECT json FROM events ORDER BY run_id ASC, seq ASC")?;
            let rows = stmt.query_map([], |r| r.get::<_, String>(0))?;
            for row in rows {
                let ev: DomainEvent = serde_json::from_str(&row?)?;
                events.push(ev);
            }
        }
        let mut idempotency: BTreeMap<IdempotencyKey, IdempotencyRecord> = BTreeMap::new();
        {
            let mut stmt = self.conn.prepare("SELECT json FROM idempotency_keys")?;
            let rows = stmt.query_map([], |r| r.get::<_, String>(0))?;
            for row in rows {
                let rec: IdempotencyRecord = serde_json::from_str(&row?)?;
                idempotency.insert(rec.key.clone(), rec);
            }
        }

        Ok(EngineSnapshot {
            policy,
            runs,
            sessions,
            tasks,
            attempts,
            snapshots,
            events,
            idempotency,
        })
    }

    /// Loads engine state after restart and revokes any previously `Running` leases
    /// so stale owners can never submit work after recovery.
    pub fn load_after_restart(
        &mut self,
        policy: LeasePolicy,
        now: ServerTime,
    ) -> Result<CoreEngine> {
        let mut engine = CoreEngine::from_snapshot(self.read_raw_snapshot(policy)?);
        let revoked = engine.revoke_running_leases_on_restart(now);
        if !revoked.is_empty() {
            let snapshot = engine.export_snapshot();
            self.persist_snapshot(&snapshot)?;
        }
        Ok(engine)
    }

    pub fn max_chat_seq(&self) -> Result<i64> {
        let max_seq: i64 = self.conn.query_row(
            "SELECT COALESCE(MAX(chat_seq), 0) FROM chat_messages",
            [],
            |r| r.get(0),
        )?;
        Ok(max_seq)
    }

    pub fn append_chat_message(
        &self,
        session_id: &SessionId,
        author: &str,
        is_user: bool,
        text: &str,
        created_at_utc_ms: i64,
    ) -> Result<i64> {
        let seq = self.max_chat_seq()? + 1;
        let client_msg_id = format!("direct-{seq}");
        self.append_chat_message_ordered(
            session_id,
            author,
            is_user,
            text,
            created_at_utc_ms,
            seq,
            &client_msg_id,
        )
    }

    /// Inserts a chat message with a pre-assigned logical sequence and idempotency key.
    /// Retrying the same `client_msg_id` is a safe no-op that preserves original chronology.
    #[allow(clippy::too_many_arguments)]
    pub fn append_chat_message_ordered(
        &self,
        session_id: &SessionId,
        author: &str,
        is_user: bool,
        text: &str,
        created_at_utc_ms: i64,
        chat_seq: i64,
        client_msg_id: &str,
    ) -> Result<i64> {
        let inserted = self.conn.execute(
            "INSERT INTO chat_messages (
                session_id, author, is_user, text, created_at_utc_ms, chat_seq, client_msg_id
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
             ON CONFLICT(client_msg_id) DO NOTHING",
            params![
                session_id.as_str(),
                author,
                if is_user { 1 } else { 0 },
                text,
                created_at_utc_ms,
                chat_seq,
                client_msg_id,
            ],
        )?;
        if inserted == 1 {
            return Ok(self.conn.last_insert_rowid());
        }

        // Conflict on client_msg_id: allow ONLY an identical replay; never silently drop
        // or overwrite a different message that collided on the same key.
        let (existing_id, ex_session, ex_author, ex_is_user, ex_text, ex_seq): (
            i64,
            String,
            String,
            i64,
            String,
            i64,
        ) = self.conn.query_row(
            "SELECT id, session_id, author, is_user, text, COALESCE(chat_seq, id)
             FROM chat_messages WHERE client_msg_id = ?1",
            params![client_msg_id],
            |r| {
                Ok((
                    r.get(0)?,
                    r.get(1)?,
                    r.get(2)?,
                    r.get(3)?,
                    r.get(4)?,
                    r.get(5)?,
                ))
            },
        )?;
        let expected_is_user = if is_user { 1 } else { 0 };
        if ex_session == session_id.as_str()
            && ex_author == author
            && ex_is_user == expected_is_user
            && ex_seq == chat_seq
            && ex_text == text
        {
            return Ok(existing_id);
        }
        Err(anyhow!(
            "client_msg_id conflict '{client_msg_id}': existing record differs \
             (session='{ex_session}' vs '{}', author='{ex_author}' vs '{author}', \
             is_user={ex_is_user} vs {expected_is_user}, chat_seq={ex_seq} vs {chat_seq}, \
             text_match={})",
            session_id.as_str(),
            ex_text == text
        ))
    }

    pub fn load_chat_messages(&self, session_id: &SessionId) -> Result<Vec<StoredChatMessage>> {
        let mut stmt = self.conn.prepare(
            "SELECT id, session_id, author, is_user, text, created_at_utc_ms,
                    COALESCE(chat_seq, id), COALESCE(client_msg_id, 'legacy-' || id)
             FROM chat_messages WHERE session_id = ?1 ORDER BY COALESCE(chat_seq, id) ASC, id ASC",
        )?;
        let rows = stmt.query_map(params![session_id.as_str()], |r| {
            Ok(StoredChatMessage {
                id: r.get(0)?,
                session_id: SessionId::new(r.get::<_, String>(1)?),
                author: r.get(2)?,
                is_user: r.get::<_, i64>(3)? != 0,
                text: r.get(4)?,
                created_at_utc_ms: r.get(5)?,
                chat_seq: r.get(6)?,
                client_msg_id: r.get(7)?,
            })
        })?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row?);
        }
        Ok(out)
    }

    pub fn load_all_chat_messages(&self) -> Result<Vec<StoredChatMessage>> {
        let mut stmt = self.conn.prepare(
            "SELECT id, session_id, author, is_user, text, created_at_utc_ms,
                    COALESCE(chat_seq, id), COALESCE(client_msg_id, 'legacy-' || id)
             FROM chat_messages ORDER BY COALESCE(chat_seq, id) ASC, id ASC",
        )?;
        let rows = stmt.query_map([], |r| {
            Ok(StoredChatMessage {
                id: r.get(0)?,
                session_id: SessionId::new(r.get::<_, String>(1)?),
                author: r.get(2)?,
                is_user: r.get::<_, i64>(3)? != 0,
                text: r.get(4)?,
                created_at_utc_ms: r.get(5)?,
                chat_seq: r.get(6)?,
                client_msg_id: r.get(7)?,
            })
        })?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row?);
        }
        Ok(out)
    }

    pub fn event_count(&self) -> Result<usize> {
        let n: i64 = self
            .conn
            .query_row("SELECT COUNT(*) FROM events", [], |r| r.get(0))?;
        Ok(n as usize)
    }

    pub fn task_state_counts(&self) -> Result<Vec<(TaskState, usize)>> {
        let mut stmt = self
            .conn
            .prepare("SELECT state, COUNT(*) FROM tasks GROUP BY state")?;
        let rows = stmt.query_map([], |r| {
            let s: String = r.get(0)?;
            let count: i64 = r.get(1)?;
            Ok((s, count as usize))
        })?;
        let mut out = Vec::new();
        for row in rows {
            let (s, c) = row?;
            let state: TaskState = serde_json::from_str(&s)?;
            out.push((state, c));
        }
        Ok(out)
    }
}
/// Test/diagnostic gate to pause the background SQLite writer thread deterministically.
#[derive(Debug, Clone)]
pub struct WriterGate {
    inner: Arc<(Mutex<bool>, Condvar)>,
}

impl WriterGate {
    pub fn paused() -> Self {
        Self {
            inner: Arc::new((Mutex::new(true), Condvar::new())),
        }
    }

    pub fn open() -> Self {
        Self {
            inner: Arc::new((Mutex::new(false), Condvar::new())),
        }
    }

    pub fn release(&self) {
        let (lock, cv) = &*self.inner;
        let mut paused = lock.lock().expect("writer gate poisoned");
        *paused = false;
        cv.notify_all();
    }

    pub fn pause(&self) {
        let (lock, _) = &*self.inner;
        let mut paused = lock.lock().expect("writer gate poisoned");
        *paused = true;
    }

    fn wait_until_open(&self) {
        let (lock, cv) = &*self.inner;
        let mut paused = lock.lock().expect("writer gate poisoned");
        while *paused {
            paused = cv.wait(paused).expect("writer gate poisoned");
        }
    }
}

/// Signal notified via RAII when the background SQLite writer thread actually exits.
#[derive(Debug, Clone)]
pub struct WorkerExitSignal {
    inner: Arc<(Mutex<bool>, Condvar)>,
}

impl WorkerExitSignal {
    fn new() -> Self {
        Self {
            inner: Arc::new((Mutex::new(false), Condvar::new())),
        }
    }

    fn mark_exited(&self) {
        let (lock, cv) = &*self.inner;
        let mut exited = lock.lock().expect("exit signal poisoned");
        *exited = true;
        cv.notify_all();
    }

    pub fn is_exited(&self) -> bool {
        let (lock, _) = &*self.inner;
        *lock.lock().expect("exit signal poisoned")
    }

    pub fn wait_until_exited(&self, timeout: Duration) -> bool {
        let (lock, cv) = &*self.inner;
        let deadline = Instant::now() + timeout;
        let mut exited = lock.lock().expect("exit signal poisoned");
        while !*exited {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return false;
            }
            let (guard, result) = cv
                .wait_timeout(exited, remaining)
                .expect("exit signal poisoned");
            exited = guard;
            if result.timed_out() && !*exited {
                return false;
            }
        }
        true
    }
}

struct ExitNotifier(WorkerExitSignal);

impl Drop for ExitNotifier {
    fn drop(&mut self) {
        self.0.mark_exited();
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingChatWrite {
    pub pending_id: u64,
    pub session_id: SessionId,
    pub author: String,
    pub is_user: bool,
    pub text: String,
    pub created_at_utc_ms: i64,
    pub chat_seq: i64,
    pub client_msg_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StorageAck {
    Committed { pending_id: u64 },
    Failed { pending_id: u64, error: String },
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct StorageShutdownSummary {
    pub pending_remaining: usize,
    pub failed_count: usize,
    pub last_error: Option<String>,
    pub timed_out: bool,
}

enum StorageMsg {
    AppendChat(PendingChatWrite),
    PersistSnapshot { snapshot: Box<EngineSnapshot> },
}

/// Non-blocking bounded single-writer SQLite actor.
/// Shutdown closes the channel sender directly (never needs free queue capacity)
/// and enforces a strict wall-clock wait limit without ever blocking forever in `join`.
pub struct StorageActor {
    tx: Option<mpsc::SyncSender<StorageMsg>>,
    ack_rx: mpsc::Receiver<StorageAck>,
    shutdown_requested: Arc<AtomicBool>,
    exit_signal: WorkerExitSignal,
    handle: Option<thread::JoinHandle<()>>,
    next_pending_id: u64,
    unconfirmed: BTreeMap<u64, PendingChatWrite>,
    failed: BTreeMap<u64, String>,
    last_error: Option<String>,
}

impl StorageActor {
    pub fn spawn(store: SqliteStore) -> Self {
        Self::spawn_with_options(store, DEFAULT_QUEUE_CAPACITY, None)
    }

    pub fn spawn_with_options(
        store: SqliteStore,
        capacity: usize,
        gate: Option<WriterGate>,
    ) -> Self {
        Self::spawn_with_lock(store, capacity, gate, None)
    }

    pub fn spawn_with_lock(
        store: SqliteStore,
        capacity: usize,
        gate: Option<WriterGate>,
        db_lock: Option<DbExclusiveLock>,
    ) -> Self {
        let cap = capacity.max(1);
        let (tx, rx) = mpsc::sync_channel::<StorageMsg>(cap);
        let (ack_tx, ack_rx) = mpsc::channel::<StorageAck>();
        let shutdown_requested = Arc::new(AtomicBool::new(false));
        let worker_shutdown = shutdown_requested.clone();
        let exit_signal = WorkerExitSignal::new();
        let worker_exit = exit_signal.clone();

        let handle = thread::Builder::new()
            .name("batonloom-sqlite-writer".to_owned())
            .spawn(move || {
                // Drop order matters: close `store`, then release `_db_lock`,
                // and ONLY THEN signal `_notify_exit`.
                let _notify_exit = ExitNotifier(worker_exit);
                let _db_lock = db_lock;
                let mut store = store;
                while let Ok(msg) = rx.recv() {
                    if let Some(ref g) = gate {
                        g.wait_until_open();
                    }
                    if worker_shutdown.load(Ordering::SeqCst) {
                        if let StorageMsg::AppendChat(w) = msg {
                            let _ = ack_tx.send(StorageAck::Failed {
                                pending_id: w.pending_id,
                                error: "Write aborted while the DB writer thread was stopping"
                                    .to_owned(),
                            });
                        }
                        break;
                    }
                    match msg {
                        StorageMsg::AppendChat(w) => {
                            let res = store.append_chat_message_ordered(
                                &w.session_id,
                                &w.author,
                                w.is_user,
                                &w.text,
                                w.created_at_utc_ms,
                                w.chat_seq,
                                &w.client_msg_id,
                            );
                            let ack = match res {
                                Ok(_) => StorageAck::Committed {
                                    pending_id: w.pending_id,
                                },
                                Err(err) => StorageAck::Failed {
                                    pending_id: w.pending_id,
                                    error: err.to_string(),
                                },
                            };
                            let _ = ack_tx.send(ack);
                        }
                        StorageMsg::PersistSnapshot { snapshot } => {
                            let _ = store.persist_snapshot(&snapshot);
                        }
                    }
                }
            })
            .expect("failed to spawn sqlite writer thread");

        Self {
            tx: Some(tx),
            ack_rx,
            shutdown_requested,
            exit_signal,
            handle: Some(handle),
            next_pending_id: 1,
            unconfirmed: BTreeMap::new(),
            failed: BTreeMap::new(),
            last_error: None,
        }
    }

    pub fn exit_signal(&self) -> WorkerExitSignal {
        self.exit_signal.clone()
    }

    /// Enqueues a chat write with pre-allocated logical sequence and idempotency key.
    /// Never blocks the UI thread.
    #[allow(clippy::too_many_arguments)]
    pub fn try_append_chat(
        &mut self,
        session_id: SessionId,
        author: impl Into<String>,
        is_user: bool,
        text: impl Into<String>,
        created_at_utc_ms: i64,
        chat_seq: i64,
        client_msg_id: impl Into<String>,
    ) -> (u64, Option<String>) {
        let pending_id = self.next_pending_id;
        self.next_pending_id += 1;
        let write = PendingChatWrite {
            pending_id,
            session_id,
            author: author.into(),
            is_user,
            text: text.into(),
            created_at_utc_ms,
            chat_seq,
            client_msg_id: client_msg_id.into(),
        };
        let err = self.enqueue_write(write);
        (pending_id, err)
    }

    fn enqueue_write(&mut self, write: PendingChatWrite) -> Option<String> {
        let id = write.pending_id;
        self.unconfirmed.insert(id, write.clone());
        let Some(tx) = self.tx.as_ref() else {
            let msg = "DB writer thread stopped".to_owned();
            self.failed.insert(id, msg.clone());
            self.last_error = Some(msg.clone());
            return Some(msg);
        };
        match tx.try_send(StorageMsg::AppendChat(write)) {
            Ok(()) => None,
            Err(TrySendError::Full(_)) => {
                let msg = "DB write queue is full".to_owned();
                self.failed.insert(id, msg.clone());
                self.last_error = Some(msg.clone());
                Some(msg)
            }
            Err(TrySendError::Disconnected(_)) => {
                let msg = "DB writer thread stopped".to_owned();
                self.failed.insert(id, msg.clone());
                self.last_error = Some(msg.clone());
                Some(msg)
            }
        }
    }

    /// Retries ONLY failed SQLite chat writes using their ORIGINAL `(chat_seq, client_msg_id)`.
    /// Never dispatches anything to agents.
    pub fn retry_failed(&mut self) -> Vec<(u64, Option<String>)> {
        let ids: Vec<u64> = self.failed.keys().copied().collect();
        let mut results = Vec::new();
        for id in ids {
            if let Some(write) = self.unconfirmed.get(&id).cloned() {
                self.failed.remove(&id);
                let err = self.enqueue_write(write);
                results.push((id, err));
            }
        }
        if self.failed.is_empty() {
            self.last_error = None;
        }
        results
    }

    pub fn try_persist_snapshot(&mut self, snapshot: EngineSnapshot) -> Option<String> {
        let Some(tx) = self.tx.as_ref() else {
            let msg = "DB writer thread stopped (snapshot)".to_owned();
            self.last_error = Some(msg.clone());
            return Some(msg);
        };
        match tx.try_send(StorageMsg::PersistSnapshot {
            snapshot: Box::new(snapshot),
        }) {
            Ok(()) => None,
            Err(TrySendError::Full(_)) => {
                let msg = "DB write queue is full (snapshot)".to_owned();
                self.last_error = Some(msg.clone());
                Some(msg)
            }
            Err(TrySendError::Disconnected(_)) => {
                let msg = "DB writer thread stopped (snapshot)".to_owned();
                self.last_error = Some(msg.clone());
                Some(msg)
            }
        }
    }

    pub fn poll_acks(&mut self) -> Vec<StorageAck> {
        let mut acks = Vec::new();
        while let Ok(ack) = self.ack_rx.try_recv() {
            match &ack {
                StorageAck::Committed { pending_id } => {
                    self.unconfirmed.remove(pending_id);
                    self.failed.remove(pending_id);
                }
                StorageAck::Failed { pending_id, error } => {
                    self.failed.insert(*pending_id, error.clone());
                    self.last_error = Some(error.clone());
                }
            }
            acks.push(ack);
        }
        if self.failed.is_empty() {
            self.last_error = None;
        }
        acks
    }

    pub fn unconfirmed_count(&self) -> usize {
        self.unconfirmed.len()
    }

    pub fn failed_count(&self) -> usize {
        self.failed.len()
    }

    pub fn last_error(&self) -> Option<&str> {
        self.last_error.as_deref()
    }

    /// Closes the channel immediately so shutdown never depends on free queue space,
    /// then waits strictly up to `timeout` for the worker thread to exit.
    /// If the timeout expires, the handle is detached and unconfirmed writes are reported honestly.
    pub fn flush_and_shutdown(mut self, timeout: Duration) -> StorageShutdownSummary {
        drop(self.tx.take());
        let exited = self.exit_signal.wait_until_exited(timeout);
        if exited {
            if let Some(handle) = self.handle.take() {
                let _ = handle.join();
            }
        } else {
            self.shutdown_requested.store(true, Ordering::SeqCst);
            let _ = self.handle.take();
            if self.last_error.is_none() {
                self.last_error = Some(
                    "Timed out stopping the DB writer thread; unconfirmed writes were not saved"
                        .to_owned(),
                );
            }
        }
        let _ = self.poll_acks();
        StorageShutdownSummary {
            pending_remaining: self.unconfirmed.len(),
            failed_count: self.failed.len(),
            last_error: self.last_error.clone(),
            timed_out: !exited,
        }
    }
}

impl Drop for StorageActor {
    fn drop(&mut self) {
        if self.handle.is_none() {
            return;
        }
        self.shutdown_requested.store(true, Ordering::SeqCst);
        drop(self.tx.take());
        if self
            .exit_signal
            .wait_until_exited(Duration::from_millis(150))
        {
            if let Some(handle) = self.handle.take() {
                let _ = handle.join();
            }
        } else {
            // Detach instead of blocking indefinitely while the writer is stalled.
            let _ = self.handle.take();
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use batonloom_core::{
        AttemptId, Clock, DomainEventKind, ErrorCode, ManualClock, OfferId, ProjectId, QuotaSignal,
        RequestId, RunId, RunStatus, SessionCapabilities, SessionStatus, SnapshotId, TaskCommand,
        TaskId,
    };
    use std::time::{SystemTime, UNIX_EPOCH};

    fn temp_db_path(label: &str) -> std::path::PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        std::env::temp_dir().join(format!("batonloom-test-{label}-{nanos}.db"))
    }

    fn seed_engine() -> (
        CoreEngine,
        ManualClock,
        ProjectId,
        RunId,
        SessionId,
        SessionId,
    ) {
        let clock = ManualClock::new(1_700_000_000_000);
        let proj = ProjectId::new("proj-sql");
        let run = RunId::new("run-sql");
        let leader = SessionId::new("sim-codex");
        let worker = SessionId::new("sim-deepseek");
        let mut engine = CoreEngine::new(LeasePolicy::default());
        engine.register_run(Run {
            id: run.clone(),
            project_id: proj.clone(),
            goal: "SQL test".to_owned(),
            leader_session_id: Some(leader.clone()),
            leader_epoch: 1,
            next_seq: 1,
            status: RunStatus::Active,
        });
        for (id, name, is_leader) in [(&leader, "Codex", true), (&worker, "DeepSeek", false)] {
            engine.register_session(SessionInfo {
                id: id.clone(),
                display_name: name.to_owned(),
                client_kind: "sim".to_owned(),
                model_label: "local-sim".to_owned(),
                is_leader,
                status: SessionStatus::Idle,
                capabilities: SessionCapabilities::simulator(),
                quota: QuotaSignal::Unknown {
                    reason: "demo".to_owned(),
                },
            });
        }
        (engine, clock, proj, run, leader, worker)
    }

    #[allow(clippy::too_many_arguments)]
    fn create_and_assign(
        store: &mut SqliteStore,
        engine: &mut CoreEngine,
        clock: &ManualClock,
        proj: &ProjectId,
        run: &RunId,
        leader: &SessionId,
        worker: &SessionId,
        task_id: &str,
        offer_id: &str,
    ) {
        store
            .execute_command(
                engine,
                CommandEnvelope {
                    project_id: proj.clone(),
                    run_id: run.clone(),
                    sender: leader.clone(),
                    request_id: RequestId::new(format!("r-c-{task_id}")),
                    command: TaskCommand::CreateTask {
                        task_id: TaskId::new(task_id),
                        leader_epoch: 1,
                        goal: "Goal".to_owned(),
                        acceptance: vec![],
                        scope: vec![],
                        dependencies: vec![],
                    },
                },
                clock.now(),
            )
            .unwrap();
        store
            .execute_command(
                engine,
                CommandEnvelope {
                    project_id: proj.clone(),
                    run_id: run.clone(),
                    sender: leader.clone(),
                    request_id: RequestId::new(format!("r-a-{task_id}")),
                    command: TaskCommand::AssignTask {
                        task_id: TaskId::new(task_id),
                        leader_epoch: 1,
                        expected_revision: 1,
                        target: worker.clone(),
                        offer_id: OfferId::new(offer_id),
                        reason: None,
                    },
                },
                clock.now(),
            )
            .unwrap();
    }

    #[test]
    fn r1_lease_expiry_persists_recovering_immediately_without_restart() {
        let path = temp_db_path("r1-lease-expiry");
        let (mut engine, clock, proj, run, leader, worker) = seed_engine();
        let mut store = SqliteStore::open(&path).unwrap();
        store.persist_snapshot(&engine.export_snapshot()).unwrap();

        create_and_assign(
            &mut store,
            &mut engine,
            &clock,
            &proj,
            &run,
            &leader,
            &worker,
            "t-r1",
            "off-r1",
        );
        store
            .execute_command(
                &mut engine,
                CommandEnvelope {
                    project_id: proj.clone(),
                    run_id: run.clone(),
                    sender: worker.clone(),
                    request_id: RequestId::new("r-cl"),
                    command: TaskCommand::ClaimTask {
                        task_id: TaskId::new("t-r1"),
                        offer_id: OfferId::new("off-r1"),
                        expected_revision: 2,
                        attempt_id: AttemptId::new("att-r1"),
                    },
                },
                clock.now(),
            )
            .unwrap();
        let events_before = store.event_count().unwrap();

        // Advance to exact lease expiry boundary (now == lease_deadline).
        clock.advance_ms(60_000);
        let err = store
            .execute_command(
                &mut engine,
                CommandEnvelope {
                    project_id: proj.clone(),
                    run_id: run.clone(),
                    sender: worker.clone(),
                    request_id: RequestId::new("r-renew-expired"),
                    command: TaskCommand::RenewLease {
                        task_id: TaskId::new("t-r1"),
                        attempt_id: AttemptId::new("att-r1"),
                        epoch: 1,
                    },
                },
                clock.now(),
            )
            .unwrap_err();
        match err {
            StorageError::Core(c) => assert_eq!(c.code, ErrorCode::LeaseExpired),
            other => panic!("expected Core(LeaseExpired), got {other}"),
        }

        // Read raw DB BEFORE any restart/load_after_restart!
        let raw = store.read_raw_snapshot(LeasePolicy::default()).unwrap();
        let db_task = raw.tasks.get(&TaskId::new("t-r1")).unwrap();
        assert_eq!(db_task.state, TaskState::Recovering);
        assert_eq!(db_task.owner_session_id, None);
        assert_eq!(db_task.revision, 4);
        assert_eq!(db_task.epoch, 2);
        assert_eq!(raw.events.len(), events_before + 1);
        assert!(matches!(
            raw.events.last().unwrap().kind,
            DomainEventKind::TaskRecovering { .. }
        ));

        // Repeating the expired command or running sweep_timeouts must NOT emit a second event.
        let repeat = store
            .execute_command(
                &mut engine,
                CommandEnvelope {
                    project_id: proj,
                    run_id: run,
                    sender: worker,
                    request_id: RequestId::new("r-renew-repeat"),
                    command: TaskCommand::RenewLease {
                        task_id: TaskId::new("t-r1"),
                        attempt_id: AttemptId::new("att-r1"),
                        epoch: 1,
                    },
                },
                clock.now(),
            )
            .unwrap_err();
        match repeat {
            StorageError::Core(c) => assert_eq!(c.code, ErrorCode::StaleOwner),
            other => panic!("expected StaleOwner, got {other}"),
        }
        assert!(engine.sweep_timeouts(clock.now()).is_empty());
        assert_eq!(store.event_count().unwrap(), events_before + 1);

        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(path.with_extension("db-wal"));
        let _ = std::fs::remove_file(path.with_extension("db-shm"));
    }

    #[test]
    fn r1_offer_expiry_persists_queued_immediately_without_restart() {
        let mut store = SqliteStore::open_in_memory().unwrap();
        let (mut engine, clock, proj, run, leader, worker) = seed_engine();
        store.persist_snapshot(&engine.export_snapshot()).unwrap();

        create_and_assign(
            &mut store,
            &mut engine,
            &clock,
            &proj,
            &run,
            &leader,
            &worker,
            "t-off",
            "off-exp",
        );
        let events_before = store.event_count().unwrap();

        // Advance to exact offer deadline (45_000 ms).
        clock.advance_ms(45_000);
        let err = store
            .execute_command(
                &mut engine,
                CommandEnvelope {
                    project_id: proj.clone(),
                    run_id: run.clone(),
                    sender: worker.clone(),
                    request_id: RequestId::new("r-claim-exp"),
                    command: TaskCommand::ClaimTask {
                        task_id: TaskId::new("t-off"),
                        offer_id: OfferId::new("off-exp"),
                        expected_revision: 2,
                        attempt_id: AttemptId::new("att-exp"),
                    },
                },
                clock.now(),
            )
            .unwrap_err();
        match err {
            StorageError::Core(c) => assert_eq!(c.code, ErrorCode::OfferExpired),
            other => panic!("expected Core(OfferExpired), got {other}"),
        }

        let raw = store.read_raw_snapshot(LeasePolicy::default()).unwrap();
        let db_task = raw.tasks.get(&TaskId::new("t-off")).unwrap();
        assert_eq!(db_task.state, TaskState::Queued);
        assert_eq!(db_task.offer_id, None);
        assert_eq!(db_task.revision, 3);
        assert_eq!(raw.events.len(), events_before + 1);
        assert!(matches!(
            raw.events.last().unwrap().kind,
            DomainEventKind::OfferExpired { .. }
        ));
        assert!(engine.sweep_timeouts(clock.now()).is_empty());
        assert_eq!(store.event_count().unwrap(), events_before + 1);
    }

    #[test]
    fn r1_ordinary_rejection_does_not_write_and_abort_keeps_memory_and_disk_synced() {
        let mut store = SqliteStore::open_in_memory().unwrap();
        let (mut engine, clock, proj, run, leader, worker) = seed_engine();
        store.persist_snapshot(&engine.export_snapshot()).unwrap();

        create_and_assign(
            &mut store,
            &mut engine,
            &clock,
            &proj,
            &run,
            &leader,
            &worker,
            "t-sync",
            "off-sync",
        );
        store
            .execute_command(
                &mut engine,
                CommandEnvelope {
                    project_id: proj.clone(),
                    run_id: run.clone(),
                    sender: worker.clone(),
                    request_id: RequestId::new("r-cl-s"),
                    command: TaskCommand::ClaimTask {
                        task_id: TaskId::new("t-sync"),
                        offer_id: OfferId::new("off-sync"),
                        expected_revision: 2,
                        attempt_id: AttemptId::new("att-s"),
                    },
                },
                clock.now(),
            )
            .unwrap();
        let before_events = store.event_count().unwrap();

        // Ordinary rejection (wrong epoch) must not touch DB or memory.
        let rej = store
            .execute_command(
                &mut engine,
                CommandEnvelope {
                    project_id: proj.clone(),
                    run_id: run.clone(),
                    sender: worker.clone(),
                    request_id: RequestId::new("r-bad-epoch"),
                    command: TaskCommand::RenewLease {
                        task_id: TaskId::new("t-sync"),
                        attempt_id: AttemptId::new("att-s"),
                        epoch: 99,
                    },
                },
                clock.now(),
            )
            .unwrap_err();
        assert!(matches!(rej, StorageError::Core(c) if c.code == ErrorCode::StaleOwner));
        assert_eq!(store.event_count().unwrap(), before_events);
        assert_eq!(
            engine.task(&TaskId::new("t-sync")).unwrap().state,
            TaskState::Running
        );

        // Simulated commit abort during mandatory expiry transition keeps BOTH memory and DB in Running.
        clock.advance_ms(60_000);
        let aborted = store.execute_command_inner(
            &mut engine,
            CommandEnvelope {
                project_id: proj,
                run_id: run,
                sender: worker,
                request_id: RequestId::new("r-abort-exp"),
                command: TaskCommand::RenewLease {
                    task_id: TaskId::new("t-sync"),
                    attempt_id: AttemptId::new("att-s"),
                    epoch: 1,
                },
            },
            clock.now(),
            true,
        );
        assert!(matches!(aborted, Err(StorageError::Db(_))));
        assert_eq!(
            engine.task(&TaskId::new("t-sync")).unwrap().state,
            TaskState::Running
        );
        let raw = store.read_raw_snapshot(LeasePolicy::default()).unwrap();
        assert_eq!(raw.tasks[&TaskId::new("t-sync")].state, TaskState::Running);
        assert_eq!(raw.events.len(), before_events);
    }

    #[test]
    fn reopen_preserves_order_state_and_idempotency() {
        let path = temp_db_path("reopen");
        let (mut engine, clock, proj, run, leader, worker) = seed_engine();

        let create = CommandEnvelope {
            project_id: proj.clone(),
            run_id: run.clone(),
            sender: leader.clone(),
            request_id: RequestId::new("r-create"),
            command: TaskCommand::CreateTask {
                task_id: TaskId::new("t-1"),
                leader_epoch: 1,
                goal: "Write parser".to_owned(),
                acceptance: vec!["passes".to_owned()],
                scope: vec!["src/".to_owned()],
                dependencies: vec![],
            },
        };
        let assign = CommandEnvelope {
            project_id: proj.clone(),
            run_id: run.clone(),
            sender: leader,
            request_id: RequestId::new("r-assign"),
            command: TaskCommand::AssignTask {
                task_id: TaskId::new("t-1"),
                leader_epoch: 1,
                expected_revision: 1,
                target: worker.clone(),
                offer_id: OfferId::new("off-1"),
                reason: None,
            },
        };

        {
            let mut store = SqliteStore::open(&path).unwrap();
            assert_eq!(store.schema_version().unwrap(), SCHEMA_VERSION);
            store.persist_snapshot(&engine.export_snapshot()).unwrap();
            store
                .execute_command(&mut engine, create.clone(), clock.now())
                .unwrap();
            store
                .execute_command(&mut engine, assign, clock.now())
                .unwrap();
            store
                .append_chat_message(&worker, "You", true, "Hello!", clock.now().utc_ms)
                .unwrap();
        }

        {
            let mut store = SqliteStore::open(&path).unwrap();
            let mut restored = store
                .load_after_restart(LeasePolicy::default(), clock.now())
                .unwrap();
            assert_eq!(restored.events().len(), 2);
            assert_eq!(restored.events()[0].seq, 1);
            assert_eq!(restored.events()[1].seq, 2);
            let t = restored.task(&TaskId::new("t-1")).unwrap();
            assert_eq!(t.state, TaskState::Offered);
            assert_eq!(t.revision, 2);

            let replay = store
                .execute_command(&mut restored, create, clock.now())
                .unwrap();
            assert!(replay.receipt.replayed);
            assert_eq!(restored.events().len(), 2);

            let msgs = store.load_chat_messages(&worker).unwrap();
            assert_eq!(msgs.len(), 1);
            assert_eq!(msgs[0].text, "Hello!");
        }

        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(path.with_extension("db-wal"));
        let _ = std::fs::remove_file(path.with_extension("db-shm"));
    }

    #[test]
    fn aborted_transaction_leaves_no_partial_state() {
        let mut store = SqliteStore::open_in_memory().unwrap();
        let (mut engine, clock, proj, run, leader, _worker) = seed_engine();
        store.persist_snapshot(&engine.export_snapshot()).unwrap();
        assert_eq!(store.event_count().unwrap(), 0);

        engine
            .apply(
                CommandEnvelope {
                    project_id: proj,
                    run_id: run,
                    sender: leader,
                    request_id: RequestId::new("r-aborted"),
                    command: TaskCommand::CreateTask {
                        task_id: TaskId::new("t-abort"),
                        leader_epoch: 1,
                        goal: "Should roll back".to_owned(),
                        acceptance: vec![],
                        scope: vec![],
                        dependencies: vec![],
                    },
                },
                clock.now(),
            )
            .unwrap();

        let err = store.persist_snapshot_inner(&engine.export_snapshot(), true);
        assert!(err.is_err());
        assert_eq!(store.event_count().unwrap(), 0);
        let reloaded = store
            .load_after_restart(LeasePolicy::default(), clock.now())
            .unwrap();
        assert!(reloaded.task(&TaskId::new("t-abort")).is_none());
    }

    #[test]
    fn restart_revokes_running_lease_and_blocks_stale_owner() {
        let path = temp_db_path("restart-lease");
        let (mut engine, clock, proj, run, leader, worker) = seed_engine();

        {
            let mut store = SqliteStore::open(&path).unwrap();
            store.persist_snapshot(&engine.export_snapshot()).unwrap();
            create_and_assign(
                &mut store,
                &mut engine,
                &clock,
                &proj,
                &run,
                &leader,
                &worker,
                "t-run",
                "off-r",
            );
            store
                .execute_command(
                    &mut engine,
                    CommandEnvelope {
                        project_id: proj.clone(),
                        run_id: run.clone(),
                        sender: worker.clone(),
                        request_id: RequestId::new("r-cl"),
                        command: TaskCommand::ClaimTask {
                            task_id: TaskId::new("t-run"),
                            offer_id: OfferId::new("off-r"),
                            expected_revision: 2,
                            attempt_id: AttemptId::new("att-r"),
                        },
                    },
                    clock.now(),
                )
                .unwrap();
        }

        {
            let mut store = SqliteStore::open(&path).unwrap();
            let mut restored = store
                .load_after_restart(LeasePolicy::default(), clock.advance_ms(1_000))
                .unwrap();
            let task = restored.task(&TaskId::new("t-run")).unwrap();
            assert_eq!(task.state, TaskState::Recovering);
            assert_eq!(task.epoch, 2);
            assert_eq!(task.owner_session_id, None);

            let err = restored
                .apply(
                    CommandEnvelope {
                        project_id: proj,
                        run_id: run,
                        sender: worker,
                        request_id: RequestId::new("r-late-cp"),
                        command: TaskCommand::SaveCheckpoint {
                            task_id: TaskId::new("t-run"),
                            attempt_id: AttemptId::new("att-r"),
                            epoch: 1,
                            expected_revision: 3,
                            snapshot_id: SnapshotId::new("snap-late"),
                            summary: "late".to_owned(),
                            snapshot_kind: batonloom_core::SnapshotRefKind::SyntheticTestRef,
                        },
                    },
                    clock.now(),
                )
                .unwrap_err();
            assert_eq!(err.code, ErrorCode::StaleOwner);
        }

        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(path.with_extension("db-wal"));
        let _ = std::fs::remove_file(path.with_extension("db-shm"));
    }

    #[test]
    fn r6_migrates_legacy_v1_chat_messages_without_chat_seq() {
        let path = temp_db_path("r6-migrate-v1");
        let worker = SessionId::new("sim-deepseek");
        {
            let conn = Connection::open(&path).unwrap();
            conn.execute_batch(
                "
                CREATE TABLE schema_meta (
                    id INTEGER PRIMARY KEY CHECK (id = 1),
                    version INTEGER NOT NULL
                );
                INSERT INTO schema_meta (id, version) VALUES (1, 1);
                CREATE TABLE chat_messages (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    session_id TEXT NOT NULL,
                    author TEXT NOT NULL,
                    is_user INTEGER NOT NULL,
                    text TEXT NOT NULL,
                    created_at_utc_ms INTEGER NOT NULL
                );
                INSERT INTO chat_messages (session_id, author, is_user, text, created_at_utc_ms)
                VALUES ('sim-deepseek', 'You', 1, 'old-1', 100);
                INSERT INTO chat_messages (session_id, author, is_user, text, created_at_utc_ms)
                VALUES ('sim-deepseek', 'DeepSeek', 0, 'old-2', 101);
                ",
            )
            .unwrap();
        }

        let store = SqliteStore::open(&path).unwrap();
        assert_eq!(store.schema_version().unwrap(), SCHEMA_VERSION);
        assert_eq!(store.max_chat_seq().unwrap(), 2);
        let msgs = store.load_chat_messages(&worker).unwrap();
        assert_eq!(msgs.len(), 2);
        assert_eq!(msgs[0].text, "old-1");
        assert_eq!(msgs[0].chat_seq, 1);
        assert_eq!(msgs[1].text, "old-2");
        assert_eq!(msgs[1].chat_seq, 2);

        // New ordered insert continues strictly from 3, and duplicate client_msg_id is ignored.
        let id1 = store
            .append_chat_message_ordered(&worker, "You", true, "new-3", 50, 3, "cli-new-3")
            .unwrap();
        let id2 = store
            .append_chat_message_ordered(&worker, "You", true, "new-3", 50, 3, "cli-new-3")
            .unwrap();
        assert_eq!(id1, id2);
        let msgs_after = store.load_chat_messages(&worker).unwrap();
        assert_eq!(msgs_after.len(), 3);
        assert_eq!(msgs_after[2].text, "new-3");
        assert_eq!(msgs_after[2].chat_seq, 3);

        drop(store);
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(path.with_extension("db-wal"));
        let _ = std::fs::remove_file(path.with_extension("db-shm"));
    }

    #[test]
    fn r7_flush_and_shutdown_respects_timeout_with_full_queue_and_exits_after_release() {
        let store = SqliteStore::open_in_memory().unwrap();
        let gate = WriterGate::paused();
        let mut actor = StorageActor::spawn_with_options(store, 1, Some(gate.clone()));
        let exit = actor.exit_signal();

        // Push 3 writes on capacity=1 so queue overflows regardless of whether
        // the worker already popped m1 into the paused gate.
        let _ = actor.try_append_chat(SessionId::new("s1"), "You", true, "m1", 1, 1, "c1");
        let _ = actor.try_append_chat(SessionId::new("s1"), "You", true, "m2", 2, 2, "c2");
        let (_, err3) = actor.try_append_chat(SessionId::new("s1"), "You", true, "m3", 3, 3, "c3");
        assert!(err3.is_some());

        let start = Instant::now();
        let summary = actor.flush_and_shutdown(Duration::from_millis(120));
        assert!(
            start.elapsed() < Duration::from_millis(600),
            "flush_and_shutdown exceeded bounded timeout: {:?}",
            start.elapsed()
        );
        assert!(summary.timed_out);
        assert!(summary.pending_remaining >= 2);

        gate.release();
        assert!(
            exit.wait_until_exited(Duration::from_secs(2)),
            "worker thread must exit after gate release"
        );
    }

    #[test]
    fn r7_drop_does_not_deadlock_with_full_queue_and_worker_exits_after_release() {
        let store = SqliteStore::open_in_memory().unwrap();
        let gate = WriterGate::paused();
        let mut actor = StorageActor::spawn_with_options(store, 1, Some(gate.clone()));
        let exit = actor.exit_signal();

        let _ = actor.try_append_chat(SessionId::new("s1"), "You", true, "m1", 1, 1, "c1");
        let _ = actor.try_append_chat(SessionId::new("s1"), "You", true, "m2", 2, 2, "c2");
        let (_, err3) = actor.try_append_chat(SessionId::new("s1"), "You", true, "m3", 3, 3, "c3");
        assert!(err3.is_some());

        let start = Instant::now();
        drop(actor);
        assert!(
            start.elapsed() < Duration::from_millis(600),
            "Drop exceeded bounded timeout: {:?}",
            start.elapsed()
        );

        gate.release();
        assert!(
            exit.wait_until_exited(Duration::from_secs(2)),
            "worker thread must exit after gate release on Drop"
        );
    }

    #[test]
    fn r8_client_msg_id_allows_exact_replay_and_rejects_mismatched_fields() {
        let store = SqliteStore::open_in_memory().unwrap();
        let s1 = SessionId::new("sim-deepseek");
        let s2 = SessionId::new("sim-codex");

        let id1 = store
            .append_chat_message_ordered(&s1, "You", true, "window1", 100, 3, "u-3")
            .unwrap();
        // Exact replay (even with different wall clock) returns same row without duplicate.
        let id_replay = store
            .append_chat_message_ordered(&s1, "You", true, "window1", 999, 3, "u-3")
            .unwrap();
        assert_eq!(id1, id_replay);

        // Distinct text, session, author, role flag, or logical position MUST error.
        assert!(
            store
                .append_chat_message_ordered(&s1, "You", true, "window2", 100, 3, "u-3")
                .is_err()
        );
        assert!(
            store
                .append_chat_message_ordered(&s2, "You", true, "window1", 100, 3, "u-3")
                .is_err()
        );
        assert!(
            store
                .append_chat_message_ordered(&s1, "Other", true, "window1", 100, 3, "u-3")
                .is_err()
        );
        assert!(
            store
                .append_chat_message_ordered(&s1, "You", false, "window1", 100, 3, "u-3")
                .is_err()
        );
        assert!(
            store
                .append_chat_message_ordered(&s1, "You", true, "window1", 100, 4, "u-3")
                .is_err()
        );

        // Original row stays completely intact.
        let msgs = store.load_chat_messages(&s1).unwrap();
        assert_eq!(msgs.len(), 1);
        assert_eq!(msgs[0].text, "window1");
        assert_eq!(msgs[0].chat_seq, 3);
    }

    #[test]
    fn r8_lock_rejects_same_file_via_absolute_and_relative_paths_and_allows_distinct_files() {
        let dir = temp_db_path("r8-lock-dir");
        std::fs::create_dir_all(&dir).unwrap();
        let db1 = dir.join("one.db");
        let db2 = dir.join("two.db");
        let abs_dot = dir.join(".").join("one.db");

        let lock1 = DbExclusiveLock::acquire(&db1).unwrap();
        // Same file via normalized absolute path -> rejected.
        assert!(DbExclusiveLock::acquire(&abs_dot).is_err());
        assert!(DbExclusiveLock::check_available_if_exists(&abs_dot).is_err());

        // Relative path to the same file -> rejected.
        let cwd = std::env::current_dir().unwrap();
        let _ = cwd; // ensure we never mutate global cwd across parallel tests
        let parent_rel = dir.join("sub");
        std::fs::create_dir_all(&parent_rel).unwrap();
        let dotdot = parent_rel.join("..").join("one.db");
        assert!(DbExclusiveLock::acquire(&dotdot).is_err());

        // Different DB file succeeds concurrently.
        let lock2 = DbExclusiveLock::acquire(&db2).unwrap();
        drop(lock2);

        // Releasing lock1 allows clean re-acquisition.
        drop(lock1);
        let lock1_again = DbExclusiveLock::acquire(&db1).unwrap();
        drop(lock1_again);

        let _ = std::fs::remove_dir_all(&dir);
    }
}
