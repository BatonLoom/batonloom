use crate::adapters::{
    ANTIGRAVITY_ADAPTER_ID, ANTIGRAVITY_ADAPTER_LABEL, ANTIGRAVITY_DEFAULT_TURN_TIMEOUT_SECS,
    ANTIGRAVITY_MAX_TURN_TIMEOUT_SECS, ANTIGRAVITY_MIN_TURN_TIMEOUT_SECS, AntigravityDiscovery,
    AntigravityDriver, AntigravityNotice, AntigravityTurnMeta, CODEX_ADAPTER_ID,
    CODEX_ADAPTER_LABEL, CodexDriver, DriverKind, DriverLimits, ProcessDriver, ProcessRunRequest,
    ResumeContext, SessionScope, TurnContext, TurnEvent, antigravity_driver_limits,
    builtin_antigravity_digest, builtin_antigravity_manifest, builtin_codex_digest,
    builtin_codex_manifest, discover_antigravity_executable, discover_codex_executable,
    live::{
        APPROVAL_TIMEOUT, ApprovalBroker, ApprovalDecision, ApprovalRequest, LiveTurn,
        antigravity_is_live,
    },
    manifest::TeamToolsMode,
    plan_launch,
};
use crate::coordination::{CallerContext, CoordError, CoordErrorCode, CoordinationService};
use crate::ipc::crypto::{hex_encode, random_bytes, sha256_hex};
use crate::ipc::invite::InviteManager;
use crate::sessions::approvals::{ApprovalBook, parse_decision};
use crate::sessions::profiles::{
    self, ImportedAdapterRecord, PermissionScope, PlanPreview, ProfileRecord, TrustGrantRecord,
};
use crate::sessions::store::{
    self, ManagedEventRecord, ManagedSessionRecord, ManagedTurnRecord, TurnState,
};
use crate::sessions::team::{self, TeamBinding};
use serde_json::{Value, json};
use std::collections::{BTreeMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc::{self, SyncSender, TrySendError};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

mod handoff;
mod team_run;
pub use handoff::HandoffOrder;

pub const MAX_QUEUED_TURNS_PER_SESSION: usize = 32;
pub const MAX_OBSERVER_QUEUE: usize = 128;
pub const DEFAULT_TURN_TIMEOUT: Duration = Duration::from_secs(60);

pub const EVENT_TYPE_EVENT: &str = "event";
pub const EVENT_TYPE_DELTA: &str = "delta";
pub const EVENT_TYPE_RESYNC_REQUIRED: &str = "resync_required";
pub const EVENT_KIND_TURN_DELTA: &str = "turn_delta";
pub const EVENT_KIND_TURN_ACTIVITY: &str = "turn_activity";
pub const EVENT_KIND_STORAGE_ERROR: &str = "storage_error";
pub const EVENT_KIND_TEMP_ERROR: &str = "temporary_error";
pub const EVENT_KIND_TEMP_ERROR_CLEARED: &str = "temporary_error_cleared";
pub const EVENT_KIND_APPROVAL_REQUESTED: &str = "approval_requested";
pub const EVENT_KIND_APPROVAL_RESOLVED: &str = "approval_resolved";

#[derive(Clone)]
struct ObserverEntry {
    tx: SyncSender<Value>,
    overflowed: Arc<AtomicBool>,
}

struct ActiveTurnControl {
    turn_id: String,
    cancel: Arc<AtomicBool>,
}

struct SessionQueueState {
    queue: VecDeque<String>,
    active: Option<ActiveTurnControl>,
    stopped: bool,
    paused: bool,
    worker_running: bool,
    wakeup_epoch: u64,
    last_process_tree_confirmed: bool,
    last_storage_error: Option<String>,
    temporary_error: Option<String>,
    snapshot_running: bool,
    snapshot_cancel: Option<Arc<AtomicBool>>,
}

impl SessionQueueState {
    fn new() -> Self {
        Self {
            queue: VecDeque::new(),
            active: None,
            stopped: false,
            paused: false,
            worker_running: false,
            wakeup_epoch: 0,
            last_process_tree_confirmed: true,
            last_storage_error: None,
            temporary_error: None,
            snapshot_running: false,
            snapshot_cancel: None,
        }
    }
}

struct RunnerRegistry {
    sessions: BTreeMap<String, SessionQueueState>,
    shutting_down: bool,
}

impl RunnerRegistry {
    fn new() -> Self {
        Self {
            sessions: BTreeMap::new(),
            shutting_down: false,
        }
    }
}

pub type TestSyncHook = Arc<dyn Fn(&str) + Send + Sync>;

struct Inner {
    service: CoordinationService,
    state_dir: PathBuf,
    runners: Mutex<RunnerRegistry>,
    runners_cv: Condvar,
    observers: Mutex<BTreeMap<u64, ObserverEntry>>,
    next_observer_id: AtomicU64,
    spawn_counter: Arc<AtomicUsize>,
    turn_timeout: Duration,
    turn_timeout_override: Mutex<Option<Duration>>,
    antigravity_discovery_override: Mutex<Option<AntigravityDiscovery>>,
    test_sync_hook: Mutex<Option<TestSyncHook>>,
    /// Shared with the agent IPC endpoint; absent when this process does not serve agents.
    invites: Mutex<Option<Arc<Mutex<InviteManager>>>>,
    /// Turns that currently own team tools. An entry disappears as soon as the turn ends.
    team_access: Mutex<BTreeMap<String, TurnTeamAccess>>,
    approvals: ApprovalBook,
    /// One handoff at a time: two could write into the same working copy.
    handoff_lock: Mutex<()>,
}

struct TurnTeamAccess {
    session_id: String,
    worktree_dir: String,
    invite_id: Option<String>,
    caller: Option<CallerContext>,
}

#[derive(Clone)]
pub struct SessionManager {
    inner: Arc<Inner>,
}

pub struct ObserverSubscription {
    pub id: u64,
    pub rx: mpsc::Receiver<Value>,
    pub overflowed: Arc<AtomicBool>,
    inner: Arc<Inner>,
}

impl Drop for ObserverSubscription {
    fn drop(&mut self) {
        self.inner
            .observers
            .lock()
            .expect("observers")
            .remove(&self.id);
    }
}

fn gen_id(prefix: &str) -> String {
    let b = random_bytes::<8>().unwrap_or([0u8; 8]);
    format!("{prefix}-{}", hex_encode(&b))
}

fn payload_digest(session_id: &str, client_msg_id: &str, prompt_text: &str) -> String {
    let raw = serde_json::json!({
        "session_id": session_id,
        "client_msg_id": client_msg_id,
        "prompt_text": prompt_text,
    })
    .to_string();
    sha256_hex(raw.as_bytes())
}

impl Inner {
    fn broadcast(&self, ev: &ManagedEventRecord) {
        let frame = json!({
            "type": EVENT_TYPE_EVENT,
            "event_seq": ev.event_seq,
            "session_id": ev.session_id,
            "turn_id": ev.turn_id,
            "kind": ev.kind,
            "payload": ev.payload,
            "created_at_utc_ms": ev.created_at_utc_ms,
        });
        let mut stale = Vec::new();
        let map = self.observers.lock().expect("observers");
        for (&id, obs) in map.iter() {
            match obs.tx.try_send(frame.clone()) {
                Ok(()) => {}
                Err(TrySendError::Full(_)) => {
                    obs.overflowed.store(true, Ordering::SeqCst);
                }
                Err(TrySendError::Disconnected(_)) => {
                    stale.push(id);
                }
            }
        }
        drop(map);
        if !stale.is_empty() {
            let mut map = self.observers.lock().expect("observers");
            for id in stale {
                map.remove(&id);
            }
        }
    }

    fn broadcast_ephemeral(&self, session_id: &str, turn_id: &str, kind: &str, payload: Value) {
        let frame = json!({
            "type": EVENT_TYPE_DELTA,
            "session_id": session_id,
            "turn_id": turn_id,
            "kind": kind,
            "payload": payload,
        });
        let mut stale = Vec::new();
        let map = self.observers.lock().expect("observers");
        for (&id, obs) in map.iter() {
            match obs.tx.try_send(frame.clone()) {
                Ok(()) => {}
                Err(TrySendError::Full(_)) => {
                    obs.overflowed.store(true, Ordering::SeqCst);
                }
                Err(TrySendError::Disconnected(_)) => {
                    stale.push(id);
                }
            }
        }
        drop(map);
        if !stale.is_empty() {
            let mut map = self.observers.lock().expect("observers");
            for id in stale {
                map.remove(&id);
            }
        }
    }
}

impl SessionManager {
    pub fn new(service: CoordinationService, state_dir: PathBuf) -> Result<Self, CoordError> {
        let inner = Arc::new(Inner {
            service,
            state_dir,
            runners: Mutex::new(RunnerRegistry::new()),
            runners_cv: Condvar::new(),
            observers: Mutex::new(BTreeMap::new()),
            next_observer_id: AtomicU64::new(1),
            spawn_counter: Arc::new(AtomicUsize::new(0)),
            turn_timeout: DEFAULT_TURN_TIMEOUT,
            turn_timeout_override: Mutex::new(None),
            antigravity_discovery_override: Mutex::new(None),
            test_sync_hook: Mutex::new(None),
            invites: Mutex::new(None),
            team_access: Mutex::new(BTreeMap::new()),
            approvals: ApprovalBook::default(),
            handoff_lock: Mutex::new(()),
        });
        let mgr = Self { inner };
        mgr.reconcile_on_startup()?;
        Ok(mgr)
    }

    /// Test-only deterministic synchronization hook (no-op in production).
    #[doc(hidden)]
    pub fn set_test_sync_hook(&self, hook: Option<TestSyncHook>) {
        *self.inner.test_sync_hook.lock().expect("test_sync_hook") = hook;
    }

    /// Test-only turn timeout override so timeout enforcement tests run fast without relaxing
    /// profile timeout validation bounds.
    #[doc(hidden)]
    pub fn set_turn_timeout_override(&self, timeout: Option<Duration>) {
        *self
            .inner
            .turn_timeout_override
            .lock()
            .expect("turn_timeout_override") = timeout;
    }

    /// Test-only Antigravity PATH discovery override for deterministic found/missing TUI tests.
    #[doc(hidden)]
    pub fn set_antigravity_discovery_override(&self, discovery: Option<AntigravityDiscovery>) {
        *self
            .inner
            .antigravity_discovery_override
            .lock()
            .expect("antigravity_discovery_override") = discovery;
    }

    #[doc(hidden)]
    pub fn is_turn_cancel_requested(&self, turn_id: &str) -> bool {
        let reg = self.inner.runners.lock().expect("runners");
        reg.sessions.values().any(|st| {
            st.active
                .as_ref()
                .is_some_and(|a| a.turn_id == turn_id && a.cancel.load(Ordering::SeqCst))
        })
    }

    pub fn spawn_count(&self) -> usize {
        self.inner.spawn_counter.load(Ordering::SeqCst)
    }

    pub fn active_turn_count(&self) -> usize {
        let reg = self.inner.runners.lock().expect("runners");
        reg.sessions.values().filter(|s| s.active.is_some()).count()
    }

    pub fn queued_turn_count(&self) -> usize {
        let reg = self.inner.runners.lock().expect("runners");
        reg.sessions.values().map(|s| s.queue.len()).sum()
    }

    pub fn subscribe(&self) -> ObserverSubscription {
        let (tx, rx) = mpsc::sync_channel(MAX_OBSERVER_QUEUE);
        let overflowed = Arc::new(AtomicBool::new(false));
        let id = self.inner.next_observer_id.fetch_add(1, Ordering::SeqCst);
        self.inner.observers.lock().expect("observers").insert(
            id,
            ObserverEntry {
                tx,
                overflowed: Arc::clone(&overflowed),
            },
        );
        ObserverSubscription {
            id,
            rx,
            overflowed,
            inner: Arc::clone(&self.inner),
        }
    }

    fn reconcile_on_startup(&self) -> Result<(), CoordError> {
        team::remove_leftover_configs(&self.inner.state_dir);
        let (events, restored_queues, stopped_sessions) =
            self.inner.service.run_db_tx(|sqlite, now, _abort| {
                let tx = sqlite
                    .conn_mut()
                    .transaction()
                    .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
                let mut emitted = Vec::new();
                let mut restored: BTreeMap<String, VecDeque<String>> = BTreeMap::new();
                let turns = store::list_all_turns_on_conn(&tx)
                    .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
                let mut indet_sessions = std::collections::BTreeSet::new();
                for mut t in turns {
                    match t.state {
                        TurnState::MayHaveBeenSent => {
                            t.state = TurnState::Indeterminate;
                            t.error_json = Some(
                                json!({
                                    "code": "indeterminate",
                                    "message": "daemon restarted before turn outcome was confirmed; no automatic retry"
                                })
                                .to_string(),
                            );
                            t.process_tree_confirmed = false;
                            t.updated_at_utc_ms = now.utc_ms;
                            store::update_managed_turn_on_conn(&tx, &t)
                                .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
                            let ev = store::append_managed_event_on_conn(
                                &tx,
                                Some(&t.session_id),
                                Some(&t.turn_id),
                                "turn_indeterminate",
                                &json!({
                                    "turn_id": t.turn_id,
                                    "session_id": t.session_id,
                                    "state": "indeterminate",
                                    "reason": "daemon restarted before outcome was confirmed"
                                }),
                                now.utc_ms,
                            )
                            .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
                            indet_sessions.insert(t.session_id.clone());
                            emitted.push(ev);
                        }
                        TurnState::Prepared => {
                            // Revert prepared -> queued (paused until operator resumes).
                            t.state = TurnState::Queued;
                            t.updated_at_utc_ms = now.utc_ms;
                            store::update_managed_turn_on_conn(&tx, &t)
                                .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
                            let ev = store::append_managed_event_on_conn(
                                &tx,
                                Some(&t.session_id),
                                Some(&t.turn_id),
                                "turn_requeued",
                                &json!({
                                    "turn_id": t.turn_id,
                                    "session_id": t.session_id,
                                    "state": "queued",
                                    "queue_paused": true,
                                    "reason": "reverted prepared turn on daemon restart"
                                }),
                                now.utc_ms,
                            )
                            .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
                            restored
                                .entry(t.session_id.clone())
                                .or_default()
                                .push_back(t.turn_id.clone());
                            emitted.push(ev);
                        }
                        TurnState::Queued => {
                            restored
                                .entry(t.session_id.clone())
                                .or_default()
                                .push_back(t.turn_id.clone());
                        }
                        _ => {}
                    }
                }
                let sessions = store::list_managed_sessions_on_conn(&tx)
                    .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
                let mut stopped = std::collections::BTreeSet::new();
                for mut s in sessions {
                    if s.status == "stopped" {
                        stopped.insert(s.session_id.clone());
                        restored.remove(&s.session_id);
                        continue;
                    }
                    if s.status == "running" {
                        s.status = if indet_sessions.contains(&s.session_id) {
                            "indeterminate".to_owned()
                        } else {
                            "idle".to_owned()
                        };
                        s.updated_at_utc_ms = now.utc_ms;
                        store::upsert_managed_session_on_conn(&tx, &s)
                            .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
                    }
                }
                tx.commit()
                    .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
                Ok((emitted, restored, stopped))
            })?;
        {
            let mut reg = self.inner.runners.lock().expect("runners");
            for sid in stopped_sessions {
                let st = reg
                    .sessions
                    .entry(sid)
                    .or_insert_with(SessionQueueState::new);
                st.stopped = true;
            }
            for (sid, q) in restored_queues {
                if !q.is_empty() {
                    let st = reg
                        .sessions
                        .entry(sid)
                        .or_insert_with(SessionQueueState::new);
                    st.queue = q;
                    // Never auto-start queued turns after a daemon restart.
                    st.paused = true;
                }
            }
        }
        self.reconcile_worktree_artifacts_best_effort();
        for ev in &events {
            self.inner.broadcast(ev);
        }
        Ok(())
    }

    fn reconcile_worktree_artifacts_best_effort(&self) {
        let artifacts = self.inner.service.run_db_read(|sqlite, _now| {
            let sessions = store::list_managed_sessions(sqlite)
                .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
            let snapshots = store::list_all_worktree_snapshots_on_conn(sqlite.conn())
                .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
            Ok((sessions, snapshots))
        });
        let Ok((sessions, snapshots)) = artifacts else {
            return;
        };
        let mut refs_by_common: BTreeMap<String, std::collections::BTreeSet<String>> =
            BTreeMap::new();
        let mut recorded_worktrees = std::collections::BTreeSet::new();
        let mut live_session_components = std::collections::BTreeSet::new();
        for sess in &sessions {
            // The session id alone protects its worktree directory from
            // startup deletion even when the metadata cannot be parsed at all.
            live_session_components
                .insert(crate::gitwork::session_path_component(&sess.session_id));
            if let Some(identity) = crate::gitwork::identity_from_metadata(&sess.metadata) {
                if let Ok(canon) = Path::new(&identity.worktree_dir).canonicalize() {
                    recorded_worktrees.insert(crate::gitwork::strip_verbatim_prefix(&canon));
                }
                refs_by_common
                    .entry(identity.common_git_dir.clone())
                    .or_default();
            }
        }
        for snap in &snapshots {
            if let Some(sess) = sessions.iter().find(|s| s.session_id == snap.session_id)
                && let Some(identity) = crate::gitwork::identity_from_metadata(&sess.metadata)
            {
                refs_by_common
                    .entry(identity.common_git_dir.clone())
                    .or_default()
                    .insert(snap.ref_name.clone());
            }
        }
        for (common, live_refs) in refs_by_common {
            let _ = crate::gitwork::cleanup_orphan_snapshot_refs(
                Path::new(&common),
                &live_refs,
                &self.inner.state_dir,
            );
        }
        if let Ok(report) = crate::gitwork::cleanup_orphan_worktrees(
            &self.inner.state_dir,
            &recorded_worktrees,
            &live_session_components,
            None,
        ) {
            for kept in &report.kept {
                eprintln!("batonloom: orphaned worktree kept: {kept}");
            }
        }
    }

    pub fn import_adapter(
        &self,
        manifest_raw_json: String,
        source_label: String,
    ) -> Result<ImportedAdapterRecord, CoordError> {
        let state_dir = self.inner.state_dir.clone();
        self.inner.service.run_db_tx(move |sqlite, now, abort| {
            if abort {
                return Err(CoordError::storage_unavailable("injected commit abort"));
            }
            profiles::import_adapter(
                sqlite,
                &state_dir,
                &manifest_raw_json,
                &source_label,
                now.utc_ms,
            )
        })
    }

    pub fn import_adapter_from_path(
        &self,
        manifest_path: PathBuf,
        source_label: Option<String>,
    ) -> Result<ImportedAdapterRecord, CoordError> {
        let state_dir = self.inner.state_dir.clone();
        self.inner.service.run_db_tx(move |sqlite, now, _abort| {
            profiles::import_adapter_from_path(
                sqlite,
                &state_dir,
                &manifest_path,
                source_label.as_deref(),
                now.utc_ms,
            )
        })
    }

    pub fn inspect_trust_target(
        &self,
        adapter_id: String,
        executable_path: PathBuf,
        working_dir: PathBuf,
        permission_scope: PermissionScope,
    ) -> Result<profiles::TrustInspection, CoordError> {
        let aid = adapter_id.clone();
        // Step 1: fast DB metadata read (no hashing).
        let resolved = self
            .inner
            .service
            .run_db_read(move |sqlite, _now| profiles::load_adapter_meta(sqlite, &aid))?;
        // Step 2: streaming SHA-256 strictly outside the DB thread. The operator decides by this
        // digest, so the file is always read here.
        profiles::forget_program_digest(&executable_path);
        let hook = self
            .inner
            .test_sync_hook
            .lock()
            .expect("test_sync_hook")
            .clone();
        let on_chunk_cb = |_: usize| {
            if let Some(ref h) = hook {
                h("hash_chunk");
            }
        };
        let hashed = profiles::hash_trust_bindings(
            &executable_path,
            &working_dir,
            None,
            None,
            Some(&on_chunk_cb),
        )?;
        Ok(profiles::TrustInspection {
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

    /// Asks a trusted built-in CLI for its models and sign-in state. It starts no model turn.
    pub fn agent_info(
        &self,
        adapter_id: String,
        trust_grant_id: String,
        working_dir: PathBuf,
        permission_scope: PermissionScope,
    ) -> Result<Value, CoordError> {
        let (gid, aid) = (trust_grant_id.clone(), adapter_id.clone());
        let (grant, resolved) = self.inner.service.run_db_read(move |sqlite, _now| {
            profiles::read_trust_grant_for_verification(sqlite, &gid, &aid, permission_scope)
        })?;
        let hashed = profiles::hash_trust_bindings(
            Path::new(&grant.executable_path),
            &working_dir,
            resolved.manifest_copy_path.as_deref(),
            None,
            None,
        )?;
        let aid = adapter_id.clone();
        let target = self.inner.service.run_db_read(move |sqlite, _now| {
            profiles::finalize_verify_trust(
                sqlite,
                &trust_grant_id,
                &aid,
                &working_dir,
                permission_scope,
                &hashed,
            )
        })?;
        let info = crate::adapters::info::read(&adapter_id, &target.executable_path)
            .ok_or_else(|| CoordError::invalid_input("this CLI has no model list"))?;
        serde_json::to_value(info).map_err(|e| CoordError::storage_unavailable(e.to_string()))
    }

    pub fn is_session_paused(&self, session_id: &str) -> bool {
        self.inner
            .runners
            .lock()
            .expect("runners")
            .sessions
            .get(session_id)
            .is_some_and(|s| s.paused)
    }

    pub fn list_adapters(&self) -> Result<Vec<ImportedAdapterRecord>, CoordError> {
        self.inner.service.run_db_tx(|sqlite, _now, _abort| {
            let rows = store::list_imported_adapters(sqlite)
                .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
            let mut out = Vec::with_capacity(rows.len());
            for row in &rows {
                out.push(ImportedAdapterRecord::from_row(row)?);
            }
            Ok(out)
        })
    }

    pub fn grant_trust(
        &self,
        adapter_id: String,
        manifest_digest: String,
        executable_path: PathBuf,
        working_dir: PathBuf,
        permission_scope: PermissionScope,
    ) -> Result<TrustGrantRecord, CoordError> {
        let aid = adapter_id.clone();
        let expected_md = manifest_digest.clone();
        // Step 1: fast DB read of adapter metadata & copy path.
        let resolved = self.inner.service.run_db_read(move |sqlite, _now| {
            let r = profiles::load_adapter_meta(sqlite, &aid)?;
            if r.manifest_digest != expected_md {
                return Err(CoordError::policy_denied(
                    "manifest digest mismatch; re-review the adapter definition before trusting",
                ));
            }
            Ok(r)
        })?;
        // Step 2: streaming SHA-256 strictly outside the DB thread.
        let hook = self
            .inner
            .test_sync_hook
            .lock()
            .expect("test_sync_hook")
            .clone();
        let on_chunk_cb = |_: usize| {
            if let Some(ref h) = hook {
                h("hash_chunk");
            }
        };
        let hashed = profiles::hash_trust_bindings(
            &executable_path,
            &working_dir,
            resolved.manifest_copy_path.as_deref(),
            None,
            Some(&on_chunk_cb),
        )?;
        // Step 3: short DB write re-verifying adapter digest and persisting grant.
        self.inner.service.run_db_tx(move |sqlite, now, abort| {
            if abort {
                return Err(CoordError::storage_unavailable("injected commit abort"));
            }
            profiles::finalize_grant_trust(
                sqlite,
                &adapter_id,
                &manifest_digest,
                permission_scope,
                &hashed,
                now.utc_ms,
            )
        })
    }

    pub fn revoke_trust(&self, grant_id: &str) -> Result<bool, CoordError> {
        let gid = grant_id.to_owned();
        self.inner
            .service
            .run_db_tx(move |sqlite, _now, _abort| profiles::revoke_trust(sqlite, &gid))
    }

    pub fn list_trust_grants(&self) -> Result<Vec<TrustGrantRecord>, CoordError> {
        self.inner.service.run_db_tx(|sqlite, _now, _abort| {
            let rows = store::list_trust_grants(sqlite)
                .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
            Ok(rows.into_iter().map(TrustGrantRecord::from).collect())
        })
    }

    pub fn create_profile(
        &self,
        profile_id: String,
        adapter_id: String,
        label: String,
        options: BTreeMap<String, String>,
    ) -> Result<ProfileRecord, CoordError> {
        self.create_profile_with_timeout(profile_id, adapter_id, label, options, None)
    }

    pub fn create_profile_with_timeout(
        &self,
        profile_id: String,
        adapter_id: String,
        label: String,
        options: BTreeMap<String, String>,
        turn_timeout_secs: Option<u64>,
    ) -> Result<ProfileRecord, CoordError> {
        self.inner.service.run_db_tx(move |sqlite, now, abort| {
            if abort {
                return Err(CoordError::storage_unavailable("injected commit abort"));
            }
            profiles::create_profile_with_timeout(
                sqlite,
                &profile_id,
                &adapter_id,
                &label,
                &options,
                turn_timeout_secs,
                now.utc_ms,
            )
        })
    }

    pub fn update_profile(
        &self,
        profile_id: String,
        adapter_id: String,
        label: String,
        options: BTreeMap<String, String>,
    ) -> Result<ProfileRecord, CoordError> {
        self.update_profile_with_timeout(profile_id, adapter_id, label, options, None)
    }

    pub fn update_profile_with_timeout(
        &self,
        profile_id: String,
        adapter_id: String,
        label: String,
        options: BTreeMap<String, String>,
        turn_timeout_secs: Option<u64>,
    ) -> Result<ProfileRecord, CoordError> {
        self.inner.service.run_db_tx(move |sqlite, now, abort| {
            if abort {
                return Err(CoordError::storage_unavailable("injected commit abort"));
            }
            profiles::update_profile_with_timeout(
                sqlite,
                &profile_id,
                &adapter_id,
                &label,
                &options,
                turn_timeout_secs,
                now.utc_ms,
            )
        })
    }

    pub fn list_profiles(&self) -> Result<Vec<ProfileRecord>, CoordError> {
        self.inner.service.run_db_tx(|sqlite, _now, _abort| {
            let rows = store::list_profiles(sqlite)
                .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
            let mut out = Vec::with_capacity(rows.len());
            for row in rows {
                out.push(ProfileRecord::from_row(row)?);
            }
            Ok(out)
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub fn preview_plan(
        &self,
        adapter_id: String,
        options: BTreeMap<String, String>,
        working_dir: Option<PathBuf>,
        permission_scope: PermissionScope,
        trust_grant_id: Option<String>,
    ) -> Result<PlanPreview, CoordError> {
        let trust_outcome = if let (Some(gid), Some(wd)) =
            (trust_grant_id.as_deref(), working_dir.as_deref())
        {
            let gid_r = gid.to_owned();
            let aid_r = adapter_id.clone();
            // Step 1: fast DB read.
            let pre = self.inner.service.run_db_read(move |sqlite, _now| {
                profiles::read_trust_grant_for_verification(
                    sqlite,
                    &gid_r,
                    &aid_r,
                    permission_scope,
                )
            });
            match pre {
                Ok((grant, resolved)) => {
                    // Step 2: streaming SHA-256 outside DB thread.
                    match profiles::hash_trust_bindings(
                        Path::new(&grant.executable_path),
                        wd,
                        resolved.manifest_copy_path.as_deref(),
                        None,
                        None,
                    ) {
                        Ok(hashed) => {
                            let gid_v = gid.to_owned();
                            let aid_v = adapter_id.clone();
                            let wd_v = wd.to_path_buf();
                            // Step 3: short DB re-verification.
                            let res = self.inner.service.run_db_read(move |sqlite, _now| {
                                profiles::finalize_verify_trust(
                                    sqlite,
                                    &gid_v,
                                    &aid_v,
                                    &wd_v,
                                    permission_scope,
                                    &hashed,
                                )
                            });
                            match res {
                                Ok(v) => Some(Ok(v.executable_path.to_string_lossy().into_owned())),
                                Err(e) => Some(Err(e.message)),
                            }
                        }
                        Err(e) => Some(Err(e.message)),
                    }
                }
                Err(e) => Some(Err(e.message)),
            }
        } else {
            None
        };
        self.inner.service.run_db_read(move |sqlite, _now| {
            profiles::finalize_preview_plan(
                sqlite,
                &adapter_id,
                &options,
                working_dir.as_deref(),
                permission_scope,
                trust_outcome,
                None,
            )
        })
    }
    #[allow(clippy::too_many_arguments)]
    pub fn create_managed_session(
        &self,
        project_id: String,
        label: String,
        adapter_id: String,
        profile_id: String,
        profile_version: u64,
        trust_grant_id: String,
        working_dir: PathBuf,
        permission_scope: PermissionScope,
    ) -> Result<ManagedSessionRecord, CoordError> {
        self.create_managed_session_with_isolation(
            project_id,
            label,
            adapter_id,
            profile_id,
            profile_version,
            trust_grant_id,
            working_dir,
            permission_scope,
            false,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn create_managed_session_with_isolation(
        &self,
        project_id: String,
        label: String,
        adapter_id: String,
        profile_id: String,
        profile_version: u64,
        trust_grant_id: String,
        working_dir: PathBuf,
        permission_scope: PermissionScope,
        use_git_worktree: bool,
    ) -> Result<ManagedSessionRecord, CoordError> {
        let gid_r = trust_grant_id.clone();
        let aid_r = adapter_id.clone();
        let pid_r = profile_id.clone();
        // Step 1: fast DB read of profile, trust grant, and adapter metadata.
        let (grant, resolved) = self.inner.service.run_db_read(move |sqlite, _now| {
            let profile_row = store::get_profile(sqlite, &pid_r, profile_version)
                .map_err(|e| CoordError::storage_unavailable(e.to_string()))?
                .ok_or_else(|| {
                    CoordError::not_found(format!(
                        "profile '{pid_r}' version {profile_version} not found"
                    ))
                })?;
            if profile_row.adapter_id != aid_r {
                return Err(CoordError::policy_denied(
                    "profile adapter_id does not match requested adapter_id",
                ));
            }
            let profile = ProfileRecord::from_row(profile_row)?;
            profiles::check_option_scope(&aid_r, &profile.options, permission_scope)?;
            profiles::read_trust_grant_for_verification(sqlite, &gid_r, &aid_r, permission_scope)
        })?;
        // Step 2: streaming SHA-256 strictly outside the DB thread.
        let hashed = profiles::hash_trust_bindings(
            Path::new(&grant.executable_path),
            &working_dir,
            resolved.manifest_copy_path.as_deref(),
            None,
            None,
        )?;

        let session_id = gen_id("sess");
        let mut isolation_identity = None;
        if use_git_worktree {
            let (identity, inspection) = crate::gitwork::create_session_worktree(
                &working_dir,
                &self.inner.state_dir,
                &session_id,
            )?;
            if inspection.has_uncommitted_changes {
                invoke_test_hook(&self.inner, "worktree_created_with_dirty_project_warning");
            }
            isolation_identity = Some(identity);
        }
        let isolation_for_tx = isolation_identity.clone();
        let isolation_for_cleanup = isolation_identity.clone();

        // Step 3: short DB write tx re-verifying grant + profile before committing session.
        let created = self.inner.service.run_db_tx(move |sqlite, now, abort| {
            if abort {
                return Err(CoordError::storage_unavailable("injected commit abort"));
            }
            let profile_row = store::get_profile(sqlite, &profile_id, profile_version)
                .map_err(|e| CoordError::storage_unavailable(e.to_string()))?
                .ok_or_else(|| {
                    CoordError::not_found(format!(
                        "profile '{profile_id}' version {profile_version} not found"
                    ))
                })?;
            if profile_row.adapter_id != adapter_id {
                return Err(CoordError::policy_denied(
                    "profile adapter_id does not match requested adapter_id",
                ));
            }
            let profile = ProfileRecord::from_row(profile_row)?;
            let verified = profiles::finalize_verify_trust(
                sqlite,
                &trust_grant_id,
                &adapter_id,
                &working_dir,
                permission_scope,
                &hashed,
            )?;
            if !matches!(
                verified.manifest.driver,
                DriverKind::Process | DriverKind::Antigravity | DriverKind::Codex
            ) {
                return Err(CoordError::policy_denied(
                    "PTY hosting is not supported in P2-01C (use Attach for terminal adapters)",
                ));
            }
            let requested_model = profile.options.get("model").cloned();
            let supports_resume = verified.manifest.resume.is_some();
            let mut metadata = json!({
                "driver": verified.manifest.driver.as_str(),
                "permission_scope": permission_scope.as_str(),
                "supports_resume": supports_resume,
                "resume_note": if supports_resume {
                    "CLI resume supported from session-scoped native id"
                } else {
                    "next turn will not continue CLI context (adapter has no resume)"
                },
                "manifest_digest": verified.manifest_digest,
                "executable_path": verified.executable_path.to_string_lossy(),
                "options": profile.options,
                "turn_timeout_secs": profile.turn_timeout_secs,
            });
            metadata.as_object_mut().expect("metadata object").insert(
                "isolation".to_owned(),
                crate::gitwork::isolation_metadata(isolation_for_tx.as_ref()),
            );
            let session = ManagedSessionRecord {
                session_id: session_id.clone(),
                project_id: project_id.clone(),
                label: if label.trim().is_empty() {
                    format!("{} ({})", verified.manifest.label, profile.profile_id)
                } else {
                    label.trim().to_owned()
                },
                kind: "managed_process".to_owned(),
                adapter_id: Some(adapter_id.clone()),
                profile_id: Some(profile_id.clone()),
                profile_version: Some(profile_version),
                trust_grant_id: Some(trust_grant_id),
                working_dir: Some(verified.working_dir.to_string_lossy().into_owned()),
                requested_model,
                confirmed_model: None,
                native_session_id: None,
                status: "ready".to_owned(),
                metadata,
                created_at_utc_ms: now.utc_ms,
                updated_at_utc_ms: now.utc_ms,
            };
            let tx = sqlite
                .conn_mut()
                .transaction()
                .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
            store::upsert_managed_session_on_conn(&tx, &session)
                .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
            let isolation_json = session
                .metadata
                .get("isolation")
                .cloned()
                .unwrap_or(Value::Null);
            let ev = store::append_managed_event_on_conn(
                &tx,
                Some(&session_id),
                None,
                "session_created",
                &json!({
                    "session_id": session_id,
                    "project_id": project_id,
                    "adapter_id": adapter_id,
                    "profile_id": profile_id,
                    "profile_version": profile_version,
                    "status": "ready",
                    "project_dir": verified.working_dir.to_string_lossy(),
                    "worktree_dir": isolation_json.get("worktree_dir").cloned().unwrap_or(Value::Null),
                    "isolation_mode": isolation_json.get("mode").cloned().unwrap_or(Value::String("unknown".to_owned())),
                    "worktree_note": "A Git worktree is a separate folder, not a sandbox.",
                    "uncommitted_changes_excluded": isolation_json.get("initial_dirty").cloned().unwrap_or(Value::Bool(false)),
                    "uncommitted_paths": isolation_json.get("initial_dirty_paths").cloned().unwrap_or(Value::Array(Vec::new())),
                }),
                now.utc_ms,
            )
            .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
            tx.commit()
                .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
            Ok((session, ev))
        });
        let (session, event) = match created {
            Ok(v) => v,
            Err(err) => {
                if let Some(ref identity) = isolation_for_cleanup
                    && let Err(cleanup_err) =
                        crate::gitwork::remove_worktree_recorded(identity, &self.inner.state_dir)
                {
                    return Err(CoordError::storage_unavailable(format!(
                        "{}; additionally failed to remove the unregistered worktree: {}",
                        err.message, cleanup_err.message
                    )));
                }
                return Err(err);
            }
        };
        self.inner.broadcast(&event);
        Ok(session)
    }

    pub fn set_invite_manager(&self, invites: Arc<Mutex<InviteManager>>) {
        *self.inner.invites.lock().expect("invites slot") = Some(invites);
    }

    /// The session, if it can use team tools at all.
    fn team_capable_session(&self, session_id: &str) -> Result<ManagedSessionRecord, CoordError> {
        let sid = session_id.to_owned();
        let (session, adapter) = self.inner.service.run_db_read(move |sqlite, _now| {
            let sess = store::get_managed_session(sqlite, &sid)
                .map_err(|e| CoordError::storage_unavailable(e.to_string()))?
                .ok_or_else(|| CoordError::not_found(format!("session '{sid}' not found")))?;
            let adapter = store::list_imported_adapters(sqlite)
                .map_err(|e| CoordError::storage_unavailable(e.to_string()))?
                .into_iter()
                .find(|a| Some(&a.adapter_id) == sess.adapter_id.as_ref());
            Ok((sess, adapter))
        })?;
        if crate::gitwork::identity_from_metadata(&session.metadata).is_none() {
            return Err(CoordError::invalid_input(
                "team tools need a session with its own Git worktree",
            ));
        }
        let supported = match session.adapter_id.as_deref() {
            Some(ANTIGRAVITY_ADAPTER_ID) => builtin_antigravity_manifest().team_tools.is_some(),
            Some(CODEX_ADAPTER_ID) => builtin_codex_manifest().team_tools.is_some(),
            _ => adapter
                .and_then(|a| crate::adapters::parse_manifest_str(&a.manifest_json).ok())
                .is_some_and(|m| m.team_tools.is_some()),
        };
        if !supported {
            return Err(CoordError::invalid_input(
                "this CLI adapter does not declare support for team tools",
            ));
        }
        Ok(session)
    }

    /// Let a managed session act as one participant of a run in the same project.
    /// Takes effect from the next turn.
    pub fn bind_team_participant(
        &self,
        session_id: &str,
        run_id: &str,
        participant_id: &str,
    ) -> Result<Value, CoordError> {
        let session = self.team_capable_session(session_id)?;
        // The project comes from the session, so a run in another project is just "not found".
        let member = self.inner.service.validate_member_for_invite(
            session.project_id.clone(),
            run_id.to_owned(),
            participant_id.to_owned(),
        )?;
        let binding = TeamBinding {
            run_id: run_id.to_owned(),
            participant_id: participant_id.to_owned(),
            role: member.role.as_str().to_owned(),
        };
        self.update_team_binding(session_id, Some(binding))
    }

    pub fn unbind_team_participant(&self, session_id: &str) -> Result<Value, CoordError> {
        self.update_team_binding(session_id, None)
    }

    fn update_team_binding(
        &self,
        session_id: &str,
        binding: Option<TeamBinding>,
    ) -> Result<Value, CoordError> {
        let sid = session_id.to_owned();
        let (out, ev) = self.inner.service.run_db_tx(move |sqlite, now, _abort| {
            let tx = sqlite
                .conn_mut()
                .transaction()
                .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
            let mut sess = store::get_managed_session_on_conn(&tx, &sid)
                .map_err(|e| CoordError::storage_unavailable(e.to_string()))?
                .ok_or_else(|| CoordError::not_found(format!("session '{sid}' not found")))?;
            let current = TeamBinding::from_metadata(&sess.metadata);
            let out = json!({ "session_id": sid, "team": binding });
            if current == binding {
                return Ok((out, None));
            }
            if let Some(ref b) = binding {
                if sess.status == "stopped" {
                    return Err(CoordError::new(
                        CoordErrorCode::Conflict,
                        false,
                        "a stopped session cannot join a team",
                    ));
                }
                if current.is_some() {
                    return Err(CoordError::new(
                        CoordErrorCode::Conflict,
                        false,
                        "the session already acts as another participant; detach it first",
                    ));
                }
                let taken = store::list_managed_sessions_on_conn(&tx)
                    .map_err(|e| CoordError::storage_unavailable(e.to_string()))?
                    .into_iter()
                    .any(|s| {
                        s.session_id != sid
                            && s.status != "stopped"
                            && TeamBinding::from_metadata(&s.metadata).is_some_and(|o| {
                                o.run_id == b.run_id && o.participant_id == b.participant_id
                            })
                    });
                if taken {
                    return Err(CoordError::new(
                        CoordErrorCode::Conflict,
                        false,
                        "another managed session already acts as this participant",
                    ));
                }
            }
            if let Some(meta) = sess.metadata.as_object_mut() {
                match binding {
                    Some(ref b) => {
                        meta.insert("team".to_owned(), json!(b));
                    }
                    None => {
                        meta.remove("team");
                    }
                }
            }
            sess.updated_at_utc_ms = now.utc_ms;
            store::upsert_managed_session_on_conn(&tx, &sess)
                .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
            let ev = store::append_managed_event_on_conn(
                &tx,
                Some(&sid),
                None,
                "session_team_changed",
                &out,
                now.utc_ms,
            )
            .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
            tx.commit()
                .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
            Ok((out, Some(ev)))
        })?;
        if let Some(ev) = ev {
            self.inner.broadcast(&ev);
        }
        Ok(out)
    }

    /// Bind a joined connection to its turn. Fails when the turn has already ended.
    pub fn record_team_join(&self, turn_id: &str, ctx: &CallerContext) -> Result<(), CoordError> {
        let session_id = {
            let mut map = self.inner.team_access.lock().expect("team access");
            let Some(access) = map.get_mut(turn_id) else {
                return Err(CoordError::policy_denied("the turn has already ended"));
            };
            access.caller = Some(ctx.clone());
            access.session_id.clone()
        };
        let (tid, instance_id) = (turn_id.to_owned(), ctx.instance_id.clone());
        let ev = self.inner.service.run_db_tx(move |sqlite, now, _abort| {
            let tx = sqlite
                .conn_mut()
                .transaction()
                .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
            store::set_turn_team_instance_on_conn(&tx, &tid, &instance_id)
                .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
            let ev = store::append_managed_event_on_conn(
                &tx,
                Some(&session_id),
                Some(&tid),
                "turn_team_tools_connected",
                &json!({ "turn_id": tid, "session_id": session_id }),
                now.utc_ms,
            )
            .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
            tx.commit()
                .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
            Ok(ev)
        })?;
        self.inner.broadcast(&ev);
        Ok(())
    }

    pub fn list_task_turns(
        &self,
        session_id: Option<String>,
        run_task: Option<(String, String)>,
        offset: usize,
        limit: usize,
    ) -> Result<Vec<Value>, CoordError> {
        self.inner.service.run_db_read(move |sqlite, _now| {
            store::list_task_turns_on_conn(
                sqlite.conn(),
                session_id.as_deref(),
                run_task.as_ref().map(|(r, t)| (r.as_str(), t.as_str())),
                offset,
                limit.clamp(1, 100),
            )
            .map_err(|e| CoordError::storage_unavailable(e.to_string()))
        })
    }

    /// Read the exact profile pinned to the session, not the latest profile of this CLI.
    pub(crate) fn session_settings(&self, sid: String) -> Result<Value, CoordError> {
        let s = self.inner.service.run_db_read(move |db, _| {
            store::get_managed_session(db, &sid)
                .map_err(|e| CoordError::storage_unavailable(e.to_string()))?
                .ok_or_else(|| CoordError::not_found("session not found"))
        })?;
        let adapter = s.adapter_id.as_deref().unwrap_or_default();
        if !crate::adapters::info::supported(adapter)
            || s.kind != "managed_process"
            || s.status == "stopped"
        {
            return Err(CoordError::invalid_input(
                "Choose an active Codex or Antigravity agent",
            ));
        }
        let scope = PermissionScope::parse(
            s.metadata["permission_scope"]
                .as_str()
                .unwrap_or("read_only"),
        )?;
        let info = self.agent_info(
            adapter.to_owned(),
            s.trust_grant_id.unwrap_or_default(),
            PathBuf::from(s.working_dir.unwrap_or_default()),
            scope,
        )?;
        Ok(
            json!({"info":info,"options":s.metadata["options"],"profile_id":s.profile_id,"version":s.profile_version}),
        )
    }

    /// Pin a private profile. Never mutate a sibling's profile, trust scope or worktree.
    pub(crate) fn set_session_model(
        &self,
        sid: String,
        expected: String,
        version: u64,
        model: Option<String>,
        effort: Option<String>,
    ) -> Result<Value, CoordError> {
        self.inner.service.run_db_tx(move |db, now, abort| {
            if abort {
                return Err(CoordError::storage_unavailable("injected commit abort"));
            }
            let storage = |e: anyhow::Error| CoordError::storage_unavailable(e.to_string());
            let mut s = store::get_managed_session(db, &sid)
                .map_err(storage)?
                .ok_or_else(|| CoordError::not_found("session not found"))?;
            let adapter = s.adapter_id.as_deref().unwrap_or_default();
            if !crate::adapters::info::supported(adapter) || s.kind != "managed_process" {
                return Err(CoordError::invalid_input("unsupported session"));
            }
            if s.profile_id.as_deref() != Some(expected.as_str())
                || s.profile_version != Some(version)
            {
                return Err(CoordError::invalid_input(
                    "Settings changed. Reopen settings.",
                ));
            }
            let pending: bool = db
                .conn()
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM managed_turns WHERE session_id=?1
                AND state IN ('queued','prepared','may_have_been_sent'))",
                    [&sid],
                    |row| row.get(0),
                )
                .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
            if matches!(s.status.as_str(), "stopped" | "running") || pending {
                return Err(CoordError::invalid_input(
                    "Choose an idle agent with no pending messages.",
                ));
            }
            let old = store::get_profile(db, &expected, version)
                .map_err(storage)?
                .ok_or_else(|| CoordError::not_found("profile not found"))?;
            let old = ProfileRecord::from_row(old)?;
            let mut opts = old.options.clone();
            for (key, value) in [("model", model), ("effort", effort)] {
                opts.remove(key);
                if let Some(v) = value {
                    opts.insert(key.to_owned(), v);
                }
            }
            if opts == old.options {
                return Ok(json!({"changed":false}));
            }
            let next = profiles::create_profile_with_timeout(
                db,
                &gen_id("settings"),
                adapter,
                &old.label,
                &opts,
                old.turn_timeout_secs,
                now.utc_ms,
            )?;
            if s.label
                == format!(
                    "{} ({})",
                    old.label,
                    s.requested_model.as_deref().unwrap_or("CLI default")
                )
            {
                s.label = format!(
                    "{} ({})",
                    old.label,
                    next.options
                        .get("model")
                        .map_or("CLI default", String::as_str)
                );
            }
            s.metadata["options"] = json!(next.options);
            db.conn()
                .execute(
                    "UPDATE managed_sessions SET profile_id=?1, profile_version=?2,
                 requested_model=?3, confirmed_model=NULL, label=?4, json=?5,
                 updated_at_utc_ms=?6 WHERE session_id=?7",
                    rusqlite::params![
                        next.profile_id,
                        next.version,
                        next.options.get("model"),
                        s.label,
                        s.metadata.to_string(),
                        now.utc_ms,
                        sid
                    ],
                )
                .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
            Ok(json!({"changed":true}))
        })
    }

    pub fn list_sessions(&self) -> Result<Vec<ManagedSessionRecord>, CoordError> {
        self.inner.service.run_db_tx(|sqlite, _now, _abort| {
            store::list_managed_sessions(sqlite)
                .map_err(|e| CoordError::storage_unavailable(e.to_string()))
        })
    }

    pub fn list_turns(&self, session_id: &str) -> Result<Vec<ManagedTurnRecord>, CoordError> {
        let sid = session_id.to_owned();
        self.inner.service.run_db_read(move |sqlite, _now| {
            store::list_turns_for_session(sqlite, &sid)
                .map_err(|e| CoordError::storage_unavailable(e.to_string()))
        })
    }

    pub fn inspect_git_isolation(&self, working_dir: PathBuf) -> Result<Value, CoordError> {
        let inspection = crate::gitwork::inspect_project_git(&working_dir, &self.inner.state_dir)?;
        serde_json::to_value(inspection).map_err(|e| CoordError::storage_unavailable(e.to_string()))
    }

    pub fn capture_worktree_snapshot(
        &self,
        session_id: &str,
        trigger: &str,
    ) -> Result<Value, CoordError> {
        capture_snapshot_impl(&self.inner, session_id, None, trigger, true, false)
    }

    pub fn cancel_worktree_snapshot(&self, session_id: &str) -> Value {
        let reg = self.inner.runners.lock().expect("runners");
        let active = reg
            .sessions
            .get(session_id)
            .and_then(|st| st.snapshot_cancel.as_ref())
            .cloned();
        drop(reg);
        if let Some(flag) = active {
            flag.store(true, Ordering::SeqCst);
            json!({ "cancel_requested": true, "session_id": session_id })
        } else {
            json!({ "cancel_requested": false, "session_id": session_id })
        }
    }

    pub fn list_worktree_snapshots(
        &self,
        session_id: &str,
        offset: usize,
        limit: usize,
        newest_first: bool,
    ) -> Result<Value, CoordError> {
        let sid = session_id.to_owned();
        let rows = self.inner.service.run_db_read(move |sqlite, _now| {
            store::list_worktree_snapshots_on_conn(sqlite.conn(), &sid)
                .map_err(|e| CoordError::storage_unavailable(e.to_string()))
        })?;
        let limit = limit.clamp(1, 100);
        let total = rows.len();
        // Newest-first ordering applies paging to the tail of the chronological
        // sequence so the latest snapshots survive the frame budget.
        let ordered: Vec<_> = if newest_first {
            rows.into_iter().rev().collect()
        } else {
            rows.into_iter().collect()
        };
        let mut out = Vec::new();
        let mut bytes = 0usize;
        const LIST_BYTES: usize = 128 * 1024;
        for row in ordered.into_iter().skip(offset).take(limit) {
            let excluded: Vec<Value> =
                serde_json::from_str(&row.excluded_paths_json).unwrap_or_else(|_| Vec::new());
            let excluded_count = excluded.len();
            let mut item = json!({
                "snapshot_id": row.snapshot_id,
                "session_id": row.session_id,
                "turn_id": row.turn_id,
                "seq": row.seq,
                "trigger": row.trigger,
                "verified": true,
                "process_tree_confirmed": row.process_tree_confirmed,
                "base_commit": row.base_commit,
                "tree_oid": row.tree_oid,
                "commit_oid": row.commit_oid,
                "ref_name": row.ref_name,
                "created_at_utc_ms": row.created_at_utc_ms,
                "excluded_count": excluded_count,
                "excluded_paths": excluded.iter().take(100).cloned().collect::<Vec<_>>(),
                "excluded_truncated": row.excluded_truncated || excluded_count > 100,
            });
            let sz = serde_json::to_vec(&item).map(|b| b.len()).unwrap_or(256);
            if bytes + sz > LIST_BYTES && !out.is_empty() {
                item.as_object_mut()
                    .expect("item")
                    .insert("omitted_due_to_frame_budget".to_owned(), Value::Bool(true));
                break;
            }
            bytes += sz;
            out.push(item);
        }
        Ok(json!({
            "snapshots": out,
            "total": total,
            "offset": offset,
            "limit": limit,
            "truncated": offset + out.len() < total,
            "next_offset": if offset + out.len() < total { Value::from(offset + out.len()) } else { Value::Null },
        }))
    }

    pub fn worktree_status(&self, session_id: &str) -> Result<Value, CoordError> {
        let sid = session_id.to_owned();
        let (session, latest) = self.inner.service.run_db_read(move |sqlite, _now| {
            let sess = store::get_managed_session(sqlite, &sid)
                .map_err(|e| CoordError::storage_unavailable(e.to_string()))?
                .ok_or_else(|| CoordError::not_found(format!("session '{sid}' not found")))?;
            let latest = store::latest_worktree_snapshot_on_conn(sqlite.conn(), &sid)
                .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
            Ok((sess, latest))
        })?;
        let Some(identity) = crate::gitwork::identity_from_metadata(&session.metadata) else {
            return Ok(json!({
                "session_id": session_id,
                "isolation_mode": session.metadata.get("isolation").and_then(|v| v.get("mode")).cloned().unwrap_or(Value::String("unknown".to_owned())),
                "project_dir": session.working_dir,
                "worktree_dir": Value::Null,
                "unverified_state": "not_applicable_no_isolation",
                "note": "No isolated working copy; the agent runs in the trusted project folder.",
            }));
        };
        let active = {
            let reg = self.inner.runners.lock().expect("runners");
            reg.sessions
                .get(session_id)
                .is_some_and(|st| st.active.is_some())
        };
        if active {
            return Ok(json!({
                "session_id": session_id,
                "isolation_mode": "git_worktree",
                "project_dir": identity.project_dir,
                "worktree_dir": identity.worktree_dir,
                "base_commit": identity.base_commit,
                "unverified_state": "unknown_while_turn_running",
                "unverified_changes": false,
                "note": "A Git worktree is a separate folder, not a sandbox.",
            }));
        }
        let reference_tree = latest
            .as_ref()
            .map(|row| row.tree_oid.clone())
            .unwrap_or_else(|| identity.base_tree.clone());
        let analysis = crate::gitwork::analyze_worktree_changes(
            &identity,
            &reference_tree,
            &self.inner.state_dir,
            None,
        )?;
        let changed = analysis.added + analysis.modified + analysis.deleted > 0;
        Ok(json!({
            "session_id": session_id,
            "isolation_mode": "git_worktree",
            "project_dir": identity.project_dir,
            "worktree_dir": identity.worktree_dir,
            "base_commit": identity.base_commit,
            "latest_snapshot": latest.as_ref().map(|row| json!({
                "snapshot_id": row.snapshot_id,
                "seq": row.seq,
                "tree_oid": row.tree_oid,
                "commit_oid": row.commit_oid,
                "verified": true,
            })).unwrap_or(Value::Null),
            "unverified_state": if changed { "present" } else { "none" },
            "unverified_changes": changed,
            "added_count": analysis.added,
            "modified_count": analysis.modified,
            "deleted_count": analysis.deleted,
            "modified_tracked_secrets": analysis.modified_tracked_secrets,
            "excluded_paths": analysis.excluded,
            "excluded_truncated": analysis.excluded_truncated,
            "note": "Unverified changes are never merged into verified snapshots. A Git worktree is a separate folder, not a sandbox.",
        }))
    }

    #[allow(clippy::too_many_arguments)]
    pub fn diff_worktree(
        &self,
        session_id: &str,
        from: &str,
        to: &str,
        file_offset: usize,
        file_limit: usize,
        include_patch: bool,
        diff_offset_bytes: usize,
        diff_max_bytes: usize,
    ) -> Result<Value, CoordError> {
        let sid = session_id.to_owned();
        let (session, snapshots) = self.inner.service.run_db_read(move |sqlite, _now| {
            let sess = store::get_managed_session(sqlite, &sid)
                .map_err(|e| CoordError::storage_unavailable(e.to_string()))?
                .ok_or_else(|| CoordError::not_found(format!("session '{sid}' not found")))?;
            let rows = store::list_worktree_snapshots_on_conn(sqlite.conn(), &sid)
                .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
            Ok((sess, rows))
        })?;
        let Some(identity) = crate::gitwork::identity_from_metadata(&session.metadata) else {
            return Err(CoordError::invalid_input(
                "session has no isolated Git worktree; diff is unavailable",
            ));
        };
        let snapshot_tree = |id: &str| -> Result<(String, String, u64), CoordError> {
            let row = snapshots
                .iter()
                .find(|r| r.snapshot_id == id)
                .ok_or_else(|| CoordError::not_found(format!("snapshot '{id}' not found")))?;
            Ok((row.tree_oid.clone(), row.commit_oid.clone(), row.seq))
        };
        let (from_tree, from_label) = if from == "base" {
            (identity.base_tree.clone(), "base".to_owned())
        } else {
            let (tree, _commit, seq) = snapshot_tree(from)?;
            (tree, format!("snapshot:{seq}"))
        };
        let mut unverified_capture = None;
        let (to_tree, to_label) = if to == "unverified" {
            let cap =
                crate::gitwork::capture_unverified_tree(&identity, &self.inner.state_dir, None)?;
            let label = "unverified".to_owned();
            let tree = cap.tree_oid.clone();
            unverified_capture = Some(cap);
            (tree, label)
        } else {
            let (tree, _commit, seq) = snapshot_tree(to)?;
            (tree, format!("snapshot:{seq}"))
        };
        let mut diff = crate::gitwork::git_diff_objects(
            Path::new(&identity.common_git_dir),
            &from_tree,
            &to_tree,
            file_offset,
            file_limit,
            include_patch,
            diff_offset_bytes,
            diff_max_bytes,
            &self.inner.state_dir,
        )?;
        if let Some(obj) = diff.as_object_mut() {
            obj.insert("session_id".to_owned(), json!(session_id));
            obj.insert("project_dir".to_owned(), json!(identity.project_dir));
            obj.insert("worktree_dir".to_owned(), json!(identity.worktree_dir));
            obj.insert("from".to_owned(), json!(from_label));
            obj.insert("to".to_owned(), json!(to_label));
            obj.insert("to_unverified".to_owned(), json!(to == "unverified"));
            obj.insert(
                "note".to_owned(),
                json!("Unverified changes are shown separately and are never merged silently. A Git worktree is a separate folder, not a sandbox."),
            );
            if let Some(cap) = unverified_capture {
                obj.insert(
                    "unverified_excluded_paths".to_owned(),
                    crate::gitwork::excluded_json(&cap.excluded),
                );
            }
        }
        Ok(diff)
    }

    pub fn remove_worktree(&self, session_id: &str) -> Result<Value, CoordError> {
        let sid = session_id.to_owned();
        let (session, latest) = self.inner.service.run_db_read(move |sqlite, _now| {
            let sess = store::get_managed_session(sqlite, &sid)
                .map_err(|e| CoordError::storage_unavailable(e.to_string()))?
                .ok_or_else(|| CoordError::not_found(format!("session '{sid}' not found")))?;
            let latest = store::latest_worktree_snapshot_on_conn(sqlite.conn(), &sid)
                .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
            Ok((sess, latest))
        })?;
        if session.status != "stopped" {
            return Err(CoordError::new(
                CoordErrorCode::Conflict,
                false,
                "worktree removal requires an explicitly stopped session",
            ));
        }
        let active = {
            let reg = self.inner.runners.lock().expect("runners");
            reg.sessions
                .get(session_id)
                .is_some_and(|st| st.active.is_some() || st.worker_running || st.snapshot_running)
        };
        if active {
            return Err(CoordError::new(
                CoordErrorCode::Conflict,
                false,
                "worktree removal requires the session worker to be stopped and no snapshot to be running",
            ));
        }
        let Some(identity) = crate::gitwork::identity_from_metadata(&session.metadata) else {
            return Err(CoordError::invalid_input(
                "session has no isolated Git worktree to remove",
            ));
        };
        if session
            .metadata
            .get("isolation")
            .and_then(|v| v.get("worktree_removed"))
            .and_then(Value::as_bool)
            .unwrap_or(false)
        {
            return Ok(json!({
                "removed": true,
                "already_removed": true,
                "session_id": session_id,
                "snapshots_retained": true,
            }));
        }
        let reference_tree = latest
            .as_ref()
            .map(|row| row.tree_oid.clone())
            .unwrap_or_else(|| identity.base_tree.clone());
        let analysis = crate::gitwork::analyze_worktree_changes(
            &identity,
            &reference_tree,
            &self.inner.state_dir,
            None,
        )?;
        let added = analysis.added;
        let modified = analysis.modified;
        let deleted = analysis.deleted;
        let changed_paths = analysis.first_paths.clone();
        let unsafe_excluded: Vec<_> = analysis.excluded.iter().collect();
        // Ignored files and untracked secret-like files are intentionally outside
        // snapshot coverage; they do not block removal but are reported so the
        // operator knows those uncaptured paths are discarded with the worktree.
        // Modified tracked secret-like files are not covered by any snapshot
        // (their content is never captured), so they must block removal.
        let uncovered = &analysis.uncovered_paths;
        if !uncovered.is_empty() {
            return Err(CoordError::new(
                CoordErrorCode::Conflict,
                false,
                format!(
                    "refusing to remove worktree: {} paths are never covered by any snapshot (embedded repositories or escaping junctions): {}",
                    uncovered.len(),
                    uncovered
                        .iter()
                        .take(8)
                        .cloned()
                        .collect::<Vec<_>>()
                        .join(", ")
                ),
            ));
        }
        if added + modified + deleted > 0 {
            return Err(CoordError::new(
                CoordErrorCode::Conflict,
                false,
                format!(
                    "refusing to remove worktree: {added} added, {modified} modified, {deleted} deleted paths are not covered by a verified snapshot{}",
                    if changed_paths.is_empty() {
                        String::new()
                    } else {
                        format!("; first paths: {}", changed_paths.join(", "))
                    }
                ),
            ));
        }
        crate::gitwork::remove_worktree_recorded(&identity, &self.inner.state_dir)?;
        let removed_worktree_dir = identity.worktree_dir.clone();
        let removed_worktree_dir_tx = removed_worktree_dir.clone();
        let sid_tx = session_id.to_owned();
        let ev = self.inner.service.run_db_tx(move |sqlite, now, _abort| {
            let tx = sqlite
                .conn_mut()
                .transaction()
                .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
            let Some(mut sess) = store::get_managed_session_on_conn(&tx, &sid_tx)
                .map_err(|e| CoordError::storage_unavailable(e.to_string()))?
            else {
                return Err(CoordError::not_found("session not found"));
            };
            if let Some(iso) = sess
                .metadata
                .get_mut("isolation")
                .and_then(Value::as_object_mut)
            {
                iso.insert("worktree_removed".to_owned(), Value::Bool(true));
                iso.insert("worktree_removed_at_utc_ms".to_owned(), json!(now.utc_ms));
            }
            sess.updated_at_utc_ms = now.utc_ms;
            store::upsert_managed_session_on_conn(&tx, &sess)
                .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
            let ev = store::append_managed_event_on_conn(
                &tx,
                Some(&sid_tx),
                None,
                "worktree_removed",
                &json!({
                    "session_id": sid_tx,
                    "worktree_dir": removed_worktree_dir_tx,
                    "snapshots_retained": true,
                }),
                now.utc_ms,
            )
            .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
            tx.commit()
                .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
            Ok(ev)
        })?;
        self.inner.broadcast(&ev);
        Ok(json!({
            "removed": true,
            "already_removed": false,
            "session_id": session_id,
            "worktree_dir": removed_worktree_dir,
            "snapshots_retained": true,
            "uncaptured_excluded_paths_discarded": unsafe_excluded
                .iter()
                .map(|e| json!({ "path": e.path, "reason": e.reason }))
                .collect::<Vec<_>>(),
        }))
    }

    pub fn snapshot(&self) -> Result<Value, CoordError> {
        let (paused_map, err_map, temp_err_map) = {
            let reg = self.inner.runners.lock().expect("runners");
            let mut pm = BTreeMap::new();
            let mut em = BTreeMap::new();
            let mut tm = BTreeMap::new();
            for (k, v) in &reg.sessions {
                if v.paused {
                    pm.insert(k.clone(), true);
                }
                if let Some(ref e) = v.last_storage_error {
                    em.insert(k.clone(), e.clone());
                }
                if let Some(ref te) = v.temporary_error {
                    tm.insert(k.clone(), te.clone());
                }
            }
            (pm, em, tm)
        };
        let codex_discovery = discover_codex_executable();
        let agy_discovery = self
            .inner
            .antigravity_discovery_override
            .lock()
            .expect("antigravity_discovery_override")
            .clone()
            .unwrap_or_else(discover_antigravity_executable);
        let (approvals, approvals_total) = self.inner.approvals.snapshot();
        let waiting = self.inner.approvals.waiting_sessions();
        self.inner.service.run_db_read(move |sqlite, _now| {
            const SNAP_ADAPTERS_CAP: usize = 32;
            const SNAP_ADAPTERS_BYTES: usize = 24 * 1024;
            const SNAP_GRANTS_CAP: usize = 64;
            const SNAP_GRANTS_BYTES: usize = 16 * 1024;
            const SNAP_PROFILES_CAP: usize = 64;
            const SNAP_PROFILES_BYTES: usize = 16 * 1024;
            const SNAP_SESSIONS_CAP: usize = 64;
            const SNAP_SESSIONS_BYTES: usize = 24 * 1024;
            const SNAP_RUNS_CAP: usize = 32;
            const SNAP_RUNS_BYTES: usize = 24 * 1024;
            const SNAP_TURNS_BUDGET: usize = 96 * 1024;
            const SNAP_PREVIEW_BYTES: usize = 512;

            let mut adapters_all = store::list_imported_adapters(sqlite)
                .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
            adapters_all.sort_by(|a, b| {
                b.imported_at_utc_ms
                    .cmp(&a.imported_at_utc_ms)
                    .then_with(|| a.adapter_id.cmp(&b.adapter_id))
            });
            let adapters_total = adapters_all.len();
            let mut adapter_recs = Vec::new();
            let mut abytes = 0usize;
            for row in adapters_all.iter().take(SNAP_ADAPTERS_CAP) {
                let rec = ImportedAdapterRecord::from_row(row)?;
                let v = serde_json::to_value(&rec).unwrap_or(Value::Null);
                let sz = serde_json::to_vec(&v).map(|b| b.len()).unwrap_or(128);
                if abytes + sz > SNAP_ADAPTERS_BYTES && !adapter_recs.is_empty() {
                    break;
                }
                abytes += sz;
                adapter_recs.push(v);
            }

            let mut grants_all: Vec<TrustGrantRecord> = store::list_trust_grants(sqlite)
                .map_err(|e| CoordError::storage_unavailable(e.to_string()))?
                .into_iter()
                .map(TrustGrantRecord::from)
                .collect();
            grants_all.sort_by(|a, b| {
                a.revoked
                    .cmp(&b.revoked)
                    .then_with(|| b.granted_at_utc_ms.cmp(&a.granted_at_utc_ms))
                    .then_with(|| b.grant_id.cmp(&a.grant_id))
            });
            let grants_total = grants_all.len();
            let mut grants = Vec::new();
            let mut gbytes = 0usize;
            for g in grants_all.into_iter().take(SNAP_GRANTS_CAP) {
                let sz = serde_json::to_vec(&g).map(|b| b.len()).unwrap_or(128);
                if gbytes + sz > SNAP_GRANTS_BYTES && !grants.is_empty() {
                    break;
                }
                gbytes += sz;
                grants.push(g);
            }

            let mut profile_rows = store::list_profiles(sqlite)
                .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
            profile_rows.sort_by(|a, b| {
                b.created_at_utc_ms
                    .cmp(&a.created_at_utc_ms)
                    .then_with(|| b.version.cmp(&a.version))
                    .then_with(|| a.profile_id.cmp(&b.profile_id))
            });
            let profiles_total = profile_rows.len();
            let mut profiles = Vec::new();
            let mut pbytes = 0usize;
            for r in profile_rows.into_iter().take(SNAP_PROFILES_CAP) {
                let pr = ProfileRecord::from_row(r)?;
                let sz = serde_json::to_vec(&pr).map(|b| b.len()).unwrap_or(128);
                if pbytes + sz > SNAP_PROFILES_BYTES && !profiles.is_empty() {
                    break;
                }
                pbytes += sz;
                profiles.push(pr);
            }

            let all_turns = store::list_all_turns(sqlite)
                .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
            let total_turns = all_turns.len();
            let mut turn_counts: BTreeMap<String, usize> = BTreeMap::new();
            let mut last_usage_by_session: BTreeMap<String, Value> = BTreeMap::new();
            for t in &all_turns {
                *turn_counts.entry(t.session_id.clone()).or_insert(0) += 1;
                if let Some(ref raw_u) = t.usage_json
                    && let Ok(parsed_u) = serde_json::from_str::<Value>(raw_u)
                {
                    last_usage_by_session.insert(t.session_id.clone(), parsed_u);
                }
            }

            let mut sessions_raw = store::list_managed_sessions(sqlite)
                .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
            // Prioritize active/non-idle/paused/errored sessions and newest timestamps first
            // so truncation never hides newly created or active sessions.
            sessions_raw.sort_by(|a, b| {
                let prio = |s: &ManagedSessionRecord| -> u8 {
                    if err_map.contains_key(&s.session_id)
                        || paused_map.get(&s.session_id).copied().unwrap_or(false)
                        || matches!(s.status.as_str(), "running" | "waiting" | "indeterminate")
                    {
                        0
                    } else if s.status != "stopped" {
                        1
                    } else {
                        2
                    }
                };
                prio(a)
                    .cmp(&prio(b))
                    .then_with(|| b.updated_at_utc_ms.cmp(&a.updated_at_utc_ms))
                    .then_with(|| b.created_at_utc_ms.cmp(&a.created_at_utc_ms))
                    .then_with(|| b.session_id.cmp(&a.session_id))
            });
            let sessions_total = sessions_raw.len();
            let mut sessions = Vec::new();
            let mut sbytes = 0usize;
            for s in sessions_raw.into_iter().take(SNAP_SESSIONS_CAP) {
                let mut v = serde_json::to_value(&s).unwrap_or(Value::Null);
                let last_task = if TeamBinding::from_metadata(&s.metadata).is_some() {
                    store::list_task_turns_on_conn(sqlite.conn(), Some(&s.session_id), None, 0, 1)
                        .map_err(|e| CoordError::storage_unavailable(e.to_string()))?
                        .pop()
                } else {
                    None
                };
                if let Some(obj) = v.as_object_mut() {
                    obj.insert(
                        "queue_paused".to_owned(),
                        json!(paused_map.get(&s.session_id).copied().unwrap_or(false)),
                    );
                    obj.insert("last_team_turn".to_owned(), json!(last_task));
                    obj.insert(
                        "waiting_approval".to_owned(),
                        json!(waiting.contains(&s.session_id)),
                    );
                    obj.insert(
                        "total_turns".to_owned(),
                        json!(turn_counts.get(&s.session_id).copied().unwrap_or(0)),
                    );
                    obj.insert(
                        "last_usage".to_owned(),
                        last_usage_by_session
                            .get(&s.session_id)
                            .cloned()
                            .unwrap_or(Value::Null),
                    );
                    obj.insert(
                        "temporary_error".to_owned(),
                        temp_err_map
                            .get(&s.session_id)
                            .cloned()
                            .map(Value::String)
                            .unwrap_or(Value::Null),
                    );
                    if let Some(se) = err_map.get(&s.session_id) {
                        obj.insert("last_storage_error".to_owned(), json!(se));
                        if s.status != "stopped" {
                            obj.insert("status".to_owned(), json!("indeterminate"));
                        }
                    }
                }
                let sz = serde_json::to_vec(&v).map(|b| b.len()).unwrap_or(128);
                if sbytes + sz > SNAP_SESSIONS_BYTES && !sessions.is_empty() {
                    break;
                }
                sbytes += sz;
                sessions.push(v);
            }

            // Fill turn budget fairly:
            // 1. All non-terminal turns first so active/queued work is never hidden.
            // 2. Newest-first round-robin across sessions so one busy session cannot evict others.
            let mut selected_refs: Vec<&ManagedTurnRecord> = Vec::new();
            let mut selected_ids: std::collections::BTreeSet<&str> =
                std::collections::BTreeSet::new();
            let mut per_session_terminal: BTreeMap<&str, Vec<&ManagedTurnRecord>> = BTreeMap::new();
            let mut budget: usize = 0;

            for t in &all_turns {
                if !t.state.is_terminal() {
                    let sv = summarize_turn_json(t, SNAP_PREVIEW_BYTES);
                    let sz = serde_json::to_vec(&sv).map(|b| b.len()).unwrap_or(256);
                    if budget + sz <= SNAP_TURNS_BUDGET || selected_refs.is_empty() {
                        budget += sz;
                        selected_refs.push(t);
                        selected_ids.insert(t.turn_id.as_str());
                    }
                } else {
                    per_session_terminal
                        .entry(t.session_id.as_str())
                        .or_default()
                        .push(t);
                }
            }
            for list in per_session_terminal.values_mut() {
                list.sort_by_key(|a| std::cmp::Reverse(a.turn_seq));
            }
            let session_keys: Vec<&str> = per_session_terminal.keys().copied().collect();
            let mut round = 0usize;
            let mut exhausted = false;
            while !exhausted {
                let mut added_in_round = false;
                for &sk in &session_keys {
                    if let Some(list) = per_session_terminal.get(sk)
                        && let Some(&t) = list.get(round)
                        && !selected_ids.contains(t.turn_id.as_str())
                    {
                        let sv = summarize_turn_json(t, SNAP_PREVIEW_BYTES);
                        let sz = serde_json::to_vec(&sv).map(|b| b.len()).unwrap_or(256);
                        if budget + sz > SNAP_TURNS_BUDGET && !selected_refs.is_empty() {
                            exhausted = true;
                            break;
                        }
                        budget += sz;
                        selected_refs.push(t);
                        selected_ids.insert(t.turn_id.as_str());
                        added_in_round = true;
                    }
                }
                if !added_in_round {
                    break;
                }
                round += 1;
            }
            selected_refs.sort_by(|a, b| {
                a.session_id
                    .cmp(&b.session_id)
                    .then_with(|| a.turn_seq.cmp(&b.turn_seq))
            });
            let turns: Vec<Value> = selected_refs
                .into_iter()
                .map(|t| summarize_turn_json(t, SNAP_PREVIEW_BYTES))
                .collect();

            let runs_all = list_runs_with_participants(sqlite, 0, SNAP_RUNS_CAP)
                .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
            let mut runs = Vec::new();
            let mut rbytes = 0usize;
            for rv in runs_all {
                let sz = serde_json::to_vec(&rv).map(|b| b.len()).unwrap_or(128);
                if rbytes + sz > SNAP_RUNS_BYTES && !runs.is_empty() {
                    break;
                }
                rbytes += sz;
                runs.push(rv);
            }
            let cursor = store::latest_managed_event_seq(sqlite)
                .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
            let agy_manifest = builtin_antigravity_manifest();
            let agy_opts: Vec<crate::adapters::OptionDescriptor> = agy_manifest
                .options
                .iter()
                .map(crate::adapters::OptionDescriptor::from)
                .collect();
            let antigravity_entry = json!({
                "adapter_id": ANTIGRAVITY_ADAPTER_ID,
                "label": ANTIGRAVITY_ADAPTER_LABEL,
                "driver": "antigravity",
                "manifest_digest": builtin_antigravity_digest(),
                "source_label": "built-in",
                "supports_resume": true,
                "available": agy_discovery.available,
                "executable_path": agy_discovery.executable_path,
                "unavailable_reason": agy_discovery.reason,
                "options": agy_opts,
                "default_turn_timeout_secs": ANTIGRAVITY_DEFAULT_TURN_TIMEOUT_SECS,
                "min_turn_timeout_secs": ANTIGRAVITY_MIN_TURN_TIMEOUT_SECS,
                "max_turn_timeout_secs": ANTIGRAVITY_MAX_TURN_TIMEOUT_SECS,
            });
            let codex_opts: Vec<crate::adapters::OptionDescriptor> = builtin_codex_manifest()
                .options
                .iter()
                .map(crate::adapters::OptionDescriptor::from)
                .collect();
            let codex_entry = json!({
                "adapter_id": CODEX_ADAPTER_ID,
                "label": CODEX_ADAPTER_LABEL,
                "driver": "codex",
                "manifest_digest": builtin_codex_digest(),
                "source_label": "built-in",
                "supports_resume": true,
                "available": codex_discovery.available,
                "executable_path": codex_discovery.executable_path,
                "unavailable_reason": codex_discovery.reason,
                "options": codex_opts,
                "default_turn_timeout_secs": ANTIGRAVITY_DEFAULT_TURN_TIMEOUT_SECS,
                "min_turn_timeout_secs": ANTIGRAVITY_MIN_TURN_TIMEOUT_SECS,
                "max_turn_timeout_secs": ANTIGRAVITY_MAX_TURN_TIMEOUT_SECS,
            });
            Ok(json!({
                "cursor": cursor,
                "codex": codex_entry,
                "antigravity": antigravity_entry,
                "adapters": adapter_recs,
                "adapters_total": adapters_total,
                "adapters_truncated": adapter_recs.len() < adapters_total,
                "trust_grants": grants,
                "trust_grants_total": grants_total,
                "trust_grants_truncated": grants.len() < grants_total,
                "profiles": profiles,
                "profiles_total": profiles_total,
                "profiles_truncated": profiles.len() < profiles_total,
                "sessions": sessions,
                "sessions_total": sessions_total,
                "sessions_truncated": sessions.len() < sessions_total,
                "turns": turns,
                "turns_total": total_turns,
                "turns_truncated": turns.len() < total_turns,
                "runs": runs,
                "approvals": approvals,
                "approvals_total": approvals_total,
            }))
        })
    }
    pub fn list_runs_page(&self, offset: usize, limit: usize) -> Result<Vec<Value>, CoordError> {
        let bounded = limit.clamp(1, 100);
        self.inner.service.run_db_read(move |sqlite, _now| {
            list_runs_with_participants(sqlite, offset, bounded)
                .map_err(|e| CoordError::storage_unavailable(e.to_string()))
        })
    }

    pub fn list_turns_bounded(
        &self,
        session_id: &str,
        after_turn_seq: u64,
        before_turn_seq: Option<u64>,
        limit: usize,
        preview_bytes: usize,
    ) -> Result<Vec<Value>, CoordError> {
        let sid = session_id.to_owned();
        let bounded_limit = limit.clamp(1, 200);
        let cap = preview_bytes.clamp(64, 4_096);
        self.inner.service.run_db_read(move |sqlite, _now| {
            let all = store::list_turns_for_session(sqlite, &sid)
                .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
            const PAGE_BYTE_BUDGET: usize = 128 * 1024;
            let mut out = Vec::new();
            let mut bytes: usize = 0;
            if let Some(before) = before_turn_seq {
                // Newest-first window strictly older than `before`, returned in ascending turn_seq order.
                for t in all.into_iter().rev().filter(|t| t.turn_seq < before) {
                    if out.len() >= bounded_limit {
                        break;
                    }
                    let sv = summarize_turn_json(&t, cap);
                    let sz = serde_json::to_vec(&sv).map(|b| b.len()).unwrap_or(256);
                    if bytes + sz > PAGE_BYTE_BUDGET && !out.is_empty() {
                        break;
                    }
                    bytes += sz;
                    out.push(sv);
                }
                out.reverse();
            } else {
                for t in all.into_iter().filter(|t| t.turn_seq > after_turn_seq) {
                    if out.len() >= bounded_limit {
                        break;
                    }
                    let sv = summarize_turn_json(&t, cap);
                    let sz = serde_json::to_vec(&sv).map(|b| b.len()).unwrap_or(256);
                    if bytes + sz > PAGE_BYTE_BUDGET && !out.is_empty() {
                        break;
                    }
                    bytes += sz;
                    out.push(sv);
                }
            }
            Ok(out)
        })
    }

    pub fn get_turn_text(
        &self,
        turn_id: &str,
        field: &str,
        offset_bytes: usize,
        max_bytes: usize,
    ) -> Result<Value, CoordError> {
        let tid = turn_id.to_owned();
        let field_owned = field.to_owned();
        let chunk_max = max_bytes.clamp(1, 32_768);
        self.inner.service.run_db_read(move |sqlite, _now| {
            let Some(turn) = store::get_managed_turn(sqlite, &tid)
                .map_err(|e| CoordError::storage_unavailable(e.to_string()))?
            else {
                return Err(CoordError::not_found(format!("turn '{tid}' not found")));
            };
            let source = match field_owned.as_str() {
                "prompt" | "prompt_text" => turn.prompt_text.as_str(),
                "final" | "final_text" => turn.final_text.as_deref().unwrap_or(""),
                _ => {
                    return Err(CoordError::invalid_input(
                        "field must be 'prompt' or 'final'",
                    ));
                }
            };
            let total_bytes = source.len();
            let mut start = offset_bytes.min(total_bytes);
            while start < total_bytes && !source.is_char_boundary(start) {
                start += 1;
            }
            let mut end = start.saturating_add(chunk_max).min(total_bytes);
            while end > start && !source.is_char_boundary(end) {
                end -= 1;
            }
            // If max_bytes was smaller than a single multi-byte char, advance to next char boundary.
            if end == start && start < total_bytes {
                end = (start + 1).min(total_bytes);
                while end < total_bytes && !source.is_char_boundary(end) {
                    end += 1;
                }
            }
            let chunk = &source[start..end];
            Ok(json!({
                "turn_id": tid,
                "field": field_owned,
                "offset_bytes": start,
                "next_offset_bytes": end,
                "total_bytes": total_bytes,
                "has_more": end < total_bytes,
                "chunk": chunk,
            }))
        })
    }

    pub fn resume_queue(&self, session_id: &str) -> Result<Value, CoordError> {
        {
            let reg = self.inner.runners.lock().expect("runners");
            if reg.shutting_down {
                return Err(CoordError::new(
                    CoordErrorCode::ShuttingDown,
                    true,
                    "daemon is shutting down",
                ));
            }
        }
        let sid = session_id.to_owned();
        let sid_tx = sid.clone();
        let (qc, ev) = self.inner.service.run_db_tx(move |sqlite, now, _abort| {
            let tx = sqlite
                .conn_mut()
                .transaction()
                .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
            let Some(sess) = store::get_managed_session_on_conn(&tx, &sid_tx)
                .map_err(|e| CoordError::storage_unavailable(e.to_string()))?
            else {
                return Err(CoordError::not_found(format!(
                    "session '{sid_tx}' not found"
                )));
            };
            if sess.status == "stopped" {
                return Err(CoordError::new(
                    CoordErrorCode::Conflict,
                    false,
                    "cannot resume queue of a stopped session",
                ));
            }
            let qc = store::count_queued_turns_on_conn(&tx, &sid_tx)
                .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
            let ev = store::append_managed_event_on_conn(
                &tx,
                Some(&sid_tx),
                None,
                "queue_resumed",
                &json!({ "session_id": sid_tx, "queued_count": qc }),
                now.utc_ms,
            )
            .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
            tx.commit()
                .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
            Ok((qc, ev))
        })?;

        let spawn_worker = {
            let mut reg = self.inner.runners.lock().expect("runners");
            if reg.shutting_down {
                false
            } else {
                let st = reg
                    .sessions
                    .entry(sid.clone())
                    .or_insert_with(SessionQueueState::new);
                if st.stopped {
                    false
                } else {
                    st.paused = false;
                    st.wakeup_epoch = st.wakeup_epoch.wrapping_add(1);
                    if !st.worker_running && (qc > 0 || !st.queue.is_empty()) {
                        st.worker_running = true;
                        true
                    } else {
                        false
                    }
                }
            }
        };
        self.inner.broadcast(&ev);
        if spawn_worker {
            let inner = Arc::clone(&self.inner);
            let sid_w = sid.clone();
            let _ = thread::Builder::new()
                .name(format!("bl-sess-{sid_w}"))
                .spawn(move || run_session_worker(inner, sid_w));
        }
        Ok(json!({
            "resumed": true,
            "session_id": sid,
            "queued_count": qc,
            "started": spawn_worker,
        }))
    }
    pub fn events_since(
        &self,
        after_seq: u64,
        limit: usize,
    ) -> Result<Vec<ManagedEventRecord>, CoordError> {
        let bounded = limit.clamp(1, 500);
        self.inner.service.run_db_tx(move |sqlite, _now, _abort| {
            store::list_managed_events_since(sqlite, after_seq, bounded)
                .map_err(|e| CoordError::storage_unavailable(e.to_string()))
        })
    }

    pub fn send_message(
        &self,
        session_id: String,
        client_msg_id: String,
        prompt_text: String,
    ) -> Result<(ManagedTurnRecord, bool), CoordError> {
        if client_msg_id.trim().is_empty() || prompt_text.is_empty() {
            return Err(CoordError::invalid_input(
                "client_msg_id and prompt_text must be non-empty",
            ));
        }
        let digest = payload_digest(&session_id, &client_msg_id, &prompt_text);

        {
            let reg = self.inner.runners.lock().expect("runners");
            if reg.shutting_down {
                return Err(CoordError::new(
                    CoordErrorCode::ShuttingDown,
                    true,
                    "daemon is shutting down",
                ));
            }
            if let Some(st) = reg.sessions.get(&session_id)
                && st.stopped
            {
                return Err(CoordError::new(
                    CoordErrorCode::Conflict,
                    false,
                    "session is stopped",
                ));
            }
        }

        let sid = session_id.clone();
        let cmid = client_msg_id.clone();
        let ptxt = prompt_text.clone();
        let dig = digest.clone();
        let (turn, replayed, maybe_ev) =
            self.inner.service.run_db_tx(move |sqlite, now, abort| {
                let tx = sqlite
                    .conn_mut()
                    .transaction()
                    .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
                let Some(session) = store::get_managed_session_on_conn(&tx, &sid)
                    .map_err(|e| CoordError::storage_unavailable(e.to_string()))?
                else {
                    return Err(CoordError::not_found(format!("session '{sid}' not found")));
                };
                if session.status == "stopped" {
                    return Err(CoordError::new(
                        CoordErrorCode::Conflict,
                        false,
                        "session is stopped",
                    ));
                }
                if let Some(existing) =
                    store::get_managed_turn_by_client_msg_on_conn(&tx, &sid, &cmid)
                        .map_err(|e| CoordError::storage_unavailable(e.to_string()))?
                {
                    if existing.payload_digest == dig {
                        return Ok((existing, true, None));
                    }
                    return Err(CoordError::new(
                        CoordErrorCode::IdReuse,
                        false,
                        "client_msg_id already used with a different payload",
                    ));
                }
                let queued_count = store::count_queued_turns_on_conn(&tx, &sid)
                    .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
                if queued_count >= MAX_QUEUED_TURNS_PER_SESSION {
                    return Err(CoordError::new(
                        CoordErrorCode::Backpressure,
                        true,
                        "session FIFO turn queue is full",
                    ));
                }
                if abort {
                    return Err(CoordError::storage_unavailable("injected commit abort"));
                }
                let turn_seq = store::next_turn_seq_on_conn(&tx, &sid)
                    .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
                let turn = ManagedTurnRecord {
                    turn_id: gen_id("turn"),
                    session_id: sid.clone(),
                    turn_seq,
                    instance_id: gen_id("inst"),
                    client_msg_id: cmid,
                    payload_digest: dig,
                    prompt_text: ptxt,
                    state: TurnState::Queued,
                    final_text: None,
                    native_session_id: None,
                    error_json: None,
                    exit_code: None,
                    process_tree_confirmed: true,
                    created_at_utc_ms: now.utc_ms,
                    updated_at_utc_ms: now.utc_ms,
                    usage_json: None,
                };
                store::insert_managed_turn_on_conn(&tx, &turn)
                    .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
                let ev = store::append_managed_event_on_conn(
                    &tx,
                    Some(&sid),
                    Some(&turn.turn_id),
                    "turn_queued",
                    &json!({
                        "turn_id": turn.turn_id,
                        "session_id": sid,
                        "turn_seq": turn.turn_seq,
                        "instance_id": turn.instance_id,
                        "client_msg_id": turn.client_msg_id,
                        "state": "queued",
                    }),
                    now.utc_ms,
                )
                .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
                tx.commit()
                    .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
                Ok((turn, false, Some(ev)))
            })?;

        if let Some(ev) = maybe_ev {
            self.inner.broadcast(&ev);
        }

        if !replayed {
            let spawn_worker = {
                let mut reg = self.inner.runners.lock().expect("runners");
                let shutting_down = reg.shutting_down;
                let st = reg
                    .sessions
                    .entry(session_id.clone())
                    .or_insert_with(SessionQueueState::new);
                // Never clear st.stopped on send, and never auto-start while paused or shutting down.
                if st.stopped || shutting_down {
                    false
                } else {
                    st.queue.push_back(turn.turn_id.clone());
                    st.wakeup_epoch = st.wakeup_epoch.wrapping_add(1);
                    if !st.paused && !st.worker_running {
                        st.worker_running = true;
                        true
                    } else {
                        false
                    }
                }
            };
            if spawn_worker {
                let inner = Arc::clone(&self.inner);
                let sid_w = session_id;
                let _ = thread::Builder::new()
                    .name(format!("bl-sess-{sid_w}"))
                    .spawn(move || run_session_worker(inner, sid_w));
            }
        }
        Ok((turn, replayed))
    }
    pub fn cancel_turn(
        &self,
        session_id: &str,
        turn_id: &str,
        timeout: Duration,
    ) -> Result<Value, CoordError> {
        // Check if this turn is currently active (running in a child process).
        let cancel_active = {
            let reg = self.inner.runners.lock().expect("runners");
            reg.sessions.values().find_map(|st| {
                st.active
                    .as_ref()
                    .filter(|a| a.turn_id == turn_id)
                    .map(|a| Arc::clone(&a.cancel))
            })
        };

        // If not active, commit DB cancellation FIRST before removing from in-memory queue.
        if cancel_active.is_none() {
            let sid_chk = session_id.to_owned();
            let tid_db = turn_id.to_owned();
            let db_ev = self.inner.service.run_db_tx(move |sqlite, now, _abort| {
                let tx = sqlite
                    .conn_mut()
                    .transaction()
                    .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
                if !sid_chk.is_empty()
                    && store::get_managed_session_on_conn(&tx, &sid_chk)
                        .map_err(|e| CoordError::storage_unavailable(e.to_string()))?
                        .is_none()
                {
                    return Err(CoordError::not_found(format!(
                        "session '{sid_chk}' not found"
                    )));
                }
                let Some(mut t) = store::get_managed_turn_on_conn(&tx, &tid_db)
                    .map_err(|e| CoordError::storage_unavailable(e.to_string()))?
                else {
                    return Ok(None);
                };
                if matches!(t.state, TurnState::Queued | TurnState::Prepared) {
                    cancel_before_spawn(&tx, &mut t, now.utc_ms)?;
                    let ev = store::append_managed_event_on_conn(
                        &tx,
                        Some(&t.session_id),
                        Some(&t.turn_id),
                        "turn_cancelled",
                        &json!({
                            "turn_id": t.turn_id,
                            "session_id": t.session_id,
                            "state": "cancelled",
                            "process_tree_confirmed": true,
                        }),
                        now.utc_ms,
                    )
                    .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
                    tx.commit()
                        .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
                    return Ok(Some(ev));
                }
                Ok(None)
            })?;
            if let Some(ev) = db_ev {
                {
                    let mut reg = self.inner.runners.lock().expect("runners");
                    for st in reg.sessions.values_mut() {
                        if let Some(pos) = st.queue.iter().position(|t| t == turn_id) {
                            st.queue.remove(pos);
                        }
                    }
                }
                self.inner.broadcast(&ev);
                return Ok(json!({
                    "cancelled": true,
                    "turn_id": turn_id,
                    "process_tree_confirmed": true,
                }));
            }
        }

        if let Some(flag) = cancel_active {
            flag.store(true, Ordering::SeqCst);
            // Deliberately not cancelling snapshot capture: a cancelled or
            // stopped turn must still produce a verified snapshot once its
            // process tree is confirmed stopped.
            drop(self.inner.runners.lock().expect("runners"));
            invoke_test_hook(&self.inner, "cancel_turn_flag_set");
            let deadline = Instant::now() + timeout;
            let mut reg = self.inner.runners.lock().expect("runners");
            while reg
                .sessions
                .get(session_id)
                .and_then(|s| s.active.as_ref())
                .is_some_and(|a| a.turn_id == turn_id)
            {
                let rem = deadline.saturating_duration_since(Instant::now());
                if rem.is_zero() {
                    return Ok(json!({
                        "cancelled": true,
                        "turn_id": turn_id,
                        "process_tree_confirmed": false,
                    }));
                }
                let (g, _) = self
                    .inner
                    .runners_cv
                    .wait_timeout(reg, rem)
                    .expect("runners cv");
                reg = g;
            }
            let confirmed = reg
                .sessions
                .get(session_id)
                .map(|s| s.last_process_tree_confirmed)
                .unwrap_or(true);
            return Ok(json!({
                "cancelled": true,
                "turn_id": turn_id,
                "process_tree_confirmed": confirmed,
            }));
        }

        // Fallback: cancel queued/prepared turn directly from DB state (e.g., post-restart queue).
        let tid_db = turn_id.to_owned();
        let db_ev = self.inner.service.run_db_tx(move |sqlite, now, _abort| {
            let tx = sqlite
                .conn_mut()
                .transaction()
                .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
            let Some(mut t) = store::get_managed_turn_on_conn(&tx, &tid_db)
                .map_err(|e| CoordError::storage_unavailable(e.to_string()))?
            else {
                return Ok(None);
            };
            if matches!(t.state, TurnState::Queued | TurnState::Prepared) {
                cancel_before_spawn(&tx, &mut t, now.utc_ms)?;
                let ev = store::append_managed_event_on_conn(
                    &tx,
                    Some(&t.session_id),
                    Some(&t.turn_id),
                    "turn_cancelled",
                    &json!({
                        "turn_id": t.turn_id,
                        "session_id": t.session_id,
                        "state": "cancelled",
                        "process_tree_confirmed": true,
                    }),
                    now.utc_ms,
                )
                .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
                tx.commit()
                    .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
                return Ok(Some(ev));
            }
            Ok(None)
        })?;
        if let Some(ev) = db_ev {
            self.inner.broadcast(&ev);
            return Ok(json!({
                "cancelled": true,
                "turn_id": turn_id,
                "process_tree_confirmed": true,
            }));
        }

        Ok(json!({
            "cancelled": false,
            "turn_id": turn_id,
            "process_tree_confirmed": true,
        }))
    }

    /// Delivers the operator's decision. The decision is recorded before the CLI receives it.
    pub fn answer_approval(
        &self,
        approval_id: &str,
        session_id: &str,
        turn_id: &str,
        decision: &str,
    ) -> Result<Value, CoordError> {
        let choice = parse_decision(decision).ok_or_else(|| {
            CoordError::invalid_input("decision must be allow_once, allow_session, or deny")
        })?;
        let gone = || {
            CoordError::new(
                CoordErrorCode::Conflict,
                false,
                "this permission request is no longer waiting for an answer",
            )
        };
        let waiting = self
            .inner
            .approvals
            .take(approval_id, |w| {
                w.session_id == session_id
                    && w.turn_id == turn_id
                    && (choice != ApprovalDecision::AllowSession || w.request.allow_session)
            })
            .ok_or_else(gone)?;
        // If recording fails, the dropped channel tells the CLI "deny".
        append_event(
            &self.inner,
            session_id,
            Some(turn_id),
            EVENT_KIND_APPROVAL_RESOLVED,
            json!({
                "approval_id": approval_id, "session_id": session_id, "turn_id": turn_id,
                "decision": decision, "decided_by": "operator",
            }),
        )?;
        waiting.answer.send(choice).map_err(|_| gone())?;
        Ok(json!({ "approval_id": approval_id, "decision": decision }))
    }

    pub fn stop_session(&self, session_id: &str, timeout: Duration) -> Result<Value, CoordError> {
        let sid = session_id.to_owned();
        let events = self.inner.service.run_db_tx(move |sqlite, now, _abort| {
            let tx = sqlite
                .conn_mut()
                .transaction()
                .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
            let Some(mut s) = store::get_managed_session_on_conn(&tx, &sid)
                .map_err(|e| CoordError::storage_unavailable(e.to_string()))?
            else {
                return Err(CoordError::not_found(format!("session '{sid}' not found")));
            };
            let mut emitted = Vec::new();
            for db_t in store::list_turns_for_session_on_conn(&tx, &sid)
                .map_err(|e| CoordError::storage_unavailable(e.to_string()))?
            {
                if matches!(db_t.state, TurnState::Queued | TurnState::Prepared) {
                    let mut t = db_t;
                    let tid = t.turn_id.clone();
                    t.state = TurnState::Cancelled;
                    t.updated_at_utc_ms = now.utc_ms;
                    store::update_managed_turn_on_conn(&tx, &t)
                        .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
                    emitted.push(
                        store::append_managed_event_on_conn(
                            &tx,
                            Some(&sid),
                            Some(&tid),
                            "turn_cancelled",
                            &json!({
                                "turn_id": tid,
                                "session_id": sid,
                                "state": "cancelled",
                                "process_tree_confirmed": true,
                            }),
                            now.utc_ms,
                        )
                        .map_err(|e| CoordError::storage_unavailable(e.to_string()))?,
                    );
                }
            }
            s.status = "stopped".to_owned();
            s.updated_at_utc_ms = now.utc_ms;
            store::upsert_managed_session_on_conn(&tx, &s)
                .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
            emitted.push(
                store::append_managed_event_on_conn(
                    &tx,
                    Some(&sid),
                    None,
                    "session_stopped",
                    &json!({ "session_id": sid, "status": "stopped" }),
                    now.utc_ms,
                )
                .map_err(|e| CoordError::storage_unavailable(e.to_string()))?,
            );
            tx.commit()
                .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
            Ok(emitted)
        })?;

        // Mutate in-memory runner state ONLY after the DB transaction commits.
        {
            let mut reg = self.inner.runners.lock().expect("runners");
            let st = reg
                .sessions
                .entry(session_id.to_owned())
                .or_insert_with(SessionQueueState::new);
            st.stopped = true;
            st.queue.clear();
            if let Some(ref a) = st.active {
                a.cancel.store(true, Ordering::SeqCst);
            }
            // Snapshot capture is not cancelled here: stopping the session
            // still yields a verified post-turn snapshot after the process
            // tree is confirmed stopped. Only bounded daemon shutdown cancels.
        }
        invoke_test_hook(&self.inner, "stop_session_cancel_flag_set");
        for ev in &events {
            self.inner.broadcast(ev);
        }

        let deadline = Instant::now() + timeout;
        let mut reg = self.inner.runners.lock().expect("runners");
        while reg
            .sessions
            .get(session_id)
            .is_some_and(|s| s.active.is_some() || s.worker_running)
        {
            let rem = deadline.saturating_duration_since(Instant::now());
            if rem.is_zero() {
                return Ok(json!({
                    "stopped": true,
                    "session_id": session_id,
                    "process_tree_confirmed": false,
                }));
            }
            let (g, _) = self
                .inner
                .runners_cv
                .wait_timeout(reg, rem)
                .expect("runners cv");
            reg = g;
        }
        let confirmed = reg
            .sessions
            .get(session_id)
            .map(|s| s.last_process_tree_confirmed)
            .unwrap_or(true);
        Ok(json!({
            "stopped": true,
            "session_id": session_id,
            "process_tree_confirmed": confirmed,
        }))
    }
    pub fn shutdown_bounded(&self, timeout: Duration) -> Value {
        {
            let mut reg = self.inner.runners.lock().expect("runners");
            reg.shutting_down = true;
            for st in reg.sessions.values_mut() {
                st.stopped = true;
                st.queue.clear();
                if let Some(ref a) = st.active {
                    a.cancel.store(true, Ordering::SeqCst);
                }
                if let Some(ref sc) = st.snapshot_cancel {
                    sc.store(true, Ordering::SeqCst);
                }
            }
        }
        let deadline = Instant::now() + timeout;
        let mut reg = self.inner.runners.lock().expect("runners");
        while reg
            .sessions
            .values()
            .any(|s| s.active.is_some() || s.worker_running)
        {
            let rem = deadline.saturating_duration_since(Instant::now());
            if rem.is_zero() {
                let unconfirmed: Vec<String> = reg
                    .sessions
                    .iter()
                    .filter(|(_, s)| {
                        s.active.is_some() || s.worker_running || !s.last_process_tree_confirmed
                    })
                    .map(|(k, _)| k.clone())
                    .collect();
                return json!({
                    "all_stopped": false,
                    "process_tree_confirmed": false,
                    "unconfirmed_sessions": unconfirmed,
                });
            }
            let (g, _) = self
                .inner
                .runners_cv
                .wait_timeout(reg, rem)
                .expect("runners cv");
            reg = g;
        }
        let unconfirmed: Vec<String> = reg
            .sessions
            .iter()
            .filter(|(_, s)| !s.last_process_tree_confirmed)
            .map(|(k, _)| k.clone())
            .collect();
        json!({
            "all_stopped": true,
            "process_tree_confirmed": unconfirmed.is_empty(),
            "unconfirmed_sessions": unconfirmed,
        })
    }
}
fn invoke_test_hook(inner: &Inner, point: &str) {
    let hook = inner.test_sync_hook.lock().expect("test_sync_hook").clone();
    if let Some(h) = hook {
        h(point);
    }
}

struct SnapshotRunGuard {
    inner: Arc<Inner>,
    session_id: String,
}

impl Drop for SnapshotRunGuard {
    fn drop(&mut self) {
        let mut reg = self.inner.runners.lock().expect("runners");
        if let Some(st) = reg.sessions.get_mut(&self.session_id) {
            st.snapshot_running = false;
            st.snapshot_cancel = None;
        }
        self.inner.runners_cv.notify_all();
    }
}

fn begin_snapshot_capture(
    inner: &Arc<Inner>,
    session_id: &str,
    allow_active_turn: bool,
    wait_for_slot: bool,
) -> Result<(Arc<AtomicBool>, SnapshotRunGuard), CoordError> {
    let mut reg = inner.runners.lock().expect("runners");
    loop {
        if reg.shutting_down {
            return Err(CoordError::new(
                CoordErrorCode::ShuttingDown,
                true,
                "daemon is shutting down",
            ));
        }
        let st = reg
            .sessions
            .entry(session_id.to_owned())
            .or_insert_with(SessionQueueState::new);
        if st.snapshot_running {
            if !wait_for_slot {
                return Err(CoordError::new(
                    CoordErrorCode::Conflict,
                    false,
                    "a worktree snapshot is already running for this session",
                ));
            }
            // Turn-end captures must not be lost to a conflict: they wait for
            // the running snapshot to finish. Only this session's worker
            // thread blocks; the database worker and other sessions are
            // unaffected, and shutdown still interrupts the wait.
            let (g, _) = inner
                .runners_cv
                .wait_timeout(reg, Duration::from_millis(200))
                .expect("runners cv");
            reg = g;
            continue;
        }
        if !allow_active_turn && st.active.is_some() {
            return Err(CoordError::new(
                CoordErrorCode::Conflict,
                false,
                "operator snapshots are allowed only between turns",
            ));
        }
        let flag = Arc::new(AtomicBool::new(false));
        st.snapshot_running = true;
        st.snapshot_cancel = Some(Arc::clone(&flag));
        return Ok((
            flag,
            SnapshotRunGuard {
                inner: Arc::clone(inner),
                session_id: session_id.to_owned(),
            },
        ));
    }
}

fn append_snapshot_event(
    inner: &Arc<Inner>,
    session_id: &str,
    turn_id: Option<&str>,
    kind: &str,
    payload: Value,
) {
    let _ = append_event(inner, session_id, turn_id, kind, payload);
}

fn append_event(
    inner: &Arc<Inner>,
    session_id: &str,
    turn_id: Option<&str>,
    kind: &str,
    payload: Value,
) -> Result<(), CoordError> {
    let sid = session_id.to_owned();
    let tid = turn_id.map(str::to_owned);
    let kind_s = kind.to_owned();
    let ev = inner.service.run_db_tx(move |sqlite, now, _abort| {
        let tx = sqlite
            .conn_mut()
            .transaction()
            .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
        let ev = store::append_managed_event_on_conn(
            &tx,
            Some(&sid),
            tid.as_deref(),
            &kind_s,
            &payload,
            now.utc_ms,
        )
        .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
        tx.commit()
            .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
        Ok(ev)
    })?;
    inner.broadcast(&ev);
    Ok(())
}

/// Puts the requests of one turn in front of the operator and records what happened to them.
struct TurnApprovals {
    inner: Arc<Inner>,
    session_id: String,
    turn_id: String,
}

impl TurnApprovals {
    fn record(&self, kind: &str, id: &str, details: Value) -> Result<(), CoordError> {
        let mut payload = details;
        payload["approval_id"] = json!(id);
        payload["session_id"] = json!(self.session_id);
        payload["turn_id"] = json!(self.turn_id);
        append_event(
            &self.inner,
            &self.session_id,
            Some(&self.turn_id),
            kind,
            payload,
        )
    }
}

impl ApprovalBroker for TurnApprovals {
    fn open(
        &self,
        request: ApprovalRequest,
    ) -> Result<(String, mpsc::Receiver<ApprovalDecision>), String> {
        let id = gen_id("apr");
        let details = json!({ "request": request });
        // Listed first, so that the event already finds the request in the snapshot.
        let answer = self
            .inner
            .approvals
            .add(id.clone(), &self.session_id, &self.turn_id, request);
        // A request that cannot be recorded is not offered, so nothing is allowed off the record.
        if let Err(e) = self.record(EVENT_KIND_APPROVAL_REQUESTED, &id, details) {
            self.inner.approvals.take(&id, |_| true);
            return Err(e.message);
        }
        Ok((id, answer))
    }

    fn close(&self, id: &str, reason: &str) {
        if self.inner.approvals.take(id, |_| true).is_some() {
            let _ = self.record(
                EVENT_KIND_APPROVAL_RESOLVED,
                id,
                json!({ "decision": "deny", "decided_by": reason }),
            );
        }
    }
}

fn capture_snapshot_impl(
    inner: &Arc<Inner>,
    session_id: &str,
    turn_id: Option<&str>,
    trigger: &str,
    process_tree_confirmed: bool,
    allow_active_turn: bool,
) -> Result<Value, CoordError> {
    if !process_tree_confirmed {
        let payload = json!({
            "session_id": session_id,
            "turn_id": turn_id,
            "trigger": trigger,
            "verified": false,
            "reason": "process tree stop was not confirmed; no verified snapshot was published",
        });
        append_snapshot_event(
            inner,
            session_id,
            turn_id,
            "worktree_snapshot_skipped",
            payload.clone(),
        );
        return Ok(json!({
            "captured": false,
            "verified": false,
            "reason": payload["reason"],
        }));
    }
    // Turn-end captures wait for the snapshot slot rather than failing with a
    // conflict; every other begin failure is still reported as an event so a
    // missing snapshot is never silent.
    let wait_for_slot = trigger == "turn_end";
    let (cancel, _guard) =
        match begin_snapshot_capture(inner, session_id, allow_active_turn, wait_for_slot) {
            Ok(v) => v,
            Err(e) => {
                append_snapshot_event(
                    inner,
                    session_id,
                    turn_id,
                    "worktree_snapshot_failed",
                    json!({
                        "session_id": session_id,
                        "turn_id": turn_id,
                        "trigger": trigger,
                        "verified": false,
                        "error": e.message,
                    }),
                );
                return Err(e);
            }
        };
    invoke_test_hook(inner, "snapshot_capture_started");
    let sid_read = session_id.to_owned();
    let read_res = inner.service.run_db_read(move |sqlite, _now| {
        let sess = store::get_managed_session(sqlite, &sid_read)
            .map_err(|e| CoordError::storage_unavailable(e.to_string()))?
            .ok_or_else(|| CoordError::not_found(format!("session '{sid_read}' not found")))?;
        let latest = store::latest_worktree_snapshot_on_conn(sqlite.conn(), &sid_read)
            .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
        Ok((sess, latest))
    });
    let (session, latest) = match read_res {
        Ok(v) => v,
        Err(e) => {
            append_snapshot_event(
                inner,
                session_id,
                turn_id,
                "worktree_snapshot_failed",
                json!({
                    "session_id": session_id,
                    "turn_id": turn_id,
                    "trigger": trigger,
                    "verified": false,
                    "error": e.message,
                }),
            );
            return Err(e);
        }
    };
    let Some(identity) = crate::gitwork::identity_from_metadata(&session.metadata) else {
        return Err(CoordError::invalid_input(
            "session has no isolated Git worktree; snapshot is unavailable",
        ));
    };
    let next_seq = latest.as_ref().map(|r| r.seq + 1).unwrap_or(1);
    let snapshot_id = gen_id("wtsnap");
    let capture = match crate::gitwork::capture_snapshot_objects(
        &identity,
        session_id,
        next_seq,
        &inner.state_dir,
        Some(&cancel),
    ) {
        Ok(c) => c,
        Err(e) => {
            append_snapshot_event(
                inner,
                session_id,
                turn_id,
                "worktree_snapshot_failed",
                json!({
                    "session_id": session_id,
                    "turn_id": turn_id,
                    "trigger": trigger,
                    "verified": false,
                    "error": e.message,
                }),
            );
            return Err(e);
        }
    };
    let excluded_string = serde_json::to_string(&capture.excluded)
        .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
    let sid_tx = session_id.to_owned();
    let tid_tx = turn_id.map(str::to_owned);
    let trigger_tx = trigger.to_owned();
    let row = store::WorktreeSnapshotRecord {
        snapshot_id: snapshot_id.clone(),
        session_id: session_id.to_owned(),
        turn_id: turn_id.map(str::to_owned),
        seq: next_seq,
        trigger: trigger.to_owned(),
        process_tree_confirmed: true,
        base_commit: identity.base_commit.clone(),
        tree_oid: capture.tree_oid.clone(),
        commit_oid: capture.commit_oid.clone(),
        ref_name: capture.ref_name.clone(),
        file_count: capture.file_count as i64,
        total_bytes: capture.total_bytes as i64,
        excluded_truncated: capture.excluded_truncated,
        excluded_paths_json: excluded_string,
        created_at_utc_ms: 0,
    };
    let expected_prev_seq = latest.as_ref().map(|r| r.seq).unwrap_or(0);
    let capture_file_count = capture.file_count;
    let capture_excluded_count = capture.excluded.len();
    let capture_excluded_paths = capture.excluded.clone();
    let mut row_to_insert = row;
    let written = inner.service.run_db_tx(move |sqlite, now, _abort| {
        let tx = sqlite
            .conn_mut()
            .transaction()
            .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
        let latest_now = store::latest_worktree_snapshot_on_conn(&tx, &sid_tx)
            .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
        let prev_now = latest_now.as_ref().map(|r| r.seq).unwrap_or(0);
        if prev_now != expected_prev_seq {
            return Err(CoordError::new(
                CoordErrorCode::Conflict,
                false,
                "snapshot sequence changed concurrently; captured objects were not published as verified",
            ));
        }
        row_to_insert.created_at_utc_ms = now.utc_ms;
        store::insert_worktree_snapshot_on_conn(&tx, &row_to_insert)
            .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
        let ev = store::append_managed_event_on_conn(
            &tx,
            Some(&sid_tx),
            tid_tx.as_deref(),
            "worktree_snapshot_captured",
            &json!({
                "session_id": sid_tx,
                "turn_id": tid_tx,
                "trigger": trigger_tx,
                "verified": true,
                "snapshot_id": row_to_insert.snapshot_id,
                "seq": row_to_insert.seq,
                "tree_oid": row_to_insert.tree_oid,
                "commit_oid": row_to_insert.commit_oid,
                "ref_name": row_to_insert.ref_name,
                "file_count": capture_file_count,
                "excluded_count": capture_excluded_count,
                "process_tree_confirmed": true,
            }),
            now.utc_ms,
        )
        .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
        tx.commit()
            .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
        Ok((row_to_insert, ev))
    });
    let (row, ev) = match written {
        Ok(v) => v,
        Err(e) => {
            append_snapshot_event(
                inner,
                session_id,
                turn_id,
                "worktree_snapshot_failed",
                json!({
                    "session_id": session_id,
                    "turn_id": turn_id,
                    "trigger": trigger,
                    "verified": false,
                    "error": format!("snapshot objects exist but the database record was not published: {}", e.message),
                }),
            );
            return Err(e);
        }
    };
    inner.broadcast(&ev);
    let excluded_count = capture_excluded_count;
    Ok(json!({
        "captured": true,
        "verified": true,
        "snapshot_id": row.snapshot_id,
        "session_id": row.session_id,
        "turn_id": row.turn_id,
        "seq": row.seq,
        "trigger": row.trigger,
        "base_commit": row.base_commit,
        "tree_oid": row.tree_oid,
        "commit_oid": row.commit_oid,
        "ref_name": row.ref_name,
        "file_count": capture_file_count,
        "excluded_count": excluded_count,
        "excluded_paths": capture_excluded_paths.iter().take(100).collect::<Vec<_>>(),
        "excluded_truncated": capture.excluded_truncated || excluded_count > 100,
        "process_tree_confirmed": true,
    }))
}

/// A prepared turn owns the running state until it is sent or cancelled.
/// Queued turns do not own it, and cancelling them must leave other work alone.
fn cancel_before_spawn(
    tx: &rusqlite::Transaction<'_>,
    turn: &mut store::ManagedTurnRecord,
    now: i64,
) -> Result<(), CoordError> {
    if turn.state == TurnState::Prepared {
        tx.execute("UPDATE managed_sessions SET status='idle', updated_at_utc_ms=?1 WHERE session_id=?2 AND status='running'",
            rusqlite::params![now,turn.session_id]).map_err(|e|CoordError::storage_unavailable(e.to_string()))?;
    }
    turn.state = TurnState::Cancelled;
    turn.updated_at_utc_ms = now;
    turn.process_tree_confirmed = true;
    store::update_managed_turn_on_conn(tx, turn)
        .map_err(|e| CoordError::storage_unavailable(e.to_string()))
}

fn run_session_worker(inner: Arc<Inner>, session_id: String) {
    loop {
        let (turn_id, cancel) = {
            let mut reg = inner.runners.lock().expect("runners");
            let shutting_down = reg.shutting_down;
            let Some(st) = reg.sessions.get_mut(&session_id) else {
                inner.runners_cv.notify_all();
                return;
            };
            if st.stopped || st.paused || shutting_down {
                st.worker_running = false;
                st.active = None;
                inner.runners_cv.notify_all();
                return;
            }
            // Snapshot wakeup_epoch before dropping lock to query SQLite so we cannot lose
            // a concurrent send_message / resume_queue wakeup.
            let observed_epoch = st.wakeup_epoch;
            drop(reg);
            let sid_q = session_id.clone();
            let db_next = inner.service.run_db_read(move |sqlite, _now| {
                store::next_queued_turn_for_session(sqlite, &sid_q)
                    .map_err(|e| CoordError::storage_unavailable(e.to_string()))
            });
            if matches!(db_next, Ok(None)) {
                invoke_test_hook(&inner, "worker_after_db_none");
            }
            let mut reg = inner.runners.lock().expect("runners");
            let shutting_down2 = reg.shutting_down;
            let Some(mut st) = reg.sessions.get_mut(&session_id) else {
                inner.runners_cv.notify_all();
                return;
            };
            if st.stopped || st.paused || shutting_down2 {
                st.worker_running = false;
                st.active = None;
                inner.runners_cv.notify_all();
                return;
            }
            let next_tid = match db_next {
                Ok(Some(rec)) => {
                    if let Some(pos) = st.queue.iter().position(|q| q == &rec.turn_id) {
                        st.queue.remove(pos);
                    }
                    rec.turn_id
                }
                Ok(None) => {
                    if st.wakeup_epoch != observed_epoch || !st.queue.is_empty() {
                        // New work was committed while we queried SQLite; loop and re-read DB.
                        continue;
                    }
                    st.worker_running = false;
                    st.active = None;
                    inner.runners_cv.notify_all();
                    return;
                }
                Err(err) => {
                    let msg = format!("failed to read next queued turn: {}", err.message);
                    st.last_storage_error = Some(msg.clone());
                    st.paused = true;
                    st.worker_running = false;
                    st.active = None;
                    inner.runners_cv.notify_all();
                    drop(reg);
                    inner.broadcast_ephemeral(
                        &session_id,
                        "",
                        EVENT_KIND_STORAGE_ERROR,
                        json!({
                            "session_id": session_id,
                            "error": msg,
                        }),
                    );
                    return;
                }
            };
            // A running snapshot is still reading the worktree; the turn must
            // wait so the snapshot is never verified against a tree whose
            // processes were actually starting back up. Only this session's
            // worker thread blocks; the database worker and other sessions
            // are unaffected, and stop/pause/shutdown still interrupt.
            while st.snapshot_running {
                let (g, _) = inner
                    .runners_cv
                    .wait_timeout(reg, Duration::from_millis(100))
                    .expect("runners cv");
                reg = g;
                let shutting = reg.shutting_down;
                let Some(st2) = reg.sessions.get_mut(&session_id) else {
                    inner.runners_cv.notify_all();
                    return;
                };
                if st2.stopped || st2.paused || shutting {
                    st2.worker_running = false;
                    st2.active = None;
                    inner.runners_cv.notify_all();
                    return;
                }
                st = st2;
            }
            let cancel = Arc::new(AtomicBool::new(false));
            st.active = Some(ActiveTurnControl {
                turn_id: next_tid.clone(),
                cancel: Arc::clone(&cancel),
            });
            (next_tid, cancel)
        };

        let tree_ok = execute_one_turn(&inner, &session_id, &turn_id, cancel);

        {
            let mut reg = inner.runners.lock().expect("runners");
            if let Some(st) = reg.sessions.get_mut(&session_id) {
                st.active = None;
                st.last_process_tree_confirmed = tree_ok;
            }
            inner.runners_cv.notify_all();
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn persist_partial_turn_meta(
    inner: &Inner,
    session_id: &str,
    turn_id: &str,
    meta: &AntigravityTurnMeta,
    update_session_native_id: bool,
) {
    let sid = session_id.to_owned();
    let tid = turn_id.to_owned();
    let conv_id = meta.conversation_id.clone();
    let conf_model = meta.confirmed_model.clone();
    let usage_json = meta
        .usage
        .as_ref()
        .and_then(|u| serde_json::to_string(u).ok());
    if conv_id.is_none() && conf_model.is_none() && usage_json.is_none() {
        return;
    }
    let _ = inner.service.run_db_tx(move |sqlite, now, _abort| {
        let tx = sqlite
            .conn_mut()
            .transaction()
            .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
        if let Some(mut turn) = store::get_managed_turn_on_conn(&tx, &tid)
            .map_err(|e| CoordError::storage_unavailable(e.to_string()))?
            && !turn.state.is_terminal()
        {
            let mut changed = false;
            if let Some(ref cid) = conv_id
                && turn.native_session_id.as_deref() != Some(cid.as_str())
            {
                turn.native_session_id = Some(cid.clone());
                changed = true;
            }
            if let Some(ref uj) = usage_json
                && turn.usage_json.as_deref() != Some(uj.as_str())
            {
                turn.usage_json = Some(uj.clone());
                changed = true;
            }
            if changed {
                turn.updated_at_utc_ms = now.utc_ms;
                store::update_managed_turn_on_conn(&tx, &turn)
                    .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
            }
        }
        if let Some(mut sess) = store::get_managed_session_on_conn(&tx, &sid)
            .map_err(|e| CoordError::storage_unavailable(e.to_string()))?
        {
            let mut changed = false;
            if update_session_native_id
                && let Some(ref cid) = conv_id
                && sess.native_session_id.as_deref() != Some(cid.as_str())
            {
                sess.native_session_id = Some(cid.clone());
                changed = true;
            }
            if let Some(ref cm) = conf_model
                && sess.confirmed_model.as_deref() != Some(cm.as_str())
            {
                sess.confirmed_model = Some(cm.clone());
                changed = true;
            }
            if changed {
                sess.updated_at_utc_ms = now.utc_ms;
                store::upsert_managed_session_on_conn(&tx, &sess)
                    .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
            }
        }
        tx.commit()
            .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
        Ok(())
    });
}

#[allow(clippy::too_many_arguments)]
fn finish_turn(
    inner: &Inner,
    session_id: &str,
    turn_id: &str,
    state: TurnState,
    final_text: Option<String>,
    native_session_id: Option<String>,
    confirmed_model: Option<String>,
    usage_json: Option<String>,
    error_json: Option<String>,
    exit_code: Option<i32>,
    tree_confirmed: bool,
    update_session_native_id: bool,
) -> bool {
    {
        let mut reg = inner.runners.lock().expect("runners");
        if let Some(st) = reg.sessions.get_mut(session_id) {
            st.temporary_error = None;
        }
    }
    let sid = session_id.to_owned();
    let tid = turn_id.to_owned();
    let kind = format!("turn_{}", state.as_str());
    let res = inner.service.run_db_tx(move |sqlite, now, _abort| {
        let tx = sqlite
            .conn_mut()
            .transaction()
            .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
        let Some(mut turn) = store::get_managed_turn_on_conn(&tx, &tid)
            .map_err(|e| CoordError::storage_unavailable(e.to_string()))?
        else {
            return Ok(None);
        };
        // Never overwrite an already-terminal turn state (e.g., cancelled -> failed).
        if turn.state.is_terminal() {
            return Ok(None);
        }
        turn.state = state;
        turn.final_text = final_text.clone();
        turn.native_session_id = native_session_id.clone();
        turn.usage_json = usage_json.clone();
        turn.error_json = error_json.clone();
        turn.exit_code = exit_code;
        turn.process_tree_confirmed = tree_confirmed;
        turn.updated_at_utc_ms = now.utc_ms;
        store::update_managed_turn_on_conn(&tx, &turn)
            .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;

        if let Some(mut sess) = store::get_managed_session_on_conn(&tx, &sid)
            .map_err(|e| CoordError::storage_unavailable(e.to_string()))?
        {
            if update_session_native_id && let Some(ref nat) = native_session_id {
                sess.native_session_id = Some(nat.clone());
            }
            if let Some(ref cm) = confirmed_model {
                sess.confirmed_model = Some(cm.clone());
            }
            if sess.status != "stopped" {
                sess.status = if state == TurnState::Indeterminate {
                    "indeterminate".to_owned()
                } else {
                    "idle".to_owned()
                };
            }
            sess.updated_at_utc_ms = now.utc_ms;
            store::upsert_managed_session_on_conn(&tx, &sess)
                .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
        }

        let (final_preview, final_truncated) = final_text
            .as_deref()
            .map(|s| truncate_utf8_preview(s, 512))
            .unwrap_or_else(|| (String::new(), false));
        let usage_val = usage_json
            .as_deref()
            .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
            .unwrap_or(Value::Null);
        let ev = store::append_managed_event_on_conn(
            &tx,
            Some(&sid),
            Some(&tid),
            &kind,
            &json!({
                "turn_id": tid,
                "session_id": sid,
                "state": state.as_str(),
                "final_text": if final_text.is_some() { Value::String(final_preview) } else { Value::Null },
                "final_truncated": final_truncated,
                "final_bytes": final_text.as_ref().map(|s| s.len()).unwrap_or(0),
                "native_session_id": native_session_id,
                "confirmed_model": confirmed_model,
                "usage": usage_val,
                "error_json": error_json,
                "exit_code": exit_code,
                "process_tree_confirmed": tree_confirmed,
            }),
            now.utc_ms,
        )
        .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
        tx.commit()
            .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
        Ok(Some(ev))
    });
    match res {
        Ok(Some(ev)) => {
            inner.broadcast(&ev);
        }
        Ok(None) => {}
        Err(err) => {
            // Never silently swallow a persistence failure on turn completion.
            let msg = format!(
                "failed to persist turn outcome ({}): {}",
                state.as_str(),
                err.message
            );
            {
                let mut reg = inner.runners.lock().expect("runners");
                if let Some(st) = reg.sessions.get_mut(session_id) {
                    st.last_storage_error = Some(msg.clone());
                    // Pause further turns on this session until operator inspects storage health.
                    st.paused = true;
                }
            }
            inner.broadcast_ephemeral(
                session_id,
                turn_id,
                EVENT_KIND_STORAGE_ERROR,
                json!({
                    "session_id": session_id,
                    "turn_id": turn_id,
                    "attempted_state": state.as_str(),
                    "error": msg,
                }),
            );
        }
    }
    tree_confirmed
}

/// Give the turn its own team tools. Any failure stops the turn before the CLI starts, so
/// a message never spends quota while the agent silently lacks the tools it was promised.
fn open_team_access(
    inner: &Arc<Inner>,
    session_id: &str,
    turn_id: &str,
    identity: Option<&crate::gitwork::WorktreeIdentity>,
    manifest: &crate::adapters::AdapterManifest,
    plan: &mut crate::adapters::LaunchPlan,
) -> Result<Option<Value>, CoordError> {
    let sid = session_id.to_owned();
    let session = inner.service.run_db_read(move |sqlite, _now| {
        store::get_managed_session(sqlite, &sid)
            .map_err(|e| CoordError::storage_unavailable(e.to_string()))?
            .ok_or_else(|| CoordError::not_found("session not found"))
    })?;
    let Some(binding) = TeamBinding::from_metadata(&session.metadata) else {
        return Ok(None);
    };
    let unavailable = |msg: &str| CoordError::new(CoordErrorCode::Conflict, false, msg);
    let identity = identity
        .filter(|_| manifest.team_tools.is_some())
        .ok_or_else(|| unavailable("team tools are not available for this session"))?;
    let invites = inner
        .invites
        .lock()
        .expect("invites slot")
        .clone()
        .ok_or_else(|| unavailable("team tools are not served by this process"))?;
    let member = inner.service.validate_member_for_invite(
        session.project_id.clone(),
        binding.run_id.clone(),
        binding.participant_id.clone(),
    )?;
    if member.active_instance_id.is_some() {
        return Err(unavailable(
            "an attached session is already connected as this participant; disconnect it first",
        ));
    }
    let program = std::env::current_exe()
        .map_err(|e| CoordError::storage_unavailable(format!("daemon executable: {e}")))?;

    let row = store::TurnTeamAccessRecord {
        turn_id: turn_id.to_owned(),
        managed_session_id: session_id.to_owned(),
        project_id: session.project_id.clone(),
        run_id: binding.run_id.clone(),
        participant_id: binding.participant_id.clone(),
        instance_id: None,
        created_at_utc_ms: 0,
    };
    inner.service.run_db_tx(move |sqlite, now, _abort| {
        store::insert_turn_team_access_on_conn(
            sqlite.conn(),
            &store::TurnTeamAccessRecord {
                created_at_utc_ms: now.utc_ms,
                ..row
            },
        )
        .map_err(|e| CoordError::storage_unavailable(e.to_string()))
    })?;
    // Registered before the invite exists, so every later failure is cleaned up with the turn.
    inner.team_access.lock().expect("team access").insert(
        turn_id.to_owned(),
        TurnTeamAccess {
            session_id: session_id.to_owned(),
            worktree_dir: identity.worktree_dir.clone(),
            invite_id: None,
            caller: None,
        },
    );
    let issued = invites
        .lock()
        .expect("invites")
        .issue_turn_invite(
            turn_id,
            batonloom_core::ProjectId::new(&session.project_id),
            batonloom_core::RunId::new(&binding.run_id),
            batonloom_core::SessionId::new(&binding.participant_id),
            binding.role.clone(),
        )
        .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
    if let Some(access) = inner
        .team_access
        .lock()
        .expect("team access")
        .get_mut(turn_id)
    {
        access.invite_id = Some(issued.invite_id);
    }
    let server = team::server_entry(&inner.state_dir, &program, &issued.invite_file);
    if manifest.team_tools == Some(TeamToolsMode::CodexConfigArgs) {
        crate::adapters::codex::add_team_server_args(&mut plan.args, &server);
        return Ok(None);
    }
    if manifest.driver == DriverKind::Antigravity && antigravity_is_live(&plan.selected_options) {
        team::reject_other_server(&identity.worktree_dir)?;
        return Ok(Some(server));
    }
    team::write_config(&inner.state_dir, &identity.worktree_dir, &server)?;
    Ok(None)
}

/// Revoke everything `open_team_access` gave to the turn. Safe to call repeatedly.
fn close_team_access(inner: &Arc<Inner>, turn_id: &str) {
    let Some(access) = inner
        .team_access
        .lock()
        .expect("team access")
        .remove(turn_id)
    else {
        return;
    };
    if let Some(invite_id) = access.invite_id
        && let Some(invites) = inner.invites.lock().expect("invites slot").clone()
    {
        invites.lock().expect("invites").revoke_invite(&invite_id);
    }
    if let Some(ctx) = access.caller {
        let _ = inner.service.disconnect_instance(ctx);
    }
    let problem = match team::remove_config(&inner.state_dir, &access.worktree_dir) {
        Ok(true) => return,
        Ok(false) => format!(
            "'{}' was modified during the turn and was kept in the working copy",
            team::CONFIG_REL_PATH
        ),
        Err(e) => e.message,
    };
    append_snapshot_event(
        inner,
        &access.session_id,
        Some(turn_id),
        "team_tools_cleanup_incomplete",
        json!({ "session_id": access.session_id, "turn_id": turn_id, "reason": problem }),
    );
}

fn execute_one_turn(
    inner: &Arc<Inner>,
    session_id: &str,
    turn_id: &str,
    cancel: Arc<AtomicBool>,
) -> bool {
    let tree_ok = execute_one_turn_inner(inner, session_id, turn_id, cancel);
    close_team_access(inner, turn_id);
    let sid = session_id.to_owned();
    let isolated = inner
        .service
        .run_db_read(move |sqlite, _now| {
            let sess = store::get_managed_session(sqlite, &sid)
                .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
            Ok(sess.is_some_and(|s| crate::gitwork::identity_from_metadata(&s.metadata).is_some()))
        })
        .unwrap_or(false);
    if isolated {
        invoke_test_hook(inner, "post_turn_snapshot_begin");
        let _ = capture_snapshot_impl(inner, session_id, Some(turn_id), "turn_end", tree_ok, true);
        invoke_test_hook(inner, "post_turn_snapshot_end");
    }
    tree_ok
}

fn execute_one_turn_inner(
    inner: &Arc<Inner>,
    session_id: &str,
    turn_id: &str,
    cancel: Arc<AtomicBool>,
) -> bool {
    let sid_r = session_id.to_owned();
    let tid_r = turn_id.to_owned();
    invoke_test_hook(inner, "execute_before_prep_tx");
    // Step 1: fast DB read of turn, session, grant, and adapter metadata (NO hashing inside DB thread).
    let pre = inner.service.run_db_read(move |sqlite, _now| {
        let Some(turn) = store::get_managed_turn(sqlite, &tid_r)
            .map_err(|e| CoordError::storage_unavailable(e.to_string()))?
        else {
            return Err(CoordError::not_found("turn not found"));
        };
        if turn.state == TurnState::Cancelled {
            return Err(CoordError::new(
                CoordErrorCode::Conflict,
                false,
                "turn already cancelled",
            ));
        }
        if turn.state != TurnState::Queued {
            return Err(CoordError::new(
                CoordErrorCode::Conflict,
                false,
                "turn is not in queued state",
            ));
        }
        let Some(sess) = store::get_managed_session(sqlite, &sid_r)
            .map_err(|e| CoordError::storage_unavailable(e.to_string()))?
        else {
            return Err(CoordError::not_found("session not found"));
        };
        if sess.status == "stopped" {
            return Err(CoordError::new(
                CoordErrorCode::Conflict,
                false,
                "session stopped before prepare",
            ));
        }
        let adapter_id = sess
            .adapter_id
            .clone()
            .ok_or_else(|| CoordError::policy_denied("session has no adapter_id"))?;
        let profile_id = sess
            .profile_id
            .clone()
            .ok_or_else(|| CoordError::policy_denied("session has no profile_id"))?;
        let profile_version = sess
            .profile_version
            .ok_or_else(|| CoordError::policy_denied("session has no profile_version"))?;
        let grant_id = sess
            .trust_grant_id
            .clone()
            .ok_or_else(|| CoordError::policy_denied("session has no trust_grant_id"))?;
        let working_dir = sess
            .working_dir
            .clone()
            .ok_or_else(|| CoordError::policy_denied("session has no working_dir"))?;
        let scope_str = sess
            .metadata
            .get("permission_scope")
            .and_then(Value::as_str)
            .unwrap_or("read_only");
        let scope = PermissionScope::parse(scope_str)?;
        let (grant, resolved) =
            profiles::read_trust_grant_for_verification(sqlite, &grant_id, &adapter_id, scope)?;
        let isolation_identity = crate::gitwork::identity_from_metadata(&sess.metadata);
        Ok((
            adapter_id,
            profile_id,
            profile_version,
            grant_id,
            working_dir,
            scope,
            grant,
            resolved,
            isolation_identity,
        ))
    });

    let (
        adapter_id,
        profile_id,
        profile_version,
        grant_id,
        working_dir,
        scope,
        grant,
        resolved,
        isolation_identity,
    ) = match pre {
        Ok(v) => v,
        Err(err) => {
            if cancel.load(Ordering::SeqCst)
                || err.message.contains("already cancelled")
                || err.message.contains("session stopped before prepare")
            {
                return finish_turn(
                    inner,
                    session_id,
                    turn_id,
                    TurnState::Cancelled,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    true,
                    false,
                );
            }
            return finish_turn(
                inner,
                session_id,
                turn_id,
                TurnState::Failed,
                None,
                None,
                None,
                None,
                Some(serde_json::to_string(&err).unwrap_or_default()),
                None,
                true,
                false,
            );
        }
    };

    // Step 2: cancellable streaming SHA-256 strictly OUTSIDE the DB thread.
    let hook = inner.test_sync_hook.lock().expect("test_sync_hook").clone();
    let on_chunk_cb = |_: usize| {
        if let Some(ref h) = hook {
            h("hash_chunk");
        }
    };
    let hashed = match profiles::hash_trust_bindings(
        Path::new(&grant.executable_path),
        Path::new(&working_dir),
        resolved.manifest_copy_path.as_deref(),
        Some(&cancel),
        Some(&on_chunk_cb),
    ) {
        Ok(h) => h,
        Err(err) => {
            if cancel.load(Ordering::SeqCst) || err.message == "hash cancelled" {
                invoke_test_hook(inner, "hash_interrupted");
                return finish_turn(
                    inner,
                    session_id,
                    turn_id,
                    TurnState::Cancelled,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    true,
                    false,
                );
            }
            return finish_turn(
                inner,
                session_id,
                turn_id,
                TurnState::Failed,
                None,
                None,
                None,
                None,
                Some(serde_json::to_string(&err).unwrap_or_default()),
                None,
                true,
                false,
            );
        }
    };

    if cancel.load(Ordering::SeqCst) {
        return finish_turn(
            inner,
            session_id,
            turn_id,
            TurnState::Cancelled,
            None,
            None,
            None,
            None,
            None,
            None,
            true,
            false,
        );
    }

    if let Some(ref identity) = isolation_identity
        && let Err(err) = crate::gitwork::validate_worktree_identity(identity, &inner.state_dir)
    {
        return finish_turn(
            inner,
            session_id,
            turn_id,
            TurnState::Failed,
            None,
            None,
            None,
            None,
            Some(serde_json::to_string(&err).unwrap_or_default()),
            None,
            true,
            false,
        );
    }

    // Step 3: short DB write transaction re-verifying trust grant (revocation, path, digest,
    // manifest, working_dir, scope) and turn/session state before committing `Prepared`.
    let sid = session_id.to_owned();
    let tid = turn_id.to_owned();
    let prep = inner.service.run_db_tx(move |sqlite, now, _abort| {
        let Some(sess) = store::get_managed_session(sqlite, &sid)
            .map_err(|e| CoordError::storage_unavailable(e.to_string()))?
        else {
            return Err(CoordError::not_found("session not found"));
        };
        let profile_row = store::get_profile(sqlite, &profile_id, profile_version)
            .map_err(|e| CoordError::storage_unavailable(e.to_string()))?
            .ok_or_else(|| CoordError::policy_denied("pinned profile version missing"))?;
        let profile = ProfileRecord::from_row(profile_row)?;

        // Re-verify ALL trust bindings using the freshly computed off-thread digest.
        let verified = profiles::finalize_verify_trust(
            sqlite,
            &grant_id,
            &adapter_id,
            Path::new(&working_dir),
            scope,
            &hashed,
        )?;
        let supports_resume = verified.manifest.resume.is_some();

        let resume_pair = if supports_resume && let Some(ref nat_id) = sess.native_session_id {
            Some((
                ResumeContext {
                    adapter_id: adapter_id.clone(),
                    project_id: sess.project_id.clone(),
                    profile_id: profile_id.clone(),
                    session_id: sess.session_id.clone(),
                    native_session_id: nat_id.clone(),
                    authorized: true,
                },
                SessionScope {
                    project_id: sess.project_id.clone(),
                    profile_id: profile_id.clone(),
                    session_id: sess.session_id.clone(),
                },
            ))
        } else {
            None
        };
        profiles::check_option_scope(&adapter_id, &profile.options, scope)?;
        let plan = plan_launch(
            &verified.manifest,
            &profile.options,
            resume_pair.as_ref().map(|(c, s)| (c, s)),
            &[],
        )
        .map_err(|e| CoordError::policy_denied(format!("plan failed: {}", e.message)))?;
        let profile_turn_timeout = profile.turn_timeout_secs;

        let tx = sqlite
            .conn_mut()
            .transaction()
            .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
        let Some(mut t) = store::get_managed_turn_on_conn(&tx, &tid)
            .map_err(|e| CoordError::storage_unavailable(e.to_string()))?
        else {
            return Err(CoordError::not_found("turn not found"));
        };
        if t.state == TurnState::Cancelled {
            return Err(CoordError::new(
                CoordErrorCode::Conflict,
                false,
                "turn already cancelled",
            ));
        }
        if t.state != TurnState::Queued {
            return Err(CoordError::new(
                CoordErrorCode::Conflict,
                false,
                "turn is not in queued state",
            ));
        }
        let Some(mut sess_tx) = store::get_managed_session_on_conn(&tx, &sid)
            .map_err(|e| CoordError::storage_unavailable(e.to_string()))?
        else {
            return Err(CoordError::not_found("session not found"));
        };
        if sess_tx.status == "stopped" {
            t.state = TurnState::Cancelled;
            t.updated_at_utc_ms = now.utc_ms;
            store::update_managed_turn_on_conn(&tx, &t)
                .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
            let ev = store::append_managed_event_on_conn(
                &tx,
                Some(&sid),
                Some(&tid),
                "turn_cancelled",
                &json!({
                    "turn_id": tid,
                    "session_id": sid,
                    "state": "cancelled",
                    "process_tree_confirmed": true,
                }),
                now.utc_ms,
            )
            .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
            tx.commit()
                .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
            return Err(CoordError::new(
                CoordErrorCode::Conflict,
                false,
                format!("session stopped before prepare ({})", ev.event_seq),
            ));
        }
        t.state = TurnState::Prepared;
        t.updated_at_utc_ms = now.utc_ms;
        store::update_managed_turn_on_conn(&tx, &t)
            .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
        sess_tx.status = "running".to_owned();
        sess_tx.updated_at_utc_ms = now.utc_ms;
        store::upsert_managed_session_on_conn(&tx, &sess_tx)
            .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
        let ev = store::append_managed_event_on_conn(
            &tx,
            Some(&sid),
            Some(&tid),
            "turn_prepared",
            &json!({ "turn_id": tid, "session_id": sid, "state": "prepared" }),
            now.utc_ms,
        )
        .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
        tx.commit()
            .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
        Ok((t, verified, supports_resume, plan, profile_turn_timeout, ev))
    });

    let (turn, verified, supports_resume, plan, profile_turn_timeout, prep_ev) = match prep {
        Ok(v) => v,
        Err(err) => {
            if cancel.load(Ordering::SeqCst)
                || err.message.contains("already cancelled")
                || err.message.contains("session stopped before prepare")
            {
                return finish_turn(
                    inner,
                    session_id,
                    turn_id,
                    TurnState::Cancelled,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    true,
                    false,
                );
            }
            return finish_turn(
                inner,
                session_id,
                turn_id,
                TurnState::Failed,
                None,
                None,
                None,
                None,
                Some(serde_json::to_string(&err).unwrap_or_default()),
                None,
                true,
                false,
            );
        }
    };
    inner.broadcast(&prep_ev);

    if cancel.load(Ordering::SeqCst) {
        return finish_turn(
            inner,
            session_id,
            turn_id,
            TurnState::Cancelled,
            None,
            None,
            None,
            None,
            None,
            None,
            true,
            false,
        );
    }

    let mut plan = plan;
    let team_server = match open_team_access(
        inner,
        session_id,
        turn_id,
        isolation_identity.as_ref(),
        &verified.manifest,
        &mut plan,
    ) {
        Ok(server) => server,
        Err(err) => {
            return finish_turn(
                inner,
                session_id,
                turn_id,
                TurnState::Failed,
                None,
                None,
                None,
                None,
                Some(serde_json::to_string(&err).unwrap_or_default()),
                None,
                true,
                false,
            );
        }
    };

    // Commit `may_have_been_sent` STRICTLY BEFORE spawn. If this commit fails, spawn MUST NOT run.
    let sid_s2 = session_id.to_owned();
    let tid_s2 = turn_id.to_owned();
    let cancel_tx_check = Arc::clone(&cancel);
    invoke_test_hook(inner, "execute_before_may_have_been_sent_tx");
    let sent_commit = inner.service.run_db_tx(move |sqlite, now, abort| {
        if abort {
            return Err(CoordError::storage_unavailable(
                "injected commit abort before spawn",
            ));
        }
        let tx = sqlite
            .conn_mut()
            .transaction()
            .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
        let Some(mut t) = store::get_managed_turn_on_conn(&tx, &tid_s2)
            .map_err(|e| CoordError::storage_unavailable(e.to_string()))?
        else {
            return Err(CoordError::not_found("turn not found"));
        };
        if t.state == TurnState::Cancelled {
            return Ok(None);
        }
        if t.state != TurnState::Prepared {
            return Err(CoordError::new(
                CoordErrorCode::Conflict,
                false,
                format!("turn is in {:?}, expected Prepared", t.state),
            ));
        }
        let stopped_in_db = store::get_managed_session_on_conn(&tx, &sid_s2)
            .map_err(|e| CoordError::storage_unavailable(e.to_string()))?
            .is_some_and(|s| s.status == "stopped");
        if stopped_in_db || cancel_tx_check.load(Ordering::SeqCst) {
            cancel_before_spawn(&tx, &mut t, now.utc_ms)?;
            let ev = store::append_managed_event_on_conn(
                &tx,
                Some(&sid_s2),
                Some(&tid_s2),
                "turn_cancelled",
                &json!({
                    "turn_id": tid_s2,
                    "session_id": sid_s2,
                    "state": "cancelled",
                    "process_tree_confirmed": true,
                }),
                now.utc_ms,
            )
            .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
            tx.commit()
                .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
            return Ok(Some((ev, true)));
        }
        t.state = TurnState::MayHaveBeenSent;
        t.updated_at_utc_ms = now.utc_ms;
        store::update_managed_turn_on_conn(&tx, &t)
            .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
        let ev = store::append_managed_event_on_conn(
            &tx,
            Some(&sid_s2),
            Some(&tid_s2),
            "turn_may_have_been_sent",
            &json!({
                "turn_id": tid_s2,
                "session_id": sid_s2,
                "instance_id": t.instance_id,
                "state": "may_have_been_sent"
            }),
            now.utc_ms,
        )
        .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
        tx.commit()
            .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
        Ok(Some((ev, false)))
    });

    let sent_ev = match sent_commit {
        Ok(None) => return true,
        Ok(Some((ev, true))) => {
            inner.broadcast(&ev);
            return true;
        }
        Ok(Some((ev, false))) => ev,
        Err(err) => {
            if cancel.load(Ordering::SeqCst) {
                return finish_turn(
                    inner,
                    session_id,
                    turn_id,
                    TurnState::Cancelled,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    true,
                    false,
                );
            }
            return finish_turn(
                inner,
                session_id,
                turn_id,
                TurnState::Failed,
                None,
                None,
                None,
                None,
                Some(serde_json::to_string(&err).unwrap_or_default()),
                None,
                true,
                false,
            );
        }
    };
    inner.broadcast(&sent_ev);

    let (delta_tx, delta_rx) = mpsc::sync_channel::<TurnEvent>(64);
    let inner_obs = Arc::clone(inner);
    let sid_obs = session_id.to_owned();
    let tid_obs = turn_id.to_owned();
    let delta_forwarder: JoinHandle<()> = thread::spawn(move || {
        while let Ok(ev) = delta_rx.recv() {
            let (kind, text, context) = match ev {
                TurnEvent::Delta { text, context } => (EVENT_KIND_TURN_DELTA, text, context),
                TurnEvent::Activity { text, context } => (EVENT_KIND_TURN_ACTIVITY, text, context),
            };
            inner_obs.broadcast_ephemeral(
                &sid_obs,
                &tid_obs,
                kind,
                json!({
                    "text": text,
                    "instance_id": context.instance_id,
                }),
            );
        }
    });

    let shared_meta = Arc::new(Mutex::new(AntigravityTurnMeta::default()));
    let (notice_tx, notice_rx) = mpsc::sync_channel::<AntigravityNotice>(32);
    let inner_notice = Arc::clone(inner);
    let sid_notice = session_id.to_owned();
    let tid_notice = turn_id.to_owned();
    let notice_forwarder: JoinHandle<()> = thread::spawn(move || {
        while let Ok(notice) = notice_rx.recv() {
            match notice {
                AntigravityNotice::MetaUpdated(meta) => {
                    persist_partial_turn_meta(
                        &inner_notice,
                        &sid_notice,
                        &tid_notice,
                        &meta,
                        supports_resume,
                    );
                }
                AntigravityNotice::TemporaryError { message } => {
                    {
                        let mut reg = inner_notice.runners.lock().expect("runners");
                        if let Some(st) = reg.sessions.get_mut(&sid_notice) {
                            st.temporary_error = Some(message.clone());
                        }
                    }
                    inner_notice.broadcast_ephemeral(
                        &sid_notice,
                        &tid_notice,
                        EVENT_KIND_TEMP_ERROR,
                        json!({
                            "session_id": sid_notice,
                            "turn_id": tid_notice,
                            "message": message,
                        }),
                    );
                }
                AntigravityNotice::TemporaryErrorCleared => {
                    {
                        let mut reg = inner_notice.runners.lock().expect("runners");
                        if let Some(st) = reg.sessions.get_mut(&sid_notice) {
                            st.temporary_error = None;
                        }
                    }
                    inner_notice.broadcast_ephemeral(
                        &sid_notice,
                        &tid_notice,
                        EVENT_KIND_TEMP_ERROR_CLEARED,
                        json!({
                            "session_id": sid_notice,
                            "turn_id": tid_notice,
                        }),
                    );
                }
            }
        }
    });

    let effective_timeout = {
        let override_opt = *inner
            .turn_timeout_override
            .lock()
            .expect("turn_timeout_override");
        if let Some(ov) = override_opt {
            ov
        } else if matches!(
            verified.manifest.driver,
            DriverKind::Antigravity | DriverKind::Codex
        ) {
            Duration::from_secs(
                profile_turn_timeout.unwrap_or(ANTIGRAVITY_DEFAULT_TURN_TIMEOUT_SECS),
            )
        } else {
            inner.turn_timeout
        }
    };

    if let Some(ref identity) = isolation_identity
        && let Err(err) = crate::gitwork::validate_worktree_identity(identity, &inner.state_dir)
    {
        return finish_turn(
            inner,
            session_id,
            turn_id,
            TurnState::Failed,
            None,
            None,
            None,
            None,
            Some(serde_json::to_string(&err).unwrap_or_default()),
            None,
            true,
            false,
        );
    }

    let execution_working_dir = isolation_identity
        .as_ref()
        .map(|identity| PathBuf::from(&identity.worktree_dir))
        .unwrap_or_else(|| verified.working_dir.clone());
    let driver_kind = verified.manifest.driver;
    let driver_limits = if matches!(driver_kind, DriverKind::Antigravity | DriverKind::Codex) {
        antigravity_driver_limits()
    } else {
        DriverLimits::default()
    };
    let req = ProcessRunRequest {
        manifest: verified.manifest,
        plan,
        executable_path: verified.executable_path,
        working_dir: execution_working_dir,
        context: TurnContext {
            instance_id: turn.instance_id.clone(),
            session_id: turn.session_id.clone(),
            request_id: turn.client_msg_id.clone(),
            turn_id: turn.turn_id.clone(),
        },
        prompt_text: turn.prompt_text,
        limits: driver_limits,
        timeout: effective_timeout,
        cancel,
    };

    let live = LiveTurn {
        approvals: Arc::new(TurnApprovals {
            inner: Arc::clone(inner),
            session_id: session_id.to_owned(),
            turn_id: turn_id.to_owned(),
        }),
        team_server,
        approval_timeout: APPROVAL_TIMEOUT,
    };
    let run_res = match driver_kind {
        DriverKind::Antigravity => AntigravityDriver::execute_streaming_with_observer(
            req,
            Some(delta_tx),
            Some(Arc::clone(&shared_meta)),
            Some(notice_tx),
            Some(&inner.spawn_counter),
            Some(&live),
        ),
        DriverKind::Codex => CodexDriver::execute_streaming_with_observer(
            req,
            Some(delta_tx),
            Some(Arc::clone(&shared_meta)),
            Some(notice_tx),
            Some(&inner.spawn_counter),
            Some(&live),
        ),
        DriverKind::Process => {
            drop(notice_tx);
            ProcessDriver::execute_streaming(req, Some(delta_tx), Some(&inner.spawn_counter))
        }
        DriverKind::Terminal => {
            drop(notice_tx);
            Err(crate::adapters::AdapterError::unsupported_capability(
                Some("driver"),
                "terminal driver cannot execute managed turns",
            ))
        }
    };
    let _ = delta_forwarder.join();
    let _ = notice_forwarder.join();
    close_team_access(inner, turn_id);

    match run_res {
        Ok(out) => {
            let usage_json = out
                .usage
                .as_ref()
                .and_then(|u| serde_json::to_string(u).ok());
            finish_turn(
                inner,
                session_id,
                turn_id,
                TurnState::Completed,
                Some(out.final_text),
                out.native_session_id,
                out.confirmed_model,
                usage_json,
                None,
                Some(out.exit_code),
                out.process_tree_confirmed,
                supports_resume,
            )
        }
        Err(err) => {
            let partial = shared_meta.lock().expect("agy shared meta").clone();
            let usage_json = partial
                .usage
                .as_ref()
                .and_then(|u| serde_json::to_string(u).ok());
            let final_state = match err.code {
                crate::adapters::AdapterErrorCode::Cancelled => TurnState::Cancelled,
                _ if err.uncertain_outcome => TurnState::Indeterminate,
                _ => TurnState::Failed,
            };
            let tree_confirmed = err.process_tree_confirmed.unwrap_or(true);
            finish_turn(
                inner,
                session_id,
                turn_id,
                final_state,
                None,
                partial.conversation_id,
                partial.confirmed_model,
                usage_json,
                Some(serde_json::to_string(&err).unwrap_or_default()),
                None,
                tree_confirmed,
                supports_resume,
            )
        }
    }
}

pub fn truncate_utf8_preview(s: &str, max_bytes: usize) -> (String, bool) {
    if s.len() <= max_bytes {
        return (s.to_owned(), false);
    }
    let mut end = max_bytes;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    (s[..end].to_owned(), true)
}

pub fn summarize_turn_json(t: &ManagedTurnRecord, max_preview_bytes: usize) -> Value {
    let (prompt_preview, prompt_truncated) =
        truncate_utf8_preview(&t.prompt_text, max_preview_bytes);
    let (final_preview, final_truncated) = t
        .final_text
        .as_deref()
        .map(|s| {
            let (p, tr) = truncate_utf8_preview(s, max_preview_bytes);
            (Value::String(p), tr)
        })
        .unwrap_or((Value::Null, false));
    let usage_val = t
        .usage_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        .unwrap_or(Value::Null);
    json!({
        "turn_id": t.turn_id,
        "session_id": t.session_id,
        "turn_seq": t.turn_seq,
        "instance_id": t.instance_id,
        "client_msg_id": t.client_msg_id,
        "payload_digest": t.payload_digest,
        "prompt_text": prompt_preview,
        "prompt_bytes": t.prompt_text.len(),
        "prompt_truncated": prompt_truncated,
        "state": t.state.as_str(),
        "final_text": final_preview,
        "final_bytes": t.final_text.as_ref().map(|s| s.len()).unwrap_or(0),
        "final_truncated": final_truncated,
        "native_session_id": t.native_session_id,
        "usage": usage_val,
        "error_json": t.error_json,
        "exit_code": t.exit_code,
        "process_tree_confirmed": t.process_tree_confirmed,
        "created_at_utc_ms": t.created_at_utc_ms,
        "updated_at_utc_ms": t.updated_at_utc_ms,
    })
}

fn list_runs_with_participants(
    sqlite: &crate::storage::SqliteStore,
    offset: usize,
    limit: usize,
) -> anyhow::Result<Vec<Value>> {
    let mut stmt = sqlite
        .conn()
        .prepare("SELECT run_id, json FROM runs ORDER BY run_id ASC LIMIT ?1 OFFSET ?2")?;
    let run_rows = stmt.query_map(rusqlite::params![limit as i64, offset as i64], |r| {
        Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
    })?;
    let mut out = Vec::new();
    let mut bytes: usize = 0;
    const RUNS_BYTE_BUDGET: usize = 64 * 1024;
    for rr in run_rows {
        let (run_id, raw_json) = rr?;
        let parsed: Value = serde_json::from_str(&raw_json).unwrap_or(Value::Null);
        let project_id = parsed
            .get("project_id")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned();
        let goal = parsed
            .get("goal")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned();
        let mut pstmt = sqlite.conn().prepare(
            "SELECT project_id, session_id, role, json \
             FROM run_memberships WHERE run_id = ?1 ORDER BY role ASC, session_id ASC",
        )?;
        let participants_res = pstmt.query_map(rusqlite::params![&run_id], |r| {
            let m_project: String = r.get(0)?;
            let m_sid: String = r.get(1)?;
            let m_role: String = r.get(2)?;
            let m_json_raw: String = r.get(3)?;
            let m_json: Value = serde_json::from_str(&m_json_raw).unwrap_or(Value::Null);
            let label = m_json
                .get("label")
                .or_else(|| m_json.get("role_label"))
                .and_then(Value::as_str)
                .unwrap_or(&m_role)
                .to_owned();
            let model_label = m_json
                .get("model_label")
                .and_then(Value::as_str)
                .unwrap_or("unknown")
                .to_owned();
            Ok(json!({
                "project_id": m_project,
                "run_id": run_id,
                "session_id": m_sid,
                "role": m_role,
                "label": label,
                "model_label": model_label,
            }))
        });
        let mut participants = Vec::new();
        if let Ok(rows) = participants_res {
            for pr in rows.flatten() {
                participants.push(pr);
            }
        }
        let item = json!({
            "run_id": run_id,
            "project_id": project_id,
            "goal": truncate_utf8_preview(&goal, 256).0,
            "participants": participants,
        });
        let sz = serde_json::to_vec(&item).map(|b| b.len()).unwrap_or(128);
        if bytes + sz > RUNS_BYTE_BUDGET && !out.is_empty() {
            break;
        }
        bytes += sz;
        out.push(item);
    }
    Ok(out)
}
