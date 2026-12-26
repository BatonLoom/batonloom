use crate::adapters::simulator::AdapterMetrics;
use crate::coordination::store::{CoordinationState, CoordinationStore};
use crate::coordination::types::{
    AttemptBinding, CallerContext, CheckpointCheckRecord, CheckpointInput, CoordError,
    CoordErrorCode, CreatedRunInfo, DEFAULT_LEASE_TTL_MS, DEFAULT_OFFER_TTL_MS, DeliveryEventKind,
    DeliveryState, DirectedDelivery, HandoffRequest, IntentState, MAX_CHECKPOINT_BYTES,
    MAX_OUTSTANDING_INTENTS_PER_RECIPIENT, MAX_REVIEW_NOTES_BYTES, MAX_SUBMIT_RESULT_BYTES,
    MAX_TASK_PACKET_BYTES, MAX_UNACKED_DELIVERIES_PER_RECIPIENT, MAX_WAIT_TIMEOUT_MS,
    MAX_WRITER_QUEUE, MutationReceipt, OperatorRunSpec, ParticipantRole, PinnedIntent,
    RunInspection, RunMembership, SessionStatusView, StreamFrontier, TERMINAL_DELIVERY_RESERVE,
    TaskCheckpointRecord, TaskPacket, TaskSubmissionRecord, TaskSummaryView, WaitResult,
    remaining_ttl_ms,
};
use crate::storage::{DbExclusiveLock, SqliteStore};
use anyhow::{Context, Result};
use batonloom_core::{
    ApplyDecision, AttemptId, Clock, CommandEnvelope, CoreError, ErrorCode, LeasePolicy, OfferId,
    ProjectId, RequestId, ReviewVerdict, Run, RunId, RunStatus, ServerTime, SessionCapabilities,
    SessionId, SessionInfo, SessionStatus, SnapshotId, SnapshotRefKind, TaskCommand, TaskId,
    TaskState,
};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc::{self, RecvTimeoutError, SyncSender, TrySendError};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};
use std::time::Duration;

const OPERATOR_NS: &str = "operator";
const AGENT_NS: &str = "agent";

fn canonical_digest(op: &str, payload: &Value) -> String {
    let bytes = serde_json::to_vec(&json!({ "op": op, "payload": payload }))
        .expect("canonical payload serialization cannot fail");
    let mut h1: u64 = 0xcbf2_9ce4_8422_2325;
    let mut h2: u64 = 0x8422_2325_cbf2_9ce4;
    for &b in &bytes {
        h1 ^= u64::from(b);
        h1 = h1.wrapping_mul(0x0100_0000_01b3);
        h2 ^= u64::from(b.rotate_left(3));
        h2 = h2.wrapping_mul(0x0100_0000_01b3);
    }
    format!("{h1:016x}{h2:016x}")
}

pub type CoordTestHook = Arc<dyn Fn(&str) + Send + Sync>;

#[derive(Clone)]
pub struct ServiceConfig {
    pub offer_ttl_ms: u64,
    pub lease_ttl_ms: u64,
    pub heartbeat_interval_ms: Option<u64>,
    pub busy_timeout_ms: u64,
    pub max_recipient_intents: usize,
    pub max_unacked_deliveries: usize,
    pub terminal_delivery_reserve: usize,
    pub dispatch_metrics: AdapterMetrics,
}

impl Default for ServiceConfig {
    fn default() -> Self {
        Self {
            offer_ttl_ms: DEFAULT_OFFER_TTL_MS,
            lease_ttl_ms: DEFAULT_LEASE_TTL_MS,
            heartbeat_interval_ms: None,
            busy_timeout_ms: 5_000,
            max_recipient_intents: MAX_OUTSTANDING_INTENTS_PER_RECIPIENT,
            max_unacked_deliveries: MAX_UNACKED_DELIVERIES_PER_RECIPIENT,
            terminal_delivery_reserve: TERMINAL_DELIVERY_RESERVE,
            dispatch_metrics: AdapterMetrics::default(),
        }
    }
}

impl ServiceConfig {
    pub fn lease_policy(&self) -> LeasePolicy {
        let heartbeat_interval_ms = self
            .heartbeat_interval_ms
            .unwrap_or_else(|| (self.lease_ttl_ms / 4).max(20).min(self.lease_ttl_ms / 2));
        LeasePolicy {
            offer_ttl_ms: self.offer_ttl_ms,
            heartbeat_interval_ms,
            lease_ttl_ms: self.lease_ttl_ms,
        }
    }
}

#[derive(Debug, Clone)]
pub struct WaitKey {
    pub project_id: ProjectId,
    pub run_id: RunId,
    pub session_id: SessionId,
    pub instance_id: String,
    pub generation: u64,
    pub wire_id: String,
}

struct RegisteredWaiter {
    key: WaitKey,
    _after_seq: u64,
    deadline_mono_ms: u64,
    reply: SyncSender<Result<WaitResult, CoordError>>,
}

/// `(project_id, run_id, session_id, instance_id, generation, wire_id)`
type WaitTokenKey = (ProjectId, RunId, SessionId, String, u64, String);

struct WaitCancelSlot {
    cancelled: Arc<AtomicBool>,
}

struct TokenCleanupGuard {
    tokens: Arc<Mutex<BTreeMap<WaitTokenKey, WaitCancelSlot>>>,
    key: WaitTokenKey,
    armed: bool,
}

impl TokenCleanupGuard {
    fn new(tokens: Arc<Mutex<BTreeMap<WaitTokenKey, WaitCancelSlot>>>, key: WaitTokenKey) -> Self {
        Self {
            tokens,
            key,
            armed: true,
        }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for TokenCleanupGuard {
    fn drop(&mut self) {
        if self.armed {
            self.tokens
                .lock()
                .expect("wait tokens lock")
                .remove(&self.key);
        }
    }
}

struct FaultInjection {
    abort_next_commit: AtomicBool,
    abort_commit_countdown: AtomicUsize,
    fail_all_writes: AtomicBool,
    writer_delay_ms: AtomicU64,
    test_hook: Mutex<Option<CoordTestHook>>,
}

impl FaultInjection {
    fn new() -> Self {
        Self {
            abort_next_commit: AtomicBool::new(false),
            abort_commit_countdown: AtomicUsize::new(0),
            fail_all_writes: AtomicBool::new(false),
            writer_delay_ms: AtomicU64::new(0),
            test_hook: Mutex::new(None),
        }
    }

    fn fire_hook(&self, name: &str) {
        let hook = self.test_hook.lock().expect("test hook lock").clone();
        if let Some(h) = hook {
            h(name);
        }
    }
}

type DbTaskFn = Box<dyn FnOnce(&mut SqliteStore, ServerTime, bool) + Send>;

enum WriterMsg {
    CreateRun {
        request_id: String,
        spec: OperatorRunSpec,
        reply: SyncSender<Result<CreatedRunInfo, CoordError>>,
    },
    InspectRun {
        project_id: String,
        run_id: String,
        reply: SyncSender<Result<RunInspection, CoordError>>,
    },
    ValidateMemberForInvite {
        project_id: String,
        run_id: String,
        session_id: String,
        reply: SyncSender<Result<RunMembership, CoordError>>,
    },
    StreamFrontier {
        ctx: CallerContext,
        reply: SyncSender<Result<StreamFrontier, CoordError>>,
    },
    JoinSession {
        project_id: ProjectId,
        run_id: RunId,
        session_id: SessionId,
        allow_replace: bool,
        reply: SyncSender<Result<CallerContext, CoordError>>,
    },
    RevokeConnection {
        project_id: String,
        run_id: String,
        session_id: String,
        reply: SyncSender<Result<Value, CoordError>>,
    },
    DisconnectInstance {
        ctx: CallerContext,
        reply: SyncSender<Result<(), CoordError>>,
    },
    SessionList {
        ctx: CallerContext,
        reply: SyncSender<Result<Value, CoordError>>,
    },
    TaskCreate {
        ctx: CallerContext,
        request_id: String,
        leader_epoch: u64,
        goal: String,
        acceptance: Vec<String>,
        scope: Vec<String>,
        dependencies: Vec<String>,
        reply: SyncSender<Result<Value, CoordError>>,
    },
    TaskAssign {
        ctx: CallerContext,
        request_id: String,
        leader_epoch: u64,
        task_id: String,
        expected_revision: u64,
        target: String,
        reason: Option<String>,
        reply: SyncSender<Result<Value, CoordError>>,
    },
    TaskGet {
        ctx: CallerContext,
        task_id: String,
        reply: SyncSender<Result<Value, CoordError>>,
    },
    InboxWait {
        ctx: CallerContext,
        wire_id: String,
        after_seq: u64,
        timeout_ms: u64,
        cancel_flag: Arc<AtomicBool>,
        reply: SyncSender<Result<WaitResult, CoordError>>,
    },
    EventAck {
        ctx: CallerContext,
        request_id: String,
        event_id: String,
        delivery_seq: u64,
        reply: SyncSender<Result<Value, CoordError>>,
    },
    OfferDecline {
        ctx: CallerContext,
        request_id: String,
        event_id: String,
        delivery_seq: u64,
        task_id: String,
        offer_id: String,
        expected_revision: u64,
        reason: Option<String>,
        reply: SyncSender<Result<Value, CoordError>>,
    },
    TaskClaim {
        ctx: CallerContext,
        request_id: String,
        event_id: String,
        delivery_seq: u64,
        task_id: String,
        offer_id: String,
        expected_revision: u64,
        reply: SyncSender<Result<Value, CoordError>>,
    },
    TaskRenew {
        ctx: CallerContext,
        task_id: String,
        attempt_id: String,
        epoch: u64,
        reply: SyncSender<Result<Value, CoordError>>,
    },
    TaskCheckpoint {
        ctx: CallerContext,
        request_id: String,
        task_id: String,
        attempt_id: String,
        epoch: u64,
        expected_revision: u64,
        input: CheckpointInput,
        reply: SyncSender<Result<Value, CoordError>>,
    },
    TaskSubmit {
        ctx: CallerContext,
        request_id: String,
        task_id: String,
        attempt_id: String,
        epoch: u64,
        expected_revision: u64,
        checkpoint_id: String,
        result: String,
        reply: SyncSender<Result<Value, CoordError>>,
    },
    TaskReview {
        ctx: CallerContext,
        request_id: String,
        leader_epoch: u64,
        task_id: String,
        expected_revision: u64,
        submission_id: Option<String>,
        snapshot_id: Option<String>,
        verdict: ReviewVerdict,
        notes: Option<String>,
        reply: SyncSender<Result<Value, CoordError>>,
    },
    TaskCancel {
        ctx: CallerContext,
        request_id: String,
        leader_epoch: u64,
        task_id: String,
        expected_revision: u64,
        reason: String,
        reply: SyncSender<Result<Value, CoordError>>,
    },
    HandoffRevoke {
        request: HandoffRequest,
        reply: SyncSender<Result<Value, CoordError>>,
    },
    HandoffOffer {
        request: HandoffRequest,
        reason: String,
        handoff: Value,
        reply: SyncSender<Result<Value, CoordError>>,
    },
    SweepNow {
        reply: SyncSender<Result<usize, CoordError>>,
    },
    RawCommand {
        ctx: CallerContext,
        command: TaskCommand,
        request_id: String,
        reply: SyncSender<Result<Value, CoordError>>,
    },
    DbTask {
        consume_fault: bool,
        task: DbTaskFn,
    },
}

enum ControlMsg {
    CancelWait {
        ctx: CallerContext,
        wire_id: String,
        reply: SyncSender<Result<bool, CoordError>>,
    },
    Shutdown {
        reply: SyncSender<Result<ShutdownSummary, CoordError>>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ShutdownSummary {
    pub writer_exited: bool,
    pub timed_out: bool,
    pub cancelled_waits: usize,
    pub unconfirmed_commands: usize,
    pub degraded: bool,
    pub last_error: Option<String>,
}

#[derive(Clone)]
pub struct QueueStats {
    pub pending_commands: usize,
    pub active_waits: usize,
    pub daemon_generation: u64,
    pub degraded: bool,
    pub daemon_model_dispatches: usize,
}

/// Serialized durable coordination service backed by SQLite v3.
/// Owns `DbExclusiveLock` inside the writer thread until the thread actually exits.
#[derive(Clone)]
pub struct CoordinationService {
    cmd_tx: SyncSender<WriterMsg>,
    ctl_tx: SyncSender<ControlMsg>,
    pending_cmds: Arc<AtomicUsize>,
    active_waits: Arc<AtomicUsize>,
    daemon_gen: Arc<AtomicU64>,
    degraded: Arc<AtomicBool>,
    shutting_down: Arc<AtomicBool>,
    dispatch_metrics: AdapterMetrics,
    sweep_clones: Arc<AtomicUsize>,
    wait_tokens: Arc<Mutex<BTreeMap<WaitTokenKey, WaitCancelSlot>>>,
    writer_pause: Arc<(Mutex<(bool, bool)>, Condvar)>,
    shutdown_done: Arc<(Mutex<Option<ShutdownSummary>>, Condvar)>,
    faults: Arc<FaultInjection>,
    lease_policy: LeasePolicy,
    worker_handle: Arc<Mutex<Option<JoinHandle<()>>>>,
}

impl CoordinationService {
    pub fn open_live(db_path: &Path, clock: Arc<dyn Clock>, config: ServiceConfig) -> Result<Self> {
        let lock = DbExclusiveLock::acquire(db_path)?;
        let sqlite = SqliteStore::open_live_with_busy_timeout(db_path, config.busy_timeout_ms)
            .context("failed to open live coordination database")?;
        Self::start_with_store(sqlite, Some(lock), clock, config)
    }

    pub fn open_live_in_memory(clock: Arc<dyn Clock>, config: ServiceConfig) -> Result<Self> {
        let sqlite = SqliteStore::open_live_in_memory()?;
        Self::start_with_store(sqlite, None, clock, config)
    }

    fn start_with_store(
        sqlite: SqliteStore,
        lock: Option<DbExclusiveLock>,
        clock: Arc<dyn Clock>,
        config: ServiceConfig,
    ) -> Result<Self> {
        let lease_policy = config.lease_policy();
        let mut store = CoordinationStore::new(sqlite);
        let initial_state = store.load_and_recover_on_restart(lease_policy, clock.now())?;
        let daemon_gen = Arc::new(AtomicU64::new(initial_state.meta.daemon_generation));
        let (cmd_tx, cmd_rx) = mpsc::sync_channel::<WriterMsg>(MAX_WRITER_QUEUE);
        let (ctl_tx, ctl_rx) = mpsc::sync_channel::<ControlMsg>(128);
        let pending_cmds = Arc::new(AtomicUsize::new(0));
        let active_waits = Arc::new(AtomicUsize::new(0));
        let degraded = Arc::new(AtomicBool::new(false));
        let shutting_down = Arc::new(AtomicBool::new(false));
        let dispatch_metrics = config.dispatch_metrics.clone();
        let sweep_clones = Arc::new(AtomicUsize::new(0));
        let wait_tokens = Arc::new(Mutex::new(BTreeMap::new()));
        let writer_pause = Arc::new((Mutex::new((false, false)), Condvar::new()));
        let shutdown_done = Arc::new((Mutex::new(None), Condvar::new()));
        let faults = Arc::new(FaultInjection::new());

        let pc = Arc::clone(&pending_cmds);
        let aw = Arc::clone(&active_waits);
        let dg = Arc::clone(&daemon_gen);
        let deg = Arc::clone(&degraded);
        let sd = Arc::clone(&shutting_down);
        let dm = dispatch_metrics.clone();
        let sc = Arc::clone(&sweep_clones);
        let wt = Arc::clone(&wait_tokens);
        let wp = Arc::clone(&writer_pause);
        let sdone = Arc::clone(&shutdown_done);
        let flt = Arc::clone(&faults);

        let handle = thread::Builder::new()
            .name("batonloom-coord-writer".to_owned())
            .spawn(move || {
                // Keep lock alive for the entire writer lifetime (R8 + B13).
                let _db_lock = lock;
                let mut runner = WriterRunner {
                    store,
                    state: initial_state,
                    clock,
                    config,
                    waiters: BTreeMap::new(),
                    pending_cmds: pc,
                    active_waits: aw,
                    daemon_gen: dg,
                    degraded: deg,
                    shutting_down: sd,
                    dispatch_metrics: dm,
                    sweep_clones: sc,
                    wait_tokens: wt,
                    writer_pause: wp,
                    shutdown_done: sdone,
                    faults: flt,
                    last_error: None,
                };
                runner.run(cmd_rx, ctl_rx);
            })?;

        Ok(Self {
            cmd_tx,
            ctl_tx,
            pending_cmds,
            active_waits,
            daemon_gen,
            degraded,
            shutting_down,
            dispatch_metrics,
            sweep_clones,
            wait_tokens,
            writer_pause,
            shutdown_done,
            faults,
            lease_policy,
            worker_handle: Arc::new(Mutex::new(Some(handle))),
        })
    }

    pub fn lease_policy(&self) -> LeasePolicy {
        self.lease_policy
    }

    pub fn daemon_generation(&self) -> u64 {
        self.daemon_gen.load(Ordering::SeqCst)
    }

    pub fn queue_stats(&self) -> QueueStats {
        QueueStats {
            pending_commands: self.pending_cmds.load(Ordering::SeqCst),
            active_waits: self.active_waits.load(Ordering::SeqCst),
            daemon_generation: self.daemon_gen.load(Ordering::SeqCst),
            degraded: self.degraded.load(Ordering::SeqCst),
            daemon_model_dispatches: self.dispatch_metrics.total_dispatches(),
        }
    }

    pub fn daemon_model_dispatches(&self) -> usize {
        self.dispatch_metrics.total_dispatches()
    }

    pub fn sweep_snapshot_clones(&self) -> usize {
        self.sweep_clones.load(Ordering::SeqCst)
    }

    pub fn active_cancel_slots_len(&self) -> usize {
        self.wait_tokens.lock().expect("wait tokens lock").len()
    }

    // Test-only fault injection hooks (never exposed on any wire endpoint).
    pub fn set_abort_next_commit(&self, abort: bool) {
        self.faults.abort_next_commit.store(abort, Ordering::SeqCst);
    }

    pub fn set_abort_nth_commit(&self, nth: usize) {
        self.faults
            .abort_commit_countdown
            .store(nth, Ordering::SeqCst);
    }

    pub fn set_fail_all_writes(&self, fail: bool) {
        self.faults.fail_all_writes.store(fail, Ordering::SeqCst);
    }

    pub fn set_writer_delay_ms(&self, delay_ms: u64) {
        self.faults
            .writer_delay_ms
            .store(delay_ms, Ordering::SeqCst);
    }

    #[doc(hidden)]
    pub fn set_test_hook(&self, hook: Option<CoordTestHook>) {
        *self.faults.test_hook.lock().expect("test hook lock") = hook;
    }

    /// Deterministically pause/unpause the writer loop for ordering & shutdown tests.
    pub fn set_writer_paused(&self, paused: bool) {
        let (lock, cv) = &*self.writer_pause;
        let mut state = lock.lock().expect("writer pause lock");
        state.0 = paused;
        cv.notify_all();
        if paused {
            let (_g, _) = cv
                .wait_timeout_while(state, Duration::from_secs(2), |s| !s.1)
                .expect("writer pause condvar");
        }
    }

    /// Test-only helper to fill the bounded control queue (128 slots) non-blockingly
    /// so tests can verify `shutdown_bounded` works independently of control queue capacity.
    pub fn saturate_control_queue_for_test(&self) -> usize {
        let mut pushed = 0usize;
        loop {
            let (tx, _rx) = mpsc::sync_channel(1);
            let msg = ControlMsg::CancelWait {
                ctx: CallerContext {
                    project_id: ProjectId::new("sat"),
                    run_id: RunId::new("sat"),
                    session_id: SessionId::new("sat"),
                    instance_id: "sat".to_owned(),
                    generation: 0,
                    role: ParticipantRole::Worker,
                },
                wire_id: format!("sat-{pushed}"),
                reply: tx,
            };
            match self.ctl_tx.try_send(msg) {
                Ok(()) => pushed += 1,
                Err(_) => break,
            }
        }
        pushed
    }

    /// Wait up to `timeout` for an already-signaled writer thread to exit and join it.
    pub fn wait_for_writer_exit(&self, timeout: Duration) -> bool {
        let (lock, cv) = &*self.shutdown_done;
        let guard = lock.lock().expect("shutdown done lock");
        let (guard, _) = cv
            .wait_timeout_while(guard, timeout, |opt| opt.is_none())
            .expect("shutdown condvar poisoned");
        let exited = guard.is_some();
        drop(guard);
        if exited && let Some(handle) = self.worker_handle.lock().expect("handle lock").take() {
            let _ = handle.join();
        }
        exited
    }

    fn send_cmd<T>(
        &self,
        build: impl FnOnce(SyncSender<Result<T, CoordError>>) -> WriterMsg,
    ) -> Result<T, CoordError> {
        if self.shutting_down.load(Ordering::SeqCst) {
            return Err(CoordError::new(
                CoordErrorCode::ShuttingDown,
                false,
                "daemon is shutting down",
            ));
        }
        let (tx, rx) = mpsc::sync_channel(1);
        let msg = build(tx);
        self.pending_cmds.fetch_add(1, Ordering::SeqCst);
        match self.cmd_tx.try_send(msg) {
            Ok(()) => {}
            Err(TrySendError::Full(_)) => {
                self.pending_cmds.fetch_sub(1, Ordering::SeqCst);
                return Err(CoordError::new(
                    CoordErrorCode::Backpressure,
                    true,
                    "coordination writer queue is full",
                ));
            }
            Err(TrySendError::Disconnected(_)) => {
                self.pending_cmds.fetch_sub(1, Ordering::SeqCst);
                return Err(CoordError::new(
                    CoordErrorCode::ShuttingDown,
                    false,
                    "coordination writer has stopped",
                ));
            }
        }
        rx.recv().unwrap_or_else(|_| {
            Err(CoordError::new(
                CoordErrorCode::ShuttingDown,
                false,
                "coordination writer closed before replying",
            ))
        })
    }

    // --- Operator-only API (isolated from agent IPC) ---
    pub fn create_run(
        &self,
        request_id: String,
        spec: OperatorRunSpec,
    ) -> Result<CreatedRunInfo, CoordError> {
        self.send_cmd(|reply| WriterMsg::CreateRun {
            request_id,
            spec,
            reply,
        })
    }

    pub fn inspect_run(
        &self,
        project_id: String,
        run_id: String,
    ) -> Result<RunInspection, CoordError> {
        self.send_cmd(|reply| WriterMsg::InspectRun {
            project_id,
            run_id,
            reply,
        })
    }

    pub fn validate_member_for_invite(
        &self,
        project_id: String,
        run_id: String,
        session_id: String,
    ) -> Result<RunMembership, CoordError> {
        self.send_cmd(|reply| WriterMsg::ValidateMemberForInvite {
            project_id,
            run_id,
            session_id,
            reply,
        })
    }

    pub fn stream_frontier(&self, ctx: CallerContext) -> Result<StreamFrontier, CoordError> {
        self.send_cmd(|reply| WriterMsg::StreamFrontier { ctx, reply })
    }

    pub fn revoke_connection(
        &self,
        project_id: String,
        run_id: String,
        session_id: String,
    ) -> Result<Value, CoordError> {
        self.send_cmd(|reply| WriterMsg::RevokeConnection {
            project_id,
            run_id,
            session_id,
            reply,
        })
    }

    pub fn join_session(
        &self,
        project_id: ProjectId,
        run_id: RunId,
        session_id: SessionId,
        allow_replace: bool,
    ) -> Result<CallerContext, CoordError> {
        self.send_cmd(|reply| WriterMsg::JoinSession {
            project_id,
            run_id,
            session_id,
            allow_replace,
            reply,
        })
    }

    pub fn disconnect_instance(&self, ctx: CallerContext) -> Result<(), CoordError> {
        self.send_cmd(|reply| WriterMsg::DisconnectInstance { ctx, reply })
    }

    // --- Agent API (always requires authenticated CallerContext) ---
    pub fn session_list(&self, ctx: CallerContext) -> Result<Value, CoordError> {
        self.send_cmd(|reply| WriterMsg::SessionList { ctx, reply })
    }

    #[allow(clippy::too_many_arguments)]
    pub fn task_create(
        &self,
        ctx: CallerContext,
        request_id: String,
        leader_epoch: u64,
        goal: String,
        acceptance: Vec<String>,
        scope: Vec<String>,
        dependencies: Vec<String>,
    ) -> Result<Value, CoordError> {
        self.send_cmd(|reply| WriterMsg::TaskCreate {
            ctx,
            request_id,
            leader_epoch,
            goal,
            acceptance,
            scope,
            dependencies,
            reply,
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub fn task_assign(
        &self,
        ctx: CallerContext,
        request_id: String,
        leader_epoch: u64,
        task_id: String,
        expected_revision: u64,
        target: String,
        reason: Option<String>,
    ) -> Result<Value, CoordError> {
        self.send_cmd(|reply| WriterMsg::TaskAssign {
            ctx,
            request_id,
            leader_epoch,
            task_id,
            expected_revision,
            target,
            reason,
            reply,
        })
    }

    pub fn task_get(&self, ctx: CallerContext, task_id: String) -> Result<Value, CoordError> {
        self.send_cmd(|reply| WriterMsg::TaskGet {
            ctx,
            task_id,
            reply,
        })
    }

    pub fn start_inbox_wait(
        &self,
        ctx: CallerContext,
        wire_id: String,
        after_seq: u64,
        timeout_ms: u64,
    ) -> Result<mpsc::Receiver<Result<WaitResult, CoordError>>, CoordError> {
        if self.shutting_down.load(Ordering::SeqCst) {
            return Err(CoordError::new(
                CoordErrorCode::ShuttingDown,
                false,
                "daemon is shutting down",
            ));
        }
        if timeout_ms > MAX_WAIT_TIMEOUT_MS {
            return Err(CoordError::invalid_input(format!(
                "timeout_ms must be between 0 and {MAX_WAIT_TIMEOUT_MS}"
            )));
        }
        let token_key = (
            ctx.project_id.clone(),
            ctx.run_id.clone(),
            ctx.session_id.clone(),
            ctx.instance_id.clone(),
            ctx.generation,
            wire_id.clone(),
        );
        let cancel_flag = Arc::new(AtomicBool::new(false));
        {
            let mut tokens = self.wait_tokens.lock().expect("wait tokens lock");
            if tokens.contains_key(&token_key) {
                return Err(CoordError::new(
                    CoordErrorCode::Conflict,
                    false,
                    "duplicate active wait wire_id",
                ));
            }
            tokens.insert(
                token_key.clone(),
                WaitCancelSlot {
                    cancelled: Arc::clone(&cancel_flag),
                },
            );
        }
        let (tx, rx) = mpsc::sync_channel(1);
        self.pending_cmds.fetch_add(1, Ordering::SeqCst);
        match self.cmd_tx.try_send(WriterMsg::InboxWait {
            ctx,
            wire_id,
            after_seq,
            timeout_ms,
            cancel_flag,
            reply: tx,
        }) {
            Ok(()) => Ok(rx),
            Err(TrySendError::Full(_)) => {
                self.pending_cmds.fetch_sub(1, Ordering::SeqCst);
                self.wait_tokens
                    .lock()
                    .expect("wait tokens lock")
                    .remove(&token_key);
                Err(CoordError::new(
                    CoordErrorCode::Backpressure,
                    true,
                    "coordination writer queue is full",
                ))
            }
            Err(TrySendError::Disconnected(_)) => {
                self.pending_cmds.fetch_sub(1, Ordering::SeqCst);
                self.wait_tokens
                    .lock()
                    .expect("wait tokens lock")
                    .remove(&token_key);
                Err(CoordError::new(
                    CoordErrorCode::ShuttingDown,
                    false,
                    "coordination writer has stopped",
                ))
            }
        }
    }

    pub fn inbox_wait(
        &self,
        ctx: CallerContext,
        wire_id: String,
        after_seq: u64,
        timeout_ms: u64,
    ) -> Result<WaitResult, CoordError> {
        let rx = self.start_inbox_wait(ctx, wire_id, after_seq, timeout_ms)?;
        rx.recv().unwrap_or_else(|_| {
            Err(CoordError::new(
                CoordErrorCode::ShuttingDown,
                false,
                "wait channel closed",
            ))
        })
    }

    pub fn cancel_wait(&self, ctx: CallerContext, wire_id: String) -> Result<bool, CoordError> {
        let token_key = (
            ctx.project_id.clone(),
            ctx.run_id.clone(),
            ctx.session_id.clone(),
            ctx.instance_id.clone(),
            ctx.generation,
            wire_id.clone(),
        );
        // Set cancellation flag on the exact live wait slot BEFORE notifying the writer loop.
        // Never retain unmatched wire IDs (B-R4 / B-R6).
        let matched = {
            let tokens = self.wait_tokens.lock().expect("wait tokens lock");
            if let Some(slot) = tokens.get(&token_key) {
                slot.cancelled.store(true, Ordering::SeqCst);
                true
            } else {
                false
            }
        };
        if !matched {
            return Ok(false);
        }
        let (tx, rx) = mpsc::sync_channel(1);
        if self
            .ctl_tx
            .try_send(ControlMsg::CancelWait {
                ctx,
                wire_id,
                reply: tx,
            })
            .is_ok()
        {
            let _ = rx.recv_timeout(Duration::from_millis(250));
        }
        Ok(true)
    }

    pub fn event_ack(
        &self,
        ctx: CallerContext,
        request_id: String,
        event_id: String,
        delivery_seq: u64,
    ) -> Result<Value, CoordError> {
        self.send_cmd(|reply| WriterMsg::EventAck {
            ctx,
            request_id,
            event_id,
            delivery_seq,
            reply,
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub fn offer_decline(
        &self,
        ctx: CallerContext,
        request_id: String,
        event_id: String,
        delivery_seq: u64,
        task_id: String,
        offer_id: String,
        expected_revision: u64,
        reason: Option<String>,
    ) -> Result<Value, CoordError> {
        self.send_cmd(|reply| WriterMsg::OfferDecline {
            ctx,
            request_id,
            event_id,
            delivery_seq,
            task_id,
            offer_id,
            expected_revision,
            reason,
            reply,
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub fn task_claim(
        &self,
        ctx: CallerContext,
        request_id: String,
        event_id: String,
        delivery_seq: u64,
        task_id: String,
        offer_id: String,
        expected_revision: u64,
    ) -> Result<Value, CoordError> {
        self.send_cmd(|reply| WriterMsg::TaskClaim {
            ctx,
            request_id,
            event_id,
            delivery_seq,
            task_id,
            offer_id,
            expected_revision,
            reply,
        })
    }

    pub fn task_renew(
        &self,
        ctx: CallerContext,
        task_id: String,
        attempt_id: String,
        epoch: u64,
    ) -> Result<Value, CoordError> {
        self.send_cmd(|reply| WriterMsg::TaskRenew {
            ctx,
            task_id,
            attempt_id,
            epoch,
            reply,
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub fn task_checkpoint(
        &self,
        ctx: CallerContext,
        request_id: String,
        task_id: String,
        attempt_id: String,
        epoch: u64,
        expected_revision: u64,
        input: CheckpointInput,
    ) -> Result<Value, CoordError> {
        self.send_cmd(|reply| WriterMsg::TaskCheckpoint {
            ctx,
            request_id,
            task_id,
            attempt_id,
            epoch,
            expected_revision,
            input,
            reply,
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub fn task_submit(
        &self,
        ctx: CallerContext,
        request_id: String,
        task_id: String,
        attempt_id: String,
        epoch: u64,
        expected_revision: u64,
        checkpoint_id: String,
        result: String,
    ) -> Result<Value, CoordError> {
        self.send_cmd(|reply| WriterMsg::TaskSubmit {
            ctx,
            request_id,
            task_id,
            attempt_id,
            epoch,
            expected_revision,
            checkpoint_id,
            result,
            reply,
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub fn task_review(
        &self,
        ctx: CallerContext,
        request_id: String,
        leader_epoch: u64,
        task_id: String,
        expected_revision: u64,
        submission_id: Option<String>,
        snapshot_id: Option<String>,
        verdict: ReviewVerdict,
        notes: Option<String>,
    ) -> Result<Value, CoordError> {
        self.send_cmd(|reply| WriterMsg::TaskReview {
            ctx,
            request_id,
            leader_epoch,
            task_id,
            expected_revision,
            submission_id,
            snapshot_id,
            verdict,
            notes,
            reply,
        })
    }

    pub fn task_cancel(
        &self,
        ctx: CallerContext,
        request_id: String,
        leader_epoch: u64,
        task_id: String,
        expected_revision: u64,
        reason: String,
    ) -> Result<Value, CoordError> {
        self.send_cmd(|reply| WriterMsg::TaskCancel {
            ctx,
            request_id,
            leader_epoch,
            task_id,
            expected_revision,
            reason,
            reply,
        })
    }

    /// Operator only: take the task away from its current attempt. Safe to repeat until the
    /// task is offered again.
    pub fn handoff_revoke(&self, request: HandoffRequest) -> Result<Value, CoordError> {
        self.send_cmd(|reply| WriterMsg::HandoffRevoke { request, reply })
    }

    /// Operator only: address a revoked task to `request.target`. It stays queued until that
    /// participant waits for work.
    pub fn handoff_offer(
        &self,
        request: HandoffRequest,
        reason: String,
        handoff: Value,
    ) -> Result<Value, CoordError> {
        self.send_cmd(|reply| WriterMsg::HandoffOffer {
            request,
            reason,
            handoff,
            reply,
        })
    }

    pub fn sweep_now(&self) -> Result<usize, CoordError> {
        self.send_cmd(|reply| WriterMsg::SweepNow { reply })
    }

    pub fn apply_raw_command(
        &self,
        ctx: CallerContext,
        request_id: String,
        command: TaskCommand,
    ) -> Result<Value, CoordError> {
        self.send_cmd(|reply| WriterMsg::RawCommand {
            ctx,
            command,
            request_id,
            reply,
        })
    }

    /// Execute a closure directly against the writer-owned SQLite store.
    /// Shares the single live DB lock and honors test-only commit fault injection.
    /// Execute a read-only closure against the writer-owned SQLite store without
    /// consuming write-fault injection counters.
    pub fn run_db_read<T, F>(&self, f: F) -> Result<T, CoordError>
    where
        T: Send + 'static,
        F: FnOnce(&SqliteStore, ServerTime) -> Result<T, CoordError> + Send + 'static,
    {
        let (tx, rx) = mpsc::sync_channel(1);
        let msg = WriterMsg::DbTask {
            consume_fault: false,
            task: Box::new(move |sqlite, now, _| {
                let res = f(sqlite, now);
                let _ = tx.send(res);
            }),
        };
        if self.shutting_down.load(Ordering::SeqCst) {
            return Err(CoordError::new(
                CoordErrorCode::ShuttingDown,
                true,
                "daemon is shutting down",
            ));
        }
        self.pending_cmds.fetch_add(1, Ordering::SeqCst);
        match self.cmd_tx.try_send(msg) {
            Ok(()) => {}
            Err(TrySendError::Full(_)) => {
                self.pending_cmds.fetch_sub(1, Ordering::SeqCst);
                return Err(CoordError::new(
                    CoordErrorCode::Backpressure,
                    true,
                    "writer queue is full",
                ));
            }
            Err(TrySendError::Disconnected(_)) => {
                self.pending_cmds.fetch_sub(1, Ordering::SeqCst);
                return Err(CoordError::new(
                    CoordErrorCode::ShuttingDown,
                    true,
                    "writer exited",
                ));
            }
        }
        rx.recv()
            .map_err(|_| CoordError::new(CoordErrorCode::ShuttingDown, true, "writer exited"))?
    }

    pub fn run_db_tx<T, F>(&self, f: F) -> Result<T, CoordError>
    where
        T: Send + 'static,
        F: FnOnce(&mut SqliteStore, ServerTime, bool) -> Result<T, CoordError> + Send + 'static,
    {
        let (tx, rx) = mpsc::sync_channel(1);
        let msg = WriterMsg::DbTask {
            consume_fault: true,
            task: Box::new(move |sqlite, now, abort_tx| {
                let res = f(sqlite, now, abort_tx);
                let _ = tx.send(res);
            }),
        };
        if self.shutting_down.load(Ordering::SeqCst) {
            return Err(CoordError::new(
                CoordErrorCode::ShuttingDown,
                true,
                "daemon is shutting down",
            ));
        }
        self.pending_cmds.fetch_add(1, Ordering::SeqCst);
        match self.cmd_tx.try_send(msg) {
            Ok(()) => {}
            Err(TrySendError::Full(_)) => {
                self.pending_cmds.fetch_sub(1, Ordering::SeqCst);
                return Err(CoordError::new(
                    CoordErrorCode::Backpressure,
                    true,
                    "writer queue is full",
                ));
            }
            Err(TrySendError::Disconnected(_)) => {
                self.pending_cmds.fetch_sub(1, Ordering::SeqCst);
                return Err(CoordError::new(
                    CoordErrorCode::ShuttingDown,
                    true,
                    "writer exited",
                ));
            }
        }
        rx.recv()
            .map_err(|_| CoordError::new(CoordErrorCode::ShuttingDown, true, "writer exited"))?
    }

    pub fn shutdown_bounded(&self, timeout: Duration) -> ShutdownSummary {
        self.shutting_down.store(true, Ordering::SeqCst);
        // Unpause? No — if a caller intentionally paused/blocked the writer, keep it honest.
        // Best-effort nudge over control queue; writer also checks `shutting_down` unconditionally.
        let (tx, _rx) = mpsc::sync_channel(1);
        let _ = self.ctl_tx.try_send(ControlMsg::Shutdown { reply: tx });

        let (lock, cv) = &*self.shutdown_done;
        let guard = lock.lock().expect("shutdown done lock");
        let (guard, _) = cv
            .wait_timeout_while(guard, timeout, |opt| opt.is_none())
            .expect("shutdown condvar poisoned");
        let maybe_summary = guard.clone();
        drop(guard);

        if let Some(summary) = maybe_summary {
            if let Some(handle) = self.worker_handle.lock().expect("handle lock").take() {
                let _ = handle.join();
            }
            summary
        } else {
            // Writer has NOT exited: DO NOT call `handle.join()` unconditionally!
            // `_db_lock` stays held inside the writer thread until it actually exits.
            ShutdownSummary {
                writer_exited: false,
                timed_out: true,
                cancelled_waits: self.active_waits.load(Ordering::SeqCst),
                unconfirmed_commands: self.pending_cmds.load(Ordering::SeqCst),
                degraded: true,
                last_error: Some("shutdown timed out waiting for writer exit".to_owned()),
            }
        }
    }
}

struct WriterRunner {
    store: CoordinationStore,
    state: CoordinationState,
    clock: Arc<dyn Clock>,
    config: ServiceConfig,
    waiters: BTreeMap<(ProjectId, RunId, SessionId), RegisteredWaiter>,
    pending_cmds: Arc<AtomicUsize>,
    active_waits: Arc<AtomicUsize>,
    daemon_gen: Arc<AtomicU64>,
    degraded: Arc<AtomicBool>,
    shutting_down: Arc<AtomicBool>,
    dispatch_metrics: AdapterMetrics,
    sweep_clones: Arc<AtomicUsize>,
    wait_tokens: Arc<Mutex<BTreeMap<WaitTokenKey, WaitCancelSlot>>>,
    writer_pause: Arc<(Mutex<(bool, bool)>, Condvar)>,
    shutdown_done: Arc<(Mutex<Option<ShutdownSummary>>, Condvar)>,
    faults: Arc<FaultInjection>,
    last_error: Option<String>,
}

impl WriterRunner {
    fn publish_shutdown_exit(
        &mut self,
        ctl_reply: Option<SyncSender<Result<ShutdownSummary, CoordError>>>,
    ) {
        self.shutting_down.store(true, Ordering::SeqCst);
        let cancelled = self.cancel_all_waiters();
        self.wait_tokens.lock().expect("wait tokens lock").clear();
        let summary = ShutdownSummary {
            writer_exited: true,
            timed_out: false,
            cancelled_waits: cancelled,
            unconfirmed_commands: self.pending_cmds.load(Ordering::SeqCst),
            degraded: self.degraded.load(Ordering::SeqCst),
            last_error: self.last_error.clone(),
        };
        if let Some(reply) = ctl_reply {
            let _ = reply.send(Ok(summary.clone()));
        }
        let (lock, cv) = &*self.shutdown_done;
        *lock.lock().expect("shutdown done lock") = Some(summary);
        cv.notify_all();
    }

    fn run(&mut self, cmd_rx: mpsc::Receiver<WriterMsg>, ctl_rx: mpsc::Receiver<ControlMsg>) {
        loop {
            // Deterministic test pause gate (never exposed over IPC).
            {
                let (lock, cv) = &*self.writer_pause;
                let mut state = lock.lock().expect("writer pause lock");
                while state.0 {
                    state.1 = true;
                    cv.notify_all();
                    state = cv.wait(state).expect("writer pause condvar");
                }
                if state.1 {
                    state.1 = false;
                    cv.notify_all();
                }
            }

            // Reliable shutdown check independent of control queue capacity (B-R4).
            if self.shutting_down.load(Ordering::SeqCst) {
                self.publish_shutdown_exit(None);
                return;
            }

            // Drain high-priority control/cancel path first so cancellations stay responsive.
            while let Ok(ctl) = ctl_rx.try_recv() {
                match ctl {
                    ControlMsg::CancelWait {
                        ctx,
                        wire_id,
                        reply,
                    } => {
                        let cancelled = self.handle_cancel_wait(&ctx, &wire_id);
                        let _ = reply.send(Ok(cancelled));
                    }
                    ControlMsg::Shutdown { reply } => {
                        self.publish_shutdown_exit(Some(reply));
                        return;
                    }
                }
            }

            let delay_ms = self.faults.writer_delay_ms.load(Ordering::SeqCst);
            if delay_ms > 0 {
                thread::sleep(Duration::from_millis(delay_ms));
            }

            let now = self.clock.now();
            self.expire_waiters(now);
            let _ = self.sweep_deadlines(now);

            match cmd_rx.recv_timeout(Duration::from_millis(10)) {
                Ok(msg) => {
                    self.pending_cmds.fetch_sub(1, Ordering::SeqCst);
                    self.dispatch(msg);
                }
                Err(RecvTimeoutError::Timeout) => {}
                Err(RecvTimeoutError::Disconnected) => {
                    self.publish_shutdown_exit(None);
                    return;
                }
            }
        }
    }

    fn commit(&mut self, candidate: CoordinationState) -> Result<(), CoordError> {
        if self.faults.fail_all_writes.load(Ordering::SeqCst) {
            self.degraded.store(true, Ordering::SeqCst);
            self.last_error = Some("injected storage failure".to_owned());
            return Err(CoordError::storage_unavailable("injected storage failure"));
        }
        let countdown_abort = loop {
            let v = self.faults.abort_commit_countdown.load(Ordering::SeqCst);
            if v == 0 {
                break false;
            }
            if self
                .faults
                .abort_commit_countdown
                .compare_exchange(v, v - 1, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
            {
                break v == 1;
            }
        };
        let abort = self.faults.abort_next_commit.swap(false, Ordering::SeqCst) || countdown_abort;
        match self.store.commit_state_in_one_tx(&candidate, abort) {
            Ok(()) => {
                self.state = candidate;
                self.daemon_gen
                    .store(self.state.meta.daemon_generation, Ordering::SeqCst);
                self.degraded.store(false, Ordering::SeqCst);
                self.last_error = None;
                Ok(())
            }
            Err(err) => {
                self.degraded.store(true, Ordering::SeqCst);
                self.last_error = Some(err.to_string());
                Err(CoordError::storage_unavailable(
                    "failed to commit coordination transaction",
                ))
            }
        }
    }

    fn authorize_caller(
        &self,
        ctx: &CallerContext,
        required_role: Option<ParticipantRole>,
    ) -> Result<&RunMembership, CoordError> {
        let Some(run) = self.state.engine.run(&ctx.run_id) else {
            return Err(CoordError::policy_denied("access denied"));
        };
        if run.project_id != ctx.project_id {
            return Err(CoordError::policy_denied("access denied"));
        }
        let Some(m) = self.state.memberships.get(&(
            ctx.project_id.clone(),
            ctx.run_id.clone(),
            ctx.session_id.clone(),
        )) else {
            return Err(CoordError::policy_denied("access denied"));
        };
        if m.active_instance_id.as_deref() != Some(ctx.instance_id.as_str())
            || m.active_generation != ctx.generation
        {
            return Err(CoordError::policy_denied(
                "connection instance is stale or revoked",
            ));
        }
        if let Some(req) = required_role {
            if m.role != req {
                return Err(CoordError::policy_denied("role not permitted for action"));
            }
            if req == ParticipantRole::Leader
                && run.leader_session_id.as_ref() != Some(&ctx.session_id)
            {
                return Err(CoordError::policy_denied("caller is not run leader"));
            }
        }
        Ok(m)
    }

    fn check_receipt(
        &self,
        ns: &str,
        project_id: &ProjectId,
        run_id: &RunId,
        sender_id: &str,
        request_id: &str,
        digest: &str,
    ) -> Result<Option<Value>, CoordError> {
        let key = (
            ns.to_owned(),
            project_id.clone(),
            run_id.clone(),
            sender_id.to_owned(),
            RequestId::new(request_id),
        );
        if let Some(rec) = self.state.receipts.get(&key) {
            if rec.payload_digest == digest {
                let mut val = rec.response_json.clone();
                if let Some(obj) = val.as_object_mut() {
                    obj.insert("replayed".to_owned(), json!(true));
                }
                return Ok(Some(val));
            }
            return Err(CoordError::new(
                CoordErrorCode::IdReuse,
                false,
                "request_id reused with different payload",
            ));
        }
        Ok(None)
    }

    #[allow(clippy::too_many_arguments)]
    fn record_receipt(
        candidate: &mut CoordinationState,
        ns: &str,
        project_id: &ProjectId,
        run_id: &RunId,
        sender_id: &str,
        request_id: &str,
        digest: String,
        response: &Value,
        now: ServerTime,
    ) {
        let key = (
            ns.to_owned(),
            project_id.clone(),
            run_id.clone(),
            sender_id.to_owned(),
            RequestId::new(request_id),
        );
        candidate.receipts.insert(
            key,
            MutationReceipt {
                namespace: ns.to_owned(),
                project_id: project_id.clone(),
                run_id: run_id.clone(),
                sender_id: sender_id.to_owned(),
                request_id: RequestId::new(request_id),
                payload_digest: digest,
                response_json: response.clone(),
                recorded_at_utc_ms: now.utc_ms,
            },
        );
    }

    fn dispatch(&mut self, msg: WriterMsg) {
        let now = self.clock.now();
        match msg {
            WriterMsg::CreateRun {
                request_id,
                spec,
                reply,
            } => {
                let _ = reply.send(self.handle_create_run(request_id, spec, now));
            }
            WriterMsg::InspectRun {
                project_id,
                run_id,
                reply,
            } => {
                let _ = reply.send(self.handle_inspect_run(&project_id, &run_id, now));
            }
            WriterMsg::ValidateMemberForInvite {
                project_id,
                run_id,
                session_id,
                reply,
            } => {
                let mkey = (
                    ProjectId::new(&project_id),
                    RunId::new(&run_id),
                    SessionId::new(&session_id),
                );
                let res = self
                    .state
                    .memberships
                    .get(&mkey)
                    .cloned()
                    .ok_or_else(|| CoordError::not_found("session membership not found"));
                let _ = reply.send(res);
            }
            WriterMsg::StreamFrontier { ctx, reply } => {
                let res = self.authorize_caller(&ctx, None).map(|_| {
                    let fkey = (
                        ctx.project_id.clone(),
                        ctx.run_id.clone(),
                        ctx.session_id.clone(),
                    );
                    self.state
                        .frontiers
                        .get(&fkey)
                        .cloned()
                        .unwrap_or(StreamFrontier {
                            project_id: ctx.project_id,
                            run_id: ctx.run_id,
                            recipient_session_id: ctx.session_id,
                            next_seq: 1,
                            acked_through: 0,
                        })
                });
                let _ = reply.send(res);
            }
            WriterMsg::JoinSession {
                project_id,
                run_id,
                session_id,
                allow_replace,
                reply,
            } => {
                let _ = reply.send(self.handle_join_session(
                    project_id,
                    run_id,
                    session_id,
                    allow_replace,
                    now,
                ));
            }
            WriterMsg::RevokeConnection {
                project_id,
                run_id,
                session_id,
                reply,
            } => {
                let _ =
                    reply.send(self.handle_revoke_connection(&project_id, &run_id, &session_id));
            }
            WriterMsg::DisconnectInstance { ctx, reply } => {
                let _ = reply.send(self.handle_disconnect(&ctx));
            }
            WriterMsg::SessionList { ctx, reply } => {
                let _ = reply.send(self.handle_session_list(&ctx));
            }
            WriterMsg::TaskCreate {
                ctx,
                request_id,
                leader_epoch,
                goal,
                acceptance,
                scope,
                dependencies,
                reply,
            } => {
                let _ = reply.send(self.handle_task_create(
                    &ctx,
                    &request_id,
                    leader_epoch,
                    goal,
                    acceptance,
                    scope,
                    dependencies,
                    now,
                ));
            }
            WriterMsg::TaskAssign {
                ctx,
                request_id,
                leader_epoch,
                task_id,
                expected_revision,
                target,
                reason,
                reply,
            } => {
                let _ = reply.send(self.handle_task_assign(
                    &ctx,
                    &request_id,
                    leader_epoch,
                    task_id,
                    expected_revision,
                    target,
                    reason,
                    now,
                ));
            }
            WriterMsg::TaskGet {
                ctx,
                task_id,
                reply,
            } => {
                let _ = reply.send(self.handle_task_get(&ctx, &task_id, now));
            }
            WriterMsg::InboxWait {
                ctx,
                wire_id,
                after_seq,
                timeout_ms,
                cancel_flag,
                reply,
            } => {
                self.handle_inbox_wait(
                    ctx,
                    wire_id,
                    after_seq,
                    timeout_ms,
                    cancel_flag,
                    reply,
                    now,
                );
            }
            WriterMsg::EventAck {
                ctx,
                request_id,
                event_id,
                delivery_seq,
                reply,
            } => {
                let _ = reply.send(self.handle_event_ack(
                    &ctx,
                    &request_id,
                    event_id,
                    delivery_seq,
                    now,
                ));
            }
            WriterMsg::OfferDecline {
                ctx,
                request_id,
                event_id,
                delivery_seq,
                task_id,
                offer_id,
                expected_revision,
                reason,
                reply,
            } => {
                let _ = reply.send(self.handle_offer_decline(
                    &ctx,
                    &request_id,
                    event_id,
                    delivery_seq,
                    task_id,
                    offer_id,
                    expected_revision,
                    reason,
                    now,
                ));
            }
            WriterMsg::TaskClaim {
                ctx,
                request_id,
                event_id,
                delivery_seq,
                task_id,
                offer_id,
                expected_revision,
                reply,
            } => {
                let _ = reply.send(self.handle_task_claim(
                    &ctx,
                    &request_id,
                    event_id,
                    delivery_seq,
                    task_id,
                    offer_id,
                    expected_revision,
                    now,
                ));
            }
            WriterMsg::TaskRenew {
                ctx,
                task_id,
                attempt_id,
                epoch,
                reply,
            } => {
                self.faults.fire_hook("before_task_renew");
                let now = self.clock.now();
                let _ = reply.send(self.handle_task_renew(&ctx, task_id, attempt_id, epoch, now));
            }
            WriterMsg::TaskCheckpoint {
                ctx,
                request_id,
                task_id,
                attempt_id,
                epoch,
                expected_revision,
                input,
                reply,
            } => {
                self.faults.fire_hook("before_task_checkpoint");
                let now = self.clock.now();
                let res = self.handle_task_checkpoint(
                    &ctx,
                    &request_id,
                    task_id,
                    attempt_id,
                    epoch,
                    expected_revision,
                    input,
                    now,
                );
                if res.is_ok() {
                    self.faults.fire_hook("after_task_checkpoint_commit");
                }
                let _ = reply.send(res);
            }
            WriterMsg::TaskSubmit {
                ctx,
                request_id,
                task_id,
                attempt_id,
                epoch,
                expected_revision,
                checkpoint_id,
                result,
                reply,
            } => {
                self.faults.fire_hook("before_task_submit");
                let now = self.clock.now();
                let res = self.handle_task_submit(
                    &ctx,
                    &request_id,
                    task_id,
                    attempt_id,
                    epoch,
                    expected_revision,
                    checkpoint_id,
                    result,
                    now,
                );
                if res.is_ok() {
                    self.faults.fire_hook("after_task_submit_commit");
                }
                let _ = reply.send(res);
            }
            WriterMsg::TaskReview {
                ctx,
                request_id,
                leader_epoch,
                task_id,
                expected_revision,
                submission_id,
                snapshot_id,
                verdict,
                notes,
                reply,
            } => {
                self.faults.fire_hook("before_task_review");
                let now = self.clock.now();
                let res = self.handle_task_review(
                    &ctx,
                    &request_id,
                    leader_epoch,
                    task_id,
                    expected_revision,
                    submission_id,
                    snapshot_id,
                    verdict,
                    notes,
                    now,
                );
                if res.is_ok() {
                    self.faults.fire_hook("after_task_review_commit");
                }
                let _ = reply.send(res);
            }
            WriterMsg::TaskCancel {
                ctx,
                request_id,
                leader_epoch,
                task_id,
                expected_revision,
                reason,
                reply,
            } => {
                let _ = reply.send(self.handle_task_cancel(
                    &ctx,
                    &request_id,
                    leader_epoch,
                    task_id,
                    expected_revision,
                    reason,
                    now,
                ));
            }
            WriterMsg::HandoffRevoke { request, reply } => {
                let _ = reply.send(self.handle_handoff_revoke(&request, now));
            }
            WriterMsg::HandoffOffer {
                request,
                reason,
                handoff,
                reply,
            } => {
                let _ = reply.send(self.handle_handoff_offer(&request, reason, handoff, now));
            }
            WriterMsg::SweepNow { reply } => {
                let _ = reply.send(self.sweep_deadlines(now));
            }
            WriterMsg::RawCommand {
                ctx,
                command,
                request_id,
                reply,
            } => {
                let _ = reply.send(self.handle_raw_command(&ctx, &request_id, command, now));
            }
            WriterMsg::DbTask {
                consume_fault,
                task,
            } => {
                let abort = if consume_fault {
                    let fail_all = self.faults.fail_all_writes.load(Ordering::SeqCst);
                    let countdown_abort = loop {
                        let v = self.faults.abort_commit_countdown.load(Ordering::SeqCst);
                        if v == 0 {
                            break false;
                        }
                        if self
                            .faults
                            .abort_commit_countdown
                            .compare_exchange(v, v - 1, Ordering::SeqCst, Ordering::SeqCst)
                            .is_ok()
                        {
                            break v == 1;
                        }
                    };
                    fail_all
                        || self.faults.abort_next_commit.swap(false, Ordering::SeqCst)
                        || countdown_abort
                } else {
                    false
                };
                task(&mut self.store.sqlite, now, abort);
            }
        }
    }

    fn remove_wait_token(&self, key: &WaitKey) {
        self.wait_tokens.lock().expect("wait tokens lock").remove(&(
            key.project_id.clone(),
            key.run_id.clone(),
            key.session_id.clone(),
            key.instance_id.clone(),
            key.generation,
            key.wire_id.clone(),
        ));
    }

    fn remove_wait_tokens_for_instance(
        &self,
        project_id: &ProjectId,
        run_id: &RunId,
        session_id: &SessionId,
        instance_id: &str,
        generation: u64,
    ) {
        self.wait_tokens
            .lock()
            .expect("wait tokens lock")
            .retain(|k, _| {
                !(k.0 == *project_id
                    && k.1 == *run_id
                    && k.2 == *session_id
                    && k.3 == instance_id
                    && k.4 == generation)
            });
    }

    fn remove_wait_tokens_for_session_before_gen(
        &self,
        project_id: &ProjectId,
        run_id: &RunId,
        session_id: &SessionId,
        next_generation: u64,
    ) {
        self.wait_tokens
            .lock()
            .expect("wait tokens lock")
            .retain(|k, _| {
                !(k.0 == *project_id
                    && k.1 == *run_id
                    && k.2 == *session_id
                    && k.4 < next_generation)
            });
    }

    fn handle_cancel_wait(&mut self, ctx: &CallerContext, wire_id: &str) -> bool {
        let wkey = (
            ctx.project_id.clone(),
            ctx.run_id.clone(),
            ctx.session_id.clone(),
        );
        let should_remove = self.waiters.get(&wkey).is_some_and(|w| {
            w.key.instance_id == ctx.instance_id
                && w.key.generation == ctx.generation
                && w.key.wire_id == wire_id
        });
        if should_remove {
            if let Some(w) = self.waiters.remove(&wkey) {
                self.active_waits
                    .store(self.waiters.len(), Ordering::SeqCst);
                self.remove_wait_token(&w.key);
                let acked = self
                    .state
                    .frontiers
                    .get(&wkey)
                    .map(|f| f.acked_through)
                    .unwrap_or(0);
                let _ = w.reply.send(Ok(WaitResult::Timeout {
                    acked_through: acked,
                }));
            }
            true
        } else {
            false
        }
    }

    fn cancel_all_waiters(&mut self) -> usize {
        let count = self.waiters.len();
        let waiters = std::mem::take(&mut self.waiters);
        self.active_waits.store(0, Ordering::SeqCst);
        for (_, w) in waiters {
            let _ = w.reply.send(Err(CoordError::new(
                CoordErrorCode::ShuttingDown,
                false,
                "daemon is shutting down",
            )));
        }
        count
    }

    fn expire_waiters(&mut self, now: ServerTime) {
        let expired: Vec<_> = self
            .waiters
            .iter()
            .filter(|(_, w)| now.mono_ms >= w.deadline_mono_ms)
            .map(|(k, _)| k.clone())
            .collect();
        for key in expired {
            if let Some(w) = self.waiters.remove(&key) {
                self.remove_wait_token(&w.key);
                let acked = self
                    .state
                    .frontiers
                    .get(&key)
                    .map(|f| f.acked_through)
                    .unwrap_or(0);
                let _ = w.reply.send(Ok(WaitResult::Timeout {
                    acked_through: acked,
                }));
            }
        }
        self.active_waits
            .store(self.waiters.len(), Ordering::SeqCst);
    }

    fn handle_create_run(
        &mut self,
        request_id: String,
        spec: OperatorRunSpec,
        now: ServerTime,
    ) -> Result<CreatedRunInfo, CoordError> {
        if spec.project_id.trim().is_empty() || spec.goal.trim().is_empty() {
            return Err(CoordError::invalid_input(
                "project_id and goal must be non-empty",
            ));
        }
        if spec.participants.is_empty() {
            return Err(CoordError::invalid_input("participants must not be empty"));
        }
        let mut unique = BTreeSet::new();
        for p in &spec.participants {
            if p.trim().is_empty() || !unique.insert(p.as_str()) {
                return Err(CoordError::invalid_input(
                    "participants must be unique and non-empty",
                ));
            }
        }
        if !unique.contains(spec.leader.as_str()) {
            return Err(CoordError::invalid_input(
                "leader must be one of the participants",
            ));
        }
        for (from, to) in &spec.edges {
            if !unique.contains(from.as_str()) || !unique.contains(to.as_str()) {
                return Err(CoordError::invalid_input(
                    "assignment edge references unknown participant",
                ));
            }
        }

        let proj = ProjectId::new(spec.project_id.clone());
        let op_scope_run = RunId::new("_operator");
        let digest = canonical_digest("create_run", &serde_json::to_value(&spec).unwrap());
        if let Some(replayed) = self.check_receipt(
            OPERATOR_NS,
            &proj,
            &op_scope_run,
            OPERATOR_NS,
            &request_id,
            &digest,
        )? {
            let info: CreatedRunInfo = serde_json::from_value(replayed)
                .map_err(|_| CoordError::storage_unavailable("corrupt create_run receipt"))?;
            return Ok(info);
        }

        let mut candidate = self.state.clone_snapshot();
        let run_id = RunId::new(format!("run-{}", candidate.meta.next_run_num));
        candidate.meta.next_run_num += 1;

        let mut alias_to_session = BTreeMap::new();
        let mut participants_out = Vec::new();
        for alias in &spec.participants {
            let sid = SessionId::new(format!("sess-{}", candidate.meta.next_session_num));
            candidate.meta.next_session_num += 1;
            let role = if alias == &spec.leader {
                ParticipantRole::Leader
            } else {
                ParticipantRole::Worker
            };
            alias_to_session.insert(alias.clone(), sid.clone());
            participants_out.push((alias.clone(), sid.clone(), role));

            candidate.engine.register_session(SessionInfo {
                id: sid.clone(),
                display_name: alias.clone(),
                client_kind: "connected".to_owned(),
                model_label: "unknown".to_owned(),
                is_leader: false, // Global flag never authorizes; run binding governs.
                status: SessionStatus::Idle,
                capabilities: SessionCapabilities {
                    poll: false,
                    wake: false,
                    spawn: false,
                    resume: false,
                    isolated_write: false,
                    quota_signal: false,
                },
                quota: batonloom_core::QuotaSignal::Unknown {
                    reason: "external client usage unknown".to_owned(),
                },
            });
            candidate.memberships.insert(
                (proj.clone(), run_id.clone(), sid.clone()),
                RunMembership {
                    project_id: proj.clone(),
                    run_id: run_id.clone(),
                    session_id: sid,
                    alias: alias.clone(),
                    role,
                    allowed_targets: BTreeSet::new(),
                    policy_version: 1,
                    active_instance_id: None,
                    active_generation: 0,
                    last_contact_utc_ms: None,
                },
            );
        }

        for (from, to) in &spec.edges {
            let from_sid = alias_to_session[from].clone();
            let to_sid = alias_to_session[to].clone();
            if let Some(m) =
                candidate
                    .memberships
                    .get_mut(&(proj.clone(), run_id.clone(), from_sid))
            {
                m.allowed_targets.insert(to_sid);
            }
        }

        let leader_sid = alias_to_session[&spec.leader].clone();
        candidate.engine.register_run(Run {
            id: run_id.clone(),
            project_id: proj.clone(),
            goal: spec.goal,
            leader_session_id: Some(leader_sid.clone()),
            leader_epoch: 1,
            next_seq: 1,
            status: RunStatus::Active,
        });

        let info = CreatedRunInfo {
            project_id: proj.clone(),
            run_id,
            leader_session_id: leader_sid,
            leader_epoch: 1,
            participants: participants_out,
            replayed: false,
        };
        let resp_json = serde_json::to_value(&info).unwrap();
        Self::record_receipt(
            &mut candidate,
            OPERATOR_NS,
            &proj,
            &op_scope_run,
            OPERATOR_NS,
            &request_id,
            digest,
            &resp_json,
            now,
        );
        self.commit(candidate)?;
        Ok(info)
    }

    fn handle_join_session(
        &mut self,
        project_id: ProjectId,
        run_id: RunId,
        session_id: SessionId,
        allow_replace: bool,
        now: ServerTime,
    ) -> Result<CallerContext, CoordError> {
        let mkey = (project_id.clone(), run_id.clone(), session_id.clone());
        let mut candidate = self.state.clone_snapshot();
        let Some(m) = candidate.memberships.get_mut(&mkey) else {
            return Err(CoordError::policy_denied("unknown session membership"));
        };
        if m.active_instance_id.is_some() && !allow_replace {
            return Err(CoordError::new(
                CoordErrorCode::Conflict,
                false,
                "session already has an active connection instance",
            ));
        }
        let instance_id = format!("inst-{}", candidate.meta.next_instance_num);
        candidate.meta.next_instance_num += 1;
        let next_gen = m.active_generation + 1;
        let role = m.role;
        m.active_instance_id = Some(instance_id.clone());
        m.active_generation = next_gen;
        m.last_contact_utc_ms = Some(now.utc_ms);

        self.commit(candidate)?;

        // Fence any waiter and queued wait tokens belonging to replaced generations.
        self.remove_wait_tokens_for_session_before_gen(&mkey.0, &mkey.1, &mkey.2, next_gen);
        if let Some(w) = self.waiters.remove(&mkey) {
            self.active_waits
                .store(self.waiters.len(), Ordering::SeqCst);
            self.remove_wait_token(&w.key);
            let _ = w.reply.send(Err(CoordError::policy_denied(
                "connection replaced by a newer generation",
            )));
        }

        Ok(CallerContext {
            project_id,
            run_id,
            session_id,
            instance_id,
            generation: next_gen,
            role,
        })
    }

    fn handle_revoke_connection(
        &mut self,
        project_id: &str,
        run_id: &str,
        session_id: &str,
    ) -> Result<Value, CoordError> {
        let mkey = (
            ProjectId::new(project_id),
            RunId::new(run_id),
            SessionId::new(session_id),
        );
        let mut candidate = self.state.clone_snapshot();
        let Some(m) = candidate.memberships.get_mut(&mkey) else {
            return Err(CoordError::not_found("session membership not found"));
        };
        m.active_instance_id = None;
        m.active_generation += 1;
        let generation = m.active_generation;
        self.commit(candidate)?;

        self.remove_wait_tokens_for_session_before_gen(&mkey.0, &mkey.1, &mkey.2, generation);
        if let Some(w) = self.waiters.remove(&mkey) {
            self.active_waits
                .store(self.waiters.len(), Ordering::SeqCst);
            self.remove_wait_token(&w.key);
            let _ = w
                .reply
                .send(Err(CoordError::policy_denied("connection revoked")));
        }
        Ok(json!({ "revoked": true, "generation": generation }))
    }

    fn handle_disconnect(&mut self, ctx: &CallerContext) -> Result<(), CoordError> {
        let mkey = (
            ctx.project_id.clone(),
            ctx.run_id.clone(),
            ctx.session_id.clone(),
        );
        // Drop waiter and queued wait tokens only if they match the disconnecting instance generation.
        self.remove_wait_tokens_for_instance(
            &mkey.0,
            &mkey.1,
            &mkey.2,
            &ctx.instance_id,
            ctx.generation,
        );
        let remove_wait = self.waiters.get(&mkey).is_some_and(|w| {
            w.key.instance_id == ctx.instance_id && w.key.generation == ctx.generation
        });
        if remove_wait && let Some(w) = self.waiters.remove(&mkey) {
            self.active_waits
                .store(self.waiters.len(), Ordering::SeqCst);
            self.remove_wait_token(&w.key);
            let _ = w.reply.send(Err(CoordError::policy_denied("disconnected")));
        }
        let matches_active = self.state.memberships.get(&mkey).is_some_and(|m| {
            m.active_instance_id.as_deref() == Some(ctx.instance_id.as_str())
                && m.active_generation == ctx.generation
        });
        if matches_active {
            let mut candidate = self.state.clone_snapshot();
            if let Some(m) = candidate.memberships.get_mut(&mkey) {
                m.active_instance_id = None;
            }
            let _ = self.commit(candidate);
        }
        Ok(())
    }

    fn handle_inspect_run(
        &self,
        project_id: &str,
        run_id: &str,
        _now: ServerTime,
    ) -> Result<RunInspection, CoordError> {
        let pid = ProjectId::new(project_id);
        let rid = RunId::new(run_id);
        let Some(run) = self.state.engine.run(&rid) else {
            return Err(CoordError::not_found("run not found"));
        };
        if run.project_id != pid {
            return Err(CoordError::policy_denied("access denied"));
        }
        let mut sessions = Vec::new();
        for ((mp, mr, ms), m) in &self.state.memberships {
            if mp == &pid && mr == &rid {
                let pending_intents = self
                    .state
                    .intents
                    .values()
                    .filter(|i| {
                        i.project_id == pid
                            && i.run_id == rid
                            && &i.target_session_id == ms
                            && i.state == IntentState::Pending
                    })
                    .count();
                let undelivered_events = self
                    .state
                    .deliveries
                    .values()
                    .filter(|d| {
                        d.project_id == pid
                            && d.run_id == rid
                            && &d.recipient_session_id == ms
                            && matches!(d.state, DeliveryState::Pending | DeliveryState::Delivered)
                    })
                    .count();
                let owned_tasks = self
                    .state
                    .engine
                    .tasks()
                    .filter(|t| {
                        t.run_id == rid
                            && t.state == TaskState::Running
                            && t.owner_session_id.as_ref() == Some(ms)
                    })
                    .count();
                sessions.push(SessionStatusView {
                    session_id: ms.clone(),
                    alias: m.alias.clone(),
                    role: m.role,
                    connected: m.active_instance_id.is_some(),
                    active_wait: self
                        .waiters
                        .contains_key(&(pid.clone(), rid.clone(), ms.clone())),
                    last_contact_utc_ms: m.last_contact_utc_ms,
                    pending_intents,
                    undelivered_events,
                    owned_tasks,
                });
            }
        }
        let pending_intents = self
            .state
            .intents
            .values()
            .filter(|i| i.project_id == pid && i.run_id == rid && i.state == IntentState::Pending)
            .count();
        let offered_intents = self
            .state
            .intents
            .values()
            .filter(|i| i.project_id == pid && i.run_id == rid && i.state == IntentState::Offered)
            .count();
        let paused_intents = self
            .state
            .intents
            .values()
            .filter(|i| {
                i.project_id == pid && i.run_id == rid && i.state == IntentState::PausedForOperator
            })
            .count();
        let active_waits = self
            .waiters
            .keys()
            .filter(|(wp, wr, _)| wp == &pid && wr == &rid)
            .count();

        let mut tasks = Vec::new();
        for t in self.state.engine.tasks().filter(|t| t.run_id == rid) {
            let delivery_status = if let Some(intent) = self.state.intents.values().find(|i| {
                i.task_id == t.id && matches!(i.state, IntentState::Pending | IntentState::Offered)
            }) {
                if intent.state == IntentState::Pending {
                    "waiting_for_client".to_owned()
                } else {
                    "offered".to_owned()
                }
            } else if t.state == TaskState::Running {
                "claimed".to_owned()
            } else {
                "idle".to_owned()
            };
            tasks.push(TaskSummaryView {
                task_id: t.id.clone(),
                state: t.state,
                revision: t.revision,
                epoch: t.epoch,
                owner_session_id: t.owner_session_id.clone(),
                active_attempt_id: t.active_attempt_id.clone(),
                offer_id: t.offer_id.clone(),
                delivery_status,
            });
        }

        Ok(RunInspection {
            project_id: pid,
            run_id: rid,
            leader_session_id: run.leader_session_id.clone(),
            leader_epoch: run.leader_epoch,
            status: format!("{:?}", run.status),
            sessions,
            pending_intents,
            offered_intents,
            paused_intents,
            active_waits,
            tasks,
            daemon_model_dispatches: self.dispatch_metrics.total_dispatches(),
            external_usage: "unknown".to_owned(),
        })
    }

    fn handle_session_list(&self, ctx: &CallerContext) -> Result<Value, CoordError> {
        let _ = self.authorize_caller(ctx, Some(ParticipantRole::Leader))?;
        let run = self
            .state
            .engine
            .run(&ctx.run_id)
            .ok_or_else(|| CoordError::policy_denied("access denied"))?;
        let mut sessions = Vec::new();
        for ((mp, mr, ms), m) in &self.state.memberships {
            if mp == &ctx.project_id && mr == &ctx.run_id {
                let active_wait = self
                    .waiters
                    .contains_key(&(mp.clone(), mr.clone(), ms.clone()));
                let owned_tasks = self
                    .state
                    .engine
                    .tasks()
                    .filter(|t| {
                        t.run_id == ctx.run_id
                            && t.state == TaskState::Running
                            && t.owner_session_id.as_ref() == Some(ms)
                    })
                    .count();
                sessions.push(json!({
                    "session_id": ms.as_str(),
                    "alias": m.alias,
                    "role": m.role.as_str(),
                    "connected": m.active_instance_id.is_some(),
                    "active_wait": active_wait,
                    "last_contact_utc_ms": m.last_contact_utc_ms,
                    "owned_tasks": owned_tasks
                }));
            }
        }
        Ok(json!({
            "project_id": ctx.project_id.as_str(),
            "run_id": ctx.run_id.as_str(),
            "leader_epoch": run.leader_epoch,
            "external_usage": "unknown",
            "sessions": sessions
        }))
    }

    #[allow(clippy::too_many_arguments)]
    fn handle_task_create(
        &mut self,
        ctx: &CallerContext,
        request_id: &str,
        leader_epoch: u64,
        goal: String,
        acceptance: Vec<String>,
        scope: Vec<String>,
        dependencies: Vec<String>,
        now: ServerTime,
    ) -> Result<Value, CoordError> {
        let _ = self.authorize_caller(ctx, Some(ParticipantRole::Leader))?;
        if goal.trim().is_empty() {
            return Err(CoordError::invalid_input("goal must not be empty"));
        }
        let packet_bytes = serde_json::to_vec(&TaskPacket {
            goal: goal.clone(),
            acceptance: acceptance.clone(),
            scope: scope.clone(),
        })
        .map_err(|_| CoordError::invalid_input("invalid task packet"))?;
        if packet_bytes.len() > MAX_TASK_PACKET_BYTES {
            return Err(CoordError::invalid_input(
                "task packet exceeds 4 KiB UTF-8 limit",
            ));
        }
        let payload = json!({
            "leader_epoch": leader_epoch,
            "goal": goal,
            "acceptance": acceptance,
            "scope": scope,
            "dependencies": dependencies
        });
        let digest = canonical_digest("task_create", &payload);
        if let Some(replayed) = self.check_receipt(
            AGENT_NS,
            &ctx.project_id,
            &ctx.run_id,
            ctx.session_id.as_str(),
            request_id,
            &digest,
        )? {
            return Ok(replayed);
        }

        let mut candidate = self.state.clone_snapshot();
        let task_id = TaskId::new(format!("t-{}", candidate.meta.next_task_num));
        candidate.meta.next_task_num += 1;
        let dep_ids: Vec<TaskId> = dependencies.into_iter().map(TaskId::new).collect();
        let core_env = CommandEnvelope {
            project_id: ctx.project_id.clone(),
            run_id: ctx.run_id.clone(),
            sender: ctx.session_id.clone(),
            request_id: RequestId::new(format!("core-create-{}", task_id.as_str())),
            command: TaskCommand::CreateTask {
                task_id: task_id.clone(),
                leader_epoch,
                goal,
                acceptance,
                scope,
                dependencies: dep_ids,
            },
        };
        let outcome = candidate.engine.apply(core_env, now)?;
        let resp = json!({
            "task_id": task_id.as_str(),
            "state": "queued",
            "revision": outcome.receipt.revision.unwrap_or(1),
            "leader_epoch": outcome.receipt.leader_epoch,
            "replayed": false
        });
        Self::record_receipt(
            &mut candidate,
            AGENT_NS,
            &ctx.project_id,
            &ctx.run_id,
            ctx.session_id.as_str(),
            request_id,
            digest,
            &resp,
            now,
        );
        self.commit(candidate)?;
        Ok(resp)
    }

    #[allow(clippy::too_many_arguments)]
    fn handle_task_assign(
        &mut self,
        ctx: &CallerContext,
        request_id: &str,
        leader_epoch: u64,
        task_id: String,
        expected_revision: u64,
        target: String,
        reason: Option<String>,
        now: ServerTime,
    ) -> Result<Value, CoordError> {
        let leader_mem = self
            .authorize_caller(ctx, Some(ParticipantRole::Leader))?
            .clone();
        let payload = json!({
            "leader_epoch": leader_epoch,
            "task_id": task_id,
            "expected_revision": expected_revision,
            "target": target,
            "reason": reason
        });
        let digest = canonical_digest("task_assign", &payload);
        if let Some(replayed) = self.check_receipt(
            AGENT_NS,
            &ctx.project_id,
            &ctx.run_id,
            ctx.session_id.as_str(),
            request_id,
            &digest,
        )? {
            return Ok(replayed);
        }

        let target_sid = SessionId::new(target);
        if !leader_mem.allowed_targets.contains(&target_sid) {
            return Err(CoordError::policy_denied(
                "target is outside allowed assignment edges",
            ));
        }
        let target_key = (
            ctx.project_id.clone(),
            ctx.run_id.clone(),
            target_sid.clone(),
        );
        if !self.state.memberships.contains_key(&target_key) {
            return Err(CoordError::policy_denied("target session not in run"));
        }
        let run = self
            .state
            .engine
            .run(&ctx.run_id)
            .ok_or_else(|| CoordError::policy_denied("access denied"))?;
        if run.leader_epoch != leader_epoch {
            return Err(CoordError::new(
                CoordErrorCode::StaleOwner,
                false,
                "stale leader_epoch",
            ));
        }
        let tid = TaskId::new(task_id);
        let task = self
            .state
            .engine
            .task(&tid)
            .ok_or_else(|| CoordError::policy_denied("access denied"))?;
        if task.run_id != ctx.run_id {
            return Err(CoordError::policy_denied("access denied"));
        }
        if task.revision != expected_revision {
            return Err(CoordError::new(
                CoordErrorCode::VersionConflict,
                false,
                "task revision mismatch",
            ));
        }
        if task.state != TaskState::Queued {
            return Err(CoordError::new(
                CoordErrorCode::Conflict,
                false,
                "task is not queued for assignment",
            ));
        }
        if self.state.intents.values().any(|i| {
            i.task_id == tid && matches!(i.state, IntentState::Pending | IntentState::Offered)
        }) {
            return Err(CoordError::new(
                CoordErrorCode::Conflict,
                false,
                "task already has an active assignment intent",
            ));
        }
        let recipient_count = self
            .state
            .intents
            .values()
            .filter(|i| {
                i.project_id == ctx.project_id
                    && i.run_id == ctx.run_id
                    && i.target_session_id == target_sid
                    && matches!(i.state, IntentState::Pending | IntentState::Offered)
            })
            .count();
        if recipient_count >= self.config.max_recipient_intents {
            return Err(CoordError::new(
                CoordErrorCode::Backpressure,
                true,
                "recipient outstanding assignment limit reached",
            ));
        }

        // Reserve durable delivery capacity across all previously committed obligations (B-R5 / B-R7).
        self.check_assignment_delivery_capacity(ctx, &target_sid)?;

        let mut candidate = self.state.clone_snapshot();
        let enqueue_seq = candidate.meta.next_intent_num;
        let intent_id = format!("intent-{enqueue_seq}");
        candidate.meta.next_intent_num += 1;
        candidate.intents.insert(
            intent_id.clone(),
            PinnedIntent {
                intent_id: intent_id.clone(),
                project_id: ctx.project_id.clone(),
                run_id: ctx.run_id.clone(),
                task_id: tid.clone(),
                target_session_id: target_sid.clone(),
                expected_revision,
                leader_epoch,
                state: IntentState::Pending,
                offer_id: None,
                reason,
                enqueue_seq,
                handoff: None,
                created_at_utc_ms: now.utc_ms,
                updated_at_utc_ms: now.utc_ms,
            },
        );

        let mut delivery_status = "waiting_for_client";
        let mut maybe_wake_event: Option<((ProjectId, RunId, SessionId), WaitResult)> = None;

        if self.waiters.contains_key(&target_key)
            && !Self::has_unresolved_offer(&candidate, &target_key)
            && self.can_stage_offer_in_state(&candidate, &ctx.project_id, &ctx.run_id, &target_sid)
        {
            while let Some(oldest_intent_id) = candidate
                .intents
                .values()
                .filter(|i| {
                    i.project_id == ctx.project_id
                        && i.run_id == ctx.run_id
                        && i.target_session_id == target_sid
                        && i.state == IntentState::Pending
                })
                .min_by_key(|i| i.order_key())
                .map(|i| i.intent_id.clone())
            {
                if let Some(ev) = self.stage_offer_from_intent(
                    &mut candidate,
                    &oldest_intent_id,
                    &target_key,
                    now,
                )? {
                    if oldest_intent_id == intent_id {
                        delivery_status = "offered";
                    }
                    let w = &self.waiters[&target_key];
                    if let Some(d) = candidate.deliveries.get_mut(&(
                        ev.project_id.clone(),
                        ev.run_id.clone(),
                        ev.recipient_session_id.clone(),
                        ev.delivery_seq,
                    )) {
                        d.state = DeliveryState::Delivered;
                        d.issued_instance_id = Some(w.key.instance_id.clone());
                        d.issued_generation = Some(w.key.generation);
                    }
                    let acked = candidate
                        .frontiers
                        .get(&target_key)
                        .map(|f| f.acked_through)
                        .unwrap_or(0);
                    maybe_wake_event = Some((target_key, event_to_wait_result(ev, now, acked)));
                    break;
                }
            }
        }

        if candidate
            .intents
            .get(&intent_id)
            .is_some_and(|i| i.state == IntentState::PausedForOperator)
        {
            delivery_status = "paused_for_operator";
        }
        let (committed_state, committed_revision) = candidate
            .engine
            .task(&tid)
            .map(|t| (t.state, t.revision))
            .unwrap_or((TaskState::Queued, expected_revision));
        let resp = json!({
            "intent_id": intent_id,
            "task_id": tid.as_str(),
            "state": committed_state,
            "revision": committed_revision,
            "delivery_status": delivery_status,
            "replayed": false
        });
        Self::record_receipt(
            &mut candidate,
            AGENT_NS,
            &ctx.project_id,
            &ctx.run_id,
            ctx.session_id.as_str(),
            request_id,
            digest,
            &resp,
            now,
        );
        self.commit(candidate)?;

        if let Some((wk, result)) = maybe_wake_event
            && let Some(w) = self.waiters.remove(&wk)
        {
            self.active_waits
                .store(self.waiters.len(), Ordering::SeqCst);
            self.remove_wait_token(&w.key);
            let _ = w.reply.send(Ok(result));
        }
        Ok(resp)
    }

    /// Pure durable capacity accounting covering both existing undelivered events and
    /// worst-case future events owed to already-accepted intents and running tasks (B-R7).
    /// All inputs live in SQLite v3, so obligations reconcile identically on reopen.
    fn check_assignment_delivery_capacity(
        &self,
        ctx: &CallerContext,
        target_sid: &SessionId,
    ) -> Result<(), CoordError> {
        let max_d = self.config.max_unacked_deliveries;
        let reserve = self.config.terminal_delivery_reserve.min(max_d);
        let assign_cap = max_d.saturating_sub(reserve);

        // Shared leader stream across ALL workers in this run.
        let leader_unacked = self
            .state
            .deliveries
            .values()
            .filter(|d| {
                d.project_id == ctx.project_id
                    && d.run_id == ctx.run_id
                    && d.recipient_session_id == ctx.session_id
                    && matches!(d.state, DeliveryState::Pending | DeliveryState::Delivered)
            })
            .count();
        let active_intents_in_run = self
            .state
            .intents
            .values()
            .filter(|i| {
                i.project_id == ctx.project_id
                    && i.run_id == ctx.run_id
                    && matches!(i.state, IntentState::Pending | IntentState::Offered)
            })
            .count();
        let running_tasks_in_run = self
            .state
            .engine
            .tasks()
            .filter(|t| t.run_id == ctx.run_id && t.state == TaskState::Running)
            .count();

        let next_active_intents = active_intents_in_run.saturating_add(1);
        let leader_worst_case = leader_unacked
            .saturating_add(next_active_intents.saturating_mul(2))
            .saturating_add(running_tasks_in_run);
        let leader_assign_load = leader_unacked.saturating_add(next_active_intents);
        if leader_worst_case > max_d || leader_assign_load > assign_cap {
            return Err(CoordError::new(
                CoordErrorCode::Backpressure,
                true,
                "leader delivery capacity reserved for committed obligations",
            ));
        }

        // Target worker stream.
        let worker_unacked = self
            .state
            .deliveries
            .values()
            .filter(|d| {
                d.project_id == ctx.project_id
                    && d.run_id == ctx.run_id
                    && d.recipient_session_id == *target_sid
                    && matches!(d.state, DeliveryState::Pending | DeliveryState::Delivered)
            })
            .count();
        let worker_pending_intents = self
            .state
            .intents
            .values()
            .filter(|i| {
                i.project_id == ctx.project_id
                    && i.run_id == ctx.run_id
                    && i.target_session_id == *target_sid
                    && i.state == IntentState::Pending
            })
            .count();
        let worker_offered_acked_intents = self
            .state
            .intents
            .values()
            .filter(|i| {
                i.project_id == ctx.project_id
                    && i.run_id == ctx.run_id
                    && i.target_session_id == *target_sid
                    && i.state == IntentState::Offered
                    && i.offer_id.as_ref().is_some_and(|oid| {
                        self.state.deliveries.values().any(|d| {
                            d.project_id == ctx.project_id
                                && d.run_id == ctx.run_id
                                && d.recipient_session_id == *target_sid
                                && d.kind == DeliveryEventKind::TaskOffer
                                && d.offer_id.as_ref() == Some(oid)
                                && d.state == DeliveryState::Acked
                        })
                    })
            })
            .count();
        let worker_running_tasks = self
            .state
            .engine
            .tasks()
            .filter(|t| {
                t.run_id == ctx.run_id
                    && t.state == TaskState::Running
                    && t.owner_session_id.as_ref() == Some(target_sid)
            })
            .count();

        let worker_worst_case = worker_unacked
            .saturating_add(worker_pending_intents)
            .saturating_add(worker_offered_acked_intents)
            .saturating_add(worker_running_tasks)
            .saturating_add(1);
        let worker_assign_load = worker_unacked
            .saturating_add(worker_pending_intents)
            .saturating_add(1);
        if worker_worst_case > max_d || worker_assign_load > assign_cap {
            return Err(CoordError::new(
                CoordErrorCode::Backpressure,
                true,
                "worker delivery capacity reserved for committed obligations",
            ));
        }
        Ok(())
    }

    /// Check whether staging ONE more offer from a `Pending` intent keeps both
    /// the shared leader stream and target worker stream within `max_unacked_deliveries`
    /// under worst-case future transitions (claim + recovery / cancellation) (B-R7).
    fn can_stage_offer_in_state(
        &self,
        state: &CoordinationState,
        project_id: &ProjectId,
        run_id: &RunId,
        target_sid: &SessionId,
    ) -> bool {
        let Some(run) = state.engine.run(run_id) else {
            return false;
        };
        let Some(ref leader_sid) = run.leader_session_id else {
            return false;
        };
        let max_d = self.config.max_unacked_deliveries;

        let leader_unacked = state
            .deliveries
            .values()
            .filter(|d| {
                d.project_id == *project_id
                    && d.run_id == *run_id
                    && d.recipient_session_id == *leader_sid
                    && matches!(d.state, DeliveryState::Pending | DeliveryState::Delivered)
            })
            .count();
        let offered_intents_in_run = state
            .intents
            .values()
            .filter(|i| {
                i.project_id == *project_id
                    && i.run_id == *run_id
                    && i.state == IntentState::Offered
            })
            .count();
        let running_tasks_in_run = state
            .engine
            .tasks()
            .filter(|t| t.run_id == *run_id && t.state == TaskState::Running)
            .count();

        let leader_worst = leader_unacked
            .saturating_add(offered_intents_in_run.saturating_add(1).saturating_mul(2))
            .saturating_add(running_tasks_in_run);
        if leader_worst > max_d {
            return false;
        }

        let worker_unacked = state
            .deliveries
            .values()
            .filter(|d| {
                d.project_id == *project_id
                    && d.run_id == *run_id
                    && d.recipient_session_id == *target_sid
                    && matches!(d.state, DeliveryState::Pending | DeliveryState::Delivered)
            })
            .count();
        let worker_offered_acked_intents = state
            .intents
            .values()
            .filter(|i| {
                i.project_id == *project_id
                    && i.run_id == *run_id
                    && i.target_session_id == *target_sid
                    && i.state == IntentState::Offered
                    && i.offer_id.as_ref().is_some_and(|oid| {
                        state.deliveries.values().any(|d| {
                            d.project_id == *project_id
                                && d.run_id == *run_id
                                && d.recipient_session_id == *target_sid
                                && d.kind == DeliveryEventKind::TaskOffer
                                && d.offer_id.as_ref() == Some(oid)
                                && d.state == DeliveryState::Acked
                        })
                    })
            })
            .count();
        let worker_running_tasks = state
            .engine
            .tasks()
            .filter(|t| {
                t.run_id == *run_id
                    && t.state == TaskState::Running
                    && t.owner_session_id.as_ref() == Some(target_sid)
            })
            .count();

        let worker_worst = worker_unacked
            .saturating_add(1)
            .saturating_add(worker_offered_acked_intents)
            .saturating_add(worker_running_tasks);
        worker_worst <= max_d
    }

    /// After capacity frees (ACK, decline, cancel, expiry, or raw command), dispatch eligible
    /// FIFO `Pending` intents to already-waiting workers without requiring leader resubmission
    /// (B-R7 / B-R8). Retires each woken waiter's exact cancellation token to preserve B-R6.
    fn try_dispatch_pending_for_waiting_workers(
        &mut self,
        project_id: &ProjectId,
        run_id: &RunId,
        now: ServerTime,
    ) {
        let mut waiter_keys: Vec<(ProjectId, RunId, SessionId)> = self
            .waiters
            .keys()
            .filter(|(p, r, s)| {
                p == project_id
                    && r == run_id
                    && self
                        .state
                        .memberships
                        .get(&(p.clone(), r.clone(), s.clone()))
                        .is_some_and(|m| m.role == ParticipantRole::Worker)
            })
            .cloned()
            .collect();
        waiter_keys.sort_by(|a, b| {
            let oldest = |k: &(ProjectId, RunId, SessionId)| {
                self.state
                    .intents
                    .values()
                    .filter(|i| {
                        i.project_id == k.0
                            && i.run_id == k.1
                            && i.target_session_id == k.2
                            && i.state == IntentState::Pending
                    })
                    .map(|i| i.order_key())
                    .min()
            };
            (oldest(a).is_none(), oldest(a), a).cmp(&(oldest(b).is_none(), oldest(b), b))
        });

        for wkey in waiter_keys {
            if Self::has_unresolved_offer(&self.state, &wkey)
                || !self.can_stage_offer_in_state(&self.state, &wkey.0, &wkey.1, &wkey.2)
            {
                continue;
            }
            let (inst_id, generation) = {
                let Some(w) = self.waiters.get(&wkey) else {
                    continue;
                };
                (w.key.instance_id.clone(), w.key.generation)
            };
            let mut candidate = self.state.clone_snapshot();
            let mut paused_any = false;
            let mut staged_ev = None;
            while let Some(intent_id) = candidate
                .intents
                .values()
                .filter(|i| {
                    i.project_id == wkey.0
                        && i.run_id == wkey.1
                        && i.target_session_id == wkey.2
                        && i.state == IntentState::Pending
                })
                .min_by_key(|i| i.order_key())
                .map(|i| i.intent_id.clone())
            {
                match self.stage_offer_from_intent(&mut candidate, &intent_id, &wkey, now) {
                    Ok(Some(mut ev)) => {
                        if let Some(d) = candidate.deliveries.get_mut(&(
                            ev.project_id.clone(),
                            ev.run_id.clone(),
                            ev.recipient_session_id.clone(),
                            ev.delivery_seq,
                        )) {
                            d.state = DeliveryState::Delivered;
                            d.issued_instance_id = Some(inst_id.clone());
                            d.issued_generation = Some(generation);
                            ev = d.clone();
                        }
                        staged_ev = Some(ev);
                        break;
                    }
                    Ok(None) => {
                        paused_any = true;
                    }
                    Err(_) => break,
                }
            }
            let Some(ev) = staged_ev else {
                if paused_any && self.commit(candidate).is_err() {
                    break;
                }
                continue;
            };
            if self.commit(candidate).is_err() {
                break;
            }
            if let Some(w) = self.waiters.remove(&wkey) {
                self.active_waits
                    .store(self.waiters.len(), Ordering::SeqCst);
                self.remove_wait_token(&w.key);
                let acked = self
                    .state
                    .frontiers
                    .get(&wkey)
                    .map(|f| f.acked_through)
                    .unwrap_or(0);
                let _ = w.reply.send(Ok(event_to_wait_result(ev, now, acked)));
            }
        }
    }

    fn has_unresolved_offer(
        state: &CoordinationState,
        key: &(ProjectId, RunId, SessionId),
    ) -> bool {
        state.intents.values().any(|i| {
            i.project_id == key.0
                && i.run_id == key.1
                && i.target_session_id == key.2
                && i.state == IntentState::Offered
        })
    }

    fn stage_offer_from_intent(
        &self,
        candidate: &mut CoordinationState,
        intent_id: &str,
        target_key: &(ProjectId, RunId, SessionId),
        now: ServerTime,
    ) -> Result<Option<DirectedDelivery>, CoordError> {
        let intent = candidate
            .intents
            .get(intent_id)
            .cloned()
            .ok_or_else(|| CoordError::not_found("intent not found"))?;
        let Some(run) = candidate.engine.run(&intent.run_id) else {
            return Ok(None);
        };
        let Some(leader_sid) = run.leader_session_id.clone() else {
            return Ok(None);
        };
        let offer_id = OfferId::new(format!("off-{}", candidate.meta.next_offer_num));
        candidate.meta.next_offer_num += 1;

        let assign_env = CommandEnvelope {
            project_id: intent.project_id.clone(),
            run_id: intent.run_id.clone(),
            sender: leader_sid,
            request_id: RequestId::new(format!("core-offer-{}", offer_id.as_str())),
            command: TaskCommand::AssignTask {
                task_id: intent.task_id.clone(),
                leader_epoch: intent.leader_epoch,
                expected_revision: intent.expected_revision,
                target: target_key.2.clone(),
                offer_id: offer_id.clone(),
                reason: intent.reason.clone(),
            },
        };
        let outcome = match candidate.engine.apply(assign_env, now) {
            Ok(o) => o,
            Err(_) => {
                if let Some(it) = candidate.intents.get_mut(intent_id) {
                    it.state = IntentState::PausedForOperator;
                    it.updated_at_utc_ms = now.utc_ms;
                }
                return Ok(None);
            }
        };
        let new_rev = outcome
            .receipt
            .revision
            .unwrap_or(intent.expected_revision + 1);
        let exp_mono = now.mono_ms.saturating_add(self.config.offer_ttl_ms);
        let exp_utc = now.utc_ms.saturating_add(self.config.offer_ttl_ms as i64);
        if let Some(it) = candidate.intents.get_mut(intent_id) {
            it.state = IntentState::Offered;
            it.offer_id = Some(offer_id.clone());
            it.expected_revision = new_rev;
            it.updated_at_utc_ms = now.utc_ms;
        }
        let jseq = outcome.events.first().map(|e| e.seq);
        let d = candidate.push_delivery(
            intent.project_id,
            intent.run_id,
            target_key.2.clone(),
            jseq,
            DeliveryEventKind::TaskOffer,
            intent.task_id,
            new_rev,
            Some(offer_id),
            Some(exp_mono),
            Some(exp_utc),
            None,
            None,
            "task offered for claim or decline".to_owned(),
            now,
        );
        Ok(Some(d))
    }

    fn handle_task_get(
        &self,
        ctx: &CallerContext,
        task_id: &str,
        now: ServerTime,
    ) -> Result<Value, CoordError> {
        let _ = self.authorize_caller(ctx, None)?;
        let tid = TaskId::new(task_id);
        let Some(task) = self.state.engine.task(&tid) else {
            return Err(CoordError::policy_denied("access denied"));
        };
        if task.run_id != ctx.run_id {
            return Err(CoordError::policy_denied("access denied"));
        }
        let is_leader = ctx.role == ParticipantRole::Leader;
        let is_target = task.offer_target.as_ref() == Some(&ctx.session_id);
        let is_owner = task.owner_session_id.as_ref() == Some(&ctx.session_id);
        let latest_my_submission = if !is_leader && !is_target && !is_owner {
            self.state
                .submissions
                .values()
                .filter(|s| s.task_id == tid && s.session_id == ctx.session_id)
                .max_by_key(|s| (s.epoch, s.created_at_utc_ms, s.submission_id.as_str()))
        } else {
            None
        };
        if !is_leader && !is_target && !is_owner && latest_my_submission.is_none() {
            return Err(CoordError::policy_denied("access denied"));
        }

        // After submission, the worker only sees their own attempt state, verdict, and review notes.
        if let Some(sub) = latest_my_submission {
            let attempt_status = self
                .state
                .engine
                .attempt(&sub.attempt_id)
                .map(|a| format!("{:?}", a.status).to_lowercase())
                .unwrap_or_else(|| "submitted".to_owned());
            return Ok(json!({
                "task_id": task.id.as_str(),
                "state": format!("{:?}", task.state).to_lowercase(),
                "revision": task.revision,
                "epoch": task.epoch,
                "files_captured": false,
                "my_attempt": {
                    "attempt_id": sub.attempt_id.as_str(),
                    "epoch": sub.epoch,
                    "status": attempt_status,
                    "submission_id": sub.submission_id,
                    "checkpoint_id": sub.checkpoint_id,
                    "snapshot_id": sub.snapshot_id.as_str(),
                    "snapshot_kind": "record_only",
                    "verdict": sub.verdict,
                    "review_notes": sub.review_notes,
                    "files_captured": false
                }
            }));
        }

        let mut out = json!({
            "task_id": task.id.as_str(),
            "state": format!("{:?}", task.state).to_lowercase(),
            "revision": task.revision,
            "epoch": task.epoch,
            "owner_session_id": task.owner_session_id.as_ref().map(|s| s.as_str()),
            "file_access": "client_permissions",
            "files_captured": false
        });
        if task.state == TaskState::Offered
            && (is_target || is_leader)
            && let Some(ref oid) = task.offer_id
        {
            out["offer_id"] = json!(oid.as_str());
            out["remaining_ttl_ms"] = json!(remaining_ttl_ms(
                task.offer_expires_at.map(|t| t.mono_ms),
                now
            ));
        }
        if task.state == TaskState::Running && is_owner {
            out["attempt_id"] = json!(task.active_attempt_id.as_ref().map(|a| a.as_str()));
            out["lease_expires_at_utc_ms"] = json!(task.lease_expires_at.map(|t| t.utc_ms));
            out["packet"] = build_continuation_packet(&self.state, task);
            if let Some(cp) = latest_checkpoint_for_task(&self.state, task) {
                out["latest_checkpoint"] = checkpoint_to_json(cp);
            }
        } else if is_leader {
            out["goal"] = json!(task.goal);
            out["acceptance"] = json!(task.acceptance);
            out["scope"] = json!(task.scope);
            out["dependencies"] = json!(
                task.dependencies
                    .iter()
                    .map(|d| d.as_str())
                    .collect::<Vec<_>>()
            );
            if let Some(cp) = latest_checkpoint_for_task(&self.state, task) {
                out["latest_checkpoint"] = checkpoint_to_json(cp);
            }
            if let Some(sub) = latest_submission_for_task(&self.state, &tid) {
                out["submission"] = submission_to_json(sub);
            }
        }
        Ok(out)
    }

    #[allow(clippy::too_many_arguments)]
    fn handle_inbox_wait(
        &mut self,
        ctx: CallerContext,
        wire_id: String,
        after_seq: u64,
        timeout_ms: u64,
        cancel_flag: Arc<AtomicBool>,
        reply: SyncSender<Result<WaitResult, CoordError>>,
        now: ServerTime,
    ) {
        let token_key = (
            ctx.project_id.clone(),
            ctx.run_id.clone(),
            ctx.session_id.clone(),
            ctx.instance_id.clone(),
            ctx.generation,
            wire_id.clone(),
        );
        let mut token_guard =
            TokenCleanupGuard::new(Arc::clone(&self.wait_tokens), token_key.clone());
        let clear_token = |tokens: &Arc<Mutex<BTreeMap<WaitTokenKey, WaitCancelSlot>>>| {
            tokens.lock().expect("wait tokens lock").remove(&token_key);
        };
        if let Err(err) = self.authorize_caller(&ctx, None) {
            clear_token(&self.wait_tokens);
            let _ = reply.send(Err(err));
            return;
        }
        let wkey = (
            ctx.project_id.clone(),
            ctx.run_id.clone(),
            ctx.session_id.clone(),
        );
        let acked = self
            .state
            .frontiers
            .get(&wkey)
            .map(|f| f.acked_through)
            .unwrap_or(0);
        // Check pre-registration cancellation FIRST before staging offers or registering waiter (B-R4).
        if cancel_flag.load(Ordering::SeqCst) {
            clear_token(&self.wait_tokens);
            let _ = reply.send(Ok(WaitResult::Timeout {
                acked_through: acked,
            }));
            return;
        }
        if self.waiters.contains_key(&wkey) {
            clear_token(&self.wait_tokens);
            let _ = reply.send(Err(CoordError::new(
                CoordErrorCode::WaitInProgress,
                false,
                "a wait is already active for this session",
            )));
            return;
        }

        // Priority 1: earliest unacknowledged live event (after_seq is a hint only).
        let earliest_key = self
            .state
            .deliveries
            .iter()
            .find(|((p, r, s, _), d)| {
                p == &wkey.0
                    && r == &wkey.1
                    && s == &wkey.2
                    && matches!(d.state, DeliveryState::Pending | DeliveryState::Delivered)
            })
            .map(|(k, _)| k.clone());

        if let Some(dkey) = earliest_key {
            let mut candidate = self.state.clone_snapshot();
            let ev = candidate
                .deliveries
                .get_mut(&dkey)
                .expect("delivery exists");
            ev.state = DeliveryState::Delivered;
            ev.issued_instance_id = Some(ctx.instance_id);
            ev.issued_generation = Some(ctx.generation);
            let ev_copy = ev.clone();
            if let Err(err) = self.commit(candidate) {
                clear_token(&self.wait_tokens);
                let _ = reply.send(Err(err));
                return;
            }
            clear_token(&self.wait_tokens);
            let _ = reply.send(Ok(event_to_wait_result(ev_copy, now, acked)));
            return;
        }

        // Priority 2: match FIFO pending intent into a fresh offer when delivery capacity permits (B-R7).
        if ctx.role == ParticipantRole::Worker
            && !Self::has_unresolved_offer(&self.state, &wkey)
            && self.can_stage_offer_in_state(&self.state, &wkey.0, &wkey.1, &wkey.2)
        {
            let mut candidate = self.state.clone_snapshot();
            let mut paused_any = false;
            let mut staged_ev = None;
            while let Some(intent_id) = candidate
                .intents
                .values()
                .filter(|i| {
                    i.project_id == wkey.0
                        && i.run_id == wkey.1
                        && i.target_session_id == wkey.2
                        && i.state == IntentState::Pending
                })
                .min_by_key(|i| i.order_key())
                .map(|i| i.intent_id.clone())
            {
                match self.stage_offer_from_intent(&mut candidate, &intent_id, &wkey, now) {
                    Ok(Some(mut ev)) => {
                        if let Some(d) = candidate.deliveries.get_mut(&(
                            ev.project_id.clone(),
                            ev.run_id.clone(),
                            ev.recipient_session_id.clone(),
                            ev.delivery_seq,
                        )) {
                            d.state = DeliveryState::Delivered;
                            d.issued_instance_id = Some(ctx.instance_id.clone());
                            d.issued_generation = Some(ctx.generation);
                            ev = d.clone();
                        }
                        staged_ev = Some(ev);
                        break;
                    }
                    Ok(None) => {
                        paused_any = true;
                    }
                    Err(err) => {
                        clear_token(&self.wait_tokens);
                        let _ = reply.send(Err(err));
                        return;
                    }
                }
            }
            if let Some(ev) = staged_ev {
                if let Err(err) = self.commit(candidate) {
                    clear_token(&self.wait_tokens);
                    let _ = reply.send(Err(err));
                    return;
                }
                clear_token(&self.wait_tokens);
                let _ = reply.send(Ok(event_to_wait_result(ev, now, acked)));
                return;
            } else if paused_any {
                let _ = self.commit(candidate);
            }
        }

        // Priority 3: reminder about an already-ACKed active offer for this worker.
        if ctx.role == ParticipantRole::Worker
            && let Some(d) =
                self.state.deliveries.values().find(|d| {
                    d.project_id == wkey.0
                        && d.run_id == wkey.1
                        && d.recipient_session_id == wkey.2
                        && d.kind == DeliveryEventKind::TaskOffer
                        && d.state == DeliveryState::Acked
                        && d.offer_expires_at_mono_ms
                            .is_none_or(|exp| now.mono_ms < exp)
                        && self.state.engine.task(&d.task_id).is_some_and(|t| {
                            t.state == TaskState::Offered && t.offer_id == d.offer_id
                        })
                })
            && let Some(ref oid) = d.offer_id
        {
            clear_token(&self.wait_tokens);
            let _ = reply.send(Ok(WaitResult::OutstandingOffer {
                event_id: d.event_id.clone(),
                delivery_seq: d.delivery_seq,
                task_id: d.task_id.clone(),
                revision: d.revision,
                offer_id: oid.clone(),
                remaining_ttl_ms: remaining_ttl_ms(d.offer_expires_at_mono_ms, now),
                acked_through: acked,
            }));
            return;
        }

        if timeout_ms == 0 {
            clear_token(&self.wait_tokens);
            let _ = reply.send(Ok(WaitResult::Timeout {
                acked_through: acked,
            }));
            return;
        }

        token_guard.disarm();
        self.waiters.insert(
            wkey,
            RegisteredWaiter {
                key: WaitKey {
                    project_id: ctx.project_id,
                    run_id: ctx.run_id,
                    session_id: ctx.session_id,
                    instance_id: ctx.instance_id,
                    generation: ctx.generation,
                    wire_id,
                },
                _after_seq: after_seq,
                deadline_mono_ms: now.mono_ms.saturating_add(timeout_ms),
                reply,
            },
        );
        self.active_waits
            .store(self.waiters.len(), Ordering::SeqCst);
    }

    fn handle_event_ack(
        &mut self,
        ctx: &CallerContext,
        request_id: &str,
        event_id: String,
        delivery_seq: u64,
        now: ServerTime,
    ) -> Result<Value, CoordError> {
        let _ = self.authorize_caller(ctx, None)?;
        let payload = json!({ "event_id": event_id, "delivery_seq": delivery_seq });
        let digest = canonical_digest("event_ack", &payload);
        if let Some(replayed) = self.check_receipt(
            AGENT_NS,
            &ctx.project_id,
            &ctx.run_id,
            ctx.session_id.as_str(),
            request_id,
            &digest,
        )? {
            return Ok(replayed);
        }

        let mut candidate = self.state.clone_snapshot();
        Self::apply_ack_in_candidate(&mut candidate, ctx, &event_id, delivery_seq)?;
        let fkey = (
            ctx.project_id.clone(),
            ctx.run_id.clone(),
            ctx.session_id.clone(),
        );
        let acked = candidate
            .frontiers
            .get(&fkey)
            .map(|f| f.acked_through)
            .unwrap_or(0);
        let resp = json!({
            "event_id": event_id,
            "delivery_seq": delivery_seq,
            "acked_through": acked,
            "replayed": false
        });
        Self::record_receipt(
            &mut candidate,
            AGENT_NS,
            &ctx.project_id,
            &ctx.run_id,
            ctx.session_id.as_str(),
            request_id,
            digest,
            &resp,
            now,
        );
        self.commit(candidate)?;
        self.try_dispatch_pending_for_waiting_workers(&ctx.project_id, &ctx.run_id, now);
        Ok(resp)
    }

    fn apply_ack_in_candidate(
        candidate: &mut CoordinationState,
        ctx: &CallerContext,
        event_id: &str,
        delivery_seq: u64,
    ) -> Result<(), CoordError> {
        let dkey = (
            ctx.project_id.clone(),
            ctx.run_id.clone(),
            ctx.session_id.clone(),
            delivery_seq,
        );
        let Some(d) = candidate.deliveries.get_mut(&dkey) else {
            return Err(CoordError::policy_denied("unknown delivery sequence"));
        };
        if d.event_id.as_str() != event_id {
            return Err(CoordError::policy_denied(
                "event_id does not match delivery",
            ));
        }
        if d.state == DeliveryState::Pending {
            return Err(CoordError::new(
                CoordErrorCode::NotReady,
                false,
                "cannot acknowledge an unseen delivery",
            ));
        }
        if d.state == DeliveryState::Retired {
            return Err(CoordError::policy_denied("delivery has been retired"));
        }
        if d.issued_instance_id.as_deref() != Some(ctx.instance_id.as_str())
            || d.issued_generation != Some(ctx.generation)
        {
            return Err(CoordError::policy_denied(
                "delivery was issued to a different connection instance",
            ));
        }
        d.state = DeliveryState::Acked;

        let fkey = (
            ctx.project_id.clone(),
            ctx.run_id.clone(),
            ctx.session_id.clone(),
        );
        if let Some(frontier) = candidate.frontiers.get_mut(&fkey) {
            loop {
                let next = frontier.acked_through + 1;
                match candidate.deliveries.get(&(
                    fkey.0.clone(),
                    fkey.1.clone(),
                    fkey.2.clone(),
                    next,
                )) {
                    Some(item)
                        if matches!(item.state, DeliveryState::Acked | DeliveryState::Retired) =>
                    {
                        frontier.acked_through = next;
                    }
                    _ => break,
                }
            }
        }
        Ok(())
    }

    /// Validate an offer delivery for claim/decline.
    /// Allows the current authenticated generation of the same session to act on an
    /// already-ACKed active offer after reconnect while preserving strict validation
    /// for delivered-but-unACKed items and exact `(event, seq, task, offer, recipient, run)` binding (B-R1).
    #[allow(clippy::too_many_arguments)]
    fn validate_and_ack_offer_delivery_in_candidate(
        candidate: &mut CoordinationState,
        ctx: &CallerContext,
        event_id: &str,
        delivery_seq: u64,
        task_id: &str,
        offer_id: &str,
        now: ServerTime,
    ) -> Result<(), CoordError> {
        let dkey = (
            ctx.project_id.clone(),
            ctx.run_id.clone(),
            ctx.session_id.clone(),
            delivery_seq,
        );
        let Some(d) = candidate.deliveries.get_mut(&dkey) else {
            return Err(CoordError::policy_denied("unknown delivery sequence"));
        };
        if d.project_id != ctx.project_id
            || d.run_id != ctx.run_id
            || d.recipient_session_id != ctx.session_id
        {
            return Err(CoordError::policy_denied("delivery scope mismatch"));
        }
        if d.event_id.as_str() != event_id {
            return Err(CoordError::policy_denied(
                "event_id does not match delivery",
            ));
        }
        if d.kind != DeliveryEventKind::TaskOffer {
            return Err(CoordError::policy_denied("delivery is not a task offer"));
        }
        if d.task_id.as_str() != task_id
            || d.offer_id.as_ref().map(OfferId::as_str) != Some(offer_id)
        {
            return Err(CoordError::policy_denied(
                "offer delivery does not match task_id or offer_id",
            ));
        }
        if d.state == DeliveryState::Pending {
            return Err(CoordError::new(
                CoordErrorCode::NotReady,
                false,
                "cannot act on an unseen offer delivery",
            ));
        }
        // Expiry always wins before claim/decline proceeds, even if the 10ms sweep already retired the delivery.
        if d.offer_expires_at_mono_ms
            .is_some_and(|exp| now.mono_ms >= exp)
        {
            return Err(CoordError::new(
                CoordErrorCode::OfferExpired,
                false,
                "offer has expired",
            ));
        }
        if d.state == DeliveryState::Retired {
            return Err(CoordError::policy_denied("offer delivery has been retired"));
        }
        match d.state {
            DeliveryState::Delivered => {
                if d.issued_instance_id.as_deref() != Some(ctx.instance_id.as_str())
                    || d.issued_generation != Some(ctx.generation)
                {
                    return Err(CoordError::policy_denied(
                        "delivery was issued to a different connection instance",
                    ));
                }
                d.state = DeliveryState::Acked;
                let fkey = (
                    ctx.project_id.clone(),
                    ctx.run_id.clone(),
                    ctx.session_id.clone(),
                );
                if let Some(frontier) = candidate.frontiers.get_mut(&fkey) {
                    loop {
                        let next = frontier.acked_through + 1;
                        match candidate.deliveries.get(&(
                            fkey.0.clone(),
                            fkey.1.clone(),
                            fkey.2.clone(),
                            next,
                        )) {
                            Some(item)
                                if matches!(
                                    item.state,
                                    DeliveryState::Acked | DeliveryState::Retired
                                ) =>
                            {
                                frontier.acked_through = next;
                            }
                            _ => break,
                        }
                    }
                }
                Ok(())
            }
            DeliveryState::Acked => {
                // Already ACKed by this session; caller generation is already authenticated
                // by `authorize_caller`. Preserve original deadline, event, frontier, and revision.
                Ok(())
            }
            DeliveryState::Pending | DeliveryState::Retired => unreachable!(),
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn handle_offer_decline(
        &mut self,
        ctx: &CallerContext,
        request_id: &str,
        event_id: String,
        delivery_seq: u64,
        task_id: String,
        offer_id: String,
        expected_revision: u64,
        reason: Option<String>,
        now: ServerTime,
    ) -> Result<Value, CoordError> {
        let _ = self.authorize_caller(ctx, Some(ParticipantRole::Worker))?;
        let payload = json!({
            "event_id": event_id,
            "delivery_seq": delivery_seq,
            "task_id": task_id,
            "offer_id": offer_id,
            "expected_revision": expected_revision,
            "reason": reason
        });
        let digest = canonical_digest("offer_decline", &payload);
        if let Some(replayed) = self.check_receipt(
            AGENT_NS,
            &ctx.project_id,
            &ctx.run_id,
            ctx.session_id.as_str(),
            request_id,
            &digest,
        )? {
            return Ok(replayed);
        }

        let mut candidate = self.state.clone_snapshot();
        Self::validate_and_ack_offer_delivery_in_candidate(
            &mut candidate,
            ctx,
            &event_id,
            delivery_seq,
            &task_id,
            &offer_id,
            now,
        )?;

        let tid = TaskId::new(task_id);
        let oid = OfferId::new(offer_id);
        let env = CommandEnvelope {
            project_id: ctx.project_id.clone(),
            run_id: ctx.run_id.clone(),
            sender: ctx.session_id.clone(),
            request_id: RequestId::new(format!("core-dec-{}", oid.as_str())),
            command: TaskCommand::DeclineOffer {
                task_id: tid.clone(),
                offer_id: oid.clone(),
                expected_revision,
                reason,
            },
        };
        let outcome = candidate.engine.apply(env, now)?;
        for it in candidate.intents.values_mut() {
            if it.task_id == tid && it.offer_id.as_ref() == Some(&oid) {
                it.state = IntentState::Declined;
                it.updated_at_utc_ms = now.utc_ms;
            }
        }
        let rev = outcome.receipt.revision.unwrap_or(expected_revision + 1);
        let leader_wake = self.notify_leader_in_candidate(
            &mut candidate,
            &ctx.project_id,
            &ctx.run_id,
            outcome.events.first().map(|e| e.seq),
            DeliveryEventKind::OfferDeclined,
            tid.clone(),
            rev,
            Some(oid),
            None,
            None,
            "worker declined offer".to_owned(),
            now,
        );
        let resp = json!({
            "task_id": tid.as_str(),
            "state": "queued",
            "revision": rev,
            "replayed": false
        });
        Self::record_receipt(
            &mut candidate,
            AGENT_NS,
            &ctx.project_id,
            &ctx.run_id,
            ctx.session_id.as_str(),
            request_id,
            digest,
            &resp,
            now,
        );
        self.commit(candidate)?;
        self.wake_if_present(leader_wake, now);
        self.try_dispatch_pending_for_waiting_workers(&ctx.project_id, &ctx.run_id, now);
        Ok(resp)
    }

    #[allow(clippy::too_many_arguments)]
    fn handle_task_claim(
        &mut self,
        ctx: &CallerContext,
        request_id: &str,
        event_id: String,
        delivery_seq: u64,
        task_id: String,
        offer_id: String,
        expected_revision: u64,
        now: ServerTime,
    ) -> Result<Value, CoordError> {
        let _ = self.authorize_caller(ctx, Some(ParticipantRole::Worker))?;
        let payload = json!({
            "event_id": event_id,
            "delivery_seq": delivery_seq,
            "task_id": task_id,
            "offer_id": offer_id,
            "expected_revision": expected_revision
        });
        let digest = canonical_digest("task_claim", &payload);
        if let Some(replayed) = self.check_receipt(
            AGENT_NS,
            &ctx.project_id,
            &ctx.run_id,
            ctx.session_id.as_str(),
            request_id,
            &digest,
        )? {
            return Ok(replayed);
        }

        let mut candidate = self.state.clone_snapshot();
        Self::validate_and_ack_offer_delivery_in_candidate(
            &mut candidate,
            ctx,
            &event_id,
            delivery_seq,
            &task_id,
            &offer_id,
            now,
        )?;

        let tid = TaskId::new(task_id);
        let oid = OfferId::new(offer_id);
        let attempt_id = AttemptId::new(format!("att-{}", candidate.meta.next_attempt_num));
        candidate.meta.next_attempt_num += 1;
        let env = CommandEnvelope {
            project_id: ctx.project_id.clone(),
            run_id: ctx.run_id.clone(),
            sender: ctx.session_id.clone(),
            request_id: RequestId::new(format!("core-claim-{}", attempt_id.as_str())),
            command: TaskCommand::ClaimTask {
                task_id: tid.clone(),
                offer_id: oid.clone(),
                expected_revision,
                attempt_id: attempt_id.clone(),
            },
        };
        let outcome = candidate.engine.apply(env, now)?;
        for it in candidate.intents.values_mut() {
            if it.task_id == tid && it.offer_id.as_ref() == Some(&oid) {
                it.state = IntentState::Claimed;
                it.updated_at_utc_ms = now.utc_ms;
            }
        }
        let rev = outcome.receipt.revision.unwrap_or(expected_revision + 1);
        let epoch = outcome.receipt.epoch.unwrap_or(1);
        candidate.attempt_bindings.insert(
            attempt_id.clone(),
            AttemptBinding {
                attempt_id: attempt_id.clone(),
                project_id: ctx.project_id.clone(),
                run_id: ctx.run_id.clone(),
                task_id: tid.clone(),
                session_id: ctx.session_id.clone(),
                instance_id: ctx.instance_id.clone(),
                generation: ctx.generation,
                epoch,
                created_at_utc_ms: now.utc_ms,
            },
        );
        let task_ref = candidate.engine.task(&tid).expect("claimed task exists");
        let packet = build_continuation_packet(&candidate, task_ref);
        let leader_wake = self.notify_leader_in_candidate(
            &mut candidate,
            &ctx.project_id,
            &ctx.run_id,
            outcome.events.first().map(|e| e.seq),
            DeliveryEventKind::TaskClaimed,
            tid.clone(),
            rev,
            Some(oid),
            Some(attempt_id.clone()),
            Some(epoch),
            "worker claimed task".to_owned(),
            now,
        );
        let resp = json!({
            "task_id": tid.as_str(),
            "attempt_id": attempt_id.as_str(),
            "epoch": epoch,
            "revision": rev,
            "lease_expires_at_utc_ms": outcome.receipt.lease_expires_at_utc_ms,
            "file_access": "client_permissions",
            "files_captured": false,
            "packet": packet,
            "replayed": false
        });
        Self::record_receipt(
            &mut candidate,
            AGENT_NS,
            &ctx.project_id,
            &ctx.run_id,
            ctx.session_id.as_str(),
            request_id,
            digest,
            &resp,
            now,
        );
        self.commit(candidate)?;
        self.wake_if_present(leader_wake, now);
        Ok(resp)
    }

    fn verify_attempt_binding(
        &self,
        ctx: &CallerContext,
        task_id: &TaskId,
        attempt_id: &AttemptId,
    ) -> Result<(), CoordError> {
        let Some(task) = self.state.engine.task(task_id) else {
            return Err(CoordError::policy_denied("access denied"));
        };
        if task.run_id != ctx.run_id {
            return Err(CoordError::policy_denied("access denied"));
        }
        let Some(binding) = self.state.attempt_bindings.get(attempt_id) else {
            if let Some(att) = self.state.engine.attempt(attempt_id)
                && (att.task_id != *task_id || att.session_id != ctx.session_id)
            {
                return Err(CoordError::policy_denied("access denied"));
            }
            return Err(CoordError::new(
                CoordErrorCode::StaleOwner,
                false,
                "attempt has no active connection binding",
            ));
        };
        if binding.project_id != ctx.project_id
            || binding.run_id != ctx.run_id
            || binding.task_id != *task_id
            || binding.session_id != ctx.session_id
        {
            return Err(CoordError::policy_denied("access denied"));
        }
        if binding.instance_id != ctx.instance_id || binding.generation != ctx.generation {
            return Err(CoordError::new(
                CoordErrorCode::StaleOwner,
                false,
                "attempt is bound to a different connection instance",
            ));
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn commit_lease_expiry_transition(
        &mut self,
        mut candidate: CoordinationState,
        project_id: &ProjectId,
        run_id: &RunId,
        task_id: &TaskId,
        error: CoreError,
        events: Vec<batonloom_core::DomainEvent>,
        now: ServerTime,
    ) -> CoordError {
        let mut leader_wake = None;
        if let Some(ev) = events.first() {
            let rev = ev.revision.unwrap_or(0);
            leader_wake = self.notify_leader_in_candidate(
                &mut candidate,
                project_id,
                run_id,
                Some(ev.seq),
                DeliveryEventKind::LeaseRecovered,
                task_id.clone(),
                rev,
                None,
                None,
                ev.epoch,
                "lease expired; task moved to recovering".to_owned(),
                now,
            );
        }
        if self.commit(candidate).is_err() {
            return CoordError::storage_unavailable("failed to commit lease expiry transition");
        }
        self.wake_if_present(leader_wake, now);
        self.try_dispatch_pending_for_waiting_workers(project_id, run_id, now);
        CoordError::from(error)
    }

    fn handle_task_renew(
        &mut self,
        ctx: &CallerContext,
        task_id: String,
        attempt_id: String,
        epoch: u64,
        now: ServerTime,
    ) -> Result<Value, CoordError> {
        let _ = self.authorize_caller(ctx, Some(ParticipantRole::Worker))?;
        let tid = TaskId::new(task_id);
        let aid = AttemptId::new(attempt_id);
        self.verify_attempt_binding(ctx, &tid, &aid)?;

        let mut candidate = self.state.clone_snapshot();
        match candidate.engine.renew_lease_direct(
            &ctx.project_id,
            &ctx.run_id,
            &ctx.session_id,
            &tid,
            &aid,
            epoch,
            now,
        ) {
            ApplyDecision::Accepted(outcome) => {
                // Technical renewal: no revision bump, no event, no last_contact update, no receipt bloat.
                self.commit(candidate)?;
                Ok(json!({
                    "task_id": tid.as_str(),
                    "attempt_id": aid.as_str(),
                    "epoch": outcome.receipt.epoch.unwrap_or(epoch),
                    "revision": outcome.receipt.revision.unwrap_or(0),
                    "lease_expires_at_utc_ms": outcome.receipt.lease_expires_at_utc_ms,
                    "renewed": true
                }))
            }
            ApplyDecision::RejectedWithTransition { error, events } => Err(self
                .commit_lease_expiry_transition(
                    candidate,
                    &ctx.project_id,
                    &ctx.run_id,
                    &tid,
                    error,
                    events,
                    now,
                )),
            ApplyDecision::Rejected(error) => Err(CoordError::from(error)),
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn handle_task_checkpoint(
        &mut self,
        ctx: &CallerContext,
        request_id: &str,
        task_id: String,
        attempt_id: String,
        epoch: u64,
        expected_revision: u64,
        input: CheckpointInput,
        now: ServerTime,
    ) -> Result<Value, CoordError> {
        let _ = self.authorize_caller(ctx, Some(ParticipantRole::Worker))?;
        if input.summary.trim().is_empty() {
            return Err(CoordError::invalid_input(
                "checkpoint summary must not be empty",
            ));
        }
        let mut check_records = Vec::with_capacity(input.checks.len());
        for c in &input.checks {
            if c.name.trim().is_empty() {
                return Err(CoordError::invalid_input(
                    "checkpoint check name must not be empty",
                ));
            }
            check_records.push(CheckpointCheckRecord {
                name: c.name.clone(),
                status: c.status,
                note: c.note.clone(),
                self_reported: true,
            });
        }
        let input_size = serde_json::to_vec(&input)
            .map_err(|_| CoordError::invalid_input("invalid checkpoint payload"))?
            .len();
        if input_size > MAX_CHECKPOINT_BYTES {
            return Err(CoordError::invalid_input(format!(
                "checkpoint exceeds {MAX_CHECKPOINT_BYTES} byte UTF-8 limit"
            )));
        }

        let payload = json!({
            "task_id": task_id,
            "attempt_id": attempt_id,
            "epoch": epoch,
            "expected_revision": expected_revision,
            "summary": input.summary,
            "done": input.done,
            "pending": input.pending,
            "decisions": input.decisions,
            "next": input.next,
            "checks": input.checks,
            "risks": input.risks
        });
        let digest = canonical_digest("task_checkpoint", &payload);
        if let Some(replayed) = self.check_receipt(
            AGENT_NS,
            &ctx.project_id,
            &ctx.run_id,
            ctx.session_id.as_str(),
            request_id,
            &digest,
        )? {
            return Ok(replayed);
        }

        let tid = TaskId::new(task_id);
        let aid = AttemptId::new(attempt_id);
        self.verify_attempt_binding(ctx, &tid, &aid)?;

        let mut candidate = self.state.clone_snapshot();
        let cp_seq = candidate.meta.next_checkpoint_num;
        let checkpoint_id = format!("chk-{cp_seq}");
        candidate.meta.next_checkpoint_num += 1;
        let snap_num = candidate.meta.next_snapshot_num;
        let snapshot_id = SnapshotId::new(format!("snap-{snap_num}"));
        candidate.meta.next_snapshot_num += 1;

        let env = CommandEnvelope {
            project_id: ctx.project_id.clone(),
            run_id: ctx.run_id.clone(),
            sender: ctx.session_id.clone(),
            request_id: RequestId::new(format!("core-cp-{checkpoint_id}")),
            command: TaskCommand::SaveCheckpoint {
                task_id: tid.clone(),
                attempt_id: aid.clone(),
                epoch,
                expected_revision,
                snapshot_id: snapshot_id.clone(),
                summary: input.summary.clone(),
                snapshot_kind: SnapshotRefKind::RecordOnly,
            },
        };
        match candidate.engine.apply_decision(env, now) {
            ApplyDecision::Accepted(outcome) => {
                let rev = outcome.receipt.revision.unwrap_or(expected_revision + 1);
                let cp_record = TaskCheckpointRecord {
                    checkpoint_id: checkpoint_id.clone(),
                    snapshot_id: snapshot_id.clone(),
                    snapshot_kind: SnapshotRefKind::RecordOnly,
                    files_captured: false,
                    project_id: ctx.project_id.clone(),
                    run_id: ctx.run_id.clone(),
                    task_id: tid.clone(),
                    attempt_id: aid.clone(),
                    session_id: ctx.session_id.clone(),
                    epoch,
                    seq: cp_seq,
                    summary: input.summary,
                    done: input.done,
                    pending: input.pending,
                    decisions: input.decisions,
                    next: input.next,
                    checks: check_records,
                    risks: input.risks,
                    created_at_utc_ms: now.utc_ms,
                };
                candidate
                    .checkpoints
                    .insert(checkpoint_id.clone(), cp_record);
                let resp = json!({
                    "task_id": tid.as_str(),
                    "attempt_id": aid.as_str(),
                    "epoch": epoch,
                    "revision": rev,
                    "checkpoint_id": checkpoint_id,
                    "snapshot_id": snapshot_id.as_str(),
                    "snapshot_kind": "record_only",
                    "files_captured": false,
                    "checks_self_reported": true,
                    "replayed": false
                });
                Self::record_receipt(
                    &mut candidate,
                    AGENT_NS,
                    &ctx.project_id,
                    &ctx.run_id,
                    ctx.session_id.as_str(),
                    request_id,
                    digest,
                    &resp,
                    now,
                );
                self.commit(candidate)?;
                Ok(resp)
            }
            ApplyDecision::RejectedWithTransition { error, events } => Err(self
                .commit_lease_expiry_transition(
                    candidate,
                    &ctx.project_id,
                    &ctx.run_id,
                    &tid,
                    error,
                    events,
                    now,
                )),
            ApplyDecision::Rejected(error) => Err(CoordError::from(error)),
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn handle_task_submit(
        &mut self,
        ctx: &CallerContext,
        request_id: &str,
        task_id: String,
        attempt_id: String,
        epoch: u64,
        expected_revision: u64,
        checkpoint_id: String,
        result: String,
        now: ServerTime,
    ) -> Result<Value, CoordError> {
        let _ = self.authorize_caller(ctx, Some(ParticipantRole::Worker))?;
        if result.trim().is_empty() {
            return Err(CoordError::invalid_input("submit result must not be empty"));
        }
        if result.len() > MAX_SUBMIT_RESULT_BYTES {
            return Err(CoordError::invalid_input(format!(
                "submit result exceeds {MAX_SUBMIT_RESULT_BYTES} byte UTF-8 limit"
            )));
        }

        let payload = json!({
            "task_id": task_id,
            "attempt_id": attempt_id,
            "epoch": epoch,
            "expected_revision": expected_revision,
            "checkpoint_id": checkpoint_id,
            "result": result
        });
        let digest = canonical_digest("task_submit", &payload);
        if let Some(replayed) = self.check_receipt(
            AGENT_NS,
            &ctx.project_id,
            &ctx.run_id,
            ctx.session_id.as_str(),
            request_id,
            &digest,
        )? {
            return Ok(replayed);
        }

        let tid = TaskId::new(task_id);
        let aid = AttemptId::new(attempt_id);
        self.verify_attempt_binding(ctx, &tid, &aid)?;

        // Check lease expiry BEFORE missing-checkpoint rejection so overdue leases always transition to recovering.
        if let Some(t) = self.state.engine.task(&tid)
            && t.state == TaskState::Running
            && t.owner_session_id.as_ref() == Some(&ctx.session_id)
            && t.active_attempt_id.as_ref() == Some(&aid)
            && t.epoch == epoch
            && t.lease_expires_at
                .is_some_and(|exp| now.mono_ms >= exp.mono_ms)
        {
            let mut candidate = self.state.clone_snapshot();
            let env = CommandEnvelope {
                project_id: ctx.project_id.clone(),
                run_id: ctx.run_id.clone(),
                sender: ctx.session_id.clone(),
                request_id: RequestId::new(format!("core-sub-exp-{}", aid.as_str())),
                command: TaskCommand::SubmitTask {
                    task_id: tid.clone(),
                    attempt_id: aid.clone(),
                    epoch,
                    expected_revision,
                    snapshot_id: SnapshotId::new("expired"),
                },
            };
            if let ApplyDecision::RejectedWithTransition { error, events } =
                candidate.engine.apply_decision(env, now)
            {
                return Err(self.commit_lease_expiry_transition(
                    candidate,
                    &ctx.project_id,
                    &ctx.run_id,
                    &tid,
                    error,
                    events,
                    now,
                ));
            }
        }

        let Some(cp) = self.state.checkpoints.get(&checkpoint_id).cloned() else {
            return Err(CoordError::new(
                CoordErrorCode::SnapshotMissing,
                false,
                "checkpoint_id not found",
            ));
        };
        if cp.project_id != ctx.project_id
            || cp.run_id != ctx.run_id
            || cp.task_id != tid
            || cp.attempt_id != aid
            || cp.session_id != ctx.session_id
        {
            return Err(CoordError::policy_denied(
                "checkpoint belongs to another task or attempt",
            ));
        }

        // Reserve leader delivery slot (including terminal_delivery_reserve) before mutating task state.
        let leader_sid = self
            .state
            .engine
            .run(&ctx.run_id)
            .and_then(|r| r.leader_session_id.clone())
            .ok_or_else(|| CoordError::new(CoordErrorCode::NotReady, false, "run has no leader"))?;
        let leader_unacked = self
            .state
            .deliveries
            .values()
            .filter(|d| {
                d.project_id == ctx.project_id
                    && d.run_id == ctx.run_id
                    && d.recipient_session_id == leader_sid
                    && matches!(d.state, DeliveryState::Pending | DeliveryState::Delivered)
            })
            .count();
        if leader_unacked >= self.config.max_unacked_deliveries {
            return Err(CoordError::new(
                CoordErrorCode::Backpressure,
                true,
                "leader delivery queue is full",
            ));
        }

        let mut candidate = self.state.clone_snapshot();
        let submission_id = format!("sub-{}", candidate.meta.next_submission_num);
        candidate.meta.next_submission_num += 1;

        let env = CommandEnvelope {
            project_id: ctx.project_id.clone(),
            run_id: ctx.run_id.clone(),
            sender: ctx.session_id.clone(),
            request_id: RequestId::new(format!("core-sub-{submission_id}")),
            command: TaskCommand::SubmitTask {
                task_id: tid.clone(),
                attempt_id: aid.clone(),
                epoch,
                expected_revision,
                snapshot_id: cp.snapshot_id.clone(),
            },
        };
        match candidate.engine.apply_decision(env, now) {
            ApplyDecision::Accepted(outcome) => {
                let rev = outcome.receipt.revision.unwrap_or(expected_revision + 1);
                candidate.submissions.insert(
                    submission_id.clone(),
                    TaskSubmissionRecord {
                        submission_id: submission_id.clone(),
                        project_id: ctx.project_id.clone(),
                        run_id: ctx.run_id.clone(),
                        task_id: tid.clone(),
                        attempt_id: aid.clone(),
                        session_id: ctx.session_id.clone(),
                        epoch,
                        checkpoint_id: cp.checkpoint_id.clone(),
                        snapshot_id: cp.snapshot_id.clone(),
                        snapshot_kind: SnapshotRefKind::RecordOnly,
                        files_captured: false,
                        result_text: result,
                        verdict: None,
                        review_notes: None,
                        reviewed_at_utc_ms: None,
                        created_at_utc_ms: now.utc_ms,
                    },
                );
                let leader_wake = self.notify_leader_rich_in_candidate(
                    &mut candidate,
                    &ctx.project_id,
                    &ctx.run_id,
                    outcome.events.first().map(|e| e.seq),
                    DeliveryEventKind::TaskSubmitted,
                    tid.clone(),
                    rev,
                    None,
                    Some(aid.clone()),
                    Some(epoch),
                    Some(cp.checkpoint_id.clone()),
                    Some(submission_id.clone()),
                    Some(cp.snapshot_id.clone()),
                    None,
                    Some(false),
                    "worker submitted checkpoint for review".to_owned(),
                    now,
                );
                let resp = json!({
                    "task_id": tid.as_str(),
                    "attempt_id": aid.as_str(),
                    "submission_id": submission_id,
                    "checkpoint_id": cp.checkpoint_id,
                    "snapshot_id": cp.snapshot_id.as_str(),
                    "snapshot_kind": "record_only",
                    "files_captured": false,
                    "state": "review",
                    "revision": rev,
                    "epoch": epoch,
                    "replayed": false
                });
                Self::record_receipt(
                    &mut candidate,
                    AGENT_NS,
                    &ctx.project_id,
                    &ctx.run_id,
                    ctx.session_id.as_str(),
                    request_id,
                    digest,
                    &resp,
                    now,
                );
                self.commit(candidate)?;
                self.wake_if_present(leader_wake, now);
                self.try_dispatch_pending_for_waiting_workers(&ctx.project_id, &ctx.run_id, now);
                Ok(resp)
            }
            ApplyDecision::RejectedWithTransition { error, events } => Err(self
                .commit_lease_expiry_transition(
                    candidate,
                    &ctx.project_id,
                    &ctx.run_id,
                    &tid,
                    error,
                    events,
                    now,
                )),
            ApplyDecision::Rejected(error) => Err(CoordError::from(error)),
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn handle_task_review(
        &mut self,
        ctx: &CallerContext,
        request_id: &str,
        leader_epoch: u64,
        task_id: String,
        expected_revision: u64,
        submission_id: Option<String>,
        snapshot_id: Option<String>,
        verdict: ReviewVerdict,
        notes: Option<String>,
        now: ServerTime,
    ) -> Result<Value, CoordError> {
        let _ = self.authorize_caller(ctx, Some(ParticipantRole::Leader))?;
        if submission_id.is_none() && snapshot_id.is_none() {
            return Err(CoordError::invalid_input(
                "review requires submission_id or snapshot_id",
            ));
        }
        if let Some(ref n) = notes
            && n.len() > MAX_REVIEW_NOTES_BYTES
        {
            return Err(CoordError::invalid_input(format!(
                "review notes exceed {MAX_REVIEW_NOTES_BYTES} byte UTF-8 limit"
            )));
        }
        if verdict == ReviewVerdict::Reject && notes.as_deref().is_none_or(|s| s.trim().is_empty())
        {
            return Err(CoordError::invalid_input(
                "review notes are required when rejecting a submission",
            ));
        }

        let payload = json!({
            "leader_epoch": leader_epoch,
            "task_id": task_id,
            "expected_revision": expected_revision,
            "submission_id": submission_id,
            "snapshot_id": snapshot_id,
            "verdict": verdict,
            "notes": notes
        });
        let digest = canonical_digest("task_review", &payload);
        if let Some(replayed) = self.check_receipt(
            AGENT_NS,
            &ctx.project_id,
            &ctx.run_id,
            ctx.session_id.as_str(),
            request_id,
            &digest,
        )? {
            return Ok(replayed);
        }

        let tid = TaskId::new(task_id);
        let task = self
            .state
            .engine
            .task(&tid)
            .ok_or_else(|| CoordError::policy_denied("access denied"))?;
        if task.run_id != ctx.run_id {
            return Err(CoordError::policy_denied("access denied"));
        }
        if task.state == TaskState::Done || task.accepted_attempt_id.is_some() {
            return Err(CoordError::new(
                CoordErrorCode::AlreadyAccepted,
                false,
                "task already has an accepted result",
            ));
        }
        if task.state != TaskState::Review {
            return Err(CoordError::new(
                CoordErrorCode::VersionConflict,
                false,
                "task is not in review state",
            ));
        }
        let Some(ref submitted_attempt_id) = task.submitted_attempt_id else {
            return Err(CoordError::new(
                CoordErrorCode::NotReady,
                false,
                "no submitted attempt found",
            ));
        };
        let Some(sub) = self
            .state
            .submissions
            .values()
            .find(|s| s.task_id == tid && s.attempt_id == *submitted_attempt_id)
            .cloned()
        else {
            return Err(CoordError::new(
                CoordErrorCode::SnapshotMissing,
                false,
                "submitted record not found",
            ));
        };
        if let Some(ref sid) = submission_id
            && sub.submission_id != *sid
        {
            return Err(CoordError::new(
                CoordErrorCode::SnapshotMissing,
                false,
                "submission_id does not match current submission",
            ));
        }
        if let Some(ref snap) = snapshot_id
            && sub.snapshot_id.as_str() != snap.as_str()
        {
            return Err(CoordError::new(
                CoordErrorCode::SnapshotMissing,
                false,
                "snapshot_id does not match current submission",
            ));
        }

        // Reserve worker delivery slot (including terminal_delivery_reserve) before mutating task state.
        let worker_unacked = self
            .state
            .deliveries
            .values()
            .filter(|d| {
                d.project_id == ctx.project_id
                    && d.run_id == ctx.run_id
                    && d.recipient_session_id == sub.session_id
                    && matches!(d.state, DeliveryState::Pending | DeliveryState::Delivered)
            })
            .count();
        if worker_unacked >= self.config.max_unacked_deliveries {
            return Err(CoordError::new(
                CoordErrorCode::Backpressure,
                true,
                "worker delivery queue is full",
            ));
        }

        let mut candidate = self.state.clone_snapshot();
        let env = CommandEnvelope {
            project_id: ctx.project_id.clone(),
            run_id: ctx.run_id.clone(),
            sender: ctx.session_id.clone(),
            request_id: RequestId::new(format!(
                "core-rev-{}-{}",
                sub.submission_id, expected_revision
            )),
            command: TaskCommand::ReviewTask {
                task_id: tid.clone(),
                leader_epoch,
                expected_revision,
                snapshot_id: sub.snapshot_id.clone(),
                verdict,
                notes: notes.clone(),
            },
        };
        let outcome = candidate.engine.apply(env, now)?;
        let rev = outcome.receipt.revision.unwrap_or(expected_revision + 1);
        let new_epoch = outcome.receipt.epoch.unwrap_or(task.epoch + 1);
        let new_state = match verdict {
            ReviewVerdict::Approve => "done",
            ReviewVerdict::Reject => "queued",
        };
        let (ev_kind, safe_summary) = match verdict {
            ReviewVerdict::Approve => (
                DeliveryEventKind::TaskAccepted,
                "leader approved task submission",
            ),
            ReviewVerdict::Reject => (
                DeliveryEventKind::TaskRejected,
                "leader rejected task submission",
            ),
        };
        if let Some(sub_mut) = candidate.submissions.get_mut(&sub.submission_id) {
            sub_mut.verdict = Some(verdict);
            sub_mut.review_notes = notes;
            sub_mut.reviewed_at_utc_ms = Some(now.utc_ms);
        }

        let wkey = (
            ctx.project_id.clone(),
            ctx.run_id.clone(),
            sub.session_id.clone(),
        );
        let mut ev = candidate.push_delivery_rich(
            ctx.project_id.clone(),
            ctx.run_id.clone(),
            sub.session_id.clone(),
            outcome.events.first().map(|e| e.seq),
            ev_kind,
            tid.clone(),
            rev,
            None,
            None,
            None,
            Some(sub.attempt_id.clone()),
            Some(new_epoch),
            Some(sub.checkpoint_id.clone()),
            Some(sub.submission_id.clone()),
            Some(sub.snapshot_id.clone()),
            Some(verdict),
            Some(false),
            safe_summary.to_owned(),
            now,
        );
        let mut wake_worker = None;
        if let Some(w) = self.waiters.get(&wkey) {
            if let Some(d) = candidate.deliveries.get_mut(&(
                ev.project_id.clone(),
                ev.run_id.clone(),
                ev.recipient_session_id.clone(),
                ev.delivery_seq,
            )) {
                d.state = DeliveryState::Delivered;
                d.issued_instance_id = Some(w.key.instance_id.clone());
                d.issued_generation = Some(w.key.generation);
                ev = d.clone();
            }
            wake_worker = Some((wkey, ev));
        }
        let resp = json!({
            "task_id": tid.as_str(),
            "attempt_id": sub.attempt_id.as_str(),
            "submission_id": sub.submission_id,
            "checkpoint_id": sub.checkpoint_id,
            "snapshot_id": sub.snapshot_id.as_str(),
            "verdict": verdict,
            "state": new_state,
            "revision": rev,
            "epoch": new_epoch,
            "files_captured": false,
            "replayed": false
        });
        Self::record_receipt(
            &mut candidate,
            AGENT_NS,
            &ctx.project_id,
            &ctx.run_id,
            ctx.session_id.as_str(),
            request_id,
            digest,
            &resp,
            now,
        );
        self.commit(candidate)?;
        self.wake_if_present(wake_worker, now);
        self.try_dispatch_pending_for_waiting_workers(&ctx.project_id, &ctx.run_id, now);
        Ok(resp)
    }

    #[allow(clippy::too_many_arguments)]
    fn handle_task_cancel(
        &mut self,
        ctx: &CallerContext,
        request_id: &str,
        leader_epoch: u64,
        task_id: String,
        expected_revision: u64,
        reason: String,
        now: ServerTime,
    ) -> Result<Value, CoordError> {
        let _ = self.authorize_caller(ctx, Some(ParticipantRole::Leader))?;
        let payload = json!({
            "leader_epoch": leader_epoch,
            "task_id": task_id,
            "expected_revision": expected_revision,
            "reason": reason
        });
        let digest = canonical_digest("task_cancel", &payload);
        if let Some(replayed) = self.check_receipt(
            AGENT_NS,
            &ctx.project_id,
            &ctx.run_id,
            ctx.session_id.as_str(),
            request_id,
            &digest,
        )? {
            return Ok(replayed);
        }

        let mut candidate = self.state.clone_snapshot();
        let tid = TaskId::new(task_id);
        let impacted_worker = candidate
            .intents
            .values()
            .find(|i| {
                i.task_id == tid && matches!(i.state, IntentState::Pending | IntentState::Offered)
            })
            .map(|i| i.target_session_id.clone())
            .or_else(|| {
                candidate
                    .engine
                    .task(&tid)
                    .and_then(|t| t.owner_session_id.clone())
            });

        let env = CommandEnvelope {
            project_id: ctx.project_id.clone(),
            run_id: ctx.run_id.clone(),
            sender: ctx.session_id.clone(),
            request_id: RequestId::new(format!(
                "core-cancel-{}-{}",
                tid.as_str(),
                expected_revision
            )),
            command: TaskCommand::CancelTask {
                task_id: tid.clone(),
                leader_epoch,
                expected_revision,
                reason,
            },
        };
        let outcome = candidate.engine.apply(env, now)?;
        for it in candidate.intents.values_mut() {
            if it.task_id == tid && matches!(it.state, IntentState::Pending | IntentState::Offered)
            {
                it.state = IntentState::Cancelled;
                it.offer_id = None;
                it.updated_at_utc_ms = now.utc_ms;
            }
        }
        for d in candidate.deliveries.values_mut() {
            if d.run_id == ctx.run_id
                && d.task_id == tid
                && d.kind == DeliveryEventKind::TaskOffer
                && d.state != DeliveryState::Retired
            {
                d.state = DeliveryState::Retired;
            }
        }
        let rev = outcome.receipt.revision.unwrap_or(expected_revision + 1);
        let epoch = outcome.receipt.epoch;
        let mut wake_worker = None;
        if let Some(worker_sid) = impacted_worker {
            let wkey = (
                ctx.project_id.clone(),
                ctx.run_id.clone(),
                worker_sid.clone(),
            );
            let mut ev = candidate.push_delivery(
                ctx.project_id.clone(),
                ctx.run_id.clone(),
                worker_sid,
                outcome.events.first().map(|e| e.seq),
                DeliveryEventKind::TaskCancelled,
                tid.clone(),
                rev,
                None,
                None,
                None,
                None,
                epoch,
                "task cancelled by leader".to_owned(),
                now,
            );
            if let Some(w) = self.waiters.get(&wkey) {
                if let Some(d) = candidate.deliveries.get_mut(&(
                    ev.project_id.clone(),
                    ev.run_id.clone(),
                    ev.recipient_session_id.clone(),
                    ev.delivery_seq,
                )) {
                    d.state = DeliveryState::Delivered;
                    d.issued_instance_id = Some(w.key.instance_id.clone());
                    d.issued_generation = Some(w.key.generation);
                    ev = d.clone();
                }
                wake_worker = Some((wkey, ev));
            }
        }
        let resp = json!({
            "task_id": tid.as_str(),
            "state": "cancelled",
            "revision": rev,
            "replayed": false
        });
        Self::record_receipt(
            &mut candidate,
            AGENT_NS,
            &ctx.project_id,
            &ctx.run_id,
            ctx.session_id.as_str(),
            request_id,
            digest,
            &resp,
            now,
        );
        self.commit(candidate)?;
        self.wake_if_present(wake_worker, now);
        self.try_dispatch_pending_for_waiting_workers(&ctx.project_id, &ctx.run_id, now);
        Ok(resp)
    }

    /// Checks shared by both steps. Returns the leader epoch and the task state.
    fn check_handoff(&self, req: &HandoffRequest) -> Result<(u64, TaskState), CoordError> {
        let conflict = |msg: String| CoordError::new(CoordErrorCode::Conflict, false, msg);
        let run = self
            .state
            .engine
            .run(&req.run_id)
            .filter(|r| r.project_id == req.project_id)
            .ok_or_else(|| CoordError::not_found("run not found"))?;
        let leader = run
            .leader_session_id
            .as_ref()
            .and_then(|sid| {
                self.state.memberships.get(&(
                    req.project_id.clone(),
                    req.run_id.clone(),
                    sid.clone(),
                ))
            })
            .ok_or_else(|| conflict("the run has no leader".to_owned()))?;
        if !leader.allowed_targets.contains(&req.target) {
            return Err(CoordError::policy_denied(
                "the run does not allow assigning tasks to this participant",
            ));
        }
        let task = self
            .state
            .engine
            .task(&req.task_id)
            .filter(|t| t.run_id == req.run_id)
            .ok_or_else(|| CoordError::not_found("task not found"))?;
        let latest = self
            .state
            .engine
            .attempts()
            .filter(|a| a.task_id == req.task_id)
            .max_by_key(|a| a.epoch);
        if latest.is_none_or(|a| a.id != req.attempt_id) {
            return Err(conflict(
                "another participant worked on this task after this session".to_owned(),
            ));
        }
        let assigned = self.state.intents.values().any(|i| {
            i.task_id == req.task_id
                && matches!(i.state, IntentState::Pending | IntentState::Offered)
        });
        if assigned
            || !matches!(
                task.state,
                TaskState::Running | TaskState::Recovering | TaskState::Queued
            )
        {
            return Err(conflict(format!(
                "the task cannot be handed off: it is {}",
                if assigned {
                    "already assigned".to_owned()
                } else {
                    format!("{:?}", task.state).to_lowercase()
                }
            )));
        }
        let ctx = CallerContext {
            project_id: req.project_id.clone(),
            run_id: req.run_id.clone(),
            session_id: leader.session_id.clone(),
            instance_id: String::new(),
            generation: 0,
            role: ParticipantRole::Leader,
        };
        self.check_assignment_delivery_capacity(&ctx, &req.target)?;
        Ok((run.leader_epoch, task.state))
    }

    fn handle_handoff_revoke(
        &mut self,
        req: &HandoffRequest,
        now: ServerTime,
    ) -> Result<Value, CoordError> {
        let (_, state) = self.check_handoff(req)?;
        if state != TaskState::Running {
            return Ok(
                json!({ "task_id": req.task_id.as_str(), "state": format!("{state:?}").to_lowercase() }),
            );
        }
        let mut candidate = self.state.clone_snapshot();
        let ev = candidate
            .engine
            .revoke_for_handoff(&req.run_id, &req.task_id, now)?;
        let wake = self.notify_leader_in_candidate(
            &mut candidate,
            &req.project_id,
            &req.run_id,
            Some(ev.seq),
            DeliveryEventKind::LeaseRecovered,
            req.task_id.clone(),
            ev.revision.unwrap_or(0),
            None,
            None,
            ev.epoch,
            "the operator stopped the attempt to hand the task off".to_owned(),
            now,
        );
        self.commit(candidate)?;
        self.wake_if_present(wake, now);
        self.try_dispatch_pending_for_waiting_workers(&req.project_id, &req.run_id, now);
        Ok(json!({
            "task_id": req.task_id.as_str(),
            "state": "recovering",
        }))
    }

    fn handle_handoff_offer(
        &mut self,
        req: &HandoffRequest,
        reason: String,
        handoff: Value,
        now: ServerTime,
    ) -> Result<Value, CoordError> {
        let (leader_epoch, state) = self.check_handoff(req)?;
        if state == TaskState::Running {
            return Err(CoordError::new(
                CoordErrorCode::Conflict,
                false,
                "the previous attempt still owns the task",
            ));
        }
        let mut candidate = self.state.clone_snapshot();
        if state == TaskState::Recovering {
            candidate
                .engine
                .requeue_for_handoff(&req.run_id, &req.task_id, reason.clone(), now)?;
        }
        let revision = candidate
            .engine
            .task(&req.task_id)
            .map_or(0, |t| t.revision);
        let enqueue_seq = candidate.meta.next_intent_num;
        candidate.meta.next_intent_num += 1;
        let intent_id = format!("intent-{enqueue_seq}");
        candidate.intents.insert(
            intent_id.clone(),
            PinnedIntent {
                intent_id: intent_id.clone(),
                project_id: req.project_id.clone(),
                run_id: req.run_id.clone(),
                task_id: req.task_id.clone(),
                target_session_id: req.target.clone(),
                expected_revision: revision,
                leader_epoch,
                state: IntentState::Pending,
                offer_id: None,
                reason: Some(reason),
                enqueue_seq,
                handoff: Some(handoff),
                created_at_utc_ms: now.utc_ms,
                updated_at_utc_ms: now.utc_ms,
            },
        );
        self.commit(candidate)?;
        self.try_dispatch_pending_for_waiting_workers(&req.project_id, &req.run_id, now);
        Ok(json!({
            "task_id": req.task_id.as_str(),
            "intent_id": intent_id,
            "target": req.target.as_str(),
        }))
    }

    fn handle_raw_command(
        &mut self,
        ctx: &CallerContext,
        request_id: &str,
        command: TaskCommand,
        now: ServerTime,
    ) -> Result<Value, CoordError> {
        if matches!(command, TaskCommand::SwitchLeader { .. }) {
            return Err(CoordError::from(CoreError::simple(
                ErrorCode::PolicyDenied,
                "leader switch requires trusted operator authorization and is not permitted via session commands",
            )));
        }
        let _ = self.authorize_caller(ctx, None)?;
        let mut candidate = self.state.clone_snapshot();
        let env = CommandEnvelope {
            project_id: ctx.project_id.clone(),
            run_id: ctx.run_id.clone(),
            sender: ctx.session_id.clone(),
            request_id: RequestId::new(request_id),
            command,
        };
        let outcome = candidate.engine.apply(env, now)?;
        self.commit(candidate)?;
        self.try_dispatch_pending_for_waiting_workers(&ctx.project_id, &ctx.run_id, now);
        Ok(serde_json::to_value(&outcome.receipt).unwrap())
    }

    #[allow(clippy::too_many_arguments)]
    fn notify_leader_in_candidate(
        &self,
        candidate: &mut CoordinationState,
        project_id: &ProjectId,
        run_id: &RunId,
        source_journal_seq: Option<u64>,
        kind: DeliveryEventKind,
        task_id: TaskId,
        revision: u64,
        offer_id: Option<OfferId>,
        attempt_id: Option<AttemptId>,
        epoch: Option<u64>,
        summary: String,
        now: ServerTime,
    ) -> Option<((ProjectId, RunId, SessionId), DirectedDelivery)> {
        self.notify_leader_rich_in_candidate(
            candidate,
            project_id,
            run_id,
            source_journal_seq,
            kind,
            task_id,
            revision,
            offer_id,
            attempt_id,
            epoch,
            None,
            None,
            None,
            None,
            None,
            summary,
            now,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn notify_leader_rich_in_candidate(
        &self,
        candidate: &mut CoordinationState,
        project_id: &ProjectId,
        run_id: &RunId,
        source_journal_seq: Option<u64>,
        kind: DeliveryEventKind,
        task_id: TaskId,
        revision: u64,
        offer_id: Option<OfferId>,
        attempt_id: Option<AttemptId>,
        epoch: Option<u64>,
        checkpoint_id: Option<String>,
        submission_id: Option<String>,
        snapshot_id: Option<SnapshotId>,
        verdict: Option<ReviewVerdict>,
        files_captured: Option<bool>,
        summary: String,
        now: ServerTime,
    ) -> Option<((ProjectId, RunId, SessionId), DirectedDelivery)> {
        let leader = candidate.engine.run(run_id)?.leader_session_id.clone()?;
        let mut ev = candidate.push_delivery_rich(
            project_id.clone(),
            run_id.clone(),
            leader.clone(),
            source_journal_seq,
            kind,
            task_id,
            revision,
            offer_id,
            None,
            None,
            attempt_id,
            epoch,
            checkpoint_id,
            submission_id,
            snapshot_id,
            verdict,
            files_captured,
            summary,
            now,
        );
        let lkey = (project_id.clone(), run_id.clone(), leader);
        if let Some(w) = self.waiters.get(&lkey) {
            if let Some(d) = candidate.deliveries.get_mut(&(
                ev.project_id.clone(),
                ev.run_id.clone(),
                ev.recipient_session_id.clone(),
                ev.delivery_seq,
            )) {
                d.state = DeliveryState::Delivered;
                d.issued_instance_id = Some(w.key.instance_id.clone());
                d.issued_generation = Some(w.key.generation);
                ev = d.clone();
            }
            Some((lkey, ev))
        } else {
            None
        }
    }

    fn wake_if_present(
        &mut self,
        wake: Option<((ProjectId, RunId, SessionId), DirectedDelivery)>,
        now: ServerTime,
    ) {
        if let Some((wkey, ev)) = wake
            && let Some(w) = self.waiters.remove(&wkey)
        {
            self.active_waits
                .store(self.waiters.len(), Ordering::SeqCst);
            self.remove_wait_token(&w.key);
            let acked = self
                .state
                .frontiers
                .get(&wkey)
                .map(|f| f.acked_through)
                .unwrap_or(0);
            let _ = w.reply.send(Ok(event_to_wait_result(ev, now, acked)));
        }
    }

    fn sweep_deadlines(&mut self, now: ServerTime) -> Result<usize, CoordError> {
        // Cheap guard: skip full-state clone on idle ticks when no timer is due (Perf follow-up).
        match self.state.engine.next_deadline_mono_ms() {
            Some(due) if now.mono_ms >= due => {}
            _ => return Ok(0),
        }
        self.sweep_clones.fetch_add(1, Ordering::SeqCst);
        let mut probe = self.state.clone_snapshot();
        let events = probe.engine.sweep_timeouts(now);
        if events.is_empty() {
            return Ok(0);
        }
        let mut wakes = Vec::new();
        let mut affected_runs = BTreeSet::new();
        for ev in &events {
            let Some(ref tid) = ev.task_id else {
                continue;
            };
            let Some(run) = probe.engine.run(&ev.run_id) else {
                continue;
            };
            let proj = run.project_id.clone();
            let rev = ev.revision.unwrap_or(0);
            match &ev.kind {
                batonloom_core::DomainEventKind::OfferExpired { offer_id } => {
                    affected_runs.insert((proj.clone(), ev.run_id.clone()));
                    for it in probe.intents.values_mut() {
                        if it.task_id == *tid && it.offer_id.as_ref() == Some(offer_id) {
                            it.state = IntentState::Expired;
                            it.offer_id = None;
                            it.updated_at_utc_ms = now.utc_ms;
                        }
                    }
                    for d in probe.deliveries.values_mut() {
                        if d.task_id == *tid
                            && d.offer_id.as_ref() == Some(offer_id)
                            && d.kind == DeliveryEventKind::TaskOffer
                        {
                            d.state = DeliveryState::Retired;
                        }
                    }
                    if let Some(w) = self.notify_leader_in_candidate(
                        &mut probe,
                        &proj,
                        &ev.run_id,
                        Some(ev.seq),
                        DeliveryEventKind::OfferExpired,
                        tid.clone(),
                        rev,
                        Some(offer_id.clone()),
                        None,
                        ev.epoch,
                        "offer expired unclaimed".to_owned(),
                        now,
                    ) {
                        wakes.push(w);
                    }
                }
                batonloom_core::DomainEventKind::TaskRecovering { .. } => {
                    affected_runs.insert((proj.clone(), ev.run_id.clone()));
                    if let Some(w) = self.notify_leader_in_candidate(
                        &mut probe,
                        &proj,
                        &ev.run_id,
                        Some(ev.seq),
                        DeliveryEventKind::LeaseRecovered,
                        tid.clone(),
                        rev,
                        None,
                        None,
                        ev.epoch,
                        "lease expired; task moved to recovering".to_owned(),
                        now,
                    ) {
                        wakes.push(w);
                    }
                }
                _ => {}
            }
        }
        let count = events.len();
        self.commit(probe)?;
        for w in wakes {
            self.wake_if_present(Some(w), now);
        }
        for (proj, run_id) in affected_runs {
            self.try_dispatch_pending_for_waiting_workers(&proj, &run_id, now);
        }
        Ok(count)
    }
}

fn event_to_wait_result(ev: DirectedDelivery, now: ServerTime, acked_through: u64) -> WaitResult {
    let remaining_ttl_ms = ev
        .offer_expires_at_mono_ms
        .map(|m| m.saturating_sub(now.mono_ms));
    WaitResult::Event {
        event_id: ev.event_id,
        delivery_seq: ev.delivery_seq,
        event_type: ev.kind,
        task_id: ev.task_id,
        revision: ev.revision,
        offer_id: ev.offer_id,
        remaining_ttl_ms,
        attempt_id: ev.attempt_id,
        epoch: ev.epoch,
        checkpoint_id: ev.checkpoint_id,
        submission_id: ev.submission_id,
        snapshot_id: ev.snapshot_id,
        verdict: ev.verdict,
        files_captured: ev.files_captured,
        summary: ev.summary,
        acked_through,
    }
}

fn latest_checkpoint_for_task<'a>(
    state: &'a CoordinationState,
    task: &batonloom_core::Task,
) -> Option<&'a TaskCheckpointRecord> {
    let snap_id = task.last_checkpoint_snapshot_id.as_ref()?;
    state
        .checkpoints
        .values()
        .find(|cp| cp.task_id == task.id && &cp.snapshot_id == snap_id)
}

fn latest_submission_for_task<'a>(
    state: &'a CoordinationState,
    task_id: &TaskId,
) -> Option<&'a TaskSubmissionRecord> {
    state
        .submissions
        .values()
        .filter(|s| &s.task_id == task_id)
        .max_by_key(|s| (s.epoch, s.created_at_utc_ms, s.submission_id.as_str()))
}

fn checkpoint_to_json(cp: &TaskCheckpointRecord) -> Value {
    json!({
        "checkpoint_id": cp.checkpoint_id,
        "snapshot_id": cp.snapshot_id.as_str(),
        "snapshot_kind": "record_only",
        "files_captured": false,
        "attempt_id": cp.attempt_id.as_str(),
        "epoch": cp.epoch,
        "summary": cp.summary,
        "done": cp.done,
        "pending": cp.pending,
        "decisions": cp.decisions,
        "next": cp.next,
        "checks": cp.checks,
        "risks": cp.risks
    })
}

fn submission_to_json(sub: &TaskSubmissionRecord) -> Value {
    json!({
        "submission_id": sub.submission_id,
        "attempt_id": sub.attempt_id.as_str(),
        "epoch": sub.epoch,
        "checkpoint_id": sub.checkpoint_id,
        "snapshot_id": sub.snapshot_id.as_str(),
        "snapshot_kind": "record_only",
        "files_captured": false,
        "result": sub.result_text,
        "verdict": sub.verdict,
        "review_notes": sub.review_notes
    })
}

/// Builds the continuation package delivered on `task_claim` (and active `task_get`).
/// Includes goal, acceptance, scope, latest checkpoint, and latest rejected review notes.
/// Never includes chat history.
fn build_continuation_packet(state: &CoordinationState, task: &batonloom_core::Task) -> Value {
    let latest_checkpoint = latest_checkpoint_for_task(state, task).map(checkpoint_to_json);
    let review_notes = state
        .submissions
        .values()
        .filter(|s| s.task_id == task.id && s.verdict == Some(ReviewVerdict::Reject))
        .max_by_key(|s| (s.epoch, s.created_at_utc_ms, s.submission_id.as_str()))
        .and_then(|s| s.review_notes.clone());
    let handoff = state
        .intents
        .values()
        .filter(|i| i.task_id == task.id && i.handoff.is_some())
        .max_by_key(|i| i.enqueue_seq)
        .and_then(|i| {
            let mut info = i.handoff.clone()?;
            // Someone else may claim the task later; the files are only in the target's copy.
            info["files_in_your_working_copy"] =
                json!(task.owner_session_id.as_ref() == Some(&i.target_session_id));
            Some(info)
        });
    let mut packet = json!({
        "goal": task.goal,
        "acceptance": task.acceptance,
        "scope": task.scope,
        "files_captured": false,
        "latest_checkpoint": latest_checkpoint,
        "review_notes": review_notes
    });
    if let Some(info) = handoff {
        packet["handoff"] = info;
    }
    packet
}
