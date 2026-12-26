use crate::adapters::{AdapterMetrics, SimulatorAdapter};
use crate::storage::{
    ACTOR_BUSY_TIMEOUT_MS, DEFAULT_QUEUE_CAPACITY, DbExclusiveLock, SqliteStore, StorageAck,
    StorageActor, StorageShutdownSummary, StoredChatMessage, WriterGate,
};
use crate::tui::{AppState, ChatEntry, PersistState, UiAction};
use anyhow::Result;
use batonloom_core::{
    AttemptId, CommandEnvelope, CoreEngine, HumanInput, LeasePolicy, OfferId, ProjectId,
    QuotaSignal, RequestId, ReviewVerdict, Run, RunId, RunStatus, ServerTime, SessionCapabilities,
    SessionId, SessionInfo, SessionStatus, SnapshotId, TaskCommand, TaskId,
};
use std::path::Path;
use std::time::Duration;

pub const CODEX_ID: &str = "sim-codex";
pub const DEEPSEEK_ID: &str = "sim-deepseek";

#[derive(Debug, Clone)]
pub struct DemoRuntimeOptions {
    pub queue_capacity: usize,
    pub busy_timeout_ms: u64,
    pub writer_gate: Option<WriterGate>,
}

impl Default for DemoRuntimeOptions {
    fn default() -> Self {
        Self {
            queue_capacity: DEFAULT_QUEUE_CAPACITY,
            busy_timeout_ms: ACTOR_BUSY_TIMEOUT_MS,
            writer_gate: None,
        }
    }
}

/// Self-contained local demo runtime combining `CoreEngine`, bounded non-blocking
/// `StorageActor` (SQLite), and two deterministic `SimulatorAdapter` instances.
pub struct DemoRuntime {
    pub project_id: ProjectId,
    pub run_id: RunId,
    pub engine: CoreEngine,
    pub storage: StorageActor,
    pub metrics: AdapterMetrics,
    pub codex: SimulatorAdapter,
    pub deepseek: SimulatorAdapter,
    pub restored_from_existing_db: bool,
    initial_chats: Vec<StoredChatMessage>,
    next_obs_seq: u64,
    next_chat_seq: i64,
}

impl DemoRuntime {
    pub fn open(db_path: Option<&Path>, now: ServerTime) -> Result<Self> {
        Self::open_with_options(db_path, now, DemoRuntimeOptions::default())
    }

    pub fn open_with_options(
        db_path: Option<&Path>,
        now: ServerTime,
        opts: DemoRuntimeOptions,
    ) -> Result<Self> {
        // Acquire exclusive single-owner lock BEFORE opening SQLite, migrating schema,
        // restoring leases, seeding state, or accepting any sends.
        let (store, db_lock) = match db_path {
            Some(path) => {
                let lock = DbExclusiveLock::acquire(path)?;
                let store = SqliteStore::open_with_busy_timeout(path, opts.busy_timeout_ms)?;
                (store, Some(lock))
            }
            None => (SqliteStore::open_in_memory()?, None),
        };
        Self::init_with_store_and_lock(store, now, opts, db_lock)
    }

    pub fn init_with_store(
        store: SqliteStore,
        now: ServerTime,
        opts: DemoRuntimeOptions,
    ) -> Result<Self> {
        Self::init_with_store_and_lock(store, now, opts, None)
    }

    fn init_with_store_and_lock(
        mut store: SqliteStore,
        now: ServerTime,
        opts: DemoRuntimeOptions,
        db_lock: Option<DbExclusiveLock>,
    ) -> Result<Self> {
        let project_id = ProjectId::new("demo-project");
        let run_id = RunId::new("demo-run-1");
        let codex_id = SessionId::new(CODEX_ID);
        let deepseek_id = SessionId::new(DEEPSEEK_ID);

        let is_existing = store.has_any_runs()?;
        let (engine, initial_chats, restored_from_existing_db) = if is_existing {
            // Existing DB: restore state BEFORE any writes, revoke any stale Running leases,
            // and never replay the initial demo scenario or duplicate messages.
            let engine = store.load_after_restart(LeasePolicy::default(), now)?;
            let chats = store.load_all_chat_messages()?;
            (engine, chats, true)
        } else {
            let mut engine = CoreEngine::new(LeasePolicy::default());
            engine.register_run(Run {
                id: run_id.clone(),
                project_id: project_id.clone(),
                goal: "P1 demo scenario: task lifecycle and passive observation".to_owned(),
                leader_session_id: Some(codex_id.clone()),
                leader_epoch: 1,
                next_seq: 1,
                status: RunStatus::Active,
            });
            engine.register_session(SessionInfo {
                id: codex_id.clone(),
                display_name: "Codex".to_owned(),
                client_kind: "sim-cli".to_owned(),
                model_label: "local-sim".to_owned(),
                is_leader: true,
                status: SessionStatus::Waiting,
                capabilities: SessionCapabilities::simulator(),
                quota: QuotaSignal::Unknown {
                    reason: "no CLI signal".to_owned(),
                },
            });
            engine.register_session(SessionInfo {
                id: deepseek_id.clone(),
                display_name: "DeepSeek".to_owned(),
                client_kind: "sim-cli".to_owned(),
                model_label: "local-sim".to_owned(),
                is_leader: false,
                status: SessionStatus::Working,
                capabilities: SessionCapabilities::simulator(),
                quota: QuotaSignal::Unknown {
                    reason: "no CLI signal".to_owned(),
                },
            });
            store.persist_snapshot(&engine.export_snapshot())?;
            Self::run_seed_task_lifecycle(&mut store, &mut engine, &project_id, &run_id, now)?;

            let seed_codex = "DEMO mode: task task-demo-1 ran through the core and SQLite (status: accepted).\nThis is a local simulator — no network or models are called.";
            let seed_ds = "DEMO mode: ready to accept addressed messages.\nThe reply comes strictly here, even if you switch focus.";
            store.append_chat_message_ordered(
                &codex_id,
                "Codex",
                false,
                seed_codex,
                now.utc_ms,
                1,
                "seed-codex-1",
            )?;
            store.append_chat_message_ordered(
                &deepseek_id,
                "DeepSeek",
                false,
                seed_ds,
                now.utc_ms,
                2,
                "seed-deepseek-1",
            )?;
            let chats = store.load_all_chat_messages()?;
            (engine, chats, false)
        };

        let next_obs_seq = engine.events().iter().map(|e| e.seq).max().unwrap_or(0) + 1;
        let next_chat_seq = store.max_chat_seq()? + 1;

        let metrics = AdapterMetrics::default();
        let codex = SimulatorAdapter::new(
            codex_id,
            "Codex",
            metrics.clone(),
            250,
            2_500,
            vec![
                "checking the task queue",
                "waiting for a checkpoint",
                "reconciling the event journal",
            ],
        );
        let deepseek = SimulatorAdapter::new(
            deepseek_id,
            "DeepSeek",
            metrics.clone(),
            350,
            2_000,
            vec![
                "preparing a local test",
                "checking the response format",
                "observation: no changes",
            ],
        );

        let storage =
            StorageActor::spawn_with_lock(store, opts.queue_capacity, opts.writer_gate, db_lock);

        Ok(Self {
            project_id,
            run_id,
            engine,
            storage,
            metrics,
            codex,
            deepseek,
            restored_from_existing_db,
            initial_chats,
            next_obs_seq,
            next_chat_seq,
        })
    }

    fn run_seed_task_lifecycle(
        store: &mut SqliteStore,
        engine: &mut CoreEngine,
        project_id: &ProjectId,
        run_id: &RunId,
        now: ServerTime,
    ) -> Result<()> {
        let leader = SessionId::new(CODEX_ID);
        let worker = SessionId::new(DEEPSEEK_ID);
        let task_id = TaskId::new("task-demo-1");
        let offer_id = OfferId::new("offer-demo-1");
        let attempt_id = AttemptId::new("attempt-demo-1");
        let snap_id = SnapshotId::new("synthetic-test-ref-1");

        let commands = vec![
            (
                leader.clone(),
                "demo-create-1",
                TaskCommand::CreateTask {
                    task_id: task_id.clone(),
                    leader_epoch: 1,
                    goal: "Check the P1 ownership cycle".to_owned(),
                    acceptance: vec!["SQLite journal preserves event order".to_owned()],
                    scope: vec!["crates/batonloom-core/".to_owned()],
                    dependencies: vec![],
                },
            ),
            (
                leader.clone(),
                "demo-assign-1",
                TaskCommand::AssignTask {
                    task_id: task_id.clone(),
                    leader_epoch: 1,
                    expected_revision: 1,
                    target: worker.clone(),
                    offer_id: offer_id.clone(),
                    reason: Some("first demo task".to_owned()),
                },
            ),
            (
                worker.clone(),
                "demo-claim-1",
                TaskCommand::ClaimTask {
                    task_id: task_id.clone(),
                    offer_id,
                    expected_revision: 2,
                    attempt_id: attempt_id.clone(),
                },
            ),
            (
                worker.clone(),
                "demo-renew-1",
                TaskCommand::RenewLease {
                    task_id: task_id.clone(),
                    attempt_id: attempt_id.clone(),
                    epoch: 1,
                },
            ),
            (
                worker.clone(),
                "demo-cp-1",
                TaskCommand::SaveCheckpoint {
                    task_id: task_id.clone(),
                    attempt_id: attempt_id.clone(),
                    epoch: 1,
                    expected_revision: 3,
                    snapshot_id: snap_id.clone(),
                    summary: "test snapshot identifier (P1)".to_owned(),
                    snapshot_kind: batonloom_core::SnapshotRefKind::SyntheticTestRef,
                },
            ),
            (
                worker,
                "demo-submit-1",
                TaskCommand::SubmitTask {
                    task_id: task_id.clone(),
                    attempt_id,
                    epoch: 1,
                    expected_revision: 4,
                    snapshot_id: snap_id.clone(),
                },
            ),
            (
                leader,
                "demo-review-1",
                TaskCommand::ReviewTask {
                    task_id,
                    leader_epoch: 1,
                    expected_revision: 5,
                    snapshot_id: snap_id,
                    verdict: ReviewVerdict::Approve,
                    notes: Some("accepted as part of the P1 demo".to_owned()),
                },
            ),
        ];

        for (sender, req_id, command) in commands {
            let env = CommandEnvelope {
                project_id: project_id.clone(),
                run_id: run_id.clone(),
                sender,
                request_id: RequestId::new(req_id),
                command,
            };
            store
                .execute_command(engine, env, now)
                .map_err(|e| anyhow::anyhow!("{e}"))?;
        }
        Ok(())
    }

    pub fn build_initial_ui_state(&self, mouse_enabled: bool) -> AppState {
        let sessions: Vec<SessionInfo> = self.engine.sessions().cloned().collect();
        let mut ui = AppState::new(sessions, mouse_enabled);

        // Load persisted messages directly into each session without
        // triggering any adapter dispatches.
        for msg in &self.initial_chats {
            let queue = ui.chats.entry(msg.session_id.clone()).or_default();
            queue.push_back(ChatEntry {
                id: format!("db-{}", msg.id),
                author: msg.author.clone(),
                is_user: msg.is_user,
                text: msg.text.clone(),
                timestamp_label: if self.restored_from_existing_db {
                    "from DB".to_owned()
                } else {
                    "demo".to_owned()
                },
                pending_id: None,
                persist_state: PersistState::Confirmed,
            });
        }
        ui.dirty = true;
        ui
    }

    pub fn event_count_snapshot(&self) -> usize {
        self.engine.events().len()
    }

    pub fn dispatch_ui_action(&mut self, ui: &mut AppState, action: UiAction, now: ServerTime) {
        match action {
            UiAction::SendHumanMessage { target, text } => {
                let input = HumanInput {
                    target_session: target.clone(),
                    text: text.clone(),
                    submitted_at_utc_ms: now.utc_ms,
                };
                let (chat_seq, client_msg_id) = self.allocate_chat_identity("u");
                let (pending_id, enqueue_err) = self.storage.try_append_chat(
                    target.clone(),
                    "You",
                    true,
                    &text,
                    now.utc_ms,
                    chat_seq,
                    client_msg_id,
                );
                let persist_state = match enqueue_err {
                    None => PersistState::Pending,
                    Some(err) => PersistState::Failed(err),
                };
                ui.push_chat_message(
                    &target,
                    ChatEntry {
                        id: format!("u-{pending_id}"),
                        author: "You".to_owned(),
                        is_user: true,
                        text,
                        timestamp_label: format!("+{}s", now.mono_ms / 1000),
                        pending_id: Some(pending_id),
                        persist_state,
                    },
                );
                self.sync_storage_status(ui);

                if target.as_str() == CODEX_ID {
                    self.codex.send_human_input(&input, now);
                } else if target.as_str() == DEEPSEEK_ID {
                    self.deepseek.send_human_input(&input, now);
                }
            }
            UiAction::RetryStorageWrites => {
                self.retry_unconfirmed_writes(ui);
            }
            _ => {}
        }
    }

    /// Retries failed SQLite writes ONLY; never re-dispatches messages to agents.
    pub fn retry_unconfirmed_writes(&mut self, ui: &mut AppState) {
        let results = self.storage.retry_failed();
        for (pending_id, err) in results {
            match err {
                None => ui.mark_chat_pending(pending_id),
                Some(e) => ui.mark_chat_failed(pending_id, e),
            }
        }
        self.sync_storage_status(ui);
    }

    pub fn tick(&mut self, ui: &mut AppState, now: ServerTime) {
        self.drain_storage_acks(ui);

        let (r1, _) = self.codex.poll(now, &mut self.next_obs_seq);
        let (r2, _) = self.deepseek.poll(now, &mut self.next_obs_seq);

        for reply in r1.into_iter().chain(r2) {
            let (chat_seq, client_msg_id) = self.allocate_chat_identity("sim");
            let (pending_id, enqueue_err) = self.storage.try_append_chat(
                reply.session_id.clone(),
                &reply.author,
                false,
                &reply.text,
                reply.delivered_at_utc_ms,
                chat_seq,
                client_msg_id,
            );
            let persist_state = match enqueue_err {
                None => PersistState::Pending,
                Some(err) => PersistState::Failed(err),
            };
            ui.push_chat_message(
                &reply.session_id,
                ChatEntry {
                    id: format!("sim-{pending_id}"),
                    author: reply.author,
                    is_user: false,
                    text: reply.text,
                    timestamp_label: format!("+{}s", now.mono_ms / 1000),
                    pending_id: Some(pending_id),
                    persist_state,
                },
            );
            self.sync_storage_status(ui);
        }
    }

    pub fn drain_storage_acks(&mut self, ui: &mut AppState) {
        let acks = self.storage.poll_acks();
        if acks.is_empty() {
            return;
        }
        for ack in acks {
            match ack {
                StorageAck::Committed { pending_id } => ui.mark_chat_confirmed(pending_id),
                StorageAck::Failed { pending_id, error } => ui.mark_chat_failed(pending_id, error),
            }
        }
        self.sync_storage_status(ui);
    }

    fn sync_storage_status(&self, ui: &mut AppState) {
        let new_count = self.storage.unconfirmed_count();
        let new_err = self.storage.last_error().map(ToOwned::to_owned);
        if ui.unconfirmed_writes != new_count || ui.storage_error != new_err {
            ui.unconfirmed_writes = new_count;
            ui.storage_error = new_err;
            ui.dirty = true;
        }
    }

    fn allocate_chat_identity(&mut self, prefix: &str) -> (i64, String) {
        let seq = self.next_chat_seq;
        self.next_chat_seq += 1;
        let client_msg_id = format!("{prefix}-{seq}");
        (seq, client_msg_id)
    }

    pub fn shutdown(self, ui: &mut AppState) -> StorageShutdownSummary {
        self.shutdown_with_timeout(ui, Duration::from_secs(2))
    }

    pub fn shutdown_with_timeout(
        self,
        ui: &mut AppState,
        timeout: Duration,
    ) -> StorageShutdownSummary {
        let summary = self.storage.flush_and_shutdown(timeout);
        ui.unconfirmed_writes = summary.pending_remaining;
        ui.storage_error = summary.last_error.clone();
        summary
    }
}
