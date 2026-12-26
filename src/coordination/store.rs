use crate::coordination::types::{
    AttemptBinding, CoordinationMeta, DeliveryEventKind, DeliveryState, DirectedDelivery,
    IntentState, MAX_EVENT_SUMMARY_BYTES, MutationReceipt, PinnedIntent, RunMembership,
    StreamFrontier, TaskCheckpointRecord, TaskSubmissionRecord, truncate_utf8,
};
use crate::storage::SqliteStore;
use anyhow::{Result, anyhow};
use batonloom_core::{
    AttemptId, CoreEngine, EventId, LeasePolicy, ProjectId, RequestId, ReviewVerdict, RunId,
    ServerTime, SessionId, SnapshotId, TaskState,
};
use rusqlite::{OptionalExtension, Transaction, params};
use std::collections::BTreeMap;

pub type MembershipKey = (ProjectId, RunId, SessionId);
pub type FrontierKey = (ProjectId, RunId, SessionId);
pub type DeliveryKey = (ProjectId, RunId, SessionId, u64);
pub type ReceiptKey = (String, ProjectId, RunId, String, RequestId);

pub struct CoordinationState {
    pub engine: CoreEngine,
    pub meta: CoordinationMeta,
    pub memberships: BTreeMap<MembershipKey, RunMembership>,
    pub intents: BTreeMap<String, PinnedIntent>,
    pub deliveries: BTreeMap<DeliveryKey, DirectedDelivery>,
    pub frontiers: BTreeMap<FrontierKey, StreamFrontier>,
    pub receipts: BTreeMap<ReceiptKey, MutationReceipt>,
    pub attempt_bindings: BTreeMap<AttemptId, AttemptBinding>,
    pub checkpoints: BTreeMap<String, TaskCheckpointRecord>,
    pub submissions: BTreeMap<String, TaskSubmissionRecord>,
}

impl CoordinationState {
    pub fn empty(policy: LeasePolicy) -> Self {
        Self {
            engine: CoreEngine::new(policy),
            meta: CoordinationMeta::default(),
            memberships: BTreeMap::new(),
            intents: BTreeMap::new(),
            deliveries: BTreeMap::new(),
            frontiers: BTreeMap::new(),
            receipts: BTreeMap::new(),
            attempt_bindings: BTreeMap::new(),
            checkpoints: BTreeMap::new(),
            submissions: BTreeMap::new(),
        }
    }

    pub fn clone_snapshot(&self) -> Self {
        Self {
            engine: self.engine.clone(),
            meta: self.meta.clone(),
            memberships: self.memberships.clone(),
            intents: self.intents.clone(),
            deliveries: self.deliveries.clone(),
            frontiers: self.frontiers.clone(),
            receipts: self.receipts.clone(),
            attempt_bindings: self.attempt_bindings.clone(),
            checkpoints: self.checkpoints.clone(),
            submissions: self.submissions.clone(),
        }
    }

    pub fn next_event_id(&mut self) -> EventId {
        let id = format!("ev-dir-{}", self.meta.next_event_num);
        self.meta.next_event_num += 1;
        EventId::new(id)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn push_delivery(
        &mut self,
        project_id: ProjectId,
        run_id: RunId,
        recipient_session_id: SessionId,
        source_journal_seq: Option<u64>,
        kind: DeliveryEventKind,
        task_id: batonloom_core::TaskId,
        revision: u64,
        offer_id: Option<batonloom_core::OfferId>,
        offer_expires_at_mono_ms: Option<u64>,
        offer_expires_at_utc_ms: Option<i64>,
        attempt_id: Option<batonloom_core::AttemptId>,
        epoch: Option<u64>,
        summary: String,
        now: ServerTime,
    ) -> DirectedDelivery {
        self.push_delivery_rich(
            project_id,
            run_id,
            recipient_session_id,
            source_journal_seq,
            kind,
            task_id,
            revision,
            offer_id,
            offer_expires_at_mono_ms,
            offer_expires_at_utc_ms,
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
    pub fn push_delivery_rich(
        &mut self,
        project_id: ProjectId,
        run_id: RunId,
        recipient_session_id: SessionId,
        source_journal_seq: Option<u64>,
        kind: DeliveryEventKind,
        task_id: batonloom_core::TaskId,
        revision: u64,
        offer_id: Option<batonloom_core::OfferId>,
        offer_expires_at_mono_ms: Option<u64>,
        offer_expires_at_utc_ms: Option<i64>,
        attempt_id: Option<batonloom_core::AttemptId>,
        epoch: Option<u64>,
        checkpoint_id: Option<String>,
        submission_id: Option<String>,
        snapshot_id: Option<SnapshotId>,
        verdict: Option<ReviewVerdict>,
        files_captured: Option<bool>,
        summary: String,
        now: ServerTime,
    ) -> DirectedDelivery {
        let fkey = (
            project_id.clone(),
            run_id.clone(),
            recipient_session_id.clone(),
        );
        let frontier = self
            .frontiers
            .entry(fkey)
            .or_insert_with(|| StreamFrontier {
                project_id: project_id.clone(),
                run_id: run_id.clone(),
                recipient_session_id: recipient_session_id.clone(),
                next_seq: 1,
                acked_through: 0,
            });
        let delivery_seq = frontier.next_seq;
        frontier.next_seq += 1;

        let event_id = self.next_event_id();
        let entry = DirectedDelivery {
            project_id: project_id.clone(),
            run_id: run_id.clone(),
            recipient_session_id: recipient_session_id.clone(),
            delivery_seq,
            event_id,
            source_journal_seq,
            kind,
            task_id,
            revision,
            offer_id,
            offer_expires_at_mono_ms,
            offer_expires_at_utc_ms,
            attempt_id,
            epoch,
            checkpoint_id,
            submission_id,
            snapshot_id,
            verdict,
            files_captured,
            summary: truncate_utf8(&summary, MAX_EVENT_SUMMARY_BYTES),
            state: DeliveryState::Pending,
            issued_instance_id: None,
            issued_generation: None,
            created_at_utc_ms: now.utc_ms,
        };
        self.deliveries.insert(
            (project_id, run_id, recipient_session_id, delivery_seq),
            entry.clone(),
        );
        entry
    }
}

pub struct CoordinationStore {
    pub sqlite: SqliteStore,
}

impl CoordinationStore {
    pub fn new(sqlite: SqliteStore) -> Self {
        Self { sqlite }
    }

    pub fn load_raw(&self, policy: LeasePolicy) -> Result<CoordinationState> {
        let snap = self.sqlite.read_raw_snapshot(policy)?;
        let engine = CoreEngine::from_snapshot(snap);
        let conn = self.sqlite.conn();

        let meta_raw: Option<String> = conn
            .query_row("SELECT json FROM coordination_meta WHERE id = 1", [], |r| {
                r.get(0)
            })
            .optional()?;
        let meta: CoordinationMeta = match meta_raw {
            Some(j) => serde_json::from_str(&j)?,
            None => CoordinationMeta::default(),
        };

        let mut memberships = BTreeMap::new();
        {
            let mut stmt = conn.prepare("SELECT json FROM run_memberships")?;
            let rows = stmt.query_map([], |r| r.get::<_, String>(0))?;
            for row in rows {
                let m: RunMembership = serde_json::from_str(&row?)?;
                memberships.insert(
                    (m.project_id.clone(), m.run_id.clone(), m.session_id.clone()),
                    m,
                );
            }
        }

        let mut intents = BTreeMap::new();
        {
            let mut stmt = conn.prepare("SELECT json FROM pinned_intents")?;
            let rows = stmt.query_map([], |r| r.get::<_, String>(0))?;
            for row in rows {
                let it: PinnedIntent = serde_json::from_str(&row?)?;
                intents.insert(it.intent_id.clone(), it);
            }
        }

        let mut deliveries = BTreeMap::new();
        {
            let mut stmt = conn.prepare("SELECT json FROM directed_deliveries")?;
            let rows = stmt.query_map([], |r| r.get::<_, String>(0))?;
            for row in rows {
                let d: DirectedDelivery = serde_json::from_str(&row?)?;
                deliveries.insert(
                    (
                        d.project_id.clone(),
                        d.run_id.clone(),
                        d.recipient_session_id.clone(),
                        d.delivery_seq,
                    ),
                    d,
                );
            }
        }

        let mut frontiers = BTreeMap::new();
        {
            let mut stmt = conn.prepare("SELECT json FROM stream_frontiers")?;
            let rows = stmt.query_map([], |r| r.get::<_, String>(0))?;
            for row in rows {
                let f: StreamFrontier = serde_json::from_str(&row?)?;
                frontiers.insert(
                    (
                        f.project_id.clone(),
                        f.run_id.clone(),
                        f.recipient_session_id.clone(),
                    ),
                    f,
                );
            }
        }

        let mut receipts = BTreeMap::new();
        {
            let mut stmt = conn.prepare(
                "SELECT namespace, project_id, run_id, sender_id, request_id, payload_digest, response_json, recorded_at_utc_ms
                 FROM coordination_receipts",
            )?;
            let rows = stmt.query_map([], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, String>(3)?,
                    r.get::<_, String>(4)?,
                    r.get::<_, String>(5)?,
                    r.get::<_, String>(6)?,
                    r.get::<_, i64>(7)?,
                ))
            })?;
            for row in rows {
                let (ns, pid, rid, sid, req_id, digest, resp_str, ts) = row?;
                let rec = MutationReceipt {
                    namespace: ns.clone(),
                    project_id: ProjectId::new(pid.clone()),
                    run_id: RunId::new(rid.clone()),
                    sender_id: sid.clone(),
                    request_id: RequestId::new(req_id.clone()),
                    payload_digest: digest,
                    response_json: serde_json::from_str(&resp_str)?,
                    recorded_at_utc_ms: ts,
                };
                receipts.insert(
                    (
                        ns,
                        ProjectId::new(pid),
                        RunId::new(rid),
                        sid,
                        RequestId::new(req_id),
                    ),
                    rec,
                );
            }
        }

        let mut attempt_bindings = BTreeMap::new();
        {
            let mut stmt = conn.prepare(
                "SELECT attempt_id, project_id, run_id, task_id, session_id, instance_id, generation, epoch, created_at_utc_ms
                 FROM attempt_bindings",
            )?;
            let rows = stmt.query_map([], |r| {
                Ok(AttemptBinding {
                    attempt_id: AttemptId::new(r.get::<_, String>(0)?),
                    project_id: ProjectId::new(r.get::<_, String>(1)?),
                    run_id: RunId::new(r.get::<_, String>(2)?),
                    task_id: batonloom_core::TaskId::new(r.get::<_, String>(3)?),
                    session_id: SessionId::new(r.get::<_, String>(4)?),
                    instance_id: r.get::<_, String>(5)?,
                    generation: r.get::<_, i64>(6)? as u64,
                    epoch: r.get::<_, i64>(7)? as u64,
                    created_at_utc_ms: r.get::<_, i64>(8)?,
                })
            })?;
            for row in rows {
                let b = row?;
                attempt_bindings.insert(b.attempt_id.clone(), b);
            }
        }

        let mut checkpoints = BTreeMap::new();
        {
            let mut stmt = conn.prepare("SELECT json FROM task_checkpoints ORDER BY seq ASC")?;
            let rows = stmt.query_map([], |r| r.get::<_, String>(0))?;
            for row in rows {
                let cp: TaskCheckpointRecord = serde_json::from_str(&row?)?;
                checkpoints.insert(cp.checkpoint_id.clone(), cp);
            }
        }

        let mut submissions = BTreeMap::new();
        {
            let mut stmt = conn.prepare("SELECT json FROM task_submissions")?;
            let rows = stmt.query_map([], |r| r.get::<_, String>(0))?;
            for row in rows {
                let sub: TaskSubmissionRecord = serde_json::from_str(&row?)?;
                submissions.insert(sub.submission_id.clone(), sub);
            }
        }

        Ok(CoordinationState {
            engine,
            meta,
            memberships,
            intents,
            deliveries,
            frontiers,
            receipts,
            attempt_bindings,
            checkpoints,
            submissions,
        })
    }

    /// Loads state under exclusive ownership and performs deterministic, idempotent restart recovery
    /// in one SQLite transaction. Second invocation without new work emits zero duplicate events.
    pub fn load_and_recover_on_restart(
        &mut self,
        policy: LeasePolicy,
        now: ServerTime,
    ) -> Result<CoordinationState> {
        let mut state = self.load_raw(policy)?;
        let mut changed = false;

        // 1. Increment daemon generation so previous invitations and live connections are invalid.
        state.meta.daemon_generation += 1;
        for m in state.memberships.values_mut() {
            if m.active_instance_id.is_some() {
                m.active_instance_id = None;
                changed = true;
            }
        }

        // 2. Revoke every Running lease -> Recovering once.
        let revoked_events = state.engine.revoke_running_leases_on_restart(now);
        if !revoked_events.is_empty() {
            changed = true;
            for ev in revoked_events {
                if let Some(tid) = ev.task_id
                    && let Some(run) = state.engine.run(&ev.run_id)
                    && let Some(leader) = run.leader_session_id.clone()
                {
                    let rev = ev.revision.unwrap_or(0);
                    state.push_delivery(
                        run.project_id.clone(),
                        ev.run_id,
                        leader,
                        Some(ev.seq),
                        DeliveryEventKind::LeaseRecovered,
                        tid,
                        rev,
                        None,
                        None,
                        None,
                        None,
                        ev.epoch,
                        "lease revoked on daemon restart".to_owned(),
                        now,
                    );
                }
            }
        }

        // 3. Retire every Offered task -> Queued once and restore eligible pinned intents.
        let retired_events = state.engine.retire_offers_on_restart(now);
        if !retired_events.is_empty() {
            changed = true;
            for ev in &retired_events {
                if let Some(ref tid) = ev.task_id {
                    let new_rev = ev.revision.unwrap_or(0);
                    let run_info = state.engine.run(&ev.run_id).map(|r| {
                        (
                            r.project_id.clone(),
                            r.leader_session_id.clone(),
                            r.leader_epoch,
                        )
                    });
                    let Some((project_id, leader_opt, current_leader_epoch)) = run_info else {
                        continue;
                    };

                    // Retire any outstanding offer deliveries for this task.
                    for d in state.deliveries.values_mut() {
                        if d.run_id == ev.run_id
                            && &d.task_id == tid
                            && d.kind == DeliveryEventKind::TaskOffer
                            && d.state != DeliveryState::Retired
                        {
                            d.state = DeliveryState::Retired;
                        }
                    }

                    // Restore matching Offered intent to Pending (if still authorized) or PausedForOperator.
                    let intent_key = state
                        .intents
                        .iter()
                        .find(|(_, it)| {
                            it.run_id == ev.run_id
                                && &it.task_id == tid
                                && it.state == IntentState::Offered
                        })
                        .map(|(k, _)| k.clone());
                    if let Some(ikey) = intent_key {
                        let still_authorized = {
                            let it = &state.intents[&ikey];
                            let target_ok = state.memberships.contains_key(&(
                                project_id.clone(),
                                ev.run_id.clone(),
                                it.target_session_id.clone(),
                            ));
                            let leader_edge_ok = leader_opt
                                .as_ref()
                                .and_then(|l| {
                                    state.memberships.get(&(
                                        project_id.clone(),
                                        ev.run_id.clone(),
                                        l.clone(),
                                    ))
                                })
                                .is_some_and(|lm| {
                                    lm.allowed_targets.contains(&it.target_session_id)
                                });
                            target_ok && leader_edge_ok && it.leader_epoch == current_leader_epoch
                        };
                        let it = state.intents.get_mut(&ikey).expect("intent exists");
                        it.offer_id = None;
                        it.expected_revision = new_rev;
                        it.updated_at_utc_ms = now.utc_ms;
                        it.state = if still_authorized {
                            IntentState::Pending
                        } else {
                            IntentState::PausedForOperator
                        };
                    }

                    if let Some(leader) = leader_opt {
                        state.push_delivery(
                            project_id,
                            ev.run_id.clone(),
                            leader,
                            Some(ev.seq),
                            DeliveryEventKind::OfferExpired,
                            tid.clone(),
                            new_rev,
                            None,
                            None,
                            None,
                            None,
                            ev.epoch,
                            "offer retired on daemon restart".to_owned(),
                            now,
                        );
                    }
                }
            }
        }

        // Also retire any dangling Delivered-but-unacked offer records if task is no longer Offered.
        for d in state.deliveries.values_mut() {
            if d.kind == DeliveryEventKind::TaskOffer
                && d.state != DeliveryState::Retired
                && state
                    .engine
                    .task(&d.task_id)
                    .is_none_or(|t| t.state != TaskState::Offered || t.offer_id != d.offer_id)
            {
                d.state = DeliveryState::Retired;
                changed = true;
            }
        }

        // Always persist daemon_generation bump atomically.
        let _ = changed;
        self.commit_state_in_one_tx(&state, false)?;
        Ok(state)
    }

    /// Commits core snapshot and all coordination tables inside ONE SQLite IMMEDIATE transaction.
    pub fn commit_state_in_one_tx(
        &mut self,
        state: &CoordinationState,
        abort_before_commit: bool,
    ) -> Result<()> {
        let tx = self.sqlite.begin_immediate_tx()?;
        SqliteStore::persist_snapshot_in_tx(&tx, &state.engine.export_snapshot())?;
        write_coordination_tables_in_tx(&tx, state)?;
        if abort_before_commit {
            tx.rollback()?;
            return Err(anyhow!("simulated abort before commit"));
        }
        tx.commit()?;
        Ok(())
    }
}

fn write_coordination_tables_in_tx(tx: &Transaction<'_>, state: &CoordinationState) -> Result<()> {
    tx.execute(
        "INSERT INTO coordination_meta (id, json) VALUES (1, ?1)
         ON CONFLICT(id) DO UPDATE SET json = excluded.json",
        params![serde_json::to_string(&state.meta)?],
    )?;

    for m in state.memberships.values() {
        let edges: Vec<&str> = m.allowed_targets.iter().map(|s| s.as_str()).collect();
        tx.execute(
            "INSERT INTO run_memberships (project_id, run_id, session_id, role, edges_json, policy_version, json)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
             ON CONFLICT(project_id, run_id, session_id) DO UPDATE SET
               role = excluded.role,
               edges_json = excluded.edges_json,
               policy_version = excluded.policy_version,
               json = excluded.json",
            params![
                m.project_id.as_str(),
                m.run_id.as_str(),
                m.session_id.as_str(),
                m.role.as_str(),
                serde_json::to_string(&edges)?,
                m.policy_version as i64,
                serde_json::to_string(m)?
            ],
        )?;
    }

    // Upsert intents in two phases so swapping offered->pending never trips the partial unique index.
    for it in state.intents.values() {
        let st_str = serde_json::to_string(&it.state)?;
        let st_clean = st_str.trim_matches('"');
        if !matches!(it.state, IntentState::Pending | IntentState::Offered) {
            tx.execute(
                "INSERT INTO pinned_intents
                 (intent_id, project_id, run_id, task_id, target_session_id, expected_revision, leader_epoch, state, offer_id, json)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)
                 ON CONFLICT(intent_id) DO UPDATE SET
                   expected_revision = excluded.expected_revision,
                   state = excluded.state,
                   offer_id = excluded.offer_id,
                   json = excluded.json",
                params![
                    it.intent_id,
                    it.project_id.as_str(),
                    it.run_id.as_str(),
                    it.task_id.as_str(),
                    it.target_session_id.as_str(),
                    it.expected_revision as i64,
                    it.leader_epoch as i64,
                    st_clean,
                    it.offer_id.as_ref().map(|o| o.as_str()),
                    serde_json::to_string(it)?
                ],
            )?;
        }
    }
    for it in state.intents.values() {
        let st_str = serde_json::to_string(&it.state)?;
        let st_clean = st_str.trim_matches('"');
        if matches!(it.state, IntentState::Pending | IntentState::Offered) {
            tx.execute(
                "INSERT INTO pinned_intents
                 (intent_id, project_id, run_id, task_id, target_session_id, expected_revision, leader_epoch, state, offer_id, json)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)
                 ON CONFLICT(intent_id) DO UPDATE SET
                   expected_revision = excluded.expected_revision,
                   state = excluded.state,
                   offer_id = excluded.offer_id,
                   json = excluded.json",
                params![
                    it.intent_id,
                    it.project_id.as_str(),
                    it.run_id.as_str(),
                    it.task_id.as_str(),
                    it.target_session_id.as_str(),
                    it.expected_revision as i64,
                    it.leader_epoch as i64,
                    st_clean,
                    it.offer_id.as_ref().map(|o| o.as_str()),
                    serde_json::to_string(it)?
                ],
            )?;
        }
    }

    for d in state.deliveries.values() {
        let st_str = serde_json::to_string(&d.state)?;
        let st_clean = st_str.trim_matches('"');
        tx.execute(
            "INSERT INTO directed_deliveries
             (project_id, run_id, recipient_session_id, delivery_seq, event_id, state, json)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
             ON CONFLICT(project_id, run_id, recipient_session_id, delivery_seq) DO UPDATE SET
               state = excluded.state,
               json = excluded.json",
            params![
                d.project_id.as_str(),
                d.run_id.as_str(),
                d.recipient_session_id.as_str(),
                d.delivery_seq as i64,
                d.event_id.as_str(),
                st_clean,
                serde_json::to_string(d)?
            ],
        )?;
    }

    for f in state.frontiers.values() {
        tx.execute(
            "INSERT INTO stream_frontiers
             (project_id, run_id, recipient_session_id, next_seq, acked_through, json)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)
             ON CONFLICT(project_id, run_id, recipient_session_id) DO UPDATE SET
               next_seq = excluded.next_seq,
               acked_through = excluded.acked_through,
               json = excluded.json",
            params![
                f.project_id.as_str(),
                f.run_id.as_str(),
                f.recipient_session_id.as_str(),
                f.next_seq as i64,
                f.acked_through as i64,
                serde_json::to_string(f)?
            ],
        )?;
    }

    for r in state.receipts.values() {
        tx.execute(
            "INSERT INTO coordination_receipts
             (namespace, project_id, run_id, sender_id, request_id, payload_digest, response_json, recorded_at_utc_ms)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
             ON CONFLICT(namespace, project_id, run_id, sender_id, request_id) DO NOTHING",
            params![
                r.namespace,
                r.project_id.as_str(),
                r.run_id.as_str(),
                r.sender_id,
                r.request_id.as_str(),
                r.payload_digest,
                serde_json::to_string(&r.response_json)?,
                r.recorded_at_utc_ms
            ],
        )?;
    }

    for b in state.attempt_bindings.values() {
        tx.execute(
            "INSERT INTO attempt_bindings
             (attempt_id, project_id, run_id, task_id, session_id, instance_id, generation, epoch, created_at_utc_ms)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)
             ON CONFLICT(attempt_id) DO NOTHING",
            params![
                b.attempt_id.as_str(),
                b.project_id.as_str(),
                b.run_id.as_str(),
                b.task_id.as_str(),
                b.session_id.as_str(),
                b.instance_id,
                b.generation as i64,
                b.epoch as i64,
                b.created_at_utc_ms
            ],
        )?;
    }

    for cp in state.checkpoints.values() {
        tx.execute(
            "INSERT INTO task_checkpoints
             (checkpoint_id, snapshot_id, project_id, run_id, task_id, attempt_id, session_id, epoch, seq, json, created_at_utc_ms)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)
             ON CONFLICT(checkpoint_id) DO NOTHING",
            params![
                cp.checkpoint_id,
                cp.snapshot_id.as_str(),
                cp.project_id.as_str(),
                cp.run_id.as_str(),
                cp.task_id.as_str(),
                cp.attempt_id.as_str(),
                cp.session_id.as_str(),
                cp.epoch as i64,
                cp.seq as i64,
                serde_json::to_string(cp)?,
                cp.created_at_utc_ms
            ],
        )?;
    }

    for sub in state.submissions.values() {
        let verdict_str = sub.verdict.map(|v| match v {
            ReviewVerdict::Approve => "approve",
            ReviewVerdict::Reject => "reject",
        });
        tx.execute(
            "INSERT INTO task_submissions
             (submission_id, project_id, run_id, task_id, attempt_id, session_id, epoch, checkpoint_id, snapshot_id, result_text, verdict, review_notes, reviewed_at_utc_ms, json, created_at_utc_ms)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15)
             ON CONFLICT(submission_id) DO UPDATE SET
               verdict = excluded.verdict,
               review_notes = excluded.review_notes,
               reviewed_at_utc_ms = excluded.reviewed_at_utc_ms,
               json = excluded.json",
            params![
                sub.submission_id,
                sub.project_id.as_str(),
                sub.run_id.as_str(),
                sub.task_id.as_str(),
                sub.attempt_id.as_str(),
                sub.session_id.as_str(),
                sub.epoch as i64,
                sub.checkpoint_id,
                sub.snapshot_id.as_str(),
                sub.result_text,
                verdict_str,
                sub.review_notes,
                sub.reviewed_at_utc_ms,
                serde_json::to_string(sub)?,
                sub.created_at_utc_ms
            ],
        )?;
    }

    Ok(())
}
