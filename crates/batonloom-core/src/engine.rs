use crate::command::{
    CommandEnvelope, CommandReceipt, CoreError, ErrorCode, ReviewVerdict, TaskCommand,
};
use crate::ids::{AttemptId, EventId, ProjectId, RequestId, RunId, SessionId, SnapshotId, TaskId};
use crate::time::ServerTime;
use crate::types::{
    Attempt, AttemptStatus, DomainEvent, DomainEventKind, LeasePolicy, Run, SessionInfo,
    SnapshotRef, Task, TaskState,
};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct IdempotencyKey {
    pub project_id: ProjectId,
    pub run_id: RunId,
    pub sender: SessionId,
    pub request_id: RequestId,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IdempotencyRecord {
    pub key: IdempotencyKey,
    pub payload_digest: String,
    pub receipt: CommandReceipt,
    pub recorded_at_utc_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApplyOutcome {
    pub receipt: CommandReceipt,
    pub events: Vec<DomainEvent>,
}

/// Distinguishes ordinary rejections (no state change) from mandatory
/// deadline-expiry transitions that must still be persisted atomically.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ApplyDecision {
    Accepted(ApplyOutcome),
    Rejected(CoreError),
    RejectedWithTransition {
        error: CoreError,
        events: Vec<DomainEvent>,
    },
}

/// Complete serializable snapshot of the in-memory engine state for persistence.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EngineSnapshot {
    pub policy: LeasePolicy,
    pub runs: BTreeMap<RunId, Run>,
    pub sessions: BTreeMap<SessionId, SessionInfo>,
    pub tasks: BTreeMap<TaskId, Task>,
    pub attempts: BTreeMap<AttemptId, Attempt>,
    pub snapshots: BTreeMap<SnapshotId, SnapshotRef>,
    pub events: Vec<DomainEvent>,
    pub idempotency: BTreeMap<IdempotencyKey, IdempotencyRecord>,
}

/// Pure, I/O-free state machine enforcing ownership, fencing epochs, leases,
/// snapshot binding, and command idempotency.
#[derive(Debug, Clone)]
pub struct CoreEngine {
    policy: LeasePolicy,
    runs: BTreeMap<RunId, Run>,
    sessions: BTreeMap<SessionId, SessionInfo>,
    tasks: BTreeMap<TaskId, Task>,
    attempts: BTreeMap<AttemptId, Attempt>,
    snapshots: BTreeMap<SnapshotId, SnapshotRef>,
    events: Vec<DomainEvent>,
    idempotency: BTreeMap<IdempotencyKey, IdempotencyRecord>,
}

impl CoreEngine {
    pub fn new(policy: LeasePolicy) -> Self {
        Self {
            policy,
            runs: BTreeMap::new(),
            sessions: BTreeMap::new(),
            tasks: BTreeMap::new(),
            attempts: BTreeMap::new(),
            snapshots: BTreeMap::new(),
            events: Vec::new(),
            idempotency: BTreeMap::new(),
        }
    }

    pub fn from_snapshot(snapshot: EngineSnapshot) -> Self {
        Self {
            policy: snapshot.policy,
            runs: snapshot.runs,
            sessions: snapshot.sessions,
            tasks: snapshot.tasks,
            attempts: snapshot.attempts,
            snapshots: snapshot.snapshots,
            events: snapshot.events,
            idempotency: snapshot.idempotency,
        }
    }

    pub fn export_snapshot(&self) -> EngineSnapshot {
        EngineSnapshot {
            policy: self.policy,
            runs: self.runs.clone(),
            sessions: self.sessions.clone(),
            tasks: self.tasks.clone(),
            attempts: self.attempts.clone(),
            snapshots: self.snapshots.clone(),
            events: self.events.clone(),
            idempotency: self.idempotency.clone(),
        }
    }

    pub fn policy(&self) -> LeasePolicy {
        self.policy
    }

    pub fn register_run(&mut self, run: Run) {
        self.runs.insert(run.id.clone(), run);
    }

    pub fn register_session(&mut self, session: SessionInfo) {
        self.sessions.insert(session.id.clone(), session);
    }

    pub fn run(&self, run_id: &RunId) -> Option<&Run> {
        self.runs.get(run_id)
    }

    pub fn runs(&self) -> impl Iterator<Item = &Run> {
        self.runs.values()
    }

    pub fn session(&self, session_id: &SessionId) -> Option<&SessionInfo> {
        self.sessions.get(session_id)
    }

    pub fn sessions(&self) -> impl Iterator<Item = &SessionInfo> {
        self.sessions.values()
    }

    pub fn task(&self, task_id: &TaskId) -> Option<&Task> {
        self.tasks.get(task_id)
    }

    pub fn tasks(&self) -> impl Iterator<Item = &Task> {
        self.tasks.values()
    }

    pub fn attempt(&self, attempt_id: &AttemptId) -> Option<&Attempt> {
        self.attempts.get(attempt_id)
    }

    pub fn attempts(&self) -> impl Iterator<Item = &Attempt> {
        self.attempts.values()
    }

    pub fn snapshot_ref(&self, snapshot_id: &SnapshotId) -> Option<&SnapshotRef> {
        self.snapshots.get(snapshot_id)
    }

    pub fn events(&self) -> &[DomainEvent] {
        &self.events
    }

    pub fn events_for_run(&self, run_id: &RunId) -> Vec<&DomainEvent> {
        self.events.iter().filter(|e| &e.run_id == run_id).collect()
    }

    pub fn idempotency_record(&self, key: &IdempotencyKey) -> Option<&IdempotencyRecord> {
        self.idempotency.get(key)
    }

    /// Expires overdue offers (`Offered -> Queued`) and leases (`Running -> Recovering`).
    /// Return the earliest armed monotonic deadline across offered and running tasks.
    /// Allows callers to skip full-state snapshots during idle ticks.
    pub fn next_deadline_mono_ms(&self) -> Option<u64> {
        let mut earliest: Option<u64> = None;
        for t in self.tasks.values() {
            let due = match t.state {
                TaskState::Offered => t.offer_expires_at.map(|d| d.mono_ms),
                TaskState::Running => t.lease_expires_at.map(|d| d.mono_ms),
                _ => None,
            };
            if let Some(ms) = due {
                earliest = Some(earliest.map_or(ms, |cur| cur.min(ms)));
            }
        }
        earliest
    }

    pub fn sweep_timeouts(&mut self, now: ServerTime) -> Vec<DomainEvent> {
        let mut emitted = Vec::new();
        let task_ids: Vec<TaskId> = self.tasks.keys().cloned().collect();

        for task_id in task_ids {
            let (run_id, state, offer_exp, lease_exp, offer_id, active_attempt) = {
                let t = &self.tasks[&task_id];
                (
                    t.run_id.clone(),
                    t.state,
                    t.offer_expires_at,
                    t.lease_expires_at,
                    t.offer_id.clone(),
                    t.active_attempt_id.clone(),
                )
            };

            if state == TaskState::Offered
                && let Some(exp) = offer_exp
                && now.mono_ms >= exp.mono_ms
                && let Some(expired_offer) = offer_id
            {
                let (rev, epoch) = {
                    let t = self.tasks.get_mut(&task_id).expect("task exists");
                    t.state = TaskState::Queued;
                    t.revision += 1;
                    t.offer_id = None;
                    t.offer_target = None;
                    t.offer_expires_at = None;
                    t.reason_code = Some("OFFER_EXPIRED".to_owned());
                    (t.revision, t.epoch)
                };
                emitted.push(self.push_event(
                    &run_id,
                    Some(task_id.clone()),
                    SessionId::new("daemon"),
                    Some(rev),
                    Some(epoch),
                    DomainEventKind::OfferExpired {
                        offer_id: expired_offer,
                    },
                    now,
                ));
            } else if state == TaskState::Running
                && let Some(exp) = lease_exp
                && now.mono_ms >= exp.mono_ms
            {
                let ev = self.transition_running_to_recovering(
                    &task_id,
                    &run_id,
                    active_attempt,
                    SessionId::new("daemon"),
                    "LEASE_EXPIRED".to_owned(),
                    now,
                );
                emitted.push(ev);
            }
        }
        emitted
    }

    /// Revokes every `Running` lease on restart so stale owners cannot submit after recovery.
    pub fn revoke_running_leases_on_restart(&mut self, now: ServerTime) -> Vec<DomainEvent> {
        let mut emitted = Vec::new();
        let targets: Vec<(TaskId, RunId, Option<AttemptId>)> = self
            .tasks
            .values()
            .filter(|t| t.state == TaskState::Running)
            .map(|t| (t.id.clone(), t.run_id.clone(), t.active_attempt_id.clone()))
            .collect();

        for (task_id, run_id, active_attempt) in targets {
            let ev = self.transition_running_to_recovering(
                &task_id,
                &run_id,
                active_attempt,
                SessionId::new("daemon"),
                "DAEMON_RESTART".to_owned(),
                now,
            );
            emitted.push(ev);
        }
        emitted
    }

    /// Takes a running task away from its owner on the operator's request. The old attempt
    /// can no longer save or submit anything.
    pub fn revoke_for_handoff(
        &mut self,
        run_id: &RunId,
        task_id: &TaskId,
        now: ServerTime,
    ) -> Result<DomainEvent, CoreError> {
        let task = self.get_task_in_run(task_id, run_id)?;
        if task.state != TaskState::Running {
            return Err(CoreError::with_task_context(
                ErrorCode::NotReady,
                "task is not running",
                task.state,
                task.revision,
                task.epoch,
            ));
        }
        let attempt = task.active_attempt_id.clone();
        Ok(self.transition_running_to_recovering(
            task_id,
            run_id,
            attempt,
            SessionId::new("operator"),
            "OPERATOR_HANDOFF".to_owned(),
            now,
        ))
    }

    /// `Recovering -> Queued` after the operator confirmed what the next attempt starts from.
    pub fn requeue_for_handoff(
        &mut self,
        run_id: &RunId,
        task_id: &TaskId,
        reason: String,
        now: ServerTime,
    ) -> Result<DomainEvent, CoreError> {
        let task = self.get_task_in_run(task_id, run_id)?;
        if task.state != TaskState::Recovering {
            return Err(CoreError::with_task_context(
                ErrorCode::NotReady,
                "task is not recovering",
                task.state,
                task.revision,
                task.epoch,
            ));
        }
        let (rev, epoch) = {
            let t = self.tasks.get_mut(task_id).expect("task exists");
            t.state = TaskState::Queued;
            t.revision += 1;
            t.reason_code = Some("OPERATOR_HANDOFF".to_owned());
            (t.revision, t.epoch)
        };
        Ok(self.push_event(
            run_id,
            Some(task_id.clone()),
            SessionId::new("operator"),
            Some(rev),
            Some(epoch),
            DomainEventKind::TaskRequeued { reason },
            now,
        ))
    }

    /// Retires every `Offered` task back to `Queued` on restart so stale monotonic
    /// offer deadlines and offer IDs cannot be claimed after recovery.
    /// Idempotent: calling twice without new offers emits no duplicate events.
    pub fn retire_offers_on_restart(&mut self, now: ServerTime) -> Vec<DomainEvent> {
        let mut emitted = Vec::new();
        let targets: Vec<(TaskId, RunId, crate::ids::OfferId)> = self
            .tasks
            .values()
            .filter_map(|t| {
                if t.state == TaskState::Offered {
                    t.offer_id
                        .clone()
                        .map(|oid| (t.id.clone(), t.run_id.clone(), oid))
                } else {
                    None
                }
            })
            .collect();

        for (task_id, run_id, offer_id) in targets {
            let (rev, epoch) = {
                let t = self.tasks.get_mut(&task_id).expect("task exists");
                t.state = TaskState::Queued;
                t.revision += 1;
                t.offer_id = None;
                t.offer_target = None;
                t.offer_expires_at = None;
                t.reason_code = Some("DAEMON_RESTART_OFFER_RETIRED".to_owned());
                (t.revision, t.epoch)
            };
            emitted.push(self.push_event(
                &run_id,
                Some(task_id),
                SessionId::new("daemon"),
                Some(rev),
                Some(epoch),
                DomainEventKind::OfferExpired { offer_id },
                now,
            ));
        }
        emitted
    }

    /// Renews an active lease without creating an idempotency record,
    /// bumping task revision, or emitting progress events.
    /// Returns `RejectedWithTransition` when the lease has already expired.
    #[allow(clippy::too_many_arguments)]
    pub fn renew_lease_direct(
        &mut self,
        project_id: &ProjectId,
        run_id: &RunId,
        sender: &SessionId,
        task_id: &TaskId,
        attempt_id: &AttemptId,
        epoch: u64,
        now: ServerTime,
    ) -> ApplyDecision {
        let Some(run) = self.runs.get(run_id) else {
            return ApplyDecision::Rejected(CoreError::simple(
                ErrorCode::NotFound,
                "run not found",
            ));
        };
        if &run.project_id != project_id {
            return ApplyDecision::Rejected(CoreError::simple(
                ErrorCode::PolicyDenied,
                "project_id does not match run",
            ));
        }
        if !self.sessions.contains_key(sender) {
            return ApplyDecision::Rejected(CoreError::simple(
                ErrorCode::PolicyDenied,
                "unknown sender session",
            ));
        }
        let (state, rev, current_epoch, active_attempt) =
            match self.require_active_owner(task_id, run_id, sender, attempt_id, epoch) {
                Ok(ok) => ok,
                Err(err) => return ApplyDecision::Rejected(err),
            };
        let lease_exp = self.tasks[task_id].lease_expires_at;
        if let Some(exp) = lease_exp
            && now.mono_ms >= exp.mono_ms
        {
            let ev = self.transition_running_to_recovering(
                task_id,
                run_id,
                Some(active_attempt),
                SessionId::new("daemon"),
                "LEASE_EXPIRED".to_owned(),
                now,
            );
            return ApplyDecision::RejectedWithTransition {
                error: CoreError::with_task_context(
                    ErrorCode::LeaseExpired,
                    "lease expired; task moved to recovering",
                    TaskState::Recovering,
                    ev.revision.unwrap_or(rev + 1),
                    ev.epoch.unwrap_or(current_epoch + 1),
                ),
                events: vec![ev],
            };
        }
        let new_lease_exp = ServerTime {
            utc_ms: now.utc_ms + self.policy.lease_ttl_ms as i64,
            mono_ms: now.mono_ms + self.policy.lease_ttl_ms,
        };
        if let Some(t) = self.tasks.get_mut(task_id) {
            t.lease_expires_at = Some(new_lease_exp);
        }
        if let Some(a) = self.attempts.get_mut(attempt_id) {
            a.lease_expires_at = Some(new_lease_exp);
            a.last_renewed_at_utc_ms = Some(now.utc_ms);
        }
        ApplyDecision::Accepted(ApplyOutcome {
            receipt: CommandReceipt {
                task_id: Some(task_id.clone()),
                state: Some(state),
                revision: Some(rev),
                epoch: Some(current_epoch),
                leader_epoch: self.runs[run_id].leader_epoch,
                offer_id: None,
                attempt_id: Some(attempt_id.clone()),
                lease_expires_at_utc_ms: Some(new_lease_exp.utc_ms),
                replayed: false,
            },
            events: Vec::new(),
        })
    }

    pub fn apply(
        &mut self,
        envelope: CommandEnvelope,
        now: ServerTime,
    ) -> Result<ApplyOutcome, CoreError> {
        match self.apply_decision(envelope, now) {
            ApplyDecision::Accepted(outcome) => Ok(outcome),
            ApplyDecision::Rejected(error)
            | ApplyDecision::RejectedWithTransition { error, .. } => Err(error),
        }
    }

    pub fn apply_decision(&mut self, envelope: CommandEnvelope, now: ServerTime) -> ApplyDecision {
        // SEC-01: Leadership changes require trusted operator authorization and are denied
        // at the session boundary before cached replay, target lookup, epoch disclosure, or mutation.
        if matches!(envelope.command, TaskCommand::SwitchLeader { .. }) {
            return ApplyDecision::Rejected(CoreError::simple(
                ErrorCode::PolicyDenied,
                "leader switch requires trusted operator authorization and is not permitted via session commands",
            ));
        }

        let Some(run) = self.runs.get(&envelope.run_id) else {
            return ApplyDecision::Rejected(CoreError::simple(
                ErrorCode::NotFound,
                "run not found",
            ));
        };
        if run.project_id != envelope.project_id {
            return ApplyDecision::Rejected(CoreError::simple(
                ErrorCode::PolicyDenied,
                "project_id does not match run",
            ));
        }
        if !self.sessions.contains_key(&envelope.sender) {
            return ApplyDecision::Rejected(CoreError::simple(
                ErrorCode::PolicyDenied,
                "unknown sender session",
            ));
        }

        let idem_key = IdempotencyKey {
            project_id: envelope.project_id.clone(),
            run_id: envelope.run_id.clone(),
            sender: envelope.sender.clone(),
            request_id: envelope.request_id.clone(),
        };
        let payload_digest = canonical_payload_digest(&envelope.command);

        if let Some(record) = self.idempotency.get(&idem_key) {
            if record.payload_digest == payload_digest {
                let mut replayed = record.receipt.clone();
                replayed.replayed = true;
                return ApplyDecision::Accepted(ApplyOutcome {
                    receipt: replayed,
                    events: Vec::new(),
                });
            }
            return ApplyDecision::Rejected(CoreError::simple(
                ErrorCode::IdReuse,
                "request_id reused with different command payload",
            ));
        }

        let prev_events_len = self.events.len();
        match self.execute_command(&envelope, now) {
            Ok(outcome) => {
                self.idempotency.insert(
                    idem_key.clone(),
                    IdempotencyRecord {
                        key: idem_key,
                        payload_digest,
                        receipt: outcome.receipt.clone(),
                        recorded_at_utc_ms: now.utc_ms,
                    },
                );
                ApplyDecision::Accepted(outcome)
            }
            Err(error)
                if matches!(
                    error.code,
                    ErrorCode::OfferExpired | ErrorCode::LeaseExpired
                ) && self.events.len() > prev_events_len =>
            {
                let events = self.events[prev_events_len..].to_vec();
                ApplyDecision::RejectedWithTransition { error, events }
            }
            Err(error) => {
                debug_assert_eq!(
                    self.events.len(),
                    prev_events_len,
                    "ordinary rejection must not mutate events"
                );
                ApplyDecision::Rejected(error)
            }
        }
    }
    fn execute_command(
        &mut self,
        env: &CommandEnvelope,
        now: ServerTime,
    ) -> Result<ApplyOutcome, CoreError> {
        match &env.command {
            TaskCommand::CreateTask {
                task_id,
                leader_epoch,
                goal,
                acceptance,
                scope,
                dependencies,
            } => {
                self.require_leader(&env.run_id, &env.sender, *leader_epoch)?;
                if self.tasks.contains_key(task_id) {
                    let t = &self.tasks[task_id];
                    return Err(CoreError::with_task_context(
                        ErrorCode::VersionConflict,
                        "task already exists",
                        t.state,
                        t.revision,
                        t.epoch,
                    ));
                }
                self.validate_dependencies(task_id, &env.run_id, dependencies)?;
                let task = Task {
                    id: task_id.clone(),
                    run_id: env.run_id.clone(),
                    goal: goal.clone(),
                    acceptance: acceptance.clone(),
                    scope: scope.clone(),
                    dependencies: dependencies.clone(),
                    state: TaskState::Queued,
                    revision: 1,
                    epoch: 0,
                    offer_id: None,
                    offer_target: None,
                    offer_expires_at: None,
                    active_attempt_id: None,
                    owner_session_id: None,
                    lease_expires_at: None,
                    last_checkpoint_snapshot_id: None,
                    submitted_snapshot_id: None,
                    submitted_attempt_id: None,
                    accepted_snapshot_id: None,
                    accepted_attempt_id: None,
                    reason_code: None,
                };
                self.tasks.insert(task_id.clone(), task);
                let ev = self.push_event(
                    &env.run_id,
                    Some(task_id.clone()),
                    env.sender.clone(),
                    Some(1),
                    Some(0),
                    DomainEventKind::TaskCreated { goal: goal.clone() },
                    now,
                );
                Ok(ApplyOutcome {
                    receipt: CommandReceipt {
                        task_id: Some(task_id.clone()),
                        state: Some(TaskState::Queued),
                        revision: Some(1),
                        epoch: Some(0),
                        leader_epoch: self.runs[&env.run_id].leader_epoch,
                        offer_id: None,
                        attempt_id: None,
                        lease_expires_at_utc_ms: None,
                        replayed: false,
                    },
                    events: vec![ev],
                })
            }

            TaskCommand::AssignTask {
                task_id,
                leader_epoch,
                expected_revision,
                target,
                offer_id,
                reason: _,
            } => {
                self.require_leader(&env.run_id, &env.sender, *leader_epoch)?;
                if !self.sessions.contains_key(target) {
                    return Err(CoreError::simple(
                        ErrorCode::NotFound,
                        "target session not found",
                    ));
                }
                let task = self.get_task_in_run(task_id, &env.run_id)?;
                Self::check_revision(task, *expected_revision)?;
                if task.state != TaskState::Queued {
                    return Err(CoreError::with_task_context(
                        ErrorCode::VersionConflict,
                        "task must be queued to assign",
                        task.state,
                        task.revision,
                        task.epoch,
                    ));
                }
                for dep in &task.dependencies {
                    if let Some(dep_task) = self.tasks.get(dep) {
                        if dep_task.state != TaskState::Done {
                            return Err(CoreError::with_task_context(
                                ErrorCode::NotReady,
                                format!("dependency {} is not done", dep),
                                task.state,
                                task.revision,
                                task.epoch,
                            ));
                        }
                    } else {
                        return Err(CoreError::simple(
                            ErrorCode::InvalidDependency,
                            format!("dependency {} not found", dep),
                        ));
                    }
                }
                let exp = ServerTime {
                    utc_ms: now.utc_ms + self.policy.offer_ttl_ms as i64,
                    mono_ms: now.mono_ms + self.policy.offer_ttl_ms,
                };
                let (rev, epoch) = {
                    let t = self.tasks.get_mut(task_id).expect("task exists");
                    t.state = TaskState::Offered;
                    t.revision += 1;
                    t.offer_id = Some(offer_id.clone());
                    t.offer_target = Some(target.clone());
                    t.offer_expires_at = Some(exp);
                    t.reason_code = None;
                    (t.revision, t.epoch)
                };
                let ev = self.push_event(
                    &env.run_id,
                    Some(task_id.clone()),
                    env.sender.clone(),
                    Some(rev),
                    Some(epoch),
                    DomainEventKind::TaskOffered {
                        target: target.clone(),
                        offer_id: offer_id.clone(),
                    },
                    now,
                );
                Ok(ApplyOutcome {
                    receipt: CommandReceipt {
                        task_id: Some(task_id.clone()),
                        state: Some(TaskState::Offered),
                        revision: Some(rev),
                        epoch: Some(epoch),
                        leader_epoch: self.runs[&env.run_id].leader_epoch,
                        offer_id: Some(offer_id.clone()),
                        attempt_id: None,
                        lease_expires_at_utc_ms: Some(exp.utc_ms),
                        replayed: false,
                    },
                    events: vec![ev],
                })
            }

            TaskCommand::DeclineOffer {
                task_id,
                offer_id,
                expected_revision,
                reason,
            } => {
                let task = self.get_task_in_run(task_id, &env.run_id)?;
                Self::check_revision(task, *expected_revision)?;
                if task.state != TaskState::Offered || task.offer_id.as_ref() != Some(offer_id) {
                    return Err(CoreError::with_task_context(
                        ErrorCode::VersionConflict,
                        "offer is no longer active",
                        task.state,
                        task.revision,
                        task.epoch,
                    ));
                }
                if task.offer_target.as_ref() != Some(&env.sender) {
                    return Err(CoreError::with_task_context(
                        ErrorCode::PolicyDenied,
                        "only offer target can decline",
                        task.state,
                        task.revision,
                        task.epoch,
                    ));
                }
                let (rev, epoch) = {
                    let t = self.tasks.get_mut(task_id).expect("task exists");
                    t.state = TaskState::Queued;
                    t.revision += 1;
                    t.offer_id = None;
                    t.offer_target = None;
                    t.offer_expires_at = None;
                    t.reason_code = Some("OFFER_DECLINED".to_owned());
                    (t.revision, t.epoch)
                };
                let ev = self.push_event(
                    &env.run_id,
                    Some(task_id.clone()),
                    env.sender.clone(),
                    Some(rev),
                    Some(epoch),
                    DomainEventKind::OfferDeclined {
                        offer_id: offer_id.clone(),
                        reason: reason.clone(),
                    },
                    now,
                );
                Ok(ApplyOutcome {
                    receipt: CommandReceipt {
                        task_id: Some(task_id.clone()),
                        state: Some(TaskState::Queued),
                        revision: Some(rev),
                        epoch: Some(epoch),
                        leader_epoch: self.runs[&env.run_id].leader_epoch,
                        offer_id: None,
                        attempt_id: None,
                        lease_expires_at_utc_ms: None,
                        replayed: false,
                    },
                    events: vec![ev],
                })
            }

            TaskCommand::ClaimTask {
                task_id,
                offer_id,
                expected_revision,
                attempt_id,
            } => {
                let (state, rev, epoch, target, current_offer, offer_exp) = {
                    let t = self.get_task_in_run(task_id, &env.run_id)?;
                    (
                        t.state,
                        t.revision,
                        t.epoch,
                        t.offer_target.clone(),
                        t.offer_id.clone(),
                        t.offer_expires_at,
                    )
                };
                if state != TaskState::Offered || current_offer.as_ref() != Some(offer_id) {
                    return Err(CoreError::with_task_context(
                        ErrorCode::VersionConflict,
                        "task offer is not active",
                        state,
                        rev,
                        epoch,
                    ));
                }
                if target.as_ref() != Some(&env.sender) {
                    return Err(CoreError::with_task_context(
                        ErrorCode::PolicyDenied,
                        "only the addressed recipient can claim this offer",
                        state,
                        rev,
                        epoch,
                    ));
                }
                if rev != *expected_revision {
                    return Err(CoreError::with_task_context(
                        ErrorCode::VersionConflict,
                        "revision mismatch on claim",
                        state,
                        rev,
                        epoch,
                    ));
                }
                if let Some(exp) = offer_exp
                    && now.mono_ms >= exp.mono_ms
                {
                    let (new_rev, new_epoch) = {
                        let t = self.tasks.get_mut(task_id).expect("task exists");
                        t.state = TaskState::Queued;
                        t.revision += 1;
                        t.offer_id = None;
                        t.offer_target = None;
                        t.offer_expires_at = None;
                        t.reason_code = Some("OFFER_EXPIRED".to_owned());
                        (t.revision, t.epoch)
                    };
                    self.push_event(
                        &env.run_id,
                        Some(task_id.clone()),
                        SessionId::new("daemon"),
                        Some(new_rev),
                        Some(new_epoch),
                        DomainEventKind::OfferExpired {
                            offer_id: offer_id.clone(),
                        },
                        now,
                    );
                    return Err(CoreError::with_task_context(
                        ErrorCode::OfferExpired,
                        "offer expired before claim",
                        TaskState::Queued,
                        new_rev,
                        new_epoch,
                    ));
                }
                if self.attempts.contains_key(attempt_id) {
                    return Err(CoreError::with_task_context(
                        ErrorCode::VersionConflict,
                        "attempt_id already exists",
                        state,
                        rev,
                        epoch,
                    ));
                }
                let lease_exp = ServerTime {
                    utc_ms: now.utc_ms + self.policy.lease_ttl_ms as i64,
                    mono_ms: now.mono_ms + self.policy.lease_ttl_ms,
                };
                let (new_rev, new_epoch) = {
                    let t = self.tasks.get_mut(task_id).expect("task exists");
                    t.state = TaskState::Running;
                    t.revision += 1;
                    t.epoch += 1;
                    t.offer_id = None;
                    t.offer_target = None;
                    t.offer_expires_at = None;
                    t.active_attempt_id = Some(attempt_id.clone());
                    t.owner_session_id = Some(env.sender.clone());
                    t.lease_expires_at = Some(lease_exp);
                    t.reason_code = None;
                    (t.revision, t.epoch)
                };
                self.attempts.insert(
                    attempt_id.clone(),
                    Attempt {
                        id: attempt_id.clone(),
                        task_id: task_id.clone(),
                        session_id: env.sender.clone(),
                        epoch: new_epoch,
                        status: AttemptStatus::Active,
                        started_at_utc_ms: now.utc_ms,
                        lease_expires_at: Some(lease_exp),
                        last_renewed_at_utc_ms: None,
                    },
                );
                let ev = self.push_event(
                    &env.run_id,
                    Some(task_id.clone()),
                    env.sender.clone(),
                    Some(new_rev),
                    Some(new_epoch),
                    DomainEventKind::TaskClaimed {
                        attempt_id: attempt_id.clone(),
                        owner: env.sender.clone(),
                    },
                    now,
                );
                Ok(ApplyOutcome {
                    receipt: CommandReceipt {
                        task_id: Some(task_id.clone()),
                        state: Some(TaskState::Running),
                        revision: Some(new_rev),
                        epoch: Some(new_epoch),
                        leader_epoch: self.runs[&env.run_id].leader_epoch,
                        offer_id: None,
                        attempt_id: Some(attempt_id.clone()),
                        lease_expires_at_utc_ms: Some(lease_exp.utc_ms),
                        replayed: false,
                    },
                    events: vec![ev],
                })
            }

            TaskCommand::RenewLease {
                task_id,
                attempt_id,
                epoch,
            } => {
                let (state, rev, current_epoch, active_attempt) = self.require_active_owner(
                    task_id,
                    &env.run_id,
                    &env.sender,
                    attempt_id,
                    *epoch,
                )?;
                let lease_exp = self.tasks[task_id].lease_expires_at;
                if let Some(exp) = lease_exp
                    && now.mono_ms >= exp.mono_ms
                {
                    let ev = self.transition_running_to_recovering(
                        task_id,
                        &env.run_id,
                        Some(active_attempt),
                        SessionId::new("daemon"),
                        "LEASE_EXPIRED".to_owned(),
                        now,
                    );
                    return Err(CoreError::with_task_context(
                        ErrorCode::LeaseExpired,
                        "lease expired; task moved to recovering",
                        TaskState::Recovering,
                        ev.revision.unwrap_or(rev + 1),
                        ev.epoch.unwrap_or(current_epoch + 1),
                    ));
                }
                let new_lease_exp = ServerTime {
                    utc_ms: now.utc_ms + self.policy.lease_ttl_ms as i64,
                    mono_ms: now.mono_ms + self.policy.lease_ttl_ms,
                };
                if let Some(t) = self.tasks.get_mut(task_id) {
                    t.lease_expires_at = Some(new_lease_exp);
                }
                if let Some(a) = self.attempts.get_mut(attempt_id) {
                    a.lease_expires_at = Some(new_lease_exp);
                    a.last_renewed_at_utc_ms = Some(now.utc_ms);
                }
                Ok(ApplyOutcome {
                    receipt: CommandReceipt {
                        task_id: Some(task_id.clone()),
                        state: Some(state),
                        revision: Some(rev),
                        epoch: Some(current_epoch),
                        leader_epoch: self.runs[&env.run_id].leader_epoch,
                        offer_id: None,
                        attempt_id: Some(attempt_id.clone()),
                        lease_expires_at_utc_ms: Some(new_lease_exp.utc_ms),
                        replayed: false,
                    },
                    events: Vec::new(),
                })
            }

            other => self.execute_remaining_command(env, other, now),
        }
    }
    fn execute_remaining_command(
        &mut self,
        env: &CommandEnvelope,
        command: &TaskCommand,
        now: ServerTime,
    ) -> Result<ApplyOutcome, CoreError> {
        match command {
            TaskCommand::SaveCheckpoint {
                task_id,
                attempt_id,
                epoch,
                expected_revision,
                snapshot_id,
                summary,
                snapshot_kind,
            } => {
                let (_state, rev, current_epoch, active_attempt) = self.require_active_owner(
                    task_id,
                    &env.run_id,
                    &env.sender,
                    attempt_id,
                    *epoch,
                )?;
                let lease_exp = self.tasks[task_id].lease_expires_at;
                if let Some(exp) = lease_exp
                    && now.mono_ms >= exp.mono_ms
                {
                    let ev = self.transition_running_to_recovering(
                        task_id,
                        &env.run_id,
                        Some(active_attempt),
                        SessionId::new("daemon"),
                        "LEASE_EXPIRED".to_owned(),
                        now,
                    );
                    return Err(CoreError::with_task_context(
                        ErrorCode::LeaseExpired,
                        "lease expired before checkpoint_save",
                        TaskState::Recovering,
                        ev.revision.unwrap_or(rev + 1),
                        ev.epoch.unwrap_or(current_epoch + 1),
                    ));
                }
                if rev != *expected_revision {
                    return Err(CoreError::with_task_context(
                        ErrorCode::VersionConflict,
                        "revision mismatch on checkpoint_save",
                        TaskState::Running,
                        rev,
                        current_epoch,
                    ));
                }
                if let Some(existing) = self.snapshots.get(snapshot_id) {
                    if &existing.task_id != task_id || &existing.attempt_id != attempt_id {
                        return Err(CoreError::with_task_context(
                            ErrorCode::PolicyDenied,
                            "snapshot_id already belongs to another task or attempt",
                            TaskState::Running,
                            rev,
                            current_epoch,
                        ));
                    }
                    return Err(CoreError::with_task_context(
                        ErrorCode::VersionConflict,
                        "snapshot_id already exists; past checkpoints cannot be overwritten",
                        TaskState::Running,
                        rev,
                        current_epoch,
                    ));
                }
                self.snapshots.insert(
                    snapshot_id.clone(),
                    SnapshotRef {
                        id: snapshot_id.clone(),
                        task_id: task_id.clone(),
                        attempt_id: attempt_id.clone(),
                        kind: *snapshot_kind,
                        created_at_utc_ms: now.utc_ms,
                    },
                );
                let new_rev = {
                    let t = self.tasks.get_mut(task_id).expect("task exists");
                    t.revision += 1;
                    t.last_checkpoint_snapshot_id = Some(snapshot_id.clone());
                    t.revision
                };
                let ev = self.push_event(
                    &env.run_id,
                    Some(task_id.clone()),
                    env.sender.clone(),
                    Some(new_rev),
                    Some(current_epoch),
                    DomainEventKind::CheckpointSaved {
                        attempt_id: attempt_id.clone(),
                        snapshot_id: snapshot_id.clone(),
                        summary: summary.clone(),
                    },
                    now,
                );
                Ok(ApplyOutcome {
                    receipt: CommandReceipt {
                        task_id: Some(task_id.clone()),
                        state: Some(TaskState::Running),
                        revision: Some(new_rev),
                        epoch: Some(current_epoch),
                        leader_epoch: self.runs[&env.run_id].leader_epoch,
                        offer_id: None,
                        attempt_id: Some(attempt_id.clone()),
                        lease_expires_at_utc_ms: lease_exp.map(|t| t.utc_ms),
                        replayed: false,
                    },
                    events: vec![ev],
                })
            }

            TaskCommand::SubmitTask {
                task_id,
                attempt_id,
                epoch,
                expected_revision,
                snapshot_id,
            } => {
                let (_state, rev, current_epoch, active_attempt) = self.require_active_owner(
                    task_id,
                    &env.run_id,
                    &env.sender,
                    attempt_id,
                    *epoch,
                )?;
                let lease_exp = self.tasks[task_id].lease_expires_at;
                if let Some(exp) = lease_exp
                    && now.mono_ms >= exp.mono_ms
                {
                    let ev = self.transition_running_to_recovering(
                        task_id,
                        &env.run_id,
                        Some(active_attempt),
                        SessionId::new("daemon"),
                        "LEASE_EXPIRED".to_owned(),
                        now,
                    );
                    return Err(CoreError::with_task_context(
                        ErrorCode::LeaseExpired,
                        "lease expired before submit",
                        TaskState::Recovering,
                        ev.revision.unwrap_or(rev + 1),
                        ev.epoch.unwrap_or(current_epoch + 1),
                    ));
                }
                if rev != *expected_revision {
                    return Err(CoreError::with_task_context(
                        ErrorCode::VersionConflict,
                        "revision mismatch on submit",
                        TaskState::Running,
                        rev,
                        current_epoch,
                    ));
                }
                match self.snapshots.get(snapshot_id) {
                    None => {
                        return Err(CoreError::with_task_context(
                            ErrorCode::SnapshotMissing,
                            "submitted snapshot_id is not registered",
                            TaskState::Running,
                            rev,
                            current_epoch,
                        ));
                    }
                    Some(snap) if &snap.task_id != task_id || &snap.attempt_id != attempt_id => {
                        return Err(CoreError::with_task_context(
                            ErrorCode::PolicyDenied,
                            "cannot submit snapshot belonging to another task or attempt",
                            TaskState::Running,
                            rev,
                            current_epoch,
                        ));
                    }
                    Some(_) => {}
                }
                if self.tasks[task_id].last_checkpoint_snapshot_id.as_ref() != Some(snapshot_id) {
                    return Err(CoreError::with_task_context(
                        ErrorCode::SnapshotMissing,
                        "only the latest checkpoint of the active attempt can be submitted",
                        TaskState::Running,
                        rev,
                        current_epoch,
                    ));
                }
                let new_rev = {
                    let t = self.tasks.get_mut(task_id).expect("task exists");
                    t.state = TaskState::Review;
                    t.revision += 1;
                    t.owner_session_id = None;
                    t.active_attempt_id = None;
                    t.lease_expires_at = None;
                    t.submitted_attempt_id = Some(attempt_id.clone());
                    t.submitted_snapshot_id = Some(snapshot_id.clone());
                    t.revision
                };
                if let Some(a) = self.attempts.get_mut(attempt_id) {
                    a.status = AttemptStatus::Submitted;
                    a.lease_expires_at = None;
                }
                let ev = self.push_event(
                    &env.run_id,
                    Some(task_id.clone()),
                    env.sender.clone(),
                    Some(new_rev),
                    Some(current_epoch),
                    DomainEventKind::TaskSubmitted {
                        attempt_id: attempt_id.clone(),
                        snapshot_id: snapshot_id.clone(),
                    },
                    now,
                );
                Ok(ApplyOutcome {
                    receipt: CommandReceipt {
                        task_id: Some(task_id.clone()),
                        state: Some(TaskState::Review),
                        revision: Some(new_rev),
                        epoch: Some(current_epoch),
                        leader_epoch: self.runs[&env.run_id].leader_epoch,
                        offer_id: None,
                        attempt_id: Some(attempt_id.clone()),
                        lease_expires_at_utc_ms: None,
                        replayed: false,
                    },
                    events: vec![ev],
                })
            }

            TaskCommand::ReviewTask {
                task_id,
                leader_epoch,
                expected_revision,
                snapshot_id,
                verdict,
                notes,
            } => {
                self.require_leader(&env.run_id, &env.sender, *leader_epoch)?;
                let (state, rev, epoch, accepted_attempt, submitted_attempt, submitted_snap) = {
                    let t = self.get_task_in_run(task_id, &env.run_id)?;
                    (
                        t.state,
                        t.revision,
                        t.epoch,
                        t.accepted_attempt_id.clone(),
                        t.submitted_attempt_id.clone(),
                        t.submitted_snapshot_id.clone(),
                    )
                };
                if accepted_attempt.is_some() || state == TaskState::Done {
                    return Err(CoreError::with_task_context(
                        ErrorCode::AlreadyAccepted,
                        "task already has an accepted result",
                        state,
                        rev,
                        epoch,
                    ));
                }
                if state != TaskState::Review {
                    return Err(CoreError::with_task_context(
                        ErrorCode::VersionConflict,
                        "task is not in review state",
                        state,
                        rev,
                        epoch,
                    ));
                }
                if rev != *expected_revision {
                    return Err(CoreError::with_task_context(
                        ErrorCode::VersionConflict,
                        "revision mismatch on review",
                        state,
                        rev,
                        epoch,
                    ));
                }
                if submitted_snap.as_ref() != Some(snapshot_id) {
                    return Err(CoreError::with_task_context(
                        ErrorCode::SnapshotMissing,
                        "review snapshot_id does not match submitted snapshot",
                        state,
                        rev,
                        epoch,
                    ));
                }
                let attempt_id = submitted_attempt.ok_or_else(|| {
                    CoreError::with_task_context(
                        ErrorCode::NotReady,
                        "no submitted attempt found",
                        state,
                        rev,
                        epoch,
                    )
                })?;
                match verdict {
                    ReviewVerdict::Approve => {
                        let (new_rev, new_epoch) = {
                            let t = self.tasks.get_mut(task_id).expect("task exists");
                            t.state = TaskState::Done;
                            t.revision += 1;
                            t.epoch += 1;
                            t.accepted_attempt_id = Some(attempt_id.clone());
                            t.accepted_snapshot_id = Some(snapshot_id.clone());
                            (t.revision, t.epoch)
                        };
                        if let Some(a) = self.attempts.get_mut(&attempt_id) {
                            a.status = AttemptStatus::Accepted;
                        }
                        let ev = self.push_event(
                            &env.run_id,
                            Some(task_id.clone()),
                            env.sender.clone(),
                            Some(new_rev),
                            Some(new_epoch),
                            DomainEventKind::TaskAccepted {
                                attempt_id: attempt_id.clone(),
                                snapshot_id: snapshot_id.clone(),
                            },
                            now,
                        );
                        Ok(ApplyOutcome {
                            receipt: CommandReceipt {
                                task_id: Some(task_id.clone()),
                                state: Some(TaskState::Done),
                                revision: Some(new_rev),
                                epoch: Some(new_epoch),
                                leader_epoch: self.runs[&env.run_id].leader_epoch,
                                offer_id: None,
                                attempt_id: Some(attempt_id),
                                lease_expires_at_utc_ms: None,
                                replayed: false,
                            },
                            events: vec![ev],
                        })
                    }
                    ReviewVerdict::Reject => {
                        let (new_rev, new_epoch) = {
                            let t = self.tasks.get_mut(task_id).expect("task exists");
                            t.state = TaskState::Queued;
                            t.revision += 1;
                            t.epoch += 1;
                            t.submitted_attempt_id = None;
                            t.submitted_snapshot_id = None;
                            t.reason_code = Some("REVIEW_REJECTED".to_owned());
                            (t.revision, t.epoch)
                        };
                        if let Some(a) = self.attempts.get_mut(&attempt_id) {
                            a.status = AttemptStatus::Rejected;
                        }
                        let ev = self.push_event(
                            &env.run_id,
                            Some(task_id.clone()),
                            env.sender.clone(),
                            Some(new_rev),
                            Some(new_epoch),
                            DomainEventKind::TaskRejected {
                                attempt_id: attempt_id.clone(),
                                snapshot_id: snapshot_id.clone(),
                                notes: notes.clone(),
                            },
                            now,
                        );
                        Ok(ApplyOutcome {
                            receipt: CommandReceipt {
                                task_id: Some(task_id.clone()),
                                state: Some(TaskState::Queued),
                                revision: Some(new_rev),
                                epoch: Some(new_epoch),
                                leader_epoch: self.runs[&env.run_id].leader_epoch,
                                offer_id: None,
                                attempt_id: Some(attempt_id),
                                lease_expires_at_utc_ms: None,
                                replayed: false,
                            },
                            events: vec![ev],
                        })
                    }
                }
            }

            TaskCommand::CancelTask {
                task_id,
                leader_epoch,
                expected_revision,
                reason,
            } => {
                self.require_leader(&env.run_id, &env.sender, *leader_epoch)?;
                let (state, rev, epoch, active_attempt) = {
                    let t = self.get_task_in_run(task_id, &env.run_id)?;
                    (t.state, t.revision, t.epoch, t.active_attempt_id.clone())
                };
                if state.is_terminal() {
                    return Err(CoreError::with_task_context(
                        ErrorCode::VersionConflict,
                        "task is already terminal",
                        state,
                        rev,
                        epoch,
                    ));
                }
                if rev != *expected_revision {
                    return Err(CoreError::with_task_context(
                        ErrorCode::VersionConflict,
                        "revision mismatch on cancel",
                        state,
                        rev,
                        epoch,
                    ));
                }
                let (new_rev, new_epoch) = {
                    let t = self.tasks.get_mut(task_id).expect("task exists");
                    t.state = TaskState::Cancelled;
                    t.revision += 1;
                    t.epoch += 1;
                    t.offer_id = None;
                    t.offer_target = None;
                    t.offer_expires_at = None;
                    t.owner_session_id = None;
                    t.active_attempt_id = None;
                    t.lease_expires_at = None;
                    t.reason_code = Some("CANCELLED".to_owned());
                    (t.revision, t.epoch)
                };
                if let Some(att_id) = active_attempt
                    && let Some(a) = self.attempts.get_mut(&att_id)
                {
                    a.status = AttemptStatus::Revoked;
                    a.lease_expires_at = None;
                }
                let ev = self.push_event(
                    &env.run_id,
                    Some(task_id.clone()),
                    env.sender.clone(),
                    Some(new_rev),
                    Some(new_epoch),
                    DomainEventKind::TaskCancelled {
                        reason: reason.clone(),
                    },
                    now,
                );
                Ok(ApplyOutcome {
                    receipt: CommandReceipt {
                        task_id: Some(task_id.clone()),
                        state: Some(TaskState::Cancelled),
                        revision: Some(new_rev),
                        epoch: Some(new_epoch),
                        leader_epoch: self.runs[&env.run_id].leader_epoch,
                        offer_id: None,
                        attempt_id: None,
                        lease_expires_at_utc_ms: None,
                        replayed: false,
                    },
                    events: vec![ev],
                })
            }

            TaskCommand::SwitchLeader { .. } => Err(CoreError::simple(
                ErrorCode::PolicyDenied,
                "leader switch requires trusted operator authorization and is not permitted via session commands",
            )),

            _ => unreachable!("handled in execute_command"),
        }
    }

    fn require_leader(
        &self,
        run_id: &RunId,
        sender: &SessionId,
        provided_epoch: u64,
    ) -> Result<(), CoreError> {
        let run = self
            .runs
            .get(run_id)
            .ok_or_else(|| CoreError::simple(ErrorCode::NotFound, "run not found"))?;
        if run.leader_session_id.as_ref() != Some(sender) {
            return Err(CoreError::simple(
                ErrorCode::PolicyDenied,
                "sender is not the active leader",
            ));
        }
        if run.leader_epoch != provided_epoch {
            return Err(CoreError::simple(
                ErrorCode::StaleOwner,
                format!(
                    "stale leader_epoch: provided {}, current {}",
                    provided_epoch, run.leader_epoch
                ),
            ));
        }
        Ok(())
    }

    fn get_task_in_run(&self, task_id: &TaskId, run_id: &RunId) -> Result<&Task, CoreError> {
        let task = self
            .tasks
            .get(task_id)
            .ok_or_else(|| CoreError::simple(ErrorCode::NotFound, "task not found"))?;
        if &task.run_id != run_id {
            return Err(CoreError::simple(
                ErrorCode::PolicyDenied,
                "task does not belong to run",
            ));
        }
        Ok(task)
    }

    fn check_revision(task: &Task, expected: u64) -> Result<(), CoreError> {
        if task.revision != expected {
            return Err(CoreError::with_task_context(
                ErrorCode::VersionConflict,
                format!(
                    "revision conflict: expected {}, current {}",
                    expected, task.revision
                ),
                task.state,
                task.revision,
                task.epoch,
            ));
        }
        Ok(())
    }

    fn require_active_owner(
        &self,
        task_id: &TaskId,
        run_id: &RunId,
        sender: &SessionId,
        attempt_id: &AttemptId,
        epoch: u64,
    ) -> Result<(TaskState, u64, u64, AttemptId), CoreError> {
        let task = self.get_task_in_run(task_id, run_id)?;
        if task.state != TaskState::Running {
            return Err(CoreError::with_task_context(
                ErrorCode::StaleOwner,
                "task is not running",
                task.state,
                task.revision,
                task.epoch,
            ));
        }
        if task.epoch != epoch
            || task.owner_session_id.as_ref() != Some(sender)
            || task.active_attempt_id.as_ref() != Some(attempt_id)
        {
            return Err(CoreError::with_task_context(
                ErrorCode::StaleOwner,
                "stale owner, attempt_id, or epoch",
                task.state,
                task.revision,
                task.epoch,
            ));
        }
        Ok((task.state, task.revision, task.epoch, attempt_id.clone()))
    }

    fn validate_dependencies(
        &self,
        new_task_id: &TaskId,
        run_id: &RunId,
        deps: &[TaskId],
    ) -> Result<(), CoreError> {
        let mut seen = BTreeSet::new();
        for dep in deps {
            if dep == new_task_id {
                return Err(CoreError::simple(
                    ErrorCode::InvalidDependency,
                    "task cannot depend on itself",
                ));
            }
            if !seen.insert(dep) {
                continue;
            }
            let dep_task = self.tasks.get(dep).ok_or_else(|| {
                CoreError::simple(
                    ErrorCode::InvalidDependency,
                    format!("dependency {} does not exist", dep),
                )
            })?;
            if &dep_task.run_id != run_id {
                return Err(CoreError::simple(
                    ErrorCode::PolicyDenied,
                    "cross-run dependency denied",
                ));
            }
        }
        Ok(())
    }

    fn transition_running_to_recovering(
        &mut self,
        task_id: &TaskId,
        run_id: &RunId,
        previous_attempt: Option<AttemptId>,
        actor: SessionId,
        reason: String,
        now: ServerTime,
    ) -> DomainEvent {
        let (new_rev, new_epoch) = {
            let t = self.tasks.get_mut(task_id).expect("task exists");
            t.state = TaskState::Recovering;
            t.revision += 1;
            t.epoch += 1;
            t.owner_session_id = None;
            t.active_attempt_id = None;
            t.lease_expires_at = None;
            t.reason_code = Some(reason.clone());
            (t.revision, t.epoch)
        };
        if let Some(ref att_id) = previous_attempt
            && let Some(a) = self.attempts.get_mut(att_id)
        {
            a.status = AttemptStatus::Revoked;
            a.lease_expires_at = None;
        }
        self.push_event(
            run_id,
            Some(task_id.clone()),
            actor,
            Some(new_rev),
            Some(new_epoch),
            DomainEventKind::TaskRecovering {
                previous_attempt_id: previous_attempt,
                reason,
            },
            now,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn push_event(
        &mut self,
        run_id: &RunId,
        task_id: Option<TaskId>,
        actor: SessionId,
        revision: Option<u64>,
        epoch: Option<u64>,
        kind: DomainEventKind,
        now: ServerTime,
    ) -> DomainEvent {
        let seq = {
            let run = self.runs.get_mut(run_id).expect("run exists");
            let s = run.next_seq;
            run.next_seq += 1;
            s
        };
        let event = DomainEvent {
            event_id: EventId::new(format!("ev-{}-{}", run_id, seq)),
            run_id: run_id.clone(),
            seq,
            task_id,
            actor,
            revision,
            epoch,
            kind,
            occurred_at_utc_ms: now.utc_ms,
        };
        self.events.push(event.clone());
        event
    }
}

/// Deterministic 128-bit FNV-1a digest over canonical JSON for payload comparison.
pub fn canonical_payload_digest(command: &TaskCommand) -> String {
    let bytes = serde_json::to_vec(command).expect("TaskCommand serialization cannot fail");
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
#[cfg(test)]
mod tests {
    use super::*;
    use crate::ids::OfferId;
    use crate::time::{Clock, ManualClock};
    use crate::types::{QuotaSignal, RunStatus, SessionCapabilities, SessionStatus};

    fn setup_engine() -> (
        CoreEngine,
        ManualClock,
        ProjectId,
        RunId,
        SessionId,
        SessionId,
        SessionId,
    ) {
        let clock = ManualClock::new(1_700_000_000_000);
        let project_id = ProjectId::new("proj-1");
        let run_id = RunId::new("run-1");
        let leader = SessionId::new("sim-codex");
        let worker1 = SessionId::new("sim-deepseek");
        let worker2 = SessionId::new("sim-other");

        let mut engine = CoreEngine::new(LeasePolicy::default());
        engine.register_run(Run {
            id: run_id.clone(),
            project_id: project_id.clone(),
            goal: "Test run".to_owned(),
            leader_session_id: Some(leader.clone()),
            leader_epoch: 1,
            next_seq: 1,
            status: RunStatus::Active,
        });
        for (id, name, is_leader) in [
            (&leader, "Codex", true),
            (&worker1, "DeepSeek", false),
            (&worker2, "Other", false),
        ] {
            engine.register_session(SessionInfo {
                id: id.clone(),
                display_name: name.to_owned(),
                client_kind: "sim".to_owned(),
                model_label: "local-sim".to_owned(),
                is_leader,
                status: SessionStatus::Idle,
                capabilities: SessionCapabilities::simulator(),
                quota: QuotaSignal::Unknown {
                    reason: "no signal".to_owned(),
                },
            });
        }

        let create = CommandEnvelope {
            project_id: project_id.clone(),
            run_id: run_id.clone(),
            sender: leader.clone(),
            request_id: RequestId::new("req-create"),
            command: TaskCommand::CreateTask {
                task_id: TaskId::new("t-1"),
                leader_epoch: 1,
                goal: "Implement filter".to_owned(),
                acceptance: vec!["unit tests pass".to_owned()],
                scope: vec!["src/".to_owned()],
                dependencies: vec![],
            },
        };
        engine.apply(create, clock.now()).unwrap();
        (engine, clock, project_id, run_id, leader, worker1, worker2)
    }

    #[allow(clippy::too_many_arguments)]
    fn assign_to(
        engine: &mut CoreEngine,
        clock: &ManualClock,
        project_id: &ProjectId,
        run_id: &RunId,
        leader: &SessionId,
        target: &SessionId,
        expected_rev: u64,
        offer_id: &str,
        req_id: &str,
    ) {
        engine
            .apply(
                CommandEnvelope {
                    project_id: project_id.clone(),
                    run_id: run_id.clone(),
                    sender: leader.clone(),
                    request_id: RequestId::new(req_id),
                    command: TaskCommand::AssignTask {
                        task_id: TaskId::new("t-1"),
                        leader_epoch: 1,
                        expected_revision: expected_rev,
                        target: target.clone(),
                        offer_id: OfferId::new(offer_id),
                        reason: Some("assigned".to_owned()),
                    },
                },
                clock.now(),
            )
            .unwrap();
    }

    #[test]
    fn race_two_claimants_only_one_wins() {
        let (mut engine, clock, proj, run, leader, w1, w2) = setup_engine();
        assign_to(
            &mut engine,
            &clock,
            &proj,
            &run,
            &leader,
            &w1,
            1,
            "off-1",
            "req-assign",
        );

        let err = engine
            .apply(
                CommandEnvelope {
                    project_id: proj.clone(),
                    run_id: run.clone(),
                    sender: w2,
                    request_id: RequestId::new("req-stranger"),
                    command: TaskCommand::ClaimTask {
                        task_id: TaskId::new("t-1"),
                        offer_id: OfferId::new("off-1"),
                        expected_revision: 2,
                        attempt_id: AttemptId::new("att-bad"),
                    },
                },
                clock.now(),
            )
            .unwrap_err();
        assert_eq!(err.code, ErrorCode::PolicyDenied);

        let win = engine
            .apply(
                CommandEnvelope {
                    project_id: proj.clone(),
                    run_id: run.clone(),
                    sender: w1.clone(),
                    request_id: RequestId::new("req-claim-1"),
                    command: TaskCommand::ClaimTask {
                        task_id: TaskId::new("t-1"),
                        offer_id: OfferId::new("off-1"),
                        expected_revision: 2,
                        attempt_id: AttemptId::new("att-1"),
                    },
                },
                clock.now(),
            )
            .unwrap();
        assert_eq!(win.receipt.state, Some(TaskState::Running));
        assert_eq!(win.receipt.revision, Some(3));
        assert_eq!(win.receipt.epoch, Some(1));

        let err2 = engine
            .apply(
                CommandEnvelope {
                    project_id: proj,
                    run_id: run,
                    sender: w1,
                    request_id: RequestId::new("req-claim-2"),
                    command: TaskCommand::ClaimTask {
                        task_id: TaskId::new("t-1"),
                        offer_id: OfferId::new("off-1"),
                        expected_revision: 2,
                        attempt_id: AttemptId::new("att-2"),
                    },
                },
                clock.now(),
            )
            .unwrap_err();
        assert_eq!(err2.code, ErrorCode::VersionConflict);
        assert_eq!(err2.current_state, Some(TaskState::Running));
        assert_eq!(err2.current_revision, Some(3));
        assert_eq!(err2.current_epoch, Some(1));
    }

    #[test]
    fn idempotency_replay_and_reuse_conflict() {
        let (mut engine, clock, proj, run, leader, w1, _w2) = setup_engine();
        assign_to(
            &mut engine,
            &clock,
            &proj,
            &run,
            &leader,
            &w1,
            1,
            "off-1",
            "req-assign",
        );

        let cmd = CommandEnvelope {
            project_id: proj.clone(),
            run_id: run.clone(),
            sender: w1.clone(),
            request_id: RequestId::new("req-claim"),
            command: TaskCommand::ClaimTask {
                task_id: TaskId::new("t-1"),
                offer_id: OfferId::new("off-1"),
                expected_revision: 2,
                attempt_id: AttemptId::new("att-1"),
            },
        };
        let first = engine.apply(cmd.clone(), clock.now()).unwrap();
        let events_before = engine.events().len();
        let original_lease = engine.task(&TaskId::new("t-1")).unwrap().lease_expires_at;

        clock.advance_ms(20_000);
        let replay = engine.apply(cmd, clock.now()).unwrap();
        assert!(replay.receipt.replayed);
        assert_eq!(replay.receipt.attempt_id, first.receipt.attempt_id);
        assert!(replay.events.is_empty());
        assert_eq!(engine.events().len(), events_before);
        assert_eq!(
            engine.task(&TaskId::new("t-1")).unwrap().lease_expires_at,
            original_lease
        );

        let reuse = CommandEnvelope {
            project_id: proj,
            run_id: run,
            sender: w1,
            request_id: RequestId::new("req-claim"),
            command: TaskCommand::DeclineOffer {
                task_id: TaskId::new("t-1"),
                offer_id: OfferId::new("off-1"),
                expected_revision: 2,
                reason: Some("changed mind".to_owned()),
            },
        };
        let err = engine.apply(reuse, clock.now()).unwrap_err();
        assert_eq!(err.code, ErrorCode::IdReuse);
    }

    #[test]
    fn lease_exact_boundary_expiry_moves_to_recovering() {
        let (mut engine, clock, proj, run, leader, w1, _w2) = setup_engine();
        assign_to(
            &mut engine,
            &clock,
            &proj,
            &run,
            &leader,
            &w1,
            1,
            "off-1",
            "req-assign",
        );
        engine
            .apply(
                CommandEnvelope {
                    project_id: proj.clone(),
                    run_id: run.clone(),
                    sender: w1.clone(),
                    request_id: RequestId::new("req-claim"),
                    command: TaskCommand::ClaimTask {
                        task_id: TaskId::new("t-1"),
                        offer_id: OfferId::new("off-1"),
                        expected_revision: 2,
                        attempt_id: AttemptId::new("att-1"),
                    },
                },
                clock.now(),
            )
            .unwrap();

        clock.advance_ms(59_999);
        let renew = engine
            .apply(
                CommandEnvelope {
                    project_id: proj.clone(),
                    run_id: run.clone(),
                    sender: w1.clone(),
                    request_id: RequestId::new("req-renew-ok"),
                    command: TaskCommand::RenewLease {
                        task_id: TaskId::new("t-1"),
                        attempt_id: AttemptId::new("att-1"),
                        epoch: 1,
                    },
                },
                clock.now(),
            )
            .unwrap();
        assert_eq!(renew.receipt.revision, Some(3));
        assert!(renew.events.is_empty());

        clock.advance_ms(60_000);
        let err = engine
            .apply(
                CommandEnvelope {
                    project_id: proj,
                    run_id: run,
                    sender: w1,
                    request_id: RequestId::new("req-renew-late"),
                    command: TaskCommand::RenewLease {
                        task_id: TaskId::new("t-1"),
                        attempt_id: AttemptId::new("att-1"),
                        epoch: 1,
                    },
                },
                clock.now(),
            )
            .unwrap_err();
        assert_eq!(err.code, ErrorCode::LeaseExpired);
        let task = engine.task(&TaskId::new("t-1")).unwrap();
        assert_eq!(task.state, TaskState::Recovering);
        assert_eq!(task.epoch, 2);
        assert_eq!(task.owner_session_id, None);
    }

    #[test]
    fn stale_owner_foreign_snapshot_and_no_double_accept() {
        let (mut engine, clock, proj, run, leader, w1, _w2) = setup_engine();
        assign_to(
            &mut engine,
            &clock,
            &proj,
            &run,
            &leader,
            &w1,
            1,
            "off-1",
            "req-assign",
        );
        engine
            .apply(
                CommandEnvelope {
                    project_id: proj.clone(),
                    run_id: run.clone(),
                    sender: w1.clone(),
                    request_id: RequestId::new("req-claim"),
                    command: TaskCommand::ClaimTask {
                        task_id: TaskId::new("t-1"),
                        offer_id: OfferId::new("off-1"),
                        expected_revision: 2,
                        attempt_id: AttemptId::new("att-1"),
                    },
                },
                clock.now(),
            )
            .unwrap();

        engine
            .apply(
                CommandEnvelope {
                    project_id: proj.clone(),
                    run_id: run.clone(),
                    sender: w1.clone(),
                    request_id: RequestId::new("req-cp"),
                    command: TaskCommand::SaveCheckpoint {
                        task_id: TaskId::new("t-1"),
                        attempt_id: AttemptId::new("att-1"),
                        epoch: 1,
                        expected_revision: 3,
                        snapshot_id: SnapshotId::new("snap-1"),
                        summary: "filter done".to_owned(),
                        snapshot_kind: crate::SnapshotRefKind::SyntheticTestRef,
                    },
                },
                clock.now(),
            )
            .unwrap();

        let bad_snap = engine
            .apply(
                CommandEnvelope {
                    project_id: proj.clone(),
                    run_id: run.clone(),
                    sender: w1.clone(),
                    request_id: RequestId::new("req-sub-bad"),
                    command: TaskCommand::SubmitTask {
                        task_id: TaskId::new("t-1"),
                        attempt_id: AttemptId::new("att-1"),
                        epoch: 1,
                        expected_revision: 4,
                        snapshot_id: SnapshotId::new("snap-missing"),
                    },
                },
                clock.now(),
            )
            .unwrap_err();
        assert_eq!(bad_snap.code, ErrorCode::SnapshotMissing);

        let stale = engine
            .apply(
                CommandEnvelope {
                    project_id: proj.clone(),
                    run_id: run.clone(),
                    sender: w1.clone(),
                    request_id: RequestId::new("req-sub-stale"),
                    command: TaskCommand::SubmitTask {
                        task_id: TaskId::new("t-1"),
                        attempt_id: AttemptId::new("att-1"),
                        epoch: 0,
                        expected_revision: 4,
                        snapshot_id: SnapshotId::new("snap-1"),
                    },
                },
                clock.now(),
            )
            .unwrap_err();
        assert_eq!(stale.code, ErrorCode::StaleOwner);

        engine
            .apply(
                CommandEnvelope {
                    project_id: proj.clone(),
                    run_id: run.clone(),
                    sender: w1,
                    request_id: RequestId::new("req-sub-ok"),
                    command: TaskCommand::SubmitTask {
                        task_id: TaskId::new("t-1"),
                        attempt_id: AttemptId::new("att-1"),
                        epoch: 1,
                        expected_revision: 4,
                        snapshot_id: SnapshotId::new("snap-1"),
                    },
                },
                clock.now(),
            )
            .unwrap();

        let wrong_rev = engine
            .apply(
                CommandEnvelope {
                    project_id: proj.clone(),
                    run_id: run.clone(),
                    sender: leader.clone(),
                    request_id: RequestId::new("req-rev-bad"),
                    command: TaskCommand::ReviewTask {
                        task_id: TaskId::new("t-1"),
                        leader_epoch: 1,
                        expected_revision: 5,
                        snapshot_id: SnapshotId::new("snap-other"),
                        verdict: ReviewVerdict::Approve,
                        notes: None,
                    },
                },
                clock.now(),
            )
            .unwrap_err();
        assert_eq!(wrong_rev.code, ErrorCode::SnapshotMissing);

        let ok = engine
            .apply(
                CommandEnvelope {
                    project_id: proj.clone(),
                    run_id: run.clone(),
                    sender: leader.clone(),
                    request_id: RequestId::new("req-rev-ok"),
                    command: TaskCommand::ReviewTask {
                        task_id: TaskId::new("t-1"),
                        leader_epoch: 1,
                        expected_revision: 5,
                        snapshot_id: SnapshotId::new("snap-1"),
                        verdict: ReviewVerdict::Approve,
                        notes: Some("looks good".to_owned()),
                    },
                },
                clock.now(),
            )
            .unwrap();
        assert_eq!(ok.receipt.state, Some(TaskState::Done));

        let double = engine
            .apply(
                CommandEnvelope {
                    project_id: proj,
                    run_id: run,
                    sender: leader,
                    request_id: RequestId::new("req-rev-2"),
                    command: TaskCommand::ReviewTask {
                        task_id: TaskId::new("t-1"),
                        leader_epoch: 1,
                        expected_revision: 6,
                        snapshot_id: SnapshotId::new("snap-1"),
                        verdict: ReviewVerdict::Approve,
                        notes: None,
                    },
                },
                clock.now(),
            )
            .unwrap_err();
        assert_eq!(double.code, ErrorCode::AlreadyAccepted);
    }

    #[test]
    fn decline_offer_and_cancel_task() {
        let (mut engine, clock, proj, run, leader, w1, _w2) = setup_engine();
        assign_to(
            &mut engine,
            &clock,
            &proj,
            &run,
            &leader,
            &w1,
            1,
            "off-1",
            "req-a1",
        );

        let declined = engine
            .apply(
                CommandEnvelope {
                    project_id: proj.clone(),
                    run_id: run.clone(),
                    sender: w1,
                    request_id: RequestId::new("req-decline"),
                    command: TaskCommand::DeclineOffer {
                        task_id: TaskId::new("t-1"),
                        offer_id: OfferId::new("off-1"),
                        expected_revision: 2,
                        reason: Some("busy".to_owned()),
                    },
                },
                clock.now(),
            )
            .unwrap();
        assert_eq!(declined.receipt.state, Some(TaskState::Queued));

        let cancelled = engine
            .apply(
                CommandEnvelope {
                    project_id: proj,
                    run_id: run,
                    sender: leader,
                    request_id: RequestId::new("req-cancel"),
                    command: TaskCommand::CancelTask {
                        task_id: TaskId::new("t-1"),
                        leader_epoch: 1,
                        expected_revision: 3,
                        reason: "no longer needed".to_owned(),
                    },
                },
                clock.now(),
            )
            .unwrap();
        assert_eq!(cancelled.receipt.state, Some(TaskState::Cancelled));
    }

    fn assert_snapshot_unchanged(before: &EngineSnapshot, after: &EngineSnapshot) {
        assert_eq!(after.runs, before.runs, "runs changed");
        assert_eq!(after.sessions, before.sessions, "sessions changed");
        assert_eq!(after.tasks, before.tasks, "tasks changed");
        assert_eq!(after.attempts, before.attempts, "attempts changed");
        assert_eq!(after.events, before.events, "events changed");
        assert_eq!(after.idempotency, before.idempotency, "idempotency changed");
    }

    fn setup_two_runs_for_sec01() -> (
        CoreEngine,
        ManualClock,
        ProjectId,
        RunId,
        RunId,
        SessionId,
        SessionId,
        SessionId,
        SessionId,
    ) {
        let (mut engine, clock, proj, run1, leader1, w1, w2) = setup_engine();
        let run2 = RunId::new("run-2");
        let leader2 = SessionId::new("sim-run2-leader");
        engine.register_run(Run {
            id: run2.clone(),
            project_id: proj.clone(),
            goal: "Awaiting operator run".to_owned(),
            leader_session_id: None,
            leader_epoch: 3,
            next_seq: 1,
            status: RunStatus::AwaitingOperator,
        });
        engine.register_session(SessionInfo {
            id: leader2.clone(),
            display_name: "Run2 Leader".to_owned(),
            client_kind: "sim".to_owned(),
            model_label: "local-sim".to_owned(),
            is_leader: true,
            status: SessionStatus::Idle,
            capabilities: SessionCapabilities::simulator(),
            quota: QuotaSignal::Unknown {
                reason: "none".to_owned(),
            },
        });
        (engine, clock, proj, run1, run2, leader1, w1, w2, leader2)
    }

    #[test]
    fn sec01_session_switch_leader_always_denied_with_uniform_policy_denial_and_no_mutation() {
        let (mut engine, clock, proj, run1, run2, leader1, w1, w2, _leader2) =
            setup_two_runs_for_sec01();
        let before = engine.export_snapshot();

        let cases = vec![
            ("worker_self", run1.clone(), w1.clone(), 1, Some(w1.clone())),
            (
                "active_leader_reassign",
                run1.clone(),
                leader1.clone(),
                1,
                Some(w2.clone()),
            ),
            (
                "active_leader_clear",
                run1.clone(),
                leader1.clone(),
                1,
                None,
            ),
            (
                "awaiting_operator_run",
                run2.clone(),
                w1.clone(),
                3,
                Some(w1.clone()),
            ),
            (
                "unknown_target",
                run1.clone(),
                leader1.clone(),
                1,
                Some(SessionId::new("sim-ghost")),
            ),
            (
                "stale_epoch",
                run1.clone(),
                leader1.clone(),
                999,
                Some(w2.clone()),
            ),
        ];

        let mut expected_error: Option<CoreError> = None;
        for (idx, (label, run_id, sender, expected_leader_epoch, new_leader)) in
            cases.into_iter().enumerate()
        {
            let env = CommandEnvelope {
                project_id: proj.clone(),
                run_id,
                sender,
                request_id: RequestId::new(format!("req-sec01-{idx}")),
                command: TaskCommand::SwitchLeader {
                    expected_leader_epoch,
                    new_leader,
                },
            };
            let decision = engine.apply_decision(env.clone(), clock.now());
            let err = match decision {
                ApplyDecision::Rejected(e) => e,
                other => panic!("case {label}: expected ordinary Rejected, got {other:?}"),
            };
            assert_eq!(err.code, ErrorCode::PolicyDenied, "case {label}");
            assert_eq!(err.current_state, None, "case {label}");
            assert_eq!(err.current_revision, None, "case {label}");
            assert_eq!(err.current_epoch, None, "case {label}");
            assert!(!err.message.contains("999"), "case {label} leaked epoch");
            if let Some(ref first) = expected_error {
                assert_eq!(&err, first, "case {label} must return uniform denial");
            } else {
                expected_error = Some(err.clone());
            }

            let apply_err = engine
                .apply(env, clock.now())
                .expect_err("apply must also deny SwitchLeader");
            assert_eq!(&apply_err, expected_error.as_ref().unwrap());
        }

        let after = engine.export_snapshot();
        assert_snapshot_unchanged(&before, &after);
    }

    #[test]
    fn sec01_legacy_snapshot_switch_leader_replay_is_denied_while_normal_replay_works() {
        let (engine_base, clock, proj, run1, _run2, leader1, w1, _w2, _leader2) =
            setup_two_runs_for_sec01();
        let mut legacy = engine_base.export_snapshot();

        let switch_cmd = TaskCommand::SwitchLeader {
            expected_leader_epoch: 1,
            new_leader: Some(w1.clone()),
        };
        let switch_req = RequestId::new("req-legacy-switch");
        let legacy_key = IdempotencyKey {
            project_id: proj.clone(),
            run_id: run1.clone(),
            sender: leader1.clone(),
            request_id: switch_req.clone(),
        };
        legacy.idempotency.insert(
            legacy_key.clone(),
            IdempotencyRecord {
                key: legacy_key,
                payload_digest: canonical_payload_digest(&switch_cmd),
                receipt: CommandReceipt {
                    task_id: None,
                    state: None,
                    revision: None,
                    epoch: None,
                    leader_epoch: 2,
                    offer_id: None,
                    attempt_id: None,
                    lease_expires_at_utc_ms: None,
                    replayed: false,
                },
                recorded_at_utc_ms: clock.now().utc_ms,
            },
        );

        let mut engine = CoreEngine::from_snapshot(legacy);
        let before = engine.export_snapshot();

        let replay_env = CommandEnvelope {
            project_id: proj.clone(),
            run_id: run1.clone(),
            sender: leader1.clone(),
            request_id: switch_req,
            command: switch_cmd,
        };
        match engine.apply_decision(replay_env.clone(), clock.now()) {
            ApplyDecision::Rejected(err) => assert_eq!(err.code, ErrorCode::PolicyDenied),
            other => panic!("legacy SwitchLeader replay must be denied, got {other:?}"),
        }
        assert_eq!(
            engine.apply(replay_env, clock.now()).unwrap_err().code,
            ErrorCode::PolicyDenied
        );
        assert_snapshot_unchanged(&before, &engine.export_snapshot());

        // Normal authorized command replay continues to work.
        let normal_replay = CommandEnvelope {
            project_id: proj,
            run_id: run1,
            sender: leader1,
            request_id: RequestId::new("req-create"),
            command: TaskCommand::CreateTask {
                task_id: TaskId::new("t-1"),
                leader_epoch: 1,
                goal: "Implement filter".to_owned(),
                acceptance: vec!["unit tests pass".to_owned()],
                scope: vec!["src/".to_owned()],
                dependencies: vec![],
            },
        };
        match engine.apply_decision(normal_replay, clock.now()) {
            ApplyDecision::Accepted(outcome) => {
                assert!(outcome.receipt.replayed);
                assert!(outcome.events.is_empty());
            }
            other => panic!("expected normal replay acceptance, got {other:?}"),
        }
    }
}
