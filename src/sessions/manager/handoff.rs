//! Moves an unfinished task to another managed session, or to the next turn of the same one.
//!
//! The previous attempt loses the task first, then its turn is stopped, and only then are
//! files copied. If any later step fails, the task stays stopped and the operator can repeat
//! the request; a late result of the previous attempt is rejected either way.

use super::*;
use crate::coordination::HandoffRequest;
use crate::gitwork::{self, WorktreeIdentity};

const STOP_TIMEOUT: Duration = Duration::from_secs(30);
const MAX_REASON_BYTES: usize = 512;
const MAX_LISTED_PATHS: usize = 20;

pub struct HandoffOrder<'a> {
    pub source_session_id: &'a str,
    pub target_session_id: &'a str,
    pub task_id: &'a str,
    pub reason: &'a str,
    /// Decision about changes made outside a confirmed turn: `include` or `leave`.
    pub unverified: Option<&'a str>,
    /// Send one message that asks the receiving session to continue.
    pub start: bool,
}

struct Side {
    session: store::ManagedSessionRecord,
    binding: TeamBinding,
    identity: WorktreeIdentity,
    latest: Option<store::WorktreeSnapshotRecord>,
    waiting_turns: bool,
    /// The daemon restarted during the last turn, so nobody saw its process stop.
    interrupted: bool,
}

fn conflict(msg: impl Into<String>) -> CoordError {
    CoordError::new(CoordErrorCode::Conflict, false, msg)
}

impl SessionManager {
    pub fn handoff_task(&self, order: HandoffOrder<'_>) -> Result<Value, CoordError> {
        if order.reason.len() > MAX_REASON_BYTES {
            return Err(CoordError::invalid_input(format!(
                "reason must be at most {MAX_REASON_BYTES} bytes"
            )));
        }
        if !matches!(order.unverified, None | Some("include" | "leave")) {
            return Err(CoordError::invalid_input(
                "unverified must be include or leave",
            ));
        }
        let Ok(_only_one) = self.inner.handoff_lock.try_lock() else {
            return Err(conflict("another handoff is still running"));
        };
        let same = order.source_session_id == order.target_session_id;
        let source = self.handoff_side(order.source_session_id)?;
        let target = self.handoff_side(order.target_session_id)?;
        self.check_receiver(&source, &target, same)?;

        let attempt = self
            .list_task_turns(
                None,
                Some((source.binding.run_id.clone(), order.task_id.to_owned())),
                0,
                1,
            )?
            .pop()
            .filter(|r| r["session_id"] == order.source_session_id)
            .and_then(|r| r["attempt_id"].as_str().map(str::to_owned))
            .ok_or_else(|| conflict("this session is not the last one that worked on the task"))?;
        let request = HandoffRequest {
            project_id: batonloom_core::ProjectId::new(&source.session.project_id),
            run_id: batonloom_core::RunId::new(&source.binding.run_id),
            task_id: batonloom_core::TaskId::new(order.task_id),
            attempt_id: batonloom_core::AttemptId::new(attempt),
            target: batonloom_core::SessionId::new(&target.binding.participant_id),
        };

        self.inner.service.handoff_revoke(request.clone())?;
        self.stop_for_handoff(order.source_session_id)?;

        // The stopped turn may have added a snapshot.
        let source = self.handoff_side(order.source_session_id)?;
        let mut left_out = Vec::new();
        let mut snapshot = source.latest.clone();
        if !same {
            let known = snapshot
                .as_ref()
                .map_or(&source.identity.base_tree, |s| &s.tree_oid);
            let late = gitwork::analyze_worktree_changes(
                &source.identity,
                known,
                &self.inner.state_dir,
                None,
            )?;
            let count = late.added + late.modified + late.deleted;
            match order.unverified {
                _ if count == 0 => {}
                Some("include") => {
                    self.capture_worktree_snapshot(order.source_session_id, "handoff")?;
                    snapshot = self.handoff_side(order.source_session_id)?.latest;
                }
                Some(_) => left_out = late.first_paths,
                None => {
                    return Ok(json!({
                        "handed_off": false,
                        "needs_choice": "unverified_changes",
                        "task_id": order.task_id,
                        "changed_count": count,
                        "first_paths": late.first_paths,
                    }));
                }
            }
            if let Some(ref s) = snapshot {
                self.copy_files(&target, order.target_session_id, s)?;
            }
        }

        let changes = gitwork::analyze_worktree_changes(
            &target.identity,
            &target.identity.base_tree,
            &self.inner.state_dir,
            None,
        )?;
        let mut missing: Vec<String> = snapshot
            .as_ref()
            .filter(|_| !same)
            .and_then(|s| {
                serde_json::from_str::<Vec<gitwork::ExcludedPath>>(&s.excluded_paths_json).ok()
            })
            .unwrap_or_default()
            .into_iter()
            .map(|e| format!("{} ({})", e.path, e.reason))
            .collect();
        let missing_more = missing.len() > MAX_LISTED_PATHS
            || snapshot
                .as_ref()
                .is_some_and(|s| !same && s.excluded_truncated);
        missing.truncate(MAX_LISTED_PATHS);
        let reason = if order.reason.trim().is_empty() {
            "The operator handed the task off"
        } else {
            order.reason.trim()
        };
        let info = json!({
            "from_participant": source.binding.participant_id,
            "same_session": same,
            "reason": reason,
            "snapshot_id": snapshot.as_ref().map(|s| s.snapshot_id.clone()),
            "base_commit": target.identity.base_commit,
            "changed_since_base": {
                "added": changes.added, "modified": changes.modified, "deleted": changes.deleted,
                "first_paths": changes.first_paths,
            },
            "not_transferred": missing,
            "not_transferred_truncated": missing_more,
            "unverified_left_out": left_out,
            "previous_stop_confirmed": !source.interrupted,
            "note": "The previous attempt was stopped before it finished. Check its files before you rely on them, and check external actions before you repeat them.",
        });
        let offer = self
            .inner
            .service
            .handoff_offer(request, reason.to_owned(), info.clone())?;
        let _ = append_event(
            &self.inner,
            order.source_session_id,
            None,
            "task_handed_off",
            json!({
                "task_id": order.task_id,
                "run_id": source.binding.run_id,
                "from_session_id": order.source_session_id,
                "to_session_id": order.target_session_id,
                "snapshot_id": info["snapshot_id"],
                "reason": reason,
            }),
        );
        let mut out = json!({
            "handed_off": true,
            "task_id": order.task_id,
            "intent_id": offer["intent_id"],
            "target_session_id": order.target_session_id,
            "handoff": info,
        });
        if order.start {
            let sent = self.send_message(
                order.target_session_id.to_owned(),
                gen_id("handoff"),
                continue_prompt(order.task_id),
            );
            // The task is already handed off, so a failed start is reported, not returned.
            match sent {
                Ok((turn, _)) => out["turn_id"] = json!(turn.turn_id),
                Err(e) => out["start_error"] = json!(e.message),
            }
        }
        Ok(out)
    }

    fn handoff_side(&self, session_id: &str) -> Result<Side, CoordError> {
        let sid = session_id.to_owned();
        let (session, latest, turns) = self.inner.service.run_db_read(move |sqlite, _now| {
            let db = |e: anyhow::Error| CoordError::storage_unavailable(e.to_string());
            let session = store::get_managed_session(sqlite, &sid)
                .map_err(db)?
                .ok_or_else(|| CoordError::not_found(format!("session '{sid}' not found")))?;
            let latest =
                store::latest_worktree_snapshot_on_conn(sqlite.conn(), &sid).map_err(db)?;
            let turns = store::list_turns_for_session_on_conn(sqlite.conn(), &sid).map_err(db)?;
            Ok((session, latest, turns))
        })?;
        let binding = TeamBinding::from_metadata(&session.metadata)
            .ok_or_else(|| conflict("both sessions must act as participants of the same run"))?;
        let identity = gitwork::identity_from_metadata(&session.metadata)
            .ok_or_else(|| conflict("both sessions need their own Git worktrees"))?;
        let waiting =
            |t: &&ManagedTurnRecord| matches!(t.state, TurnState::Queued | TurnState::Prepared);
        Ok(Side {
            waiting_turns: turns.iter().any(|t| waiting(&t)),
            interrupted: turns
                .iter()
                .rfind(|t| !waiting(t))
                .is_some_and(|t| t.state == TurnState::Indeterminate),
            session,
            binding,
            identity,
            latest,
        })
    }

    /// Everything that can be refused before the running attempt is touched.
    fn check_receiver(&self, source: &Side, target: &Side, same: bool) -> Result<(), CoordError> {
        if source.waiting_turns {
            return Err(conflict(
                "the session still has queued messages; cancel them before the handoff",
            ));
        }
        {
            let reg = self.inner.runners.lock().expect("runners");
            let st = reg.sessions.get(&target.session.session_id);
            if target.session.status == "stopped" || st.is_some_and(|s| s.stopped || s.paused) {
                return Err(conflict("the receiving session is stopped or paused"));
            }
            if !same && (target.waiting_turns || st.is_some_and(|s| s.active.is_some())) {
                return Err(conflict(
                    "the receiving session is busy with another message",
                ));
            }
        }
        if same {
            return Ok(());
        }
        if source.session.project_id != target.session.project_id
            || source.binding.run_id != target.binding.run_id
        {
            return Err(conflict(
                "both sessions must act as participants of the same run",
            ));
        }
        if source.identity.common_git_dir != target.identity.common_git_dir
            || source.identity.base_commit != target.identity.base_commit
        {
            return Err(conflict(
                "the sessions start from different commits; hand the task to a session created from the same commit",
            ));
        }
        let now = gitwork::analyze_worktree_changes(
            &target.identity,
            &target.identity.base_tree,
            &self.inner.state_dir,
            None,
        )?;
        let changed = now.added + now.modified + now.deleted > 0;
        // A repeated request may find the files already copied.
        let copied = source
            .latest
            .as_ref()
            .is_some_and(|s| s.tree_oid == now.current_tree_oid);
        if changed && !copied {
            return Err(conflict(
                "the receiving session already has changes in its working copy; choose a session without changes",
            ));
        }
        Ok(())
    }

    fn stop_for_handoff(&self, session_id: &str) -> Result<(), CoordError> {
        let active = {
            let reg = self.inner.runners.lock().expect("runners");
            reg.sessions
                .get(session_id)
                .and_then(|s| s.active.as_ref())
                .map(|a| a.turn_id.clone())
        };
        if let Some(turn_id) = active {
            self.cancel_turn(session_id, &turn_id, STOP_TIMEOUT)?;
        }
        let reg = self.inner.runners.lock().expect("runners");
        let stopped = reg
            .sessions
            .get(session_id)
            .is_none_or(|s| s.active.is_none() && s.last_process_tree_confirmed);
        if stopped {
            return Ok(());
        }
        Err(conflict(
            "the previous attempt lost the task, but BatonLoom could not confirm that its program stopped; end it and repeat the handoff",
        ))
    }

    fn copy_files(
        &self,
        target: &Side,
        target_session_id: &str,
        snapshot: &store::WorktreeSnapshotRecord,
    ) -> Result<(), CoordError> {
        {
            // While the slot is taken, a new turn of the receiving session waits.
            let (_, _slot) = begin_snapshot_capture(&self.inner, target_session_id, false, false)?;
            gitwork::apply_snapshot_to_clean_worktree(
                &target.identity,
                &snapshot.tree_oid,
                &self.inner.state_dir,
            )?;
        }
        if snapshot.tree_oid == target.identity.base_tree
            || target
                .latest
                .as_ref()
                .is_some_and(|s| s.tree_oid == snapshot.tree_oid)
        {
            return Ok(());
        }
        let copy = self.capture_worktree_snapshot(target_session_id, "handoff")?;
        if copy["tree_oid"] != snapshot.tree_oid.as_str() {
            return Err(conflict(
                "the copied files do not match the snapshot; check the receiving working copy",
            ));
        }
        Ok(())
    }
}

fn continue_prompt(task_id: &str) -> String {
    format!(
        "Continue task {task_id}, which another attempt left unfinished.\n\
         1. Call the BatonLoom MCP tool `task` with action `wait`, then `claim` the offer for this task.\n\
         2. Read `packet` in the reply: the goal, the last checkpoint, and `handoff`. The files are \
         already in your working folder. Check them before you rely on them.\n\
         3. Finish the remaining work, then save a `checkpoint` and `submit` it in this same turn."
    )
}
