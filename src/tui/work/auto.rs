//! Moves a team forward after one confirmation: workers, then the review, then one rework.
//! It lives in the open chat, so the daemon still starts no turn by itself.

use super::WorkController;
use crate::tui::chat::handle;
use crate::tui::state::AppState;
use batonloom_core::{SessionId, SessionStatus};
use serde_json::{Value, json};
use std::collections::BTreeSet;
use std::time::{Duration, Instant};

/// The first review and one more after a rework.
const MAX_REVIEWS: u32 = 2;
const PAUSE: Duration = Duration::from_millis(300);
/// The review shows the diff, which is saved shortly after the turn.
const SNAPSHOT_WAIT: Duration = Duration::from_secs(20);
const MAX_REFUSALS: u32 = 30;

pub(super) struct AutoRun {
    project: String,
    run: String,
    /// Turns that existed before; their result does not matter here.
    old: BTreeSet<String>,
    reviews: u32,
    refusals: u32,
    review_seen: Option<Instant>,
    pub next: Instant,
}

enum Next {
    Wait,
    /// The team needs the operator.
    Stop(String),
    /// Nothing is left to do, so the agents become free.
    Finish(String),
}

impl WorkController {
    /// `old` has the turns known before the confirmed action.
    pub(super) fn follow_team(&mut self, project: &str, run: &str, old: BTreeSet<String>) {
        self.auto.retain(|r| r.run != run);
        self.auto.push(AutoRun {
            project: project.to_owned(),
            run: run.to_owned(),
            old,
            reviews: 0,
            refusals: 0,
            review_seen: None,
            next: Instant::now(),
        });
    }

    pub(super) fn advance_teams(&mut self, ui: &mut AppState) {
        let mut runs = std::mem::take(&mut self.auto);
        runs.retain_mut(|r| {
            if Instant::now() < r.next {
                return true;
            }
            r.next = Instant::now() + PAUSE;
            let (text, free) = match self.team_step(ui, r) {
                Next::Wait => return true,
                Next::Stop(text) => (text, false),
                Next::Finish(text) => (text, true),
            };
            if free {
                for id in members(ui, r) {
                    let params = json!({ "session_id": id.as_str() });
                    let _ = self.call_rpc(ui, "unbind_team_participant", params);
                }
                self.refresh_snapshot(ui);
            }
            if !text.is_empty() {
                ui.notices.push(text);
            }
            ui.dirty = true;
            false
        });
        self.auto = runs;
        ui.team_running = !self.auto.is_empty();
    }

    fn team_step(&mut self, ui: &mut AppState, r: &mut AutoRun) -> Next {
        let team = members(ui, r);
        if team.is_empty() {
            return Next::Stop(String::new());
        }
        let working = |s: &batonloom_core::SessionInfo| {
            s.status == SessionStatus::Working && team.contains(&s.id)
        };
        if ui.sessions.iter().any(working) {
            return Next::Wait;
        }
        for (id, turn) in &ui.turns {
            if !team.contains(&turn.session_id) || r.old.contains(id) {
                continue;
            }
            let who = handle(ui, &turn.session_id);
            match turn.state.as_str() {
                "completed" => {}
                "queued" | "prepared" | "may_have_been_sent" => return Next::Wait,
                "cancelled" => {
                    return Next::Stop(format!(
                        "The team stopped with {who}. Type /start to go on."
                    ));
                }
                _ => {
                    return Next::Stop(format!(
                        "The team stopped: the turn of {who} failed. Type /start to try again, or /handoff to give the task to another agent."
                    ));
                }
            }
        }
        let params = json!({ "project_id": r.project, "run_id": r.run });
        let Ok(v) = self.call_rpc(ui, "inspect_run", params.clone()) else {
            return Next::Wait;
        };
        let list = |key: &str| v[key].as_array().cloned().unwrap_or_default();
        let tasks = list("tasks");
        let review: Vec<&Value> = tasks.iter().filter(|t| t["state"] == "review").collect();
        let work = list("sessions")
            .iter()
            .any(|s| s["pending_intents"].as_u64() > Some(0));

        if review.is_empty() {
            r.review_seen = None;
        }
        if !review.is_empty() || work {
            if r.reviews >= MAX_REVIEWS {
                return Next::Stop(
                    "The result was sent back twice, so the team waits for you. Type /start to let it go on.".to_owned(),
                );
            }
            let since = *r.review_seen.get_or_insert_with(Instant::now);
            if !review.is_empty() && since.elapsed() < SNAPSHOT_WAIT {
                for t in &review {
                    let params = json!({ "run_id": r.run, "task_id": t["task_id"], "limit": 1 });
                    let row = self.call_rpc(ui, "list_task_turns", params);
                    if row.is_ok_and(|v| v[0]["snapshot_id"].is_null()) {
                        return Next::Wait;
                    }
                }
            }
            return self.start_next(ui, r, params, !review.is_empty());
        }
        let leader = team.iter().find(|id| role(ui, id) == "leader");
        let leader = leader.map_or_else(|| "The leader".to_owned(), |id| handle(ui, id));
        if tasks.is_empty() {
            return Next::Finish(format!("{leader} gave no task to the team."));
        }
        let ended = |t: &Value| t["state"] == "done" || t["state"] == "cancelled";
        if !tasks.iter().all(ended) {
            return Next::Stop(
                "The team stopped: a task was not handed in. Type /handoff to continue it, or write to the agent.".to_owned(),
            );
        }
        let mut text = format!("Done: {leader} checked the result.");
        for id in team.iter().filter(|id| role(ui, id) != "leader") {
            let dir = ui.session_meta[id].worktree_dir.clone().unwrap_or_default();
            let dir = dir.strip_prefix(r"\\?\").unwrap_or(&dir);
            text.push_str(&format!("\nFiles of {}: {dir}", handle(ui, id)));
        }
        text.push_str("\nTo see the changes, choose the agent with @ or /agents and type /diff.");
        Next::Finish(text)
    }

    fn start_next(
        &mut self,
        ui: &mut AppState,
        r: &mut AutoRun,
        params: Value,
        review: bool,
    ) -> Next {
        let v = match self.call_rpc(ui, "start_team_work", params) {
            Ok(v) => v,
            Err(e) => return Next::Stop(format!("The team stopped: {e}")),
        };
        let rows = |key: &str| v[key].as_array().cloned().unwrap_or_default();
        let started: Vec<String> = rows("started")
            .iter()
            .filter_map(|s| Some(handle(ui, &SessionId::new(s["session_id"].as_str()?))))
            .collect();
        if started.is_empty() {
            r.refusals += 1;
            if r.refusals < MAX_REFUSALS {
                return Next::Wait;
            }
            let why = rows("skipped");
            let why: Vec<_> = why.iter().filter_map(|s| s["reason"].as_str()).collect();
            return Next::Stop(format!(
                "The team stopped: {}. Type /start to try again.",
                why.join(", ")
            ));
        }
        r.refusals = 0;
        r.review_seen = None;
        r.reviews += u32::from(review);
        self.refresh_snapshot(ui);
        Next::Wait
    }
}

fn role<'a>(ui: &'a AppState, id: &SessionId) -> &'a str {
    let team = ui.session_meta.get(id).and_then(|m| m.team.as_ref());
    team.map_or("", |t| t.role.as_str())
}

fn members(ui: &AppState, r: &AutoRun) -> Vec<SessionId> {
    ui.session_meta
        .iter()
        .filter(|(_, m)| m.team.as_ref().is_some_and(|t| t.run_id == r.run))
        .map(|(id, _)| id.clone())
        .collect()
}
