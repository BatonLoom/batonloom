//! A new team: the goal and the role of each session.

use crate::tui::state::AppState;
use batonloom_core::{SessionId, SessionStatus};

const MAX_GOAL_CHARS: usize = 2_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Part {
    Leader,
    Worker,
    Out,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunRow {
    pub session_id: String,
    pub name: String,
    pub part: Part,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RunViewState {
    pub goal: String,
    pub rows: Vec<RunRow>,
    pub selected: usize,
    pub status_line: String,
}

/// Suggests every free session of the project as a member.
pub fn open(state: &mut AppState) {
    let project = state
        .session_meta
        .get(&state.selected_chat)
        .map(|m| m.project_id.clone());
    let mut rows: Vec<RunRow> = state
        .sessions
        .iter()
        .filter(|s| s.capabilities.isolated_write && s.status != SessionStatus::Unreachable)
        .filter(|s| {
            state
                .session_meta
                .get(&s.id)
                .is_some_and(|m| m.team.is_none() && Some(&m.project_id) == project.as_ref())
        })
        .map(|s| RunRow {
            session_id: s.id.as_str().to_owned(),
            name: s.display_name.clone(),
            part: Part::Worker,
        })
        .collect();
    let leader = rows
        .iter()
        .position(|r| r.session_id == state.selected_chat.as_str())
        .unwrap_or(0);
    if let Some(row) = rows.get_mut(leader) {
        row.part = Part::Leader;
    }
    state.run_view = RunViewState {
        // A draft survives closing the page.
        goal: std::mem::take(&mut state.run_view.goal),
        selected: leader,
        rows,
        ..RunViewState::default()
    };
}

/// One agent leads and the named ones work. False when one of them cannot be in a team.
pub(super) fn together(
    state: &mut AppState,
    leader: &SessionId,
    workers: &[SessionId],
    goal: &str,
) -> bool {
    let project = |id: &SessionId| state.session_meta.get(id).map(|m| m.project_id.clone());
    let row = |id: &SessionId, part: Part| {
        let s = state.sessions.iter().find(|s| s.id == *id)?;
        let fits = s.capabilities.isolated_write
            && s.status != SessionStatus::Unreachable
            && project(id) == project(leader);
        fits.then(|| RunRow {
            session_id: id.as_str().to_owned(),
            name: s.display_name.clone(),
            part,
        })
    };
    let all = std::iter::once(row(leader, Part::Leader))
        .chain(workers.iter().map(|w| row(w, Part::Worker)));
    let Some(rows) = all.collect::<Option<Vec<_>>>() else {
        return false;
    };
    if workers.is_empty() || goal.chars().count() > MAX_GOAL_CHARS {
        return false;
    }
    state.run_view = RunViewState {
        rows,
        ..RunViewState::default()
    };
    state.run_view.paste(goal);
    true
}

impl RunViewState {
    pub(super) fn cycle(&mut self) {
        let Some(row) = self.rows.get(self.selected) else {
            return;
        };
        let next = match row.part {
            Part::Worker => Part::Leader,
            Part::Leader => Part::Out,
            Part::Out => Part::Worker,
        };
        if next == Part::Leader {
            for r in &mut self.rows {
                if r.part == Part::Leader {
                    r.part = Part::Worker;
                }
            }
        }
        self.rows[self.selected].part = next;
    }

    pub fn leader(&self) -> Option<&RunRow> {
        self.rows.iter().find(|r| r.part == Part::Leader)
    }

    pub fn members(&self) -> impl Iterator<Item = &RunRow> {
        self.rows.iter().filter(|r| r.part != Part::Out)
    }

    pub(super) fn problem(&self) -> Option<&'static str> {
        let workers = self.members().filter(|r| r.part == Part::Worker).count();
        if self.goal.trim().is_empty() {
            Some("Type the goal first.")
        } else if self.leader().is_none() {
            Some("Choose a leader.")
        } else if workers == 0 {
            Some("Choose at least one worker.")
        } else {
            None
        }
    }

    pub(super) fn paste(&mut self, text: &str) {
        let room = MAX_GOAL_CHARS.saturating_sub(self.goal.chars().count());
        self.goal.extend(
            text.chars()
                .map(|c| if c.is_control() { ' ' } else { c })
                .take(room),
        );
    }
}
