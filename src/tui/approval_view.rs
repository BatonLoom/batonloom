//! Permission requests from CLIs and the operator's answers.

use crate::tui::action::UiAction;
use crate::tui::state::AppState;
use serde_json::Value;
use std::time::{Duration, Instant};

/// A request must be on screen this long before it can be answered, so that a key press
/// meant for the previous request cannot answer the next one.
const SETTLE: Duration = Duration::from_millis(400);

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ApprovalItem {
    pub id: String,
    pub session_id: String,
    pub turn_id: String,
    pub title: String,
    pub detail: String,
    pub cwd: String,
    pub reason: String,
    pub allow_session: bool,
}

#[derive(Debug, Clone, Default)]
pub struct ApprovalViewState {
    pub items: Vec<ApprovalItem>,
    pub total: usize,
    /// ID of the request on screen.
    pub current: String,
    pub shown_since: Option<Instant>,
    pub scroll: usize,
}

impl ApprovalViewState {
    fn position(&self) -> usize {
        let at = self.items.iter().position(|i| i.id == self.current);
        at.unwrap_or(0)
    }

    pub fn current_item(&self) -> Option<&ApprovalItem> {
        self.items.get(self.position())
    }

    fn show(&mut self, index: usize) {
        let id = self.items.get(index).map(|i| i.id.clone());
        if id.as_ref() != Some(&self.current) {
            self.current = id.unwrap_or_default();
            self.shown_since = None;
            self.scroll = 0;
        }
    }
}

pub fn apply_snapshot(state: &mut AppState, snap: &Value) {
    let text = |v: &Value, key: &str| v[key].as_str().unwrap_or("").to_owned();
    let view = &mut state.approval_view;
    view.items = snap["approvals"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|v| ApprovalItem {
            id: text(v, "approval_id"),
            session_id: text(v, "session_id"),
            turn_id: text(v, "turn_id"),
            title: text(v, "title"),
            detail: text(v, "detail"),
            cwd: text(v, "cwd"),
            reason: text(v, "reason"),
            allow_session: v["allow_session"] == true,
        })
        .collect();
    let total = snap["approvals_total"].as_u64().unwrap_or(0) as usize;
    view.total = total.max(view.items.len());
    view.show(view.position());
}

pub(super) fn act(state: &mut AppState, key: char) -> UiAction {
    state.dirty = true;
    let view = &mut state.approval_view;
    let decision = match key {
        'a' => "allow_once",
        's' => "allow_session",
        'd' => "deny",
        'n' => {
            let next = (view.position() + 1) % view.items.len().max(1);
            view.show(next);
            return UiAction::None;
        }
        _ => return UiAction::None,
    };
    let settled = view.shown_since.is_some_and(|t| t.elapsed() >= SETTLE);
    match view.current_item() {
        Some(item) if settled && (key != 's' || item.allow_session) => UiAction::AnswerApproval {
            approval_id: item.id.clone(),
            session_id: item.session_id.clone(),
            turn_id: item.turn_id.clone(),
            decision,
        },
        _ => UiAction::None,
    }
}
