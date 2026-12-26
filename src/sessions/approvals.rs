//! Permission requests that wait for the operator. They live only as long as their turn.

use crate::adapters::live::{ApprovalDecision, ApprovalRequest};
use serde_json::{Value, json};
use std::collections::VecDeque;
use std::sync::Mutex;
use std::sync::mpsc::{self, Receiver, SyncSender};

/// Requests listed in one snapshot. The rest are counted and appear as the first are answered.
const SNAPSHOT_MAX_REQUESTS: usize = 4;

pub(super) struct Waiting {
    pub id: String,
    pub session_id: String,
    pub turn_id: String,
    pub request: ApprovalRequest,
    pub answer: SyncSender<ApprovalDecision>,
    requested_at_utc_ms: u64,
}

/// Open requests, oldest first.
#[derive(Default)]
pub(super) struct ApprovalBook(Mutex<VecDeque<Waiting>>);

impl ApprovalBook {
    pub fn add(
        &self,
        id: String,
        session_id: &str,
        turn_id: &str,
        request: ApprovalRequest,
    ) -> Receiver<ApprovalDecision> {
        let (answer, rx) = mpsc::sync_channel(1);
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_millis() as u64);
        self.0.lock().expect("approvals").push_back(Waiting {
            id,
            session_id: session_id.to_owned(),
            turn_id: turn_id.to_owned(),
            request,
            answer,
            requested_at_utc_ms: now,
        });
        rx
    }

    /// Removing a request is what decides who answers it: only one caller gets it.
    pub fn take(&self, id: &str, accept: impl Fn(&Waiting) -> bool) -> Option<Waiting> {
        let mut list = self.0.lock().expect("approvals");
        let at = list.iter().position(|w| w.id == id && accept(w))?;
        list.remove(at)
    }

    pub fn snapshot(&self) -> (Vec<Value>, usize) {
        let list = self.0.lock().expect("approvals");
        let shown = list
            .iter()
            .take(SNAPSHOT_MAX_REQUESTS)
            .map(|w| {
                let mut v = json!(w.request);
                v["approval_id"] = json!(w.id);
                v["session_id"] = json!(w.session_id);
                v["turn_id"] = json!(w.turn_id);
                v["requested_at_utc_ms"] = json!(w.requested_at_utc_ms);
                v
            })
            .collect();
        (shown, list.len())
    }

    pub fn waiting_sessions(&self) -> Vec<String> {
        let list = self.0.lock().expect("approvals");
        list.iter().map(|w| w.session_id.clone()).collect()
    }
}

pub(super) fn parse_decision(raw: &str) -> Option<ApprovalDecision> {
    match raw {
        "allow_once" => Some(ApprovalDecision::AllowOnce),
        "allow_session" => Some(ApprovalDecision::AllowSession),
        "deny" => Some(ApprovalDecision::Deny),
        _ => None,
    }
}
