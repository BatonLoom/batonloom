use batonloom_core::{EventId, EventSource, HumanInput, ObservedEvent, ServerTime, SessionId};
use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

/// Counter placed at the adapter boundary to prove passive UI/observation
/// generates zero model/agent dispatches.
#[derive(Debug, Clone, Default)]
pub struct AdapterMetrics {
    pub total: Arc<AtomicUsize>,
    pub per_session: Arc<std::sync::Mutex<std::collections::BTreeMap<SessionId, usize>>>,
}

impl AdapterMetrics {
    pub fn record_dispatch(&self, session_id: &SessionId) {
        self.total.fetch_add(1, Ordering::SeqCst);
        let mut map = self
            .per_session
            .lock()
            .expect("adapter metrics mutex poisoned");
        *map.entry(session_id.clone()).or_insert(0) += 1;
    }

    pub fn total_dispatches(&self) -> usize {
        self.total.load(Ordering::SeqCst)
    }

    pub fn dispatches_for(&self, session_id: &SessionId) -> usize {
        self.per_session
            .lock()
            .expect("adapter metrics mutex poisoned")
            .get(session_id)
            .copied()
            .unwrap_or(0)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SimulatorReply {
    pub session_id: SessionId,
    pub author: String,
    pub text: String,
    pub delivered_at_utc_ms: i64,
}

#[derive(Debug, Clone)]
struct PendingReply {
    due_mono_ms: u64,
    text: String,
}

/// Deterministic local simulator adapter. Treats all user text as inert data
/// (never executes commands, never touches the network or paid APIs).
pub struct SimulatorAdapter {
    pub session_id: SessionId,
    pub display_name: String,
    metrics: AdapterMetrics,
    reply_delay_ms: u64,
    pending_replies: VecDeque<PendingReply>,
    observation_interval_ms: u64,
    next_observation_mono_ms: u64,
    observation_index: usize,
    canned_observations: Vec<&'static str>,
}

impl SimulatorAdapter {
    pub fn new(
        session_id: SessionId,
        display_name: impl Into<String>,
        metrics: AdapterMetrics,
        reply_delay_ms: u64,
        observation_interval_ms: u64,
        canned_observations: Vec<&'static str>,
    ) -> Self {
        Self {
            session_id,
            display_name: display_name.into(),
            metrics,
            reply_delay_ms,
            pending_replies: VecDeque::new(),
            observation_interval_ms,
            next_observation_mono_ms: observation_interval_ms,
            observation_index: 0,
            canned_observations,
        }
    }

    /// Explicit addressed send boundary. Increments the adapter dispatch counter.
    pub fn send_human_input(&mut self, input: &HumanInput, now: ServerTime) {
        if input.target_session != self.session_id {
            return;
        }
        self.metrics.record_dispatch(&self.session_id);
        let safe_preview: String = input.text.chars().take(120).collect();
        let reply_text = format!(
            "[demo simulator {}] Received message ({} chars): \"{}\". External commands and the network were not called.",
            self.session_id,
            input.text.chars().count(),
            safe_preview
        );
        self.pending_replies.push_back(PendingReply {
            due_mono_ms: now.mono_ms.saturating_add(self.reply_delay_ms),
            text: reply_text,
        });
    }

    /// Advances simulator state without sending any dispatch to any model.
    pub fn poll(
        &mut self,
        now: ServerTime,
        next_seq: &mut u64,
    ) -> (Vec<SimulatorReply>, Vec<ObservedEvent>) {
        let mut replies = Vec::new();
        while let Some(front) = self.pending_replies.front() {
            if now.mono_ms >= front.due_mono_ms {
                let item = self.pending_replies.pop_front().expect("checked front");
                replies.push(SimulatorReply {
                    session_id: self.session_id.clone(),
                    author: self.display_name.clone(),
                    text: item.text,
                    delivered_at_utc_ms: now.utc_ms,
                });
            } else {
                break;
            }
        }

        let mut events = Vec::new();
        if !self.canned_observations.is_empty() && now.mono_ms >= self.next_observation_mono_ms {
            let msg =
                self.canned_observations[self.observation_index % self.canned_observations.len()];
            self.observation_index += 1;
            self.next_observation_mono_ms =
                now.mono_ms.saturating_add(self.observation_interval_ms);
            let seq = *next_seq;
            *next_seq += 1;
            events.push(ObservedEvent {
                id: EventId::new(format!("obs-{}-{seq}", self.session_id)),
                seq,
                session_id: self.session_id.clone(),
                source: EventSource::Simulator,
                summary: msg.to_owned(),
                detail: None,
                observed_at_utc_ms: now.utc_ms,
            });
        }

        (replies, events)
    }

    pub fn metrics(&self) -> &AdapterMetrics {
        &self.metrics
    }
}
