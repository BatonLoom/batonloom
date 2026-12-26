use crate::ids::{AttemptId, EventId, OfferId, ProjectId, RunId, SessionId, SnapshotId, TaskId};
use crate::time::ServerTime;
use serde::{Deserialize, Serialize};

/// Lease and offer timing policy (defaults match docs/protocol.md).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct LeasePolicy {
    pub heartbeat_interval_ms: u64,
    pub lease_ttl_ms: u64,
    pub offer_ttl_ms: u64,
}

impl Default for LeasePolicy {
    fn default() -> Self {
        Self {
            heartbeat_interval_ms: 15_000,
            lease_ttl_ms: 60_000,
            offer_ttl_ms: 45_000,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionCapabilities {
    pub poll: bool,
    pub wake: bool,
    pub spawn: bool,
    pub resume: bool,
    pub isolated_write: bool,
    pub quota_signal: bool,
}

impl SessionCapabilities {
    pub fn simulator() -> Self {
        Self {
            poll: true,
            wake: false,
            spawn: false,
            resume: false,
            isolated_write: true,
            quota_signal: false,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SessionStatus {
    Idle,
    Working,
    Waiting,
    Unreachable,
    Lost,
}

impl SessionStatus {
    pub fn label_ru(self) -> &'static str {
        match self {
            Self::Idle => "idle",
            Self::Working => "working",
            Self::Waiting => "waiting",
            Self::Unreachable => "no response",
            Self::Lost => "lost",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum QuotaSignal {
    Unknown {
        reason: String,
    },
    Known {
        remaining: u64,
        limit: u64,
        unit: String,
        window: String,
        observed_at_utc_ms: i64,
    },
}

/// Participant metadata. `id` is opaque and authorizes operations;
/// `display_name` is strictly for UI display.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionInfo {
    pub id: SessionId,
    pub display_name: String,
    pub client_kind: String,
    pub model_label: String,
    pub is_leader: bool,
    pub status: SessionStatus,
    pub capabilities: SessionCapabilities,
    pub quota: QuotaSignal,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RunStatus {
    Active,
    AwaitingOperator,
    Stopped,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Run {
    pub id: RunId,
    pub project_id: ProjectId,
    pub goal: String,
    pub leader_session_id: Option<SessionId>,
    pub leader_epoch: u64,
    pub next_seq: u64,
    pub status: RunStatus,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskState {
    Queued,
    Offered,
    Running,
    Review,
    Recovering,
    Blocked,
    Done,
    Cancelled,
}

impl TaskState {
    pub fn is_terminal(self) -> bool {
        matches!(self, Self::Done | Self::Cancelled)
    }

    pub fn label_ru(self) -> &'static str {
        match self {
            Self::Queued => "queued",
            Self::Offered => "offered",
            Self::Running => "running",
            Self::Review => "in review",
            Self::Recovering => "recovering",
            Self::Blocked => "blocked",
            Self::Done => "accepted",
            Self::Cancelled => "cancelled",
        }
    }
}

/// Explicit distinction between synthetic test refs in P1/demo and record-only refs in P2-02A.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SnapshotRefKind {
    #[default]
    SyntheticTestRef,
    RecordOnly,
}

impl SnapshotRefKind {
    pub fn is_synthetic(&self) -> bool {
        matches!(self, Self::SyntheticTestRef)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotRef {
    pub id: SnapshotId,
    pub task_id: TaskId,
    pub attempt_id: AttemptId,
    pub kind: SnapshotRefKind,
    pub created_at_utc_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Task {
    pub id: TaskId,
    pub run_id: RunId,
    pub goal: String,
    pub acceptance: Vec<String>,
    pub scope: Vec<String>,
    pub dependencies: Vec<TaskId>,
    pub state: TaskState,
    pub revision: u64,
    pub epoch: u64,
    pub offer_id: Option<OfferId>,
    pub offer_target: Option<SessionId>,
    pub offer_expires_at: Option<ServerTime>,
    pub active_attempt_id: Option<AttemptId>,
    pub owner_session_id: Option<SessionId>,
    pub lease_expires_at: Option<ServerTime>,
    pub last_checkpoint_snapshot_id: Option<SnapshotId>,
    pub submitted_snapshot_id: Option<SnapshotId>,
    pub submitted_attempt_id: Option<AttemptId>,
    pub accepted_snapshot_id: Option<SnapshotId>,
    pub accepted_attempt_id: Option<AttemptId>,
    pub reason_code: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AttemptStatus {
    Active,
    Submitted,
    Accepted,
    Rejected,
    Revoked,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Attempt {
    pub id: AttemptId,
    pub task_id: TaskId,
    pub session_id: SessionId,
    pub epoch: u64,
    pub status: AttemptStatus,
    pub started_at_utc_ms: i64,
    pub lease_expires_at: Option<ServerTime>,
    pub last_renewed_at_utc_ms: Option<i64>,
}

/// Flow 1: Explicit human-addressed message. Never triggered by focus changes or rendering.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HumanInput {
    pub target_session: SessionId,
    pub text: String,
    pub submitted_at_utc_ms: i64,
}

/// Source tag for passive observations.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EventSource {
    Daemon,
    Simulator,
    Adapter,
}

impl EventSource {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Daemon => "daemon",
            Self::Simulator => "sim",
            Self::Adapter => "adapter",
        }
    }
}

/// Flow 3: Passive observation for UI activity stream. Cannot invoke a model.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ObservedEvent {
    pub id: EventId,
    pub seq: u64,
    pub session_id: SessionId,
    pub source: EventSource,
    pub summary: String,
    pub detail: Option<String>,
    pub observed_at_utc_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum DomainEventKind {
    TaskCreated {
        goal: String,
    },
    TaskOffered {
        target: SessionId,
        offer_id: OfferId,
    },
    OfferDeclined {
        offer_id: OfferId,
        reason: Option<String>,
    },
    OfferExpired {
        offer_id: OfferId,
    },
    TaskClaimed {
        attempt_id: AttemptId,
        owner: SessionId,
    },
    CheckpointSaved {
        attempt_id: AttemptId,
        snapshot_id: SnapshotId,
        summary: String,
    },
    TaskSubmitted {
        attempt_id: AttemptId,
        snapshot_id: SnapshotId,
    },
    TaskAccepted {
        attempt_id: AttemptId,
        snapshot_id: SnapshotId,
    },
    TaskRejected {
        attempt_id: AttemptId,
        snapshot_id: SnapshotId,
        notes: Option<String>,
    },
    TaskRecovering {
        previous_attempt_id: Option<AttemptId>,
        reason: String,
    },
    /// The operator returned a stopped task to the queue for another turn or session.
    TaskRequeued {
        reason: String,
    },
    TaskCancelled {
        reason: String,
    },
    LeaderSwitched {
        new_leader: Option<SessionId>,
        new_leader_epoch: u64,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DomainEvent {
    pub event_id: EventId,
    pub run_id: RunId,
    pub seq: u64,
    pub task_id: Option<TaskId>,
    pub actor: SessionId,
    pub revision: Option<u64>,
    pub epoch: Option<u64>,
    pub kind: DomainEventKind,
    pub occurred_at_utc_ms: i64,
}
